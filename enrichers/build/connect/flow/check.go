package flow

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/jhump/protoreflect/desc/protoparse"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// CheckName is the processor that validates each record with the official protobuf runtime
// (google.golang.org/protobuf) before the `protobuf` processor decodes it.
//
// Why: on amd64/arm64 Connect's `protobuf` processor parses with hyperpb, which crashes the whole
// process (SIGSEGV) on some malformed records and reads past the end of others (its error text
// then depends on the records parsed before). A record the official runtime rejects is errored
// here, with its error text, and never reaches hyperpb: the flow goes to the DLQ (stage decode)
// as an undecodable record always has. A valid record passes unchanged, however it is encoded.
const CheckName = "sanzu_protobuf_check"

func checkSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Errors every message that is not a valid protobuf encoding of `message` (official Go runtime); others pass unchanged.").
		Fields(
			service.NewStringField("message").Description("Full name of the message type, e.g. sanzu.FlowEnvelope."),
			service.NewStringListField("import_paths").Description("Directories holding the .proto files (as the protobuf processor's)."),
			service.NewBoolField("drop_large_unknown_fields").
				Description("A valid message with a field numbered 2^18 or more (unknown to `message`) is passed on re-encoded without its unknown fields, so the `protobuf` processor (hyperpb on amd64/arm64, which rejects numbers from 2^25 on) decodes it. Its known fields, and so the decoded message, are unchanged; the original bytes stay in the record's sanzu_raw metadata.").
				Default(false),
		)
}

func init() {
	if err := service.RegisterBatchProcessor(CheckName, checkSpec(), newCheck); err != nil {
		panic(err)
	}
}

type check struct {
	name string
	md   protoreflect.MessageDescriptor
	drop bool // drop_large_unknown_fields
	pool sync.Pool
}

// largeField: from this field number on, a valid record is re-encoded without its unknown
// fields when drop_large_unknown_fields is set (hyperpb rejects numbers from 2^25 on after some
// fields; the native decoder hands numbers from 2^18 on to this path).
const largeField = 1 << 18

// hasLargeField reports whether b, a valid encoding of md (nil: of an unknown group), holds a
// field numbered largeField or more: at its top level, in a field of message type, or in a
// group.
func hasLargeField(b []byte, md protoreflect.MessageDescriptor) bool {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return false
		}
		if num >= largeField {
			return true
		}
		b = b[n:]
		switch typ {
		case protowire.StartGroupType:
			v, n := protowire.ConsumeGroup(num, b)
			if n < 0 || hasLargeField(v, nil) {
				return n >= 0
			}
			b = b[n:]
			continue
		case protowire.BytesType:
			v, n := protowire.ConsumeBytes(b)
			if n < 0 {
				return false
			}
			if md != nil {
				if fd := md.Fields().ByNumber(num); fd != nil && fd.Kind() == protoreflect.MessageKind && hasLargeField(v, fd.Message()) {
					return true
				}
			}
			b = b[n:]
			continue
		}
		n = protowire.ConsumeFieldValue(num, typ, b)
		if n < 0 {
			return false
		}
		b = b[n:]
	}
	return false
}

// withoutUnknown re-encodes b, a valid encoding of c.md, without its unknown fields.
func (c *check) withoutUnknown(b []byte) ([]byte, error) {
	msg := dynamicpb.NewMessage(c.md)
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(b, msg); err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(msg)
}

func newCheck(conf *service.ParsedConfig, _ *service.Resources) (service.BatchProcessor, error) {
	name, err := conf.FieldString("message")
	if err != nil {
		return nil, err
	}
	dirs, err := conf.FieldStringList("import_paths")
	if err != nil {
		return nil, err
	}
	md, err := messageDescriptor(dirs, name)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", CheckName, err)
	}
	drop, err := conf.FieldBool("drop_large_unknown_fields")
	if err != nil {
		return nil, err
	}
	c := &check{name: name, md: md, drop: drop}
	c.pool.New = func() any { return dynamicpb.NewMessage(md) }
	return c, nil
}

// messageDescriptor parses every .proto file under dirs (as the protobuf processor does) and
// returns the named message.
func messageDescriptor(dirs []string, name string) (protoreflect.MessageDescriptor, error) {
	var files []string
	for _, d := range dirs {
		// os.DirFS: the directory may be a symlink (as /connect/proto can be)
		err := fs.WalkDir(os.DirFS(d), ".", func(path string, e fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !e.IsDir() && strings.HasSuffix(path, ".proto") {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no .proto files in %v", dirs)
	}
	sort.Strings(files)
	p := protoparse.Parser{ImportPaths: dirs}
	fds, err := p.ParseFiles(files...)
	if err != nil {
		return nil, err
	}
	for _, fd := range fds {
		if m := fd.FindMessage(name); m != nil {
			return m.UnwrapMessage(), nil
		}
	}
	return nil, fmt.Errorf("message %s not found in %v", name, files)
}

func (c *check) ProcessBatch(_ context.Context, batch service.MessageBatch) ([]service.MessageBatch, error) {
	msg := c.pool.Get().(*dynamicpb.Message)
	defer c.pool.Put(msg)
	for _, m := range batch {
		if m.GetError() != nil {
			continue
		}
		b, err := m.AsBytes()
		if err == nil {
			msg.Reset()
			err = proto.Unmarshal(b, msg)
		}
		if err != nil {
			// The text of Connect's own decoder where it uses the official runtime (dynamicpb),
			// with a plain space after "proto:": the runtime puts a no-break space there in some
			// builds (to discourage comparing error strings), which would change the DLQ text
			// from one build of Connect to the next.
			text := strings.Replace(err.Error(), "proto:\u00a0", "proto: ", 1)
			m.SetError(fmt.Errorf("unmarshalling protobuf message: '%s': %s", c.name, text))
		} else if c.drop && hasLargeField(b, c.md) {
			if nb, err := c.withoutUnknown(b); err == nil {
				m.SetBytes(nb)
			}
		}
	}
	return []service.MessageBatch{batch}, nil
}

func (c *check) Close(context.Context) error { return nil }
