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
// as an undecodable record always has.
//
// A valid record passes unchanged, unless hyperpb could reject it for its encoding: then it is
// passed on re-encoded by the official runtime, canonically (minimal tags and lengths) and
// without its unknown fields, which the decoders discard anyway. That is a record with a
// non-minimal (overlong) tag or length anywhere hyperpb reads (hyperpb rejects, for one, a tag
// padded to 10 bytes; the official runtime accepts any tag of up to 10 bytes), whatever
// drop_large_unknown_fields says, and, with drop_large_unknown_fields, one with a field numbered
// 2^18 or more. The decoded message, and so the row, is the same; the original bytes stay in
// the record's sanzu_raw metadata (the DLQ's payload). sanzu_protobuf_reencoded_total{reason}
// counts these records: reason overlong_varint, or large_field_number (the record has no
// overlong tag or length).
const CheckName = "sanzu_protobuf_check"

// Reasons of sanzu_protobuf_reencoded_total.
const (
	reasonOverlong   = "overlong_varint"
	reasonLargeField = "large_field_number"
)

func checkSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Errors every message that is not a valid protobuf encoding of `message` (official Go runtime); others pass unchanged.").
		Fields(
			service.NewStringField("message").Description("Full name of the message type, e.g. sanzu.FlowEnvelope."),
			service.NewStringListField("import_paths").Description("Directories holding the .proto files (as the protobuf processor's)."),
			service.NewBoolField("drop_large_unknown_fields").
				Description("A valid message with a field numbered 2^18 or more (unknown to `message`) is passed on re-encoded without its unknown fields, so the `protobuf` processor (hyperpb on amd64/arm64, which rejects numbers from 2^22 on) decodes it. Its known fields, and so the decoded message, are unchanged; the original bytes stay in the record's sanzu_raw metadata. A message with a non-minimal tag or length is re-encoded so whatever this says.").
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
	// reencoded: sanzu_protobuf_reencoded_total{reason}
	reencoded *service.MetricCounter
}

// largeField: from this field number on, a valid record is re-encoded without its unknown
// fields when drop_large_unknown_fields is set (hyperpb rejects numbers from 2^22 on after some
// fields; the native decoder hands numbers from 2^18 on to this path).
const largeField = 1 << 18

// encoding is what scan found in a valid encoding.
type encoding struct {
	large    bool // a field numbered largeField or more
	overlong bool // a non-minimal tag (end-group tags included) or length
}

// scan walks b, a valid encoding of md, as hyperpb reads it: every field at its top level, in
// a field of message type (md's, recursively) and in a group (unknown, at any depth). The
// content of an unknown length-delimited field is not read (neither decoder parses it); its
// tag and length are.
func scan(b []byte, md protoreflect.MessageDescriptor) (e encoding) {
	scanFields(b, md, 0, &e)
	return e
}

// scanFields walks the fields of b up to its end or, in a group (group > 0), up to the group's
// end-group tag, and returns the bytes read (-1: invalid, which proto.Unmarshal has excluded).
func scanFields(b []byte, md protoreflect.MessageDescriptor, group protowire.Number, e *encoding) int {
	all := len(b)
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return -1
		}
		e.large = e.large || num >= largeField
		e.overlong = e.overlong || n > protowire.SizeTag(num)
		b = b[n:]
		switch typ {
		case protowire.EndGroupType:
			if num != group {
				return -1
			}
			return all - len(b)
		case protowire.StartGroupType:
			n = scanFields(b, nil, num, e)
		case protowire.BytesType:
			var v []byte
			v, n = protowire.ConsumeBytes(b)
			if n < 0 {
				return -1
			}
			e.overlong = e.overlong || n-len(v) > protowire.SizeVarint(uint64(len(v)))
			if md != nil {
				if fd := md.Fields().ByNumber(num); fd != nil && fd.Kind() == protoreflect.MessageKind && scanFields(v, fd.Message(), 0, e) < 0 {
					return -1
				}
			}
		default:
			n = protowire.ConsumeFieldValue(num, typ, b)
		}
		if n < 0 {
			return -1
		}
		b = b[n:]
	}
	if group != 0 {
		return -1
	}
	return all
}

// withoutUnknown re-encodes b, a valid encoding of c.md, without its unknown fields: with
// minimal tags and lengths, as proto.Marshal writes every field (unknown fields it would copy
// as they were encoded, overlong tags included).
func (c *check) withoutUnknown(b []byte) ([]byte, error) {
	msg := dynamicpb.NewMessage(c.md)
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(b, msg); err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(msg)
}

func newCheck(conf *service.ParsedConfig, res *service.Resources) (service.BatchProcessor, error) {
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
	c := &check{name: name, md: md, drop: drop, reencoded: res.Metrics().NewCounter("sanzu_protobuf_reencoded_total", "reason")}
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
		} else if e := scan(b, c.md); e.overlong || (c.drop && e.large) {
			// A record proto.Unmarshal accepted re-encodes (no error is expected here); if it
			// did not, the record would go on unchanged, to the decoder, as before.
			if nb, err := c.withoutUnknown(b); err == nil {
				m.SetBytes(nb)
				reason := reasonLargeField
				if e.overlong {
					reason = reasonOverlong
				}
				c.reencoded.Incr(1, reason)
			}
		}
	}
	return []service.MessageBatch{batch}, nil
}

func (c *check) Close(context.Context) error { return nil }
