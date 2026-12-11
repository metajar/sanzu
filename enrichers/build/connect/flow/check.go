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
		)
}

func init() {
	if err := service.RegisterBatchProcessor(CheckName, checkSpec(), newCheck); err != nil {
		panic(err)
	}
}

type check struct {
	name string
	pool sync.Pool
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
	c := &check{name: name}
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
		}
	}
	return []service.MessageBatch{batch}, nil
}

func (c *check) Close(context.Context) error { return nil }
