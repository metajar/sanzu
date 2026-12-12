package golden

import (
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/jhump/protoreflect/desc/protoparse"
	"github.com/redpanda-data/benthos/v4/public/service"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// FuzzFlow: one flows-raw record (and a metadata variant) through both forms of the hot path,
// built once per fuzz worker with the fleet data; the outputs (bytes, errored flag, error text,
// metadata with the DLQ's sanzu_raw) must be equal, and so must the enrich metrics so far.
// Every record, malformed ones included: the decode_check step (sanzu_protobuf_check) keeps
// records the official protobuf runtime rejects away from hyperpb, which crashed the process on
// some (testdata/fuzz/FuzzFlow/b74655dc6eee0d8b) and gave history-dependent error texts.
//
// The official runtime (google.golang.org/protobuf) is the oracle for decoding: a record it
// rejects is errored in both forms with its error text; one it accepts is never errored at
// decode; sanzu_protobuf_check's re-encoding (overlong tags and lengths, large field numbers)
// changes nothing the protobuf processor decodes without the check (newDecodeOnly, both
// operators); and drop_large_unknown_fields (on) changes no record that decodes without it (a
// third and fourth pipeline with it off, run for records holding a field numbered 2^18 or more).
// Run: cd enrichers/build/connect && go test -run '^$' -fuzz FuzzFlow -fuzztime 10m ./golden/
// (without -fuzz it runs the seeds: part of make test).
func FuzzFlow(f *testing.F) {
	golden := goldenRaw(f)
	for i := 0; i < len(golden); i += 10 {
		f.Add(golden[i].raw, uint8(i))
	}
	gen := genInputs(f, 11, 300)
	for i, in := range gen {
		f.Add(in.raw, uint8(i*7))
	}

	root, _ := copyRoot(f)
	var mu sync.Mutex
	var ref, got []out
	refSend, refStop, refM := newPipelineAt(f, "1", "bloblang", root, func(o out) { mu.Lock(); ref = append(ref, o); mu.Unlock() })
	gotSend, gotStop, gotM := newPipelineAt(f, "1", "native", root, func(o out) { mu.Lock(); got = append(got, o); mu.Unlock() })
	var dref, dgot []out
	drefSend, drefStop, _ := newPipelineVars(f, "1", "bloblang", root, keepVar, func(o out) { mu.Lock(); dref = append(dref, o); mu.Unlock() })
	dgotSend, dgotStop, _ := newPipelineVars(f, "1", "native", root, keepVar, func(o out) { mu.Lock(); dgot = append(dgot, o); mu.Unlock() })
	f.Cleanup(func() { refStop(); gotStop(); drefStop(); dgotStop() })
	envelope := officialEnvelope(f, root)
	for i, in := range func() []rawIn { ins, _ := largeFieldRecords(f); return ins }() {
		f.Add(in.raw, uint8(i))
	}
	for i, in := range func() []rawIn { ins, _ := overlongRecords(f); return ins }() {
		f.Add(in.raw, uint8(i))
	}
	type decodeOnly struct{ alone, checked func([]byte) (out, error) }
	var dos []decodeOnly
	for _, op := range []string{"decode", "to_json"} {
		dos = append(dos, decodeOnly{newDecodeOnly(f, root, op, false), newDecodeOnly(f, root, op, true)})
	}

	f.Fuzz(func(t *testing.T, raw []byte, mv uint8) {
		in := rawIn{raw: raw, part: int(mv % 6), off: int64(mv) * 1000, key: "fuzz"}
		switch mv % 17 {
		case 1:
			in.part = nil
		case 2:
			in.off = nil
		case 3:
			in.part, in.off = "1", "0x2a"
		case 4:
			in.off = "x"
		case 5:
			in.off = uint64(3)
		case 6:
			in.preErr = true
		}
		mu.Lock()
		ref, got = ref[:0], got[:0]
		mu.Unlock()
		if err := refSend(service.MessageBatch{in.message()}); err != nil {
			t.Fatal(err)
		}
		if err := gotSend(service.MessageBatch{in.message()}); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(ref) != 1 || len(got) != 1 {
			t.Fatalf("%d / %d outputs", len(ref), len(got))
		}
		r, g := ref[0], got[0]
		if string(r.Body) != string(g.Body) || r.Errored != g.Errored || r.Err != g.Err || r.Meta != g.Meta {
			t.Fatalf("record %x (metadata %d) differs:\n  bloblang errored=%v %q meta=%q\n    %s\n  native   errored=%v %q meta=%q\n    %s",
				raw, mv, r.Errored, r.Err, r.Meta, r.Body, g.Errored, g.Err, g.Meta, g.Body)
		}
		if d := diffMetrics(refM.snapshot(), gotM.snapshot(), 5); len(d) > 0 {
			t.Fatalf("record %x (metadata %d): enrich metrics differ:\n  %s", raw, mv, strings.Join(d, "\n  "))
		}
		if in.preErr {
			return
		}
		decodeErr := func(o out) bool { return o.Errored && strings.HasPrefix(o.Err, "unmarshalling protobuf message") }
		err := proto.Unmarshal(append([]byte("\n"), raw...), dynamicpb.NewMessage(envelope))
		if err != nil {
			want := "unmarshalling protobuf message: 'sanzu.FlowEnvelope': " + strings.Replace(err.Error(), "proto:\u00a0", "proto: ", 1)
			if !r.Errored || r.Err != want {
				t.Fatalf("record %x: rejected by the official runtime (%s), but errored=%v %q", raw, want, r.Errored, r.Err)
			}
			return
		}
		if decodeErr(r) {
			t.Fatalf("record %x: valid protobuf (official runtime), but errored at decode: %s", raw, r.Err)
		}
		for _, d := range dos {
			a, err := d.alone(raw)
			if err != nil {
				t.Fatal(err)
			}
			if a.Errored {
				continue
			}
			c, err := d.checked(raw)
			if err != nil {
				t.Fatal(err)
			}
			if c.Errored || string(c.Body) != string(a.Body) {
				t.Fatalf("record %x: sanzu_protobuf_check changes the decoding:\n  alone   %s\n  checked %v %q %s", raw, a.Body, c.Errored, c.Err, c.Body)
			}
		}
		if !anyLargeField(append([]byte("\n"), raw...), 0) {
			return // drop_large_unknown_fields leaves it as it is
		}
		dref, dgot = dref[:0], dgot[:0]
		mu.Unlock()
		e1, e2 := drefSend(service.MessageBatch{in.message()}), dgotSend(service.MessageBatch{in.message()})
		mu.Lock()
		if e1 != nil || e2 != nil || len(dref) != 1 || len(dgot) != 1 {
			t.Fatalf("drop_large_unknown_fields: %v %v, %d / %d outputs", e1, e2, len(dref), len(dgot))
		}
		dr, dg := dref[0], dgot[0] // drop_large_unknown_fields off
		if string(dr.Body) != string(dg.Body) || dr.Errored != dg.Errored || dr.Err != dg.Err || dr.Meta != dg.Meta {
			t.Fatalf("record %x, drop_large_unknown_fields off: the forms differ:\n  bloblang %v %q %s\n  native   %v %q %s", raw, dr.Errored, dr.Err, dr.Body, dg.Errored, dg.Err, dg.Body)
		}
		if !decodeErr(dr) && (string(dr.Body) != string(r.Body) || dr.Errored != r.Errored || dr.Err != r.Err || dr.Meta != r.Meta) {
			t.Fatalf("record %x: drop_large_unknown_fields changes a record that decodes without it:\n  off %v %q %s\n  on  %v %q %s", raw, dr.Errored, dr.Err, dr.Body, r.Errored, r.Err, r.Body)
		}
	})
}

// officialEnvelope parses root/proto with protoparse (as connect's protobuf processor does)
// and returns sanzu.FlowEnvelope, for the official runtime.
func officialEnvelope(t testing.TB, root string) protoreflect.MessageDescriptor {
	p := protoparse.Parser{ImportPaths: []string{filepath.Join(root, "proto")}}
	fds, err := p.ParseFiles("sanzu_envelope.proto")
	if err != nil {
		t.Fatal(err)
	}
	m := fds[0].FindMessage("sanzu.FlowEnvelope")
	if m == nil {
		t.Fatal("sanzu.FlowEnvelope not found")
	}
	return m.UnwrapMessage()
}

// anyLargeField: whether b, read as protobuf, holds a field numbered 2^18 or more at any depth
// (length-delimited values are read as messages where they parse): a superset of the records
// sanzu_protobuf_check re-encodes.
func anyLargeField(b []byte, depth int) bool {
	for len(b) > 0 && depth < 20 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return false
		}
		if num >= 1<<18 {
			return true
		}
		b = b[n:]
		if typ == protowire.BytesType {
			v, n := protowire.ConsumeBytes(b)
			if n >= 0 && anyLargeField(v, depth+1) {
				return true
			}
		}
		if typ == protowire.StartGroupType {
			v, n := protowire.ConsumeGroup(num, b)
			if n >= 0 && anyLargeField(v, depth+1) {
				return true
			}
		}
		n = protowire.ConsumeFieldValue(num, typ, b)
		if n < 0 {
			return false
		}
		b = b[n:]
	}
	return false
}
