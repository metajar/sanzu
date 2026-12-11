package golden

import (
	"strings"
	"sync"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// FuzzFlow: one flows-raw record (and a metadata variant) through both forms of the hot path,
// built once per fuzz worker with the fleet data; the outputs (bytes, errored flag, error text,
// metadata with the DLQ's sanzu_raw) must be equal, and so must the enrich metrics so far.
// Every record, malformed ones included: the decode_check step (sanzu_protobuf_check) keeps
// records the official protobuf runtime rejects away from hyperpb, which crashed the process on
// some (testdata/fuzz/FuzzFlow/b74655dc6eee0d8b) and gave history-dependent error texts.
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
	f.Cleanup(func() { refStop(); gotStop() })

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
	})
}
