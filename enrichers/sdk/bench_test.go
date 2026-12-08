package sdk_test

import (
	"context"
	"fmt"
	"maps"
	"runtime"
	"strings"
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk"
)

const benchKeys = 50_000

type benchKey struct {
	Device sdk.IP `sanzu:"device"`
	Name   string `sanzu:"interface,norm=ifname"`
}

type benchOut struct {
	Description string   `sanzu:"description,highcard"`
	Site        string   `sanzu:"site"`
	Role        string   `sanzu:"role"`
	Type        string   `sanzu:"type"`
	Speed       uint64   `sanzu:"speed"`
	Tags        []string `sanzu:"tags"`
}

func benchDevice(i int) string { return fmt.Sprintf("::ffff:10.%d.%d.%d", i/48/250, i/48%250, 1) }
func benchIf(i int) string     { return fmt.Sprintf("Gi0/0/%d", i%48) }

type benchSource struct{ tags bool }

func (s benchSource) value(i int) benchOut {
	o := benchOut{
		Description: fmt.Sprintf("uplink to peer %06d", i), Site: fmt.Sprintf("site-%02d", i%40),
		Role: "edge", Type: "1000base-t", Speed: 1_000_000_000,
	}
	if s.tags {
		o.Tags = []string{"prod", "wan"}
	}
	return o
}

func (s benchSource) List(_ context.Context, emit func(benchKey, benchOut)) error {
	for i := range benchKeys {
		emit(benchKey{ip(benchDevice(i)), benchIf(i)}, s.value(i))
	}
	return nil
}

func (s benchSource) Lookup(context.Context, benchKey) (benchOut, error) { return s.value(1), nil }

type benchLookup struct{ s benchSource }

func (l benchLookup) Lookup(ctx context.Context, k benchKey) (benchOut, error) {
	return l.s.Lookup(ctx, k)
}

// coreRow is a normalized flow row as the processor receives it (43 columns).
func coreRow(i int) sdk.Row {
	r := sdk.Row{}
	for _, c := range sdk.CoreColumns {
		r[c] = int64(1)
	}
	j := (i * 7919) % benchKeys
	r["exporter_address"] = benchDevice(j)
	r["in_if_name"], r["out_if_name"] = benchIf(j), benchIf(j)
	r["in_if_index"], r["out_if_index"] = int64(j%48+1), int64(j%48+1)
	r["enrich_missing"] = []any{}
	return r
}

func benchRuntime(b *testing.B, source any, settings string) sdk.Runtime {
	sdk.Register(sdk.Def[struct{}, benchKey, benchOut]{
		Name: "bench",
		Bindings: []sdk.Binding{
			{Prefix: "in_if_nb_", Key: map[string]string{"device": "exporter_address", "interface": "in_if_name"}},
			{Prefix: "out_if_nb_", Key: map[string]string{"device": "exporter_address", "interface": "out_if_name"}},
		},
		New: func(struct{}) (any, error) { return source, nil },
	})
	b.Cleanup(func() { sdk.Unregister("bench") })
	dir := writeDirB(b, "bench:\n  enabled: true\n"+settings)
	rt, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { rt.Close(context.Background()) })
	return rt
}

func runBench(b *testing.B, rt sdk.Runtime, batch int) {
	ctx := context.Background()
	rows := make([]sdk.Row, 4096)
	for i := range rows {
		rows[i] = coreRow(i)
	}
	for i := 0; i < len(rows); i += batch { // warm: first list, columns present
		rt.ProcessBatch(ctx, rows[i:i+batch])
	}
	for i := 0; i < len(rows); i += batch {
		rt.ProcessBatch(ctx, rows[i:i+batch])
	}
	for _, r := range rows {
		if len(r["enrich_missing"].([]any)) != 0 || !strings.HasPrefix(r["out_if_nb_site"].(string), "site-") {
			b.Fatalf("not all hits: %v", r["enrich_missing"])
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	n := 0
	for b.Loop() {
		i := n % (len(rows) / batch) * batch
		rt.ProcessBatch(ctx, rows[i:i+batch])
		n++
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n*batch), "ns/flow")
}

// BenchmarkProcessBatchHit: listed enricher, 2 bindings x 6 outputs, 50k keys,
// every lookup a hit, the output columns already present in the row.
func BenchmarkProcessBatchHit(b *testing.B) {
	for _, batch := range []int{1, 1024} {
		b.Run(fmt.Sprintf("batch=%d", batch), func(b *testing.B) {
			runBench(b, benchRuntime(b, benchSource{tags: true}, ""), batch)
		})
	}
	b.Run("batch=1024/no-array-output", func(b *testing.B) {
		runBench(b, benchRuntime(b, benchSource{}, ""), 1024)
	})
}

// The same through the lookup cache (lookup-only enricher, warm).
func BenchmarkProcessBatchHitLookupCache(b *testing.B) {
	runBench(b, benchRuntime(b, benchLookup{benchSource{tags: true}}, "  source_rps: 1000000\n  wait_budget: 1s\n  wait_allowance: 1h\n"), 1024)
}

// A row as it really arrives has no output columns yet, so the map grows.
// Subtract BenchmarkRowCopy to get the enrichment cost.
func BenchmarkProcessFreshRow(b *testing.B) {
	rt := benchRuntime(b, benchSource{tags: true}, "")
	base := coreRow(1)
	rt.ProcessBatch(context.Background(), []sdk.Row{maps.Clone(base)})
	rows := []sdk.Row{nil}
	b.ReportAllocs()
	for b.Loop() {
		rows[0] = maps.Clone(base)
		rt.ProcessBatch(context.Background(), rows)
	}
}

var sink sdk.Row

func BenchmarkRowCopy(b *testing.B) {
	base := coreRow(1)
	b.ReportAllocs()
	for b.Loop() {
		sink = maps.Clone(base)
	}
}

type sixKey struct {
	Host sdk.IP `sanzu:"host"`
}

type sixOut struct {
	Name   string `sanzu:"name,highcard"`
	Site   string `sanzu:"site"`
	Role   string `sanzu:"role"`
	Tenant string `sanzu:"tenant"`
	Region string `sanzu:"region"`
	Type   string `sanzu:"type"`
}

type sixSource struct{ n int }

func (s sixSource) List(_ context.Context, emit func(sixKey, sixOut)) error {
	for i := range s.n {
		emit(sixKey{ip(fmt.Sprintf("10.%d.%d.%d", i>>16, i>>8&255, i&255))}, sixOut{
			Name: fmt.Sprintf("device-name-%07d", i), Site: fmt.Sprintf("site-%03d", i%200),
			Role: fmt.Sprintf("role-%d", i%8), Tenant: fmt.Sprintf("tenant-%d", i%50),
			Region: "eu-west", Type: "router",
		})
	}
	return nil
}

// TestBytesPerEntry measures the heap a listed entry with a 6-string Out costs
// (one high-cardinality string, five repeated ones) and checks that the
// max_bytes estimate is not far from it.
func TestBytesPerEntry(t *testing.T) {
	const n = 100_000
	registerDef(t, sdk.Def[struct{}, sixKey, sixOut]{
		Name: "t", Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"host": "src_addr"}}},
		New: func(struct{}) (any, error) { return sixSource{n}, nil },
	})
	heap := func() uint64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	before := heap()
	h := start(t, "")
	h.one("10.0.0.1") // waits for the list
	after := heap()
	sdk.Observe(h.rt)
	entries := h.metric("entries")
	real, estimate := float64(after-before)/entries, h.metric("bytes")/entries
	t.Logf("%.0f entries: %.0f bytes/entry on the heap, %.0f estimated", entries, real, estimate)
	if entries < n*9/10 || estimate < real*0.75 || estimate > real*1.35 {
		t.Errorf("the max_bytes estimate (%.0f) does not track the heap (%.0f)", estimate, real)
	}
	runtime.KeepAlive(h)
}
