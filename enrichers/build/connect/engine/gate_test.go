package engine

// The hit-path gate (design 4.5): the `sanzu_enrichers` processor running a
// listed enricher (2 bindings, 5 outputs, every lookup a hit) must cost at most
// 3 µs per flow more than a Bloblang `mutation` with a literal map, built the way
// connect/processors/interface.yaml does it, that writes the same columns.
// Both run in-process on the same rows and keys, one message per batch (the
// pipeline's default). tests/enrichers_gate.sh runs it (SANZU_GATE=1, no -race);
// BenchmarkHitPath gives the same figures with `go test -bench`.

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/metajar/sanzu/enrichers/sdk"
)

const (
	gateExporters  = 100
	gateInterfaces = 100 // per exporter: 10,000 table entries
	gateRows       = 4096
	gateMargin     = 3000 // ns per flow
	gateRuns       = 5
)

type gateConfig struct{}

type gateKey struct {
	Device  sdk.IP `sanzu:"device"`
	IfIndex uint64 `sanzu:"ifindex"`
}

type gateOut struct {
	Name        string   `sanzu:"name"`
	Description string   `sanzu:"description,highcard"`
	Speed       uint64   `sanzu:"speed"`
	Type        string   `sanzu:"type"`
	Tags        []string `sanzu:"tags"`
}

func gateAddress(e int) string { return fmt.Sprintf("::ffff:10.0.%d.%d", e/250, e%250+1) }

func gateValue(e, i int) gateOut {
	return gateOut{
		Name:        fmt.Sprintf("xe-0/0/%d", i),
		Description: fmt.Sprintf("uplink %d of router %d", i, e),
		Speed:       10_000_000_000,
		Type:        "10gbase-x-sfpp",
		Tags:        []string{"transit", "edge"},
	}
}

type gateSource struct{}

func (gateSource) List(_ context.Context, emit func(gateKey, gateOut)) error {
	for e := range gateExporters {
		ip, err := sdk.ParseIP(gateAddress(e))
		if err != nil {
			return err
		}
		for i := 1; i <= gateInterfaces; i++ {
			emit(gateKey{Device: ip, IfIndex: uint64(i)}, gateValue(e, i))
		}
	}
	return nil
}

func init() {
	sdk.Register(sdk.Def[gateConfig, gateKey, gateOut]{
		Name: "gate_iface",
		Doc:  "hit-path gate (test only)",
		Bindings: []sdk.Binding{
			{Prefix: "in_if_gate_", Key: map[string]string{"device": "exporter_address", "ifindex": "in_if_index"}},
			{Prefix: "out_if_gate_", Key: map[string]string{"device": "exporter_address", "ifindex": "out_if_index"}},
		},
		New: func(gateConfig) (any, error) { return gateSource{}, nil },
	})
}

// gateMapping is the stock-Connect way to the same columns: a literal map keyed
// "<exporter_address>/<ifindex>" and a mutation.
func gateMapping() string {
	var b strings.Builder
	b.WriteString("map gate_lookup {\n  root = {\n")
	for e := range gateExporters {
		for i := 1; i <= gateInterfaces; i++ {
			v := gateValue(e, i)
			j, _ := json.Marshal(map[string]any{"name": v.Name, "description": v.Description, "speed": v.Speed, "type": v.Type, "tags": v.Tags})
			fmt.Fprintf(&b, "    %q: %s,\n", fmt.Sprintf("%s/%d", gateAddress(e), i), j)
		}
	}
	b.WriteString("  }.get(this)\n}\n")
	// get() treats "." as a path separator: escape "~" and "." in the key.
	b.WriteString(`let k = this.exporter_address.replace_all("~", "~0").replace_all(".", "~1") + "/"
let i = ($k + this.in_if_index.string()).apply("gate_lookup")
let o = ($k + this.out_if_index.string()).apply("gate_lookup")
`)
	for _, side := range []struct{ prefix, v string }{{"in_if_gate_", "$i"}, {"out_if_gate_", "$o"}} {
		for _, f := range []string{"name", "description", "speed", "type", "tags"} {
			fmt.Fprintf(&b, "root.%s%s = %s.%s\n", side.prefix, f, side.v, f)
		}
	}
	return b.String()
}

// gateInput: normalized rows (the 43 columns of pipeline.yaml's normalize step).
func gateInput() []map[string]any {
	r := rand.New(rand.NewPCG(1, 2))
	rows := make([]map[string]any, gateRows)
	for n := range rows {
		row := map[string]any{
			"exporter_address": gateAddress(r.IntN(gateExporters)),
			"in_if_index":      uint32(r.IntN(gateInterfaces) + 1),
			"out_if_index":     uint32(r.IntN(gateInterfaces) + 1),
			"src_addr":         "::ffff:10.1.2.3", "dst_addr": "::ffff:203.0.113.9",
			"enrich_missing": []any{},
		}
		for _, c := range strings.Fields("time_received time_flow_start time_flow_end sampling_rate src_port dst_port src_as dst_as in_if_speed out_if_speed ip_version proto tcp_flags ip_tos forwarding_status bytes packets") {
			row[c] = int64(n)
		}
		for _, c := range strings.Fields("flow_type exporter_name exporter_site exporter_role in_if_name in_if_description in_if_boundary out_if_name out_if_description out_if_boundary src_country dst_country src_net_name src_net_site src_net_role src_net_tenant dst_net_name dst_net_site dst_net_role dst_net_tenant") {
			row[c] = "v"
		}
		rows[n] = row
	}
	return rows
}

type gateRunner struct {
	rows []map[string]any
	run  func(*service.Message) *service.Message // nil = baseline: only build the message
}

// message is a fresh copy of row n, as the previous processor would hand it over.
func (g gateRunner) message(n int) *service.Message {
	m := service.NewMessage(nil)
	row := maps.Clone(g.rows[n%len(g.rows)])
	row["enrich_missing"] = []any{}
	m.SetStructuredMut(row)
	return m
}

func (g gateRunner) bench(b *testing.B) {
	b.ReportAllocs()
	for n := 0; b.Loop(); n++ {
		m := g.message(n)
		if g.run != nil {
			g.run(m)
		}
	}
}

// gateSetup builds both runners and checks that they write the same row.
func gateSetup(tb testing.TB) (base, literal, enricher gateRunner) {
	tb.Helper()
	if got := len(gateInput()[0]); got != 43 {
		tb.Fatalf("gate rows have %d columns, want 43", got)
	}
	rows := gateInput()

	exec, err := bloblang.Parse(gateMapping())
	if err != nil {
		tb.Fatal(err)
	}

	dir := tb.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "gate_iface.yaml"), []byte("gate_iface:\n  enabled: true\n"), 0o600); err != nil {
		tb.Fatal(err)
	}
	conf, err := spec().ParseYAML(fmt.Sprintf("dir: %q\nclickhouse_check: false\n", dir), nil)
	if err != nil {
		tb.Fatal(err)
	}
	proc, err := newProcessor(conf, service.MockResources())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = proc.Close(context.Background()) })

	base = gateRunner{rows: rows}
	literal = gateRunner{rows: rows, run: func(m *service.Message) *service.Message {
		out, err := m.BloblangMutate(exec)
		if err != nil {
			tb.Fatal(err)
		}
		return out
	}}
	enricher = gateRunner{rows: rows, run: func(m *service.Message) *service.Message {
		out, err := proc.ProcessBatch(context.Background(), service.MessageBatch{m})
		if err != nil {
			tb.Fatal(err)
		}
		return out[0][0]
	}}

	// The first batch waits for the first full list. Same rows out of both, and
	// every lookup a hit.
	for n := range gateRows {
		var got [2]any
		for i, r := range []gateRunner{literal, enricher} {
			b, err := r.run(r.message(n)).AsBytes()
			if err != nil {
				tb.Fatal(err)
			}
			if err := json.Unmarshal(b, &got[i]); err != nil {
				tb.Fatal(err)
			}
		}
		if !reflect.DeepEqual(got[0], got[1]) {
			tb.Fatalf("row %d differs:\nliteral map %v\nsdk         %v", n, got[0], got[1])
		}
		row := got[1].(map[string]any)
		if row["in_if_gate_name"] == "" || row["out_if_gate_name"] == "" || len(row["enrich_missing"].([]any)) != 0 {
			tb.Fatalf("row %d is not a hit: %v", n, row)
		}
	}
	return base, literal, enricher
}

func BenchmarkHitPath(b *testing.B) {
	base, literal, enricher := gateSetup(b)
	b.Run("baseline", base.bench)
	b.Run("literal_map", literal.bench)
	b.Run("sdk", enricher.bench)
}

func TestHitPathGate(t *testing.T) {
	if os.Getenv("SANZU_GATE") == "" {
		t.Skip("timing gate: run tests/enrichers_gate.sh")
	}
	runners := [3]gateRunner{}
	runners[0], runners[1], runners[2] = gateSetup(t)
	// Interleaved runs, best of each: other load on the host only ever adds time.
	best := [3]float64{}
	for range gateRuns {
		for i, r := range runners {
			res := testing.Benchmark(r.bench)
			if ns := float64(res.T.Nanoseconds()) / float64(res.N); best[i] == 0 || ns < best[i] {
				best[i] = ns
			}
		}
	}
	base, literal, enricher := best[0], best[1], best[2]
	fmt.Printf("hit path, µs/flow: building the row %.2f; literal map +%.2f; sdk +%.2f; sdk - literal map %.2f (limit %.2f)\n",
		base/1000, (literal-base)/1000, (enricher-base)/1000, (enricher-literal)/1000, float64(gateMargin)/1000)
	if enricher > literal+gateMargin {
		t.Errorf("sdk hit path is %.2f µs/flow slower than the literal map, limit %.2f", (enricher-literal)/1000, float64(gateMargin)/1000)
	}
}
