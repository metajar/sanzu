// Package perf measures the shipped enrichers together, with their shipped YAML
// (connect/enrichers), the NetBox test double's demo data and the demo customer
// list:
//
//	go test -run '^$' -bench . -cpu 4 ./perf/
//
// The figures are process CPU time, so they include the garbage collector's work
// on other cores. One flow per batch, as in the pipeline.
//
//   - DemoFlow: a new 45-column row each time (the pipeline's row with Kafka
//     provenance); subtract "off" (building it).
//   - ColumnsPresent: the runtime alone, on rows that already have the columns.
//     Here "all" is the sum of the three.
//   - RowGrowth: no enricher at all, only N assignments to a new row. The row is
//     a Go map; its 57th key makes it move to a table twice the size (rehash of
//     every key, ~4.9 KB more garbage). So a flow pays that once as soon as more
//     than 11 columns are added to it, whatever adds them: none of the three
//     shipped enrichers does alone (5, 10, 4), together they do (19). That is why
//     DemoFlow "all" costs more than the three added up.
package perf

import (
	"context"
	"fmt"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	_ "github.com/metajar/sanzu/enrichers/customer"
	_ "github.com/metajar/sanzu/enrichers/netbox"
	"github.com/metajar/sanzu/enrichers/netbox/netboxtest"
	"github.com/metajar/sanzu/enrichers/sdk"
)

const rowColumns = 45

// demoRows are normalized flows of the demo exporters between demo customers:
// every lookup of the three enrichers is a hit.
func demoRows() []sdk.Row {
	exporters := []struct {
		addr    string
		in, out uint32
	}{
		{"::ffff:192.168.1.1", 3, 7},
		{"::ffff:192.0.2.1", 1, 2},
		{"::ffff:10.255.0.1", 10, 20},
		{"2001:db8:ffff::10", 5, 6},
	}
	var rows []sdk.Row
	for n := range 64 {
		e := exporters[n%len(exporters)]
		row := sdk.Row{
			"exporter_address": e.addr, "in_if_index": e.in, "out_if_index": e.out,
			"src_addr": fmt.Sprintf("::ffff:10.0.0.%d", n+1), "dst_addr": fmt.Sprintf("::ffff:10.0.1.%d", n+1),
		}
		for c := range strings.FieldsSeq("time_received time_flow_start time_flow_end sampling_rate src_port dst_port src_as dst_as in_if_speed out_if_speed ip_version proto tcp_flags ip_tos forwarding_status bytes packets") {
			row[c] = int64(n)
		}
		for c := range strings.FieldsSeq("flow_type exporter_name exporter_site exporter_role in_if_name in_if_description in_if_boundary out_if_name out_if_description out_if_boundary src_country dst_country src_net_name src_net_site src_net_role src_net_tenant dst_net_name dst_net_site dst_net_role dst_net_tenant") {
			row[c] = "v"
		}
		row["kafka_partition"], row["kafka_offset"] = int64(n%24), int64(1_000_000+n)
		row["enrich_missing"] = []any{}
		rows = append(rows, row)
	}
	return rows
}

func runtimeWith(tb testing.TB, netbox string, enabled ...string) sdk.Runtime {
	tb.Helper()
	env := map[string]string{
		"SANZU_ENRICH_NETBOX_INTERFACE_IFINDEX_FIELD": "snmp_index",
		"SANZU_ENRICH_CUSTOMER_SOURCE":                "../../connect/data/customers.csv",
		"SANZU_ENRICH_CUSTOMER_OWN_RANGES":            "10.0.0.0/8",
	}
	for _, name := range enabled {
		p := "SANZU_ENRICH_" + strings.ToUpper(name) + "_"
		env[p+"ENABLED"], env[p+"URL"], env[p+"TOKEN"] = "true", netbox, "t"
	}
	rt, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: shippedConfig(tb), Env: func(k string) string { return env[k] }})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = rt.Close(context.Background()) })
	return rt
}

// shippedConfig copies the YAML of the three measured enrichers into a new
// directory. Not all of connect/enrichers: this test links only these three, and
// a new enricher's file there must not make it fail (an unknown name is an error).
func shippedConfig(tb testing.TB) string {
	tb.Helper()
	dir := tb.TempDir()
	for _, name := range three {
		data, err := os.ReadFile(filepath.Join("..", "..", "connect", "enrichers", name+".yaml"))
		if err != nil {
			tb.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name+".yaml"), data, 0o644); err != nil {
			tb.Fatal(err)
		}
	}
	return dir
}

func cpuNanos() int64 {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		panic(err)
	}
	return u.Utime.Nano() + u.Stime.Nano()
}

var three = []string{"netbox_device", "netbox_interface", "customer"}

var cases = []struct {
	name    string
	enabled []string
}{
	{"netbox_device", three[:1]},
	{"netbox_interface", three[1:2]},
	{"customer", three[2:]},
	{"all", three},
}

func netboxDouble(tb testing.TB) string {
	nb := httptest.NewServer(netboxtest.New(netboxtest.Options{Demo: true, Token: "t"}))
	tb.Cleanup(nb.Close)
	return nb.URL
}

// warm runs every demo row once (the first batch waits for the lists), checks
// that it was a hit and returns the rows, now holding the output columns.
func warm(tb testing.TB, rt sdk.Runtime) []sdk.Row {
	tb.Helper()
	rows := demoRows()
	for _, row := range rows {
		rt.ProcessBatch(context.Background(), []sdk.Row{row})
		if f := row["enrich_missing"].([]any); len(f) != 0 || len(row) != rowColumns+len(rt.Columns()) {
			tb.Fatalf("not a hit: %v", row)
		}
	}
	return rows
}

// run measures f and reports process CPU time per call.
func run(b *testing.B, f func(n int)) {
	b.ReportAllocs()
	cpu := cpuNanos()
	n := 0
	for b.Loop() {
		f(n % 64)
		n++
	}
	b.ReportMetric(float64(cpuNanos()-cpu)/float64(n), "cpu-ns/flow")
}

func BenchmarkDemoFlow(b *testing.B) {
	url, base := netboxDouble(b), demoRows()
	one := []sdk.Row{nil}
	b.Run("off", func(b *testing.B) {
		run(b, func(n int) { one[0] = maps.Clone(base[n]) })
	})
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			rt := runtimeWith(b, url, c.enabled...)
			warm(b, rt)
			run(b, func(n int) {
				one[0] = maps.Clone(base[n])
				rt.ProcessBatch(context.Background(), one)
			})
		})
	}
}

func BenchmarkColumnsPresent(b *testing.B) {
	url := netboxDouble(b)
	one := []sdk.Row{nil}
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			rt := runtimeWith(b, url, c.enabled...)
			rows := warm(b, rt)
			run(b, func(n int) {
				one[0] = rows[n]
				rt.ProcessBatch(context.Background(), one)
			})
		})
	}
}

var sink sdk.Row

func BenchmarkRowGrowth(b *testing.B) {
	base := demoRows()
	var v any = "x"
	for _, add := range []int{0, 5, 10, 11, 12, 19} {
		cols := make([]string, add)
		for i := range cols {
			cols[i] = fmt.Sprintf("added_column_%02d", i)
		}
		b.Run(fmt.Sprintf("add=%d", add), func(b *testing.B) {
			run(b, func(n int) {
				row := maps.Clone(base[n])
				for _, c := range cols {
					row[c] = v
				}
				sink = row
			})
		})
	}
}

// TestDemoFlowAllocs keeps the runtime's allocations per flow where they are: the
// copy of each non-empty array value (netbox_interface's tags, two bindings), and
// nothing that grows with the number of enrichers.
func TestDemoFlowAllocs(t *testing.T) {
	url := netboxDouble(t)
	want := map[string]float64{"netbox_device": 0, "netbox_interface": 4, "customer": 0, "all": 4}
	for _, c := range cases {
		rt := runtimeWith(t, url, c.enabled...)
		rows := warm(t, rt)
		one, n := []sdk.Row{nil}, 0
		got := testing.AllocsPerRun(2000, func() {
			one[0] = rows[n%len(rows)]
			rt.ProcessBatch(context.Background(), one)
			n++
		})
		if got != want[c.name] {
			t.Errorf("%s: %v allocations per flow, want %v", c.name, got, want[c.name])
		}
	}
}
