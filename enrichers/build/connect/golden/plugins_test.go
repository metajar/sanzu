package golden

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// pluginRoot is a /connect tree whose enrichers directory holds only customer.yaml (content
// given) and whose enrich_plugins.yaml skips the ClickHouse column check (no ClickHouse here).
func pluginRoot(t *testing.T, customer string) string {
	t.Helper()
	root, _ := copyRoot(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	enr := filepath.Join(root, "enrichers")
	must(os.RemoveAll(enr)) // connectRoot's own copy (a link would be removed, not followed)
	must(os.Mkdir(enr, 0o755))
	must(os.WriteFile(filepath.Join(enr, "customer.yaml"), []byte(customer), 0o644))
	procs := filepath.Join(root, "processors")
	src, err := filepath.EvalSymlinks(procs)
	must(err)
	must(os.Remove(procs))
	must(os.Mkdir(procs, 0o755))
	files, _ := filepath.Glob(filepath.Join(src, "*.yaml"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		must(err)
		if filepath.Base(f) == "enrich_plugins.yaml" {
			n := strings.Replace(string(b), "      dir: /connect/enrichers\n", "      dir: /connect/enrichers\n      clickhouse_check: false\n", 1)
			if n == string(b) {
				t.Fatal("enrich_plugins.yaml: sanzu_enrichers dir line not found")
			}
			b = []byte(n)
		}
		must(os.WriteFile(filepath.Join(procs, filepath.Base(f)), b, 0o644))
	}
	return root
}

// testCustomerEnricher enables the customer enricher (a CSV source) in both forms, waits until
// it has loaded its source, then compares the forms on ins (rows, flags, metric deltas).
func testCustomerEnricher(t *testing.T, ins []rawIn) {
	csv := filepath.Join(t.TempDir(), "customers.csv")
	if err := os.WriteFile(csv, []byte("prefix,customer_id,customer_name\n10.0.0.0/8,C-1,Own <Ten> & Co\n8.8.8.0/24,C-2,\"Goo, gle\"\nfd00::/8,C-6,Six é\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	root := pluginRoot(t, "customer:\n  enabled: true\n  config:\n    source: "+csv+"\n    own_ranges: 10.0.0.0/8,172.16.0.0/12\n")
	probe := rawIn{raw: goldenRaw(t)[2000].raw, part: 0, off: int64(1), key: "probe"} // src 10.1.2.3
	var ref, got []out
	var refM, gotM map[string]seriesRec
	start := time.Now()
	for _, mode := range modes {
		var outs []out
		send, stop, m := newPipelineAt(t, "1", mode, root, func(o out) { outs = append(outs, o) })
		deadline := time.Now().Add(30 * time.Second)
		for {
			outs = nil
			if err := send(service.MessageBatch{probe.message()}); err != nil {
				t.Fatal(err)
			}
			if len(outs) == 1 && bytes.Contains(outs[0].Body, []byte(`"src_customer_id":"C-1"`)) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: the customer enricher did not load its source: %s", mode, outs[0].Body)
			}
			time.Sleep(20 * time.Millisecond)
		}
		base := m.snapshot()
		outs = nil
		for next := 0; next < len(ins); next += 250 {
			mb := service.MessageBatch{}
			for _, in := range ins[next:min(next+250, len(ins))] {
				mb = append(mb, in.message())
			}
			if err := send(mb); err != nil {
				t.Fatal(err)
			}
		}
		stop()
		after := m.snapshot()
		for k, v := range base {
			a := after[k]
			a.Calls -= v.Calls
			a.Sum -= v.Sum
			after[k] = a
		}
		if mode == "bloblang" {
			ref, refM = outs, after
		} else {
			got, gotM = outs, after
		}
	}
	if len(ref) != len(ins) || len(got) != len(ins) {
		t.Fatalf("%d in, %d / %d out", len(ins), len(ref), len(got))
	}
	filled, bad := 0, 0
	for i := range ins {
		if bytes.Contains(ref[i].Body, []byte(`"src_customer_id":"C-`)) {
			filled++
		}
		if !bytes.Equal(ref[i].Body, got[i].Body) || ref[i].Err != got[i].Err || ref[i].Meta != got[i].Meta {
			if bad++; bad <= 3 {
				t.Errorf("record %d differs:\n  bloblang %s\n  native   %s", i, ref[i].Body, got[i].Body)
			}
		}
	}
	if filled < 100 {
		t.Errorf("only %d rows got a customer: the enricher did not run", filled)
	}
	// Each run loads the source itself, one run after the other: the load times the age gauges imply differ by up to
	// the time both runs took (more than 5 s on a loaded host).
	if d := diffMetrics(refM, gotM, 5+time.Since(start).Seconds()); len(d) > 0 {
		t.Errorf("enrich metrics differ:\n  %s", strings.Join(d, "\n  "))
	}
}
