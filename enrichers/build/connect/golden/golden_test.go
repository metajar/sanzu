// Package golden pins the exact output of the real Connect pipeline (decode, normalize, enrich,
// compact) for a fixed set of flows-raw records, so that a rewrite of any stage on the hot path
// (protobuf decode, the normalize mapping, enrich_* resources, serialization) cannot change a
// stored row unnoticed.
//
// Nothing is copied: the test reads the `pipeline:` section of connect/pipeline-exactly-once.yaml
// and the processor resources connect/processors/*.yaml as shipped, and builds them with the
// Sanzu component set (the same packages as cmd/sanzu-connect) through the public
// service.StreamBuilder. Only the Kafka input and the outputs are replaced: records go in through a
// producer func carrying the metadata kafka_franz sets, and the output is a consumer func that
// captures each message after `compact`.
//
// Hermetic: the enrichment data is testdata/fleet/gen (the loadtest fleet at a fixed seed, plus
// the shipped synthetic geoip), the input is testdata/flows-raw.jsonl, no network, no Docker, no
// clock (every time field comes from the input). Regenerate both with testdata/gen_testdata.py,
// then `go test ./golden/ -update` and review the golden.jsonl diff.
package golden

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	// The component set of cmd/sanzu-connect (keep in step with its imports).
	_ "github.com/redpanda-data/connect/v4/public/components/io"
	_ "github.com/redpanda-data/connect/v4/public/components/kafka"
	_ "github.com/redpanda-data/connect/v4/public/components/maxmind"
	_ "github.com/redpanda-data/connect/v4/public/components/prometheus"
	_ "github.com/redpanda-data/connect/v4/public/components/pure"
	_ "github.com/redpanda-data/connect/v4/public/components/pure/extended"

	_ "github.com/metajar/sanzu/enrichers/build/connect/engine"
	_ "github.com/metajar/sanzu/enrichers/build/connect/flow"
	_ "github.com/metajar/sanzu/enrichers/build/connect/sink"
	_ "github.com/metajar/sanzu/enrichers/customer"
	_ "github.com/metajar/sanzu/enrichers/netbox"
	_ "github.com/metajar/sanzu/enrichers/remote"
	"github.com/metajar/sanzu/enrichers/sdk"
)

var update = flag.Bool("update", false, "rewrite testdata/golden.jsonl from the current pipeline output")

const topic = "flows-raw"

type input struct {
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Key       string `json:"key"`
	Hex       string `json:"hex"`
	raw       []byte
}

// out is one message as the output stage sees it.
type out struct {
	Body    []byte
	Errored bool
	Err     string
	// metadata the output reads
	Partition, Offset, Key, SanzuRaw *string
	// all metadata, sorted "key=type:value" lines (the differential test compares it)
	Meta string
}

func repoRoot(t testing.TB) string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate the test file")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", ".."))
}

func readInputs(t testing.TB) []input {
	f, err := os.Open("testdata/flows-raw.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var ins []input
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var in input
		if err := json.Unmarshal(sc.Bytes(), &in); err != nil {
			t.Fatal(err)
		}
		if in.raw, err = hex.DecodeString(in.Hex); err != nil {
			t.Fatal(err)
		}
		ins = append(ins, in)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return ins
}

// connectRoot builds the tree the configs expect at /connect (their paths are absolute): the
// repo's proto, processors and enrichers, and the fleet data in place of data/gen.
func connectRoot(t testing.TB, repo string) string {
	root := t.TempDir()
	gen, err := filepath.Abs("testdata/fleet/gen")
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []string{"proto", "processors"} {
		must(os.Symlink(filepath.Join(repo, "connect", d), filepath.Join(root, d)))
	}
	// connect/enrichers, less the enrichers this test binary does not register (its component
	// set is fixed here; tests/enrichers_newcomer.sh scaffolds a new one into the checkout)
	enr := filepath.Join(root, "enrichers")
	must(os.Mkdir(enr, 0o755))
	known := map[string]bool{}
	for _, n := range sdk.Registered() {
		known[n] = true
	}
	src := filepath.Join(repo, "connect", "enrichers")
	es, err := os.ReadDir(src)
	must(err)
	for _, e := range es {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		must(err)
		if strings.HasSuffix(e.Name(), ".yaml") && !known[enricherName(b)] {
			continue
		}
		must(os.WriteFile(filepath.Join(enr, e.Name()), b, 0o644))
	}
	must(os.MkdirAll(filepath.Join(root, "data"), 0o755))
	must(os.Symlink(gen, filepath.Join(root, "data", "gen")))
	return root
}

// enricherName is the top-level key of a connect/enrichers file (its enricher's name).
func enricherName(b []byte) string {
	for _, l := range strings.Split(string(b), "\n") {
		if l == "" || l[0] == '#' || l[0] == ' ' {
			continue
		}
		return strings.TrimSuffix(strings.TrimSpace(l), ":")
	}
	return ""
}

// pipelineSection returns the text of the top-level `pipeline:` key of the config.
func pipelineSection(t testing.TB, cfg string) string {
	lines := strings.Split(cfg, "\n")
	start := -1
	for i, l := range lines {
		if l == "pipeline:" {
			start = i
			continue
		}
		if start >= 0 && l != "" && l[0] != ' ' && l[0] != '#' {
			return strings.Join(lines[start:i], "\n") + "\n"
		}
	}
	t.Fatal("no pipeline: section in pipeline-exactly-once.yaml")
	return ""
}

// The two forms of the pipeline's hot path (connect/processors/flow.yaml, CONNECT_PIPELINE).
var modes = []string{"bloblang", "native"}

// protobufOp is the protobuf operator of the Bloblang path's decode step: decode (Connect), or
// to_json (Bento's; the differential test runs it in Connect too).
var protobufOp = "decode"

// noLint builds the pipeline without config linting, as Connect runs with --chilled (a broken
// data file is then a runtime error of its enrich_* core, not a start-up error).
var noLint bool

// run feeds the inputs through the real pipeline (CONNECT_PIPELINE=mode) in batches of `batch`
// (consecutive records) and returns every output message in the order received, and the
// sanzu_enrich_* / sanzu_flow_* metric calls. withMeta=false leaves out the kafka_* metadata
// (the unit-test path).
func run(t *testing.T, mode string, ins []input, batch int, withMeta bool) ([]out, map[string]seriesRec) {
	var got []out
	send, stop, m := newPipeline(t, "1", mode, func(o out) { got = append(got, o) })
	for next := 0; next < len(ins); {
		end := min(next+batch, len(ins))
		if err := send(batchOf(ins[next:end], withMeta)); err != nil {
			t.Fatal(err)
		}
		next = end
	}
	stop()
	return got, m.snapshot()
}

// batchOf makes one input batch, with the metadata kafka_franz sets unless withMeta is false.
func batchOf(ins []input, withMeta bool) service.MessageBatch {
	mb := make(service.MessageBatch, 0, len(ins))
	for _, in := range ins {
		m := service.NewMessage(append([]byte(nil), in.raw...))
		if withMeta {
			m.MetaSetMut("kafka_partition", in.Partition) // franz: int
			m.MetaSetMut("kafka_offset", in.Offset)       // franz: int64
			m.MetaSetMut("kafka_key", in.Key)
			m.MetaSetMut("kafka_topic", topic)
		}
		mb = append(mb, m)
	}
	return mb
}

// newPipeline builds the real pipeline (CONNECT_THREADS=threads, CONNECT_PIPELINE=mode) and
// starts it. send blocks until the batch has gone through the whole pipeline and out; sink (may
// be nil) sees every output message, from one goroutine at a time per thread (the test uses one
// thread). stop drains it. m records the enrich and fallback metrics.
func newPipeline(t testing.TB, threads, mode string, sink func(out)) (send func(service.MessageBatch) error, stop func(), m *capture) {
	return newPipelineAt(t, threads, mode, connectRoot(t, repoRoot(t)), sink)
}

// TestMain: the enrichers' switches are read from the process environment (the engine's
// os.Getenv). Every enricher in connect/enrichers is off, whatever its default (a newly
// scaffolded one is on: tests/enrichers_newcomer.sh); the tests enable an enricher only through
// its own file (plugins_test.go).
func TestMain(m *testing.M) {
	files, _ := filepath.Glob(filepath.Join("..", "..", "..", "..", "connect", "enrichers", "*.yaml"))
	re := regexp.MustCompile(`\$\{(SANZU_ENRICH_[A-Z0-9_]+_ENABLED):`)
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			panic(err)
		}
		for _, sm := range re.FindAllSubmatch(b, -1) {
			os.Setenv(string(sm[1]), "false")
		}
	}
	if os.Getenv("SANZU_ENRICH_CUSTOMER_ENABLED") != "false" {
		panic("TestMain: no enricher switches found in connect/enrichers")
	}
	os.Exit(m.Run())
}

// newPipelineAt is newPipeline with the /connect tree at root (connectRoot or a copy of it).
func newPipelineAt(t testing.TB, threads, mode, root string, sink func(out)) (send func(service.MessageBatch) error, stop func(), m *capture) {
	return newPipelineVars(t, threads, mode, root, nil, sink)
}

// newPipelineVars is newPipelineAt with more variables for the configs (extra).
func newPipelineVars(t testing.TB, threads, mode, root string, extra map[string]string, sink func(out)) (send func(service.MessageBatch) error, stop func(), m *capture) {
	repo := repoRoot(t)
	// The pipeline's own variables go through the builder (not the process environment), so
	// pipelines can be built in parallel; the rest come from the environment (TestMain).
	vars := map[string]string{
		"CONNECT_PIPELINE":        mode,
		"SANZU_PROTOBUF_OPERATOR": protobufOp,
		"CONNECT_THREADS":         threads, // golden: 1 thread, output order = input order
	}
	maps.Copy(vars, extra)
	captureID := newCaptureID()
	rewrite := func(s string) string { return strings.ReplaceAll(s, "/connect/", root+"/") }

	cfg, err := os.ReadFile(filepath.Join(repo, "connect", "pipeline-exactly-once.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	sb := service.NewStreamBuilder()
	sb.SetEnvVarLookupFunc(func(k string) (string, bool) {
		if v, ok := vars[k]; ok {
			return v, true
		}
		return os.LookupEnv(k)
	})
	if noLint {
		sb.DisableLinting()
	}
	// StreamBuilder brokers the producer/consumer funcs with the config's input and output, and
	// the default ones are stdin/stdout: pin them to an idle inproc input and a drop output.
	if err := sb.SetYAML("input:\n  inproc: golden_unused\noutput:\n  drop: {}\n" + rewrite(pipelineSection(t, string(cfg)))); err != nil {
		t.Fatalf("pipeline: %v", err)
	}
	if err := sb.SetLoggerYAML(`level: NONE`); err != nil {
		t.Fatal(err)
	}
	if err := sb.SetMetricsYAML("golden_capture: {id: \"" + captureID + "\"}"); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(root, "processors", "*.yaml"))
	sort.Strings(files)
	if !slices.Contains(files, filepath.Join(root, "processors", "flow.yaml")) {
		t.Fatalf("expected the processor resources (flow.yaml), found %v", files)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := sb.AddResourcesYAML(rewrite(string(b))); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
	}

	sendFn, err := sb.AddBatchProducerFunc()
	if err != nil {
		t.Fatal(err)
	}
	if err := sb.AddBatchConsumerFunc(func(_ context.Context, b service.MessageBatch) error {
		if sink == nil {
			return nil
		}
		for _, m := range b {
			o := out{}
			body, err := m.AsBytes()
			if err != nil {
				return err
			}
			o.Body = append([]byte(nil), body...)
			if e := m.GetError(); e != nil {
				o.Errored, o.Err = true, e.Error()
			}
			str := func(k string) *string {
				if v, ok := m.MetaGetMut(k); ok {
					s := fmt.Sprintf("%v", v)
					return &s
				}
				return nil
			}
			o.Partition, o.Offset, o.Key = str("kafka_partition"), str("kafka_offset"), str("kafka_key")
			if v, ok := m.MetaGetMut("sanzu_raw"); ok {
				var h string
				switch r := v.(type) {
				case []byte:
					h = hex.EncodeToString(r)
				case string:
					h = hex.EncodeToString([]byte(r))
				default:
					return fmt.Errorf("sanzu_raw is %T", v)
				}
				o.SanzuRaw = &h
			}
			var meta []string
			_ = m.MetaWalkMut(func(k string, v any) error {
				if b, ok := v.([]byte); ok {
					v = hex.EncodeToString(b)
				}
				meta = append(meta, fmt.Sprintf("%s=%T:%v", k, v, v))
				return nil
			})
			sort.Strings(meta)
			o.Meta = strings.Join(meta, "\n")
			sink(o)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := sb.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	m = takeCapture(captureID)
	if m == nil {
		t.Fatal("the golden_capture metrics exporter was not built")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	errc := make(chan error, 1)
	go func() { errc <- stream.Run(ctx) }()
	send = func(mb service.MessageBatch) error { return sendFn(ctx, mb) }
	stop = func() {
		defer cancel()
		if err := stream.StopWithin(2 * time.Minute); err != nil {
			t.Fatalf("stop: %v", err)
		}
		if err := <-errc; err != nil {
			t.Fatalf("run: %v", err)
		}
	}
	return send, stop, m
}

func jstr(s string) string { b, _ := json.Marshal(s); return string(b) }

func jptr(p *string) string {
	if p == nil {
		return "null"
	}
	return jstr(*p)
}

// line renders one message: errored rows carry their (arbitrary) bytes as hex, good rows the
// exact JSON bytes of the row.
func line(i int, o out) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, `{"i":%d,"errored":%t,"error":%s,"kafka_partition":%s,"kafka_offset":%s,"kafka_key":%s,"sanzu_raw":%s,`,
		i, o.Errored, jstr(o.Err), jptr(o.Partition), jptr(o.Offset), jptr(o.Key), jptr(o.SanzuRaw))
	if o.Errored {
		fmt.Fprintf(&sb, `"body_hex":%s}`, jstr(hex.EncodeToString(o.Body)))
	} else {
		fmt.Fprintf(&sb, `"row":%s}`, o.Body)
	}
	return sb.String()
}

func render(outs []out) []byte {
	var b bytes.Buffer
	for i, o := range outs {
		b.WriteString(line(i, o))
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// flowsColumns reads the column set of sanzu.flows from the migration that creates it.
func flowsColumns(t testing.TB, repo string) map[string]bool {
	b, err := os.ReadFile(filepath.Join(repo, "clickhouse", "migrations", "0001_flows.sql"))
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	i := strings.Index(s, "CREATE TABLE IF NOT EXISTS sanzu.flows_local")
	j := strings.Index(s[i:], "\n)\n")
	if i < 0 || j < 0 {
		t.Fatal("cannot find flows_local in 0001_flows.sql")
	}
	cols := map[string]bool{}
	for _, l := range strings.Split(s[i:i+j], "\n")[2:] {
		if f := strings.Fields(l); len(f) >= 2 {
			cols[f[0]] = true
		}
	}
	if len(cols) != 43 {
		t.Fatalf("0001_flows.sql: parsed %d columns, want 43", len(cols))
	}
	return cols
}

func TestGolden(t *testing.T) {
	ins := readInputs(t)
	if len(ins) < 2000 {
		t.Fatalf("testdata has %d records, want >= 2000", len(ins))
	}
	repo := repoRoot(t)
	cols := flowsColumns(t, repo)
	// Provenance columns of 0200_provenance.sql: set by normalize from the kafka metadata.
	want := map[bool]map[string]bool{false: {}, true: {"kafka_partition": true, "kafka_offset": true}}
	for c := range cols {
		want[false][c], want[true][c] = true, true
	}

	// The reference (CONNECT_PIPELINE=bloblang) first: the native form must give the same bytes,
	// the same metric calls, and handle the records itself.
	var refMetrics map[string]seriesRec
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			outs, metrics := run(t, mode, ins, 250, true)
			if mode == "bloblang" {
				refMetrics = metrics
			} else {
				checkNative(t, ins, outs, refMetrics, metrics)
				checkCoverage(t, ins, outs)
			}
			checkGolden(t, mode, ins, outs, want)
		})
	}
}

// checkCoverage: the native form handles at least 99.9 % of the golden records that do not
// error (every generated record and every storable hand-made one) itself, so that handing
// records to flow_bloblang cannot hide a native path that does little; and it hands over
// exactly the expected erroring ones (deliberately malformed edge cases, which go to the DLQ in
// both forms). The fallback counter does not say which records it counted, so the two sets run
// apart. outs: the golden outputs (the same in both forms).
func checkCoverage(t *testing.T, ins []input, outs []out) {
	t.Helper()
	var ok, bad []input
	for i, o := range outs {
		if o.Errored {
			bad = append(bad, ins[i])
		} else {
			ok = append(ok, ins[i])
		}
	}
	sum := func(fb map[string]int) (n int) {
		for _, v := range fb {
			n += v
		}
		return n
	}
	_, m := run(t, "native", ok, 250, true)
	fbOK := fallbacks(m)
	t.Logf("native: %d of the %d records that do not error handed to flow_bloblang %v", sum(fbOK), len(ok), fbOK)
	if sum(fbOK) > len(ok)/1000 {
		t.Errorf("native form handed %d of the %d records that do not error to flow_bloblang (%v), want <= 0.1 %% (%d)", sum(fbOK), len(ok), fbOK, len(ok)/1000)
	}
	// the erroring golden records: 6 the official protobuf runtime rejects, 5 with a value
	// normalize rejects (an address of the wrong length, ...)
	want := map[string]int{"decode": 6, "value": 5}
	_, m = run(t, "native", bad, 250, true)
	fbBad := fallbacks(m)
	for k, v := range fbBad {
		if v == 0 {
			delete(fbBad, k)
		}
	}
	if len(bad) != sum(want) || !maps.Equal(fbBad, want) {
		t.Errorf("erroring golden records: %d, handed to flow_bloblang %v; want %d, %v", len(bad), fbBad, sum(want), want)
	}
}

// checkNative: the native form ran its records itself (sanzu_flow_fallback_total) and made the
// same enrich metric calls as the Bloblang form.
func checkNative(t *testing.T, ins []input, outs []out, ref, got map[string]seriesRec) {
	t.Helper()
	fb := fallbacks(got)
	errored, total := 0, 0
	for _, o := range outs {
		if o.Errored {
			errored++
		}
	}
	for _, n := range fb {
		total += n
	}
	t.Logf("native: %d records, %d handed to flow_bloblang %v (%d errored there)", len(ins), total, fb, errored)
	// the generated part of the input (the first 2,000 records) and the hand-made rows that do
	// not error are handled natively, within 0.1 %
	if total-errored > len(ins)/1000 {
		t.Errorf("native form handed %d non-failing records to flow_bloblang (%v), allowed %d", total-errored, fb, len(ins)/1000)
	}
	if ref != nil {
		if d := diffMetrics(ref, got, 5); len(d) > 0 {
			t.Errorf("enrich metrics differ between the two forms:\n  %s", strings.Join(d, "\n  "))
		}
	}
}

func checkGolden(t *testing.T, mode string, ins []input, outs []out, want map[bool]map[string]bool) {
	if len(outs) != len(ins) {
		t.Fatalf("%d records in, %d messages out", len(ins), len(outs))
	}

	// Structural checks (independent of the golden file).
	errored := 0
	for i, o := range outs {
		in := ins[i]
		if o.Key == nil || *o.Key != in.Key || o.Partition == nil || *o.Partition != fmt.Sprint(in.Partition) ||
			o.Offset == nil || *o.Offset != fmt.Sprint(in.Offset) {
			t.Fatalf("message %d: output is not the record %d:%d (order or metadata changed)", i, in.Partition, in.Offset)
		}
		if o.Errored {
			errored++
			if o.SanzuRaw == nil || *o.SanzuRaw != in.Hex {
				t.Errorf("message %d: errored but sanzu_raw is not the original record", i)
			}
			if !bytes.Equal(o.Body, in.raw) {
				t.Errorf("message %d: errored but the body is not the original record (dlq_restore)", i)
			}
			if o.Err == "" {
				t.Errorf("message %d: errored without an error text", i)
			}
			continue
		}
		if o.SanzuRaw != nil {
			t.Errorf("message %d: good row still holds sanzu_raw", i)
		}
		var row map[string]any
		if err := json.Unmarshal(o.Body, &row); err != nil {
			t.Fatalf("message %d: not a JSON object: %v: %q", i, err, o.Body)
		}
		for k := range row {
			if !want[true][k] {
				t.Errorf("message %d: key %q is not a sanzu.flows column", i, k)
			}
		}
		for k := range want[true] {
			if _, ok := row[k]; !ok {
				t.Errorf("message %d: column %q missing", i, k)
			}
		}
	}
	if errored < 6 {
		t.Errorf("only %d errored messages: the malformed-record cases are not exercising the DLQ path", errored)
	}

	// The golden file, byte for byte.
	got := render(outs)
	path := "testdata/golden.jsonl"
	if *update && mode == "bloblang" { // the reference writes it; native is then compared to it
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %s: %d messages, %d errored", path, len(outs), errored)
		return
	}
	golden, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (create it with: go test ./golden/ -update)", err)
	}
	if !bytes.Equal(got, golden) {
		gl, wl := strings.Split(string(got), "\n"), strings.Split(string(golden), "\n")
		n := 0
		for i := 0; i < len(gl) || i < len(wl); i++ {
			var g, w string
			if i < len(gl) {
				g = gl[i]
			}
			if i < len(wl) {
				w = wl[i]
			}
			if g != w {
				if n++; n <= 3 {
					t.Errorf("message %d (input %s) differs from golden: %s", i, hexOf(ins, i), fieldDiff(w, g))
				}
			}
		}
		t.Fatalf("output differs from %s in %d of %d lines (intended change: go test ./golden/ -update and review the diff)", path, n, len(gl)-1)
	}

	// Batch size must not matter: one record per batch gives the same bytes.
	t.Run("batch_of_1", func(t *testing.T) {
		o1, _ := run(t, mode, ins, 1, true)
		if b := render(o1); !bytes.Equal(b, got) {
			t.Fatal("output with one record per batch differs from output with batches of 250")
		}
	})

	// No kafka metadata (unit-test path): the same rows without the two provenance keys; the
	// sink inserts such rows without claims.
	t.Run("no_kafka_metadata", func(t *testing.T) {
		sub := ins[:60]
		sub = append(sub[:len(sub):len(sub)], ins[len(ins)-12:]...) // includes the malformed tail
		bare, _ := run(t, mode, sub, 20, false)
		if len(bare) != len(sub) {
			t.Fatalf("%d in, %d out", len(sub), len(bare))
		}
		prov := regexp.MustCompile(`"kafka_offset":\d+,"kafka_partition":\d+,`)
		for k, o := range bare {
			idx := k
			if k >= 60 {
				idx = len(ins) - 12 + (k - 60)
			}
			ref := outs[idx]
			if o.Errored != ref.Errored || o.Err != ref.Err {
				t.Errorf("record %d: errored/error differs without metadata: %v %q vs %v %q", idx, o.Errored, o.Err, ref.Errored, ref.Err)
			}
			if o.Key != nil || o.Partition != nil || o.Offset != nil {
				t.Errorf("record %d: kafka metadata appeared from nowhere", idx)
			}
			wantBody := ref.Body
			if !ref.Errored {
				wantBody = prov.ReplaceAll(ref.Body, nil)
				if bytes.Equal(wantBody, ref.Body) {
					t.Fatalf("record %d: provenance keys not found in the golden row", idx)
				}
			}
			if !bytes.Equal(o.Body, wantBody) {
				t.Errorf("record %d without metadata:\n  want %s\n  got  %s", idx, wantBody, o.Body)
			}
		}
	})
}

func hexOf(ins []input, i int) string {
	if i < len(ins) {
		return ins[i].Hex
	}
	return ""
}

// fieldDiff names the fields that differ between two golden lines.
func fieldDiff(want, got string) string {
	var w, g map[string]json.RawMessage
	if json.Unmarshal([]byte(want), &w) != nil || json.Unmarshal([]byte(got), &g) != nil {
		return fmt.Sprintf("\n  golden %.300s\n  actual %.300s", want, got)
	}
	sub := func(m map[string]json.RawMessage) map[string]json.RawMessage {
		var r map[string]json.RawMessage
		if json.Unmarshal(m["row"], &r) != nil {
			return map[string]json.RawMessage{}
		}
		return r
	}
	var d []string
	for k, v := range g {
		if k != "row" && !bytes.Equal(v, w[k]) {
			d = append(d, fmt.Sprintf("%s: golden %.120s actual %.120s", k, w[k], v))
		}
	}
	wr, gr := sub(w), sub(g)
	for k, v := range gr {
		if !bytes.Equal(v, wr[k]) {
			d = append(d, fmt.Sprintf("row.%s: golden %.120s actual %.120s", k, wr[k], v))
		}
	}
	for k := range wr {
		if _, ok := gr[k]; !ok {
			d = append(d, "row."+k+": missing in actual")
		}
	}
	sort.Strings(d)
	if len(d) == 0 {
		d = []string{"bytes differ (same fields, e.g. key order or escaping)"}
	}
	return strings.Join(d, "; ")
}
