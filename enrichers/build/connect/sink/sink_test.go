package sinkout

// Tests of the adapter. The simulation test drives the same randomized
// multi-writer property test as enrichers/sink, but through the real
// `sanzu_clickhouse` output (config parsing, message conversion, BatchError).
// The same file is in enrichers/build/bento/sink (only the import differs).

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	core "github.com/metajar/sanzu/enrichers/sink"
)

func msgWith(body string, meta map[string]string) *service.Message {
	m := service.NewMessage([]byte(body))
	for k, v := range meta {
		m.MetaSet(k, v)
	}
	return m
}

func TestBlockStampsGaplessSequencePerPartition(t *testing.T) {
	conf, err := blockSpec().ParseYAML(`topic: flows-raw`, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := newBlock(conf, service.MockResources())
	if err != nil {
		t.Fatal(err)
	}
	batch := func(part string, n int) service.MessageBatch {
		var b service.MessageBatch
		for i := 0; i < n; i++ {
			b = append(b, msgWith("{}", map[string]string{"kafka_topic": "flows-raw", "kafka_partition": part, "kafka_offset": strconv.Itoa(i)}))
		}
		return b
	}
	seq := func(b service.MessageBatch) string {
		out, err := p.ProcessBatch(context.Background(), b)
		if err != nil || len(out) != 1 {
			t.Fatal(err, len(out))
		}
		var s string
		for _, m := range out[0] {
			v, _ := m.MetaGet(SeqMeta)
			if s != "" && v != s {
				t.Fatalf("seq differs inside a batch: %s vs %s", s, v)
			}
			s = v
		}
		return s
	}
	got := []string{seq(batch("0", 3)), seq(batch("1", 2)), seq(batch("0", 1)), seq(batch("0", 4)), seq(batch("1", 1))}
	want := []string{"1", "1", "2", "3", "2"}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("seq %d = %s, want %s (all: %v)", i, got[i], want[i], got)
		}
	}
	// no kafka metadata (unit tests of other pipelines): passes unstamped
	out, _ := p.ProcessBatch(context.Background(), service.MessageBatch{msgWith("{}", nil)})
	if _, ok := out[0][0].MetaGet(SeqMeta); ok {
		t.Error("a message without kafka metadata was stamped")
	}
	// a batch that mixes partitions or topics is errored, not stamped
	mixed := service.MessageBatch{
		msgWith("{}", map[string]string{"kafka_topic": "flows-raw", "kafka_partition": "0"}),
		msgWith("{}", map[string]string{"kafka_topic": "flows-raw", "kafka_partition": "1"}),
	}
	out, _ = p.ProcessBatch(context.Background(), mixed)
	if out[0][0].GetError() == nil {
		t.Error("mixed-partition batch not errored")
	}
	other := service.MessageBatch{msgWith("{}", map[string]string{"kafka_topic": "other", "kafka_partition": "0"})}
	out, _ = p.ProcessBatch(context.Background(), other)
	if out[0][0].GetError() == nil {
		t.Error("foreign topic not errored")
	}
}

func TestTimeReceived(t *testing.T) {
	for body, want := range map[string]int64{
		`{"time_received":1767312066,"bytes":5}`:  1767312066,
		`{"bytes":5, "time_received" : 42 }`:      42,
		`{"a":"time_received","time_received":7}`: 7,
		`{"bytes":5}`:           0,
		`{"time_received":"x"}`: 0,
	} {
		if got := timeReceived([]byte(body)); got != want {
			t.Errorf("%s: %d want %d", body, got, want)
		}
	}
}

const outConf = `
urls: [ "http://a:8123,http://b:8123" ]
user: u
tls: {}
topic: flows-raw
mode: claims
min_insert_interval: 5s
backoff: { initial: 1s, max: 10s }
`

func TestOutputConfigDefaultsAndURLs(t *testing.T) {
	var got core.HTTPConfig
	old := newBackend
	newBackend = func(c core.HTTPConfig) (core.Backend, error) { got = c; return nil, errors.New("stop") }
	defer func() { newBackend = old }()
	conf, err := outputSpec().ParseYAML(outConf, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := newOutput(conf, service.MockResources()); err == nil {
		t.Fatal("expected the stub's error")
	}
	if len(got.URLs) != 2 || got.URLs[1] != "http://b:8123" || got.User != "u" || got.Database != "sanzu" || got.Table != "flows" ||
		got.LocalTable != "flows_local" || got.Cluster != "{cluster}" || got.LookupTimeout != 10*time.Second || got.InsertTimeout != 30*time.Second {
		t.Errorf("http config %+v", got)
	}
}

// simWriter drives the output with the scenario's blocks.
type simWriter struct{ o *output }

var simMu sync.Mutex

func simFactory(be core.Backend, cfg core.Config) (core.SimWriter, error) {
	simMu.Lock()
	defer simMu.Unlock()
	oldB, oldT, oldM := newBackend, tweakCore, metricsTee
	defer func() { newBackend, tweakCore, metricsTee = oldB, oldT, oldM }()
	newBackend = func(core.HTTPConfig) (core.Backend, error) { return be, nil }
	tweakCore = func(c *core.Config) {
		c.Now, c.Sleep, c.ReportInterval, c.Variant, c.Log = cfg.Now, cfg.Sleep, cfg.ReportInterval, cfg.Variant, cfg.Log
		c.MaxRows, c.MinInsertInterval, c.MaxInFlight = cfg.MaxRows, cfg.MinInsertInterval, cfg.MaxInFlight
		c.IdenticalRetryTimeout, c.VisibilityTimeout = cfg.IdenticalRetryTimeout, cfg.VisibilityTimeout
		c.BackoffInitial, c.BackoffMax, c.TopologyRefresh, c.Settle = cfg.BackoffInitial, cfg.BackoffMax, 0, cfg.Settle
		c.Topic = cfg.Topic
	}
	metricsTee = cfg.Metrics
	conf, err := outputSpec().ParseYAML(outConf, nil)
	if err != nil {
		return nil, err
	}
	out, _, _, err := newOutput(conf, service.MockResources())
	if err != nil {
		return nil, err
	}
	if err := out.Connect(context.Background()); err != nil {
		return nil, err
	}
	return &simWriter{out.(*output)}, nil
}

func (w *simWriter) Close() { w.o.Close(context.Background()) }

func (w *simWriter) Write(ctx context.Context, blk core.Block) (core.Result, error) {
	batch := make(service.MessageBatch, len(blk.Rows))
	for i, r := range blk.Rows {
		m := service.NewMessage([]byte(fmt.Sprintf(`{"time_received":%d,"kafka_partition":%d,"kafka_offset":%d}`, r.Time, r.Partition, r.Offset)))
		m.MetaSet("kafka_topic", blk.Topic)
		m.MetaSet("kafka_partition", strconv.Itoa(int(r.Partition)))
		m.MetaSet("kafka_offset", strconv.FormatInt(r.Offset, 10))
		m.MetaSet(SeqMeta, strconv.FormatUint(blk.Seq, 10))
		if r.Err != nil {
			m.SetError(r.Err)
		}
		batch[i] = m
	}
	err := w.o.WriteBatch(ctx, batch)
	var res core.Result
	if err == nil {
		return res, nil
	}
	var be *service.BatchError
	if !errors.As(err, &be) {
		return res, err
	}
	be.WalkMessages(func(i int, _ *service.Message, merr error) bool {
		if merr != nil {
			res.Failures = append(res.Failures, core.RowFailure{Index: i, Err: merr, Decode: blk.Rows[i].Err != nil})
		}
		return true
	})
	return res, nil
}

func TestPropertyThroughTheAdapter(t *testing.T) {
	n := 300
	if v := os.Getenv("SINK_SEEDS"); v != "" {
		n, _ = strconv.Atoi(v)
	} else if !testing.Short() && (!raceDetector || os.Getenv("SINK_FULL_UNDER_RACE") != "") {
		n = 1500 // under -race: 300 (1500 take ~16 min there), except in make test-sink-property
	}
	// at most 4 min of seeding (SINK_BUDGET), so the package stays inside go test's 10 min default on
	// any host; the full run: make test-sink-property
	r := core.RunSeeds(n, 8, core.SeedBudget(4*time.Minute), core.SeedHang, func(seed int64) []string {
		return core.RunSimulation(seed, core.Variant{}, 20*time.Second, simFactory)
	})
	t.Logf("%d of %d seeds through the adapter in %s (budget reached: %v), %d failed", r.Ran, n, r.Took.Round(time.Second), r.Capped, r.Failed)
	if r.Hung != 0 {
		t.Fatalf("seed %d did not return within %s: stuck (a scenario's worst case is about 100 s)", r.Hung, core.SeedHang)
	}
	if r.Ran < min(n, 40) {
		t.Errorf("only %d seeds ran within the budget", r.Ran)
	}
	for _, f := range r.First {
		t.Error(f)
	}
}

// ---- rows mode (DLQ replay): no sequencing, a token per row from token_meta ----

func rowsOutput(t *testing.T, sb *core.SimBackend) *output {
	t.Helper()
	oldB, oldT := newBackend, tweakCore
	t.Cleanup(func() { newBackend, tweakCore = oldB, oldT })
	newBackend = func(core.HTTPConfig) (core.Backend, error) { return sb, nil }
	tweakCore = func(c *core.Config) { c.Now, c.Sleep, c.ReportInterval, c.TopologyRefresh = sb.Now, sb.Sleep, -1, 0 }
	conf, err := outputSpec().ParseYAML("mode: rows\ntoken_meta: tok\n", nil)
	if err != nil {
		t.Fatal(err)
	}
	out, _, _, err := newOutput(conf, service.MockResources())
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { out.Close(context.Background()) })
	return out.(*output)
}

func rowMsg(now time.Time, part int, off int64, tok string) *service.Message {
	m := service.NewMessage([]byte(fmt.Sprintf(`{"time_received":%d,"exporter_address":"::ffff:198.18.7.7","kafka_partition":%d,"kafka_offset":%d,"bytes":1}`, now.Unix(), part, off)))
	m.MetaSet("kafka_topic", "flows-raw")
	m.MetaSet("kafka_partition", strconv.Itoa(part))
	m.MetaSet("kafka_offset", strconv.FormatInt(off, 10))
	m.MetaSet("tok", tok)
	return m
}

func writeBounded(t *testing.T, o *output, batch service.MessageBatch) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- o.WriteBatch(context.Background(), batch) }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("rows mode WriteBatch did not complete within 10 s")
		return nil
	}
}

func TestRowsModeOneMessage(t *testing.T) {
	sb := core.NewSimBackend()
	o := rowsOutput(t, sb)
	if err := writeBounded(t, o, service.MessageBatch{rowMsg(sb.Now(), 3, 987654321, "sanzu-dlq:dbg-1")}); err != nil {
		t.Fatal(err)
	}
	if n := sb.Stored(3, 987654321); n != 1 {
		t.Fatalf("row stored %d times, want 1", n)
	}
	// a replay of the same record is a no-op
	if err := writeBounded(t, o, service.MessageBatch{rowMsg(sb.Now(), 3, 987654321, "sanzu-dlq:dbg-1")}); err != nil {
		t.Fatal(err)
	}
	if n := sb.Stored(3, 987654321); n != 1 {
		t.Fatalf("replayed row stored %d times, want 1", n)
	}
}

func TestRowsModeManyPartitionsArbitraryOffsets(t *testing.T) {
	sb := core.NewSimBackend()
	o := rowsOutput(t, sb)
	for round := 0; round < 3; round++ { // consecutive batches, as a replay delivers them
		var batch service.MessageBatch
		for i := 0; i < 20; i++ {
			part, off := i%5, int64(1000000*(round+1)+i*7919)
			batch = append(batch, rowMsg(sb.Now(), part, off, fmt.Sprintf("sanzu-dlq:r%d-%d", round, i)))
		}
		if err := writeBounded(t, o, batch); err != nil {
			t.Fatal(err)
		}
	}
	for round := 0; round < 3; round++ {
		for i := 0; i < 20; i++ {
			part, off := i%5, int64(1000000*(round+1)+i*7919)
			if n := sb.Stored(int32(part), off); n != 1 {
				t.Errorf("row (%d,%d) stored %d times", part, off, n)
			}
		}
	}
}

// ---- failure texts (output_fallback copies the top-level text of a 1-message batch) ----

func TestFailedRowsCarryTheClickHouseErrorText(t *testing.T) {
	sb := core.NewSimBackend()
	o := rowsOutput(t, sb)
	sb.RejectRow(3, 11)
	// one failing message: the top-level error text is what a fallback tier keeps
	err := writeBounded(t, o, service.MessageBatch{rowMsg(sb.Now(), 3, 11, "sanzu-dlq:bad-1")})
	if err == nil || !strings.Contains(err.Error(), "code 117") {
		t.Fatalf("1-message batch error = %v, want the row's ClickHouse error with its code", err)
	}
	// several failing rows: the top-level text carries the first one's, each message its own
	sb.RejectRow(3, 12)
	batch := service.MessageBatch{rowMsg(sb.Now(), 3, 11, "sanzu-dlq:bad-1"), rowMsg(sb.Now(), 3, 20, "sanzu-dlq:ok-20"), rowMsg(sb.Now(), 3, 12, "sanzu-dlq:bad-2")}
	err = writeBounded(t, o, batch)
	var be *service.BatchError
	if !errors.As(err, &be) || !strings.Contains(err.Error(), "code 117") {
		t.Fatalf("batch error = %v", err)
	}
	failed := 0
	be.WalkMessages(func(i int, _ *service.Message, merr error) bool {
		if merr != nil {
			failed++
			if !strings.Contains(merr.Error(), "code 117") {
				t.Errorf("message %d error %q lacks the ClickHouse code", i, merr)
			}
		}
		return true
	})
	if failed != 2 {
		t.Errorf("%d failed messages, want 2", failed)
	}
	if n := sb.Stored(3, 20); n != 1 {
		t.Errorf("good row stored %d times", n)
	}
}

// A replayed record carries the DLQ topic's kafka_* metadata; the row's identity is in its JSON.
func TestRowsModeUsesTheRowsOwnCoordinates(t *testing.T) {
	sb := core.NewSimBackend()
	o := rowsOutput(t, sb)
	m := service.NewMessage([]byte(fmt.Sprintf(`{"time_received":%d,"kafka_partition":3,"kafka_offset":987,"bytes":1}`, sb.Now().Unix())))
	m.MetaSet("kafka_topic", "flows-dlq")
	m.MetaSet("kafka_partition", "0")
	m.MetaSet("kafka_offset", "5")
	m.MetaSet("tok", "sanzu-dlq:x-1")
	if err := writeBounded(t, o, service.MessageBatch{m}); err != nil {
		t.Fatal(err)
	}
	if sb.Stored(3, 987) != 1 || sb.Stored(0, 5) != 0 {
		t.Fatalf("stored (3,987)=%d (0,5)=%d: the DLQ topic's coordinates must not be used", sb.Stored(3, 987), sb.Stored(0, 5))
	}
}

// A row without its own coordinates (or the 65535 sentinel) cannot be found by a lookup: it takes the
// plain path (its own token, no lookup, no settle) instead of waiting for a row that is never seen.
func TestRowsModeRowWithoutCoordinatesTakesThePlainPath(t *testing.T) {
	for name, body := range map[string]string{
		"no coordinates in the JSON": `{"time_received":%d,"bytes":1}`,
		"sentinel partition":         `{"time_received":%d,"kafka_partition":65535,"kafka_offset":4294967295,"bytes":1}`,
	} {
		t.Run(name, func(t *testing.T) {
			sb := core.NewSimBackend()
			o := rowsOutput(t, sb)
			m := service.NewMessage([]byte(fmt.Sprintf(body, sb.Now().Unix())))
			m.MetaSet("kafka_partition", "3")
			m.MetaSet("kafka_offset", "987654321")
			m.MetaSet("tok", "sanzu-dlq:dbg-1")
			if err := writeBounded(t, o, service.MessageBatch{m}); err != nil {
				t.Fatal(err)
			}
			// the same token again (a repeat, or a reused token): deduplicated, and no hang
			m2 := service.NewMessage([]byte(fmt.Sprintf(body, sb.Now().Unix())))
			m2.MetaSet("tok", "sanzu-dlq:dbg-1")
			if err := writeBounded(t, o, service.MessageBatch{m2}); err != nil {
				t.Fatal(err)
			}
			if n := sb.Total(); n != 1 {
				t.Fatalf("%d rows stored, want 1 (same token twice)", n)
			}
		})
	}
}

// Whatever happens to a batch in the output (stored, row failures, an error, a cancelled context,
// a retry of the same batch), the rows it held in the in-flight budget come back: after every
// batch has been through WriteBatch the budget is empty. A leak would starve the input for good.
func TestBudgetIsEmptyAfterEveryOutcome(t *testing.T) {
	sb := core.NewSimBackend()
	o := rowsOutput(t, sb)
	processBudget.setLimit(1000)
	t.Cleanup(func() { processBudget.setLimit(0) })
	mk := func(part int, seq string, n int, mod func(i int, m *service.Message)) service.MessageBatch {
		var b service.MessageBatch
		for i := 0; i < n; i++ {
			m := rowMsg(sb.Now(), part, int64(1000*part+i), fmt.Sprintf("tok-%d-%s-%d", part, seq, i))
			m.MetaSet(SeqMeta, seq)
			if mod != nil {
				mod(i, m)
			}
			b = append(b, m)
		}
		if err := processBudget.acquire(context.Background(), budgetKey(strconv.Itoa(part), seq), n, nil); err != nil {
			t.Fatal(err)
		}
		return b
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	ok := mk(1, "1", 10, nil)
	bad := mk(2, "1", 10, func(i int, m *service.Message) {
		if i%3 == 0 {
			m.SetError(errors.New("decode failed"))
		}
	})
	canc := mk(3, "1", 10, nil)
	retried := mk(4, "1", 10, nil)
	if err := writeBounded(t, o, ok); err != nil {
		t.Fatal(err)
	}
	writeBounded(t, o, bad) // row failures: a BatchError
	if err := o.WriteBatch(cancelled, canc); err == nil {
		t.Log("cancelled write returned nil")
	}
	writeBounded(t, o, retried)
	writeBounded(t, o, retried) // the retry wrapper sends the same batch again
	if n := processBudget.inFlight(); n != 0 {
		t.Fatalf("%d rows still held in the budget after every batch went through the output", n)
	}
}
