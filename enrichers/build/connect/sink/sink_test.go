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
	"sync"
	"sync/atomic"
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
	} else if !testing.Short() {
		n = 1500
	}
	var failed atomic.Int64
	var mu sync.Mutex
	var first []string
	var wg sync.WaitGroup
	seeds := make(chan int64)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range seeds {
				if v := core.RunSimulation(seed, core.Variant{}, 20*time.Second, simFactory); len(v) > 0 {
					failed.Add(1)
					mu.Lock()
					if len(first) < 3 {
						first = append(first, fmt.Sprintf("seed %d: %v", seed, v))
					}
					mu.Unlock()
				}
			}
		}()
	}
	for i := 1; i <= n; i++ {
		seeds <- int64(i)
	}
	close(seeds)
	wg.Wait()
	t.Logf("%d seeds through the adapter, %d failed", n, failed.Load())
	for _, f := range first {
		t.Error(f)
	}
}
