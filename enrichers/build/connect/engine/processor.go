// Package engine registers the `sanzu_enrichers` batch processor with Redpanda
// Connect. It only adapts engine types to the engine-neutral runtime in
// enrichers/sdk. enrichers/build/bento/engine is the same file for Bento: keep
// the two in step (the diff is the import path and this comment).
package engine

import (
	"context"
	"os"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/metajar/sanzu/enrichers/sdk"
)

// ProcessorName is the component name used in connect/processors/enrich_plugins.yaml.
const ProcessorName = "sanzu_enrichers"

// newRuntime is replaced by tests.
var newRuntime = sdk.NewRuntime

func spec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Runs every enabled Sanzu enricher on each flow (docs/enrichers.md).").
		Description("Writes the enrichers' columns and appends flags to `enrich_missing`. It never errors a message.").
		Field(service.NewStringField("dir").
			Description("Directory of <name>.yaml enricher settings.").
			Default("/connect/enrichers")).
		Field(service.NewBoolField("clickhouse_check").
			Description("At start, check that the enabled enrichers' columns exist in sanzu.flows (env CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD).").
			Default(true))
}

func init() {
	if err := service.RegisterBatchProcessor(ProcessorName, spec(), newProcessor); err != nil {
		panic(err)
	}
}

func newProcessor(conf *service.ParsedConfig, res *service.Resources) (service.BatchProcessor, error) {
	dir, err := conf.FieldString("dir")
	if err != nil {
		return nil, err
	}
	check, err := conf.FieldBool("clickhouse_check")
	if err != nil {
		return nil, err
	}
	opts := sdk.RuntimeOptions{
		Dir:     dir,
		Env:     os.Getenv,
		Logger:  res.Logger(),
		Metrics: metrics{res.Metrics()},
	}
	if check {
		opts.ClickHouse = clickHouse(os.Getenv)
	}
	rt, err := newRuntime(opts)
	if err != nil {
		return nil, err
	}
	p := &processor{rt: rt, passThrough: len(rt.Columns()) == 0}
	// Built: say whether it returns every batch untouched (the enabled enrichers are read here,
	// once, never at runtime). One with columns wins over any pass-through one.
	if p.passThrough {
		res.GetOrSetGeneric(PassThroughKey{}, true)
	} else {
		res.SetGeneric(PassThroughKey{}, false)
	}
	return p, nil
}

// PassThroughKey is the key, in the stream's resources (Resources.GetGeneric), of whether the
// sanzu_enrichers processors that have been built return every batch untouched (no enabled
// enricher has a column): true or false once one has built; absent before that or when the build
// failed. sanzu_flow (enrichers/build/connect/flow) then skips its plugins list, which can only
// call such a processor through the enrich_plugins guard.
type PassThroughKey struct{}

// clickHouse reads the same variables, with the same defaults, as the output of
// connect/pipeline.yaml.
func clickHouse(env func(string) string) *sdk.ClickHouse {
	or := func(name, def string) string {
		if v := env(name); v != "" {
			return v
		}
		return def
	}
	return &sdk.ClickHouse{
		URL:      or("CLICKHOUSE_URL", "http://clickhouse-01:8123"),
		User:     or("CLICKHOUSE_USER", "sanzu_ingest"),
		Password: env("CLICKHOUSE_PASSWORD"),
		Database: "sanzu",
		Table:    "flows",
	}
}

type processor struct {
	rt sdk.Runtime
	// No enabled enricher has a column: batches are returned untouched, without
	// even converting the messages.
	passThrough bool
}

func (p *processor) ProcessBatch(ctx context.Context, batch service.MessageBatch) ([]service.MessageBatch, error) {
	if p.passThrough {
		return []service.MessageBatch{batch}, nil
	}
	rows := make([]sdk.Row, 0, len(batch))
	msgs := make([]*service.Message, 0, len(batch))
	for _, msg := range batch {
		v, err := msg.AsStructuredMut()
		if err != nil {
			continue // not JSON: left as it is
		}
		row, ok := v.(map[string]any)
		if !ok {
			continue // not an object: left as it is
		}
		rows = append(rows, row)
		msgs = append(msgs, msg)
	}
	if len(rows) > 0 {
		p.rt.ProcessBatch(ctx, rows)
		for i, msg := range msgs {
			msg.SetStructuredMut(rows[i])
		}
	}
	return []service.MessageBatch{batch}, nil
}

func (p *processor) Close(ctx context.Context) error { return p.rt.Close(ctx) }

// metrics adapts the engine's registry to sdk.Metrics. The SDK reuses the
// label-values slice: pass it on, never modify or keep it (the engine and its
// exporters copy the values).
type metrics struct{ m *service.Metrics }

func (m metrics) Counter(name string, labelNames ...string) func(int64, ...string) {
	c := m.m.NewCounter(name, labelNames...)
	return func(delta int64, labelValues ...string) { c.Incr(delta, labelValues...) }
}

func (m metrics) Gauge(name string, labelNames ...string) func(float64, ...string) {
	g := m.m.NewGauge(name, labelNames...)
	return func(v float64, labelValues ...string) { g.SetFloat64(v, labelValues...) }
}

func (m metrics) Timer(name string, labelNames ...string) func(time.Duration, ...string) {
	t := m.m.NewTimer(name, labelNames...)
	return func(d time.Duration, labelValues ...string) { t.Timing(d.Nanoseconds(), labelValues...) }
}
