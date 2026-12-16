// Package sinkout registers the `sanzu_clickhouse` output and the `sanzu_block`
// input processor with Redpanda Connect. It only adapts engine types to the
// engine-neutral core in enrichers/sink. enrichers/build/bento/sink is the same
// file for Bento: keep the two in step (the diff is the import path and this
// comment).
package sinkout

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	core "github.com/metajar/sanzu/enrichers/sink"
)

const (
	// OutputName is the output component name used in connect/pipeline.yaml.
	OutputName = "sanzu_clickhouse"
	// BlockName is the input-level processor that stamps sanzu_seq.
	BlockName = "sanzu_block"
	// SeqMeta is the metadata key holding the per-partition block sequence.
	SeqMeta = "sanzu_seq"

	// Connect's own max_in_flight for the output: waiting successor blocks must
	// never fill every slot (design 3.1); the core limits concurrent claims.
	connectMaxInFlight = 1024

	// noProvenanceSentinel is the kafka_partition the pipeline stamps on rows without provenance.
	noProvenanceSentinel = 65535
)

// Test hooks.
var (
	exitProcess = os.Exit
	// terminationLogPath is a test hook.
	terminationLogPath = TerminationLogPath
	newBackend         = func(cfg core.HTTPConfig) (core.Backend, error) { return core.NewHTTPBackend(cfg) }
	tweakCore          func(*core.Config)
	metricsTee         core.Metrics
)

func outputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Exactly-once ClickHouse output of the Sanzu pipeline (docs/delivery.md).").
		Description("Writes each partition's blocks in order as claims with insert_deduplication_token and looks stored rows up before inserting. Use it as the first tier of a `fallback`; failed messages (decode failures, rows ClickHouse rejects) are returned as a batch error. Requires the `sanzu_block` input processor.").
		Field(service.NewStringListField("urls").Description("ClickHouse HTTP URLs; tried in order (an entry may hold a comma list).").Default([]any{"http://clickhouse-01:8123"})).
		Field(service.NewStringField("user").Default("sanzu_ingest")).
		Field(service.NewStringField("password").Secret().Default("")).
		Field(service.NewTLSField("tls")).
		Field(service.NewStringField("database").Default("sanzu")).
		Field(service.NewStringField("table").Description("Distributed table INSERTs go to.").Default("flows")).
		Field(service.NewStringField("local_table").Default("flows_local")).
		Field(service.NewStringField("cluster").Description("Cluster name or macro.").Default("{cluster}")).
		Field(service.NewStringField("topic").Description("The one input topic.").Default("flows-raw")).
		Field(service.NewStringEnumField("mode", "claims", "rows").Description("claims: sequenced claims. rows: DLQ replay, no sequencing, token per row from token_meta. Rows mode needs ONE record per batch, because a batch goes out under the first row's token; connect/dlq/replay.yaml sets it.").Default("claims")).
		Field(service.NewStringField("token_meta").Description("rows mode: metadata key holding the per-row token.").Default("")).
		Field(service.NewIntField("max_rows").Default(50000)).
		Field(service.NewStringListField("rollup_tables").Description("Local rollup tables the materialized views of local_table push to, each of which gets a part from every INSERT. The shipped flows_distinct_5m_local and flows_distinct_1h_local are always included. The target of a view of your own need not be named: its parts are compared with raw, but a missing one is not reported, because the view may filter rows. Name it here only if its view has no filter. A stored part whose creating INSERT has a NewPart in each of them (system.part_log, any INSERT with its token) was pushed completely: the heal leaves it alone (sanzu_sink_rollup_heals_total{result=\"mv_ok\"}). Empty: every stored young part is re-sent or counted.").Default([]any{"flows_1m_local", "flows_5m_local", "flows_1h_local"})).
		Field(service.NewBoolField("heal_rollups").Description("Rows found stored that this process did not send, in a part younger than identical_retry_timeout, may be the raw half of an INSERT whose sender stopped before its rollup pushes finished. The sink then re-sends that INSERT identically (token read from system.query_log, row count from system.part_log, row set verified against raw) so that the rollups catch up; when it cannot recover the INSERT exactly it only counts it (sanzu_sink_rollup_heals_total{result}, sanzu_sink_rollups_unverified_total). Needs SELECT on system.part_log and system.query_log. false: never re-send, never count.").Default(true)).
		Field(service.NewIntField("claim_concurrency").Description("Claims of one block (a block is cut at every day change, so a midnight with interleaved collector clocks gives many short ones) resolved at a time; 1 = one at a time. EXPERIMENTAL above 1: the property test (which covers the claim state machine) runs claims one at a time.").Default(1)).
		Field(service.NewDurationField("min_insert_interval").Description("Minimum time between INSERTs of one partition.").Default("5s")).
		Field(service.NewDurationField("identical_retry_timeout").Default("10m")).
		Field(service.NewDurationField("visibility_timeout").Description("A claim that has held this long for evidence is logged as an error, once. It keeps holding: no timeout makes the sink send.").Default("60m")).
		Field(service.NewDurationField("settle").Description("A row that the lookup reports and the detail query cannot find is treated as not stored once that holds across lookups this far apart; negative disables.").Default("10s")).
		Field(service.NewDurationField("shutdown_grace").Description("At a graceful stop the output waits this long, after the engine's own shutdown_timeout, for the INSERTs being written to finish (their identical retry goes on) before it cancels them. A cancelled INSERT of unknown outcome can leave the rollups short. Keep shutdown_timeout + this below the container's stop grace period (60 s).").Default("15s")).
		Field(service.NewDurationField("predecessor_watchdog").Description("A partition that has waited this long for a block sequence number that never reached the sink cannot make progress: the process exits (code 3) so that it is restarted; unacknowledged offsets are read again and deduplicated. A head block that is being written, however slowly, does not count.").Default("5m")).
		Field(service.NewDurationField("lookup_timeout").Default("10s")).
		Field(service.NewDurationField("insert_timeout").Default("30s")).
		Field(service.NewIntField("max_in_flight").Description("Concurrent ClickHouse requests across partitions.").Default(8)).
		Field(service.NewObjectField("backoff",
			service.NewDurationField("initial").Default("1s"),
			service.NewDurationField("max").Default("10s"),
		))
}

func blockSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Stamps a gapless per-partition sequence number on each input batch (input processor of the exactly-once pipeline).").
		Description("Adds metadata `" + SeqMeta + "`. Batches must hold one topic and partition (kafka_franz with batching does); messages without kafka_partition metadata pass unstamped.").
		Field(service.NewStringField("topic").Description("Every message must come from this topic.").Default("flows-raw")).
		Field(service.NewIntField("max_in_flight_rows").Description("Upper bound on the rows between this processor and the end of the output's write of their block (decoded, enriched, waiting for predecessors, the minimum insert interval and the INSERT). The processor waits (the input stops reading) while the bound is reached; a block bigger than the bound goes alone. 0 disables. Memory is about this number times the size of a held row (about 3 KB once compacted to bytes). -1 (default): derived from the memory limit (GOMEMLIMIT, else 80% of the container limit): 40% of it divided by 3 KB per row; 100000 with no limit.").Default(-1))
}

func init() {
	if err := service.RegisterBatchOutput(OutputName, outputSpec(), newOutput); err != nil {
		panic(err)
	}
	if err := service.RegisterBatchProcessor(BlockName, blockSpec(), newBlock); err != nil {
		panic(err)
	}
}

// ---- output ----

type output struct {
	sink    *core.Sink
	mode    string
	topic   string
	tmeta   string
	sigOnce sync.Once
	sigStop func()
}

func newOutput(conf *service.ParsedConfig, res *service.Resources) (service.BatchOutput, service.BatchPolicy, int, error) {
	var none service.BatchPolicy
	str := func(k string) string { v, _ := conf.FieldString(k); return v }
	dur := func(path ...string) time.Duration { v, _ := conf.FieldDuration(path...); return v }
	num := func(k string) int { v, _ := conf.FieldInt(k); return v }
	urls, err := conf.FieldStringList("urls")
	if err != nil {
		return nil, none, 0, err
	}
	var flat []string
	for _, u := range urls {
		flat = append(flat, core.SplitURLs(u)...)
	}
	tlsConf, err := conf.FieldTLS("tls")
	if err != nil {
		return nil, none, 0, err
	}
	mode := str("mode")
	heal, _ := conf.FieldBool("heal_rollups")
	rollups, _ := conf.FieldStringList("rollup_tables")
	hc := core.HTTPConfig{URLs: flat, User: str("user"), Password: str("password"), TLS: tlsConf,
		Database: str("database"), Table: str("table"), LocalTable: str("local_table"), Cluster: str("cluster"),
		LookupTimeout: dur("lookup_timeout"), InsertTimeout: dur("insert_timeout"),
		// a block must outlive the identical retry and the heal of a stored part (both within identical_retry_timeout)
		MinDedupSeconds: int((2 * dur("identical_retry_timeout")).Seconds()), RollupTables: rollups}
	be, err := newBackend(hc)
	if err != nil {
		return nil, none, 0, err
	}
	cfg := core.Config{
		Topic: str("topic"), Mode: mode, MaxRows: num("max_rows"), ClaimConcurrency: num("claim_concurrency"), MinInsertInterval: dur("min_insert_interval"),
		IdenticalRetryTimeout: dur("identical_retry_timeout"), VisibilityTimeout: dur("visibility_timeout"),
		MaxInFlight: num("max_in_flight"), BackoffInitial: dur("backoff", "initial"), BackoffMax: dur("backoff", "max"),
		Settle:              dur("settle"),
		CloseGrace:          dur("shutdown_grace"),
		NoHeal:              !heal,
		PredecessorWatchdog: dur("predecessor_watchdog"),
		OnFatal: func(reason string) {
			fatalExit(res.Logger().Errorf, reason)
		},
		TopologyRefresh: time.Minute,
		Log:             slog.New(&logHandler{l: res.Logger()}),
		Metrics:         newMetrics(res.Metrics()),
	}
	if tweakCore != nil {
		tweakCore(&cfg)
	}
	if metricsTee != nil {
		cfg.Metrics = tee{cfg.Metrics, metricsTee}
	}
	return &output{sink: core.New(cfg, be), mode: mode, topic: cfg.Topic, tmeta: str("token_meta")}, none, connectMaxInFlight, nil
}

func (o *output) Connect(ctx context.Context) error {
	if err := o.sink.Start(ctx); err != nil {
		return err
	}
	o.watchSignals()
	return nil
}

// watchSignals: at SIGTERM/SIGINT the engine stops reading and waits (shutdown_timeout) for the
// blocks it has in flight to be acknowledged. The sink holds blocks back for min_insert_interval;
// told the process is stopping it writes them at once, so the graceful stop completes and the
// consumer leaves its group instead of being cut off.
func (o *output) watchSignals() {
	o.sigOnce.Do(func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGTERM, syscall.SIGINT)
		done := make(chan struct{})
		var stop sync.Once // Close may run more than once
		o.sigStop = func() { stop.Do(func() { signal.Stop(ch); close(done) }) }
		go func() {
			select {
			case <-ch:
				o.sink.Drain()
			case <-done: // closed: the watcher goes too (signal.Stop does not close ch)
			}
		}()
	})
}

func (o *output) Close(context.Context) error {
	if o.sigStop != nil {
		o.sigStop()
	}
	o.sink.Close()
	return nil
}

// Healthy reports the readiness view of the sink (config errors, shard change, stuck predecessor).
func (o *output) Healthy() error { return o.sink.Healthy() }

type group struct {
	partition int32
	seq       uint64
	idx       []int
}

func (o *output) WriteBatch(ctx context.Context, batch service.MessageBatch) error {
	// The blocks of this batch are done with (stored, failed or abandoned) when it returns: their
	// rows leave the in-flight budget. A retried batch releases nothing the second time.
	defer func() {
		seen := map[string]bool{}
		for _, msg := range batch {
			p, okp := msg.MetaGet("kafka_partition")
			s, oks := msg.MetaGet(SeqMeta)
			if k := budgetKey(p, s); okp && oks && !seen[k] {
				seen[k] = true
				processBudget.release(k)
			}
		}
		setInFlightGauge()
	}()
	rows := make([]core.Row, len(batch))
	groups := map[[2]uint64]*group{}
	var order []*group
	for i, msg := range batch {
		r, seq, err := o.toRow(msg)
		if err != nil {
			return err
		}
		rows[i] = r
		key := [2]uint64{uint64(uint32(r.Partition)), seq}
		if o.mode == "rows" {
			key = [2]uint64{}
		}
		g := groups[key]
		if g == nil {
			g = &group{partition: r.Partition, seq: seq}
			groups[key] = g
			order = append(order, g)
		}
		g.idx = append(g.idx, i)
	}
	type outcome struct {
		g   *group
		res core.Result
		err error
	}
	outs := make([]outcome, len(order))
	var wg sync.WaitGroup
	for n, g := range order {
		wg.Add(1)
		go func() {
			defer wg.Done()
			blk := core.Block{Topic: o.topic, Partition: g.partition, Seq: g.seq, Rows: make([]core.Row, len(g.idx))}
			for k, i := range g.idx {
				blk.Rows[k] = rows[i]
			}
			if o.mode == "rows" {
				blk.Seq = 0
			}
			res, err := o.sink.Write(ctx, blk)
			outs[n] = outcome{g, res, err}
		}()
	}
	wg.Wait()
	var be *service.BatchError
	for _, oc := range outs {
		if oc.err != nil {
			return oc.err // shutdown: nothing is acknowledged
		}
		for _, f := range oc.res.Failures {
			if be == nil {
				// output_fallback copies this top-level text for a batch of <= 1 message and ignores
				// the per-message errors: it must carry the first failed row's ClickHouse error
				// (with its "code NNN"), which the DLQ classifier parses.
				be = service.NewBatchError(batch, fmt.Errorf("some rows were not stored: %w", f.Err))
			}
			be.Failed(oc.g.idx[f.Index], f.Err)
		}
	}
	if be != nil {
		return be
	}
	return nil
}

func (o *output) toRow(msg *service.Message) (core.Row, uint64, error) {
	r := core.Row{Partition: core.NoProvenance}
	if topic, ok := msg.MetaGet("kafka_topic"); ok && o.mode == "claims" && topic != o.topic {
		return r, 0, fmt.Errorf("sanzu_clickhouse: message from topic %q, configured topic is %q", topic, o.topic)
	}
	if err := msg.GetError(); err != nil {
		r.Err = err
	}
	body, err := msg.AsBytes()
	if err != nil {
		r.Err = err
	}
	r.Body = body
	var seq uint64
	if p, ok := msg.MetaGet("kafka_partition"); ok {
		if n, err := strconv.ParseInt(p, 10, 32); err == nil {
			r.Partition = int32(n)
		}
		if off, ok := msg.MetaGet("kafka_offset"); ok {
			r.Offset, _ = strconv.ParseInt(off, 10, 64)
		}
		if s, ok := msg.MetaGet(SeqMeta); ok {
			seq, _ = strconv.ParseUint(s, 10, 64)
		}
	}
	if o.mode == "rows" && r.Err == nil {
		// A replayed record's kafka_* metadata are those of the DLQ topic, not of the row: the
		// row's own coordinates are in its JSON (the pipeline stamps them), and they are what the
		// lookup and the stored row's identity must use.
		p, okp := intField(body, "kafka_partition")
		off, oko := intField(body, "kafka_offset")
		if okp && oko {
			r.Partition, r.Offset = int32(p), off
		} else {
			// Without its own coordinates in the JSON the stored row could not be found again by
			// the lookup: it takes the plain path (its own token, no lookup).
			r.Partition, r.Offset = core.NoProvenance, 0
		}
	}
	if r.Partition == noProvenanceSentinel {
		// the pipeline's "no provenance" value (0.1.x DLQ records, manual inserts)
		r.Partition, r.Offset = core.NoProvenance, 0
	}
	if o.mode == "rows" && o.tmeta != "" {
		r.Token, _ = msg.MetaGet(o.tmeta)
	}
	if r.Err == nil {
		r.Time = timeReceived(body)
		r.Exporter = core.ExporterOf(body)
	}
	return r, seq, nil
}

// intField reads an integer field of a flat JSON row.
func intField(body []byte, name string) (int64, bool) {
	key := []byte(`"` + name + `"`)
	i := bytes.Index(body, key)
	if i < 0 {
		return 0, false
	}
	rest := bytes.TrimLeft(body[i+len(key):], " \t")
	if len(rest) == 0 || rest[0] != ':' {
		return 0, false
	}
	rest = bytes.TrimLeft(rest[1:], " \t")
	j := 0
	for j < len(rest) && (rest[j] >= '0' && rest[j] <= '9' || j == 0 && rest[j] == '-') {
		j++
	}
	n, err := strconv.ParseInt(string(rest[:j]), 10, 64)
	return n, err == nil
}

var timeKey = []byte(`"time_received"`)

// timeReceived reads the integer time_received (unix seconds) of a JSON row.
func timeReceived(body []byte) int64 {
	if i := bytes.Index(body, timeKey); i >= 0 {
		rest := bytes.TrimLeft(body[i+len(timeKey):], " \t")
		if len(rest) > 0 && rest[0] == ':' {
			rest = bytes.TrimLeft(rest[1:], " \t")
			j := 0
			for j < len(rest) && (rest[j] >= '0' && rest[j] <= '9' || j == 0 && rest[j] == '-') {
				j++
			}
			if n, err := strconv.ParseInt(string(rest[:j]), 10, 64); err == nil {
				return n
			}
		}
	}
	var v struct {
		T int64 `json:"time_received"`
	}
	_ = json.Unmarshal(body, &v)
	return v.T
}

// ---- sanzu_block ----

type block struct {
	topic    string
	mu       sync.Mutex
	seq      map[string]uint64
	log      *service.Logger
	wait     *service.MetricTimer
	maxBatch int // largest batch seen
	warned   int // requirement (partitions x max batch) already warned about
}

func newBlock(conf *service.ParsedConfig, res *service.Resources) (service.BatchProcessor, error) {
	topic, err := conf.FieldString("topic")
	if err != nil {
		return nil, err
	}
	max, err := conf.FieldInt("max_in_flight_rows")
	if err != nil {
		return nil, err
	}
	if max < 0 {
		max = autoBudgetRows(debug.SetMemoryLimit(-1))
		res.Logger().Infof("sanzu_block: max_in_flight_rows derived from the memory limit: %d", max)
	}
	processBudget.setLimit(max)
	inFlightGauge = res.Metrics().NewGauge("sanzu_block_in_flight_rows")
	return &block{topic: topic, seq: map[string]uint64{}, log: res.Logger(), wait: res.Metrics().NewTimer("sanzu_block_budget_wait_seconds")}, nil
}

func (b *block) ProcessBatch(ctx context.Context, batch service.MessageBatch) ([]service.MessageBatch, error) {
	if len(batch) == 0 {
		return []service.MessageBatch{batch}, nil
	}
	first, ok := batch[0].MetaGet("kafka_partition")
	if !ok {
		return []service.MessageBatch{batch}, nil // unit tests: no Kafka metadata
	}
	for _, msg := range batch {
		p, okp := msg.MetaGet("kafka_partition")
		t, _ := msg.MetaGet("kafka_topic")
		if !okp || p != first || t != b.topic {
			err := fmt.Errorf("sanzu_block: batch mixes partitions or topics (want topic %q partition %s, got %q/%q)", b.topic, first, t, p)
			b.log.Errorf("%v", err)
			for _, m := range batch {
				m.SetError(err)
			}
			return []service.MessageBatch{batch}, nil
		}
	}
	b.mu.Lock()
	b.seq[first]++
	n := strconv.FormatUint(b.seq[first], 10)
	if len(batch) > b.maxBatch {
		b.maxBatch = len(batch)
	}
	need := len(b.seq) * b.maxBatch
	warn := need > b.warned && processBudget.limitRows() > 0 && processBudget.limitRows() < need
	if warn {
		b.warned = need
	}
	b.mu.Unlock()
	if warn {
		b.log.Warnf("sanzu_block: max_in_flight_rows (%d) is below partitions x batch size (%d x %d = %d): partitions will take turns instead of filling their blocks; raise the memory limit or max_in_flight_rows, or lower the input batching count", processBudget.limitRows(), need/b.maxBatch, b.maxBatch, need)
	}
	started := time.Now()
	if err := processBudget.acquire(ctx, budgetKey(first, n), len(batch), func(waited time.Duration, used, limit int) {
		b.log.Warnf("sanzu_block: waiting %s for the in-flight row budget (%d of %d rows held downstream): the sink or ClickHouse is slower than the input", waited.Round(time.Second), used, limit)
	}); err != nil {
		return nil, err
	}
	setInFlightGauge()
	if d := time.Since(started); d > time.Millisecond {
		b.wait.Timing(int64(d))
	}
	for _, msg := range batch {
		msg.MetaSet(SeqMeta, n)
	}
	return []service.MessageBatch{batch}, nil
}

func (b *block) Close(context.Context) error { return nil }

// inFlightGauge is sanzu_block_in_flight_rows: the rows held between the processor and the end of
// the output's write (a leak would show as a value that never returns to 0).
var inFlightGauge *service.MetricGauge

func setInFlightGauge() {
	if g := inFlightGauge; g != nil {
		g.Set(int64(processBudget.inFlight()))
	}
}

// ---- metrics and logging ----

type metrics struct {
	rows, claimsLost, rollupsUnv, unchecked, errs, skipped, inserts, lookupRows, detail, settles, foreign, future, heals, window, expired *service.MetricCounter
	spans                                                                                                                                 *service.MetricGauge
	blocked                                                                                                                               *service.MetricGauge
	rawTTL, ageLimit                                                                                                                      *service.MetricGauge
	lookupT, insertT, insertRows                                                                                                          *service.MetricTimer
}

// The label values of the sink's counters. A value that enrichers/sink uses and these lists lack fails
// TestCountersExistAtZeroFromTheStart.
var (
	rowResults  = []string{"inserted", "already_stored", "dlq"}
	windowKinds = []string{"units", "units_partial", "units_short", "layout_unread", "stats", "edges"}
	errClasses  = []string{core.ClassTransient.String(), core.ClassData.String(), core.ClassConfig.String()}
	healResults = []string{core.HealOK, core.HealMVOK, core.HealNoLog, core.HealForeign, core.HealNotInClaim, core.HealMerged,
		core.HealRowSet, core.HealFailed, core.HealOldGeneration, core.HealWindowShort, core.HealOtherInsert}
)

func newMetrics(m *service.Metrics) *metrics {
	x := &metrics{
		rows:       m.NewCounter("sanzu_sink_rows_total", "result"),
		blocked:    m.NewGauge("sanzu_sink_partition_blocked_seconds", "partition", "reason"),
		claimsLost: m.NewCounter("sanzu_sink_claims_lost_total"),
		rollupsUnv: m.NewCounter("sanzu_sink_rollups_unverified_total"),
		unchecked:  m.NewCounter("sanzu_sink_rollups_unchecked_total"),
		errs:       m.NewCounter("sanzu_sink_errors_total", "class"),
		skipped:    m.NewCounter("sanzu_sink_replicas_skipped_total", "replica"),
		lookupT:    m.NewTimer("sanzu_sink_lookup_seconds"),
		insertT:    m.NewTimer("sanzu_sink_insert_seconds"),
		lookupRows: m.NewCounter("sanzu_sink_lookup_rows_read_total"),
		// the engine's timer exports seconds from nanoseconds: rows are fed as rows*1e9
		insertRows: m.NewTimer("sanzu_sink_insert_rows"),
		inserts:    m.NewCounter("sanzu_sink_inserts_total"),
		detail:     m.NewCounter("sanzu_sink_detail_lookups_total"),
		settles:    m.NewCounter("sanzu_sink_settles_total"),
		foreign:    m.NewCounter("sanzu_sink_foreign_offsets_total"),
		future:     m.NewCounter("sanzu_sink_future_rows_total"),
		heals:      m.NewCounter("sanzu_sink_rollup_heals_total", "result"),
		expired:    m.NewCounter("sanzu_sink_expired_rows_total"),
		rawTTL:     m.NewGauge("sanzu_sink_raw_ttl_seconds"),
		ageLimit:   m.NewGauge("sanzu_sink_row_age_limit_seconds"),
		window:     m.NewCounter("sanzu_sink_window_reads_total", "kind"),
		spans:      m.NewGauge("sanzu_sink_dedup_window_span_seconds", "shard", "table"),
	}
	x.declare()
	return x
}

// declare creates every counter series at 0. A series born at its first event is born at its final
// value, and increase() of a series that never changed is 0: an alert would miss that event. Only
// skipped is left out: its label is a replica's name, not known here.
func (m *metrics) declare() {
	for _, c := range []*service.MetricCounter{m.claimsLost, m.rollupsUnv, m.unchecked, m.lookupRows, m.inserts, m.detail, m.settles, m.foreign, m.future, m.expired} {
		c.Incr(0)
	}
	for _, l := range []struct {
		c      *service.MetricCounter
		values []string
	}{{m.rows, rowResults}, {m.window, windowKinds}, {m.errs, errClasses}, {m.heals, healResults}} {
		for _, v := range l.values {
			l.c.Incr(0, v)
		}
	}
}

func (m *metrics) Rows(result string, n int) {
	if n > 0 {
		m.rows.Incr(int64(n), result)
	}
}
func (m *metrics) PartitionBlocked(p int32, reason string, s float64) {
	m.blocked.SetFloat64(s, strconv.Itoa(int(p)), reason)
}
func (m *metrics) ClaimsLost(n int)               { m.claimsLost.Incr(int64(n)) }
func (m *metrics) RollupsUnverified(n int)        { m.rollupsUnv.Incr(int64(n)) }
func (m *metrics) RollupsUnchecked(n int)         { m.unchecked.Incr(int64(n)) } // sink.UncheckedMetrics
func (m *metrics) RollupHeals(r string, n int)    { m.heals.Incr(int64(n), r) }
func (m *metrics) Errors(c string, n int)         { m.errs.Incr(int64(n), c) }
func (m *metrics) ReplicaSkipped(r string, n int) { m.skipped.Incr(int64(n), r) }
func (m *metrics) LookupSeconds(s float64)        { m.lookupT.Timing(int64(s * 1e9)) }
func (m *metrics) InsertSeconds(s float64)        { m.insertT.Timing(int64(s * 1e9)) }
func (m *metrics) DetailLookups(n int)            { m.detail.Incr(int64(n)) }
func (m *metrics) Settles(n int)                  { m.settles.Incr(int64(n)) }
func (m *metrics) ForeignOffsets(n int)           { m.foreign.Incr(int64(n)) }
func (m *metrics) FutureRows(n int)               { m.future.Incr(int64(n)) }
func (m *metrics) LookupRowsRead(n int64)         { m.lookupRows.Incr(n) }
func (m *metrics) InsertRows(n int)               { m.insertRows.Timing(int64(n) * 1e9) }
func (m *metrics) Inserts(n int)                  { m.inserts.Incr(int64(n)) }

// ExpiredRows, RowAgeLimit: rows refused for their age, raw's DELETE TTL and the limit (sink.ExpiredMetrics).
func (m *metrics) ExpiredRows(n int) { m.expired.Incr(int64(n)) }
func (m *metrics) RowAgeLimit(rawTTL, limit float64) {
	m.rawTTL.SetFloat64(rawTTL)
	m.ageLimit.SetFloat64(limit)
}

// WindowReads: reads of the INSERT history (units, units_partial, units_short, layout_unread) and of the deduplication records
// (stats, edges); sink.WindowMetrics.
func (m *metrics) WindowReads(kind string, n int) { m.window.Incr(int64(n), kind) }

// the guards' optional metrics: a missing method would drop them silently
var (
	_ core.WindowMetrics  = (*metrics)(nil)
	_ core.SpanMetrics    = (*metrics)(nil)
	_ core.ExpiredMetrics = (*metrics)(nil)
)

// DedupWindowSpan: how long the count window keeps a deduplication record at the INSERT rate measured, per
// shard and table (sink.SpanMetrics; capped at replicated_deduplication_window_seconds).
func (m *metrics) DedupWindowSpan(shard int, table string, s float64) {
	m.spans.SetFloat64(s, strconv.Itoa(shard), table)
}

// tee feeds two Metrics (tests read counters next to the engine's).
type tee struct{ a, b core.Metrics }

func (t tee) Rows(r string, n int) { t.a.Rows(r, n); t.b.Rows(r, n) }
func (t tee) PartitionBlocked(p int32, r string, s float64) {
	t.a.PartitionBlocked(p, r, s)
	t.b.PartitionBlocked(p, r, s)
}
func (t tee) ClaimsLost(n int)               { t.a.ClaimsLost(n); t.b.ClaimsLost(n) }
func (t tee) RollupsUnverified(n int)        { t.a.RollupsUnverified(n); t.b.RollupsUnverified(n) }
func (t tee) Errors(c string, n int)         { t.a.Errors(c, n); t.b.Errors(c, n) }
func (t tee) ReplicaSkipped(r string, n int) { t.a.ReplicaSkipped(r, n); t.b.ReplicaSkipped(r, n) }
func (t tee) LookupSeconds(s float64)        { t.a.LookupSeconds(s); t.b.LookupSeconds(s) }
func (t tee) InsertSeconds(s float64)        { t.a.InsertSeconds(s); t.b.InsertSeconds(s) }
func (t tee) DetailLookups(n int)            { t.a.DetailLookups(n); t.b.DetailLookups(n) }
func (t tee) Settles(n int)                  { t.a.Settles(n); t.b.Settles(n) }
func (t tee) ForeignOffsets(n int)           { t.a.ForeignOffsets(n); t.b.ForeignOffsets(n) }
func (t tee) FutureRows(n int)               { t.a.FutureRows(n); t.b.FutureRows(n) }
func (t tee) LookupRowsRead(n int64)         { t.a.LookupRowsRead(n); t.b.LookupRowsRead(n) }
func (t tee) InsertRows(n int)               { t.a.InsertRows(n); t.b.InsertRows(n) }
func (t tee) Inserts(n int)                  { t.a.Inserts(n); t.b.Inserts(n) }
func (t tee) RollupHeals(r string, n int)    { t.a.RollupHeals(r, n); t.b.RollupHeals(r, n) }

// logHandler writes the core's slog records to the engine's logger.
type logHandler struct {
	l     *service.Logger
	attrs []slog.Attr
}

// Debug lines go to the engine's debug level (logger.level: DEBUG shows every write, lookup, hold and settle).
func (h *logHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *logHandler) Handle(_ context.Context, r slog.Record) error {
	var sb strings.Builder
	sb.WriteString(r.Message)
	add := func(a slog.Attr) { fmt.Fprintf(&sb, " %s=%v", a.Key, a.Value) }
	for _, a := range h.attrs {
		add(a)
	}
	r.Attrs(func(a slog.Attr) bool { add(a); return true })
	switch {
	case r.Level >= slog.LevelError:
		h.l.Errorf("%s", sb.String())
	case r.Level >= slog.LevelWarn:
		h.l.Warnf("%s", sb.String())
	case r.Level >= slog.LevelInfo:
		h.l.Infof("%s", sb.String())
	default:
		h.l.Debugf("%s", sb.String())
	}
	return nil
}
func (h *logHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return &logHandler{l: h.l, attrs: append(append([]slog.Attr{}, h.attrs...), a...)}
}
func (h *logHandler) WithGroup(string) slog.Handler { return h }
