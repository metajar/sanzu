package sink

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Sink is the exactly-once writer. One Sink per output instance; blocks of one
// partition are written strictly in sanzu_seq order, one claim at a time.
type Sink struct {
	cfg Config
	be  Backend

	own          ownChecks // own_check.go
	otherMu      sync.Mutex
	optionalSeen map[string]bool      // token_log.go: view targets already warned about
	otherSeen    map[string]time.Time // tokens whose rollups were counted, and when (firstTime)

	ctx    context.Context
	cancel context.CancelFunc
	// drainCtx is cancelled by Drain: the sink is being shut down gracefully and stops holding blocks
	// back for the minimum insert interval, so that what it has is written and acknowledged at once.
	drainCtx context.Context
	drain    context.CancelFunc
	sem      chan struct{}

	topo   atomic.Pointer[Topology] // its shard layout never changes in a process (layout.go)
	layout layoutState
	// silent: shards whose last lookup had a replica that did not answer (their lookups read Keeper)
	silent sync.Map // int -> bool
	loc    atomic.Pointer[time.Location]

	mu      sync.Mutex
	parts   map[int32]*partState
	started bool

	cmu   sync.Mutex
	cells map[cellKey]*cellState // what this process proved about each cell's units

	genSeen atomic.Uint32 // the highest generation a lookup returned
	// plainUsable: rows mode, the generation read at start-up may be used for rows without provenance
	plainUsable atomic.Bool

	wmu   sync.Mutex
	hist  map[int]*shardHistory // per shard: the units INSERTs used (history.go)
	spans map[int]*spanState    // span guard: per shard, the last read of its record counters

	futureWarned sync.Map // partition (int32) -> time.Time of the last WARN about rows from the future (expired.go)

	qidPrefix string
	qidSeq    atomic.Uint64

	bmu      sync.Mutex
	blocked  map[int32]blockedState
	reported map[reportKey]bool

	lastConfigErr atomic.Int64 // unix nanos of cfg.Now()
	unhealthy     atomic.Pointer[string]
	fatal         atomic.Bool  // OnFatal has been called
	active        atomic.Int32 // processGroup calls in progress (Close waits for them, up to CloseGrace)
	wg            sync.WaitGroup
}

type blockedState struct {
	reason string
	since  time.Time
}

type reportKey struct {
	p      int32
	reason string
}

type pending struct {
	blk         Block
	first, last int64
	enq         time.Time
	done        chan writeResult
}

type writeResult struct {
	res Result
	err error
}

type partState struct {
	mu         sync.Mutex
	next       uint64
	queue      map[uint64]*pending
	running    bool
	lastStart  time.Time
	predLogged time.Time // last 'waits for its predecessor' log line
	taken      int       // blocks (seq next, next+1, ...) the pump has taken out of the queue and is writing
	gapSince   time.Time // the head seq has been missing (and nothing was being written) since; zero: no gap
}

// New creates a Sink; call Start before Write.
func New(cfg Config, be Backend) *Sink {
	cfg.defaults()
	ctx, cancel := context.WithCancel(context.Background())
	drainCtx, drain := context.WithCancel(ctx)
	s := &Sink{cfg: cfg, be: be, ctx: ctx, cancel: cancel, drainCtx: drainCtx, drain: drain,
		sem:   make(chan struct{}, cfg.MaxInFlight),
		parts: map[int32]*partState{}, blocked: map[int32]blockedState{}, reported: map[reportKey]bool{},
		cells: map[cellKey]*cellState{}, qidPrefix: randomHex(6)}
	s.loc.Store(time.UTC)
	return s
}

// Start runs the start-up checks (Backend.Check) and starts the background
// reporter. It may be called again after an error (Connect retries).
func (s *Sink) Start(ctx context.Context) error {
	topo, err := s.be.Check(ctx)
	if err != nil {
		return err
	}
	for _, w := range topo.Warnings {
		s.cfg.Log.Warn("sink: start-up check skipped", "detail", w)
	}
	if topo.Shards < 1 {
		topo.Shards = 1
	}
	if topo.Timezone != "" {
		loc, err := time.LoadLocation(topo.Timezone)
		if err != nil {
			return fmt.Errorf("sink: server time zone %q: %w", topo.Timezone, err)
		}
		s.loc.Store(loc)
	}
	s.startExpired(topo)
	if s.cfg.Mode == "rows" {
		_, why, err := s.readGeneration(ctx)
		if err != nil {
			return fmt.Errorf("sink: the generation (sanzu.sink_generation) could not be read at start-up: %w", err)
		}
		s.plainUsable.Store(why == "" || s.cfg.Variant.NoUsableWait)
	}
	if err := s.checkLayout(ctx, topo); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.topo.Load(); old != nil && !slices.Equal(layoutOf(*old), layoutOf(topo)) {
		return fmt.Errorf("sink: the shard layout changed while Connect runs, from %s to %s. %s", layoutText(layoutOf(*old)), layoutText(layoutOf(topo)), layoutSteps)
	}
	s.topo.Store(&topo)
	if !s.started && s.cfg.ReportInterval > 0 {
		s.started = true
		s.wg.Add(1)
		go s.reporter()
	}
	return nil
}

// Drain tells the sink the process is shutting down: blocks are no longer held back for
// MinInsertInterval (everything queued is written as soon as its predecessors are), so the engine's
// graceful stop can acknowledge it. Writes keep their guarantees; nothing is abandoned.
func (s *Sink) Drain() { s.drain() }

// Close stops background work; Writes in flight return an error.
//
// With CloseGrace > 0 it first lets the groups being written finish (their INSERTs keep the identical
// retry): cancelling a sent INSERT leaves an unknown outcome that the next owner can only count.
func (s *Sink) Close() {
	if g := s.cfg.CloseGrace; g > 0 {
		s.drain()
		deadline := time.Now().Add(g)
		for s.active.Load() > 0 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if s.active.Load() == 0 {
			s.lastOwnRound(time.Until(deadline))
		}
	}
	s.cancel()
	s.wg.Wait()
}

// Healthy is the readiness view: a recent config error, a topology change or a
// block waiting for its predecessor beyond the watchdog make it fail.
func (s *Sink) Healthy() error {
	if p := s.unhealthy.Load(); p != nil {
		return errors.New(*p)
	}
	if why := s.layoutHold(); why != "" {
		return errors.New("sink: nothing new is sent: " + why)
	}
	if t := s.lastConfigErr.Load(); t != 0 && s.cfg.Now().UnixNano()-t < int64(3*s.cfg.BackoffMax) {
		return errors.New("sink: configuration error talking to ClickHouse (see log class=config)")
	}
	return nil
}

func (s *Sink) topology() Topology {
	if t := s.topo.Load(); t != nil {
		return *t
	}
	return Topology{Shards: 1}
}

func (s *Sink) sleep(ctx context.Context, d time.Duration) error { return s.cfg.Sleep(ctx, d) }

func (s *Sink) part(p int32) *partState {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps := s.parts[p]
	if ps == nil {
		ps = &partState{next: 1, queue: map[uint64]*pending{}}
		s.parts[p] = ps
	}
	return ps
}

func mergeCtx(a, b context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(a)
	stop := context.AfterFunc(b, cancel)
	return ctx, func() { stop(); cancel() }
}

func blockRange(rows []Row) (first, last int64) {
	first, last = -2, -2
	for i := range rows {
		o := rows[i].Offset
		if i == 0 || o < first {
			first = o
		}
		if i == 0 || o > last {
			last = o
		}
	}
	return
}

// Write stores a block. It returns when every row is stored (inserted now or
// found stored) or reported in Result.Failures; it errors only on shutdown.
func (s *Sink) Write(ctx context.Context, blk Block) (Result, error) {
	if s.ctx.Err() != nil {
		return Result{}, s.ctx.Err()
	}
	if s.cfg.Mode == "rows" || blk.Seq == 0 || s.cfg.Variant.NoSequencing {
		return s.processDirect(ctx, blk)
	}
	ps := s.part(blk.Partition)
	first, last := blockRange(blk.Rows)
	s.cfg.Log.Debug("write", "partition", blk.Partition, "seq", blk.Seq, "rows", len(blk.Rows), "first", first, "last", last)
	pd := &pending{blk: blk, first: first, last: last, enq: s.cfg.Now(), done: make(chan writeResult, 1)}
	ps.mu.Lock()
	if _, dup := ps.queue[blk.Seq]; blk.Seq < ps.next || dup || blk.Seq < ps.next+uint64(ps.taken) {
		// a re-send of a resolved block, or of one the pump is writing right now (the retry wrapper):
		// no sequencing (queued under its own seq it would never be taken: the pump has moved past)
		ps.mu.Unlock()
		return s.processDirect(ctx, blk)
	}
	ps.queue[blk.Seq] = pd
	if !ps.running && ps.queue[ps.next] != nil {
		ps.running = true
		go s.pump(blk.Partition, ps)
	}
	ps.mu.Unlock()
	select {
	case r := <-pd.done:
		return r.res, r.err
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case <-s.ctx.Done():
		// closed: a block queued behind a missing predecessor would wait for ever
		return Result{}, s.ctx.Err()
	}
}

func (s *Sink) processDirect(ctx context.Context, blk Block) (Result, error) {
	// The work runs under the sink's context, not the caller's: an INSERT that was sent keeps its
	// identical retry when the engine cancels the caller at a graceful stop (only Close, after its
	// grace, cancels it). The caller just stops waiting.
	type out struct {
		res []Result
		err error
	}
	done := make(chan out, 1)
	s.active.Add(1) // counted from here: Close must not miss a goroutine that has not started yet
	go func() {
		defer s.active.Add(-1)
		res, err := s.processGroup(s.ctx, []*pending{{blk: blk}})
		done <- out{res, err}
	}()
	select {
	case o := <-done:
		if o.err != nil {
			return Result{}, o.err
		}
		return o.res[0], nil
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

// pump processes one partition's queue in seq order until it is empty or the
// next block has not arrived.
func (s *Sink) pump(p int32, ps *partState) {
	for {
		ps.mu.Lock()
		if ps.queue[ps.next] == nil {
			ps.running = false
			ps.mu.Unlock()
			return
		}
		wait := ps.lastStart.Add(s.cfg.MinInsertInterval).Sub(s.cfg.Now())
		ps.mu.Unlock()
		if wait > 0 && s.drainCtx.Err() == nil {
			if err := s.sleep(s.drainCtx, wait); err != nil && s.ctx.Err() != nil {
				s.failQueue(ps, err)
				return
			}
		}
		ps.mu.Lock()
		group := []*pending{ps.queue[ps.next]}
		delete(ps.queue, ps.next)
		rows := len(group[0].blk.Rows)
		for {
			prev := group[len(group)-1]
			nx := ps.queue[ps.next+uint64(len(group))]
			if nx == nil || len(nx.blk.Rows) == 0 || len(prev.blk.Rows) == 0 || nx.first != prev.last+1 || rows+len(nx.blk.Rows) > s.cfg.MaxRows {
				break
			}
			delete(ps.queue, ps.next+uint64(len(group)))
			group = append(group, nx)
			rows += len(nx.blk.Rows)
		}
		ps.lastStart = s.cfg.Now()
		ps.taken = len(group)
		ps.mu.Unlock()

		res, err := s.processGroup(s.ctx, group)
		if err != nil {
			ps.mu.Lock()
			ps.taken = 0
			ps.mu.Unlock()
			for _, g := range group {
				g.done <- writeResult{err: err}
			}
			s.failQueue(ps, err)
			return
		}
		ps.mu.Lock()
		ps.next += uint64(len(group))
		ps.taken = 0
		ps.mu.Unlock()
		for i, g := range group {
			g.done <- writeResult{res: res[i]}
		}
	}
}

func (s *Sink) failQueue(ps *partState, err error) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	for k, pd := range ps.queue {
		pd.done <- writeResult{err: err}
		delete(ps.queue, k)
	}
	ps.running = false
}

type identity struct {
	p int32
	o int64
	t int64
}

// processGroup stores the rows of the (coalesced) blocks and returns one Result per block.
func (s *Sink) processGroup(ctx context.Context, group []*pending) ([]Result, error) {
	s.active.Add(1)
	defer s.active.Add(-1)
	results := make([]Result, len(group))
	var items []*item
	seen := map[identity]bool{}
	for bi, pd := range group {
		for i := range pd.blk.Rows {
			r := &pd.blk.Rows[i]
			if r.Err != nil {
				results[bi].Failures = append(results[bi].Failures, RowFailure{Index: i, Err: r.Err, Decode: true})
				s.cfg.Metrics.Rows("dlq", 1)
				continue
			}
			if err := s.expired(r); err != nil {
				results[bi].Failures = append(results[bi].Failures, RowFailure{Index: i, Err: err})
				s.cfg.Metrics.Rows("dlq", 1)
				if em, ok := s.cfg.Metrics.(ExpiredMetrics); ok {
					em.ExpiredRows(1)
				}
				continue
			}
			s.noteFuture(r)
			if r.HasProvenance() {
				id := identity{r.Partition, r.Offset, r.Time}
				if seen[id] {
					continue // same-process re-delivery: one copy per INSERT
				}
				seen[id] = true
			}
			items = append(items, &item{row: r, blk: bi, idx: i})
		}
	}
	loc := s.loc.Load()
	topo := s.topology()
	claims := plainClaims(items, s.cfg.MaxRows, s.cfg.Mode == "rows")
	claims = append(claims, cutClaims(items, cutOpts{loc: loc, maxRows: s.cfg.MaxRows, shards: topo.Shards, weights: topo.Weights,
		spanDays: s.cfg.Variant.ClaimSpansDays})...)
	allFails := make([][]failure, len(claims))
	errs := make([]error, len(claims))
	if n := s.cfg.ClaimConcurrency; n <= 1 || len(claims) <= 1 {
		for k, c := range claims {
			ci := claimInfo{partition: c.partition, day: c.day, shard: c.shard, plain: c.plain}
			if allFails[k], errs[k] = s.resolve(ctx, ci, c.items); errs[k] != nil {
				return nil, errs[k]
			}
			s.clearBlocked(ci.partition) // the claim ended
		}
	} else {
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		// Claims of one cell (a cell's rows beyond max_rows) run one after the other in one chain: at
		// the same time they would take the same unit index, and all but one would settle.
		var chains [][]int
		chainOf := map[cellKey]int{}
		for k, c := range claims {
			ck := cellKey{c.partition, c.day, c.shard}
			if i, ok := chainOf[ck]; ok && !c.plain {
				chains[i] = append(chains[i], k)
				continue
			}
			if !c.plain {
				chainOf[ck] = len(chains)
			}
			chains = append(chains, []int{k})
		}
		sem := make(chan struct{}, n)
		var wg sync.WaitGroup
		for _, chain := range chains {
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				for _, k := range chain {
					c := claims[k]
					ci := claimInfo{partition: c.partition, day: c.day, shard: c.shard, plain: c.plain}
					if allFails[k], errs[k] = s.resolve(cctx, ci, c.items); errs[k] != nil {
						cancel() // the group fails as a whole: stop the others
						return
					}
				}
			}()
		}
		wg.Wait()
		// the cause, not the cancellation it triggered in the siblings
		var first error
		for _, err := range errs {
			if err != nil && (first == nil || errors.Is(first, context.Canceled) && !errors.Is(err, context.Canceled)) {
				first = err
			}
		}
		if first != nil {
			return nil, first
		}
		// every claim of the group ended (a claim ending earlier does not clear its partition: a sibling
		// of the same partition may still hold)
		for _, c := range claims {
			s.clearBlocked(c.partition)
		}
	}
	for _, fails := range allFails {
		for _, f := range fails {
			results[f.it.blk].Failures = append(results[f.it.blk].Failures, RowFailure{Index: f.it.idx, Err: f.err})
		}
	}
	for i := range results {
		sort.Slice(results[i].Failures, func(a, b int) bool { return results[i].Failures[a].Index < results[i].Failures[b].Index })
	}
	return results, nil
}

// ---- blocked state and gauges ----

// setBlocked marks partition p as making no progress, for reason. The duration (the gauge
// sanzu_sink_partition_blocked_seconds) counts from the first moment without progress and survives a
// change of reason (a transient error inside a visibility hold does not restart it); only progress or the
// end of the claim clears it (clearBlocked), never a query or an INSERT that merely succeeds.
func (s *Sink) setBlocked(p int32, reason string) {
	s.bmu.Lock()
	defer s.bmu.Unlock()
	cur, ok := s.blocked[p]
	if ok && cur.reason == reason {
		return
	}
	since := s.cfg.Now()
	if ok {
		since = cur.since
	}
	s.blocked[p] = blockedState{reason: reason, since: since}
}

func (s *Sink) isBlocked(p int32) bool {
	s.bmu.Lock()
	defer s.bmu.Unlock()
	_, ok := s.blocked[p]
	return ok
}

func (s *Sink) clearBlocked(p int32) {
	s.bmu.Lock()
	delete(s.blocked, p)
	s.bmu.Unlock()
}

func (s *Sink) reporter() {
	defer s.wg.Done()
	var lastTopo time.Time
	for {
		if s.sleep(s.ctx, s.cfg.ReportInterval) != nil {
			return
		}
		s.report()
		if s.cfg.TopologyRefresh > 0 && s.cfg.Now().Sub(lastTopo) >= s.topologyEvery() {
			lastTopo = s.cfg.Now()
			s.refreshTopology()
		}
		s.checkOwn(s.ctx)
	}
}

// TopologyBackend is optional on Backend: the topology alone, without the start-up checks. The periodic
// refresh reads it every TopologyRefresh, so it must stay cheap. DedupWindowSeconds is 0 when it was not read;
// Timezone and Warnings are the start-up check's, and RawTTL if the refresh could not read it. A Backend without it is refreshed through Check.
type TopologyBackend interface {
	Topology(ctx context.Context) (Topology, error)
}

var _ TopologyBackend = (*HTTPBackend)(nil)

// readTopology reads the current topology for the refresh; what only the start-up check reads is kept.
func (s *Sink) readTopology(ctx context.Context) (Topology, error) {
	tb, ok := s.be.(TopologyBackend)
	if !ok {
		return s.be.Check(ctx)
	}
	t, err := tb.Topology(ctx)
	if err != nil {
		return t, err
	}
	if old := s.topo.Load(); old != nil {
		t.Timezone, t.Warnings = old.Timezone, old.Warnings
		if !t.RawTTLRead {
			t.RawTTL = old.RawTTL
		}
		if t.DedupWindowSeconds <= 0 {
			t.DedupWindowSeconds = old.DedupWindowSeconds
		}
	}
	return t, nil
}

func (s *Sink) refreshTopology() {
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	t, err := s.readTopology(ctx)
	if err != nil {
		var ie *IdentityError
		if !errors.As(err, &ie) {
			if s.ctx.Err() == nil { // transient: the next refresh tries again, but never silently
				s.cfg.Log.Warn("sink: the topology refresh failed; replicas added to or removed from the cluster are not picked up until one succeeds", "err", err)
			}
			return
		}
		msg := ie.Error()
		s.cfg.Log.Error("clickhouse error", "class", "config", "op", "topology", "err", err)
		s.cfg.Metrics.Errors(ClassConfig.String(), 1)
		// never over another reason (predecessor): that needs a restart
		if p := s.unhealthy.Load(); p == nil || strings.HasPrefix(*p, identityErrorPrefix) {
			s.unhealthy.CompareAndSwap(p, &msg)
		}
		return
	}
	// the replicas could be told apart again (a DNS update during a ClickHouse restart): ready again
	if p := s.unhealthy.Load(); p != nil && strings.HasPrefix(*p, identityErrorPrefix) {
		s.unhealthy.CompareAndSwap(p, nil)
	}
	if old := s.topo.Load(); old != nil {
		if !s.noteLayout(ctx, *old, t) {
			return
		}
		if t.RawTTL != old.RawTTL {
			s.startExpired(t) // the TTL of raw was changed: the new age limit, in the log and the gauges
		}
	}
	s.topo.Store(&t) // replicas added to or removed from the cluster definition count from now on
}

func (s *Sink) shardSilent(shard int) bool {
	v, _ := s.silent.Load(shard)
	return v == true
}

func (s *Sink) setShardSilent(shard int, on bool) {
	if on {
		s.silent.Store(shard, true)
	} else {
		s.silent.Delete(shard)
	}
}

func (s *Sink) report() {
	now := s.cfg.Now()
	cur := map[reportKey]float64{}
	s.bmu.Lock()
	for p, b := range s.blocked {
		cur[reportKey{p, b.reason}] = now.Sub(b.since).Seconds()
	}
	s.bmu.Unlock()
	s.mu.Lock()
	for p, ps := range s.parts {
		ps.mu.Lock()
		// A gap: blocks are queued, the one that is next has never arrived, and the partition's
		// pump is idle. While the pump is writing the head block (a long retry, a visibility hold)
		// the later blocks wait behind a block the sink HAS: that is slow, not a gap.
		if gap := !ps.running && len(ps.queue) > 0 && ps.queue[ps.next] == nil; !gap {
			ps.gapSince = time.Time{}
		} else {
			if ps.gapSince.IsZero() {
				ps.gapSince = now
			}
			d := now.Sub(ps.gapSince)
			cur[reportKey{p, ReasonPredecessor}] = d.Seconds()
			if d > s.cfg.PredecessorWatchdog {
				msg := fmt.Sprintf("sink: partition %d waits %s for block seq %d, which never reached the sink (a bug)", p, d.Round(time.Second), ps.next)
				s.unhealthy.Store(&msg)
				// once, then every 5 minutes (the report runs every second)
				if ps.predLogged.IsZero() || now.Sub(ps.predLogged) >= 5*time.Minute {
					ps.predLogged = now
					s.cfg.Log.Error("block waits for its predecessor", "partition", p, "seq", ps.next, "wait", d)
				}
				if s.cfg.OnFatal != nil && !s.fatal.Swap(true) {
					defer s.cfg.OnFatal(msg) // after the locks are released
				}
			}
		}
		ps.mu.Unlock()
	}
	s.mu.Unlock()
	for k, v := range cur {
		s.cfg.Metrics.PartitionBlocked(k.p, k.reason, v)
		s.reported[k] = true
	}
	for k := range s.reported {
		if _, ok := cur[k]; !ok {
			s.cfg.Metrics.PartitionBlocked(k.p, k.reason, 0)
			delete(s.reported, k)
		}
	}
}

func (s *Sink) noteErr(p int32, what string, err error) {
	cls := Classify(err)
	s.cfg.Metrics.Errors(cls.String(), 1)
	switch cls {
	case ClassConfig:
		s.lastConfigErr.Store(s.cfg.Now().UnixNano())
		s.setBlocked(p, ReasonConfig)
		s.cfg.Log.Error("clickhouse error", "class", "config", "op", what, "partition", p, "err", err)
	case ClassData:
		if what != "insert" { // a read is retried for ever, whatever its error: it holds the partition
			s.setBlocked(p, ReasonTransient)
		}
		s.cfg.Log.Warn("clickhouse error", "class", "data", "op", what, "partition", p, "err", err)
	default:
		s.setBlocked(p, ReasonTransient)
		s.cfg.Log.Warn("clickhouse error", "class", "transient", "op", what, "partition", p, "err", err)
	}
}

func (s *Sink) slot(ctx context.Context) (func(), error) {
	select {
	case s.sem <- struct{}{}:
		return func() { <-s.sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
