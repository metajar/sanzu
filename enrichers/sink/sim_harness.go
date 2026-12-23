package sink

// Simulation support: a fake ClickHouse (sim_fake.go) and a multi-writer
// scenario runner. Test-only in spirit, but exported (RunSimulation) so that the
// Connect and Bento adapters, which live in other modules, can drive the same
// property test through their own output component.

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type countMetrics struct {
	onStored                 func() // rows resolved as already stored: progress of the process for the unseen-hold watch
	inserted, already, dlq   atomic.Int64
	claimsLost, rollupsUnver atomic.Int64
	errs                     [3]atomic.Int64
	detail, settles, foreign atomic.Int64
	future                   atomic.Int64
	windowReads              map[string]int     // guarded by mu
	spans                    map[string]float64 // DedupWindowSpan by "shard/table", guarded by mu
	mu                       sync.Mutex
	heals                    map[string]int
	blockedMax               map[string]float64
}

func (m *countMetrics) healCount(result string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.heals[result]
}

// healsCounted: heals that gave up and counted their INSERT.
func (m *countMetrics) healsCounted() (n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for r, c := range m.heals {
		if r != HealOK && r != HealMVOK {
			n += c
		}
	}
	return n
}

func (m *countMetrics) Rows(r string, n int) {
	switch r {
	case "inserted":
		m.inserted.Add(int64(n))
	case "already_stored":
		m.already.Add(int64(n))
		if n > 0 && m.onStored != nil {
			m.onStored()
		}
	case "dlq":
		m.dlq.Add(int64(n))
	}
}
func (m *countMetrics) PartitionBlocked(_ int32, reason string, sec float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.blockedMax == nil {
		m.blockedMax = map[string]float64{}
	}
	m.blockedMax[reason] = max(m.blockedMax[reason], sec)
}

// maxBlocked: the largest sanzu_sink_partition_blocked_seconds reported for reason.
func (m *countMetrics) maxBlocked(reason string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.blockedMax[reason]
}

// UnverifiedBlocks: no longer a possible outcome of the sink. It goes with the method of Metrics.
func (m *countMetrics) UnverifiedBlocks(int)    { panic("sink: a block was given up as unverified") }
func (m *countMetrics) ClaimsLost(n int)        { m.claimsLost.Add(int64(n)) }
func (m *countMetrics) RollupsUnverified(n int) { m.rollupsUnver.Add(int64(n)) } // the WARN line names the token (countLog)
func (m *countMetrics) RollupHeals(result string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.heals == nil {
		m.heals = map[string]int{}
	}
	m.heals[result] += n
}
func (m *countMetrics) Errors(c string, n int)     {}
func (m *countMetrics) ReplicaSkipped(string, int) {}
func (m *countMetrics) LookupSeconds(float64)      {}
func (m *countMetrics) InsertSeconds(float64)      {}
func (m *countMetrics) LookupRowsRead(int64)       {}
func (m *countMetrics) Settles(n int)              { m.settles.Add(int64(n)) }
func (m *countMetrics) DedupWindowSpan(shard int, table string, seconds float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.spans == nil {
		m.spans = map[string]float64{}
	}
	m.spans[fmt.Sprintf("%d/%s", shard, table)] = seconds
}

func (m *countMetrics) span(shard int, table string) (float64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.spans[fmt.Sprintf("%d/%s", shard, table)]
	return v, ok
}

func (m *countMetrics) WindowReads(kind string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.windowReads == nil {
		m.windowReads = map[string]int{}
	}
	m.windowReads[kind] += n
}

func (m *countMetrics) windowRead(kind string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.windowReads[kind]
}
func (m *countMetrics) ForeignOffsets(n int) { m.foreign.Add(int64(n)) }
func (m *countMetrics) FutureRows(n int)     { m.future.Add(int64(n)) }
func (m *countMetrics) DetailLookups(n int)  { m.detail.Add(int64(n)) }
func (m *countMetrics) InsertRows(int)       {}
func (m *countMetrics) Inserts(int)          {}

type kpart struct {
	end       int64
	committed int64
	owner     int
	gen       int
	rows      []Row
}

// SimWriter is what a scenario drives: the core Sink, or an adapter around it.
type SimWriter interface {
	Write(ctx context.Context, blk Block) (Result, error)
	Close()
}

// SimFactory builds one writer on the fake backend. cfg carries the virtual
// clock, the metrics to feed (the scenario's counters) and the test variant;
// adapters apply what they can and tee their metrics into cfg.Metrics.
type SimFactory func(be Backend, cfg Config) (SimWriter, error)

func coreFactory(be Backend, cfg Config) (SimWriter, error) {
	s := New(cfg, be)
	if err := s.Start(context.Background()); err != nil {
		return nil, err
	}
	return s, nil
}

type writer struct {
	id      int
	sink    SimWriter
	metrics *countMetrics
	mu      sync.Mutex
	seq     map[int32]uint64
}

func (w *writer) nextSeq(p int32) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.seq[p]++
	return w.seq[p]
}

type scenario struct {
	seed        int64
	writers     int
	partitions  int
	rows        int
	maxBlock    int
	depth       int
	shards      int
	reassign    int // ops between reassignments (0 = none)
	maxReassign int
	faults      faultCfg
	variant     Variant
	badRows     int
	decodeBad   int
	stepSecs    int64
	maxRows     int
	factory     SimFactory
	pStop       float64 // per INSERT: the sending writer is stopped after the raw commit (rollup pushes lost)
	maxStops    int
	// zombies: a consumer that lost its partition keeps writing zombieBlocks more blocks after skipping
	// zombieHole offsets of its stream (the Docker p13 trace: the old owner's stream skipped 240 records
	// the new owner stored, then went on; redpanda connect kafka_franz on a revoke)
	zombieBlocks int
	zombieHole   int64
}

type harness struct {
	sc        scenario
	clock     *vclock
	fake      *fakeCH
	writers   []*writer
	mu        sync.Mutex
	kparts    []*kpart
	rng       *rand.Rand
	wg        sync.WaitGroup
	failed    map[identity]bool
	reassigns int
	badSet    map[identity]bool // (p,o,0)
	dead      map[int]bool      // writers stopped by a cancelled INSERT
	stops     int
	decSet    map[identity]bool
	gone      map[identity]bool // rows an operator deleted for good (until they are read again)
	classes   map[string]int    // rollup deviations of documented classes (rows), filled by check
}

func randScenario(seed int64) scenario {
	r := rand.New(rand.NewSource(seed))
	sc := scenario{seed: seed, writers: 2 + r.Intn(3), partitions: 1 + r.Intn(3), rows: 30 + r.Intn(150),
		maxBlock: 1 + r.Intn(40), depth: 1 + r.Intn(3), shards: 1, stepSecs: []int64{1, 30, 1500, 20000}[r.Intn(4)],
		maxRows: []int{50000, 7, 25}[r.Intn(3)]}
	if r.Intn(5) == 0 {
		sc.shards = 2
	}
	sc.reassign = 20 + r.Intn(120)
	sc.maxReassign = 4 + r.Intn(12)
	sc.faults = faultCfg{
		pErrBefore: r.Float64() * 0.15, pLostReply: r.Float64() * 0.15, pMVFail: r.Float64() * 0.15,
		pMVLong: r.Float64() * 0.01, p319: r.Float64() * 0.12, pLookupErr: r.Float64() * 0.1,
		pDown: r.Float64() * 0.01, downMax: 20 * time.Minute,
		lagMax: time.Duration(r.Intn(60)) * time.Second, delayMax: time.Duration(r.Intn(3)) * time.Second * time.Duration(r.Intn(2)),
		rollups: 2, pActivate: r.Float64() * 0.3, activateMax: time.Duration(1+r.Intn(8)) * time.Second,
	}
	if r.Intn(3) == 0 {
		sc.badRows = 1 + r.Intn(3)
	}
	if r.Intn(3) == 0 {
		sc.decodeBad = 1 + r.Intn(3)
	}
	return sc
}

func newHarness(sc scenario) *harness {
	h := &harness{sc: sc, clock: newVClock(), rng: rand.New(rand.NewSource(sc.seed * 7919)), failed: map[identity]bool{},
		badSet: map[identity]bool{}, decSet: map[identity]bool{}, dead: map[int]bool{}}
	h.fake = newFake(h.clock, sc.seed*31+1, sc.shards, sc.faults)
	// Kafka partitions: rows around midnight
	midnight := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).Unix()
	for p := 0; p < sc.partitions; p++ {
		kp := &kpart{end: int64(sc.rows), owner: -1}
		base := midnight - int64(5+h.rng.Intn(sc.rows))*sc.stepSecs
		for o := int64(0); o < kp.end; o++ {
			kp.rows = append(kp.rows, Row{Partition: int32(p), Offset: o, Time: base + o*sc.stepSecs,
				Body: []byte(fmt.Sprintf(`{"p":%d,"o":%d}`, p, o))})
		}
		h.kparts = append(h.kparts, kp)
	}
	// Restarts during an unknown INSERT (drawn separately, like the ghosts)
	if sr := rand.New(rand.NewSource(sc.seed * 15485863)); sc.writers > 1 && sr.Intn(3) == 0 {
		h.sc.pStop = 0.01 + sr.Float64()*0.05
		h.sc.maxStops = 1 + sr.Intn(2)
	}
	// Zombies with a hole (drawn separately, like the ghosts)
	if zr := rand.New(rand.NewSource(sc.seed * 49979687)); sc.writers > 1 && zr.Intn(2) == 0 {
		h.sc.zombieBlocks = 1 + zr.Intn(4)
		h.sc.zombieHole = 1 + int64(zr.Intn(30))
	}
	// Foreign identities (drawn separately: the scenarios of the fixed seeds stay as they were)
	if fr := rand.New(rand.NewSource(sc.seed * 104729)); fr.Intn(3) == 0 {
		h.fake.ghost = map[identity]bool{}
		for i, n := 0, 1+fr.Intn(3); i < n; i++ {
			h.fake.ghost[identity{int32(fr.Intn(sc.partitions)), int64(fr.Intn(sc.rows)), 0}] = true
		}
		// a third of them also show in the detail answer (drawn after every existing draw: the ghosts stay as they were)
		ids := make([]identity, 0, len(h.fake.ghost))
		for id := range h.fake.ghost {
			ids = append(ids, id)
		}
		slices.SortFunc(ids, func(a, b identity) int { return cmp.Or(cmp.Compare(a.p, b.p), cmp.Compare(a.o, b.o)) })
		for _, id := range ids { // sorted: the draws must not depend on the map order
			if fr.Intn(3) == 0 {
				if h.fake.ghostShow == nil {
					h.fake.ghostShow = map[identity]bool{}
				}
				h.fake.ghostShow[id] = true
			}
		}
	}
	pick := func() (int32, int64) { return int32(h.rng.Intn(sc.partitions)), int64(h.rng.Intn(sc.rows)) }
	for i := 0; i < sc.badRows; i++ {
		p, o := pick()
		h.badSet[identity{p, o, 0}] = true
		h.fake.markBad(p, o)
	}
	for i := 0; i < sc.decodeBad; i++ {
		p, o := pick()
		if h.badSet[identity{p, o, 0}] {
			continue
		}
		h.decSet[identity{p, o, 0}] = true
		h.kparts[p].rows[o].Err = fmt.Errorf("decode failure")
	}
	// With a foreign identity in play a long visibility timeout makes a wedge visible: the claim
	// must go on after a settle, not wait for the timeout (checked in run).
	visibility := 60 * time.Minute
	if len(h.fake.ghost) > 0 {
		visibility = 12 * time.Hour
	}
	for i := 0; i < sc.writers; i++ {
		m := &countMetrics{}
		m.onStored = func(id int) func() { return func() { h.fake.watchProc(id) } }(i)
		cfg := Config{Topic: "flows-raw", MaxRows: sc.maxRows, ClaimConcurrency: 1, MinInsertInterval: time.Duration(h.rng.Intn(3)) * time.Second,
			IdenticalRetryTimeout: 10 * time.Minute, VisibilityTimeout: visibility, MaxInFlight: 4,
			BackoffInitial: time.Second, BackoffMax: 10 * time.Second, Now: h.clock.Now, Sleep: h.fake.watchSleep(i, h.clock.Sleep),
			Metrics: m, Variant: sc.variant, ReportInterval: -1, Settle: 10 * time.Second, NoHeal: sc.variant.NoHeal}
		var dump slog.Handler
		if os.Getenv("SINK_DUMP") != "" {
			dump = &evHandler{f: h.fake, id: i}
		}
		cfg.Log = slog.New(&countLog{t: h.fake.truth, f: h.fake, proc: i, next: dump})
		mk := sc.factory
		if mk == nil {
			mk = coreFactory
		}
		sw, err := mk(&stopBackend{Backend: h.fake, h: h, id: i}, cfg)
		if err != nil {
			panic(err)
		}
		w := &writer{id: i, sink: sw, metrics: m, seq: map[int32]uint64{}}
		h.writers = append(h.writers, w)
	}
	return h
}

func (h *harness) commit(p int32, w, gen int, off int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	kp := h.kparts[p]
	if kp.owner == w && kp.gen == gen && off > kp.committed {
		kp.committed = off
	}
}

func (h *harness) isOwner(p int32, w, gen int) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	kp := h.kparts[p]
	return kp.owner == w && kp.gen == gen
}

// assign gives partition p to writer w and starts its consumer.
func (h *harness) assign(p int32, w int) {
	h.mu.Lock()
	kp := h.kparts[p]
	kp.owner = w
	kp.gen++
	gen := kp.gen
	start := kp.committed
	h.mu.Unlock()
	h.wg.Add(1)
	go h.consume(h.writers[w], p, gen, start)
}

// pickWriterLocked draws a writer; a stopped one is skipped (the draw itself is unchanged when none is).
func (h *harness) pickWriterLocked() int {
	w := h.rng.Intn(h.sc.writers)
	for h.dead[w] {
		w = (w + 1) % h.sc.writers
	}
	return w
}

// shouldStop: the INSERT of writer id is cancelled by a stop of that process (at least one writer stays).
func (h *harness) shouldStop(id int) bool {
	if h.sc.pStop == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stops >= h.sc.maxStops || h.dead[id] || len(h.dead)+1 >= h.sc.writers || h.rng.Float64() >= h.sc.pStop {
		return false
	}
	h.dead[id] = true
	h.stops++
	return true
}

// stopBackend is a writer's view of the fake: it can end the writer's process in the middle of an INSERT.
type stopBackend struct {
	Backend
	h  *harness
	id int
}

// FinishedUnits: the embedded Backend does not promote it.
func (b *stopBackend) FinishedUnits(ctx context.Context, q FinishedQuery) ([]FinishedUnit, []string, error) {
	return b.h.fake.FinishedUnitsBy(b.id, ctx, q)
}

func (b *stopBackend) UnitRows(ctx context.Context, q UnitQuery) ([]UnitHolder, []string, error) {
	return b.h.fake.unitRowsBy(b.id, ctx, q)
}

func (b *stopBackend) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	hits, answered, err := b.Backend.Detail(ctx, q)
	b.h.fake.met(b.id, q.Day, q.Partition, hits, b.h.clock.Now())
	return hits, answered, err
}

func (b *stopBackend) Insert(ctx context.Context, req InsertRequest) (err error) {
	defer func() { b.h.fake.outcome(b.id, req, err) }()
	b.h.fake.mu.Lock()
	b.h.fake.longHeld(b.id, req)
	b.h.fake.mu.Unlock()
	if !b.h.shouldStop(b.id) {
		return b.Backend.Insert(ctx, req)
	}
	defer b.h.fake.gone(b.id)
	req.dropMV = true // the raw part commits, the rollup pushes die with the query
	err = b.Backend.Insert(ctx, req)
	b.h.writers[b.id].sink.Close() // the process stops: no identical retry
	if err == nil {
		err = context.Canceled
	}
	return err
}

func (h *harness) maybeReassign() {
	sc := h.sc
	if sc.reassign == 0 {
		return
	}
	h.mu.Lock()
	h.reassigns++
	n := h.reassigns
	h.mu.Unlock()
	if n%sc.reassign != 0 || n/sc.reassign > sc.maxReassign {
		return
	}
	h.mu.Lock()
	p := int32(h.rng.Intn(sc.partitions))
	w := h.pickWriterLocked()
	h.mu.Unlock()
	h.assign(p, w)
}

func (h *harness) consume(w *writer, p int32, gen int, pos int64) {
	defer h.wg.Done()
	r := rand.New(rand.NewSource(h.sc.seed*131 + int64(p)*17 + int64(gen)*7 + int64(w.id)))
	kp := h.kparts[p]
	depth := make(chan struct{}, h.sc.depth)
	var amu sync.Mutex
	done := map[int64]int64{} // block start -> end
	cur := pos
	zombie := 0 // blocks written after the partition was revoked
	for pos < kp.end {
		if !h.isOwner(p, w.id, gen) {
			if zombie >= h.sc.zombieBlocks {
				break
			}
			if zombie == 0 {
				pos = min(pos+h.sc.zombieHole, kp.end) // the hole: records the new owner stores
				if pos >= kp.end {
					break
				}
			}
			zombie++
		}
		n := int64(1 + r.Intn(h.sc.maxBlock))
		if pos+n > kp.end {
			n = kp.end - pos
		}
		rows := make([]Row, n)
		copy(rows, kp.rows[pos:pos+n])
		blk := Block{Topic: "flows-raw", Partition: p, Seq: w.nextSeq(p), Rows: rows}
		start, end := pos, pos+n
		pos = end
		depth <- struct{}{}
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			endWatch := h.fake.watchBegin(w.id, blk.Partition, w.sink)
			res, err := w.sink.Write(context.Background(), blk)
			endWatch()
			<-depth
			if err != nil {
				return
			}
			h.fake.ack(w.id, blk.Rows) // a claim that finished: what the SHORT verdict needs to see
			h.mu.Lock()
			for _, f := range res.Failures {
				row := blk.Rows[f.Index]
				h.failed[identity{row.Partition, row.Offset, 0}] = true
			}
			h.mu.Unlock()
			amu.Lock()
			done[start] = end
			for {
				e, ok := done[cur]
				if !ok {
					break
				}
				delete(done, cur)
				cur = e
			}
			c := cur
			amu.Unlock()
			h.commit(p, w.id, gen, c)
		}()
	}
}

func (h *harness) allCommitted() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, kp := range h.kparts {
		if kp.committed < kp.end {
			return false
		}
	}
	return true
}

// randN draws from the scenario's generator under the harness lock: the fake's tick hook
// (maybeReassign) runs on sink goroutines and draws from it too.
func (h *harness) randN(n int) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.rng.Intn(n)
}

// run executes the scenario and returns the violations of the guarantee.
func (h *harness) run(timeout time.Duration) []string {
	h.fake.onTick = h.maybeReassign
	for p := 0; p < h.sc.partitions; p++ {
		h.assign(int32(p), h.randN(h.sc.writers))
	}
	virtualStart := h.clock.Now()
	deadline := time.Now().Add(timeout)
	for !h.allCommitted() {
		if time.Now().After(deadline) {
			h.stop()
			return []string{"TIMEOUT: not every partition committed"}
		}
		// a partition whose owner finished before the last reassignment may need a fresh consumer
		h.mu.Lock()
		var stuck []int32
		for p, kp := range h.kparts {
			if kp.committed < kp.end && (h.consumersIdleLocked(kp) || kp.owner >= 0 && h.dead[kp.owner]) {
				stuck = append(stuck, int32(p))
			}
		}
		h.mu.Unlock()
		for _, p := range stuck {
			h.mu.Lock()
			w := h.pickWriterLocked()
			h.mu.Unlock()
			h.assign(p, w)
		}
		time.Sleep(200 * time.Microsecond)
	}
	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
		h.stop()
		return []string{"TIMEOUT: writes did not finish"}
	}
	for _, w := range h.writers {
		w.sink.Close()
	}
	elapsed := h.clock.Now().Sub(virtualStart) // before settle(), which jumps the clock
	h.fake.settle()
	v := h.check()
	if w := wedged(len(h.fake.ghost) > 0, elapsed, outageCredit(h.fake.outIv, virtualStart, virtualStart.Add(elapsed))); w != "" {
		v = append(v, w)
	}
	return v
}

// consumersIdleLocked is a heuristic: not tracked precisely; reassigning is always safe.
func (h *harness) consumersIdleLocked(kp *kpart) bool { return false }

// SimMVExplained counts rollup deviations (short or doubled positions) explained by an MV failure.
var SimMVExplained atomic.Int64

// Detail misses of the older sweep: all, those that dropped one part only, and those of them that dropped the part of
// the claim's own row while a foreign hit of that offset stayed.
var SimDetailMisses, SimDetailPartMisses, SimDetailForeignKept atomic.Int64

// SimHealed / SimHealCounted: heals done and heal attempts that only counted, over all scenarios.
var SimHealed, SimHealCounted atomic.Int64

// failOnShownReuse: an index used again although the INSERT log showed it is a violation by itself. SANZU_FAIL_SHOWN=0 turns it off.
// amplify (SANZU_AMPLIFY=1, older sweep, default off, no draw changes): a detail miss in most claims, many unknown
// Keeper outcomes, and uncommitted local parts that live 1 ms to 8 s instead of 1 to 300 s. It makes the class of
// seed 3111 (a unit that shows uncommitted and commits under the same token during the settle) frequent. It does NOT
// show the revert of 8f18b31 (a foreign row of the claim's time range counted as found): measured 0 of 6000 without
// outages; that behaviour is protected by TestVanishedRowBesideAForeignOneThatShows and by 0e458f0 (openOnly settles).
var amplify = os.Getenv("SANZU_AMPLIFY") != ""

var failOnShownReuse = os.Getenv("SANZU_FAIL_SHOWN") != "0"

func (h *harness) check() []string {
	v := append(slices.Clone(h.fake.truth.unnamed), h.fake.truth.resentLost...)
	if failOnShownReuse {
		v = append(v, h.fake.truth.shown...)
	}
	// Raw: every row once. The rollups: every row once, or a documented deviation that the fake's ledger proves
	// for that very row (sim_truth.go).
	giveUps := map[int]int{}
	for _, w := range h.writers {
		SimHealed.Add(int64(w.metrics.healCount(HealOK)))
		counts := w.metrics.rollupsUnver.Load()
		if m := h.fake.countsWithoutLine(w.id, counts); m != "" && !noCountLineCheck {
			v = append(v, m)
		}
		SimHealCounted.Add(counts)
		// a heal that gave up is counted under its reason too; the rest are identical retries given up
		giveUps[w.id] = int(counts) - w.metrics.healsCounted()
	}
	var dups int
	for si, reps := range h.fake.reps {
		for _, rep := range reps {
			if h.fake.dropped[rep] {
				continue
			}
			raw := h.fake.rawCount(rep)
			for p := 0; p < h.sc.partitions; p++ {
				for o := int64(0); o < int64(h.sc.rows); o++ {
					row := h.kparts[p].rows[o]
					id := identity{row.Partition, row.Offset, row.Time}
					key := identity{row.Partition, row.Offset, 0}
					n := raw[id]
					if ShardOf(row.Partition, row.Offset, UniformWeights(h.sc.shards)) != si {
						if n != 0 {
							v = append(v, fmt.Sprintf("WRONGSHARD %s row (%d,%d)", rep, p, o))
						}
						continue
					}
					switch {
					case h.badSet[key] || h.decSet[key]:
						if n != 0 {
							v = append(v, fmt.Sprintf("ILLEGAL %s: row (%d,%d) must not be stored, found %d", rep, p, o, n))
						}
					case n == 0 && h.gone[id] && !h.fake.truth.diskRaws[id].IsZero():
						if h.classes == nil {
							h.classes = map[string]int{}
						}
						h.classes["disk_loss_acked"]++ // raw lost the only copy of a row whose offset was acked before the crash
					case n == 0 && h.fake.diskLossConfirmed(id):
						if h.classes == nil {
							h.classes = map[string]int{}
						}
						h.classes["disk_loss_confirmed"]++ // confirmed before the crash, its block acknowledged after it
					case n == 0 && h.gone[id]:
						// deleted, and not read from Kafka since
					case n == 0:
						v = append(v, fmt.Sprintf("LOSS %s: row (%d,%d) missing", rep, p, o))
					case n > 1 && h.fake.dupPowerLossUnitReuse(id):
						if h.classes == nil {
							h.classes = map[string]int{}
						}
						h.classes["power_loss_unit_reused_duplicate"]++ // documented limit: both servers lost the disk, the log that showed the unit was gone
					case n > 1 && h.fake.dupSilentLost(id):
						if h.classes == nil {
							h.classes = map[string]int{}
						}
						h.classes["dup_records_lost_without_raise_silent_part"]++ // documented: a restore from a snapshot needs a raise
					case n > 1 && h.fake.dupRecordLostHealed(id) != "":
						// documented: Keeper lost its records, and no raise yet. Counted below, once per row
					case n > 1:
						dups++
						v = append(v, fmt.Sprintf("DUP %s: row (%d,%d) stored %d times", rep, p, o, n))
					}
				}
			}
		}
	}
	holder := map[identity]*fpart{}
	h.fake.mu.Lock()
	for _, p := range h.fake.parts {
		if p.inKeeper {
			for _, r := range p.rows {
				holder[identity{r.p, r.o, r.t}] = p
			}
		}
	}
	for j := range h.fake.rollup {
		for p := 0; p < h.sc.partitions; p++ {
			for o := int64(0); o < int64(h.sc.rows); o++ {
				row := h.kparts[p].rows[o]
				id := identity{row.Partition, row.Offset, row.Time}
				key := identity{row.Partition, row.Offset, 0}
				if h.badSet[key] || h.decSet[key] {
					if h.fake.rollup[j][id] != 0 {
						v = append(v, fmt.Sprintf("ROLLUP%d ILLEGAL row (%d,%d)", j, p, o))
					}
					continue
				}
				part := holder[id]
				if part == nil {
					continue // reported above
				}
				if h.fake.dupHealed[id] != "" {
					continue // dupRecordLostHealed has compared every rollup with raw
				}
				class, bad := h.fake.rollupVerdict(j+1, id, part, giveUps)
				if bad != "" {
					v = append(v, fmt.Sprintf("ROLLUP%d row (%d,%d) %s", j, p, o, bad))
				} else if class != "" {
					if h.classes == nil {
						h.classes = map[string]int{}
					}
					h.classes[class]++
					SimMVExplained.Add(1)
				}
			}
		}
	}
	for _, class := range h.fake.dupHealed {
		if h.classes == nil {
			h.classes = map[string]int{}
		}
		h.classes[class]++ // rows
		h.classes["seeds_of_"+class] = 1
	}
	for _, lr := range h.fake.truth.lostRows {
		if h.fake.rollup[lr.j-1][lr.id] == 1 {
			if h.classes == nil {
				h.classes = map[string]int{}
			}
			h.classes["rollup_disk_lost_row_healed"]++
		}
	}
	h.fake.mu.Unlock()
	for k := range h.badSet {
		if !h.failed[k] {
			v = append(v, fmt.Sprintf("BAD row (%d,%d) was not dead-lettered", k.p, k.o))
		}
	}
	for k := range h.decSet {
		if !h.failed[k] {
			v = append(v, fmt.Sprintf("DECODE row (%d,%d) was not returned", k.p, k.o))
		}
	}
	v = append(v, h.fake.truth.failedRowRawNotExact(v)...)
	v = append(v, h.fake.truth.diskLostReuseOtherRows()...)
	v = append(v, h.fake.watchViolations()...)
	if len(v) > 12 {
		sort.Strings(v)
		v = append(v[:12], fmt.Sprintf("... and %d more", len(v)-12))
	}
	_ = strings.Join
	return v
}

// runSeed runs one randomized scenario.
func runSeed(seed int64, variant Variant) []string {
	return RunSimulation(seed, variant, 20*time.Second, nil)
}

// RunSimulation runs the randomized multi-writer scenario of the given seed and
// returns the violations of the exactly-once guarantee (empty: it held). A nil
// factory drives the core Sink directly.
// Which rules this older sweep checks: R4 (a unit used again although the INSERT log showed it), short rollups, doubles and
// losses. Only the states sweep checks R3 and R5 (what the claim's lookup showed, what the process got OK for): it alone
// records the lookups.
func RunSimulation(seed int64, variant Variant, timeout time.Duration, factory SimFactory) []string {
	sc := randScenario(seed)
	sc.variant = variant
	sc.factory = factory
	if variant.NoConfirm {
		sc.faults.p319 = 0.25 // unknown-outcome local parts are what confirmation is about
	}
	if variant.NoIdenticalRetry {
		sc.faults.pMVFail = 0.3
	}
	if variant.NoSettle || seed%3 == 0 && os.Getenv("SANZU_NO_DETAIL_MISS") == "" {
		// a hit missing from ONE detail answer with every replica answering, there again in the next: what the settle is about (a third of the seeds, without a new draw)
		sc.faults.pDetailMiss = 0.15
	}
	if amplify {
		sc.faults.pDetailMiss, sc.faults.p319 = 0.75, 0.35
	}
	// Keeper away for 1 to 40 minutes at an INSERT's commit, in a third of the seeds (own source: no other draw moves)
	if or := rand.New(rand.NewSource(seed * 86028121)); or.Intn(3) == 0 && !noOutage {
		sc.faults.pOutage = 0.01 + or.Float64()*0.03
	}
	// a rollup push whose part_log row is lost (the INSERT's time limit), in a third of the seeds (own source)
	if lr := rand.New(rand.NewSource(seed * 6151)); lr.Intn(3) == 0 && !noLogLost {
		sc.faults.pLogLost = 0.005 + lr.Float64()*0.02
	}
	if overtake {
		sc.faults.pOvertake = 1 // other INSERTs run between the raw commit and every push (own source)
	}
	h := newHarness(sc)
	dump := os.Getenv("SINK_DUMP") != ""
	h.fake.logOn = dump || os.Getenv("SANZU_EVHASH") != ""
	if dump {
		h.fake.trace = map[identity][]string{}
	}
	v := h.run(timeout)
	if os.Getenv("SANZU_EVHASH") != "" { // replay measurement: the same seed, the same event log?
		h.fake.mu.Lock()
		x := sha256.Sum256([]byte(strings.Join(h.fake.evlog, "\n")))
		fmt.Fprintf(os.Stderr, "EVHASH seed=%d %x events=%d violations=%d\n", seed, x[:6], len(h.fake.evlog), len(v))
		h.fake.mu.Unlock()
	}
	if dump && len(v) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "%+v\n%v\n", sc, v)
		for _, e := range h.fake.evlog {
			b.WriteString(e + "\n")
		}
		for _, pt := range h.fake.parts {
			var os_ []int64
			for _, r := range pt.rows {
				os_ = append(os_, r.o)
			}
			fmt.Fprintf(&b, "PART %d shard=%d day=%d tok=%s local=%s keeper=%v discard=%v created=%s rows(p=%d)=%v\n", pt.id, pt.shard, pt.day, pt.token, pt.local, pt.inKeeper, !pt.discardAt.IsZero(), pt.created.Format("15:04:05.000"), pt.rows[0].p, os_)
		}
		for id, tr := range h.fake.trace {
			fmt.Fprintf(&b, "TRACE p%d o%d: %s\n", id.p, id.o, strings.Join(tr, " | "))
		}
		os.WriteFile(fmt.Sprintf("%s/seed%d.log", os.Getenv("SINK_DUMP"), seed), []byte(b.String()), 0o644)
	}
	return v
}

// SeedRun is the outcome of RunSeeds.
type SeedRun struct {
	Ran, Failed int
	First       []string      // the first failures (up to 3)
	Hung        int64         // a seed that did not return within the hang limit (0: none)
	Capped      bool          // the wall-clock budget stopped the seeding before n
	Took        time.Duration // wall time
}

// RunSeeds runs seeds 1..n of `run` on `workers` goroutines. It starts no new seed once `budget` has
// passed (0: no budget), so a slow or loaded host runs fewer seeds instead of overrunning go test's
// timeout. A seed that has not returned after `hang` is stuck (every scenario has a deadline of its
// own, after which it reports TIMEOUT): RunSeeds then returns at once, naming it, without waiting
// for it.
func RunSeeds(n, workers int, budget, hang time.Duration, run func(seed int64) []string) SeedRun {
	var mu sync.Mutex
	var r SeedRun
	start := time.Now()
	seeds := make(chan int64)
	hung := make(chan int64, workers)
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range seeds {
				out := make(chan []string, 1)
				go func() { out <- run(seed) }()
				select {
				case v := <-out:
					mu.Lock()
					r.Ran++
					if len(v) > 0 {
						r.Failed++
						if len(r.First) < 3 || os.Getenv("SANZU_PROP_ALL") != "" { // every failing seed with SANZU_PROP_ALL=1
							r.First = append(r.First, fmt.Sprintf("seed %d: %v", seed, v))
						}
					}
					mu.Unlock()
				case <-time.After(hang):
					hung <- seed
					return
				}
			}
		}()
	}
	var stuck int64
	var over <-chan time.Time // nil: no budget
	if budget > 0 {
		t := time.NewTimer(budget)
		defer t.Stop()
		over = t.C
	}
feed:
	for i := 1; i <= n; i++ {
		select {
		case seeds <- int64(i):
		case stuck = <-hung:
			break feed
		case <-over:
			mu.Lock()
			r.Capped = true
			mu.Unlock()
			break feed
		}
	}
	close(seeds)
	if stuck == 0 {
		all := make(chan struct{})
		go func() { wg.Wait(); close(all) }()
		select {
		case <-all:
		case stuck = <-hung:
		}
	}
	mu.Lock()
	defer mu.Unlock()
	out := r
	out.First = append([]string(nil), r.First...)
	out.Hung = stuck
	out.Took = time.Since(start)
	return out
}

// SeedBudget is the wall-clock budget of a property test: SINK_BUDGET (a Go duration, "0" for none),
// else def.
func SeedBudget(def time.Duration) time.Duration {
	if v := os.Getenv("SINK_BUDGET"); v != "" {
		if v == "0" {
			return 0
		}
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

// SeedHang: a seed still running after this is stuck. A scenario's worst case is about 100 s: its 20 s
// deadline twice, then the stop of up to 4 writers whose close grace is 15 s each.
const SeedHang = 3 * time.Minute

// evHandler writes the core's debug log into the fake's event log.
type evHandler struct {
	f  *fakeCH
	id int
}

func (e *evHandler) Enabled(context.Context, slog.Level) bool { return true }
func (e *evHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s W%d %s", e.f.clock.Now().Format("15:04:05.000"), e.id, r.Message)
	r.Attrs(func(a slog.Attr) bool { fmt.Fprintf(&b, " %s=%v", a.Key, a.Value); return true })
	e.f.mu.Lock()
	e.f.evlog = append(e.f.evlog, b.String())
	e.f.mu.Unlock()
	return nil
}
func (e *evHandler) WithAttrs([]slog.Attr) slog.Handler { return e }
func (e *evHandler) WithGroup(string) slog.Handler      { return e }

// stop cancels every sink so that a hung scenario does not keep spinning.
func (h *harness) stop() {
	for _, w := range h.writers {
		w.sink.Close()
	}
}

// SimBackend is a fault-free fake ClickHouse on a virtual clock, for tests of the adapters in
// other modules (rows mode, error texts). Sleep advances the clock instead of waiting.
type SimBackend struct {
	Backend
	f     *fakeCH
	clock *vclock
}

// NewSimBackend returns a fake with one shard of two replicas and no faults.
func NewSimBackend() *SimBackend {
	c := newVClock()
	f := newFake(c, 1, 1, faultCfg{rollups: 0})
	return &SimBackend{Backend: f, f: f, clock: c}
}

func (b *SimBackend) Now() time.Time                                   { return b.clock.Now() }
func (b *SimBackend) Sleep(ctx context.Context, d time.Duration) error { return b.clock.Sleep(ctx, d) }

// Stored returns how many times the row (partition, offset) is stored on the first replica.
func (b *SimBackend) Stored(partition int32, offset int64) int {
	n := 0
	for id, c := range b.f.rawCount(b.f.reps[0][0]) {
		if id.p == partition && id.o == offset {
			n += c
		}
	}
	return n
}

// RejectRow makes every INSERT holding the row (partition, offset) fail with a data error.
func (b *SimBackend) RejectRow(partition int32, offset int64) {
	b.f.mu.Lock()
	defer b.f.mu.Unlock()
	b.f.bad[identity{partition, offset, 0}] = true
}

// Total returns how many rows are stored on the first replica, whatever their identity.
func (b *SimBackend) Total() int {
	n := 0
	for _, c := range b.f.rawCount(b.f.reps[0][0]) {
		n += c
	}
	return n
}

// noCountLineCheck (SANZU_NO_COUNT_LINES=1): an older sink without the WARN line of every count.
var noCountLineCheck = os.Getenv("SANZU_NO_COUNT_LINES") != ""

// noLogLost (SANZU_NO_LOGLOST=1) switches off the rollup push whose part_log row is lost.
var noLogLost = os.Getenv("SANZU_NO_LOGLOST") != ""
