package sink

// The states sweep: random scenarios over hours of virtual time, with the cluster states that three
// defects of 2026-12-15 needed and the older sweep (property_test.go) cannot reach: there records never
// expire, the window guards are hidden behind stopBackend, and no shard is ever down as a whole.
//
// One scenario: a Kafka log that grows for hours, 2-3 Connect processes with overlapping lives (restarted,
// killed, each with what it learned from its own claims), other INSERTs moving the deduplication windows,
// and a random timeline of
//   (a) a replica or a whole shard down, and back;
//   (b) deduplication records expiring per table, on each table's own cleanup schedule, by age and count;
//   (c) records lost from some tables (wiped, re-created under a new path, the oldest part lost) or the
//       same records from all (a Keeper snapshot restored);
//   (d) rows deleted from raw and the rollups and replayed from Kafka (runbook "Deleting raw rows and
//       replaying them"), or a group rewound without a delete;
//   (g) a day's partition dropped (detached, truncated) on raw alone, the rollups' rows deleted, and the day
//       replayed: raw's records of that day go with it, the rollups keep theirs;
//   (e) partitions handed to another process, also while the old owner's claim is between its lookup and
//       its INSERT;
//   (f) a lookup that loses a replica part way.
//
// Operator actions (c), (d) and (g) happen with Connect stopped, as the runbook says: losing the records of an
// INSERT whose outcome is still unknown duplicates by design. Everything else is concurrent.
//
// Each scenario runs in a synctest bubble: time moves only when every goroutine waits, so an hour of one
// writer's hold is an hour for all of them, and no writer freezes between a lookup and its INSERT.
//
//	SANZU_PROP_ITER=20000   seeds, without a time budget (default: as many as fit in statesBudget)
//	SANZU_PROP_ALL=1        print every failing seed's violations, not only the first five
//	SANZU_PROP_SEED=17      one seed, run SANZU_PROP_ITER times (default 20); SINK_DUMP=<dir> writes its log.
//	                        To replay a failing seed run it with GOMAXPROCS=1: the event log is then the same in
//	                        about 99 of 100 runs (at GOMAXPROCS=6 a seed gives 4-10 different logs in 20 runs).
//	                        SANZU_EVHASH=1 prints a hash of the event log of each run, to measure that.

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

const (
	statesSeeds  = 100000
	statesBudget = 45 * time.Second
	// statesDrain: after the last event every replica is up and all shards take INSERTs, so every hold ends
	// once the windows have moved (about 1 h 11 min each); a partition not done by then is stuck.
	statesDrain = 24 * time.Hour
)

// reach counts how often the sweep entered each state.
type reach struct {
	mu sync.Mutex
	n  map[string]int64
}

func (r *reach) add(k string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.n == nil {
		r.n = map[string]int64{}
	}
	r.n[k] += int64(n)
}

func (r *reach) get(k string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n[k]
}

// statesFullRun: from this many seeds on a run is a full one, and every required state must have been reached.
const statesFullRun = 150

// statesRequired lists the states the spec says the sweep must express ("States the property test must
// express"); a full default run that never reaches one of them fails.
func statesRequired() []string {
	req := []string{"handoff", "handoff_mid_claim", "hold_unit_missing_then_raise", "index_reused", "kill", "restart", "rewind",
		"log_failed_insert", "log_failed_unit_unused", "log_read_partial", "log_rows_lost", "log_unflushed_lost", "query_log_lost", "query_lost_replica",
		"old_generation_commit", "old_generation_shown", "raise_running", "raise_stopped", "records_expired", "records_lost_all",
		"records_lost_some", "records_lost_snapshot", "replica_down", "shard_down", "down_across_midnight",
		"lookup_whole_shard_silent", "shards_unequal_units",
		"rollup_rebuild"}
	if !noDiskLoss { // with SANZU_NO_DISK_LOSS=1 a crash takes nothing: these states cannot be reached
		req = append(req, "disk_record_expired", "disk_refetched")
		if !rawSafe { // with SANZU_DISK_LOSS=rollups raw parts survive: no raw part is ever the only copy lost
			req = append(req, "disk_only_copy_log_kept", "disk_only_copy_log_lost")
		}
	}
	for _, d := range []string{"cell", "top", "middle", "part", "range", "drop_partition", "drop_replica"} {
		for _, raw := range []string{"", "_raw_only"} {
			for _, r := range []string{"raise", "no_raise"} {
				if d == "drop_replica" && raw != "" {
					continue
				}
				req = append(req, "del_"+d+raw+"_"+r)
			}
		}
	}
	if !statesMixOld && !noRebuild {
		req = append(req, "rollup_rebuild_hour") // an hour rebuilt from raw without a raise, Connect running
	}
	return req
}

func (r *reach) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var ks []string
	for k := range r.n {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	for i, k := range ks {
		ks[i] = fmt.Sprintf("%s=%d", k, r.n[k])
	}
	return strings.Join(ks, " ")
}

// statesScenario is drawn from the seed alone.
type statesScenario struct {
	variant                               Variant // a safeguard removed on purpose (TestStatesBrokenVariantsFail)
	countFailed                           bool    // the fake's INSERT log: R4 without the QueryFinish filter
	seed                                  int64
	procs, partitions, rows, shards, reps int
	maxBlock, depth, maxRows              int
	span                                  time.Duration   // the log grows and events happen for this long
	traffic                               []time.Duration // per shard: mean time between other INSERTs (0: none until the drain)
	window                                int
	mvFaults                              bool // rollup pushes fail or die with a killed process: the only source of excused deviations
	faults                                faultCfg
	pPartial                              float64
	pMid                                  float64 // per INSERT: its partition is handed over while it is on its way
	badRows                               int
	handoffEvery                          time.Duration
	events                                int
	faultDelay                            time.Duration
	begin                                 time.Duration // the scenario starts this long after noon of the log's first day
	// rebuild: the operator rebuilds an hour of the rollups from raw without a raise, Connect running (rebuildLoop). The
	// rows then carry times of the scenario's own span (time_received is about the time the row is written), so that
	// hours end while the log is still written. earlyRebuild: the broken variant, without the 60 minutes of quiet.
	rebuild, earlyRebuild bool
	// raiseBehind: now and then a raise right behind an INSERT whose pushes died (raiseBehindDrop). ghosts: the live
	// Keeper outage (unlisted parts on one replica, detached just after Keeper is back), and after a re-send committed
	// elsewhere, its sender dies and that replica is silent for a moment (ghostTwin)
	raiseBehind, ghosts bool
	// holes: now and then a committed unit is deleted and the INSERT log lost (holeLoop): what R3 and R5 are about
	holes   bool
	rawSafe bool // this run only: raw parts survive a crash (as SANZU_DISK_LOSS=rollups)
}

// statesMixOld (SANZU_MIX=old) selects the event mix and draws of the sweep before d806630: 2-5 events per seed, the
// event drawn from 10 (5 operator, 1 lost replica, 1 raise while writers run, 2 outages, 1 restart), no late-commit
// delay, 25% of the seeds with rollup push faults at 0.1/0.01. Default: the new mix (3-7 events, drawn from 12:
// 4 operator, 1 lost replica, 3 raises while writers run, 3 outages, 1 restart; late commits in half of the seeds;
// 50% push faults at 0.3/0.03).
// forceRebuild (SANZU_FORCE_REBUILD=1): every new-mix seed has the hour rebuild step.
var forceRebuild = os.Getenv("SANZU_FORCE_REBUILD") != ""

// SANZU_EARLY_REBUILD=1: run the sweep's seeds as the early variant of the hour rebuild (to trace one of its seeds).
var earlyRebuildEnv = os.Getenv("SANZU_EARLY_REBUILD") != ""

// statesSeedBase (SANZU_SEED_BASE=n): the seeds run are n+1 .. n+SANZU_PROP_ITER (fresh seed numbers).
var statesSeedBase, _ = strconv.ParseInt(os.Getenv("SANZU_SEED_BASE"), 10, 64)

var statesMixOld = os.Getenv("SANZU_MIX") == "old"

func randStates(seed int64) statesScenario {
	r := rand.New(rand.NewSource(seed * 6700417))
	sc := statesScenario{seed: seed, procs: 2 + r.Intn(2), partitions: 1 + r.Intn(3), rows: 40 + r.Intn(120),
		shards: min(2, 1+r.Intn(4)), reps: 1 + r.Intn(2), maxBlock: 2 + r.Intn(20), depth: 1 + r.Intn(3), maxRows: []int{50000, 25}[r.Intn(2)],
		span: 2*time.Hour + time.Duration(r.Int63n(int64(4*time.Hour))), window: 100000,
		pMid: r.Float64() * 0.15, handoffEvery: 10*time.Minute + time.Duration(r.Int63n(int64(80*time.Minute))), events: 3 + r.Intn(5)}
	if statesMixOld {
		sc.events = 2 + r.Intn(4) // the same draw count as before d806630
	}
	sc.begin = time.Duration(r.Int63n(int64(24 * time.Hour)))
	shortest := time.Hour
	for s := 0; s < sc.shards; s++ {
		d := []time.Duration{0, 8 * time.Second, 20 * time.Second, time.Minute, 4 * time.Minute}[r.Intn(5)]
		sc.traffic = append(sc.traffic, d)
		if d > 0 {
			shortest = min(shortest, d)
		}
	}
	if r.Intn(3) == 0 {
		// a count window of about 45 min at the shard's rate: it binds before the hour on busy shards, and
		// stays above what an identical re-send needs (below it the span guard counts instead of re-sending)
		sc.window = max(120, int(45*time.Minute/shortest))
	}
	if r.Intn(4) == 0 {
		sc.badRows = 1 + r.Intn(2)
	}
	if r.Intn(2) == 0 {
		sc.pPartial = r.Float64() * 0.05
	}
	sc.mvFaults = r.Intn(2) == 0
	if statesMixOld {
		sc.mvFaults = r.Intn(4) == 0
	}
	// the commit of an INSERT comes late (a writer paused between lookup and send): an old-generation INSERT that commits after a raise
	if !statesMixOld && r.Intn(2) == 0 {
		sc.faultDelay = time.Duration(1+r.Intn(120)) * time.Second
	}
	sc.faults = faultCfg{rollups: 2, pErrBefore: r.Float64() * 0.1, pLostReply: r.Float64() * 0.1, p319: r.Float64() * 0.06,
		pLookupErr: r.Float64() * 0.03, lagMax: time.Duration(1+r.Intn(30)) * time.Second, pActivate: r.Float64() * 0.2, activateMax: 5 * time.Second}
	sc.faults.delayMax = sc.faultDelay
	if sc.mvFaults {
		sc.faults.pMVFail, sc.faults.pMVLong = r.Float64()*0.3, r.Float64()*0.03
		if statesMixOld {
			sc.faults.pMVFail, sc.faults.pMVLong = sc.faults.pMVFail/3, sc.faults.pMVLong/3 // the old draw: r*0.1, r*0.01 (same draws)
		}
	}
	if !statesMixOld && r.Intn(3) == 0 {
		sc.faults.pDetailMiss = r.Float64() * 0.1
	}
	if or := rand.New(rand.NewSource(sc.seed * 86028121)); !statesMixOld && !noOutage && or.Intn(3) == 0 {
		sc.faults.pOutage = 0.01 + or.Float64()*0.03 // Keeper away at an INSERT's commit (own source: no other draw moves)
	}
	if lr := rand.New(rand.NewSource(sc.seed * 6151)); !statesMixOld && !noLogLost && lr.Intn(3) == 0 {
		sc.faults.pLogLost = 0.005 + lr.Float64()*0.02 // a rollup push commits, its part_log row is lost (own source)
	}
	if overtake {
		sc.faults.pOvertake = 1
	}
	if rr := rand.New(rand.NewSource(sc.seed*71 + 5)); !statesMixOld && !noRebuild && (rr.Intn(3) == 0 || forceRebuild) {
		sc.rebuild = true
	}
	if hr := rand.New(rand.NewSource(sc.seed*9176 + 3)); !statesMixOld && hr.Intn(3) == 0 {
		sc.holes = true // own source: no other draw moves
	}
	if rr := rand.New(rand.NewSource(sc.seed*5443 + 9)); !statesMixOld {
		sc.raiseBehind = rr.Intn(3) == 0
		if sc.ghosts = rr.Intn(3) == 0; sc.ghosts {
			sc.pPartial = rr.Float64() * 0.3 // one or both replicas answer
			sc.faults.pOutage = 0.05 + rr.Float64()*0.05
			sc.faults.liveOutage = true
		}
	}
	return sc
}

type statesSim struct {
	*harness // the Kafka partitions, the fake, check()
	st       statesScenario
	slots    []*proc // the live process of each slot
	live     []bool
	avail    []int64 // per partition: the log's end so far (h.mu)
	rewinds  int     // committed offsets set back (a rewind, a replay): h.mu
	server   inflight
	lateRNG  *rand.Rand // lateSender
	lateTok  map[string]bool
	ghostRNG *rand.Rand             // ghostTwin
	goneAt   map[identity]time.Time // when the operator deleted a row of s.gone
	goneOrd  map[identity]int64
	ord      atomic.Int64 // event numbers of reads and deletes: both can happen in one virtual instant
	loops    sync.WaitGroup
	draining atomic.Bool // the last event is over: every shard takes INSERTs
	ended    chan struct{}
	reach    *reach
	ops      chan struct{} // one operator action at a time (a channel: waiting for a mutex would stop the bubble's time)
	raisedAt time.Time     // the last raise (h.mu)
	raiseN   int           // raises so far (h.mu)
	wrong    []string      // violations met on the way (h.mu)
}

// proc is one Connect process and its view of ClickHouse: latencies on every call, and INSERTs that go on
// in the server when the process is gone.
type proc struct {
	*fakeCH // every optional interface the fake has (the window and span guards run)
	sim     *statesSim
	w       *writer
	ctx     context.Context
	die     context.CancelFunc
	killed  atomic.Bool
	mu      sync.Mutex
	rng     *rand.Rand
	trouble time.Time // INSERTs of this process do not reach the server until then
	refused time.Time // its INSERTs alone are refused until then, lookups answer (lateSender)
	// dropNext: its next INSERT commits to raw and loses its pushes, and it is told (raiseBehindDrop)
	dropNext chan struct{}
}

func newStatesSim(sc statesScenario, rc *reach) *statesSim {
	clock := &vclock{wall: true}
	h := &harness{sc: scenario{seed: sc.seed, partitions: sc.partitions, rows: sc.rows, shards: sc.shards}, clock: clock,
		rng: rand.New(rand.NewSource(sc.seed * 7919)), failed: map[identity]bool{}, badSet: map[identity]bool{}, decSet: map[identity]bool{}, dead: map[int]bool{}}
	h.fake = newFakeR(clock, sc.seed*31+1, sc.shards, sc.reps, sc.faults)
	h.fake.useStates(sc.seed*131+7, sc.window, time.Hour, sc.pPartial)
	h.fake.logs.countFailed = sc.countFailed
	h.fake.rawSafe = sc.rawSafe
	// other INSERTs: the two days of the log, and late data of an older day
	h.fake.states.days = []int{20260101, 20260102, 20260102, 20251231}
	s := &statesSim{harness: h, st: sc, slots: make([]*proc, sc.procs), live: make([]bool, sc.procs), avail: make([]int64, sc.partitions),
		ended: make(chan struct{}), ops: make(chan struct{}, 1), reach: rc}
	midnight := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).Unix()
	for p := 0; p < sc.partitions; p++ {
		kp := &kpart{end: int64(sc.rows), owner: -1}
		// most scenarios stay in one day (one cell per partition and shard, written for hours)
		base := midnight + 3600
		if h.rng.Intn(3) == 0 {
			base = midnight - int64(h.rng.Intn(sc.rows))
		}
		if sc.rebuild {
			base = time.Now().Unix() // time_received about the time of writing: the rows' times run over 80% of the span
		}
		for o := int64(0); o < kp.end; o++ {
			rt := base + o
			if sc.rebuild {
				rt = base + int64(float64(o)*sc.span.Seconds()*0.8/float64(sc.rows))
			}
			kp.rows = append(kp.rows, Row{Partition: int32(p), Offset: o, Time: rt, Body: []byte(fmt.Sprintf(`{"p":%d,"o":%d}`, p, o))})
		}
		h.kparts = append(h.kparts, kp)
	}
	for i := 0; i < sc.badRows; i++ {
		p, o := int32(h.rng.Intn(sc.partitions)), int64(h.rng.Intn(sc.rows))
		h.badSet[identity{p, o, 0}] = true
		h.fake.markBad(p, o)
	}
	return s
}

// draw runs f with the scenario's generator.
func (s *statesSim) draw(f func(r *rand.Rand)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s.rng)
}

func (s *statesSim) dur(lo, hi time.Duration) (d time.Duration) {
	s.draw(func(r *rand.Rand) { d = lo + time.Duration(r.Int63n(int64(hi-lo))) })
	return d
}

func (s *statesSim) chance(p float64) (ok bool) {
	s.draw(func(r *rand.Rand) { ok = r.Float64() < p })
	return ok
}

func (s *statesSim) note(format string, args ...any) {
	s.fake.mu.Lock()
	s.fake.note(format, args...)
	s.fake.mu.Unlock()
}

// nap sleeps unless the scenario ends first.
func (s *statesSim) nap(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-s.ended:
		return false
	}
}

// start puts a new process into a slot: it knows nothing of what its predecessors learned.
func (s *statesSim) start(slot int) {
	id := len(s.writers)
	ctx, die := context.WithCancel(context.Background())
	p := &proc{fakeCH: s.fake, sim: s, ctx: ctx, die: die, rng: rand.New(rand.NewSource(s.st.seed*977 + int64(id)))}
	m := &countMetrics{}
	m.onStored = func() { s.fake.watchProc(id) }
	cfg := Config{Topic: "flows-raw", MaxRows: s.st.maxRows, MinInsertInterval: time.Duration(p.rng.Intn(3)) * time.Second, CloseGrace: 15 * time.Second,
		Now: s.clock.Now, Sleep: s.fake.watchSleep(id, s.clock.Sleep), Metrics: m, ReportInterval: -1, Variant: s.st.variant, NoHeal: s.st.variant.NoHeal}
	var dump slog.Handler
	if s.fake.logOn {
		dump = &evHandler{f: s.fake, id: id}
	}
	cfg.Log = slog.New(&countLog{t: s.fake.truth, f: s.fake, proc: id, next: dump})
	sk := New(cfg, p)
	for sk.Start(ctx) != nil {
		time.Sleep(time.Second)
	}
	p.w = &writer{id: id, sink: sk, metrics: m, seq: map[int32]uint64{}}
	s.mu.Lock()
	s.writers = append(s.writers, p.w)
	s.slots[slot], s.live[slot] = p, true
	s.mu.Unlock()
	s.note("START W%d (slot %d)", id, slot)
}

// end stops the process of a slot: gracefully (INSERTs on their way get the grace period), or killed.
func (s *statesSim) end(slot int, kill bool) {
	s.mu.Lock()
	p := s.slots[slot]
	s.live[slot] = false
	s.mu.Unlock()
	s.note("STOP W%d kill=%v", p.w.id, kill)
	if kill {
		p.killed.Store(true)
		p.die()
		p.w.sink.(*Sink).cancel() // no grace: the process is gone
	}
	p.w.sink.Close()
	p.die()
	s.fake.gone(p.w.id)
}

// handoff gives partition p to a live process other than the one in slot `from` if there is one.
func (s *statesSim) handoff(part int32, from int) {
	s.mu.Lock()
	var to []int
	for i, ok := range s.live {
		if ok && i != from {
			to = append(to, i)
		}
	}
	if len(to) == 0 {
		for i, ok := range s.live {
			if ok {
				to = append(to, i)
			}
		}
	}
	if len(to) == 0 {
		s.kparts[part].owner = -1 // given out when a process starts
		s.mu.Unlock()
		return
	}
	p := s.slots[to[s.rng.Intn(len(to))]]
	kp := s.kparts[part]
	kp.owner = p.w.id
	kp.gen++
	gen, start := kp.gen, kp.committed
	s.mu.Unlock()
	s.note("ASSIGN p%d to W%d from %d", part, p.w.id, start)
	s.loops.Add(1)
	go s.poll(p, part, gen, start)
}

func (s *statesSim) slotOf(writer int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, p := range s.slots {
		if s.live[i] && p.w.id == writer {
			return i
		}
	}
	return -1
}

// poll is one assignment's consumer: blocks of random sizes as the log grows. After a revoke it may write
// one or two more blocks (zombie), with or without a hole in its stream.
func (s *statesSim) poll(p *proc, part int32, gen int, pos int64) {
	defer s.loops.Done()
	r := rand.New(rand.NewSource(s.st.seed*131 + int64(part)*17 + int64(gen)*7))
	kp := s.kparts[part]
	depth := make(chan struct{}, s.st.depth)
	var amu sync.Mutex
	done := map[int64]int64{}
	cur := pos
	zombies := r.Intn(3)
	for {
		if p.ctx.Err() != nil {
			return
		}
		if !s.isOwner(part, p.w.id, gen) {
			if zombies == 0 {
				return
			}
			zombies--
			pos += int64(r.Intn(8)) // the hole
		}
		s.mu.Lock()
		avail := s.avail[part]
		s.mu.Unlock()
		if pos >= avail {
			if pos >= kp.end || !s.nap(time.Second+time.Duration(r.Int63n(int64(5*time.Second)))) {
				return
			}
			continue
		}
		n := min(int64(1+r.Intn(s.st.maxBlock)), avail-pos)
		rows := make([]Row, n)
		copy(rows, kp.rows[pos:pos+n])
		// A read alone changes nothing: a zombie may read a row after a crash, wait for depth or a hold and be killed
		// without ever acknowledging it. Only an ACKNOWLEDGED block that was read takes back the excuses of a row
		// that is gone from raw (s.gone, truth.delivered), below, next to s.fake.ack.
		readAt, readOrd := s.clock.Now(), s.ord.Add(1)
		s.mu.Lock()
		owner, committed := kp.owner, kp.committed
		s.mu.Unlock()
		s.note("READ p%d [%d..%d] by W%d (assignment %d, owner W%d, committed %d)", part, pos, pos+n-1, p.w.id, gen, owner, committed)
		start, end := pos, pos+n
		pos = end
		select {
		case depth <- struct{}{}:
		case <-p.ctx.Done():
			return
		}
		blk := Block{Topic: "flows-raw", Partition: part, Seq: p.w.nextSeq(part), Rows: rows}
		s.loops.Add(1)
		go func() {
			defer s.loops.Done()
			endWatch := s.fake.watchBegin(p.w.id, blk.Partition, p.w.sink)
			res, err := p.w.sink.Write(context.Background(), blk)
			endWatch()
			<-depth
			if err != nil {
				return
			}
			s.fake.ack(p.w.id, blk.Rows)
			s.fake.delivered(blk.Rows, readAt)
			s.mu.Lock()
			s.ackedRows(blk.Rows, readAt, readOrd)
			for _, f := range res.Failures {
				s.failed[identity{part, blk.Rows[f.Index].Offset, 0}] = true
			}
			s.mu.Unlock()
			amu.Lock()
			done[start] = end
			for e, ok := done[cur]; ok; e, ok = done[cur] {
				delete(done, cur)
				cur = e
			}
			c := cur
			amu.Unlock()
			s.commit(part, p.w.id, gen, c)
		}()
		time.Sleep(time.Duration(1 + r.Int63n(int64(200*time.Millisecond))))
	}
}

// ---- a process's calls ----

// lat waits a random time below max, now and then (2 %) up to slow.
func (p *proc) lat(ctx context.Context, max, slow time.Duration) error {
	p.mu.Lock()
	if p.rng.Intn(50) == 0 {
		max = slow
	}
	d := time.Millisecond + time.Duration(p.rng.Int63n(int64(max)))
	p.mu.Unlock()
	return realSleep(ctx, d)
}

func call[T any](p *proc, ctx context.Context, f func() (T, error)) (T, error) {
	var zero T
	if err := p.lat(ctx, 30*time.Millisecond, time.Second); err != nil {
		return zero, err
	}
	v, err := f()
	if e := p.lat(ctx, 200*time.Millisecond, 12*time.Second); e != nil {
		return zero, e
	}
	return v, err
}

func (p *proc) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	p.fakeCH.looking(p.w.id, q)
	return call(p, ctx, func() (LookupResult, error) {
		res, err := p.fakeCH.Lookup(ctx, q)
		if err == nil {
			p.fakeCH.sawUnits(p.w.id, q, res) // at the server's answer
		}
		return res, err
	})
}

func (p *proc) Detail(ctx context.Context, q LookupQuery) (hits []PartHit, answered []string, err error) {
	var at time.Time // when the server answered: the latency after it is the network's
	hits, err = call(p, ctx, func() (h []PartHit, e error) {
		h, answered, e = p.fakeCH.Detail(ctx, q)
		at = p.fakeCH.clock.Now()
		return h, e
	})
	p.fakeCH.met(p.w.id, q.Day, q.Partition, hits, at)
	return hits, answered, err
}

func (p *proc) KeeperParts(ctx context.Context, day, shard int) (v KeeperView, ok bool, err error) {
	v, err = call(p, ctx, func() (k KeeperView, e error) { k, ok, e = p.fakeCH.KeeperParts(ctx, day, shard); return k, e })
	return v, ok, err
}

func (p *proc) FetchesPending(ctx context.Context, day, shard int) (bool, error) {
	return call(p, ctx, func() (bool, error) { return p.fakeCH.FetchesPending(ctx, day, shard) })
}

func (p *proc) UnitRows(ctx context.Context, q UnitQuery) (hs []UnitHolder, answered []string, err error) {
	hs, err = call(p, ctx, func() (h []UnitHolder, e error) {
		h, answered, e = p.fakeCH.unitRowsBy(p.w.id, ctx, q)
		return h, e
	})
	return hs, answered, err
}

func (p *proc) DedupEdges(ctx context.Context, shard int) ([]DedupEdge, error) {
	return call(p, ctx, func() ([]DedupEdge, error) { return p.fakeCH.DedupEdges(ctx, shard) })
}

var errTrouble = errors.New("dial tcp: i/o timeout")

// Insert: the server works on the INSERT whether or not the process lives on to read the answer.
func (p *proc) Insert(ctx context.Context, req InsertRequest) (err error) {
	defer func() { p.fakeCH.outcome(p.w.id, req, err) }()
	p.fakeCH.sending(p.w.id, req)
	s := p.sim
	p.mu.Lock()
	before := 50*time.Millisecond + time.Duration(p.rng.Int63n(int64(700*time.Millisecond)))
	after := time.Millisecond + time.Duration(p.rng.Int63n(int64(100*time.Millisecond)))
	mid := p.rng.Float64() < s.st.pMid
	if mid {
		before += time.Duration(p.rng.Int63n(int64(30 * time.Second)))
		if p.rng.Intn(2) == 0 { // the reason it lost the partition: its connections fail for a while
			p.trouble = time.Now().Add(time.Duration(p.rng.Int63n(int64(3 * time.Minute))))
		}
	}
	cut := time.Now().Before(p.trouble)
	refused := time.Now().Before(p.refused)
	p.mu.Unlock()
	if refused {
		return errTrouble
	}
	drop := s.lateSender(p, req)
	p.mu.Lock()
	var told chan struct{}
	if p.dropNext != nil && req.Unit > 0 {
		told, p.dropNext, drop = p.dropNext, nil, true
		p.refused = time.Now().Add(time.Hour) // it gets no retry through: it is stopped before
	}
	p.mu.Unlock()
	if told != nil {
		defer close(told) // by whatever way the INSERT ends: raiseBehind waits for it
	}
	if mid && s.slotOf(p.w.id) >= 0 {
		s.reach.add("handoff_mid_claim", 1)
		s.handoff(req.Partition, s.slotOf(p.w.id))
	}
	if cut {
		if err := realSleep(ctx, before); err != nil {
			return err
		}
		return errTrouble
	}
	done := make(chan error, 1)
	sent := time.Now()
	s.server.Add(1)
	go func() {
		defer s.server.Done()
		time.Sleep(before)
		req := req
		req.dropMV = drop || s.st.mvFaults && p.killed.Load() // the pushes die with the query
		err := p.fakeCH.Insert(context.Background(), req)
		time.Sleep(after)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil && s.st.ghosts && s.ghostTwin(p, req) {
			return errTrouble // the process is gone before it reads the OK
		}
		if told == nil && drop {
			s.lateLanded(p, req.Partition, sent)
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ---- the timeline ----

// shardDown takes every replica of a shard down, or one replica.
func (s *statesSim) shardDown(shard int, whole bool, d time.Duration) {
	reps := s.fake.reps[shard]
	if !whole {
		var i int
		s.draw(func(r *rand.Rand) { i = r.Intn(len(reps)) })
		reps = reps[i : i+1]
	}
	if len(reps) == len(s.fake.reps[shard]) {
		s.reach.add("shard_down", 1)
	} else {
		s.reach.add("replica_down", 1)
	}
	if now := time.Now().UTC(); now.Day() != now.Add(d).Day() {
		s.reach.add("down_across_midnight", 1)
	}
	s.fake.setDown(reps, time.Now().Add(d))
	if s.chance(0.35) { // power loss: recent parts are gone from the crashed replicas' disks
		var gone map[identity]bool
		s.draw(func(r *rand.Rand) { gone = s.fake.diskLoss(reps, r) })
		s.replay(gone, false)
	}
}

// outage draws an outage: minutes mostly, sometimes longer than the deduplication window.
func (s *statesSim) outage(pWhole float64) {
	var shard int
	s.draw(func(r *rand.Rand) { shard = r.Intn(s.st.shards) })
	d := s.dur(20*time.Second, 12*time.Minute)
	if s.chance(0.2) {
		d = s.dur(12*time.Minute, 100*time.Minute)
	}
	s.shardDown(shard, s.chance(pWhole), d)
}

// operate: Connect is stopped, rows are deleted, records or logs lost, the group is rewound, the generation is
// raised or (the operator forgot) not, and Connect starts again with new processes. lost: the replica that failed
// for good before ("": none).
func (s *statesSim) operate(lost string) {
	s.ops <- struct{}{}
	defer func() { <-s.ops }()
	kill := s.chance(0.4)
	for i := range s.slots {
		s.mu.Lock()
		on := s.live[i]
		s.mu.Unlock()
		if on {
			s.end(i, kill)
		}
	}
	s.server.Wait() // what the server still worked on has landed
	s.mu.Lock()
	for p := range s.kparts {
		s.kparts[p].owner = -1
	}
	s.mu.Unlock()
	raise := s.chance(0.6)
	replay := s.chance(0.85)
	var kinds []string
	did := func(kind string, gone map[identity]bool, replay bool) {
		if kind == "" || len(gone) == 0 {
			return
		}
		kinds = append(kinds, kind)
		s.replay(gone, replay)
	}
	if lost != "" {
		s.fake.mu.Lock()
		gone := s.fake.dropReplica(lost)
		s.fake.mu.Unlock()
		if len(gone) == 0 {
			s.reach.add("drop_replica_nothing_lost", 1)
		}
		did("drop_replica", gone, true)
	}
	if s.chance(0.2) {
		kind, gone := s.dropDay()
		did(kind, gone, true)
	}
	if s.chance(0.6) {
		for n := 1 + s.pick(3); n > 0; n-- {
			kind, gone := s.deleteRows()
			did(kind, gone, replay)
		}
	}
	for _, k := range kinds {
		if raise {
			s.reach.add("del_"+k+"_raise", 1)
		} else {
			s.reach.add("del_"+k+"_no_raise", 1)
		}
	}
	if s.chance(0.4) {
		s.mu.Lock()
		for _, kp := range s.kparts {
			if kp.committed > 0 && s.rng.Intn(2) == 0 {
				kp.committed = s.rng.Int63n(kp.committed)
				s.rewinds++
				s.reach.add("rewind", 1)
			}
		}
		s.mu.Unlock()
	}
	raise = raise && len(kinds) > 0
	if raise {
		wait := time.Duration(0)
		if s.chance(0.5) {
			wait = 15 * time.Minute
		}
		s.raiseGen(wait, 5*time.Second)
		s.reach.add("raise_stopped", 1)
		if s.chance(0.4) { // runbook step 5: the rollups are rebuilt from raw while Connect is stopped
			s.fake.rebuildRollups()
			s.reach.add("rollup_rebuild", 1)
		}
	}
	if s.chance(0.5) {
		s.lose(raise)
	}
	if s.chance(0.25) {
		s.loseQueryLog()
	}
	if s.chance(0.5) {
		time.Sleep(s.dur(time.Second, 25*time.Minute)) // Connect stays stopped, other INSERTs go on
	}
	if s.chance(0.5) {
		// the shard fails during the replay
		s.loops.Add(1)
		go func() {
			defer s.loops.Done()
			if s.nap(s.dur(0, 3*time.Minute)) {
				s.outage(0.8)
			}
		}()
	}
	for i := range s.slots {
		s.start(i)
	}
	for p := range s.kparts {
		s.handoff(int32(p), -1)
	}
}

// lose: deduplication records are gone, from some tables or the same ones from all.
func (s *statesSim) lose(raised bool) {
	s.mu.Lock()
	lateHit := len(s.lateTok) > 0 // lateSender dropped pushes
	s.mu.Unlock()
	if (s.st.mvFaults || lateHit) && !raised {
		// A part whose pushes failed may be healed by an identical re-send, which needs raw's record (after a raise it is
		// not healed). This wait does not exclude that: a heal may re-send up to about 50 minutes after the INSERT
		// (TestHealReSendEndsWithinTheWindow). It is not longer on purpose: records lost without a raise are outside
		// supported operation, and the state stays reachable and is counted.
		time.Sleep(11 * time.Minute)
	}
	now := time.Now()
	n := len(s.fake.keeper)
	for shard := 0; shard < s.st.shards; shard++ {
		if s.st.shards > 1 && s.chance(0.3) {
			continue
		}
		var tables, all []int
		kind, newPath := 0, false
		s.draw(func(r *rand.Rand) {
			for j := 0; j < n; j++ {
				all = append(all, j)
				if r.Intn(2) == 0 {
					tables = append(tables, j)
				}
			}
			if len(tables) == 0 {
				tables = []int{r.Intn(n)}
			}
			kind, newPath = r.Intn(5), r.Intn(2) == 0
		})
		at := now.Add(-s.dur(time.Minute, time.Hour))
		switch kind {
		case 0: // every table loses everything
			s.reach.add("records_lost_all", 1)
			s.fake.loseRecords(all, shard, time.Time{}, time.Time{}, newPath)
		case 1: // Keeper restored from a snapshot: the records since are gone, the same in every table
			s.reach.add("records_lost_snapshot", 1)
			s.fake.loseRecords(all, shard, at, time.Time{}, false)
		case 2: // some tables lose their oldest records
			s.reach.add("records_lost_some_oldest", 1)
			s.fake.loseRecords(tables, shard, time.Time{}, at, false)
		default: // some tables are cleared, or re-created under a new path
			s.reach.add("records_lost_some", 1)
			s.fake.loseRecords(tables, shard, time.Time{}, time.Time{}, newPath)
		}
	}
}

// restart ends one process and starts another in its slot a little later; its partitions move on at once.
func (s *statesSim) restart() {
	var slot int
	s.draw(func(r *rand.Rand) { slot = r.Intn(s.st.procs) })
	kill := s.chance(0.5)
	s.mu.Lock()
	id := s.slots[slot].w.id
	var mine []int32
	for p, kp := range s.kparts {
		if kp.owner == id {
			mine = append(mine, int32(p))
		}
	}
	s.mu.Unlock()
	if kill {
		s.reach.add("kill", 1)
	} else {
		s.reach.add("restart", 1)
	}
	s.end(slot, kill)
	for _, p := range mine {
		s.handoff(p, slot)
	}
	time.Sleep(s.dur(time.Second, time.Minute))
	s.start(slot)
}

func (s *statesSim) run() []string {
	began := time.Now()
	// other INSERTs on each shard (other partitions, other writers)
	for shard := 0; shard < s.st.shards; shard++ {
		s.loops.Add(1)
		go func() {
			defer s.loops.Done()
			r := rand.New(rand.NewSource(s.st.seed*53 + int64(shard)))
			mean := s.st.traffic[shard]
			for {
				m := mean
				if s.draining.Load() && m == 0 {
					m = time.Minute
				}
				if m == 0 {
					if !s.nap(time.Minute) {
						return
					}
					continue
				}
				if !s.nap(time.Duration(r.ExpFloat64()*float64(m)) + time.Millisecond) {
					return
				}
				s.fake.mu.Lock()
				if !s.fake.unreachable(shard) && !s.fake.tableRO() { // no INSERT commits while Keeper is out or the table is read-only
					s.fake.otherWritersLocked(shard, 1)
				}
				s.fake.mu.Unlock()
			}
		}()
	}
	// the log grows in steps
	for p := 0; p < s.st.partitions; p++ {
		s.loops.Add(1)
		go func() {
			defer s.loops.Done()
			r := rand.New(rand.NewSource(s.st.seed*59 + int64(p)))
			steps := 4 + r.Intn(16)
			for i := 1; i <= steps; i++ {
				s.mu.Lock()
				s.avail[p] = s.kparts[p].end * int64(i) / int64(steps)
				s.mu.Unlock()
				if !s.nap(time.Duration(r.ExpFloat64() * float64(s.st.span) / float64(steps))) {
					return
				}
			}
		}()
	}
	for i := range s.slots {
		s.start(i)
	}
	for p := range s.kparts {
		s.handoff(int32(p), -1)
	}
	end := time.Now().Add(s.st.span)
	// handoffs, independent of the rest
	s.loops.Add(1)
	go func() {
		defer s.loops.Done()
		r := rand.New(rand.NewSource(s.st.seed * 61))
		for s.nap(time.Duration(r.ExpFloat64()*float64(s.st.handoffEvery)) + time.Second) {
			p := int32(r.Intn(s.st.partitions))
			s.mu.Lock()
			owner := s.kparts[p].owner
			s.mu.Unlock()
			if slot := s.slotOf(owner); slot >= 0 {
				s.reach.add("handoff", 1)
				s.handoff(p, slot)
			}
		}
	}()
	if s.st.rebuild {
		s.loops.Add(1)
		go s.rebuildLoop()
	}
	if s.st.holes {
		s.loops.Add(1)
		go s.holeLoop()
	}
	if s.st.raiseBehind {
		s.loops.Add(1)
		go s.raiseBehindDrop()
	}
	s.loops.Add(1)
	go s.onCall()
	// events at random times
	var at []time.Duration
	s.draw(func(r *rand.Rand) {
		for i := 0; i < s.st.events; i++ {
			at = append(at, 5*time.Minute+time.Duration(r.Int63n(int64(s.st.span-5*time.Minute))))
		}
	})
	sort.Slice(at, func(i, j int) bool { return at[i] < at[j] })
	begin := time.Now()
	for _, d := range at {
		if w := d - time.Since(begin); w > 0 {
			time.Sleep(w)
		}
		var k int
		if statesMixOld {
			s.draw(func(r *rand.Rand) { k = r.Intn(10) })
			switch { // the event mix before d806630
			case k < 5:
				s.operate("")
			case k == 5:
				s.operate(s.loseReplica())
			case k == 6:
				s.ops <- struct{}{}
				s.reach.add("raise_running", 1)
				s.raiseGen(15*time.Minute, s.dur(time.Second, 2*time.Minute))
				<-s.ops
			case k < 9:
				s.outage(0.6)
			default:
				s.ops <- struct{}{}
				s.restart()
				<-s.ops
			}
			continue
		}
		s.draw(func(r *rand.Rand) { k = r.Intn(12) })
		switch {
		case k < 4:
			s.operate("")
		case k == 4:
			s.operate(s.loseReplica())
		case k < 8: // a raise while the writers run is the state R1 is about: often
			s.ops <- struct{}{}
			s.reach.add("raise_running", 1)
			s.raiseGen(15*time.Minute, s.dur(time.Second, 2*time.Minute))
			<-s.ops
		case k < 11:
			s.outage(0.6)
		default:
			s.ops <- struct{}{}
			s.restart()
			<-s.ops
		}
	}
	if w := time.Until(end); w > 0 {
		time.Sleep(w)
	}
	s.draining.Store(true)
	deadline := time.Now().Add(statesDrain)
	var v []string
	for !s.allCommitted() {
		if time.Now().After(deadline) {
			v = append(v, fmt.Sprintf("TIMEOUT: not every partition committed %s after the last event", statesDrain))
			break
		}
		time.Sleep(20 * time.Second)
		for p := range s.kparts { // a partition no process took
			s.mu.Lock()
			lost := s.kparts[p].owner < 0
			s.mu.Unlock()
			if lost {
				s.handoff(int32(p), -1)
			}
		}
	}
	close(s.ended)
	for i := range s.slots {
		s.end(i, false)
	}
	s.loops.Wait()
	s.server.Wait()
	s.fake.settle()
	v = append(v, s.wrong...)
	v = append(v, s.check()...)
	for _, w := range s.writers {
		s.reach.add("rollup_inserts_counted", int(w.metrics.rollupsUnver.Load()))
		if m := s.fake.countsWithoutLine(w.id, w.metrics.rollupsUnver.Load()); m != "" && !noCountLineCheck {
			v = append(v, m)
		}
	}
	for c, n := range s.classes {
		s.reach.add(c, n)
		if strings.HasPrefix(c, "rollup_") || strings.HasPrefix(c, "power_loss") {
			s.reach.add("seeds_of_"+c, 1) // the classes count rows: the seeds too
		}
	}
	if n := len(s.fake.truth.pushAfterRebuild); n > 0 {
		s.reach.add("rebuild_hour_push_landed_after", n)
		if !s.st.earlyRebuild { // under the rule each such case needs a reason why it did no harm
			fmt.Printf("seed %d: a push landed after the rebuild in %d hours (rule, not the early variant)\n", s.st.seed, n)
		}
	}
	for rule, n := range s.fake.truth.holeFiled {
		s.reach.add("hole_reused_"+rule, n)
	}
	s.reach.add("insert_first_row_not_the_lookups_first", s.fake.lookNotFirst)
	late := s.fake.latePushes(v)
	for k, n := range late {
		s.reach.add("late_push_"+k, n)
		if strings.Contains(k, "above_raw") && !s.st.earlyRebuild {
			fmt.Printf("seed %d: RULE: %d pushes after the rebuild: %s\n", s.st.seed, n, k)
		}
	}
	s.reach.add("virtual_minutes", int(time.Since(began).Minutes()))
	if n := s.classes["power_loss_unit_reused_duplicate"]; n > 0 { // the classes count rows: the seeds too
		fmt.Printf("seed %d: power_loss_unit_reused_duplicate used for %d rows (SINK_DUMP with this seed for the trace)\n", s.st.seed, n)
	}
	s.reach.add("lookup_whole_shard_silent", s.fake.silentLookups)
	s.reach.add("rollup_part_log_row_lost", s.fake.logLostPushes)
	s.reach.add("shards_unequal_units", s.fake.unequalShards())
	s.reach.add("disk_only_copy_log_kept", s.fake.disk.logKept)
	s.reach.add("disk_only_copy_log_lost", s.fake.disk.logLost)
	s.reach.add("disk_record_expired", s.fake.disk.expired)
	s.reach.add("disk_refetched", s.fake.disk.refetched)
	s.reach.add("disk_rollup_part_lost", s.fake.disk.rollupLost)
	s.reach.add("log_failed_insert", s.fake.logs.failed)
	s.reach.add("log_failed_unit_unused", s.fake.logs.failedOnly)
	s.reach.add("log_unflushed_lost", s.fake.logs.unflushed)
	s.reach.add("log_rows_lost", s.fake.logs.lost)
	s.reach.add("log_read_partial", s.fake.logs.partialReads)
	s.reach.add("old_generation_shown", s.fake.logs.oldGenShown)
	s.reach.add("old_generation_commit", s.fake.logs.oldGenCommits)
	s.reach.add("index_reused", len(s.fake.truth.reused))
	for k, n := range map[string]int{"unlisted_part_shown_to_a_claim": s.fake.unlistedShows, "unlisted_part_shown_then_detached": s.fake.shownThenDetached,
		"unlisted_part_shown_older_than_confirm_age": len(s.fake.oldSeen), "unlisted_part_shown_older_than_confirm_age_then_detached": s.fake.oldShownThenDetached} {
		s.reach.add(k, n)
		s.reach.add("seeds_of_"+k, min(n, 1))
	}
	for k, n := range map[string]int{"origins_unlogged_part": s.fake.originsUnlogged, "origins_no_event": s.fake.originsNoEvent, "origins_no_token": s.fake.originsNoToken} {
		s.reach.add(k, n)
		s.reach.add("seeds_of_"+k, min(n, 1))
	}
	s.reach.add("reuse_log_showed", len(s.fake.truth.shown))
	for r, n := range s.fake.truth.rules {
		s.reach.add("reuse_excused_by_"+r, n)
		if os.Getenv("SANZU_REUSE_REPORT") != "" {
			fmt.Fprintf(os.Stderr, "REUSEREPORT seed=%d rule=%s token=%s\n", s.st.seed, r, s.fake.truth.example[r])
		}
	}
	s.reach.add("records_expired", s.fake.states.evicted)
	s.reach.add("query_lost_replica", s.fake.states.partial)
	s.reach.add("virtual_hours", int(time.Since(begin)/time.Hour))
	return v
}

// runStates runs the scenario of one seed and returns the violations of the guarantee.
func runStates(t *testing.T, seed int64, rc *reach) (v []string) {
	return runStatesWith(t, seed, rc, Variant{}, false)
}

func runStatesWith(t *testing.T, seed int64, rc *reach, variant Variant, countFailed bool) (v []string) {
	return runStatesOpt(t, seed, rc, variant, countFailed, false)
}

// runStatesOpt: earlyRebuild is the broken variant of the hour rebuild (without the 60 minutes of quiet).
func runStatesOpt(t *testing.T, seed int64, rc *reach, variant Variant, countFailed, earlyRebuild bool) (v []string) {
	return runStatesFull(t, seed, rc, variant, countFailed, earlyRebuild, earlyRebuild, false)
}

// runStatesFull: forceRebuild makes the seed one with the hour rebuild (the baseline of the early variant), rawSafe
// keeps the raw parts through every crash for this run (the power-cut class passes with it).
func runStatesFull(t *testing.T, seed int64, rc *reach, variant Variant, countFailed, forceRebuild, earlyRebuild, rawSafe bool) (v []string) {
	if earlyRebuildEnv {
		forceRebuild, earlyRebuild = true, true
	}
	synctest.Test(t, func(*testing.T) {
		sc := randStates(seed)
		sc.rawSafe = rawSafe
		if forceRebuild {
			sc.rebuild = true
		}
		if earlyRebuild {
			sc.rebuild, sc.earlyRebuild = true, true
		}
		sc.variant, sc.countFailed = variant, countFailed
		time.Sleep(time.Until(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC).Add(sc.begin)))
		s := newStatesSim(sc, rc)
		dir := os.Getenv("SINK_DUMP")
		s.fake.logOn = dir != "" || os.Getenv("SANZU_EVHASH") != ""
		v = s.run()
		if os.Getenv("SANZU_EVHASH") != "" { // replay measurement: the same seed, the same event log?
			h := sha256.Sum256([]byte(strings.Join(s.fake.evlog, "\n")))
			if d := os.Getenv("SANZU_EVHASH"); len(d) > 1 { // a directory: keep each distinct log
				os.WriteFile(fmt.Sprintf("%s/ev%d.%x", d, seed, h[:4]), []byte(strings.Join(s.fake.evlog, "\n")), 0o644)
			}
			fmt.Fprintf(os.Stderr, "EVHASH seed=%d %x events=%d violations=%d\n", seed, h[:6], len(s.fake.evlog), len(v))
		}
		if dir != "" && len(v) > 0 {
			out := fmt.Sprintf("%+v\n%s\n%s\n", sc, strings.Join(v, "\n"), strings.Join(s.fake.evlog, "\n"))
			if err := os.WriteFile(fmt.Sprintf("%s/states%d.log", dir, seed), []byte(out), 0o644); err != nil {
				t.Error(err)
			}
		}
	})
	return v
}

// TestPropertyStates: every row ends up once in raw on every replica and once in every rollup, or (only
// where a rollup push failed) the sink counted it.
func TestPropertyStates(t *testing.T) {
	n, budget := statesSeeds, statesBudget
	if testing.Short() {
		budget /= 3
	}
	if v, err := strconv.Atoi(os.Getenv("SANZU_PROP_ITER")); err == nil && v > 0 {
		n, budget = v, 0
	}
	one, _ := strconv.ParseInt(os.Getenv("SANZU_PROP_SEED"), 10, 64)
	if one != 0 && budget != 0 {
		n, budget = 20, 0
	}
	const workers = 8
	var (
		rc          reach
		next, ran   atomic.Int64
		mu          sync.Mutex
		failed      = map[int64][]string{}
		failures    int
		start       = time.Now()
		outOfBudget = func() bool { return budget > 0 && time.Since(start) >= budget }
	)
	t.Run("seeds", func(t *testing.T) {
		for w := 0; w < workers; w++ {
			t.Run(strconv.Itoa(w), func(t *testing.T) {
				t.Parallel()
				for !outOfBudget() {
					i := next.Add(1)
					if i > int64(n) {
						return
					}
					seed := i + statesSeedBase
					if one != 0 {
						seed = one
					}
					v := runStates(t, seed, &rc)
					ran.Add(1)
					if len(v) > 0 {
						mu.Lock()
						failed[seed] = v
						failures++
						mu.Unlock()
					}
				}
			})
		}
	})
	t.Logf("%d seeds in %s, %d failed", ran.Load(), time.Since(start).Round(time.Millisecond), failures)
	t.Logf("states reached: %s", rc.String())
	t.Logf("rollup rows short and only unchecked, by reason, and ties of an acknowledgement with a meeting: %s", SimUnchecked())
	t.Logf("writes past %s without progress: %d, with their partition marked blocked: %d", unseenAfter, SimWatchedPast.Load(), SimWatchedBlocked.Load())
	t.Logf("old unlisted parts shown to a claim (Keeper outage): %d", SimOldUnlistedSeen.Load())
	t.Logf("INSERTs whose rollup pushes a Keeper outage cut off (must be above 0): %d", SimOutageCutPushes.Load())
	t.Logf("holds of more than 2 min that were marked blocked all the way: %d", SimMarkedLong.Load())
	t.Logf("rollup pushes whose part_log row was lost: %d", SimPartLogLost.Load())
	t.Logf("INSERTs under a token whose record was gone while a committed part holds it (a re-send the count window did not cover): %d", SimRecordGoneResend.Load())
	t.Logf("record was gone or not: INSERTs for a part met young 30 minutes or more before: %d, of them with the raw record gone: %d", SimLongHeld.Load(), SimLongHeldGone.Load())
	if ran.Load() < int64(min(n, 40)) {
		t.Errorf("only %d seeds ran within the budget", ran.Load())
	}
	if one == 0 && !testing.Short() && ran.Load() < statesFullRun {
		t.Logf("WARNING: THE CHECK THAT EVERY REQUIRED STATE WAS REACHED DID NOT RUN: only %d seeds ran (it needs %d)", ran.Load(), statesFullRun)
	}
	if one == 0 && !testing.Short() && ran.Load() >= statesFullRun {
		for _, k := range statesRequired() {
			if rc.get(k) == 0 {
				t.Errorf("the state %q was never reached in %d seeds", k, ran.Load())
			}
		}
	}
	var seeds []int64
	for s := range failed {
		seeds = append(seeds, s)
	}
	sort.Slice(seeds, func(i, j int) bool { return seeds[i] < seeds[j] })
	if len(seeds) > 0 {
		t.Logf("failing seeds: %v", seeds)
	}
	for i, s := range seeds {
		if i == 5 && os.Getenv("SANZU_PROP_ALL") == "" {
			t.Errorf("... and %d more", len(seeds)-i)
			break
		}
		t.Errorf("seed %d (SANZU_PROP_SEED=%d): %s", s, s, strings.Join(failed[s], "; "))
	}
}

// inflight counts the INSERTs the fake server still works on. A sync.WaitGroup does not do: an INSERT that
// starts (Add) while another goroutine waits (Wait) at a count of 0 is a data race.
type inflight struct {
	mu sync.Mutex
	n  int
}

func (w *inflight) Add(d int) {
	w.mu.Lock()
	w.n += d
	w.mu.Unlock()
}

func (w *inflight) Done() { w.Add(-1) }

// Wait returns when none is in flight (the virtual clock moves on while it polls).
func (w *inflight) Wait() {
	for {
		w.mu.Lock()
		n := w.n
		w.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
}
