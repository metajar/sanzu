package sink

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"
)

// The ghost proof (design 3.3, "ghost proven") against the four ways a committed unit can be missing from a
// lookup. In each, another writer has committed the rows [3..6] as unit 0 of the cell, the unit is
// unreadable to the lookup for hours in one way, and a second writer (a stale owner, or a restarted Connect
// replaying from its committed offset) writes the same rows. Its INSERT at index 0 is deduplicated by that
// unit's record; with no rows and no unit to see, it must hold, never take the record for a ghost and store
// the rows at index 1. When the unit becomes readable the claim ends with the rows stored once.

// scriptTokens forces the outcome of the first INSERT under each token.
func scriptTokens(f *fakeCH, outcomes map[string]*scripted) {
	var mu sync.Mutex
	used := map[string]bool{}
	f.script = func(req InsertRequest) *scripted {
		mu.Lock()
		defer mu.Unlock()
		sc, ok := outcomes[req.Token]
		if !ok || used[req.Token] {
			return nil
		}
		used[req.Token] = true
		return sc
	}
}

// commitUnit: another writer's INSERT of the rows as unit idx of the cell, with a forced outcome.
func commitUnit(t *testing.T, e *handoffEnv, idx int, sp span, sc *scripted) {
	t.Helper()
	scriptTokens(e.f, map[string]*scripted{ceToken(idx): sc})
	blk := testBlock(0, 1, sp.from, sp.to, t0)
	req := InsertRequest{Token: ceToken(idx), Unit: uint32(idx + 1), Shard: 0, Partition: 0, Day: ceDay}
	for i := range blk.Rows {
		req.Rows = append(req.Rows, &blk.Rows[i])
	}
	if err := e.f.Insert(context.Background(), req); err != nil {
		t.Fatal(err)
	}
}

func setDown(e *handoffEnv, r string, d time.Duration) {
	e.f.mu.Lock()
	e.f.down[r] = e.clock.Now().Add(d)
	e.f.mu.Unlock()
}

func dumpOnFailure(t *testing.T, e *handoffEnv) {
	e.f.logOn = true
	t.Cleanup(func() {
		if t.Failed() || os.Getenv("SINK_EVLOG") != "" {
			for _, l := range e.f.evlog {
				t.Log(l)
			}
		}
	})
}

// (a) The replica that accepted the unit is down at the lookup (3 h; the other replica fetches only after
// 4 h). The lookup is incomplete: the claim holds after its deduplicated INSERT, past the visibility
// timeout, until the replica is back.
func TestGhostProofAcceptingReplicaDown(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	commitUnit(t, e, 0, span{3, 6}, &scripted{replica: "ch-1-2", lag: 4 * time.Hour})
	setDown(e, "ch-1-2", 3*time.Hour)
	cfg := Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1}
	if os.Getenv("SINK_EVLOG") != "" {
		cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	w := New(cfg, e.f)
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(5 * time.Hour)
	e.checkExactlyOnce(t, []span{{3, 6}})
}

// (a') The same outage outlasts the deduplication window before the claim's first INSERT: the unit's
// record is gone by the time the visibility hold runs out (60 min), so nothing would fence an INSERT at
// index 0. The claim may send only on a lookup Keeper vouches for; ch-1-2's part is uncovered: hold.
func TestGhostProofAcceptingReplicaDownPastTheWindow(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	commitUnit(t, e, 0, span{3, 6}, &scripted{replica: "ch-1-2", lag: 4 * time.Hour})
	setDown(e, "ch-1-2", 3*time.Hour)
	start := e.clock.Now()
	expired := false
	w := e.writer(t, &gateBackend{afterLookup: func() {
		if !expired && e.clock.Now().Sub(start) > 59*time.Minute {
			expired = true
			e.f.expireKeeper() // window_seconds passed since unit 0 was committed
		}
	}})
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	if !expired {
		t.Fatal("scenario not reached: the records never expired while the claim waited")
	}
	e.clock.Add(5 * time.Hour)
	e.checkExactlyOnce(t, []span{{3, 6}})
}

// (b) Every replica answers, but the unit is committed in Keeper and Active nowhere for 2 h (its replica
// has not activated it, the other has not queued its fetch: replication far behind Settle). Lookup
// complete, queue empty, settled: only Keeper's list (a committed part no replica holds) stops the proof.
func TestGhostProofUnitActiveNowhere(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	commitUnit(t, e, 0, span{3, 6}, &scripted{replica: "ch-1-2", silent: 2 * time.Hour, lag: 3 * time.Hour})
	w := e.writer(t, &gateBackend{})
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(4 * time.Hour)
	e.checkExactlyOnce(t, []span{{3, 6}})
}

// (c) The lookup reads fewer than all replicas without knowing it: the sink's topology lacks ch-1-2 (added
// to the cluster after start-up), so the lookup looks complete, and ch-1-2 holds the only copy of the unit
// for 2 h (its fetch on ch-1-1 not queued yet). Keeper lists the part, covered only on ch-1-2, which the
// lookup did not read: no proof.
func TestGhostProofLookupMissesAReplica(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	commitUnit(t, e, 0, span{3, 6}, &scripted{replica: "ch-1-2", lag: 2 * time.Hour})
	e.f.mu.Lock()
	e.f.lookupSkip = map[string]bool{"ch-1-2": true}
	e.f.mu.Unlock()
	w := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1}, &staleTopology{Backend: e.f, drop: "ch-1-2"})
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if got := w.topology().Replicas[0]; len(got) != 1 {
		t.Fatalf("topology %v: the stale view must lack ch-1-2", got)
	}
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(3 * time.Hour)
	e.checkExactlyOnce(t, []span{{3, 6}})
}

// staleTopology: Check does not list replica drop, and its fetch queue looks empty.
type staleTopology struct {
	Backend
	drop string
}

func (b *staleTopology) Check(ctx context.Context) (Topology, error) {
	tp, err := b.Backend.Check(ctx)
	if err != nil {
		return tp, err
	}
	out := tp
	out.Replicas = nil
	for _, reps := range tp.Replicas {
		var keep []string
		for _, r := range reps {
			if r != b.drop {
				keep = append(keep, r)
			}
		}
		out.Replicas = append(out.Replicas, keep)
	}
	return out, nil
}

func (b *staleTopology) FetchesPending(context.Context, int, int) (bool, error) { return false, nil }

// (d) A Connect restart loses the ghost cache. Process 1 proves the ghost at index 0, climbs, and stores
// the rows as unit 1 on ch-1-2 (ch-1-1 fetches it after 6 h); it dies before its Kafka commit. ch-1-2 goes
// down for 5 h; process 2 replays the rows with an empty cache: it must probe index 0 again (slower), and
// then hold at index 1, never prove unit 1 a ghost.
func TestGhostProofAfterRestart(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	e.f.ghostToken(0, ceDay, ceToken(0))
	scriptTokens(e.f, map[string]*scripted{ceToken(1): {replica: "ch-1-2", lag: 6 * time.Hour}})
	m1 := &countMetrics{}
	p1 := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m1}, e.f)
	if err := p1.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := writeSpans(p1, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	p1.Close() // its offsets were never committed: the rows are replayed
	if m1.ghostBumps.Load() != 1 {
		t.Fatalf("process 1 climbed %d ghosts, want 1", m1.ghostBumps.Load())
	}
	setDown(e, "ch-1-2", 5*time.Hour)
	p2 := e.writer(t, &gateBackend{})
	if _, err := writeSpans(p2, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(7 * time.Hour)
	e.checkExactlyOnce(t, []span{{3, 6}})
}

// (d') A cached belief gone stale: process 1 proves index 0 a ghost and caches it, stores [3..6] as unit 1.
// The records expire (window), and another writer commits [10..12] as a new unit 0 that is Active nowhere
// for 2 h. Process 1 is then handed [10..12] (it is that partition's stale owner): its view shows unit 1,
// not unit 0, and its cache says 0 is a ghost, so the index skips to 2 — fresh. Skipping a cached ghost
// needs a complete lookup that Keeper vouches for; the new unit 0 is listed uncovered: hold.
func TestGhostCacheStaleBelief(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	e.f.ghostToken(0, ceDay, ceToken(0))
	m1 := &countMetrics{}
	p1 := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m1}, e.f)
	if err := p1.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer p1.Close()
	if _, err := writeSpans(p1, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	if m1.ghostBumps.Load() != 1 {
		t.Fatalf("process 1 climbed %d ghosts, want 1", m1.ghostBumps.Load())
	}
	e.clock.Add(2 * time.Minute)
	e.f.expireKeeper()
	commitUnit(t, e, 0, span{10, 12}, &scripted{replica: "ch-1-2", silent: 2 * time.Hour, lag: 3 * time.Hour})
	if _, err := writeSpans(p1, 2, span{10, 12}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(4 * time.Hour)
	e.checkExactlyOnce(t, []span{{3, 6}, {10, 12}})
}

// (d) Before any OK, a send whose index passes a cached ghost holds while a replica is silent, even when
// Keeper vouches (keeperOK). That hold must not end by timeout into a counted, unverified nothing: it
// used to time out, count sanzu_sink_unverified_blocks_total and come straight back to the same hold, once
// per visibility_timeout (a false critical SanzuSinkUnverified while nothing was sent).
func TestCachedGhostSkipHoldCountsNoUnverifiedBlock(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	f.cfg.lagMax, f.cfg.pDown = 0, 0
	s, m := newTestSink(t, f, clock, func(c *Config) { c.VisibilityTimeout = 10 * time.Minute })
	ci := claimInfo{partition: 0, day: Day(t0, time.UTC), shard: 0}
	s.addGhost(ci, 0) // a ghost this process proved earlier: index 0 is skipped
	f.mu.Lock()
	f.down["ch-1-2"] = clock.Now().Add(45 * time.Minute) // Keeper knows it; it holds no part (keeperOK)
	f.mu.Unlock()
	res, err := s.Write(context.Background(), testBlock(0, 1, 0, 9, t0))
	if err != nil || len(res.Failures) != 0 {
		t.Fatalf("%v %+v", err, res.Failures)
	}
	if n := m.unverifiedBlocks.Load(); n != 0 {
		t.Errorf("unverified_blocks %d while the claim only held (want 0)", n)
	}
	if n := m.inserted.Load(); n != 10 {
		t.Errorf("inserted %d, want 10", n)
	}
	if el := clock.Now().Sub(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)); el < 45*time.Minute {
		t.Errorf("sent after %s, before the silent replica was back (45m)", el)
	}
}

// (a, drop) The replica holding the only copy of a unit dies for good, after the claim's own OK was
// deduplicated by that unit's record; the operator drops it (SYSTEM DROP REPLICA) and it stays in the
// cluster definition (the sink's topology). Keeper then knows only ch-1-1, which answers: the lookup counts
// as complete, the dropped replica's part is gone from Keeper, the index proves a ghost and the claim's
// rows are stored once on ch-1-1. Before the drop it must hold (no copy is written while ch-1-2 might
// come back with its part).
func TestDroppedReplicaEndsTheHold(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	commitUnit(t, e, 0, span{3, 6}, &scripted{replica: "ch-1-2", lag: 1000 * time.Hour})
	setDown(e, "ch-1-2", 1000*time.Hour)
	start := e.clock.Now()
	var droppedAt time.Time
	var storedBefore int
	w := e.writer(t, &gateBackend{afterLookup: func() {
		if droppedAt.IsZero() && e.clock.Now().Sub(start) > 2*time.Hour {
			raw := e.f.rawCount("ch-1-1")
			for o := int64(3); o <= 6; o++ {
				storedBefore += raw[identity{0, o, t0}]
			}
			e.f.mu.Lock()
			e.f.dropped = map[string]bool{"ch-1-2": true}
			e.f.mu.Unlock()
			droppedAt = e.clock.Now()
		}
	}})
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	if droppedAt.IsZero() {
		t.Fatal("scenario not reached: the claim ended before the drop")
	}
	if storedBefore != 0 {
		t.Errorf("%d rows written while ch-1-2 could still come back", storedBefore)
	}
	raw := e.f.rawCount("ch-1-1")
	for o := int64(3); o <= 6; o++ {
		if n := raw[identity{0, o, t0}]; n != 1 {
			t.Errorf("offset %d stored %d times on ch-1-1 after the drop, want 1", o, n)
		}
	}
	if d := e.clock.Now().Sub(droppedAt); d > 30*time.Minute {
		t.Errorf("drained %s after the drop (ch-1-2 back at 1000 h): the drop did not end the hold", d.Round(time.Minute))
	}
	t.Logf("held %s, drained %s after the drop", droppedAt.Sub(start).Round(time.Minute), e.clock.Now().Sub(droppedAt).Round(time.Second))
}

// The topology is refreshed (TopologyRefresh): a replica removed from the cluster definition stops counting
// against completeness without a restart. It used to be read once at start-up.
func TestTopologyRefreshStoresTheNewReplicas(t *testing.T) {
	e := newHandoffEnv()
	be := &staleTopology{Backend: e.f}
	w := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1}, be)
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if got := w.topology().Replicas[0]; len(got) != 2 {
		t.Fatalf("start-up topology %v", got)
	}
	be.drop = "ch-1-2" // removed from remote_servers
	w.refreshTopology()
	if got := w.topology().Replicas[0]; len(got) != 1 || got[0] != "ch-1-1" {
		t.Fatalf("after refresh %v, want [ch-1-1]", got)
	}
}

// The blocked gauge is the partition's continuous time without progress: a visibility hold that keeps
// looking up (each lookup succeeds) and whose identical re-sends are deduplicated (each INSERT returns OK)
// must report more than 900 s after 20 min, so that SanzuSinkPartitionBlocked warns (120 s) and pages
// (900 s). It used to restart on every successful query or INSERT and never passed one backoff round.
func TestBlockedGaugeCountsTheWholeHold(t *testing.T) {
	e := newHandoffEnv()
	dumpOnFailure(t, e)
	// unit 0 holds [3..6] on ch-1-2 alone; ch-1-2 is down for 30 min: the replay holds (visibility)
	commitUnit(t, e, 0, span{3, 6}, &scripted{replica: "ch-1-2", lag: 1000 * time.Hour})
	setDown(e, "ch-1-2", 30*time.Minute)
	m := &countMetrics{}
	var w *Sink
	start := e.clock.Now()
	var at20 float64
	w = New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, &gateBackend{Backend: e.f,
		afterLookup: func() {
			w.report() // the reporter's tick, on the writer's own goroutine (the clock is virtual)
			if at20 == 0 && e.clock.Now().Sub(start) >= 20*time.Minute {
				at20 = m.maxBlocked(ReasonVisibility)
			}
		}})
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	if at20 <= 900 {
		t.Errorf("blocked gauge %.0f s after 20 min of holding, want > 900 (max over the run %.0f s)", at20, m.maxBlocked(ReasonVisibility))
	}
	w.report()
	if got := m.maxBlocked(ReasonVisibility); got < 25*60 {
		t.Errorf("max blocked gauge %.0f s, want about the 30 min hold", got)
	}
}

// A transient error inside a visibility hold changes the reason, not the start: the gauge keeps counting
// from the first moment without progress. Progress (clearBlocked) ends it.
func TestBlockedReasonChangeKeepsTheStart(t *testing.T) {
	clock := newVClock()
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1, Metrics: m}, nil)
	s.setBlocked(3, ReasonVisibility)
	clock.Add(10 * time.Minute)
	s.setBlocked(3, ReasonTransient)
	clock.Add(10 * time.Minute)
	s.setBlocked(3, ReasonVisibility)
	clock.Add(time.Minute)
	s.report()
	if got := m.maxBlocked(ReasonVisibility); got != 21*60 {
		t.Fatalf("visibility gauge %.0f s, want 1260 (from the first moment without progress)", got)
	}
	s.clearBlocked(3)
	clock.Add(time.Minute)
	s.setBlocked(3, ReasonVisibility)
	clock.Add(time.Minute)
	m.blockedMax = nil
	s.report()
	if got := m.maxBlocked(ReasonVisibility); got != 60 {
		t.Fatalf("after progress the gauge restarts: %.0f s, want 60", got)
	}
}

// Documented assumption (design 3.3, "raw and every rollup hold the same records"): a deduplication record
// of raw has the same record in every rollup (both are written by the same INSERT, and expire together by
// age and by count). The ghost probe relies on it: the claim is sent under the ghost's index, raw
// deduplicates it, and the rollups must too; then the claim is stored under the next index.
// ClickHouse 26.8 pushes the materialized views of a block that raw deduplicated, each rollup deduplicating
// against its own records only (measured: .ci-logs/u2-q3/asym.py). Where a procedure removes a rollup's
// record but not raw's (the withdrawn window-1 "clear the records" procedure), the probe's push lands in that
// rollup and the claim is counted twice there. This test pins both sides.
//
// With the window-edge guard (window.go) the broken case holds (reason window_edge) until raw has dropped
// the record too, then stores the rows once everywhere; with the guard disabled it still counts them twice
// in the rollup (failing first). The guard sees the earlier INSERT in the server logs: a record whose INSERT
// left no query_log row is the documented residual (the probe goes, two copies).
func TestGhostProbeAssumesRawAndRollupsHoldTheSameRecords(t *testing.T) {
	rollupCount := func(e *handoffEnv, lo, hi int64) map[int64]int {
		e.f.mu.Lock()
		defer e.f.mu.Unlock()
		out := map[int64]int{}
		for id, n := range e.f.rollup[0] {
			if id.p == 0 && id.o >= lo && id.o <= hi {
				out[id.o] += n
			}
		}
		return out
	}
	for _, tc := range []struct {
		name      string
		symmetric bool
		logged    bool // the INSERT that made the record is in query_log
		guard     bool
		want      int
		ghosts    int64
	}{
		{"same records in raw and the rollup (assumption holds)", true, true, true, 1, 1},
		{"the rollup lost its record, raw kept it: the guard holds until raw drops it", false, true, true, 1, 0},
		{"the rollup lost its record, raw kept it, without the guard: the rollup counts twice", false, true, false, 2, 1},
		{"the rollup lost its record, raw kept it, no log row (residual): the rollup counts twice", false, false, true, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newHandoffEnv()
			dumpOnFailure(t, e)
			e.f.winSec = time.Hour
			k := bkey{0, ceDay, ceToken(0)}
			e.f.mu.Lock()
			e.f.register(0, k) // raw: a ghost (its rows were deleted inside the window)
			if tc.symmetric {
				e.f.register(1, k) // the same INSERT wrote the rollup's record
			}
			e.f.mu.Unlock()
			if tc.logged {
				e.f.logToken(0, ceDay, ceToken(0))
			}
			var be Backend = e.f
			if !tc.guard {
				be = noWindow{e.f}
			}
			m := &countMetrics{}
			w := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, be)
			if err := w.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
				t.Fatal(err)
			}
			if m.ghostBumps.Load() != tc.ghosts {
				t.Fatalf("climbed %d ghosts, want %d", m.ghostBumps.Load(), tc.ghosts)
			}
			e.clock.Add(time.Hour)
			e.checkExactlyOnce(t, []span{{3, 6}}) // raw is exact either way
			got := rollupCount(e, 3, 6)
			for o := int64(3); o <= 6; o++ {
				if got[o] != tc.want {
					t.Errorf("rollup holds row %d %d times, want %d (all: %v)", o, got[o], tc.want, got)
				}
			}
		})
	}
}
