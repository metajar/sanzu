package sink

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"
)

// Four ways a committed unit can be missing from a lookup. In each, another writer has committed the rows
// [3..6] as unit 1 of the cell (index 0), the unit is unreadable to the lookup for hours in one way, and a
// second writer (a stale owner, or a restarted Connect replaying from its committed offset) writes the same
// rows. It must hold and never store them under another index. When the unit becomes readable the claim ends
// with the rows stored once.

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
func TestHiddenUnitReplicaDown(t *testing.T) {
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
func TestHiddenUnitReplicaDownPastTheWindow(t *testing.T) {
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
// complete, queue empty: the claim's INSERT is deduplicated, and its index does not show: it holds (R5).
func TestHiddenUnitActiveNowhere(t *testing.T) {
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
// lookup did not read: it holds.
func TestHiddenUnitLookupMissesAReplica(t *testing.T) {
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
