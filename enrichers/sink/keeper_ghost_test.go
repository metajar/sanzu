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
