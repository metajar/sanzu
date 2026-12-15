package sink

// The counterexamples of the consult on the unit-token design (.orchestrator/consults/sink-handoff-design.md),
// each a scenario that a naive version of the design gets wrong: counting a unit from one value seen on two
// replicas or from an OK (CE1), not counting a committed unit seen on one replica only (CE2), rows whose
// stored identity differs from their metadata (CE4). CE3, a run of deduplication records without rows, can
// no longer be climbed: generation_test.go.

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"
)

var ceDay = Day(t0, time.UTC)

func ceToken(n int) string { return UnitToken("flows-raw", 0, ceDay, 0, n, 0, 1) }

// scriptByToken forces the outcomes of the INSERTs under one token, in call order (nil: as drawn).
func scriptByToken(f *fakeCH, token string, outcomes ...*scripted) {
	var mu sync.Mutex
	n := 0
	f.script = func(req InsertRequest) *scripted {
		if req.Token != token {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		n++
		if n <= len(outcomes) {
			return outcomes[n-1]
		}
		return nil
	}
}

// CE1, overcount. Units 1..2 are stored. W1 and W2 both count 2 and send index 2; each gets 319 on another
// replica and neither commits, so ch-1-1 and ch-1-2 each hold an uncommitted part of unit 3. W3 must not
// count unit 3 (one value on two replicas is not one part on two replicas): it sends index 2 and commits.
// W1's identical retry of index 2 is then deduplicated. Counting unit 3 sends W3 to index 3, and W1's
// retry commits index 2 next to it: the shared rows twice.
func TestCE1OvercountFromUncommittedParts(t *testing.T) {
	e := newHandoffEnv()
	x := e.writer(t, &gateBackend{})
	if _, err := writeSpans(x, 1, span{0, 49}, span{50, 99}); err != nil {
		t.Fatal(err)
	}
	scriptByToken(e.f, ceToken(2), &scripted{replica: "ch-1-1", unk319: true}, &scripted{replica: "ch-1-2", unk319: true})
	p1, p2 := newPause(t), newPause(t)
	retryGate := func(p *pause) *gateBackend {
		return &gateBackend{onInsert: func(n int) error {
			if n == 2 {
				p.stop() // the identical retry waits
			}
			return nil
		}}
	}
	w1, w2 := e.writer(t, retryGate(p1)), e.writer(t, retryGate(p2))
	held := []span{{100, 199}}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, w := range []*Sink{w1, w2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = writeSpans(w, 1, held...)
		}()
		<-[]*pause{p1, p2}[i].reached // in order: W1's 319 lands on ch-1-1, W2's on ch-1-2
	}
	units := map[string]bool{}
	for _, p := range e.f.parts {
		if p.unit == 3 && !p.inKeeper {
			units[p.local] = true
		}
	}
	if !units["ch-1-1"] || !units["ch-1-2"] {
		t.Fatalf("scenario not reached: uncommitted unit-3 parts on %v, want both replicas", units)
	}
	w3 := e.writer(t, &gateBackend{})
	if _, err := writeSpans(w3, 1, held...); err != nil {
		t.Fatal(err)
	}
	p1.resume()
	p2.resume()
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("W1: %v, W2: %v", errs[0], errs[1])
	}
	e.checkExactlyOnce(t, []span{{0, 199}})
}

// CE1, variant: the OK of W1 at index 2 is a deduplication against W2's INSERT, which committed in Keeper
// but is not Active anywhere yet (silentUntil). An OK is not commit evidence for a unit W1 cannot see:
// counting it would send W1's rows at index 3 next to W2's.
func TestCE1OvercountFromAnOK(t *testing.T) {
	e := newHandoffEnv()
	x := e.writer(t, &gateBackend{})
	if _, err := writeSpans(x, 1, span{0, 49}, span{50, 99}); err != nil {
		t.Fatal(err)
	}
	// W2 (a zombie) committed rows 100..199 at index 2; its part goes Active 5 s later (within Settle)
	scriptByToken(e.f, ceToken(2), &scripted{silent: 5 * time.Second})
	blk := testBlock(0, 1, 100, 199, t0)
	var rows []*Row
	for i := range blk.Rows {
		rows = append(rows, &blk.Rows[i])
	}
	if err := e.f.Insert(context.Background(), InsertRequest{Rows: rows, Token: ceToken(2), Unit: 3, Partition: 0, Day: ceDay}); err != nil {
		t.Fatal(err)
	}
	w1 := e.writer(t, &gateBackend{})
	if _, err := writeSpans(w1, 1, span{100, 199}); err != nil {
		t.Fatal(err)
	}
	e.checkExactlyOnce(t, []span{{0, 199}})
}

// CE2, undercount in a cell idle past the deduplication window: A stored units 1 and 2 two hours ago
// (their Keeper records expired), and unit 2 is on ch-1-1 only (ch-1-2 rebuilt). B looks up, then A writes
// rows that overlap B's. B must count unit 2 (its part is older than ConfirmAge): it lands on A's new
// index and is deduplicated. Not counting it sends B to index 1, whose record expired: B commits, and so
// does A at index 2.
func TestCE2UndercountInAnIdleCell(t *testing.T) {
	e := newHandoffEnv()
	var show func()
	testCE2(t, e, func() { show = e.f.hideOn(0, 2, "ch-1-2") }, func() { show() })
}

// CE2 on a 1-replica shard: no part is ever on two replicas; the Keeper listing (or the age) is the
// evidence.
func TestCE2UndercountOnOneReplica(t *testing.T) {
	clock := newVClock()
	e := &handoffEnv{clock: clock, f: newFakeR(clock, 1, 1, 1, faultCfg{rollups: 1})}
	testCE2(t, e, func() {}, func() {})
}

// testCE2: hide runs once units 1 and 2 are stored and expired; show before the final check (the
// rebuilt replica has fetched the part).
func testCE2(t *testing.T, e *handoffEnv, hide, show func()) {
	t.Helper()
	a := e.writer(t, &gateBackend{})
	if _, err := writeSpans(a, 1, span{0, 49}, span{50, 99}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(2 * time.Hour)
	e.f.expireKeeper()
	hide()
	p := newPause(t)
	b := e.writer(t, &gateBackend{onInsert: func(n int) error {
		if n == 1 {
			p.stop()
		}
		return nil
	}})
	held := []span{{100, 199}}
	interleave(t, p, b, held, a, 3, []span{{150, 199}})
	show()
	e.checkExactlyOnce(t, []span{{0, 199}})
}

// CE4: rows whose stored identity (kafka_partition, kafka_offset or time_received in their JSON) differs
// from their Kafka metadata are stored outside the claim's view: OK, and the rows never show up. The claim
// holds after at most two copies, with a reason, and never reports the rows as stored.
func TestCE4RowsStoredUnderAnotherIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mislabel func(r *Row) (int32, int64, int64)
		copies   int
		reason   string
	}{
		// the unit is in another cell: it looks like one that was deleted
		{"partition", func(r *Row) (int32, int64, int64) { return 65535, r.Offset, r.Time }, 1, ReasonUnitMissing},
		{"day", func(r *Row) (int32, int64, int64) { return r.Partition, r.Offset, r.Time + 86400 }, 1, ReasonUnitMissing},
		// the unit shows without the claim's rows: after two such OKs the server logs say they created parts
		{"offset", func(r *Row) (int32, int64, int64) { return r.Partition, r.Offset + 1000000, r.Time }, 2, ReasonIdentity},
		{"offset_logs_dark", func(r *Row) (int32, int64, int64) { return r.Partition, r.Offset + 1000000, r.Time }, 2, ReasonVisibility},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGenEnv(t)
			g.f.mislabel, g.f.noQueryLog = tc.mislabel, tc.name == "offset_logs_dark"
			w, _ := g.sink(Variant{})
			c := g.start(w, 1, span{0, 9})
			c.holds(3*time.Hour, tc.reason)
			if n := g.insertCalls(); n != tc.copies {
				t.Errorf("%d INSERTs, want %d", n, tc.copies)
			}
		})
	}
}

// Property seed 16196 (and 29937): the first INSERT of u0 gets 319 and leaves an uncommitted local part on
// ch-1-1; its identical retry commits u0 on ch-1-2 (Active there a moment later, fetched by ch-1-1 only
// after 20 s). A lookup counts u0 (Keeper), then ch-1-2 stops answering before the detail query, which sees
// only the uncommitted copy: nothing confirms, the view is incomplete. Count and confirm disagree: the claim
// must hold, not read "u0 counted, our rows not confirmed" as "another writer took u0" and store its rows
// again at u1. (The queue check that would have held it is skipped: it came back clear just before.)
func TestOwnUnitCountedBeforeItsRowsConfirm(t *testing.T) {
	testOwnUnitCounted(t, false)
}

// The same, with the detail query never seeing ch-1-2 again and nothing confirmed by age before the
// visibility timeout: the claim holds past it (it never leaves a hold by guessing) and ends when ch-1-1 has
// fetched the part, with no INSERT at a new index.
func TestOwnUnitCountedNeverConfirmed(t *testing.T) {
	testOwnUnitCounted(t, true)
}

func testOwnUnitCounted(t *testing.T, sticky bool) {
	lag := 20 * time.Second
	if sticky {
		lag = 3 * time.Hour // ch-1-1 does not fetch the part within VisibilityTimeout either
	}
	e := newHandoffEnv()
	e.f.logOn = true
	scriptByToken(e.f, ceToken(0),
		&scripted{replica: "ch-1-1", unk319: true},
		// Active on ch-1-2 just after the queue check that follows the OK, before the next lookup
		&scripted{replica: "ch-1-2", silent: 4500 * time.Microsecond, lag: lag})
	cfg := Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1}
	if sticky {
		// nothing confirms the uncommitted twin by age before the hold runs out
		cfg.ConfirmAge = 2 * time.Hour
		cfg.VisibilityTimeout = 30 * time.Minute // runs out while the twin is still there (kept 1 h)
	}
	if os.Getenv("SINK_EVLOG") != "" {
		cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	// armed once a lookup reports u0's part on ch-1-2 (counted from Keeper): the next detail query loses ch-1-2
	be := &silencing{Backend: e.f, replica: "ch-1-2", sticky: sticky, armOnLookup: true}
	w := New(cfg, be)
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	t.Cleanup(func() {
		if t.Failed() || os.Getenv("SINK_EVLOG") != "" {
			for _, l := range e.f.evlog {
				t.Log(l)
			}
		}
	})
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	if !be.fired {
		t.Fatal("scenario not reached: no detail query lost ch-1-2 after u0 was counted")
	}
	e.clock.Add(5 * time.Minute) // every replica has fetched what was committed
	e.checkExactlyOnce(t, []span{{3, 6}})
}

// The same without the 319 twin: the committed part is the only copy, so once ch-1-2 stops answering
// the detail query finds none of the rows (vanished), while the lookup counted u0 from Keeper.
func TestOwnUnitCountedRowsVanishFromDetail(t *testing.T) {
	e := newHandoffEnv()
	e.f.logOn = true
	scriptByToken(e.f, ceToken(0), &scripted{replica: "ch-1-2", silent: 4500 * time.Microsecond, lag: 20 * time.Second})
	cfg := Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1}
	if os.Getenv("SINK_EVLOG") != "" {
		cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	be := &silencing{Backend: e.f, replica: "ch-1-2", sticky: true}
	be.onStates = func(states []PartState) {
		for _, st := range states {
			if st.InKeeper && !be.armed {
				be.armed = true
			}
		}
	}
	w := New(cfg, be)
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	t.Cleanup(func() {
		if t.Failed() || os.Getenv("SINK_EVLOG") != "" {
			for _, l := range e.f.evlog {
				t.Log(l)
			}
		}
	})
	if _, err := writeSpans(w, 1, span{3, 6}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(5 * time.Minute)
	e.checkExactlyOnce(t, []span{{3, 6}})
}

// silencing: once armed (by onStates, which sees each PartStates answer), the next Detail answer comes
// without replica (it stopped answering between the lookup and the detail query).
type silencing struct {
	Backend
	replica      string
	onStates     func([]PartState)
	armed, fired bool
	armOnLookup  bool
	sticky       bool // every Detail answer after arming lacks the replica, not only the first
}

func (b *silencing) PartStates(ctx context.Context, day, shard int, parts []string) ([]PartState, []string, error) {
	st, ans, err := b.Backend.PartStates(ctx, day, shard, parts)
	if b.onStates != nil {
		b.onStates(st)
	}
	return st, ans, err
}

// Lookup arms the silencing once a lookup reports a unit's part on the replica (the count may now take it,
// from Keeper, after the detail query).
func (b *silencing) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	res, err := b.Backend.Lookup(ctx, q)
	if b.armOnLookup && !b.armed {
		for _, u := range res.Units {
			if u.Replica == b.replica {
				b.armed = true
			}
		}
	}
	return res, err
}

func (b *silencing) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	parts, ans, err := b.Backend.Detail(ctx, q)
	if !b.armed || b.fired && !b.sticky || err != nil {
		return parts, ans, err
	}
	b.fired = true
	var p2 []PartHit
	for _, p := range parts {
		if p.Replica != b.replica {
			p2 = append(p2, p)
		}
	}
	var a2 []string
	for _, r := range ans {
		if r != b.replica {
			a2 = append(a2, r)
		}
	}
	return p2, a2, nil
}
