package sink

// The counterexamples of the consult on the unit-token design (.orchestrator/consults/sink-handoff-design.md),
// each a scenario that a naive version of the design gets wrong: counting a unit from one value seen on two
// replicas or from an OK (CE1), not counting a committed unit seen on one replica only (CE2), a run of
// deduplication records without rows (CE3), rows whose stored identity differs from their metadata (CE4).

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

var ceDay = Day(t0, time.UTC)

func ceToken(n int) string { return UnitToken("flows-raw", 0, ceDay, n, 1) }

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

// CE3: a run of K ghosts (deduplication records whose rows are gone: TRUNCATE or DROP PARTITION inside the
// window, an operating condition the docs forbid). A writer climbs them one settle each; the server logs
// say each OK was a deduplication, so it never gives up and nothing is stored twice. The climb is paid
// once per process and cell (the ghosts are cached); a second process climbs again. Returns the stalls.
func TestCE3GhostRun(t *testing.T) {
	for _, k := range []int{1, 5, 66} {
		e := newHandoffEnv()
		for i := 0; i < k; i++ {
			e.f.ghostToken(0, ceDay, ceToken(i))
		}
		w := e.writer(t, &gateBackend{})
		start := e.clock.Now()
		if _, err := writeSpans(w, 1, span{0, 99}); err != nil {
			t.Fatal(err)
		}
		first := e.clock.Now().Sub(start)
		start = e.clock.Now()
		if _, err := writeSpans(w, 2, span{100, 199}); err != nil {
			t.Fatal(err)
		}
		again := e.clock.Now().Sub(start)
		w2 := e.writer(t, &gateBackend{})
		start = e.clock.Now()
		if _, err := writeSpans(w2, 1, span{200, 299}); err != nil {
			t.Fatal(err)
		}
		other := e.clock.Now().Sub(start)
		t.Logf("K=%d ghosts: first claim stalled %v, the next claim of the same process %v, another process %v (virtual time)",
			k, first.Round(time.Second), again.Round(time.Second), other.Round(time.Second))
		e.checkExactlyOnce(t, []span{{0, 299}})
		perGhost := 15 * time.Second // Settle (10 s) plus the lookups and the log read
		if first > time.Duration(k)*perGhost || other > time.Duration(k+1)*perGhost {
			t.Errorf("K=%d: stall %v / %v exceeds %v per ghost", k, first, other, perGhost)
		}
		if again > time.Second {
			t.Errorf("K=%d: the same process climbed again (%v)", k, again)
		}
	}
}

// CE4: rows whose stored identity (kafka_partition, kafka_offset or time_received in their JSON) differs
// from their Kafka metadata are stored outside the claim's view: OK, and the rows never show up. The claim
// must end (counted) after a bounded number of copies, not insert again for ever. Without the server logs
// it cannot tell this from a ghost: it holds (blocked, no more copies, never acknowledged as stored) and
// ends once the logs answer.
func TestCE4RowsStoredUnderAnotherIdentity(t *testing.T) {
	cases := []struct {
		name     string
		mislabel func(r *Row) (int32, int64, int64)
	}{
		{"partition", func(r *Row) (int32, int64, int64) { return 65535, r.Offset, r.Time }},
		{"offset", func(r *Row) (int32, int64, int64) { return r.Partition, r.Offset + 1000000, r.Time }},
		{"day", func(r *Row) (int32, int64, int64) { return r.Partition, r.Offset, r.Time + 86400 }},
	}
	for _, tc := range cases {
		for _, logs := range []bool{true, false} {
			name := tc.name
			if !logs {
				name += "_logs_late"
			}
			t.Run(name, func(t *testing.T) {
				e := newHandoffEnv()
				e.f.mislabel = tc.mislabel
				e.f.noQueryLog = !logs
				m := &countMetrics{}
				s := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, e.f)
				if err := s.Start(context.Background()); err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				copies := func() int {
					e.f.mu.Lock()
					defer e.f.mu.Unlock()
					n := 0
					for _, p := range e.f.parts {
						if p.inKeeper && strings.HasPrefix(p.token, "flows-raw:0:") {
							n++
						}
					}
					return n
				}
				type result struct {
					failed []int64
					err    error
				}
				done := make(chan result, 1)
				start := e.clock.Now()
				go func() {
					f, err := writeSpans(s, 1, span{0, 9})
					done <- result{f, err}
				}()
				if !logs {
					// the logs cannot answer: the claim holds for (virtual) hours without a copy more
					for e.clock.Now().Sub(start) < 3*time.Hour {
						select {
						case r := <-done:
							t.Fatalf("the claim ended while the logs could not say what its INSERT did: %+v (%d copies, unverified %d)",
								r, copies(), m.unverifiedBlocks.Load())
						case <-time.After(time.Millisecond):
						}
					}
					held := copies()
					if held < 1 || held > 2 || m.unverifiedBlocks.Load() != 0 {
						t.Fatalf("holding: %d copies stored (want 1..2), unverified %d (want 0)", held, m.unverifiedBlocks.Load())
					}
					t.Logf("held %v (virtual) with %d copies stored", e.clock.Now().Sub(start).Round(time.Minute), held)
					e.f.mu.Lock()
					e.f.noQueryLog = false // the logs answer (grant fixed, flushed)
					e.f.mu.Unlock()
				}
				r := <-done
				if r.err != nil || len(r.failed) != 0 {
					t.Fatalf("err %v, failures %v (%d copies stored)", r.err, r.failed, copies())
				}
				n := copies()
				t.Logf("%d copies stored, unverified %d", n, m.unverifiedBlocks.Load())
				if n < 1 || n > 2 {
					t.Errorf("%d copies stored, want 1..2", n)
				}
				if m.unverifiedBlocks.Load() < 1 {
					t.Error("the claim ended without counting sanzu_sink_unverified_blocks_total")
				}
			})
		}
	}
}

// A run of ghosts while the server logs cannot answer (part_log not readable, not flushed): the replay-late
// loss. The claim must hold, never end as stored; once the logs answer it climbs on and stores the rows once.
func TestGhostsWithoutLogsHoldWithoutLoss(t *testing.T) {
	e := newHandoffEnv()
	for i := 0; i < 4; i++ {
		e.f.ghostToken(0, ceDay, ceToken(i))
	}
	e.f.noQueryLog = true
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, e.f)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan error, 1)
	start := e.clock.Now()
	go func() {
		failed, err := writeSpans(s, 1, span{0, 99})
		if err == nil && len(failed) > 0 {
			err = fmt.Errorf("failures %v", failed)
		}
		done <- err
	}()
	for e.clock.Now().Sub(start) < 2*time.Hour {
		select {
		case err := <-done:
			t.Fatalf("the claim ended (err %v, unverified %d) while the logs could not say whether its INSERT was a ghost's deduplication",
				err, m.unverifiedBlocks.Load())
		case <-time.After(time.Millisecond):
		}
	}
	if m.unverifiedBlocks.Load() != 0 {
		t.Fatalf("unverified %d while holding", m.unverifiedBlocks.Load())
	}
	e.f.mu.Lock()
	e.f.noQueryLog = false
	e.f.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if m.unverifiedBlocks.Load() != 0 {
		t.Errorf("unverified %d: the rows were stored, the claim must end verified", m.unverifiedBlocks.Load())
	}
	e.checkExactlyOnce(t, []span{{0, 99}})
}

// sanzu_sink_ghost_bumps_total: one per ghost climbed; none for a cell without ghosts or for a ghost
// this process already knows.
func TestGhostBumpsCounted(t *testing.T) {
	e := newHandoffEnv()
	for i := 0; i < 3; i++ {
		e.f.ghostToken(0, ceDay, ceToken(i))
	}
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, e.f)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := writeSpans(s, 1, span{0, 99}); err != nil {
		t.Fatal(err)
	}
	if got := m.ghostBumps.Load(); got != 3 {
		t.Errorf("first claim: %d ghost bumps, want 3", got)
	}
	if _, err := writeSpans(s, 2, span{100, 199}); err != nil {
		t.Fatal(err)
	}
	if got := m.ghostBumps.Load(); got != 3 {
		t.Errorf("after a claim in a cell whose ghosts are known: %d ghost bumps, want 3", got)
	}
	e.checkExactlyOnce(t, []span{{0, 199}})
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
