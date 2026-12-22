package sink

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Two live writers at one unit index (gate row S4 on 047decb): B's rows are in raw under the token, its rollup pushes
// failed; A's INSERT with other rows and the same token failed and created nothing. A re-send of A's is dropped by raw
// and taken by the rollups, which deduplicate for themselves: they then hold A's rows and raw holds B's.

// contest is that hand-over: A sends offsets 0..27 and B 0..4, both as unit 1.
type contest struct {
	*handoffEnv
	t      *testing.T
	a, b   *Sink
	ma, mb *uncheckedCount
	lc     *logCapture
	ga, gb *gateBackend
	bHeld  *pause // B, before its first re-send
	bDone  chan error
	mu     sync.Mutex
	aSent  []InsertRequest // what A sent, failed attempts too
}

var contestA, contestB = span{0, 27}, span{0, 4}

func newContest(t *testing.T) *contest {
	c := &contest{handoffEnv: &handoffEnv{clock: newVClock()}, t: t, ma: &uncheckedCount{}, mb: &uncheckedCount{}, lc: &logCapture{}, bHeld: newPause(t), bDone: make(chan error, 1)}
	c.f = newFake(c.clock, 1, 1, faultCfg{rollups: 2})
	c.f.pushRows = map[pushKey]string{} // what the heal knows comes from the logs
	c.ga = &gateBackend{Backend: &recordingBackend{Backend: c.f, onLookup: func() {}, onInsert: func(r InsertRequest) { c.mu.Lock(); c.aSent = append(c.aSent, r); c.mu.Unlock() }}}
	c.gb = &gateBackend{Backend: c.f, onInsert: func(n int) error {
		if n == 2 {
			c.bHeld.stop()
		}
		return nil
	}}
	c.a, c.b = c.sink(c.ga, c.ma, Variant{}), c.sink(c.gb, c.mb, Variant{})
	return c
}

func (c *contest) sink(be Backend, m Metrics, v Variant) *Sink {
	c.t.Helper()
	s := New(Config{Topic: "flows-raw", Now: c.clock.Now, Sleep: c.clock.Sleep, ReportInterval: -1, Metrics: m, Log: slog.New(c.lc), HealLogWait: 10 * time.Second, Variant: v}, be)
	if err := s.Start(context.Background()); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(s.Close)
	return s
}

// bCommits: B's INSERT creates raw's part and its pushes fail; B stops before it sends again.
func (c *contest) bCommits() {
	c.f.mu.Lock()
	c.f.dropMV = func(InsertRequest) bool { c.f.dropMV = nil; return true }
	c.f.mu.Unlock()
	go func() { _, err := writeSpans(c.b, 1, contestB); c.bDone <- err }()
	select {
	case <-c.bHeld.reached:
	case <-time.After(handoffStuck):
		c.t.Error("B never came to its re-send")
	}
}

// finish: A's claim, then B goes on; both end.
func (c *contest) finish() {
	c.t.Helper()
	if _, err := writeSpans(c.a, 1, contestA); err != nil {
		c.t.Fatal("A:", err)
	}
	c.bHeld.resume()
	select {
	case err := <-c.bDone:
		if err != nil {
			c.t.Fatal("B:", err)
		}
	case <-time.After(handoffStuck):
		c.t.Fatal("B is stuck")
	}
	c.checkExactlyOnce(c.t, []span{contestA})
}

// rollupsAre: every rollup counts each of the rows want times.
func (c *contest) rollupsAre(sp span, want int) {
	c.t.Helper()
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	for j := range c.f.rollup {
		var bad []int64
		for o := sp.from; o <= sp.to; o++ {
			if c.f.rollup[j][identity{0, o, t0}] != want {
				bad = append(bad, o)
			}
		}
		if len(bad) > 0 {
			c.t.Errorf("rollup %d does not count rows %s %d time(s)", j+1, offsetRanges(bad), want)
		}
	}
}

// contested: how often A's rows went out under the token of unit 1.
func (c *contest) contested() (n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.aSent {
		if r.Token == ceToken(0) && len(r.Rows) == int(contestA.to+1) {
			n++
		}
	}
	return n
}

func (c *contest) lines(sub string) []string {
	return slices.DeleteFunc(slices.Clone(c.lc.recs), func(l string) bool { return !strings.Contains(l, sub) })
}

// The gate's case: A's first attempt had no effect. A must not send its rows again once B's own the unit.
func TestRetryIsNotSentForAUnitOfAnotherWriter(t *testing.T) {
	c := newContest(t)
	c.ga.onInsert = func(n int) error {
		if n == 1 {
			c.bCommits()
			return errConn
		}
		return nil
	}
	c.finish()
	c.rollupsAre(contestA, 1)
	if n := c.contested(); n != 0 { // the failed attempt never reached the backend
		t.Errorf("A's rows reached ClickHouse %d time(s) under the token of B's unit", n)
	}
	if n := c.ma.rollupsUnver.Load() + c.mb.rollupsUnver.Load(); n != 0 {
		t.Errorf("%d rollups counted as unverified: %q", n, c.lines("verify_rollups="))
	}
}

// aFirst: A's first attempt is do instead of the INSERT; the next ones go through.
func (c *contest) aFirst(do func(ctx context.Context, r InsertRequest) error) {
	rec, first := c.ga.Backend, true
	c.ga.Backend = &insertHook{c.f, func(ctx context.Context, r InsertRequest) error {
		if first {
			first = false
			return do(ctx, r)
		}
		return rec.Insert(ctx, r)
	}}
}

// lostReply: the INSERT runs, its reply does not arrive.
func (c *contest) lostReply(ctx context.Context, r InsertRequest) error {
	if err := c.f.Insert(ctx, r); err != nil {
		return err
	}
	return errConn
}

// An attempt of A's came after B's raw commit and before B's pushes, and its reply was lost: the rollups have A's rows
// already. A must not send them again, and the difference has to be counted, also if no row of B's part is in A's claim.
func TestLostUnitIsCountedIfAnAttemptReachedARollup(t *testing.T) {
	for _, disjoint := range []bool{false, true} {
		c := newContest(t)
		c.aFirst(func(ctx context.Context, r InsertRequest) error { c.bCommits(); return c.lostReply(ctx, r) })
		if disjoint {
			if _, err := writeSpans(c.a, 1, span{10, 27}); err != nil {
				t.Fatal(err)
			}
		} else if _, err := writeSpans(c.a, 1, contestA); err != nil {
			t.Fatal(err)
		}
		c.clock.Add(time.Minute)
		c.a.checkOwn(context.Background())
		if n := c.contested(); n != 0 {
			t.Errorf("disjoint %v: sent again %d time(s)", disjoint, n)
		}
		if n := c.ma.healCount(HealOtherInsert); n != 1 || c.ma.rollupsUnver.Load() != 1 {
			t.Errorf("disjoint %v: other_insert %d, unverified %d, want 1 and 1: %q", disjoint, n, c.ma.rollupsUnver.Load(), c.lines(""))
		}
		c.bHeld.resume()
		<-c.bDone
	}
}

// The attempts of a lost INSERT never came to a server: no log has them. That is no reason to call the rollups unchecked.
func TestLostUnitWithoutALoggedAttemptIsSettled(t *testing.T) {
	c := newContest(t)
	c.aFirst(func(context.Context, InsertRequest) error { c.bCommits(); return errConn })
	c.finish()
	for range 30 {
		c.clock.Add(time.Minute)
		c.a.checkOwn(context.Background())
	}
	if c.ma.unchecked != 0 || c.ma.rollupsUnver.Load() != 0 || len(c.a.own.pending) != 0 {
		t.Errorf("unchecked %d, unverified %d, pending %d; want none: %q", c.ma.unchecked, c.ma.rollupsUnver.Load(), len(c.a.own.pending), c.lines(""))
	}
}

// What must be sent again as before: the unit holds the claim's own rows (the re-send fills the rollups), or nothing.
func TestRetryIsSentForItsOwnUnitOrAFreeOne(t *testing.T) {
	for name, first := range map[string]func(c *contest) func(context.Context, InsertRequest) error{
		"same rows, pushes lost": func(c *contest) func(context.Context, InsertRequest) error {
			return func(ctx context.Context, r InsertRequest) error { r.dropMV = true; return c.f.Insert(ctx, r) }
		},
		"same rows, reply lost": func(c *contest) func(context.Context, InsertRequest) error { return c.lostReply },
		"same rows, on a silent replica only": func(c *contest) func(context.Context, InsertRequest) error {
			return func(ctx context.Context, r InsertRequest) error {
				c.onOneReplica(5 * time.Minute)
				r.dropMV = true
				return c.f.Insert(ctx, r)
			}
		},
		"unit absent": func(c *contest) func(context.Context, InsertRequest) error {
			return func(context.Context, InsertRequest) error { return errConn }
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newContest(t)
			if name == "unit absent" { // and a claim whose INSERT does not fail asks nothing
				if _, err := writeSpans(c.b, 1, span{100, 110}); err != nil || c.f.unitCalls != 0 {
					t.Fatalf("%d questions without a failure (%v)", c.f.unitCalls, err)
				}
				c = newContest(t)
			}
			c.aFirst(first(c))
			if _, err := writeSpans(c.a, 1, contestA); err != nil {
				t.Fatal(err)
			}
			c.checkExactlyOnce(t, []span{contestA})
			c.rollupsAre(contestA, 1)
			if n := c.contested(); n != 1 || c.f.unitCalls != 1 {
				t.Errorf("sent again %d time(s) after %d question(s), want 1 and 1", n, c.f.unitCalls)
			}
			if n := c.ma.rollupsUnver.Load(); n != 0 {
				t.Errorf("%d unverified: %q", n, c.lines("verify_rollups="))
			}
		})
	}
}

// onOneReplica: the next INSERT commits on ch-1-1, which is down from then on for d before the other one has the part.
func (c *contest) onOneReplica(d time.Duration) {
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	c.f.script = func(InsertRequest) *scripted {
		c.f.script = nil
		return &scripted{replica: "ch-1-1", lag: d + time.Minute}
	}
	c.f.afterInsert = func(InsertRequest) {
		c.f.afterInsert = nil
		c.f.down["ch-1-1"] = c.clock.Now().Add(d)
	}
}

func TestOwnerCheckWithASilentReplica(t *testing.T) {
	t.Run("the other one shows B's rows", func(t *testing.T) {
		c := newContest(t)
		c.aFirst(func(context.Context, InsertRequest) error {
			c.bCommits()
			c.f.mu.Lock()
			c.f.down["ch-1-2"] = c.clock.Now().Add(5 * time.Minute)
			c.f.mu.Unlock()
			return errConn
		})
		c.finish()
		c.rollupsAre(contestA, 1)
		if n := c.contested(); n != 0 {
			t.Errorf("sent again %d time(s)", n)
		}
	})
	// Not known, and sent again (owner_check.go says why): raw is exact, the rollups are not, and that is counted.
	t.Run("only the silent one has B's rows", func(t *testing.T) {
		c := newContest(t)
		c.aFirst(func(context.Context, InsertRequest) error {
			c.onOneReplica(5 * time.Minute)
			c.bCommits()
			return errConn
		})
		c.finish()
		c.clock.Add(time.Minute)
		c.a.checkOwn(context.Background())
		c.rollupsAre(contestB, 1)
		c.rollupsAre(span{contestB.to + 1, contestA.to}, 2)
		if n := c.contested(); n != 1 || c.ma.healCount(HealOtherInsert) != 1 {
			t.Errorf("sent again %d time(s), other_insert %d, want 1 and 1", n, c.ma.healCount(HealOtherInsert))
		}
	})
}

// The question fails: nothing is sent until it is answered, and then the answer counts.
func TestOwnerCheckThatFailsIsAskedAgain(t *testing.T) {
	for _, owned := range []bool{true, false} {
		c := newContest(t)
		c.aFirst(func(context.Context, InsertRequest) error {
			if owned {
				c.bCommits()
			}
			return errConn
		})
		fails := 0
		c.f.unitHook = func(q UnitQuery) error {
			if len(q.Offsets) == int(contestB.to+1) {
				return nil // B's own question
			}
			if n := c.contested(); n != 0 {
				t.Errorf("owned %v: sent %d time(s) without an answer", owned, n)
			}
			if fails++; fails <= 3 {
				return errConn
			}
			return nil
		}
		if owned {
			c.finish()
		} else if _, err := writeSpans(c.a, 1, contestA); err != nil {
			t.Fatal(err)
		}
		c.checkExactlyOnce(t, []span{contestA})
		c.rollupsAre(contestA, 1)
		want := 1
		if owned {
			want = 0
		}
		if n := c.contested(); n != want || fails != 4 {
			t.Errorf("owned %v: sent again %d time(s) after %d questions, want %d and 4", owned, n, fails, want)
		}
	}
}

// It is never answered: the retries end after identical_retry_timeout, as for an INSERT that keeps failing. Raw is exact.
func TestOwnerCheckThatNeverAnswers(t *testing.T) {
	for _, owned := range []bool{true, false} {
		c := newContest(t)
		c.aFirst(func(context.Context, InsertRequest) error {
			if owned {
				c.bCommits()
			}
			return errConn
		})
		c.f.unitHook = func(q UnitQuery) error {
			if len(q.Offsets) == int(contestB.to+1) {
				return nil // B's own question
			}
			return errConn
		}
		start := c.clock.Now()
		if owned {
			c.finish()
		} else {
			if _, err := writeSpans(c.a, 1, contestA); err != nil {
				t.Fatal(err)
			}
			if took := c.clock.Now().Sub(start); took < 10*time.Minute || took > 12*time.Minute {
				t.Errorf("the claim took %s, want about 10 min", took)
			}
		}
		c.checkExactlyOnce(t, []span{contestA})
		c.rollupsAre(contestA, 1)
		if n := c.contested(); owned && n != 0 {
			t.Errorf("sent %d time(s) under the token of B's unit", n)
		}
	}
}

// Two units in a row go to another writer with rows that are not in the claim, and no attempt came to a server: the logs
// can never say what the attempts did. The claim goes on.
func TestTwoLostUnitsInARowDoNotHoldTheClaim(t *testing.T) {
	c := newContest(t)
	other := func(unit int, sp span) {
		blk := testBlock(0, 1, sp.from, sp.to, t0)
		r := InsertRequest{Token: ceToken(unit - 1), Unit: uint32(unit), Day: ceDay}
		for i := range blk.Rows {
			r.Rows = append(r.Rows, &blk.Rows[i])
		}
		r.QueryID = QueryID{Process: "bb", Seq: uint64(unit), Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
		if err := c.f.Insert(context.Background(), r); err != nil {
			t.Error(err)
		}
	}
	c.ga.onInsert = func(n int) error {
		if n <= 3 {
			other(n, span{int64(100 * n), int64(100*n + 5)})
			return errConn
		}
		return nil
	}
	start := c.clock.Now()
	if _, err := writeSpans(c.a, 1, contestA); err != nil {
		t.Fatal(err)
	}
	if took := c.clock.Now().Sub(start); took > 5*time.Minute { // twice the time until the logs would have the attempts
		t.Errorf("the claim took %s", took)
	}
	c.checkExactlyOnce(t, []span{contestA})
	c.rollupsAre(contestA, 1)
	if n := c.ma.claimsLost.Load(); n != 3 {
		t.Errorf("%d claims lost, want 3", n)
	}
}

// Rows whose JSON names other offsets than their metadata look like another writer's. With every reply lost, each round
// would store a copy more: the claim has to stop and say so, as it does when the INSERTs return OK.
func TestMislabelledRowsWithLostRepliesHold(t *testing.T) {
	for _, lag := range []time.Duration{0, 25 * time.Second} { // until the server logs have an INSERT
		g := newGenEnv(t)
		g.f.mislabel = func(r *Row) (int32, int64, int64) { return r.Partition, r.Offset + 1000000, r.Time }
		be := &lateLogs{Backend: g.f, clock: g.clock, lag: lag}
		s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1}, be)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		g.start(s, 1, span{0, 9}).holds(time.Hour, ReasonIdentity)
		g.f.mu.Lock()
		if n := len(g.f.parts); n != 2 {
			t.Errorf("logs after %s: %d copies stored, want 2", lag, n)
		}
		g.f.mu.Unlock()
	}
}

// lateLogs: every INSERT is stored and its reply lost; the logs do not know it until lag after the last one.
type lateLogs struct {
	Backend
	clock *vclock
	lag   time.Duration
	mu    sync.Mutex
	last  time.Time
}

func (b *lateLogs) Insert(ctx context.Context, r InsertRequest) error {
	err := b.Backend.Insert(ctx, r)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.last = b.clock.Now(); err != nil {
		return err
	}
	return errConn
}

func (b *lateLogs) InsertCreated(ctx context.Context, day, shard int, qids []string) (bool, bool, error) {
	b.mu.Lock()
	early := b.clock.Now().Before(b.last.Add(b.lag))
	b.mu.Unlock()
	if early {
		return false, false, nil
	}
	return b.Backend.InsertCreated(ctx, day, shard, qids)
}

// The heal's retries: the rows of the part are the request's own, so they go on; if the unit holds other rows by then the
// heal ends and is counted.
func TestHealRetryAsksForTheOwner(t *testing.T) {
	for _, other := range []bool{false, true} {
		c := newContest(t)
		// B stored rows 0..4 and is gone, its pushes with it
		c.f.dropMV = func(InsertRequest) bool { c.b.Close(); return true }
		if _, err := writeSpans(c.b, 1, contestB); err == nil {
			t.Fatal("B should have been stopped")
		}
		c.f.dropMV = nil
		c.aFirst(func(context.Context, InsertRequest) error { return errConn }) // the heal's first attempt
		if other {
			c.ga.Backend = &otherOwner{c.ga.Backend}
		}
		if _, err := writeSpans(c.a, 1, contestB); err != nil {
			t.Fatal(err)
		}
		c.checkExactlyOnce(t, []span{contestB})
		sent, healed, failed := 1, 1, 0
		if other {
			sent, healed, failed = 0, 0, 1
		}
		c.mu.Lock()
		n := len(c.aSent)
		c.mu.Unlock()
		if n != sent || c.ma.healCount(HealOK) != healed || c.ma.healCount(HealFailed) != failed || int(c.ma.rollupsUnver.Load()) != failed {
			t.Errorf("other %v: sent again %d, healed %d, insert_failed %d, unverified %d; want %d, %d, %d, %d", other, n, c.ma.healCount(HealOK), c.ma.healCount(HealFailed), c.ma.rollupsUnver.Load(), sent, healed, failed, failed)
		}
		c.rollupsAre(contestB, healed)
	}
}

// otherOwner: every unit asked about holds one row more.
type otherOwner struct{ Backend }

func (b *otherOwner) UnitRows(ctx context.Context, q UnitQuery) ([]UnitHolder, []string, error) {
	hs, ans, err := b.Backend.UnitRows(ctx, q)
	for i := range hs {
		hs[i].Rows++
	}
	return hs, ans, err
}

// The operator raises the generation between two attempts. The INSERT keeps its generation, and the check asks for that
// one: B's rows under it stop the re-send; without them it is sent again as before.
func TestOwnerCheckAcrossARaise(t *testing.T) {
	for _, owned := range []bool{true, false} {
		c := newContest(t)
		c.aFirst(func(context.Context, InsertRequest) error {
			if owned {
				c.bCommits()
			}
			c.f.raise(15*time.Minute, 0)
			return errConn
		})
		start := c.clock.Now()
		if owned {
			c.finish()
			if took := c.clock.Now().Sub(start); took < 15*time.Minute {
				t.Errorf("the rest was stored after %s, before the new generation may be used", took)
			}
		} else if _, err := writeSpans(c.a, 1, contestA); err != nil {
			t.Fatal(err)
		}
		c.checkExactlyOnce(t, []span{contestA})
		c.rollupsAre(span{contestB.to + 1, contestA.to}, 1)
		want := 1
		if owned {
			want = 0
		}
		if n := c.contested(); n != want {
			t.Errorf("owned %v: sent again %d time(s) under generation 0, want %d", owned, n, want)
		}
	}
}

// unitScript answers both queries of the check.
type unitScript struct {
	Backend
	holders  []UnitHolder
	answered []string
	states   []PartState
}

func (b *unitScript) UnitRows(context.Context, UnitQuery) ([]UnitHolder, []string, error) {
	return b.holders, b.answered, nil
}

func (b *unitScript) PartStates(context.Context, int, int, []string) ([]PartState, []string, error) {
	return b.states, b.answered, nil
}

func TestUnitLost(t *testing.T) {
	const r1, r2, else1 = "ch-1-1", "ch-1-2", "ch-2-1"
	both := []string{r1, r2, else1}
	h := func(part, rep string, rows, asked int) UnitHolder { return UnitHolder{part, rep, rows, asked} }
	for name, c := range map[string]struct { // the request has 3 rows
		holders   []UnitHolder
		answered  []string
		states    []PartState
		lost, err bool
	}{
		"absent":                                    {nil, both, nil, false, false},
		"absent, one replica silent":                {nil, []string{r1}, nil, false, false},
		"the shard is silent":                       {nil, []string{else1}, nil, false, true},
		"same rows":                                 {[]UnitHolder{h("p", r1, 3, 3), h("p", r2, 3, 3)}, both, nil, false, false},
		"fewer rows":                                {[]UnitHolder{h("p", r1, 2, 2), h("p", r2, 2, 2)}, both, nil, true, false},
		"more rows":                                 {[]UnitHolder{h("p", r1, 4, 3), h("p", r2, 4, 3)}, both, nil, true, false},
		"as many, others":                           {[]UnitHolder{h("p", r1, 3, 1), h("p", r2, 3, 1)}, both, nil, true, false},
		"on one replica, in Keeper":                 {[]UnitHolder{h("p", r1, 2, 2)}, both, []PartState{{Part: "p", Replica: r1, InKeeper: true}}, true, false},
		"on one replica, not in Keeper":             {[]UnitHolder{h("p", r1, 2, 2)}, both, []PartState{{Part: "p", Replica: r1}}, false, false},
		"on one replica, gone since":                {[]UnitHolder{h("p", r1, 2, 2)}, both, nil, false, true},
		"two uncommitted parts of one INSERT":       {[]UnitHolder{h("p", r1, 2, 2), h("q", r2, 2, 2)}, both, []PartState{{Part: "p", Replica: r1}, {Part: "q", Replica: r2}}, false, false},
		"one merged on one replica only, in Keeper": {[]UnitHolder{h("p", r1, 2, 2), h("m", r2, 2, 2)}, both, []PartState{{Part: "m", Replica: r2, InKeeper: true}}, true, false},
		"another shard's unit of that number":       {[]UnitHolder{h("p", else1, 2, 2)}, both, nil, false, false},
		"that, and Keeper lists the name elsewhere": {[]UnitHolder{h("p", r1, 2, 2)}, both, []PartState{{Part: "p", Replica: r1}, {Part: "p", Replica: r2, InKeeper: true}}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			clock := newVClock()
			s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1}, &unitScript{Backend: newFake(clock, 1, 2, faultCfg{}), holders: c.holders, answered: c.answered, states: c.states})
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			lost, err := s.unitLost(context.Background(), claimInfo{day: ceDay}, InsertRequest{Unit: 1, Rows: []*Row{{Offset: 7}, {Offset: 5}, {Offset: 6}}})
			if lost != c.lost || (err != nil) != c.err {
				t.Errorf("lost %v, err %v; want %v, error %v", lost, err, c.lost, c.err)
			}
		})
	}
}
