package sink

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Rules R1-R6 (units.go, history.go, loop.go): an index is never used again, an operator who deleted rows
// raises the generation, and everything else that hides a used index holds. Each rule's test also runs the
// broken variant without it and expects the damage, so that the scenario is known to reach the rule.

// genCH adds to the fake what it does not model yet: generations (sanzu.sink_generation per replica; a stored
// part's generation is read off its token) and the INSERT log with finished and failed INSERTs.
type genCH struct {
	*fakeCH
	gmu    sync.Mutex
	gens   map[string]ReplicaGen // by replica; none: generation 0
	log    []logRow
	logAt  string // the INSERT log row is written on this host instead of the shard's first replica
	failed bool   // FinishedUnits also returns INSERTs that failed (no QueryFinish filter)
	logErr error  // FinishedUnits fails
	reads  []FinishedQuery
	cost   func(q FinishedQuery) time.Duration // how long a read takes

	beforeInsert func(req InsertRequest)
	afterDetail  func()
	hideStates   atomic.Bool // PartStates finds no part, with every replica answering
	hideDetail   int         // so many detail queries find nothing, with every replica answering
	hideUnit     uint32      // one detail query misses the part of this unit (Unit: the index + 1), and no other
}

type logRow struct {
	at      time.Time
	ct      claimToken
	replica string
	ok      bool
}

// genOfPart: the generation of the part with this name on a shard that one of the replicas belongs to. The name alone
// is not enough: part names repeat across shards.
func (g *genCH) genOfPart(name string, replicas ...string) uint32 {
	for _, p := range g.parts {
		if g.partName(p) == name && slices.ContainsFunc(replicas, func(r string) bool { return slices.Contains(g.reps[p.shard], r) }) {
			ct, _ := parseClaimToken(p.token)
			return ct.gen
		}
	}
	return 0
}

func (g *genCH) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	res, err := g.fakeCH.Lookup(ctx, q)
	g.mu.Lock()
	for i := range res.Units {
		res.Units[i].Gen = g.genOfPart(res.Units[i].Part, res.Units[i].Replica)
	}
	g.mu.Unlock()
	g.gmu.Lock()
	defer g.gmu.Unlock()
	for _, r := range res.Answered {
		rg := g.gens[r]
		rg.Replica, rg.Now = r, g.clock.Now()
		res.Gens = append(res.Gens, rg)
	}
	return res, err
}

func (g *genCH) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	all, ans, err := g.fakeCH.Detail(ctx, q)
	var parts []PartHit // like the real query: only rows received within the claim's time range
	for _, ph := range all {
		if len(q.Times) == 0 || ph.Time >= slices.Min(q.Times) && ph.Time <= slices.Max(q.Times) {
			parts = append(parts, ph)
		}
	}
	if g.hideDetail > 0 {
		g.hideDetail--
		parts = nil
	}
	if u := g.hideUnit; u > 0 {
		g.hideUnit = 0
		parts = slices.DeleteFunc(parts, func(ph PartHit) bool { return ph.Unit == u })
	}
	if g.afterDetail != nil {
		g.afterDetail()
	}
	return parts, ans, err
}

func (g *genCH) PartStates(ctx context.Context, day, shard int, names []string) ([]PartState, []string, error) {
	states, ans, err := g.fakeCH.PartStates(ctx, day, shard, names)
	if g.hideStates.Load() {
		states = nil
	}
	return states, ans, err
}

func (g *genCH) PartRows(ctx context.Context, day int, p int32, block int64, replicas []string) ([]RawRow, []string, error) {
	rows, ans, err := g.fakeCH.PartRows(ctx, day, p, block, replicas)
	g.mu.Lock()
	defer g.mu.Unlock()
	for i := range rows {
		rows[i].Gen = g.genOfPart(fmt.Sprintf("p%d", block), replicas...)
	}
	return rows, ans, err
}

func (g *genCH) Insert(ctx context.Context, req InsertRequest) error {
	if g.beforeInsert != nil {
		g.beforeInsert(req)
	}
	err := g.fakeCH.Insert(ctx, req)
	if ct, ok := parseClaimToken(req.Token); ok {
		g.gmu.Lock()
		host := g.reps[req.Shard][0]
		if g.logAt != "" {
			host = g.logAt
		}
		g.log = append(g.log, logRow{g.clock.Now(), ct, host, err == nil})
		g.gmu.Unlock()
	}
	return err
}

func (g *genCH) FinishedUnits(ctx context.Context, q FinishedQuery) ([]FinishedUnit, []string, error) {
	if g.cost != nil {
		g.clock.Add(g.cost(q))
	}
	g.gmu.Lock()
	defer g.gmu.Unlock()
	g.reads = append(g.reads, q)
	if g.logErr != nil {
		return nil, nil, g.logErr
	}
	var silent []string
	down := map[string]bool{}
	g.mu.Lock()
	for _, r := range g.allReplicas() {
		down[r] = g.isDown(r)
		if down[r] && slices.Contains(q.Replicas, r) {
			silent = append(silent, r)
		}
	}
	g.mu.Unlock()
	var out []FinishedUnit
	for _, l := range g.log {
		if !down[l.replica] && l.ct.shard == q.Shard+1 && l.ct.shards == q.Shards && !l.at.Before(q.Since) && l.at.Before(q.Until) {
			u := FinishedUnit{Day: l.ct.day, Partition: l.ct.partition, Gen: l.ct.gen, Index: -1, Lowest: l.ct.n}
			if l.ok || g.failed {
				u.Index = l.ct.n
			}
			out = append(out, u)
		}
	}
	return out, silent, nil
}

type genEnv struct {
	*handoffEnv
	t  *testing.T
	ch *genCH
}

func newGenEnv(t *testing.T) *genEnv {
	e := newHandoffEnv()
	e.clock.ns.Store(time.Unix(t0, 0).Add(time.Hour).UnixNano()) // the rows were received an hour ago
	dumpOnFailure(t, e)
	return &genEnv{e, t, &genCH{fakeCH: e.f, gens: map[string]ReplicaGen{}}}
}

func (g *genEnv) sink(v Variant, opts ...func(*Config)) (*Sink, *countMetrics) {
	g.t.Helper()
	m := &countMetrics{}
	cfg := Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Metrics: m, Variant: v}
	for _, o := range opts {
		o(&cfg)
	}
	s := New(cfg, g.ch)
	if err := s.Start(context.Background()); err != nil {
		g.t.Fatal(err)
	}
	g.t.Cleanup(s.Close)
	return s, m
}

func (g *genEnv) write(s *Sink, seq uint64, sp ...span) {
	g.t.Helper()
	if failed, err := writeSpans(s, seq, sp...); err != nil || len(failed) > 0 {
		g.t.Fatalf("err %v, failures %v", err, failed)
	}
}

// raise is the operator's raise_generation.sh: usable after wait, shown by the given replicas (none: all).
func (g *genEnv) raise(wait time.Duration, replicas ...string) uint32 {
	now := g.clock.Now()
	return g.raiseTo(uint32(now.Unix()), now.Add(wait), replicas...)
}

// raiseTo: the given replicas (none: all) show generation gen, usable from usable.
func (g *genEnv) raiseTo(gen uint32, usable time.Time, replicas ...string) uint32 {
	if len(replicas) == 0 {
		replicas = g.f.allReplicas()
	}
	g.ch.gmu.Lock()
	defer g.ch.gmu.Unlock()
	for _, r := range replicas {
		g.ch.gens[r] = ReplicaGen{Gen: gen, UsableFrom: usable}
	}
	return gen
}

func (g *genEnv) insertCalls() int {
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	return g.f.insertCalls
}

// rollupIs: the rollup counts each row of [lo..hi] want times.
func (g *genEnv) rollupIs(lo, hi int64, want int) {
	g.t.Helper()
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	for o := lo; o <= hi; o++ {
		if n := g.f.rollup[0][identity{0, o, t0}]; n != want {
			g.t.Errorf("the rollup counts row %d %d times, want %d", o, n, want)
		}
	}
}

// claim is a Write running in the background: on the virtual clock a claim that holds goes round its loop.
type claimRun struct {
	g    *genEnv
	s    *Sink
	done chan error
}

func (g *genEnv) start(s *Sink, seq uint64, sp ...span) *claimRun {
	c := &claimRun{g, s, make(chan error, 1)}
	go func() {
		failed, err := writeSpans(s, seq, sp...)
		if err == nil && len(failed) > 0 {
			err = fmt.Errorf("failures %v", failed)
		}
		c.done <- err
	}()
	g.t.Cleanup(s.Close)
	return c
}

// holds: the claim makes no progress for d (virtual) and then shows reason.
func (c *claimRun) holds(d time.Duration, reason string) {
	t := c.g.t
	t.Helper()
	deadline := time.Now().Add(handoffStuck)
	// another claim that holds moves the same clock: d starts when this one has begun to hold
	for c.reason() == "" && len(c.done) == 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Microsecond)
	}
	end := c.g.clock.Now().Add(d)
	for c.g.clock.Now().Before(end) {
		select {
		case err := <-c.done:
			t.Fatalf("the claim ended (err %v), want a hold (%s)", err, reason)
		case <-time.After(time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("the virtual clock stands still")
		}
	}
	for c.reason() != reason { // a look between two rounds of the claim's loop may find it not blocked
		if len(c.done) > 0 || time.Now().After(deadline) {
			t.Fatalf("blocked for %q, want %q", c.reason(), reason)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

// reason: why partition 0 is held now ("": it is not).
func (c *claimRun) reason() string {
	c.s.bmu.Lock()
	defer c.s.bmu.Unlock()
	return c.s.blocked[0].reason
}

func (c *claimRun) ends() {
	c.g.t.Helper()
	select {
	case err := <-c.done:
		if err != nil {
			c.g.t.Fatal(err)
		}
	case <-time.After(handoffStuck):
		c.g.t.Fatal("the claim still holds")
	}
}

// R1: an INSERT of the old generation is on its way when the operator raises. The new owner waits for
// usable_from, sees what it stored and stores nothing again. Without the wait both store the rows.
func TestR1UsableFromWaitsForOldInserts(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("broken=%v", broken), func(t *testing.T) {
			g := newGenEnv(t)
			p := newPause(t)
			g.ch.beforeInsert = func(req InsertRequest) {
				if strings.Contains(req.Token, ":g0:") {
					p.stop()
				}
			}
			old, _ := g.sink(Variant{})
			a := g.start(old, 1, span{0, 9})
			<-p.reached
			g.raise(15 * time.Minute)
			// The old INSERT arrives 5 minutes into the wait. The waiting claim's own Sleep lets it in: the claim moves
			// the virtual clock, and would be past usable_from before another goroutine has looked.
			raised := g.clock.Now()
			var looked atomic.Bool
			var waiting atomic.Pointer[Sink]
			w, _ := g.sink(Variant{NoUsableWait: broken}, func(c *Config) {
				c.Sleep = func(ctx context.Context, d time.Duration) error {
					if !broken && g.clock.Now().Sub(raised) >= 5*time.Minute && looked.CompareAndSwap(false, true) {
						w := waiting.Load()
						w.bmu.Lock()
						reason := w.blocked[0].reason
						w.bmu.Unlock()
						if n := g.insertCalls(); n != 0 || reason != ReasonGeneration {
							t.Errorf("after 5 minutes: %d INSERTs, blocked for %q, want none and %q", n, reason, ReasonGeneration)
						}
						p.resume()
						select {
						case err := <-a.done:
							a.done <- err // for a.ends
						case <-time.After(handoffStuck):
							t.Error("the old INSERT does not end")
						}
					}
					return g.clock.Sleep(ctx, d)
				}
			})
			waiting.Store(w)
			if broken {
				g.write(w, 1, span{0, 9})
				p.resume()
				a.ends()
				if n := g.f.rawCount("ch-1-1")[identity{0, 5, t0}]; n != 2 {
					t.Fatalf("row 5 stored %d times without the wait: the scenario does not reach the rule", n)
				}
				return
			}
			b := g.start(w, 1, span{0, 9})
			b.ends()
			if !looked.Load() {
				t.Fatal("the claim never waited 5 minutes")
			}
			a.ends()
			g.checkExactlyOnce(t, []span{{0, 9}})
			g.rollupIs(0, 9, 1)
		})
	}
}

// R1: the highest generation any replica shows counts; a lookup that shows less than one seen before (its
// replica went silent) holds; and so does a stored unit of a generation no replica shows yet.
func TestR1HighestGeneration(t *testing.T) {
	g := newGenEnv(t)
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	gen := g.raise(0, "ch-1-2") // ch-1-1 still shows 0
	g.write(w, 2, span{10, 19})
	if last := g.ch.log[len(g.ch.log)-1].ct; last.gen != gen || last.n != 0 {
		t.Fatalf("sent under generation %d index %d, want %d and 0", last.gen, last.n, gen)
	}
	setDown(g.handoffEnv, "ch-1-2", 1000*time.Hour) // both claims move the clock: the test ends the outage
	c := g.start(w, 3, span{20, 29})
	c.holds(30*time.Minute, ReasonGeneration)
	// a new process knows only what it reads: the unit of the newer generation is on ch-1-1 too
	w2, _ := g.sink(Variant{})
	c2 := g.start(w2, 1, span{20, 29})
	c2.holds(10*time.Minute, ReasonVisibility)
	setDown(g.handoffEnv, "ch-1-2", 0)
	c.ends()
	c2.ends()
	g.checkExactlyOnce(t, []span{{0, 29}})
}

// R2: no replica of a shard answers: unknown, not empty. The records of the stored rows have expired, so
// nothing but the hold keeps the replay from storing them again once the shard is back.
func TestR2WholeShardSilent(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("broken=%v", broken), func(t *testing.T) {
			clock := newVClock()
			e := &handoffEnv{clock: clock, f: newFakeR(clock, 1, 2, 2, faultCfg{rollups: 1})}
			g := &genEnv{e, t, &genCH{fakeCH: e.f, gens: map[string]ReplicaGen{}}}
			w, _ := g.sink(Variant{})
			g.write(w, 1, span{0, 19})
			clock.Add(2 * time.Hour)
			g.f.expireKeeper()
			for _, r := range g.f.reps[1] {
				setDown(e, r, 5*time.Minute)
			}
			// NoHighWater: the INSERT history would hold it too once the shard is back
			w2, _ := g.sink(Variant{SilentIsEmpty: broken, NoHighWater: broken})
			g.write(w2, 1, span{0, 19})
			g.f.settle()
			dup := 0
			for _, r := range []string{"ch-1-1", "ch-2-1"} {
				for _, n := range g.f.rawCount(r) {
					if n > 1 {
						dup++
					}
				}
			}
			if broken == (dup == 0) {
				t.Fatalf("%d rows stored twice", dup)
			}
		})
	}
}

// R3 and R4: an operator deletes units and does not raise the generation. Their records go from each table
// on its own (here 65 min later: raw has dropped them, the rollup not yet), so an INSERT under a used index
// is stored by one table and dropped by the other. The claim holds, before any INSERT, until the raise; then
// every table counts the rows once. Without the rule the rollup is short.
func TestDeletedUnitsHoldUntilTheRaise(t *testing.T) {
	for _, tc := range []struct {
		name    string
		del     span
		logLost bool // query_log has lost the INSERTs: only the hole shows
		broken  Variant
	}{
		{"R4 the last unit", span{20, 29}, false, Variant{NoHighWater: true}},
		{"R4 the whole cell", span{0, 29}, false, Variant{NoHighWater: true}},
		{"R3 a middle unit, log lost", span{10, 19}, true, Variant{SmallestUnused: true}},
		{"R3 the first unit, log lost", span{0, 9}, true, Variant{SmallestUnused: true}},
	} {
		for _, broken := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/broken=%v", tc.name, broken), func(t *testing.T) {
				g := newGenEnv(t)
				g.f.winSec, g.f.evictLag = time.Hour, []time.Duration{0, 10 * time.Minute}
				w, _ := g.sink(Variant{})
				g.write(w, 1, span{0, 9}, span{10, 19}, span{20, 29})
				w.Close()
				g.f.deleteRows(0, tc.del.from, tc.del.to)
				g.clock.Add(65 * time.Minute)
				if tc.logLost {
					g.ch.log = nil
				}
				before := g.insertCalls()
				v := Variant{}
				if broken {
					v = tc.broken
				}
				w2, _ := g.sink(v)
				if broken {
					g.write(w2, 1, tc.del)
					g.rollupIs(tc.del.from, tc.del.from, 0)
					return
				}
				c := g.start(w2, 1, tc.del)
				c.holds(3*time.Hour, ReasonUnitMissing)
				if n := g.insertCalls() - before; n != 0 {
					t.Fatalf("%d INSERTs while a used unit is missing", n)
				}
				g.raise(0)
				c.ends()
				g.checkExactlyOnce(t, []span{{0, 29}})
				g.rollupIs(0, 29, 1)
			})
		}
	}
}

// R4: an INSERT that failed may have used no index. Counting it would hold the cell for ever.
func TestR4FailedInsertsDoNotCount(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("broken=%v", broken), func(t *testing.T) {
			g := newGenEnv(t)
			g.ch.failed = broken
			g.f.markBad(0, 9)
			w, _ := g.sink(Variant{})
			if failed, err := writeSpans(w, 1, span{0, 9}); err != nil || len(failed) != 1 {
				t.Fatalf("failures %v, err %v", failed, err)
			}
			g.clock.Add(2 * historyTTL)
			c := g.start(w, 2, span{10, 19})
			if broken {
				c.holds(2*time.Hour, ReasonUnitMissing)
				return
			}
			c.ends()
			g.checkExactlyOnce(t, []span{{0, 19}}, 9)
		})
	}
}

// R4 (a): this process's own OK counts before the INSERT log has it.
func TestR4OwnOKCounts(t *testing.T) {
	g := newGenEnv(t)
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	g.ch.log = nil
	g.f.deleteRows(0, 0, 9)
	c := g.start(w, 2, span{10, 19})
	c.holds(time.Hour, ReasonUnitMissing)
	g.raise(0)
	c.ends()
	g.checkExactlyOnce(t, []span{{10, 19}})
}

// R4: a replica that does not answer the INSERT log does not hold the claims (it did: every claim of the
// shard held from midnight, or from a Connect restart, until the replica was back). Its log is read when it
// answers again, and what it shows counts from then on.
func TestR4SilentReplicaIsReadLater(t *testing.T) {
	g := newGenEnv(t)
	setDown(g.handoffEnv, "ch-1-1", 30*time.Minute) // genCH logs every INSERT on ch-1-1
	start := g.clock.Now()
	g.ch.log = append(g.ch.log, logRow{start.Add(-time.Hour), claimToken{day: ceDay, shard: 1, shards: 1, units: true, n: 5}, "ch-1-1", true})
	w, m := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	if d := g.clock.Now().Sub(start); d > time.Minute {
		t.Errorf("the claim waited %s for the silent replica", d)
	}
	if m.windowRead("units_partial") == 0 {
		t.Error("the partial read was not counted")
	}
	g.clock.Add(31 * time.Minute)
	g.start(w, 2, span{10, 19}).holds(time.Hour, ReasonUnitMissing)
}

// The history goes back to the start of the claim's day in slices sized by what they cost, reads each once, and
// then reads only what is new.
func TestHistorySlices(t *testing.T) {
	g := newGenEnv(t)
	g.ch.cost = func(q FinishedQuery) time.Duration { return q.Until.Sub(q.Since) / 3600 } // 1 s per hour of log
	w, _ := g.sink(Variant{})
	start := g.clock.Now()
	g.write(w, 1, span{0, 9})
	reads := g.ch.reads
	at := start
	for i, q := range reads {
		if d := q.Until.Sub(at); d < -time.Second || d > time.Second {
			t.Errorf("slice %d ends at %s, the one before started at %s", i, q.Until, at)
		}
		at = q.Since
		if d := g.ch.cost(q); d > 2*historySlow {
			t.Errorf("a slice of %s took %s", q.Until.Sub(q.Since), d)
		}
	}
	if want := time.Unix(t0, 0).UTC().Truncate(24 * time.Hour).Add(-historyDayMargin); !at.Equal(want) {
		t.Errorf("read back to %s, want %s", at, want)
	}
	n := len(reads)
	g.write(w, 2, span{10, 19})
	if len(g.ch.reads) != n {
		t.Errorf("%d reads for a claim right after", len(g.ch.reads)-n)
	}
	g.clock.Add(historyTTL)
	g.write(w, 3, span{20, 29})
	if len(g.ch.reads) != n+1 {
		t.Fatalf("%d reads after historyTTL, want 1", len(g.ch.reads)-n)
	}
	if q := g.ch.reads[n]; !q.Since.Equal(reads[0].Until.Add(-historyOverlap)) {
		t.Errorf("the incremental read starts at %s, the first one ended at %s", q.Since, reads[0].Until)
	}
}

// A read that fails holds the claim, with the slices read before it kept; a read of new entries that fails later
// does not (what was found stays valid).
func TestHistoryReadFails(t *testing.T) {
	g := newGenEnv(t)
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	fail := func(on bool) {
		g.ch.gmu.Lock()
		defer g.ch.gmu.Unlock()
		g.ch.logErr = nil
		if on {
			g.ch.logErr = errConn
		}
	}
	fail(true)
	g.clock.Add(2 * historyTTL)
	g.write(w, 2, span{10, 19})
	w2, _ := g.sink(Variant{})
	before := g.insertCalls()
	c := g.start(w2, 1, span{20, 29})
	c.holds(2*time.Minute, ReasonUnitHistory)
	if n := g.insertCalls() - before; n != 0 {
		t.Fatalf("%d INSERTs without the history", n)
	}
	fail(false)
	c.ends()
	g.checkExactlyOnce(t, []span{{0, 29}})
}

// A day that has not started yet by this process's clock has a history too.
func TestHistoryOfADayAhead(t *testing.T) {
	g := newGenEnv(t)
	g.clock.ns.Store(time.Unix(t0, 0).Add(-14 * time.Hour).UnixNano())
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	g.f.deleteRows(0, 0, 9)
	g.clock.Add(2 * historyTTL)
	w2, _ := g.sink(Variant{})
	g.start(w2, 1, span{0, 9}).holds(time.Hour, ReasonUnitMissing)
}

// R1: a stored part of an older generation whose rollup push is missing is counted, never sent again.
func TestR1HealLeavesOlderGenerations(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("broken=%v", broken), func(t *testing.T) {
			g := newGenEnv(t)
			armed := true
			old, _ := g.sink(Variant{})
			g.f.dropMV = func(InsertRequest) bool {
				if !armed {
					return false
				}
				armed = false
				old.Close() // the process ends in the middle of its INSERT: raw has the rows, the rollup not
				return true
			}
			if _, err := writeSpans(old, 1, span{0, 9}); err == nil {
				t.Fatal("the first process should have been stopped")
			}
			g.raise(0)
			before := g.insertCalls()
			w, m := g.sink(Variant{HealOldGen: broken})
			g.write(w, 1, span{0, 9})
			resent := g.insertCalls() - before
			if broken {
				if resent != 1 {
					t.Fatalf("%d INSERTs: the scenario does not reach the heal", resent)
				}
				return
			}
			if resent != 0 || m.rollupsUnver.Load() != 1 {
				t.Errorf("%d INSERTs, %d rollups counted unverified: want 0 and 1", resent, m.rollupsUnver.Load())
			}
			g.checkExactlyOnce(t, []span{{0, 9}})
		})
	}
}

// R6: rows mode. The row's token is used and the row is gone (deleted inside the window): the claim holds, it
// does not try other tokens; the raise gives the row a token that was never used.
func TestR6RowsModeHoldsUntilTheRaise(t *testing.T) {
	g := newGenEnv(t)
	rows := func(c *Config) { c.Mode = "rows" }
	var tokens []string
	g.ch.beforeInsert = func(req InsertRequest) { tokens = append(tokens, req.Token) }
	blk := testBlock(0, 1, 5, 5, t0)
	blk.Rows[0].Token = "sanzu-dlq:x"
	write := func(s *Sink) *claimRun {
		c := &claimRun{g, s, make(chan error, 1)}
		go func() { _, err := s.Write(context.Background(), blk); c.done <- err }()
		return c
	}
	w, _ := g.sink(Variant{}, rows)
	write(w).ends()
	w.Close()
	g.f.deleteRows(0, 5, 5)
	w2, _ := g.sink(Variant{}, rows)
	c := write(w2)
	c.holds(2*time.Hour, ReasonUnitMissing)
	gen := g.raise(0)
	c.ends()
	g.checkExactlyOnce(t, []span{{5, 5}})
	g.rollupIs(5, 5, 1)
	if got, want := fmt.Sprint(tokens), fmt.Sprintf("[sanzu-dlq:x:g0 sanzu-dlq:x:g0 sanzu-dlq:x:g%d]", gen); got != want {
		t.Errorf("tokens %s, want %s", got, want)
	}
}

// A part of another writer holds rows of the claim and commits between the query that checks the rows and the
// one that counts the units: its unit counts, its rows are still in the claim. Sending would store them twice.
func TestUnitCountedAfterItsRowsWereNotConfirmed(t *testing.T) {
	g := newGenEnv(t)
	commitUnit(t, g.handoffEnv, 0, span{3, 6}, &scripted{replica: "ch-1-1", lag: time.Hour})
	p := g.f.parts[0]
	p.inKeeper = false
	g.ch.afterDetail = func() {
		g.f.mu.Lock()
		p.inKeeper = true
		g.f.mu.Unlock()
	}
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{3, 12})
	g.checkExactlyOnce(t, []span{{3, 12}})
}

// Handoffs lost twice in a row are no reason to hold: the server logs say both INSERTs were deduplicated.
func TestR5LostTwiceGoesOn(t *testing.T) {
	g := newGenEnv(t)
	other := int64(100)
	n := 0
	g.ch.beforeInsert = func(req InsertRequest) {
		if n < 2 { // another writer takes the index first, with rows of its own
			blk := testBlock(0, 1, other, other+9, t0)
			r := InsertRequest{Token: req.Token, Gen: req.Gen, Unit: req.Unit, Day: req.Day}
			for i := range blk.Rows {
				r.Rows = append(r.Rows, &blk.Rows[i])
			}
			if err := g.f.Insert(context.Background(), r); err != nil {
				t.Error(err)
			}
			other += 10
			n++
		}
	}
	w, m := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	g.checkExactlyOnce(t, []span{{0, 9}, {100, 119}})
	if m.claimsLost.Load() != 2 {
		t.Errorf("claims lost %d, want 2", m.claimsLost.Load())
	}
}

// The first read of the history after a start late in the day, at the highest INSERT rate, takes 35 s or more:
// the blocked gauge, which alerts above 120 s, counts one slice of it at most, also when older days follow.
func TestHistoryFirstReadDoesNotLookStuck(t *testing.T) {
	g := newGenEnv(t)
	g.clock.ns.Store(time.Unix(t0, 0).Add(59 * time.Hour).UnixNano()) // three days of log to read
	w, m := g.sink(Variant{})
	start := g.clock.Now()
	g.ch.cost = func(q FinishedQuery) time.Duration {
		// the reporter's tick at the end of the slice: what is shown then is the most it ever shows
		d := q.Until.Sub(q.Since) * 22 / 36000 // 2.2 s per hour of log
		g.clock.Add(d)
		w.report()
		return 0
	}
	g.write(w, 1, span{0, 9})
	took, shown := g.clock.Now().Sub(start), m.maxBlocked(ReasonUnitHistory)
	t.Logf("read in %s, gauge at most %.1f s", took, shown)
	if took < 2*time.Minute || shown == 0 || shown > 15 {
		t.Fatalf("the read took %s and the gauge reached %.1f s", took, shown)
	}
}

// A recreated topic starts again at offset 0: the old topic's rows have the same partition, day and offsets,
// and another time_received. The new rows must be stored: one settle, the old rows counted as foreign, a WARN,
// and no hold. The units go on after the old topic's.
func TestRecreatedTopicKeepsIngesting(t *testing.T) {
	g := newGenEnv(t)
	old, _ := g.sink(Variant{})
	g.write(old, 1, span{0, 9})
	g.write(old, 2, span{10, 19})
	old.Close()

	lc := &logCapture{}
	w, m := g.sink(Variant{}, func(c *Config) { c.Log = slog.New(lc) })
	start := g.clock.Now()
	for i := int64(0); i < 3; i++ { // the third block is past the old topic's offsets
		blk := testBlock(0, uint64(i+1), 10*i, 10*i+9, t0+600)
		if res, err := w.Write(context.Background(), blk); err != nil || len(res.Failures) > 0 {
			t.Fatalf("block %d: %v, %+v", i, err, res.Failures)
		}
	}
	if took := g.clock.Now().Sub(start); took > time.Minute {
		t.Errorf("the new topic's blocks took %s", took)
	}
	if m.foreign.Load() != 20 || m.settles.Load() != 2 || m.inserted.Load() != 30 || m.already.Load() != 0 {
		t.Errorf("foreign %d settles %d inserted %d already %d, want 20 2 30 0", m.foreign.Load(), m.settles.Load(), m.inserted.Load(), m.already.Load())
	}
	if !strings.Contains(strings.Join(lc.recs, "\n"), "another row holds this identity") {
		t.Error("no WARN about the foreign rows")
	}
	if n := g.insertCalls(); n != 5 {
		t.Errorf("%d INSERTs, want 2 of the old topic and 3 of the new", n)
	}
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	for o := int64(0); o < 30; o++ {
		if n := g.f.rollup[0][identity{0, o, t0 + 600}]; n != 1 {
			t.Errorf("new row %d counted %d times", o, n)
		}
		if n := g.f.rollup[0][identity{0, o, t0}]; o < 20 && n != 1 {
			t.Errorf("old row %d counted %d times", o, n)
		}
	}
}

// The settle before a vanished hit is called foreign: the claim's own stored rows miss from one detail answer,
// although every replica answers and nothing is queued. Without the settle the claim takes them for another
// row's and stores them again under the next unit.
func TestVanishedHitSettlesBeforeItIsForeign(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("NoSettle=%v", broken), func(t *testing.T) {
			g := newGenEnv(t)
			a, _ := g.sink(Variant{})
			g.write(a, 1, span{0, 9})
			a.Close()
			b, m := g.sink(Variant{NoSettle: broken})
			g.ch.hideDetail = 1
			g.write(b, 1, span{0, 9})
			want, foreign := 1, int64(0)
			if broken {
				want, foreign = 2, 10
			}
			g.rollupIs(0, 9, want)
			if m.foreign.Load() != foreign {
				t.Errorf("foreign offsets %d, want %d", m.foreign.Load(), foreign)
			}
		})
	}
}

// The settle belongs to the row, not to the claim (property seed 162). A claim settles for a foreign row; meanwhile
// another writer stores the claim's own rows, and they miss from one detail answer: their settle starts then. With
// the foreign row's, already over, they were taken for foreign at once and stored a second time.
// A claim of the foreign row's identity alone (seeds 369, 966) has no new row to settle for: the cell's units changed.
func TestVanishedRowHasItsOwnSettle(t *testing.T) {
	for _, claim := range []span{{0, 9}, {2, 2}} {
		t.Run(fmt.Sprintf("%d-%d", claim.from, claim.to), func(t *testing.T) { vanishedRowStoredMeanwhile(t, claim) })
	}
}

// store: another writer's INSERT of the rows from..to, received at at, under index n.
func (g *genEnv) store(n int, from, to, at int64) error {
	blk := testBlock(0, 1, from, to, at)
	r := InsertRequest{Unit: uint32(n + 1), Day: Day(t0, time.UTC)}
	r.Token = fmt.Sprintf("flows-raw:0:d%d:g0:u%d:s1of1", r.Day, n)
	for i := range blk.Rows {
		r.Rows = append(r.Rows, &blk.Rows[i])
	}
	return g.f.Insert(context.Background(), r)
}

func (g *genEnv) mustStore(n int, from, to, at int64) {
	g.t.Helper()
	if err := g.store(n, from, to, at); err != nil {
		g.t.Error(err)
	}
}

// storeUncommitted: an INSERT whose outcome is unknown and that did not commit: a part on one replica only.
func (g *genEnv) storeUncommitted(n int, from, to, at int64) {
	g.t.Helper()
	g.f.script = func(InsertRequest) *scripted { return &scripted{replica: "ch-1-1", unk319: true} }
	defer func() { g.f.script = nil }()
	if err := g.store(n, from, to, at); err == nil {
		g.t.Error("want the unknown outcome")
	}
}

func vanishedRowStoredMeanwhile(t *testing.T, claim span) {
	g := newGenEnv(t)
	g.mustStore(0, 2, 2, t0+600) // another row with the identity (partition 0, offset 2)
	details := 0
	g.ch.afterDetail = func() {
		if details++; details == 1 {
			g.mustStore(1, claim.from, claim.to, t0)
			g.ch.hideDetail = 1
		}
	}
	w, _ := g.sink(Variant{})
	g.write(w, 1, claim)
	g.rollupIs(claim.from, claim.to, 1)
	if n := g.insertCalls(); n != 2 {
		t.Errorf("%d INSERTs, want the two of the other writers only", n)
	}
}

// The claim's rows lie in an uncommitted part under u0, which is dropped before the detail query reads it. Its
// writer's retry commits the same rows under the same u0, and one detail answer misses them. The cell shows unit 1
// both times, but it counts only the second time: the next index is past it, and no token would fence the rows
// (property seed 3111, with more of these faults).
func TestVanishedRowCommittedUnderTheSameUnit(t *testing.T) {
	g := newGenEnv(t)
	g.storeUncommitted(0, 0, 9, t0)
	details := 0
	g.ch.hideDetail = 1 // the part is dropped between the lookup and the detail query
	g.ch.afterDetail = func() {
		if details++; details != 1 {
			return
		}
		g.f.mu.Lock()
		for _, p := range g.f.parts {
			p.visibleAt = nil
		}
		g.f.mu.Unlock()
		g.mustStore(0, 0, 9, t0)
		g.ch.hideDetail = 1 // one miss with every replica answering
	}
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	g.rollupIs(0, 9, 1)
	if n := g.insertCalls(); n != 2 {
		t.Errorf("%d INSERTs, want the two of the other writer only", n)
	}
}

// The claim's row is committed under unit 1, and a part without commit evidence holds it too (an INSERT with an unknown
// outcome). One answer misses the committed part and shows the other one: that is no proof that the row is not stored.
func TestCommittedRowBesideAnUncommittedCopyThatShows(t *testing.T) {
	g := newGenEnv(t)
	g.mustStore(0, 2, 2, t0)
	g.storeUncommitted(1, 2, 2, t0)
	g.ch.hideUnit = 1
	w, m := g.sink(Variant{})
	if _, err := w.Write(context.Background(), testBlock(0, 1, 1, 3, t0)); err != nil {
		t.Fatal(err)
	}
	if g.ch.hideUnit != 0 {
		t.Fatal("scenario not reached: no answer missed the committed part")
	}
	g.rollupIs(1, 3, 1)
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	n := 0
	for _, p := range g.f.parts {
		if p.inKeeper {
			for _, r := range p.rows {
				if r.o == 2 {
					n++
				}
			}
		}
	}
	if n != 1 {
		t.Errorf("raw holds row 2 in %d committed parts, want 1", n)
	}
	if n := m.foreign.Load(); n != 0 {
		t.Errorf("%d foreign offsets counted, want 0: the row is the claim's own", n)
	}
}

// A foreign row under a row's identity, received within the claim's time range, shows in the detail answer, and that
// answer misses the part with the claim's own row. The foreign row is no evidence about it: the row settles like any
// hit that is not found.
func TestVanishedRowBesideAForeignOneThatShows(t *testing.T) {
	g := newGenEnv(t)
	g.mustStore(0, 2, 2, t0+100) // another row with the identity (partition 0, offset 2)
	g.mustStore(1, 2, 2, t0+300) // the claim's row
	g.ch.hideUnit = 2
	w, _ := g.sink(Variant{})
	blk := testBlock(0, 1, 1, 3, t0)
	blk.Rows[1].Time, blk.Rows[2].Time = t0+300, t0+600
	if _, err := w.Write(context.Background(), blk); err != nil {
		t.Fatal(err)
	}
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	for o, at := range map[int64]int64{1: t0, 2: t0 + 300, 3: t0 + 600} {
		if n := g.f.rollup[0][identity{0, o, at}]; n != 1 {
			t.Errorf("the rollup counts row %d %d times, want 1", o, n)
		}
	}
}

// A foreign row makes the claim wait: for its settle, then perhaps for the commit evidence of a unit, or for two
// answers with the same units. All show in the gauge, and the claim goes on when they end.
func TestVanishedRowWaitsVisibly(t *testing.T) {
	ends := func(t *testing.T, w *Sink, run *claimRun) {
		t.Helper()
		run.ends()
		if w.isBlocked(0) {
			t.Error("still blocked after the claim ended")
		}
	}
	t.Run("the settle itself", func(t *testing.T) {
		// one takes 10 s; repeated ones (a send that went stale, the halves of a rejected INSERT) add up
		g := newGenEnv(t)
		g.mustStore(0, 2, 2, t0+600)
		w, _ := g.sink(Variant{})
		shown := 0
		g.ch.afterDetail = func() {
			if w.isBlocked(0) {
				shown++
			}
		}
		run := g.start(w, 1, span{0, 9})
		ends(t, w, run)
		if shown == 0 {
			t.Error("the gauge did not show the settle")
		}
		g.rollupIs(0, 9, 1)
	})
	t.Run("a unit without commit evidence", func(t *testing.T) {
		g := newGenEnv(t)
		g.mustStore(0, 2, 2, t0+600)
		g.storeUncommitted(1, 20, 20, t0)
		g.ch.hideStates.Store(true)
		w, _ := g.sink(Variant{})
		run := g.start(w, 1, span{0, 9})
		run.holds(5*time.Minute, ReasonVisibility)
		if n := g.insertCalls(); n != 2 {
			t.Errorf("%d INSERTs, want none of the claim", n-2)
		}
		g.ch.hideStates.Store(false)
		ends(t, w, run)
		g.rollupIs(0, 9, 1)
	})
	t.Run("the cell's units change all the time", func(t *testing.T) {
		g := newGenEnv(t)
		g.mustStore(0, 2, 2, t0+600)
		var stop atomic.Bool
		n := 1
		g.ch.afterDetail = func() {
			if !stop.Load() {
				g.mustStore(n, 100+int64(n), 100+int64(n), t0)
				n++
			}
		}
		w, _ := g.sink(Variant{})
		run := g.start(w, 1, span{0, 9})
		run.holds(90*time.Second, ReasonVisibility)
		stop.Store(true)
		ends(t, w, run)
		g.rollupIs(0, 9, 1)
	})
}

// Rows mode, rows without provenance: never looked up, so the token alone decides. After a delete and a raise
// the replayed row must be stored again, under the generation read at start-up and not before it is usable;
// without a raise the same token is deduplicated as before. Start fails when no replica shows the generation.
func TestPlainRowTokensCarryTheGeneration(t *testing.T) {
	g := newGenEnv(t)
	type sent struct {
		token string
		at    time.Time
	}
	var ins []sent
	g.ch.beforeInsert = func(req InsertRequest) { ins = append(ins, sent{req.Token, g.clock.Now()}) }
	replay := func() {
		t.Helper()
		w, _ := g.sink(Variant{}, func(c *Config) { c.Mode = "rows" })
		defer w.Close()
		blk := Block{Topic: "insert-dlq", Seq: 1, Rows: []Row{{Partition: NoProvenance, Time: t0, Token: "sanzu-dlq:p", Body: []byte(`{"plain":1}`)}}}
		if res, err := w.Write(context.Background(), blk); err != nil || len(res.Failures) > 0 {
			t.Fatalf("%v %+v", err, res.Failures)
		}
	}
	committed := func() int {
		g.f.mu.Lock()
		defer g.f.mu.Unlock()
		return len(g.f.parts)
	}
	replay()
	replay()
	if n := committed(); n != 1 {
		t.Fatalf("%d parts after a replay without a raise, want 1", n)
	}
	g.clock.Add(time.Minute)
	gen := g.raise(15 * time.Minute)
	usable := g.clock.Now().Add(15 * time.Minute)
	replay()
	if n := committed(); n != 2 {
		t.Errorf("%d parts after the raise, want 2: the replayed row was deduplicated", n)
	}
	last := ins[len(ins)-1]
	if ins[0].token != "sanzu-dlq:p:g0" || ins[1].token != ins[0].token || last.token != fmt.Sprintf("sanzu-dlq:p:g%d", gen) || len(ins) != 3 {
		t.Errorf("INSERTs %+v", ins)
	}
	if last.at.Before(usable) {
		t.Errorf("sent at %s, usable from %s", last.at, usable)
	}

	s := New(Config{Topic: "flows-raw", Mode: "rows", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1}, noAnswer{g.ch})
	defer s.Close()
	if err := s.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "no replica answered") {
		t.Errorf("Start with every replica silent: %v", err)
	}
}

type noAnswer struct{ Backend }

func (noAnswer) Lookup(context.Context, LookupQuery) (LookupResult, error) {
	return LookupResult{}, nil
}

// R5 asks the logs about every attempt behind the OKs that stored nothing: those of the first OK, and the
// failed ones, which may have created a part.
func TestR5AsksAboutEveryAttempt(t *testing.T) {
	g := newGenEnv(t)
	g.f.mislabel = func(r *Row) (int32, int64, int64) { return r.Partition, r.Offset + 1000000, r.Time }
	n := 0
	var sent []string
	be := &askRecorder{genCH: g.ch}
	be.insert = func(req InsertRequest) error {
		n++
		sent = append(sent, req.QueryID)
		if n == 1 || n == 3 {
			return errors.New("connection reset")
		}
		return g.ch.Insert(context.Background(), req)
	}
	s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c := g.start(s, 1, span{0, 9})
	c.holds(time.Hour, ReasonIdentity)
	s.Close()
	<-c.done
	be.mu.Lock()
	asked := slices.Clone(be.asked)
	be.mu.Unlock()
	if len(sent) != 4 || !slices.Equal(asked, sent) {
		t.Errorf("asked about %v, the attempts were %v (want 4)", asked, sent)
	}
}

type askRecorder struct {
	*genCH
	insert func(InsertRequest) error
	mu     sync.Mutex
	asked  []string
}

func (b *askRecorder) Insert(_ context.Context, req InsertRequest) error { return b.insert(req) }
func (b *askRecorder) InsertCreated(ctx context.Context, day, shard int, q []string) (bool, bool, error) {
	b.mu.Lock()
	b.asked = slices.Clone(q)
	b.mu.Unlock()
	return b.genCH.InsertCreated(ctx, day, shard, q)
}

// States seed 178: the replica that took an INSERT was dropped with its log. The server the INSERT was sent to
// (here one of another shard) logged it too: its log proves that the unit was used, and the claim holds.
func TestUnitLoggedOnlyByTheServerItWasSentTo(t *testing.T) {
	g := newGenEnv(t)
	g.ch.logAt = "ch-2-1"
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{0, 9})
	w.Close()
	g.f.mu.Lock()
	g.f.dropRawDay(0, ceDay, true) // the only copy is gone with the replica
	g.f.mu.Unlock()
	g.clock.Add(65 * time.Minute)
	w2, _ := g.sink(Variant{})
	g.start(w2, 1, span{0, 9}).holds(time.Hour, ReasonUnitMissing)
}

// dataErrOnce: the first INSERT commits in raw, then a view rejects its data. One detail answer misses the rows.
type dataErrOnce struct {
	*genCH
	done bool
}

func (d *dataErrOnce) Insert(ctx context.Context, r InsertRequest) error {
	err := d.genCH.Insert(ctx, r)
	if err == nil && !d.done {
		d.done = true
		d.hideDetail = 1
		return dataErr()
	}
	return err
}

// Rows that raw stored before the INSERT failed for its data are not sent to the DLQ, nor again, when one detail
// answer misses them; their rollups are counted as unverified.
func TestStoredRowsOfADataErrorAreLookedUpTwice(t *testing.T) {
	for _, sp := range []span{{0, 0}, {0, 9}} {
		t.Run(fmt.Sprintf("%d-%d", sp.from, sp.to), func(t *testing.T) {
			g := newGenEnv(t)
			m := &countMetrics{}
			s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Metrics: m}, &dataErrOnce{genCH: g.ch})
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			g.write(s, 1, sp) // no failure: nothing for the DLQ
			if n := sp.to - sp.from + 1; m.inserted.Load() != n || m.dlq.Load() != 0 || m.rollupsUnver.Load() != 1 {
				t.Errorf("inserted %d, DLQ %d, unverified %d; want %d, 0, 1", m.inserted.Load(), m.dlq.Load(), m.rollupsUnver.Load(), n)
			}
			if n := g.insertCalls(); n != 1 {
				t.Errorf("%d INSERTs, want 1", n)
			}
			if s.isBlocked(0) {
				t.Error("still blocked after the claim ended")
			}
			g.checkExactlyOnce(t, []span{sp})
		})
	}
}

// A bad row whose identity another row holds ends in the DLQ after the second look: no hold.
func TestBadRowUnderAForeignIdentityEndsInTheDLQ(t *testing.T) {
	g := newGenEnv(t)
	g.mustStore(0, 2, 2, t0+600)
	g.f.bad = map[identity]bool{{0, 2, 0}: true}
	w, m := g.sink(Variant{})
	start := g.clock.Now()
	failed, err := writeSpans(w, 1, span{2, 2})
	if err != nil || len(failed) != 1 || m.dlq.Load() != 1 || m.inserted.Load() != 0 || m.rollupsUnver.Load() != 0 {
		t.Errorf("err %v, %d failures, DLQ %d, inserted %d, unverified %d; want nil, 1, 1, 0, 0", err, len(failed), m.dlq.Load(), m.inserted.Load(), m.rollupsUnver.Load())
	}
	if took := g.clock.Now().Sub(start); took > 30*time.Second {
		t.Errorf("took %s: a settle and one more look take about 12 s", took)
	}
	if w.isBlocked(0) {
		t.Error("still blocked after the claim ended")
	}
}
