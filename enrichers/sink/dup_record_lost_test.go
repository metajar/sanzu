package sink

import (
	"context"
	"log/slog"
	"math/rand"
	"testing"
	"time"
)

// recCH records the INSERTs of one process as the simulators' backends do.
type recCH struct {
	*genCH
	proc int
}

func (b recCH) Insert(ctx context.Context, req InsertRequest) (err error) {
	defer func() { b.outcome(b.proc, req, err) }()
	b.mu.Lock()
	b.longHeld(b.proc, req)
	b.mu.Unlock()
	return b.genCH.Insert(ctx, req)
}

type lostEnv struct {
	*genEnv
	req   InsertRequest
	token string
}

// newLostEnv: process 1 stored the rows 0..9. Rollup 1 took its push; with cut, a Keeper outage cut the push to rollup 2.
func newLostEnv(t *testing.T, cut bool) *lostEnv {
	g := newGenEnv(t)
	g.f = newFake(g.clock, 1, 1, faultCfg{rollups: 2, pOvertake: 1})
	g.f.ovRNG = rand.New(rand.NewSource(1))
	g.ch.fakeCH = g.f
	blk := testBlock(0, 1, 0, 9, t0)
	r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0)}
	for i := range blk.Rows {
		r.Rows = append(r.Rows, &blk.Rows[i])
	}
	r.QueryID = QueryID{Process: "aa", Seq: 1, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
	if cut {
		g.f.inGap = func() { g.f.inGap = func() { g.f.inGap = nil; g.keeperAway(time.Minute) } }
	}
	if err := (recCH{g.ch, 1}).Insert(context.Background(), r); (err != nil) != cut {
		t.Fatalf("the first INSERT: %v", err)
	}
	g.clock.Add(8 * time.Minute)
	return &lostEnv{g, r, r.Token}
}

func (g *genEnv) keeperAway(d time.Duration) {
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	g.f.outUntil = g.clock.Now().Add(d)
}

func (g *genEnv) loseAll() { g.f.loseRecords([]int{0, 1, 2}, 0, time.Time{}, time.Time{}, false) }

// process: a sink whose INSERTs and lines are recorded as process proc.
func (g *genEnv) process(proc int) (*Sink, *countMetrics) {
	g.t.Helper()
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Metrics: m,
		Log: slog.New(&countLog{t: g.f.truth, f: g.f, proc: proc})}, recCH{g.ch, proc})
	if err := s.Start(context.Background()); err != nil {
		g.t.Fatal(err)
	}
	g.t.Cleanup(s.Close)
	return s, m
}

const (
	lostHealed = "dup_record_lost_healed"
	lostBehind = "dup_record_lost_healed_rollup_behind"
)

// Keeper loses raw's deduplication record of a stored part whose push to a rollup was cut, and the next process heals it
// before the operator raised the generation: raw takes the identical INSERT a second time (states seed 149 on 5c905ba).
// The two classes cover exactly that, and the duplicate stays a failure when one condition is missing.
func TestDupRecordLostHealedIsStrict(t *testing.T) {
	id := identity{0, 5, t0}
	forget := func(g *genEnv) { // the records go, and no known loss explains it
		g.f.mu.Lock()
		defer g.f.mu.Unlock()
		for _, k := range g.f.keeper {
			k.drop(0, func(int, time.Time) bool { return true })
		}
	}
	raised := func(g *genEnv, at time.Time) {
		g.f.mu.Lock()
		defer g.f.mu.Unlock()
		g.f.logs.gens = append(g.f.logs.gens, genRow{replica: "ch-1-1", gen: 7, usable: at.Add(15 * time.Minute), at: at})
	}
	follow := func(g *genEnv) { g.f.rollup[0][id], g.f.rollup[1][id] = 2, 2 } // rebuilt from raw
	for _, tc := range []struct {
		name  string
		lose  func(*genEnv)
		after func(g *genEnv, lost time.Time) // once raw holds the copies
		want  string
	}{
		{"the rollup whose push was cut is behind raw", (*genEnv).loseAll, nil, lostBehind},
		{"the rollups follow raw", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { follow(g) }, lostHealed},
		{"a raise after the second copy", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { raised(g, g.clock.Now().Add(time.Minute)) }, lostBehind},
		{"a raise between the loss and the second copy", (*genEnv).loseAll, func(g *genEnv, lost time.Time) { raised(g, lost.Add(time.Second)) }, ""},
		{"the record was not lost by a known fault", forget, nil, ""},
		{"the loss came after the second copy", forget, func(g *genEnv, _ time.Time) { g.clock.Add(time.Minute); g.loseAll() }, ""},
		{"another token", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { g.f.parts[1].token = ceToken(1) }, ""},
		{"other rows in the second copy", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { g.f.parts[1].rows = g.f.parts[1].rows[:6] }, ""},
		{"a third copy that no loss explains", (*genEnv).loseAll, func(g *genEnv, _ time.Time) {
			p := *g.f.parts[1]
			p.id, p.created = p.id+1, p.created.Add(time.Minute)
			g.f.parts = append(g.f.parts, &p)
			g.f.rollup[0][id], g.f.rollup[1][id] = 3, 3
		}, ""},
		{"one copy fewer than landed", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { g.f.rollup[0][id] = 1 }, ""},
		{"one copy more than landed", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { g.f.rollup[0][id] = 3 }, ""},
		{"the rollup behind raw holds one more than landed", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { g.f.rollup[0][id], g.f.rollup[1][id] = 1, 2 }, ""},
		{"a missing push without a reason", (*genEnv).loseAll, func(g *genEnv, _ time.Time) { delete(g.f.parts[0].pushes, 2) }, ""},
		{"no push landed, the rollup holds nothing", (*genEnv).loseAll, func(g *genEnv, _ time.Time) {
			g.f.parts[1].pushes[2] = pushCutMVFail
			g.f.rollup[1][id] = 0
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newLostEnv(t, true)
			lost := e.clock.Now()
			tc.lose(e.genEnv)
			e.clock.Add(10 * time.Second)
			s, m := e.process(2)
			e.write(s, 1, span{0, 9}) // finds the rows stored, and heals
			if raw, healed := e.f.rawCount("ch-1-1")[id], m.healCount(HealOK); raw != 2 || healed != 1 || len(e.f.parts) != 2 || e.f.rollup[0][id] != 2 || e.f.rollup[1][id] != 1 {
				t.Fatalf("raw holds the row %d times in %d parts, the rollups %d and %d, %d heals; want 2, 2, 2, 1, 1", raw, len(e.f.parts), e.f.rollup[0][id], e.f.rollup[1][id], healed)
			}
			if tc.after != nil {
				tc.after(e.genEnv, lost)
			}
			if got := e.f.dupRecordLostHealed(id); got != tc.want || e.f.dupHealed[id] != tc.want {
				t.Errorf("class %q (noted %q), want %q", got, e.f.dupHealed[id], tc.want)
			}
		})
	}
}

// The second copy must be a heal's or an identical retry's: without the loss, Keeper would hide a claim that sends rows
// which raw shows.
func TestDupRecordLostNeedsAHealOrARetry(t *testing.T) {
	id := identity{0, 5, t0}
	ctx := context.Background()
	for _, tc := range []struct {
		name, line string
		failed     bool // an INSERT before it, since the line, that raw dropped and whose answer was lost
		want       string
	}{
		{"a claim", lineClaim, false, ""},
		{"no line at all", "", false, ""},
		{"a heal", lineHeal, false, lostHealed},
		{"a claim's identical retry", lineClaim, true, lostHealed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newLostEnv(t, false)
			be := recCH{e.ch, 2}
			r := e.req
			if tc.line != "" {
				slog.New(&countLog{t: e.f.truth, f: e.f, proc: 2}).Info(tc.line, "token", e.token)
			}
			if tc.failed {
				r.QueryID = QueryID{Process: "bb", Seq: 1, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
				e.f.cfg.pLostReply = 1
				if err := be.Insert(ctx, r); err == nil {
					t.Fatal("want a lost answer")
				}
				e.f.cfg.pLostReply = 0
			}
			e.clock.Add(time.Second)
			e.loseAll()
			e.clock.Add(time.Second)
			r.QueryID = QueryID{Process: "bb", Seq: 2, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
			if err := be.Insert(ctx, r); err != nil {
				t.Fatal(err)
			}
			if n := e.f.rawCount("ch-1-1")[id]; n != 2 {
				t.Fatalf("raw holds the row %d times, want 2", n)
			}
			if got := e.f.dupRecordLostHealed(id); got != tc.want {
				t.Errorf("class %q, want %q", got, tc.want)
			}
		})
	}
	t.Run("the sink's own retry", func(t *testing.T) {
		e := newGenEnv(t)
		e.f = newFake(e.clock, 1, 1, faultCfg{rollups: 2, pOvertake: 1})
		e.f.ovRNG = rand.New(rand.NewSource(1))
		e.ch.fakeCH = e.f
		s, _ := e.process(2)
		e.f.inGap = func() { // before the push to rollup 1: the records go, then Keeper for a while
			e.f.inGap = nil
			e.clock.Add(time.Second)
			e.loseAll()
			e.keeperAway(5 * time.Second)
		}
		e.write(s, 1, span{0, 9})
		if n := e.f.rawCount("ch-1-1")[id]; n != 2 {
			t.Fatalf("raw holds the row %d times, want 2", n)
		}
		if got := e.f.dupRecordLostHealed(id); got != lostBehind {
			t.Errorf("class %q, want %q; rollups %d and %d", got, lostBehind, e.f.rollup[0][id], e.f.rollup[1][id])
		}
	})
}
