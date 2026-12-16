package sink

import (
	"context"
	"testing"
	"time"
)

// Keeper loses raw's deduplication record of a stored part whose rollup pushes failed, and the next process heals it
// before the operator raised the generation: raw takes the identical INSERT a second time (states seed 149 on 5c905ba).
// The class dup_record_lost_healed covers exactly that, and the duplicate stays a failure when one condition is missing.
func TestDupRecordLostHealedIsStrict(t *testing.T) {
	id := identity{0, 5, t0}
	lose := func(g *genEnv) { // a loss that the simulator knows of
		g.f.loseRecords([]int{0, 1, 2}, 0, time.Time{}, time.Time{}, false)
	}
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
	for _, tc := range []struct {
		name  string
		lose  func(*genEnv)
		after func(g *genEnv, lost time.Time) // once raw holds the copies
		want  bool
	}{
		{"all conditions", lose, nil, true},
		{"a raise after the second copy", lose, func(g *genEnv, _ time.Time) { raised(g, g.clock.Now().Add(time.Minute)) }, true},
		{"a raise between the loss and the second copy", lose, func(g *genEnv, lost time.Time) { raised(g, lost.Add(time.Second)) }, false},
		{"the record was not lost by a known fault", forget, nil, false},
		{"the loss came after the second copy", forget, func(g *genEnv, _ time.Time) { g.clock.Add(time.Minute); lose(g) }, false},
		{"another token", lose, func(g *genEnv, _ time.Time) { g.f.parts[1].token = ceToken(1) }, false},
		{"other rows in the second copy", lose, func(g *genEnv, _ time.Time) { g.f.parts[1].rows = g.f.parts[1].rows[:6] }, false},
		{"one rollup holds the row once only", lose, func(g *genEnv, _ time.Time) { g.f.rollup[1][id] = 1 }, false},
		{"one rollup holds the row once more than raw", lose, func(g *genEnv, _ time.Time) { g.f.rollup[1][id] = 3 }, false},
		{"a third copy that no loss explains", lose, func(g *genEnv, _ time.Time) {
			p := *g.f.parts[1]
			p.id, p.created = p.id+1, p.created.Add(time.Minute)
			g.f.parts = append(g.f.parts, &p)
			g.f.rollup[0][id], g.f.rollup[1][id] = 3, 3
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGenEnv(t)
			g.f = newFake(g.clock, 1, 1, faultCfg{rollups: 2})
			g.ch.fakeCH = g.f
			blk := testBlock(0, 1, 0, 9, t0)
			r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0)}
			for i := range blk.Rows {
				r.Rows = append(r.Rows, &blk.Rows[i])
			}
			r.QueryID = QueryID{Process: "aa", Seq: 1, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
			g.f.dropMV = func(InsertRequest) bool { g.f.dropMV = nil; return true }
			if err := g.f.Insert(context.Background(), r); err == nil {
				t.Fatal("want the cancelled INSERT")
			}
			g.clock.Add(8 * time.Minute)
			lost := g.clock.Now()
			tc.lose(g)
			g.clock.Add(10 * time.Second)
			s, m := g.sink(Variant{})
			g.write(s, 1, span{0, 9}) // finds the rows stored, and heals
			if raw, healed := g.f.rawCount("ch-1-1")[id], m.healCount(HealOK); raw != 2 || healed != 1 || len(g.f.parts) != 2 {
				t.Fatalf("raw holds the row %d times in %d parts, %d heals; want 2, 2, 1", raw, len(g.f.parts), healed)
			}
			if g.f.dupRecordLostHealed(id) {
				t.Fatal("the rollups hold the row once, raw twice: not the class")
			}
			for j := range g.f.rollup { // the operator rebuilds the rollups from raw: they follow it
				g.f.rollup[j][id] = 2
			}
			if tc.after != nil {
				tc.after(g, lost)
			}
			if got := g.f.dupRecordLostHealed(id); got != tc.want || g.f.dupHealed[id] != tc.want {
				t.Errorf("excused: %v (noted %v), want %v", got, g.f.dupHealed[id], tc.want)
			}
		})
	}
}
