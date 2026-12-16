package sink

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// healedUnit: another process's INSERT of the rows 0..9 under unit 1 is cut off after raw committed; the returned sink
// meets the part and heals it: it got OK for unit 1 without having chosen it.
func healedUnit(t *testing.T, g *genEnv, v Variant, opts ...func(*Config)) (*Sink, *logCapture) {
	t.Helper()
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
	lc := &logCapture{}
	s, m := g.sink(v, append(opts, func(c *Config) { c.Log = slog.New(lc) })...)
	g.write(s, 1, span{0, 9})
	if m.healCount(HealOK) != 1 || g.insertCalls() != 2 {
		t.Fatalf("healed %d, %d INSERTs, want 1 and 2", m.healCount(HealOK), g.insertCalls())
	}
	return s, lc
}

// R5 counts the unit of a heal's OK too (states seed 13): the unit is deleted, raw's record and the INSERT log are gone,
// and the same process must not give other rows its number.
func TestHealedUnitIsNotUsedAgain(t *testing.T) {
	for _, v := range []Variant{{}, {NoOwnUnits: true}} {
		g := newGenEnv(t)
		s, lc := healedUnit(t, g, v)
		g.f.deleteRows(0, 0, 9)
		g.f.mu.Lock()
		g.f.keeper[0].has = map[bkey]bool{}
		g.f.logs.queries = nil
		g.f.mu.Unlock()
		g.ch.gmu.Lock()
		g.ch.log = nil
		g.ch.gmu.Unlock()
		run := g.start(s, 2, span{10, 19})
		if v.NoOwnUnits { // the control: without the rule unit 1 goes out again, with other rows
			run.ends()
			if n := g.insertCalls(); n != 3 {
				t.Errorf("without the rule: %d INSERTs, want 3", n)
			}
			continue
		}
		run.holds(5*time.Minute, ReasonUnitMissing)
		if n := g.insertCalls(); n != 2 {
			t.Errorf("%d INSERTs, want 2: nothing is sent while the unit is missing", n)
		}
		s.Close()
		<-run.done
		if l := strings.Join(lc.lines(), "\n"); !strings.Contains(l, "this process used units 1..1") {
			t.Errorf("no line names the used units:\n%s", l)
		}
	}
}

// The healed unit is in raw, but no replica shows its part for a while: the claim waits like after an OK of its own
// (reason visibility) and goes on under unit 2 once the part shows.
func TestHealedUnitNotVisibleYet(t *testing.T) {
	g := newGenEnv(t)
	var s *Sink
	reasons := map[string]bool{} // why the partition was held, at every wait of the claim
	s, _ = healedUnit(t, g, Variant{}, func(c *Config) {
		sleep := c.Sleep
		c.Sleep = func(ctx context.Context, d time.Duration) error {
			if s != nil {
				s.bmu.Lock()
				reasons[s.blocked[0].reason] = true
				s.bmu.Unlock()
			}
			return sleep(ctx, d)
		}
	})
	show := g.clock.Now().Add(20 * time.Second)
	g.f.mu.Lock()
	for _, p := range g.f.parts {
		for r := range p.visibleAt {
			p.visibleAt[r] = show
		}
	}
	g.f.mu.Unlock()
	g.write(s, 2, span{10, 19})
	if !reasons[ReasonVisibility] || reasons[ReasonUnitMissing] {
		t.Errorf("held for %v, want %s only", reasons, ReasonVisibility)
	}
	if g.clock.Now().Before(show) {
		t.Error("the claim ended before the unit showed")
	}
	g.f.mu.Lock()
	last := g.f.parts[len(g.f.parts)-1].unit
	g.f.mu.Unlock()
	if last != 2 {
		t.Errorf("the claim's rows have unit %d, want 2", last)
	}
	g.checkExactlyOnce(t, []span{{0, 19}})
}

// A late OK of an older generation (a heal that overlaps a raise) must not erase what is known about the newer one.
func TestUnitOKNeverGoesBack(t *testing.T) {
	g := newGenEnv(t)
	s, _ := g.sink(Variant{})
	ci := claimInfo{partition: 0, day: Day(t0, time.UTC)}
	for _, c := range []struct {
		gen       uint32
		index     int
		at7, at8  int
		situation string
	}{
		{7, 4, 5, 0, "the first OK"},
		{8, 2, 0, 3, "a newer generation starts anew"},
		{7, 9, 0, 3, "a late OK of the older one"},
		{8, 0, 0, 3, "a lower unit of the same one"},
		{8, 5, 0, 6, "a higher unit of the same one"},
	} {
		s.unitOK(ci, c.gen, c.index)
		if a, b := s.unitOKNext(ci, 7), s.unitOKNext(ci, 8); a != c.at7 || b != c.at8 {
			t.Errorf("%s: next of generation 7 and 8: %d, %d, want %d, %d", c.situation, a, b, c.at7, c.at8)
		}
	}
}
