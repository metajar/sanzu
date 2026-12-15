package sink

import (
	"testing"
	"time"
)

// A collector whose clock is ahead fills units of day D before the history's lookback starts; the day's raw
// partition is dropped without a raise; a new process must hold, not use the indices again.
func TestHistoryReachesUnitsSentLongBeforeTheirDay(t *testing.T) {
	g := newGenEnv(t)
	day := time.Unix(t0, 0).UTC().Truncate(24 * time.Hour)
	g.clock.ns.Store(day.Add(-85 * time.Minute).UnixNano()) // 22:35 on the eve of the rows' day
	a, _ := g.sink(Variant{})
	g.write(a, 1, span{0, 4}, span{5, 9})
	a.Close()
	g.clock.ns.Store(day.Add(-44 * time.Minute).UnixNano()) // 23:16
	g.f.mu.Lock()
	gone := g.f.dropRawDay(0, Day(t0, time.UTC), true)
	g.f.mu.Unlock()
	if len(gone) != 10 {
		t.Fatalf("%d rows dropped", len(gone))
	}
	before := g.insertCalls()
	b, _ := g.sink(Variant{})
	run := g.start(b, 1, span{0, 4})
	select {
	case err := <-run.done:
		t.Errorf("the claim ended (%v): it used a deleted unit's index again", err)
	case <-time.After(300 * time.Millisecond):
	}
	if n := g.insertCalls() - before; n != 0 {
		t.Errorf("%d INSERTs sent, want none", n)
	}
	if t.Failed() {
		g.rollupIs(0, 4, 1) // and what it costs
	}
}
