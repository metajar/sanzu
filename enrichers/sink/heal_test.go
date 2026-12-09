package sink

import (
	"context"
	"testing"
	"time"
)

// firstProcess: a sink that sends the claim rows [0,39] and is stopped at once after the raw part
// committed: the rollup pushes of that INSERT died with the query (a graceful stop that cancelled an
// INSERT of unknown outcome). Nothing of its own retry runs.
func firstProcess(t *testing.T, f *fakeCH, clock *vclock) {
	t.Helper()
	s1, _ := newTestSink(t, f, clock, nil)
	armed := true
	f.dropMV = func(req InsertRequest) bool {
		if !armed {
			return false
		}
		armed = false
		s1.Close() // synchronously: the process is gone before any identical retry
		return true
	}
	_, err := s1.Write(context.Background(), testBlock(0, 0, 0, 39, t0))
	if err == nil {
		t.Fatal("the first process should have been stopped")
	}
	f.dropMV = nil
	if n := len(f.rollup[0]); n != 0 {
		t.Fatalf("rollup has %d rows after the cancelled INSERT, want 0 (the push was lost)", n)
	}
	if n := len(f.rawCount("ch-1-1")) + len(f.rawCount("ch-1-2")); n == 0 {
		t.Fatal("raw part did not commit")
	}
}

func rollupRows(f *fakeCH, from, to int64) (missing, over int) {
	for o := from; o <= to; o++ {
		switch c := f.rollup[0][identity{0, o, t0}]; {
		case c == 0:
			missing++
		case c > 1:
			over++
		}
	}
	return
}

func rawOver(f *fakeCH) int {
	over := 0
	for _, r := range []string{"ch-1-1", "ch-1-2"} {
		for _, c := range f.rawCount(r) {
			if c > 1 {
				over++
			}
		}
	}
	return over
}

// The next owner (a restarted process whose block is cut differently: rows 0..99, the first 40 already
// stored) finds the 40 rows stored although it sent none of them. It heals their rollup with the
// identical INSERT, recovered exactly from the part's INSERT (token, row count).
func TestRestartAfterCancelledInsertHealsTheRollup(t *testing.T) {
	for _, merged := range []bool{false, true} {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1})
		f.mergedNames = merged
		firstProcess(t, f, clock)
		clock.Add(time.Minute) // restart takes a minute: the part merged away, its name is not the original's
		s2, m := newTestSink(t, f, clock, nil)
		if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
			t.Fatal(err)
		}
		if miss, over := rollupRows(f, 0, 99); miss != 0 || over != 0 {
			t.Errorf("merged=%v: rollup missing %d, over %d, want 0/0", merged, miss, over)
		}
		if rawOver(f) != 0 {
			t.Errorf("merged=%v: raw has duplicates", merged)
		}
		if m.healCount(HealOK) != 1 || m.rollupsUnver.Load() != 0 {
			t.Errorf("merged=%v: heals %d, counted %d", merged, m.healCount(HealOK), m.rollupsUnver.Load())
		}
	}
}

// Not exactly recoverable: counted, rollup left short, raw never touched (no INSERT of the stored rows).
func TestRestartAfterCancelledInsertCountsWhatItCannotHeal(t *testing.T) {
	type tc struct {
		name   string
		setup  func(f *fakeCH, clock *vclock)
		from   int64 // the second process's block
		reason string
	}
	cases := []tc{
		{"no log", func(f *fakeCH, _ *vclock) { f.noQueryLog = true }, 0, HealNoLog},
		{"claim starts before this block", nil, 10, HealNotInClaim},
		{"raw has another row in the range", func(f *fakeCH, _ *vclock) {
			// another row with offset 5, another time_received: raw's range is not the claim's rows
			f.parts = append(f.parts, &fpart{id: 900, day: Day(t0, time.UTC), token: "x", inKeeper: true, created: f.clock.Now(),
				visibleAt: map[string]time.Time{"ch-1-1": f.clock.Now(), "ch-1-2": f.clock.Now()}, rows: []frow{{0, 5, t0 + 1, "{}"}}})
		}, 0, HealRowSet},
	}
	for _, c := range cases {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1})
		firstProcess(t, f, clock)
		if c.setup != nil {
			c.setup(f, clock)
		}
		before := f.insertCalls
		s2, m := newTestSink(t, f, clock, nil)
		if _, err := s2.Write(context.Background(), testBlock(0, 1, c.from, 99, t0)); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if m.healCount(HealOK) != 0 || m.healCount(c.reason) < 1 || m.rollupsUnver.Load() < 1 {
			t.Errorf("%s: heals ok=%d %s=%d counted=%d, want a count for %s", c.name, m.healCount(HealOK), c.reason, m.healCount(c.reason), m.rollupsUnver.Load(), c.reason)
		}
		if miss, over := rollupRows(f, 0, 39); miss != 40 || over != 0 {
			t.Errorf("%s: rollup of the stored part: missing %d over %d, want 40/0 (not healed, counted)", c.name, miss, over)
		}
		if rawOver(f) != 0 {
			t.Errorf("%s: raw has duplicates", c.name)
		}
		_ = before
	}
}

// A part older than identical_retry_timeout is the normal replay of an old claim: nothing runs.
func TestRestartAfterTheTimeoutDoesNotHealOrCount(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	firstProcess(t, f, clock)
	clock.Add(11 * time.Minute)
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
		t.Fatal(err)
	}
	if m.healCount(HealOK) != 0 || m.rollupsUnver.Load() != 0 {
		t.Errorf("heals %d counted %d, want none", m.healCount(HealOK), m.rollupsUnver.Load())
	}
}
