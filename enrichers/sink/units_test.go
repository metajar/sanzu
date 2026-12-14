package sink

import (
	"context"
	"fmt"
	"testing"
)

// Units come as ranges per (part, replica); the count merges them and the index is a mex over the runs
// plus the cell's proven ghosts. Checked against a per-unit model on the same input.
func TestUnitRangesIndexMatchesPerUnitCount(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	s, _ := newTestSink(t, f, clock, nil)
	reps := s.topology().Replicas[0]
	ci := claimInfo{partition: 0, day: 20260101, shard: 0}
	ups := []UnitPart{
		{Lo: 1, Hi: 4000, Part: "a", Replica: reps[0]}, {Lo: 1, Hi: 4000, Part: "a", Replica: reps[1]},
		{Lo: 4001, Hi: 4001, Part: "b", Replica: reps[0]}, {Lo: 4001, Hi: 4001, Part: "b", Replica: reps[1]},
		// with a gap: 4002 and 4004..4005 (no part holds 4003)
		{Lo: 4002, Hi: 4002, Part: "c", Replica: reps[0]}, {Lo: 4004, Hi: 4005, Part: "c", Replica: reps[0]},
		{Lo: 4002, Hi: 4002, Part: "c", Replica: reps[1]}, {Lo: 4004, Hi: 4005, Part: "c", Replica: reps[1]},
		{Lo: 0, Hi: 0, Part: "plain", Replica: reps[0]}, // unit 0: rows without a unit
		{Lo: 7000, Hi: 7002, Part: "d", Replica: reps[0]}, {Lo: 7000, Hi: 7002, Part: "d", Replica: reps[1]},
	}
	f.mu.Lock()
	f.cfg.lagMax = 0
	f.mu.Unlock()
	v, err := s.countUnits(context.Background(), ci, ups)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(v.runs); got != "[{1 4002} {4004 4005} {7000 7002}]" {
		t.Fatalf("runs %s", got)
	}
	model := map[uint32]bool{}
	for _, r := range v.runs {
		for u := r.lo; u <= r.hi; u++ {
			model[u] = true
		}
	}
	for u := uint32(0); u < 7100; u++ {
		if v.has(u) != model[u] {
			t.Fatalf("has(%d) = %v", u, v.has(u))
		}
	}
	mex := func() int {
		n := 0
		cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
		for model[uint32(n+1)] || cs.ghosts[n] {
			n++
		}
		return n
	}
	if got, want := s.index(ci, v), mex(); got != 4002 || got != want {
		t.Fatalf("index %d, model %d, want 4002", got, want)
	}
	s.addGhost(ci, 4002) // unit 4003's index proven a ghost: the index goes past the run 4004..4005
	if got, want := s.index(ci, v), mex(); got != 4005 || got != want {
		t.Fatalf("index with ghost %d, model %d, want 4005", got, want)
	}
	if !s.skipsGhost(ci, v, 4005) || s.skipsGhost(ci, v, 4002) {
		t.Fatal("skipsGhost")
	}
	// the part on one replica only is not counted without evidence; the cache keeps committed parts and
	// drops the names a later lookup no longer shows (merged away)
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	if !cs.committed["a"] || !cs.committed["d"] {
		t.Fatalf("committed %v", cs.committed)
	}
	if _, err := s.countUnits(context.Background(), ci, ups[:2]); err != nil {
		t.Fatal(err)
	}
	if len(cs.committed) != 1 || !cs.committed["a"] {
		t.Fatalf("not pruned: %v", cs.committed)
	}
}
