package sink

import (
	"context"
	"fmt"
	"testing"
)

// Units come as ranges per (part, replica), of several generations; the count merges the committed ones of
// the current generation. The next index is the number of units when they are exactly 1..N.
func TestCountUnits(t *testing.T) {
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
	old := UnitPart{Gen: 6, Lo: 1, Hi: 9000, Part: "a", Replica: reps[0]}
	for i := range ups {
		ups[i].Gen = 7
	}
	v, err := s.countUnits(context.Background(), ci, append(ups, old), 7)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(v.runs); got != "[{1 4002} {4004 4005} {7000 7002}]" {
		t.Fatalf("runs %s", got)
	}
	if n, hole := v.next(); n != 4002 || !hole || v.newer {
		t.Fatalf("next %d, hole %v, newer %v", n, hole, v.newer)
	}
	if o, _ := s.countUnits(context.Background(), ci, ups, 6); !o.newer || len(o.runs) != 0 {
		t.Fatalf("seen from generation 6: %+v, want a newer generation and no unit", o)
	}
	for _, c := range []struct {
		runs []unitRange
		n    int
		hole bool
	}{{nil, 0, false}, {[]unitRange{{1, 5}}, 5, false}, {[]unitRange{{2, 5}}, 0, true}, {[]unitRange{{1, 2}, {4, 4}}, 2, true}} {
		if n, hole := (unitView{runs: c.runs}).next(); n != c.n || hole != c.hole {
			t.Errorf("%v: next %d hole %v, want %d %v", c.runs, n, hole, c.n, c.hole)
		}
	}
	if _, err := s.countUnits(context.Background(), ci, ups, 7); err != nil {
		t.Fatal(err)
	}
	// the part on one replica only is not counted without evidence; the cache keeps committed parts and
	// drops the names a later lookup no longer shows (merged away)
	cs := s.cell(cellKey{ci.partition, ci.day, ci.shard})
	if !cs.committed["a"] || !cs.committed["d"] {
		t.Fatalf("committed %v", cs.committed)
	}
	if _, err := s.countUnits(context.Background(), ci, ups[:2], 7); err != nil {
		t.Fatal(err)
	}
	if len(cs.committed) != 1 || !cs.committed["a"] {
		t.Fatalf("not pruned: %v", cs.committed)
	}
}
