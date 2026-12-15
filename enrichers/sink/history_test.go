package sink

import (
	"context"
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

// The shard of a logged INSERT is the one its token names, whichever server logged it: shard 1 used u0..u7 and
// shard 2 u0..u2 of the same partition and day, and all of them are logged on one server.
func TestHistoryTakesTheShardFromTheToken(t *testing.T) {
	for _, server := range []string{"ch-1-1", "ch-2-2"} {
		t.Run(server, func(t *testing.T) {
			clock := newVClock()
			clock.ns.Store(time.Unix(t0, 0).Add(time.Hour).UnixNano())
			e := &handoffEnv{clock: clock, f: newFake(clock, 1, 2, faultCfg{rollups: 1})}
			g := &genEnv{e, t, &genCH{fakeCH: e.f, gens: map[string]ReplicaGen{}, logAt: server}}
			a, _ := g.sink(Variant{})
			// of partition 0, shard 1 has the even offsets, shard 2 the odd ones
			g.write(a, 1, span{0, 1}, span{2, 3}, span{4, 5}, span{6, 6}, span{8, 8}, span{10, 10}, span{12, 12}, span{14, 14})
			a.Close()
			g.clock.Add(10 * time.Minute)

			b, _ := g.sink(Variant{})
			for shard, want := range []int{8, 3} {
				n, why, err := b.historyNext(context.Background(), claimInfo{partition: 0, day: ceDay, shard: shard}, 0)
				if n != want || why != "" || err != nil {
					t.Errorf("shard %d: %d units used (%q, %v), want %d", shard+1, n, why, err, want)
				}
			}
			g.write(b, 1, span{16, 17}) // neither shard holds
			sent := map[int]int{}
			for _, l := range g.ch.log[len(g.ch.log)-2:] {
				if l.replica != server {
					t.Fatalf("logged on %s, want %s", l.replica, server)
				}
				sent[l.ct.shard] = l.ct.n
			}
			if sent[1] != 8 || sent[2] != 3 {
				t.Errorf("sent under indices %v, want 8 for shard 1 and 3 for shard 2", sent)
			}
			b.Close()

			// shard 1 does not stop at shard 2's mark: without its units above u2 it holds
			g.f.mu.Lock()
			g.f.deleteWhere(true, func(p *fpart, r frow) bool { return p.shard == 0 && r.o >= 6 })
			g.f.mu.Unlock()
			g.clock.Add(10 * time.Minute)
			c, _ := g.sink(Variant{})
			g.write(c, 1, span{19, 19}) // shard 2 goes on
			g.start(c, 2, span{18, 18}).holds(time.Hour, ReasonUnitMissing)
		})
	}
}
