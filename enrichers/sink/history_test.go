package sink

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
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
				n, why, err := b.historyNext(context.Background(), claimInfo{partition: 0, day: ceDay, shard: shard}, 0, time.Time{})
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

// A server that does not answer the read of the INSERT log, of the claim's shard or of another, holds nothing and
// is not read again while it is silent. When it answers again, what it missed is read once, and counts.
func TestHistoryReadsWhatASilentServerMissedOnce(t *testing.T) {
	for _, server := range []string{"ch-1-2", "ch-2-1"} {
		t.Run(server, func(t *testing.T) {
			clock := newVClock()
			clock.ns.Store(time.Unix(t0, 0).Add(time.Hour).UnixNano())
			e := &handoffEnv{clock: clock, f: newFake(clock, 1, 2, faultCfg{rollups: 1})}
			g := &genEnv{e, t, &genCH{fakeCH: e.f, gens: map[string]ReplicaGen{}}}
			start := g.clock.Now()
			// only this server logged u5 of shard 1, an hour ago
			g.ch.log = append(g.ch.log, logRow{start.Add(-time.Hour), claimToken{day: ceDay, shard: 1, shards: 2, units: true, n: 5}, server, true})
			setDown(e, server, 30*time.Minute)
			w, m := g.sink(Variant{})
			ci := claimInfo{partition: 0, day: ceDay, shard: 0}
			next := func() int {
				t.Helper()
				n, why, err := w.historyNext(context.Background(), ci, 0, time.Time{})
				if why != "" || err != nil {
					t.Fatalf("at %s: held: %q, %v", g.clock.Now().Sub(start), why, err)
				}
				return n
			}
			next()
			first := len(g.ch.reads)
			for g.clock.Now().Sub(start) < 29*time.Minute { // a claim every 10 s
				if n := next(); n != 0 {
					t.Fatalf("%d units while the only server that logged them is silent", n)
				}
				g.clock.Add(10 * time.Second)
			}
			silent := g.ch.reads[first:]
			if len(silent) > 10 {
				t.Errorf("%d reads in 29 minutes, want at most one every %s", len(silent), historyTTL)
			}
			for _, q := range silent {
				if d := q.Until.Sub(q.Since); d > historyTTL+historyOverlap+time.Minute {
					t.Errorf("read %s again while the server is silent", d)
				}
			}
			if m.windowRead("units_partial") == 0 {
				t.Error("the partial reads were not counted")
			}

			back, n := len(g.ch.reads), 0
			for g.clock.Now().Sub(start) < 90*time.Minute {
				if n = next(); n == 0 && g.clock.Now().Sub(start) > 30*time.Minute+historyRedo+historyTTL {
					t.Fatalf("at %s the units it logged are still not seen", g.clock.Now().Sub(start))
				}
				g.clock.Add(10 * time.Second)
			}
			if n != 6 {
				t.Errorf("%d units used, want 6", n)
			}
			again := 0
			for _, q := range g.ch.reads[back:] { // the slice that holds the entry
				if !q.Since.After(start.Add(-time.Hour)) && q.Until.After(start.Add(-time.Hour)) {
					again++
				}
			}
			if again != 1 {
				t.Errorf("what the server missed was read %d times after it was back, want once", again)
			}
		})
	}
}

// The generation's number is no time: after a raise under a clock that ran ahead, or above such a number, it lies in
// the future. The history then still reaches back to the INSERTs under it, before the clock passes the number and
// after: the top unit is deleted without a raise, and a new process must hold, not use its index again.
func TestHistoryOfAGenerationFromTheFuture(t *testing.T) {
	for _, c := range []struct {
		name  string
		ahead time.Duration // the number, from the raise on
		later time.Duration // from the INSERTs to the new process
	}{
		{"before the clock reaches the number", 30 * 24 * time.Hour, 10 * time.Minute},
		{"after the clock passed the number", 2 * time.Hour, 2*time.Hour + 10*time.Minute},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := newGenEnv(t)
			now := g.clock.Now()
			g.raiseTo(uint32(now.Add(c.ahead).Unix()), now)
			a, _ := g.sink(Variant{})
			g.write(a, 1, span{0, 4}, span{5, 9})
			a.Close()
			g.f.mu.Lock()
			g.f.deleteWhere(true, func(_ *fpart, r frow) bool { return r.o >= 5 })
			g.f.mu.Unlock()
			g.clock.Add(c.later)
			before := g.insertCalls()
			b, _ := g.sink(Variant{})
			g.start(b, 1, span{5, 9}).holds(time.Hour, ReasonUnitMissing)
			if n := g.insertCalls() - before; n != 0 {
				t.Errorf("%d INSERTs sent, want none", n)
			}
		})
	}
}

// How far back the first read goes: to usable_from of the claim's generation, before which none of its INSERTs was
// sent; to the start of the day's margin when usable_from is not known, or is older.
func TestHistoryReadsBackToUsableFrom(t *testing.T) {
	day := time.Unix(t0, 0).UTC().Truncate(24 * time.Hour).Add(-historyDayMargin)
	for _, c := range []struct {
		name  string
		raise func(g *genEnv)
		want  func(now time.Time) time.Time // now: at the read
	}{
		{"no raise", func(*genEnv) {}, func(time.Time) time.Time { return day }},
		{"a normal raise", func(g *genEnv) { g.raise(15 * time.Minute); g.clock.Add(25 * time.Minute) },
			func(now time.Time) time.Time { return now.Add(-10*time.Minute - clockSkew) }},
		{"a number from the future", func(g *genEnv) {
			g.raiseTo(uint32(g.clock.Now().Add(30*24*time.Hour).Unix()), g.clock.Now())
			g.clock.Add(10 * time.Minute)
		}, func(now time.Time) time.Time { return now.Add(-10*time.Minute - clockSkew) }},
		{"usable_from not known", func(g *genEnv) { g.raiseTo(uint32(g.clock.Now().Unix()), time.Unix(0, 0)) },
			func(time.Time) time.Time { return day }},
		{"two replicas differ: the earlier one", func(g *genEnv) {
			now := g.clock.Now()
			g.raiseTo(uint32(now.Unix()), now, "ch-1-1")
			g.raiseTo(uint32(now.Unix()), now.Add(5*time.Minute), "ch-1-2")
			g.clock.Add(10 * time.Minute)
		}, func(now time.Time) time.Time { return now.Add(-10*time.Minute - clockSkew) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := newGenEnv(t)
			c.raise(g)
			now := g.clock.Now()
			w, _ := g.sink(Variant{})
			g.write(w, 1, span{0, 4})
			if len(g.ch.reads) == 0 {
				t.Fatal("the INSERT history was not read")
			}
			first := g.ch.reads[0].Since
			for _, q := range g.ch.reads {
				if q.Since.Before(first) {
					first = q.Since
				}
			}
			// the fake's clock moves by a few ms per call
			if d := first.Sub(c.want(now)); d < -time.Second || d > time.Second {
				t.Errorf("read back to %s, want %s", first.UTC(), c.want(now).UTC())
			}
		})
	}
}

// A read of the INSERT history that takes very long shows in the gauge the alert reads, and once in the log, also
// when every slice of it succeeds. One that takes as long as measured does not.
func TestHistorySlowReadShowsInTheGauge(t *testing.T) {
	const alert = 120 // seconds, SanzuSinkPartitionBlocked
	for _, c := range []struct {
		name  string
		cost  func(FinishedQuery) time.Duration
		fires bool
	}{
		// 144 s for 48 h of log: more than was measured for four shards at once
		{"as measured", func(q FinishedQuery) time.Duration { return q.Until.Sub(q.Since) / 1200 }, false},
		// every read succeeds, after 3 s however short the slice: they shrink to the smallest
		{"a slow server", func(FinishedQuery) time.Duration { return 3 * time.Second }, true},
	} {
		for _, back := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, a server is back: %v", c.name, back), func(t *testing.T) {
				g := newGenEnv(t)
				lc := &logCapture{}
				w, m := g.sink(Variant{}, func(cfg *Config) { cfg.Log = slog.New(lc) })
				next := func(day int) {
					t.Helper()
					if _, why, err := w.historyNext(context.Background(), claimInfo{partition: 0, day: day}, 0, time.Time{}); why != "" || err != nil {
						t.Fatalf("held: %q, %v", why, err)
					}
				}
				if back { // it was silent during the first read
					setDown(g.handoffEnv, "ch-1-2", 30*time.Minute)
					next(ceDay)
					g.clock.Add(31 * time.Minute)
				}
				before := len(g.ch.reads)
				g.ch.cost = func(q FinishedQuery) time.Duration {
					g.clock.Add(c.cost(q))
					w.report() // the most the gauge ever shows is at the end of a slice
					return 0
				}
				next(ceDay)
				if !c.fires { // replays of older days: reads of 72 s each, together longer than historyLong
					for day := 20260228; day > 20260223; day-- {
						next(day)
					}
				}
				var read time.Duration
				for _, q := range g.ch.reads[before:] {
					read += q.Until.Sub(q.Since)
				}
				if read < 30*time.Hour {
					t.Fatalf("read only %s of the log", read)
				}
				if sec := m.maxBlocked(ReasonUnitHistory); sec == 0 || (sec > alert) != c.fires {
					t.Errorf("the gauge reached %.0f s, the alert fires above %d; want it to fire: %v", sec, alert, c.fires)
				}
				warned := 0
				for _, r := range lc.recs {
					if strings.Contains(r, "takes long") {
						warned++
						t.Log(r)
					}
				}
				if want := map[bool]int{true: 1}[c.fires]; warned != want {
					t.Errorf("%d WARN lines, want %d", warned, want)
				}
				if w.isBlocked(0) {
					t.Error("still blocked after the read")
				}
			})
		}
	}
}

// The reads of new entries during a hold for another reason leave its gauge alone: the alert on it must go on.
func TestHistoryReadsKeepTheGaugeOfAHold(t *testing.T) {
	g := newGenEnv(t)
	w, _ := g.sink(Variant{})
	g.write(w, 1, span{0, 4}, span{5, 9})
	g.f.mu.Lock()
	g.f.deleteWhere(true, func(_ *fpart, r frow) bool { return r.o >= 5 })
	g.f.mu.Unlock()
	g.clock.Add(10 * time.Minute)
	b, _ := g.sink(Variant{})
	reads := len(g.ch.reads)
	g.start(b, 1, span{5, 9}).holds(time.Hour, ReasonUnitMissing)
	g.ch.gmu.Lock()
	reads = len(g.ch.reads) - reads
	g.ch.gmu.Unlock()
	b.bmu.Lock()
	defer b.bmu.Unlock()
	if d := g.clock.Now().Sub(b.blocked[0].since); d < 55*time.Minute || reads < 15 {
		t.Errorf("the gauge shows %s after an hour with %d reads of the INSERT log", d, reads)
	}
}
