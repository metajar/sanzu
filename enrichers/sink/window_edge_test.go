package sink

import (
	"context"
	"testing"
	"time"
)

// noWindow hides the fake's WindowBackend: the sink without the window-edge guard.
type noWindow struct{ Backend }

// The window-edge guard (window.go; design 3.3, 3.5). A claim's rows are written, then deleted by an
// operator (its deduplication records stay: a ghost), and replayed by a new process 65 min later, when
// one table has dropped the record and the other has not (each table evicts on its own: here one table's
// cleanup runs 10 min late). The replay sends under the same token, index 0.
//   - raw kept the record, the rollup lost it: raw deduplicates the probe, the rollup stores it, the claim
//     climbs to index 1 and both store it: the rollup counts the rows twice.
//   - raw lost it, the rollup kept it: raw stores, the rollup deduplicates: the rollup is short.
//
// Without the guard the rollup is wrong (failing first); with it the claim holds until neither table holds
// the record, and every table counts the rows once. The first writer's steady-state INSERT reads only the
// unit cache (no token or Keeper read).
func TestWindowEdgeGuard(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lag     []time.Duration // per table (raw, rollup): how late its cleanup drops a record
		unguard int             // rollup copies of each row without the guard
		climbs  int64           // ghost climbs without the guard
	}{
		{"raw kept the record, the rollup lost it", []time.Duration{10 * time.Minute, 0}, 2, 1},
		{"raw lost the record, the rollup kept it", []time.Duration{0, 10 * time.Minute}, 0, 0},
	} {
		for _, guarded := range []bool{false, true} {
			name := tc.name + "/without the guard"
			if guarded {
				name = tc.name + "/with the guard"
			}
			t.Run(name, func(t *testing.T) {
				e := newHandoffEnv()
				dumpOnFailure(t, e)
				e.f.winSec, e.f.evictLag = time.Hour, tc.lag
				var be Backend = e.f
				if !guarded {
					be = noWindow{e.f}
				}
				start := func(m *countMetrics) *Sink {
					w := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, be)
					if err := w.Start(context.Background()); err != nil {
						t.Fatal(err)
					}
					return w
				}
				m1 := &countMetrics{}
				w1 := start(m1)
				if _, err := writeSpans(w1, 1, span{3, 6}); err != nil {
					t.Fatal(err)
				}
				w1.Close()
				if guarded && (m1.windowRead("units") != 1 || m1.windowRead("token") != 0 || m1.windowRead("edges") != 0) {
					t.Fatalf("steady state read units %d, token %d, edges %d times: want 1, 0, 0",
						m1.windowRead("units"), m1.windowRead("token"), m1.windowRead("edges"))
				}

				e.f.deleteRows(0, 3, 6)
				e.clock.Add(65 * time.Minute)

				m2 := &countMetrics{}
				w2 := start(m2)
				defer w2.Close()
				if _, err := writeSpans(w2, 1, span{3, 6}); err != nil {
					t.Fatal(err)
				}
				e.clock.Add(time.Hour)
				e.checkExactlyOnce(t, []span{{3, 6}}) // raw is exact either way

				want, climbs := 1, int64(0)
				if !guarded {
					want, climbs = tc.unguard, tc.climbs
				}
				e.f.mu.Lock()
				got := map[int64]int{}
				for id, n := range e.f.rollup[0] {
					if id.p == 0 {
						got[id.o] += n
					}
				}
				e.f.mu.Unlock()
				for o := int64(3); o <= 6; o++ {
					if got[o] != want {
						t.Errorf("rollup holds row %d %d times, want %d (all: %v)", o, got[o], want, got)
					}
				}
				if m2.ghostBumps.Load() != climbs {
					t.Errorf("climbed %d ghosts, want %d", m2.ghostBumps.Load(), climbs)
				}
				if guarded && (m2.windowRead("token") == 0 || m2.windowRead("edges") == 0) {
					t.Errorf("the replay read token %d, edges %d times: the guard did not look", m2.windowRead("token"), m2.windowRead("edges"))
				}
			})
		}
	}
}

// Well inside the window (a replay 5 min after the delete) every table holds the record: the guard lets
// the probe go, it is deduplicated everywhere and the claim climbs (exact, no hold). And while a replica's
// INSERT log cannot be read: before any complete read the claim holds (nothing is known of the cell's past
// INSERTs) and goes on once the replica answers; after one, a refresh that misses the replica keeps the
// cache and steady state goes on.
func TestWindowEdgeGuardInsideAndDark(t *testing.T) {
	t.Run("inside every window: probe and climb", func(t *testing.T) {
		e := newHandoffEnv()
		dumpOnFailure(t, e)
		e.f.winSec, e.f.evictLag = time.Hour, []time.Duration{10 * time.Minute, 0}
		m1 := &countMetrics{}
		w1 := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m1}, e.f)
		if err := w1.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := writeSpans(w1, 1, span{3, 6}); err != nil {
			t.Fatal(err)
		}
		w1.Close()
		e.f.deleteRows(0, 3, 6)
		e.clock.Add(5 * time.Minute)
		m2 := &countMetrics{}
		w2 := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m2}, e.f)
		if err := w2.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer w2.Close()
		start := e.clock.Now()
		if _, err := writeSpans(w2, 1, span{3, 6}); err != nil {
			t.Fatal(err)
		}
		if m2.ghostBumps.Load() != 1 || m2.windowRead("edges") == 0 {
			t.Fatalf("climbed %d ghosts after %d edge reads: want 1 climb after the guard looked", m2.ghostBumps.Load(), m2.windowRead("edges"))
		}
		if took := e.clock.Now().Sub(start); took > 10*time.Minute {
			t.Fatalf("the replay took %s: the guard held a probe every table deduplicates", took)
		}
		e.clock.Add(time.Hour)
		e.checkExactlyOnce(t, []span{{3, 6}})
	})
	t.Run("a replica's log dark", func(t *testing.T) {
		e := newHandoffEnv()
		dumpOnFailure(t, e)
		m := &countMetrics{}
		w := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, e.f)
		if err := w.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		// no complete read yet: holds until the log answers
		e.f.mu.Lock()
		e.f.logDark = true
		e.f.mu.Unlock()
		done := make(chan error, 1)
		go func() { _, err := writeSpans(w, 1, span{3, 6}); done <- err }()
		deadline := time.Now().Add(5 * time.Second)
		for m.windowRead("units") < 3 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		e.f.mu.Lock()
		calls := e.f.insertCalls
		e.f.logDark = false
		e.f.mu.Unlock()
		if calls != 0 {
			t.Fatalf("%d INSERTs before any complete read of the INSERT log", calls)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		// after a complete read: dark refreshes keep the cache, new indices go on
		e.f.mu.Lock()
		e.f.logDark = true
		e.f.mu.Unlock()
		for i := 0; i < 4; i++ {
			e.clock.Add(windowUsesTTL)
			lo := int64(7 + 4*i)
			if _, err := writeSpans(w, uint64(2+i), span{lo, lo + 3}); err != nil {
				t.Fatal(err)
			}
		}
		if m.windowRead("units_partial") < 4 || m.windowRead("token") != 0 {
			t.Fatalf("partial reads %d, token reads %d: want >= 4 and 0", m.windowRead("units_partial"), m.windowRead("token"))
		}
		e.clock.Add(time.Hour)
		e.checkExactlyOnce(t, []span{{3, 22}})
	})
}

// A shard without other INSERTs: its windows never move (each table evicts relative to its own newest
// record), so a near-edge hold would never clear by itself. The claim's rows (index 0, at T0) were deleted;
// another INSERT on the shard came at T0+55 min, then nothing. The replay at T0+56 min is near the edge.
//   - every table holds the same records: once that has held a whole cleanup period (300 s) with no new
//     record, the sets are frozen and the token's status is the same everywhere: the claim sends (raw and
//     the rollup deduplicate, it climbs) and every table counts the rows once.
//   - the rollup lost the record: the sets differ, the claim keeps holding; INSERTs on the shard move the
//     windows, raw drops the record too, and the claim stores the rows once everywhere.
func TestWindowEdgeGuardIdleShard(t *testing.T) {
	for _, symmetric := range []bool{true, false} {
		name := "same records everywhere: sends after the agreement"
		if !symmetric {
			name = "the rollup lost the record: holds until the windows move"
		}
		t.Run(name, func(t *testing.T) {
			e := newHandoffEnv()
			dumpOnFailure(t, e)
			e.f.winSec, e.f.evictByNewest = time.Hour, true
			newW := func(m *countMetrics) *Sink {
				w := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m}, e.f)
				if err := w.Start(context.Background()); err != nil {
					t.Fatal(err)
				}
				return w
			}
			w1 := newW(&countMetrics{})
			if _, err := writeSpans(w1, 1, span{3, 6}); err != nil {
				t.Fatal(err)
			}
			w1.Close()
			e.clock.Add(55 * time.Minute)
			other := bkey{0, ceDay, "other-partition-insert"}
			e.f.mu.Lock()
			e.f.register(0, other)
			e.f.register(1, other)
			e.f.mu.Unlock()
			e.f.deleteRows(0, 3, 6)
			if !symmetric {
				e.f.forget(1, bkey{0, ceDay, ceToken(0)})
			}
			e.clock.Add(time.Minute)

			m := &countMetrics{}
			w2 := newW(m)
			defer w2.Close()
			start := e.clock.Now()
			done := make(chan error, 1)
			go func() { _, err := writeSpans(w2, 1, span{3, 6}); done <- err }()
			if symmetric {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if held := e.clock.Now().Sub(start); held < windowCleanupMax {
					t.Fatalf("sent after %s: before a whole cleanup period of agreement", held)
				}
				if m.windowRead("agree") != 1 || m.ghostBumps.Load() != 1 {
					t.Fatalf("agreement sends %d, ghost climbs %d: want 1, 1", m.windowRead("agree"), m.ghostBumps.Load())
				}
			} else {
				// hold for 3 h of virtual time: no INSERT
				deadline := time.Now().Add(10 * time.Second)
				for e.clock.Now().Sub(start) < 3*time.Hour && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				e.f.mu.Lock()
				calls := e.f.insertCalls
				e.f.mu.Unlock()
				if e.clock.Now().Sub(start) < 3*time.Hour {
					t.Fatalf("the claim stopped holding after %s", e.clock.Now().Sub(start))
				}
				if calls != 1 || m.windowRead("agree") != 0 {
					t.Fatalf("%d INSERTs (want 1: the first writer's), %d agreement sends (want 0) while the record sets differ", calls, m.windowRead("agree"))
				}
				// an INSERT on the shard: the windows move, raw drops the record
				e.f.mu.Lock()
				now2 := bkey{0, ceDay, "later-insert"}
				e.f.register(0, now2)
				e.f.register(1, now2)
				e.f.mu.Unlock()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if m.ghostBumps.Load() != 0 {
					t.Fatalf("climbed %d ghosts, want 0 (the record was gone everywhere)", m.ghostBumps.Load())
				}
			}
			e.clock.Add(time.Hour)
			e.checkExactlyOnce(t, []span{{3, 6}})
			e.f.mu.Lock()
			got := map[int64]int{}
			for id, n := range e.f.rollup[0] {
				if id.p == 0 {
					got[id.o] += n
				}
			}
			e.f.mu.Unlock()
			for o := int64(3); o <= 6; o++ {
				if got[o] != 1 {
					t.Errorf("rollup holds row %d %d times, want 1 (all: %v)", o, got[o], got)
				}
			}
		})
	}
}
