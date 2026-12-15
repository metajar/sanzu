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
