package sink

import (
	"context"
	"testing"
	"time"
)

// refusingCH refuses every INSERT of the sink under test (the server is not reached) and records when each was tried.
type refusingCH struct {
	*genCH
	window int // replicated_deduplication_window_seconds as the topology shows it
	tried  []time.Time
	tokens map[string]bool
}

func (r *refusingCH) Insert(_ context.Context, req InsertRequest) error {
	r.tried = append(r.tried, r.fakeCH.clock.Now())
	r.tokens[req.Token] = true
	return errTrouble
}

func (r *refusingCH) Check(ctx context.Context) (Topology, error) {
	t, err := r.genCH.Check(ctx)
	t.DedupWindowSeconds = r.window
	return t, err
}

// How long after a row's INSERT may a heal still re-send it? Several young parts are healed one after another, each
// re-send refused for identical_retry_timeout; the age guard ends it before creation + window - clockSkew. So the rebuild
// rule of 60 minutes holds for the shipped window of one hour, and not for a longer one (pinned here: the rule must then
// wait the window). Pins the heal's age guard as of this branch: a later guard before every retry only shortens it.
func TestHealReSendEndsWithinTheWindow(t *testing.T) {
	for _, window := range []time.Duration{time.Hour, 2 * time.Hour} {
		t.Run(window.String(), func(t *testing.T) {
			g := newGenEnv(t)
			g.f.dropMV = func(InsertRequest) bool { return true } // raw committed, the rollup pushes lost
			const parts = 8
			created := g.clock.Now()
			for n := range parts {
				g.store(n, int64(5*n), int64(5*n+4), t0)
			}
			g.f.dropMV = nil
			r := &refusingCH{genCH: g.ch, window: int(window / time.Second), tokens: map[string]bool{}}
			s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Metrics: &countMetrics{}}, r)
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			g.write(s, 1, span{0, 5*parts - 1})
			if len(r.tried) == 0 {
				t.Fatal("no heal tried a re-send")
			}
			last := r.tried[len(r.tried)-1].Sub(created)
			t.Logf("window %v: %d of %d parts re-sent, %d attempts, the last one %v after the parts' INSERT", window, len(r.tokens), parts, len(r.tried), last)
			if last >= window-clockSkew {
				t.Errorf("an attempt started %v after the INSERT, not before window - clockSkew = %v", last, window-clockSkew)
			}
			if window == time.Hour && (len(r.tokens) < 3 || last < 30*time.Minute) {
				t.Errorf("the test does not reach the bound: %d parts re-sent, last attempt after %v", len(r.tokens), last)
			}
			if window > time.Hour && last <= time.Hour {
				t.Errorf("with a window of %v the last attempt came after %v only: the exception to the 60 minutes is not shown", window, last)
			}
		})
	}
}
