package sink

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// badRead: once on, every lookup fails with err.
type badRead struct {
	*genCH
	on  atomic.Bool
	err error
}

func (b *badRead) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	if b.on.Load() {
		b.clock.Add(time.Millisecond)
		return LookupResult{}, b.err
	}
	return b.genCH.Lookup(ctx, q)
}

// A read is retried for ever whatever its error is, so it holds the partition, and the gauge must show that. "Data" is
// a verdict on the rows of an INSERT; for a read it only says that ClickHouse keeps answering with such a code (a
// damaged part, a proxy's 400, a query a newer server rejects).
func TestAReadThatKeepsFailingShowsInTheGauge(t *testing.T) {
	for name, tc := range map[string]struct {
		err    error
		reason string
	}{
		"code 117":  {NewCHError(500, 117, "Code: 117. DB::Exception: Incorrect data"), ReasonTransient},
		"HTTP 400":  {NewCHError(400, 62, "Code: 62. DB::Exception: Syntax error"), ReasonTransient},
		"transient": {NewCHError(500, 209, "Code: 209. DB::Exception: timeout"), ReasonTransient},
		"config":    {NewCHError(500, 497, "Code: 497. DB::Exception: Not enough privileges"), ReasonConfig},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGenEnv(t)
			be := &badRead{genCH: g.ch, err: tc.err}
			s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Metrics: &countMetrics{}}, be)
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			be.on.Store(true)
			run := g.start(s, 1, span{0, 9})
			begin := g.clock.Now()
			for deadline := time.Now().Add(handoffStuck); g.clock.Now().Sub(begin) < 10*time.Minute; time.Sleep(100 * time.Microsecond) {
				if time.Now().After(deadline) {
					t.Fatal("the virtual clock stands still")
				}
			}
			if got := run.reason(); got != tc.reason {
				t.Errorf("after 10 min of failing lookups the gauge shows %q, want %q", got, tc.reason)
			}
			be.on.Store(false)
			run.ends()
			if s.isBlocked(0) {
				t.Error("still blocked after the claim ended")
			}
			g.checkExactlyOnce(t, []span{{0, 9}})
		})
	}
}
