package sink

import (
	"context"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"
)

// gatedCH is the backend of the late sender. Its INSERT number hold does not reach the server until release is closed;
// with drop, the INSERT before it commits to raw and its rollup pushes die.
type gatedCH struct {
	*genCH
	drop          bool
	hold          int32
	calls         atomic.Int32
	held, release chan struct{}
}

func (g *gatedCH) Insert(ctx context.Context, req InsertRequest) error {
	n := g.calls.Add(1)
	if g.drop && n == g.hold-1 {
		req.dropMV = true
	}
	if n == g.hold {
		close(g.held)
		<-g.release
	}
	return g.fakeCH.Insert(ctx, req)
}

// unlogged is the backend of the other process: the server logs no longer say which INSERT made the parts it finds.
type unlogged struct{ *genCH }

func (unlogged) PartOrigins(context.Context, int, []string, []string, time.Duration) ([]PartOrigin, string, error) {
	return nil, "leaf without token: the logs are lost", nil
}

// The rollup rebuild of an hour, Connect running, against the latest sender there is: one still at its identical re-send
// after another process committed the rows. Either the sender of the INSERT itself (raw committed, the pushes died, its
// attempts refused for a while) or a process healing several parts whose pushes died. The other process finds the rows,
// the server logs being lost, and commits without a heal. A rebuild right after the hour's end and the commit comes
// before the late push, which then counts the rows twice; the rebuild by the rule, max(60 min, window) after the commit,
// comes after it. Drawn per seed: the rows' second within the hour's last five minutes, how long the sender is refused
// (5 to 9.5 min), the moment of the early rebuild between commit and retry.
func TestHourRebuildBeforeTheLateSender(t *testing.T) {
	const seeds, parts = 250, 4
	for _, heal := range []bool{false, true} {
		for _, early := range []bool{false, true} {
			name := map[bool]string{false: "identical retry", true: "heal"}[heal] + "/" + map[bool]string{false: "rule", true: "early rebuild"}[early]
			t.Run(name, func(t *testing.T) {
				failed := 0
				for seed := range seeds {
					r := rand.New(rand.NewSource(int64(seed)))
					hourEnd := time.Unix(t0, 0).Add(time.Hour)
					at := hourEnd.Add(-time.Duration(1+r.Intn(300)) * time.Second)
					refused := 5*time.Minute + time.Duration(r.Int63n(int64(4*time.Minute+30*time.Second)))
					frac := r.Float64()
					if lateSenderRun(t, at, hourEnd, refused, frac, heal, early, parts) {
						failed++
					}
					if t.Failed() {
						t.Fatalf("seed %d", seed)
					}
				}
				t.Logf("rollup above raw in %d of %d seeds", failed, seeds)
				if early && failed != seeds {
					t.Errorf("the early rebuild counted rows twice in %d of %d seeds only: the test does not see the 60 minutes", failed, seeds)
				}
				if !early && failed != 0 {
					t.Errorf("the rebuild by the rule left the rollup above raw in %d seeds", failed)
				}
			})
		}
	}
}

// lateSenderRun reports whether the rollup ends above raw.
func lateSenderRun(t *testing.T, at, hourEnd time.Time, refused time.Duration, frac float64, heal, early bool, parts int) bool {
	g := newGenEnv(t)
	rows := 5
	if heal {
		rows = 5 * parts
	}
	g.clock.ns.Store(at.UnixNano())
	held := &gatedCH{genCH: g.ch, held: make(chan struct{}), release: make(chan struct{})}
	if heal {
		g.f.dropMV = func(InsertRequest) bool { return true } // stored parts with their pushes lost
		for n := range parts {
			g.store(n, int64(5*n), int64(5*n+4), at.Unix())
		}
		g.f.dropMV = nil
		held.hold = 1 // the first re-send of the heal
	} else {
		held.drop, held.hold = true, 2 // the first attempt loses its pushes, the retry is refused
	}
	start := g.clock.Now()
	sender := func(be Backend) *Sink {
		s := New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Metrics: &countMetrics{}}, be)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		return s
	}
	write := func(s *Sink) error {
		_, err := s.Write(context.Background(), testBlock(0, 1, 0, int64(rows-1), at.Unix()))
		return err
	}
	a := sender(held)
	done := make(chan error, 1)
	go func() { done <- write(a) }()
	select {
	case <-held.held:
	case err := <-done:
		t.Fatalf("the sender ended without a second send: %v", err)
	}
	sent := g.insertCalls()
	if err := write(sender(unlogged{g.ch})); err != nil {
		t.Fatal(err)
	}
	if n := g.insertCalls(); n != sent {
		t.Fatalf("the other process sent %d INSERTs: it must commit what it found", n-sent)
	}
	committed, retry := g.clock.Now(), start.Add(refused)
	rebuild := committed.Add(max(time.Hour, time.Hour /* the shipped window */))
	if early {
		from := committed
		if hourEnd.After(from) {
			from = hourEnd
		}
		rebuild = from.Add(time.Duration(frac * float64(retry.Sub(from))))
	}
	if !retry.After(committed) || (early && !rebuild.Before(retry)) || (!early && !rebuild.After(retry)) {
		t.Fatalf("commit %v, rebuild %v, retry %v", committed, rebuild, retry)
	}
	advance := func(to time.Time) { g.clock.Add(to.Sub(g.clock.Now())) }
	doRebuild := func() { g.f.rebuildHour(at.Unix() / 3600) }
	if early {
		advance(rebuild)
		doRebuild()
	}
	advance(retry)
	close(held.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !early {
		advance(rebuild)
		doRebuild()
	}
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	above := 0
	for o := range rows {
		switch n := g.f.rollup[0][identity{0, int64(o), at.Unix()}]; {
		case n > 1:
			above++
		case n == 0:
			t.Errorf("the rollup does not count row %d", o)
		}
	}
	if above != 0 && above != rows { // every part the late sender pushes: the rebuild had counted each from raw
		t.Errorf("%d of %d rows counted twice", above, rows)
	}
	return above > 0
}
