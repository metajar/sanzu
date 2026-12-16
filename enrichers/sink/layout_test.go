package sink

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
)

// changingCH: a backend whose cluster definition the test changes while the sink runs.
type changingCH struct {
	*genCH
	topo Topology
	err  error
}

func (c *changingCH) Check(context.Context) (Topology, error)    { return c.topo, c.err }
func (c *changingCH) Topology(context.Context) (Topology, error) { return c.topo, c.err }

func layoutTopo(weights ...int) Topology {
	t := Topology{Shards: len(weights), Weights: weights, Timezone: "UTC"}
	for i := range weights {
		t.Replicas = append(t.Replicas, []string{fmt.Sprintf("ch-%d-1", i+1), fmt.Sprintf("ch-%d-2", i+1)})
	}
	return t
}

type layoutEnv struct {
	*genEnv
	ch  *changingCH
	log *logCapture
}

func newLayoutEnv(t *testing.T, weights ...int) *layoutEnv {
	clock := newVClock()
	clock.ns.Store(time.Unix(t0, 0).Add(time.Hour).UnixNano())
	e := &handoffEnv{clock: clock, f: newFake(clock, 1, len(weights), faultCfg{rollups: 1})}
	g := &genEnv{e, t, &genCH{fakeCH: e.f, gens: map[string]ReplicaGen{}}}
	return &layoutEnv{genEnv: g, ch: &changingCH{genCH: g.ch, topo: layoutTopo(weights...)}, log: &logCapture{}}
}

func (e *layoutEnv) start(opts ...func(*Config)) *Sink {
	e.t.Helper()
	cfg := Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, TopologyRefresh: time.Minute, Log: slog.New(e.log)}
	for _, o := range opts {
		o(&cfg)
	}
	s := New(cfg, e.ch)
	e.t.Cleanup(s.Close)
	if err := s.Start(context.Background()); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *layoutEnv) refresh(s *Sink, weights ...int) {
	e.clock.Add(layoutRecheck)
	e.ch.topo = layoutTopo(weights...)
	s.refreshTopology()
}

func held(s *Sink) bool { return s.layoutHold() != "" && s.Healthy() != nil }
func free(s *Sink) bool { return s.layoutHold() == "" && s.Healthy() == nil }

// Two refreshes in a row with the same other layout stop the sending. The process keeps its layout: the claims under
// way were cut by it, and their retries carry its tokens.
func TestAnotherLayoutHolds(t *testing.T) {
	for _, c := range []struct {
		name    string
		old, to []int
	}{
		{"a shard added", []int{1}, []int{1, 1}},
		{"a shard removed", []int{1, 1}, []int{1}},
		{"weights only", []int{1, 1}, []int{1, 3}},
		{"the same share, other rows", []int{1, 1}, []int{2, 2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newLayoutEnv(t, c.old...)
			s := e.start()
			e.refresh(s, c.to...)
			if !free(s) {
				t.Fatalf("held after one answer: %q, %v", s.layoutHold(), s.Healthy())
			}
			e.refresh(s, c.to...)
			if !held(s) {
				t.Fatalf("not held after two: %q, %v", s.layoutHold(), s.Healthy())
			}
			if tp := s.topology(); tp.Shards != len(c.old) || !slices.Equal(tp.Weights, c.old) || len(tp.Replicas) != len(c.old) {
				t.Errorf("the running sink took over %+v", tp)
			}
			e.log.mu.Lock()
			all := strings.Join(e.log.recs, "\n")
			e.log.mu.Unlock()
			if strings.Count(all, "shard layout") != 1 || !strings.Contains(all, "clickhouse/raise_generation.sh") {
				t.Errorf("want one line that names the way out, got %q", all)
			}
		})
	}
}

// The ERROR is repeated every 5 minutes, not at every refresh.
func TestLayoutHoldIsLoggedAgain(t *testing.T) {
	e := newLayoutEnv(t, 1)
	s := e.start()
	for range 121 { // 20 min
		e.refresh(s, 1, 1)
	}
	e.log.mu.Lock()
	defer e.log.mu.Unlock()
	n := 0
	for _, r := range e.log.recs {
		if strings.Contains(r, "shard layout") {
			n++
		}
	}
	if n < 4 || n > 5 {
		t.Errorf("%d lines in 20 min, want one every 5 min", n)
	}
}

// What is no change of the layout, or not certain, stops nothing.
func TestLayoutNoWrongHold(t *testing.T) {
	for _, c := range []struct {
		name string
		run  func(e *layoutEnv, s *Sink)
	}{
		{"one wrong answer", func(e *layoutEnv, s *Sink) { e.refresh(s, 1); e.refresh(s, 1, 1); e.refresh(s, 1); e.refresh(s, 1, 1) }},
		{"two different wrong answers", func(e *layoutEnv, s *Sink) { e.refresh(s, 1); e.refresh(s, 1, 3); e.refresh(s, 1, 1) }},
		{"system.clusters cannot be read", func(e *layoutEnv, s *Sink) {
			e.ch.err = errors.New("no")
			for range 10 {
				e.refresh(s, 1, 1)
			}
			e.ch.err = nil
		}},
		{"a replica less, then one more", func(e *layoutEnv, s *Sink) {
			for _, reps := range [][]string{{"ch-1-1"}, {"ch-1-1", "ch-1-2", "ch-1-3"}} {
				tp := layoutTopo(1, 1)
				tp.Replicas[0] = reps
				e.ch.topo = tp
				for range 3 {
					e.clock.Add(layoutRecheck)
					s.refreshTopology()
				}
				if got := s.topology().Replicas[0]; !slices.Equal(got, reps) {
					e.t.Errorf("replicas %v, want %v", got, reps)
				}
			}
		}},
		{"nil weights are all 1", func(e *layoutEnv, s *Sink) {
			tp := layoutTopo(1, 1)
			tp.Weights = nil
			e.ch.topo = tp
			for range 3 {
				e.clock.Add(layoutRecheck)
				s.refreshTopology()
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newLayoutEnv(t, 1, 1)
			s := e.start()
			c.run(e, s)
			if !free(s) {
				t.Errorf("held: %q, %v", s.layoutHold(), s.Healthy())
			}
		})
	}
	// with one shard every row goes to it, whatever its weight
	e := newLayoutEnv(t, 1)
	s := e.start()
	e.refresh(s, 5)
	e.refresh(s, 5)
	if !free(s) {
		t.Errorf("one shard, another weight: held: %q", s.layoutHold())
	}
}

// After the first sight of another layout the reporter does not wait a whole TopologyRefresh for the second.
func TestLayoutIsReadAgainSoon(t *testing.T) {
	e := newLayoutEnv(t, 1)
	s := e.start()
	e.refresh(s, 1)
	if d := s.topologyEvery(); d != time.Minute {
		t.Errorf("the next refresh after %s, want the configured minute", d)
	}
	e.refresh(s, 1, 1)
	if d := s.topologyEvery(); d != layoutRecheck {
		t.Errorf("the next refresh after %s, want %s", d, layoutRecheck)
	}
}
