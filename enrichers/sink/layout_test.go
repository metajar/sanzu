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
	// the INSERT log as LastLayouts reads it
	sent   []SentLayout
	logErr error
	asked  []LayoutQuery
}

func (c *changingCH) Insert(ctx context.Context, req InsertRequest) error {
	err := c.genCH.Insert(ctx, req)
	if ct, ok := parseClaimToken(req.Token); ok && ct.units && err == nil {
		at := c.clock.Now()
		c.gmu.Lock()
		defer c.gmu.Unlock()
		l := SentLayout{Gen: ct.gen, Shards: ct.shards, At: at}
		if q, ok := ParseQueryID(req.QueryID); ok {
			l.Weights = q.Weights
		}
		c.sent = append(c.sent, l)
	}
	return err
}

func (c *changingCH) LastLayouts(_ context.Context, q LayoutQuery) (out []SentLayout, err error) {
	c.gmu.Lock()
	defer c.gmu.Unlock()
	c.asked = append(c.asked, q)
	for _, l := range c.sent {
		if l.Gen == q.Gen && !l.At.Before(q.Since) && l.At.Before(q.Until) {
			out = append(out, l)
		}
	}
	return out, c.logErr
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
	s, err := e.tryStart(opts...)
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *layoutEnv) tryStart(opts ...func(*Config)) (*Sink, error) {
	cfg := Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, TopologyRefresh: time.Minute, Log: slog.New(e.log)}
	for _, o := range opts {
		o(&cfg)
	}
	s := New(cfg, e.ch)
	e.t.Cleanup(s.Close)
	return s, s.Start(context.Background())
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

// Claims read the topology again too (a replica they do not know), several at once: two answers within one moment are
// one sight of the layout.
func TestLayoutTwoAnswersAtOnceAreOne(t *testing.T) {
	e := newLayoutEnv(t, 1)
	s := e.start()
	e.refresh(s, 1, 1)
	for range 5 {
		s.refreshTopology()
	}
	if !free(s) {
		t.Fatal("held after answers within one moment")
	}
	e.refresh(s, 1, 1)
	if !held(s) {
		t.Error("not held 10 s later")
	}
}

// Review A2 (a): the old process still runs when one with the new layout starts. It does not start.
func TestStartUpRefusesAnotherLayout(t *testing.T) {
	for _, c := range []struct {
		name    string
		old, to []int
	}{
		{"a shard added", []int{1}, []int{1, 1}},
		{"a shard removed", []int{1, 1}, []int{1}},
		{"weights only", []int{1, 1}, []int{1, 3}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newLayoutEnv(t, 1, 1)
			e.ch.topo = layoutTopo(c.old...)
			a := e.start()
			e.write(a, 1, span{0, 9})
			e.clock.Add(30 * time.Hour) // also after a long stop
			e.ch.topo = layoutTopo(c.to...)
			_, err := e.tryStart()
			if err == nil {
				t.Fatal("it starts")
			}
			for _, want := range []string{"clickhouse/raise_generation.sh", "put the old layout back", layoutText(layoutOf(layoutTopo(c.old...))), layoutText(layoutOf(layoutTopo(c.to...)))} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			// the way out: the old layout starts, and after a raise the new one does
			e.ch.topo = layoutTopo(c.old...)
			e.start()
			e.raise(0)
			e.clock.Add(time.Minute)
			e.ch.topo = layoutTopo(c.to...)
			b := e.start()
			e.write(b, 1, span{10, 19})
			e.start() // and restarts
		})
	}
}

// A wrong refusal stops ingestion. None of these may be one.
func TestStartUpDoesNotRefuseWrongly(t *testing.T) {
	at := func(e *layoutEnv, ago time.Duration) time.Time { return e.clock.Now().Add(-ago) }
	for _, c := range []struct {
		name string
		prep func(e *layoutEnv)
		warn bool
	}{
		{"no INSERT yet", func(*layoutEnv) {}, false},
		{"the same layout", func(e *layoutEnv) { e.ch.sent = []SentLayout{{Shards: 2, Weights: []int{1, 1}, At: at(e, time.Hour)}} }, false},
		{"an older sink, the same count", func(e *layoutEnv) { e.ch.sent = []SentLayout{{Shards: 2, At: at(e, time.Hour)}} }, false},
		{"another layout before the own one", func(e *layoutEnv) {
			e.ch.sent = []SentLayout{{Shards: 1, Weights: []int{1}, At: at(e, time.Hour)}, {Shards: 2, Weights: []int{1, 1}, At: at(e, 30*time.Minute)}}
		}, false},
		{"another layout newer by less than the clocks differ", func(e *layoutEnv) {
			e.ch.sent = []SentLayout{{Shards: 1, Weights: []int{1}, At: at(e, 30*time.Second)}, {Shards: 2, Weights: []int{1, 1}, At: at(e, 70*time.Second)}}
		}, false},
		{"the same, across the first slice", func(e *layoutEnv) {
			e.ch.sent = []SentLayout{{Shards: 1, Weights: []int{1}, At: at(e, layoutSlices[0]-20*time.Second)}, {Shards: 2, Weights: []int{1, 1}, At: at(e, layoutSlices[0]+20*time.Second)}}
		}, false},
		{"another layout in an older generation", func(e *layoutEnv) {
			e.ch.sent = []SentLayout{{Gen: 0, Shards: 1, Weights: []int{1}, At: at(e, time.Hour)}}
			e.raise(0)
		}, false},
		{"a raise that may not be used yet", func(e *layoutEnv) { // claims wait for usable_from (R1)
			e.ch.sent = []SentLayout{{Shards: 1, Weights: []int{1}, At: at(e, time.Minute)}}
			e.raise(15 * time.Minute)
			e.clock.Add(time.Minute)
		}, false},
		{"the log cannot be read", func(e *layoutEnv) {
			e.ch.sent = []SentLayout{{Shards: 1, At: at(e, time.Hour)}}
			e.ch.logErr = errors.New("no")
		}, true},
		{"the only replica that shows the raise does not answer", func(e *layoutEnv) {
			e.ch.sent = []SentLayout{{Shards: 1, Weights: []int{1}, At: at(e, time.Hour)}}
			r := e.f.allReplicas()[0]
			e.raise(0, r)
			setDown(e.handoffEnv, r, time.Hour)
		}, true},
		{"no replica shows the generation", func(e *layoutEnv) {
			e.ch.sent = []SentLayout{{Shards: 1, At: at(e, time.Hour)}}
			for _, r := range e.f.allReplicas() {
				setDown(e.handoffEnv, r, time.Hour)
			}
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newLayoutEnv(t, 1, 1)
			c.prep(e)
			if _, err := e.tryStart(); err != nil {
				t.Errorf("refused: %v", err)
			}
			e.log.mu.Lock()
			defer e.log.mu.Unlock()
			if got := strings.Contains(strings.Join(e.log.recs, "\n"), "shard layout of earlier INSERTs"); got != c.warn {
				t.Errorf("WARN %v, want %v: %q", got, c.warn, e.log.recs)
			}
		})
	}
	// rows mode (the DLQ replay) has tokens of its own
	e := newLayoutEnv(t, 1, 1)
	e.ch.sent = []SentLayout{{Shards: 1, At: at(e, time.Hour)}}
	if _, err := e.tryStart(func(c *Config) { c.Mode = "rows" }); err != nil || len(e.ch.asked) > 0 {
		t.Errorf("rows mode: %v, %d reads", err, len(e.ch.asked))
	}
}

// How far the log is read: the first slice that has an INSERT ends it; after a raise not past usable_from.
func TestStartUpReadsLittleOfTheLog(t *testing.T) {
	e := newLayoutEnv(t, 1, 1)
	e.ch.sent = []SentLayout{{Shards: 2, At: e.clock.Now().Add(-5 * time.Minute)}}
	e.start()
	if len(e.ch.asked) != 1 {
		t.Errorf("%d reads with an INSERT 5 min ago, want 1", len(e.ch.asked))
	}
	e.ch.asked = nil
	e.raise(0)
	usable := e.clock.Now()
	e.clock.Add(3 * time.Hour)
	e.start()
	for _, q := range e.ch.asked {
		if q.Since.Before(usable.Add(-clockSkew - 2*time.Second)) {
			t.Errorf("read back to %s, the generation is usable from %s", q.Since, usable)
		}
	}
	e = newLayoutEnv(t, 1, 1)
	now := e.clock.Now()
	e.start()
	last := e.ch.asked[len(e.ch.asked)-1].Since
	if d := now.Sub(last); d < layoutBack-time.Minute || d > layoutBack+time.Minute {
		t.Errorf("an empty log was read back %s, want %s", d, layoutBack)
	}
	for i := 1; i < len(e.ch.asked); i++ {
		if !e.ch.asked[i].Until.Equal(e.ch.asked[i-1].Since) {
			t.Errorf("a gap or an overlap between %v and %v", e.ch.asked[i-1], e.ch.asked[i])
		}
	}
}

// A hold ends by itself when the own layout is back in two refreshes in a row and no INSERT was sent under another
// one meanwhile: what a restart would find.
func TestLayoutHoldEndsWithTheOldLayout(t *testing.T) {
	setup := func(t *testing.T) (*layoutEnv, *Sink) {
		e := newLayoutEnv(t, 1, 1)
		s := e.start()
		e.refresh(s, 1)
		e.refresh(s, 1)
		if !held(s) {
			t.Fatal("not held")
		}
		return e, s
	}
	t.Run("back", func(t *testing.T) {
		e, s := setup(t)
		e.refresh(s, 1, 1)
		s.refreshTopology()
		if !held(s) {
			t.Fatal("free after one sight")
		}
		if d := s.topologyEvery(); d != layoutRecheck {
			t.Errorf("the next refresh after %s", d)
		}
		e.refresh(s, 1, 1)
		if !free(s) {
			t.Errorf("still held: %q", s.layoutHold())
		}
	})
	t.Run("back and gone again", func(t *testing.T) {
		e, s := setup(t)
		for range 3 {
			e.refresh(s, 1, 1)
			e.refresh(s, 1)
		}
		if !held(s) {
			t.Error("free, the own layout never showed twice in a row")
		}
	})
	t.Run("another process sent under the other layout", func(t *testing.T) {
		e, s := setup(t)
		e.ch.sent = append(e.ch.sent, SentLayout{Shards: 1, Weights: []int{1}, At: e.clock.Now()})
		for range 5 {
			e.refresh(s, 1, 1)
		}
		if !held(s) {
			t.Error("free: rows of the other process can be stored twice")
		}
		e.raise(0)
		e.clock.Add(time.Minute)
		e.refresh(s, 1, 1)
		if !free(s) {
			t.Errorf("still held after a raise: %q", s.layoutHold())
		}
	})
	t.Run("the log cannot be read", func(t *testing.T) {
		e, s := setup(t)
		e.ch.logErr = errors.New("no")
		for range 5 {
			e.refresh(s, 1, 1)
		}
		if !held(s) {
			t.Error("free without knowing")
		}
		e.ch.logErr = nil
		e.clock.Add(time.Minute)
		e.refresh(s, 1, 1)
		if !free(s) {
			t.Errorf("still held: %q", s.layoutHold())
		}
	})
}

// A hold can last hours: after a check that did not free it the log is read again no sooner than after a minute
// (TopologyRefresh, if longer), however often the topology is refreshed.
func TestLayoutHoldReadsTheLogSeldom(t *testing.T) {
	for _, c := range []struct {
		name         string
		every, pause time.Duration
		prep         func(e *layoutEnv)
	}{
		{"not readable", time.Minute, time.Minute, func(e *layoutEnv) { e.ch.logErr = errors.New("no") }},
		{"sent by another", time.Minute, time.Minute, func(e *layoutEnv) {
			e.ch.sent = append(e.ch.sent, SentLayout{Shards: 1, Weights: []int{1}, At: e.clock.Now()})
		}},
		{"refreshed faster", 20 * time.Second, time.Minute, func(e *layoutEnv) { e.ch.logErr = errors.New("no") }},
		{"refreshed more slowly", 5 * time.Minute, 5 * time.Minute, func(e *layoutEnv) { e.ch.logErr = errors.New("no") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newLayoutEnv(t, 1, 1)
			s := e.start(func(cfg *Config) { cfg.TopologyRefresh = c.every })
			e.refresh(s, 1)
			e.refresh(s, 1)
			c.prep(e)
			e.refresh(s, 1, 1)
			n := len(e.ch.asked)
			e.refresh(s, 1, 1)
			if len(e.ch.asked) == n {
				t.Fatal("the log was not read")
			}
			n = len(e.ch.asked)
			if d := s.topologyEvery(); d != c.every {
				t.Errorf("the next refresh after %s, want %s", d, c.every)
			}
			for range c.pause/layoutRecheck - 1 {
				e.refresh(s, 1, 1)
				s.refreshTopology() // claims do too
			}
			if got := len(e.ch.asked) - n; got != 0 {
				t.Errorf("%d more reads within %s", got, c.pause)
			}
			e.refresh(s, 1, 1)
			if len(e.ch.asked) == n {
				t.Errorf("not read again after %s", c.pause)
			}
			if !held(s) {
				t.Error("free")
			}
		})
	}
}

// A start without the check is counted, so that it can be seen afterwards.
func TestStartUpCountsAnUnreadLayout(t *testing.T) {
	for _, c := range []struct {
		err  error
		want int
	}{{nil, 0}, {errors.New("no"), 1}} {
		e, m := newLayoutEnv(t, 1, 1), &countMetrics{}
		e.ch.logErr = c.err
		e.start(func(cfg *Config) { cfg.Metrics = m })
		if n := m.windowRead("layout_unread"); n != c.want {
			t.Errorf("log error %v: layout_unread counted %d times, want %d", c.err, n, c.want)
		}
	}
}

// LastLayouts reads the sink's query ids, which a forwarded INSERT has as its initial_query_id.
func TestLastLayouts(t *testing.T) {
	id := QueryID{Process: "0a1b", Seq: 1, Weights: []int{1, 3}, Rows: RowSet{N: 5, Hash: "00112233445566ff"}}.String()
	b := chReply(t, func(q string) string {
		for _, want := range []string{"initial_query_id", "type = 'QueryFinish'", "event_time >= toDateTime(100)", "event_time < toDateTime(200)", "'flows-raw:'", ":g7:"} {
			if !strings.Contains(q, want) {
				t.Errorf("no %s in %s", want, q)
			}
		}
		return `{"q":"` + id + `","s":"2","t":150}` + "\n" + `{"q":"sanzu-sink-0a1b-1","s":"1","t":"120"}` + "\n"
	})
	got, err := b.LastLayouts(context.Background(), LayoutQuery{Topic: "flows-raw", Gen: 7, Since: time.Unix(100, 0), Until: time.Unix(200, 0)})
	if err != nil || len(got) != 2 {
		t.Fatalf("%+v, %v", got, err)
	}
	if !slices.Equal(got[0].Weights, []int{1, 3}) || got[0].Shards != 2 || !got[0].At.Equal(time.Unix(150, 0)) || got[1].Weights != nil || got[1].Shards != 1 {
		t.Errorf("%+v", got)
	}
}

// The layout is changed while the group still has lag, then the generation is raised: rows stored by the old layout
// are delivered again, in other batches and with new ones between them. Every row is stored once.
func TestLayoutChangedWithLagAndARaise(t *testing.T) {
	for _, c := range []struct {
		name    string
		old, to []int
	}{
		{"a shard added", []int{1}, []int{1, 1}},
		{"weights only", []int{1, 1}, []int{1, 3}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newLayoutEnv(t, 1, 1)
			e.ch.topo = layoutTopo(c.old...)
			a := e.start()
			e.write(a, 1, span{0, 9}, span{10, 24}, span{25, 39}) // Kafka's offset stays at 5
			a.Close()
			e.clock.Add(10 * time.Minute)
			e.ch.topo = layoutTopo(c.to...)
			if _, err := e.tryStart(); err == nil {
				t.Fatal("it starts without a raise")
			}
			e.raise(0)
			e.clock.Add(time.Minute)
			m := &countMetrics{}
			b := e.start(func(cfg *Config) { cfg.Metrics = m })
			e.write(b, 1, span{5, 17}, span{18, 33}, span{34, 59})
			e.f.settle()
			(&reshard{T: t, clock: e.clock, f: e.f}).check(0, 59, false)
			if m.already.Load() != 35 || m.inserted.Load() != 20 {
				t.Errorf("already %d, inserted %d; want 35 (5..39) and 20", m.already.Load(), m.inserted.Load())
			}
		})
	}
}
