package sink

import (
	"context"
	"testing"
	"time"
)

// A change of the shard layout by the procedure of layoutSteps: Connect at 0, change the layout, raise the generation,
// start. shard_change_test.go has the same situation without generations.

// changeEnv: servers of every shard exist from the start; topo says which of them the cluster definition names.
type changeEnv struct {
	*layoutEnv
	rollups int
}

func newChangeEnv(t *testing.T, seed int64, replicas, rollups int, old []int) *changeEnv {
	clock := newVClock()
	clock.ns.Store(time.Unix(t0, 0).Add(time.Hour).UnixNano())
	e := &handoffEnv{clock: clock, f: newFakeR(clock, seed, 2, replicas, faultCfg{rollups: rollups})}
	g := &genEnv{e, t, &genCH{fakeCH: e.f, gens: map[string]ReplicaGen{}}}
	c := &changeEnv{&layoutEnv{genEnv: g, ch: &changingCH{genCH: g.ch}, log: &logCapture{}}, rollups}
	c.layout(old)
	return c
}

func (e *changeEnv) layout(w []int) {
	topo, err := e.f.Check(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	topo.Shards, topo.Weights, topo.Replicas = len(w), w, topo.Replicas[:len(w)]
	e.ch.topo = topo
}

// process starts a sink of its own that reports while it waits.
func (e *changeEnv) process(opts ...func(*Config)) (*Sink, *countMetrics, error) {
	var s *Sink
	m := &countMetrics{}
	s, err := e.tryStart(append([]func(*Config){func(c *Config) {
		c.Metrics = m
		c.Sleep = func(ctx context.Context, d time.Duration) error {
			err := e.clock.Sleep(ctx, d)
			if s != nil {
				s.report()
			}
			return err
		}
	}}, opts...)...)
	return s, m, err
}

// exact: every row 0..to is stored once over all shards, in raw and (unless short) in every rollup, and every INSERT
// carries the rows of its token's cell under its token's unit.
func (e *changeEnv) exact(to int64, short func(o int64) bool) {
	e.t.Helper()
	e.f.settle()
	e.f.mu.Lock()
	defer e.f.mu.Unlock()
	raw := map[int64]int{}
	for _, p := range e.f.parts {
		if p.visibleAt == nil {
			continue
		}
		ct, ok := parseClaimToken(p.token)
		if !ok || !ct.units || p.unit != uint32(ct.n)+1 || p.shard != ct.shard-1 || p.day != ct.day {
			e.t.Errorf("part of shard %d, unit %d, day %d under token %s", p.shard+1, p.unit, p.day, p.token)
		}
		for _, r := range p.rows {
			raw[r.o]++
		}
	}
	for o := int64(0); o <= to; o++ {
		if raw[o] != 1 {
			e.t.Errorf("raw holds row %d %d times, want once", o, raw[o])
		}
		for j := range e.rollups {
			want := 1
			if short != nil && short(o) {
				want = 0
			}
			if n := e.f.rollup[j][identity{0, o, t0}]; n != want {
				e.t.Errorf("rollup %d counts row %d %d times, want %d", j, o, n, want)
			}
		}
	}
	if len(raw) != int(to)+1 {
		e.t.Errorf("raw holds %d rows, want %d", len(raw), to+1)
	}
}

// A KNOWN LIMIT, NOT A GUARANTEE (review panel A, A2 (a)): two processes of different layouts at the same time store
// rows twice. The start-up check compares with INSERTs that are in the log; here the old process sends its first one of
// the generation only after the new process has started and looked its rows up. Their tokens differ (s1of1, s1of2), so
// nothing fences them. What protects is the procedure: Connect is at 0 before the layout changes (docs/delivery.md).
// This test says what happens today. If it fails because fewer rows are doubled, the limit has changed: correct the docs.
func TestKnownLimitTwoLayoutsAtOnceStoreTwice(t *testing.T) {
	e := newChangeEnv(t, 1, 2, 1, []int{1})
	old, _, err := e.process()
	if err != nil {
		t.Fatal(err)
	}
	e.layout([]int{1, 1})
	next, _, err := e.process()
	if err != nil {
		t.Fatalf("the log is empty, so there is nothing to refuse for: %v", err)
	}
	first := true
	e.g().beforeInsert = func(InsertRequest) { // the new process has looked up and sends
		if first {
			first = false
			e.write(old, 1, span{0, 39})
		}
	}
	e.write(next, 1, span{0, 39})
	e.f.settle()
	n := map[int64]int{}
	for _, reps := range e.f.reps {
		for id, c := range e.f.rawCount(reps[0]) {
			n[id.o] += c
		}
	}
	for o := int64(0); o < 40; o++ {
		want := 1
		if ShardOf(0, o, []int{1, 1}) == 0 { // stays on shard 1: the claim that was under way
			want = 2
		}
		if n[o] != want {
			t.Errorf("row %d stored %d times, today it is %d", o, n[o], want)
		}
	}
}

func (e *changeEnv) g() *genCH { return e.ch.genCH }
