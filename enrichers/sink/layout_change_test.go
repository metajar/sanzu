package sink

import (
	"context"
	"fmt"
	"math/rand"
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

var layoutChanges = []struct {
	name    string
	old, to []int
}{
	{"a shard added", []int{1}, []int{1, 1}},
	{"weights only", []int{1, 1}, []int{1, 3}},
}

// Connect stops with lag: rows that are stored and not committed are delivered again after the change, in other batches
// and with new rows behind them. The new process waits for usable_from and for nothing else.
func TestLayoutChangeWithLag(t *testing.T) {
	for _, c := range layoutChanges {
		t.Run(c.name, func(t *testing.T) {
			e := newChangeEnv(t, 1, 2, 2, c.old)
			old, _, err := e.process()
			if err != nil {
				t.Fatal(err)
			}
			e.write(old, 1, span{0, 9}, span{10, 24}, span{25, 39}) // committed up to 4
			old.Close()
			e.clock.Add(2 * time.Minute)
			e.layout(c.to)
			e.raise(15 * time.Minute)
			usable := e.clock.Now().Add(15 * time.Minute)
			s, m, err := e.process()
			if err != nil {
				t.Fatalf("after the raise it does not start: %v", err)
			}
			var first time.Time
			e.g().beforeInsert = func(InsertRequest) {
				if first.IsZero() {
					first = e.clock.Now()
				}
			}
			e.write(s, 1, span{5, 17}, span{18, 33}, span{34, 59})
			if first.Before(usable) {
				t.Errorf("sent at %s, the generation is usable from %s", first, usable)
			}
			if late := e.clock.Now().Sub(usable); late > time.Minute {
				t.Errorf("done %s after usable_from: something else held it", late)
			}
			if m.maxBlocked(ReasonGeneration) == 0 {
				t.Error("the wait for usable_from does not show in the gauge")
			}
			for r := range m.blockedMax {
				if r != ReasonGeneration && m.maxBlocked(r) > 0 {
					t.Errorf("held for %s, %v s", r, m.maxBlocked(r))
				}
			}
			if m.already.Load() != 35 || m.inserted.Load() != 20 || m.rollupsUnver.Load() != 0 {
				t.Errorf("already %d, inserted %d, unverified %d; want 35, 20, 0", m.already.Load(), m.inserted.Load(), m.rollupsUnver.Load())
			}
			e.exact(59, nil)
		})
	}
}

// The raise is left out: Connect does not start and nothing is sent.
func TestLayoutChangeWithoutTheRaise(t *testing.T) {
	for _, c := range layoutChanges {
		t.Run(c.name, func(t *testing.T) {
			e := newChangeEnv(t, 1, 2, 2, c.old)
			old, _, err := e.process()
			if err != nil {
				t.Fatal(err)
			}
			e.write(old, 1, span{0, 9}, span{10, 39})
			old.Close()
			n := e.insertCalls()
			e.layout(c.to)
			for range 5 { // Connect tries again
				e.clock.Add(10 * time.Minute)
				if _, _, err := e.process(); err == nil {
					t.Fatal("it starts")
				}
			}
			if got := e.insertCalls(); got != n {
				t.Errorf("%d INSERTs after the change", got-n)
			}
			e.exact(39, nil)
		})
	}
}

// cutOff: old's INSERT of the rows commits raw, and Connect is gone before it knows. pushed: the rollups got them too.
func (e *changeEnv) cutOff(old *Sink, seq uint64, sp span, pushed bool) {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.ch.after = func(error) error { cancel(); old.Close(); return context.Canceled }
	if !pushed {
		e.f.dropMV = func(InsertRequest) bool { return true }
	}
	n := e.insertCalls()
	if _, err := old.Write(ctx, testBlock(0, seq, sp.from, sp.to, t0)); err == nil {
		e.t.Fatal("the cut INSERT was acknowledged")
	}
	e.ch.after, e.f.dropMV = nil, nil
	if got := e.insertCalls() - n; got != 1 {
		e.t.Fatalf("%d INSERTs, want the one that is cut", got)
	}
}

// The last INSERT of the old process has an unknown outcome. Raw is exact in every case. Rollups that did not get its
// rows stay short: the new process cannot repair them (the token is of another layout). It counts them only if it looks
// within 10 minutes (ConfirmAge) of the INSERT; after that nothing says so. That is why verify_rollups.sh is the last of
// layoutSteps.
func TestLayoutChangeAfterACutInsert(t *testing.T) {
	for _, c := range []struct {
		name    string
		pushed  bool
		after   time.Duration
		counted bool
	}{
		{"rollups complete", true, 2 * time.Minute, false},
		{"rollups short, 2 min", false, 2 * time.Minute, true},
		{"rollups short, 30 min", false, 30 * time.Minute, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newChangeEnv(t, 1, 2, 2, []int{1})
			old, _, err := e.process()
			if err != nil {
				t.Fatal(err)
			}
			e.write(old, 1, span{0, 24})
			e.cutOff(old, 2, span{25, 39}, c.pushed)
			e.layout([]int{1, 1})
			e.raise(0)
			e.clock.Add(c.after)
			s, m, err := e.process()
			if err != nil {
				t.Fatal(err)
			}
			e.write(s, 1, span{20, 30}, span{31, 59})
			e.exact(59, func(o int64) bool { return !c.pushed && o >= 25 && o <= 39 })
			if got := m.rollupsUnver.Load() > 0; got != c.counted {
				t.Errorf("rollups_unverified %d, counted: want %v", m.rollupsUnver.Load(), c.counted)
			}
			t.Logf("unverified %d, heals %v", m.rollupsUnver.Load(), m.heals)
		})
	}
}

// Small random cases of TestLayoutChangeWithLag: where Kafka's offset was, the blocks before and after, 1 or 2 replicas,
// and a replica of shard 1 that is silent for a while.
func TestLayoutChangeRandom(t *testing.T) {
	spans := func(r *rand.Rand, from, to int64) (out []span) {
		for from <= to {
			end := min(to, from+r.Int63n(25))
			out = append(out, span{from, end})
			from = end + 1
		}
		return out
	}
	silent := 0
	for seed := int64(1); seed <= 300; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := layoutChanges[r.Intn(len(layoutChanges))]
		replicas, stored := 1+r.Intn(2), int64(1+r.Intn(80))
		committed, last := r.Int63n(stored+1), stored+r.Int63n(40)
		ok := t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			e := newChangeEnv(t, seed, replicas, 2, c.old)
			old, _, err := e.process()
			if err != nil {
				t.Fatal(err)
			}
			e.write(old, 1, spans(r, 0, stored-1)...)
			old.Close()
			e.layout(c.to)
			e.raise(time.Duration(r.Intn(16)) * time.Minute)
			e.clock.Add(time.Duration(r.Intn(20)) * time.Minute)
			s, _, err := e.process()
			if err != nil {
				t.Fatal(err)
			}
			if r.Intn(2) == 0 {
				silent++
				setDown(e.handoffEnv, e.f.reps[0][r.Intn(replicas)], time.Duration(1+r.Intn(20))*time.Minute)
			}
			e.write(s, 1, spans(r, committed, last)...)
			e.exact(last, nil)
		})
		if !ok {
			t.Fatalf("%s, %d replicas, %d stored, committed %d, last %d", c.name, replicas, stored, committed, last)
		}
	}
	if silent < 100 {
		t.Errorf("only %d cases with a silent replica", silent)
	}
}
