package sink

import (
	"context"
	"testing"
	"time"
)

// The shard count (or a weight) changes between a crash and the redelivery: rows stored on shard 1 now belong to
// shard 2 (partition 0 of two shards: the odd offsets). A committed copy on any shard counts as stored.

type reshard struct {
	*testing.T
	clock *vclock
	f     *fakeCH
}

// newReshard stores the rows from..to on shard 1, as a process with one shard did.
func newReshard(t *testing.T, from, to int64, prep func(f *fakeCH)) *reshard {
	e := &reshard{T: t, clock: newVClock()}
	e.f = newFake(e.clock, 1, 2, faultCfg{rollups: 1})
	if prep != nil {
		prep(e.f)
	}
	blk := testBlock(0, 1, from, to, t0)
	var rows []*Row
	for i := range blk.Rows {
		rows = append(rows, &blk.Rows[i])
	}
	err := e.f.Insert(context.Background(), InsertRequest{Rows: rows, Token: UnitToken("flows-raw", 0, ceDay, 0, 0, 0, 1), Unit: 1, Partition: 0, Day: ceDay, Shard: 0})
	if err != nil && prep == nil {
		t.Fatal(err)
	}
	e.clock.Add(time.Minute)
	return e
}

func (e *reshard) sink() (*Sink, *countMetrics) {
	var s *Sink
	var m *countMetrics
	s, m = newTestSink(e.T, e.f, e.clock, func(c *Config) {
		c.HealLogWait = time.Second
		c.Sleep = func(ctx context.Context, d time.Duration) error {
			err := e.clock.Sleep(ctx, d)
			if s != nil {
				s.report() // the blocked gauge, during a wait
			}
			return err
		}
	})
	return s, m
}

func (e *reshard) redeliver(s *Sink, from, to int64) {
	e.Helper()
	if failed, err := writeSpans(s, 1, span{from, to}); err != nil || len(failed) > 0 {
		e.Fatalf("failed %v, err %v", failed, err)
	}
}

// check: every row from..to is stored once over all shards, in raw and (unless short) in the rollup.
func (e *reshard) check(from, to int64, short bool) {
	e.Helper()
	e.f.mu.Lock()
	defer e.f.mu.Unlock()
	e.f.sweep()
	n := map[int64]int{}
	for _, p := range e.f.parts {
		if p.visibleAt != nil {
			for _, r := range p.rows {
				n[r.o]++
			}
		}
	}
	for o := from; o <= to; o++ {
		if n[o] != 1 {
			e.Errorf("raw holds row %d %d times, want once", o, n[o])
		}
		if r := e.f.rollup[0][identity{0, o, t0}]; r != 1 && !(short && r == 0) {
			e.Errorf("the rollup counts row %d %d times", o, r)
		}
	}
}

func TestShardAddedBeforeRedelivery(t *testing.T) {
	e := newReshard(t, 0, 9, nil)
	s, m := e.sink()
	start := e.clock.Now()
	e.redeliver(s, 0, 9)
	e.check(0, 9, false)
	if m.already.Load() != 10 || m.foreign.Load() != 0 || m.settles.Load() != 0 || m.rollupsUnver.Load() != 0 {
		t.Errorf("already %d, foreign %d, settles %d, unverified %d; want 10, 0, 0, 0", m.already.Load(), m.foreign.Load(), m.settles.Load(), m.rollupsUnver.Load())
	}
	if took := e.clock.Now().Sub(start); took > 10*time.Second {
		t.Errorf("took %s", took)
	}
}

// New rows beside the stored ones: shard 1's cell goes on after its own unit, shard 2's starts at 1. The unit on
// shard 1 does not count for shard 2.
func TestUnitsOfAnotherShardDoNotCount(t *testing.T) {
	e := newReshard(t, 0, 9, nil)
	s, _ := e.sink()
	e.redeliver(s, 0, 19)
	e.check(0, 19, false)
	e.f.mu.Lock()
	defer e.f.mu.Unlock()
	for _, p := range e.f.parts[1:] {
		if want := uint32(2 - p.shard); p.unit != want {
			t.Errorf("shard %d: unit %d, want %d", p.shard+1, p.unit, want)
		}
	}
}

// While no replica of shard 1 answers, "not stored" on shard 2 is no evidence that the row is stored nowhere.
func TestSilentOtherShardHoldsTheClaim(t *testing.T) {
	e := newReshard(t, 1, 1, nil)
	s, m := e.sink()
	for _, r := range e.f.reps[0] {
		e.f.down[r] = e.clock.Now().Add(5 * time.Minute)
	}
	start := e.clock.Now()
	e.redeliver(s, 1, 1) // shard 2's row
	e.check(1, 1, false)
	if took := e.clock.Now().Sub(start); took < 5*time.Minute {
		t.Errorf("resolved after %s, shard 1 was silent for 5 min", took)
	}
	if m.already.Load() != 1 || m.maxBlocked(ReasonVisibility) == 0 {
		t.Errorf("already %d, longest visible block %v s; want 1 and a block", m.already.Load(), m.maxBlocked(ReasonVisibility))
	}
}

// One silent replica of shard 1: Keeper says that the other one holds every part, so the claim goes on.
func TestOneSilentReplicaOfAnotherShard(t *testing.T) {
	e := newReshard(t, 1, 1, nil)
	s, m := e.sink()
	e.f.down[e.f.reps[0][1]] = e.clock.Now().Add(time.Hour)
	start := e.clock.Now()
	e.redeliver(s, 3, 3)
	e.check(3, 3, false)
	if took := e.clock.Now().Sub(start); took > time.Minute || m.inserted.Load() != 1 {
		t.Errorf("took %s, inserted %d; want seconds and 1", took, m.inserted.Load())
	}
}

// The part on shard 1 is not committed (Keeper lost in the commit). No token on shard 2 fences it: the claim waits
// until ClickHouse drops it, then stores the rows.
func TestUncommittedPartOnAnotherShard(t *testing.T) {
	e := newReshard(t, 1, 1, func(f *fakeCH) {
		f.script = func(InsertRequest) *scripted { f.script = nil; return &scripted{replica: "ch-1-1", unk319: true} }
	})
	gone := e.clock.Now().Add(3 * time.Minute)
	if len(e.f.parts) != 1 {
		t.Fatalf("%d parts, want the uncommitted one", len(e.f.parts))
	}
	e.f.parts[0].discardAt = gone
	s, m := e.sink()
	e.redeliver(s, 1, 1)
	e.check(1, 1, false)
	if e.clock.Now().Before(gone) || m.inserted.Load() != 1 {
		t.Errorf("resolved at %s, inserted %d; want after %s and 1", e.clock.Now(), m.inserted.Load(), gone)
	}
}

// The INSERT on shard 1 died before its rollup push. Its token is of another shard count: not healed, but counted.
func TestShortRollupOnAnotherShardIsCounted(t *testing.T) {
	e := newReshard(t, 0, 9, func(f *fakeCH) { f.dropMV = func(InsertRequest) bool { return true } })
	e.f.dropMV = nil
	s, m := e.sink()
	e.redeliver(s, 0, 9)
	e.check(0, 9, true)
	if m.rollupsUnver.Load() == 0 || m.healCount(HealForeign) == 0 {
		t.Errorf("unverified %d, %s %d; want both counted", m.rollupsUnver.Load(), HealForeign, m.healCount(HealForeign))
	}
}
