package sink

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// unloggedBackend: no part_log row names the creator of the raw parts, and PartOrigins says so.
type unloggedBackend struct {
	ownBackend
	rowsErr error // PartRows fails
}

func (b *unloggedBackend) PartOrigins(ctx context.Context, day int, names, hosts []string, since time.Duration) ([]PartOrigin, string, error) {
	os, why, err := b.ownBackend.PartOrigins(ctx, day, names, hosts, since)
	for i, o := range os {
		os[i] = PartOrigin{Part: o.Part, Block: o.Block, Unlogged: "young"}
	}
	return os, why, err
}

func (b *unloggedBackend) PartRows(ctx context.Context, day int, p int32, block int64, r []string) ([]RawRow, []string, error) {
	if b.rowsErr != nil {
		return nil, nil, b.rowsErr
	}
	return b.ownBackend.PartRows(ctx, day, p, block, r)
}

// The raw part of the hand-over run of 2026-12-16: one part without a part_log row, counted 36 times as unverified
// while raw and the rollups were equal.
func TestRawPartWithoutALogRow(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name            string
		prep            func(e *ownEnv, b *unloggedBackend)
		ok, other, open int
	}{
		{"equal rollups", func(*ownEnv, *unloggedBackend) {}, 1, 0, 0},
		{"a rollup push without a log row", func(e *ownEnv, _ *unloggedBackend) { e.f.logs.mvParts = e.f.logs.mvParts[1:] }, 0, 0, 1},
		{"the creator is in no log", func(e *ownEnv, _ *unloggedBackend) { e.f.logs.queries = nil }, 0, 0, 1},
		{"only an INSERT with other rows is logged", func(e *ownEnv, _ *unloggedBackend) {
			for i := range e.f.logs.queries {
				e.f.logs.queries[i].qid = QueryID{Process: "cc", Seq: 1, Weights: []int{1}, Rows: RowSet{3, "0123456789abcdef"}}.String()
			}
			for i := range e.f.logs.mvParts {
				e.f.logs.mvParts[i].qid = e.f.logs.queries[0].qid
			}
		}, 0, 0, 1},
		{"its rows cannot be read", func(_ *ownEnv, b *unloggedBackend) { b.rowsErr = &IdentityError{HostName: "x"} }, 0, 0, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newOwnEnv(t)
			b := &unloggedBackend{ownBackend: ownBackend{e.f, e}}
			e.s.be = b
			e.other(t, 20)
			e.f.logs.parts = nil
			c.prep(e, b)
			ci := claimInfo{day: ceDay}
			for range 5 { // five claims meet the part
				if err := e.s.healStored(ctx, ci, nil, []string{fmt.Sprintf("p%d", e.f.parts[0].seq)}, 1, map[string]bool{}, e.clock.Now()); err != nil {
					t.Fatal(err)
				}
			}
			if ok, o, un := int(e.m.healCount(HealMVOK)), int(e.m.healCount(HealOtherInsert)), int(e.m.rollupsUnver.Load()); ok != c.ok || o != c.other || e.m.unchecked != c.open || un != c.other || e.m.healCount(HealNoLog) != 0 {
				t.Errorf("mv_ok %d, other_insert %d, unchecked %d, unverified %d, no_log %d; want %d, %d, %d, %d, 0", ok, o, e.m.unchecked, un, e.m.healCount(HealNoLog), c.ok, c.other, c.open, c.other)
			}
		})
	}
	t.Run("one count per block and process", func(t *testing.T) {
		e := newOwnEnv(t)
		e.other(t, 20)
		block := int64(e.f.parts[0].seq)
		e.f.logs = serverLogs{}
		judge := func(s *Sink, part string, block int64, partition int32) {
			t.Helper()
			if err := s.judgeUnlogged(ctx, claimInfo{day: ceDay, partition: partition}, PartOrigin{Part: part, Block: block, Unlogged: "young"}); err != nil {
				t.Fatal(err)
			}
		}
		for p := range int32(3) { // claims of three partitions meet the block, under its own name and a mutated one
			judge(e.s, "20261210_1_1_0", block, p)
			judge(e.s, "20261210_1_1_0_9", block, p)
		}
		if e.m.unchecked != 1 {
			t.Errorf("unchecked %d, want 1", e.m.unchecked)
		}
		judge(e.s, "20261210_2_2_0", block+1, 0)
		if e.m.unchecked != 2 {
			t.Errorf("a second block: unchecked %d, want 2", e.m.unchecked)
		}
		e.s.otherSeen = nil // a new process
		judge(e.s, "20261210_1_1_0", block, 0)
		if e.m.unchecked != 3 {
			t.Errorf("a new process: unchecked %d, want 3", e.m.unchecked)
		}
	})
	t.Run("two INSERTs, the rollups have the other one's rows", func(t *testing.T) {
		e := newOwnEnv(t)
		e.s.be = &unloggedBackend{ownBackend: ownBackend{e.f, e}}
		e.inGap(func() { e.other(t, 15) })
		e.write(t, 1, 0, 20)
		e.f.logs.parts = nil
		if err := e.s.healStored(ctx, claimInfo{day: ceDay}, nil, []string{fmt.Sprintf("p%d", e.f.parts[0].seq)}, 1, map[string]bool{}, e.clock.Now()); err != nil {
			t.Fatal(err)
		}
		if e.m.healCount(HealOtherInsert) != 1 || e.m.rollupsUnver.Load() != 1 || e.m.unchecked != 0 {
			t.Errorf("other_insert %d, unverified %d, unchecked %d; want 1, 1, 0", e.m.healCount(HealOtherInsert), e.m.rollupsUnver.Load(), e.m.unchecked)
		}
	})
	t.Run("a judgement that was cut off is made later", func(t *testing.T) {
		e := newOwnEnv(t)
		b := &unloggedBackend{ownBackend: ownBackend{e.f, e}, rowsErr: errors.New("down")}
		e.s.be = b
		e.other(t, 20)
		e.f.logs.parts = nil
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		o := PartOrigin{Part: "p", Block: int64(e.f.parts[0].seq), Unlogged: "young"}
		if err := e.s.judgeUnlogged(stopped, claimInfo{day: ceDay}, o); err == nil {
			t.Fatal("no error")
		}
		b.rowsErr = nil
		if err := e.s.judgeUnlogged(ctx, claimInfo{day: ceDay}, o); err != nil || e.m.healCount(HealMVOK) != 1 {
			t.Errorf("%v, mv_ok %d", err, e.m.healCount(HealMVOK))
		}
	})
}

// The own check: no log names raw's creator. Only logs without a gap show that raw has the rows of the INSERTs they name.
func TestOwnCheckWithoutRawsCreator(t *testing.T) {
	for _, gap := range []int{0, 1} { // a server lost log rows in the period
		e := newOwnEnv(t)
		e.write(t, 1, 0, 20)
		e.f.logs.parts = nil
		if gap == 1 {
			e.f.logs.gone = append(e.f.logs.gone, goneRow{queryRow{replica: e.f.allReplicas()[0], at: e.clock.Now()}, "crash"})
		}
		e.after(time.Minute)
		e.want(t, "the first read does not reach back far enough", 0, 0, 1)
		for range 11 {
			e.after(time.Minute)
		}
		e.want(t, "after 12 min", 0, gap, 0)
	}
}
