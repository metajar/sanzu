package sink

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// A part's age is no evidence that it is committed. An INSERT whose Keeper commit was cut off by an outage leaves an
// Active part on one replica that Keeper does not list. While Keeper is away nothing removes it; once it is back the
// replica's part check detaches it, some seconds after system.zookeeper answers again.

// keeperOutage: Keeper does not answer until back. ClickHouse is up: lookups of the tables need no Keeper, INSERTs
// fail (the table is read-only), and so does everything that reads system.zookeeper.
type keeperOutage struct {
	*fakeCH
	back atomic.Int64 // unix nanos; 0: no outage
}

var errKeeperAway = NewCHError(500, 999, "Code: 999. Coordination::Exception: Connection loss (KEEPER_EXCEPTION)")

func (k *keeperOutage) out() bool { return k.clock.Now().UnixNano() < k.back.Load() }

func (k *keeperOutage) Insert(ctx context.Context, r InsertRequest) error {
	if k.out() {
		return NewCHError(500, 242, "Code: 242. DB::Exception: Table is in readonly mode (TABLE_IS_READ_ONLY)")
	}
	return k.fakeCH.Insert(ctx, r)
}

func (k *keeperOutage) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	if k.out() {
		return nil, nil, errKeeperAway
	}
	return k.fakeCH.Detail(ctx, q)
}

func (k *keeperOutage) PartStates(ctx context.Context, day, shard int, parts []string) ([]PartState, []string, error) {
	if k.out() {
		return nil, nil, errKeeperAway
	}
	return k.fakeCH.PartStates(ctx, day, shard, parts)
}

func (k *keeperOutage) KeeperParts(ctx context.Context, day, shard int) (KeeperView, bool, error) {
	if k.out() {
		return KeeperView{}, false, errKeeperAway
	}
	return k.fakeCH.KeeperParts(ctx, day, shard)
}

func (k *keeperOutage) DedupStats(ctx context.Context, shard int) ([]DedupStat, error) {
	if k.out() {
		return nil, errKeeperAway
	}
	return k.fakeCH.DedupStats(ctx, shard)
}

func (k *keeperOutage) DedupEdges(ctx context.Context, shard int) ([]DedupEdge, error) {
	if k.out() {
		return nil, errKeeperAway
	}
	return k.fakeCH.DedupEdges(ctx, shard)
}

func (k *keeperOutage) writer(t *testing.T) (*Sink, *countMetrics) {
	t.Helper()
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: k.clock.Now, Sleep: k.clock.Sleep, ReportInterval: -1, Metrics: m}, k)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, m
}

// cutOff: the next INSERT loses Keeper in its commit, which does not reach it. Keeper is back after outage, and the
// replica detaches the part detach later.
func (k *keeperOutage) cutOff(outage, detach time.Duration) {
	k.script = func(InsertRequest) *scripted {
		k.script = nil
		return &scripted{replica: "ch-1-1", unk319: true}
	}
	k.afterInsert = func(InsertRequest) { // f.mu held
		k.afterInsert = nil
		back := k.clock.Now().Add(outage)
		k.back.Store(back.UnixNano())
		k.parts[len(k.parts)-1].discardAt = back.Add(detach)
	}
}

func TestKeeperOutageLosesNoAcknowledgedRow(t *testing.T) {
	for _, tc := range []struct {
		name           string
		outage, detach time.Duration
	}{
		{"shorter than 10 min", 8 * time.Minute, 11 * time.Second},
		{"longer, the part check comes first", 12 * time.Minute, 5 * time.Second},
		{"longer, the sink asks first", 12 * time.Minute, 11 * time.Second},
		{"longer, the part check comes late", 12 * time.Minute, 6 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newHandoffEnv()
			k := &keeperOutage{fakeCH: e.f}
			k.cutOff(tc.outage, tc.detach)
			s, _ := k.writer(t)
			start := e.clock.Now()
			if failed, err := writeSpans(s, 1, span{0, 9}); err != nil || len(failed) > 0 {
				t.Fatalf("err %v, failures %v", err, failed)
			}
			if took, most := e.clock.Now().Sub(start), tc.outage+tc.detach+time.Minute; took > most {
				t.Errorf("the claim took %s, want it to end within %s: the part is gone", took, most)
			}
			if s.isBlocked(0) {
				t.Error("still blocked after the claim ended")
			}
			e.clock.Add(time.Hour)
			if _, err := writeSpans(s, 2, span{10, 19}); err != nil {
				t.Fatal(err)
			}
			e.checkExactlyOnce(t, []span{{0, 19}})
		})
	}
}

// Such a part's unit does not count either, and no other claim of the cell goes on beside it: it waits, visibly,
// until the part is gone or listed.
func TestOldUnlistedPartHoldsItsCell(t *testing.T) {
	for _, commits := range []bool{false, true} {
		e := newHandoffEnv()
		k := &keeperOutage{fakeCH: e.f}
		k.script = func(InsertRequest) *scripted { return &scripted{replica: "ch-1-1", unk319: true} }
		r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0)}
		blk := testBlock(0, 1, 50, 59, t0)
		for i := range blk.Rows {
			r.Rows = append(r.Rows, &blk.Rows[i])
		}
		if err := k.fakeCH.Insert(context.Background(), r); err == nil {
			t.Fatal("want the unknown outcome")
		}
		k.script = nil
		k.mu.Lock()
		k.parts[0].discardAt = time.Time{} // it stays until the test says so
		k.mu.Unlock()
		e.clock.Add(15 * time.Minute)
		s, _ := k.writer(t)
		g := &genEnv{handoffEnv: e, t: t}
		run := g.start(s, 1, span{0, 9})
		run.holds(20*time.Minute, ReasonVisibility)
		k.mu.Lock()
		if commits { // Keeper lists it after all
			k.parts[0].inKeeper = true
		} else {
			k.parts[0].discardAt = e.clock.Now()
		}
		k.mu.Unlock()
		run.ends()
		k.mu.Lock()
		unit := k.parts[len(k.parts)-1].unit
		k.mu.Unlock()
		if want := map[bool]uint32{false: 1, true: 2}[commits]; unit != want {
			t.Errorf("commits %v: the claim's rows have unit %d, want %d", commits, unit, want)
		}
	}
}

// The outage cuts an INSERT off between raw, which committed, and its rollups, and its sender stops. The claim's new
// owner sees the part at once, but can judge it only when Keeper is back, more than 10 minutes later. The part was
// young when the process first saw it: its rollups are healed while raw surely holds the deduplication record, and
// counted as unverified after that. They are never short in silence. If the creating INSERT's query id does not say
// which rows it had, the re-send goes out all the same, but its result is "not checked" and not "healed".
func TestRollupsCutOffByAKeeperOutageAreHealedOrCounted(t *testing.T) {
	for _, tc := range []struct {
		outage     time.Duration
		healed     bool
		unreadable bool // the query id does not carry the rows' fingerprint
	}{{5 * time.Minute, true, false}, {20 * time.Minute, true, false}, {2 * time.Hour, false, false}, {5 * time.Minute, true, true}} {
		t.Run(fmt.Sprintf("%v unreadable=%v", tc.outage, tc.unreadable), func(t *testing.T) {
			e := newHandoffEnv()
			k := &keeperOutage{fakeCH: e.f}
			r := InsertRequest{Unit: 1, Day: Day(t0, time.UTC), Token: ceToken(0), QueryID: "old-owner-1"}
			blk := testBlock(0, 1, 0, 9, t0)
			for i := range blk.Rows {
				r.Rows = append(r.Rows, &blk.Rows[i])
			}
			if !tc.unreadable {
				r.QueryID = QueryID{Process: "aa", Seq: 1, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
			}
			k.dropMV = func(InsertRequest) bool { k.dropMV = nil; return true }
			if err := k.fakeCH.Insert(context.Background(), r); err == nil {
				t.Fatal("want the cancelled INSERT")
			}
			k.back.Store(e.clock.Now().Add(tc.outage).UnixNano())
			s, _ := k.writer(t)
			m := &uncheckedCount{}
			s.cfg.Metrics = m
			if failed, err := writeSpans(s, 1, span{0, 9}); err != nil || len(failed) > 0 {
				t.Fatalf("err %v, failures %v", err, failed)
			}
			e.f.mu.Lock()
			n := len(e.f.rollup[0])
			e.f.mu.Unlock()
			healed, counted := m.healCount(HealOK), m.rollupsUnver.Load()
			want := map[bool][4]int64{true: {10, 1, 0, 0}, false: {0, 0, 1, 0}}[tc.healed]
			if tc.unreadable {
				want = [4]int64{10, 0, 0, 1}
			}
			if got := [4]int64{int64(n), int64(healed), counted, int64(m.unchecked)}; got != want {
				t.Errorf("rollup rows, healed, counted, unchecked: %v, want %v", got, want)
			}
			raw := e.f.rawCount("ch-1-1")
			for o := int64(0); o <= 9; o++ {
				if raw[identity{0, o, t0}] != 1 {
					t.Errorf("raw holds row %d %d times", o, raw[identity{0, o, t0}])
				}
			}
		})
	}
}
