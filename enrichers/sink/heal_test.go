package sink

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// firstProcess: a sink that sends the claim rows [0,39] and is stopped at once after the raw part
// committed: the rollup pushes of that INSERT died with the query (a graceful stop that cancelled an
// INSERT of unknown outcome). Nothing of its own retry runs.
func firstProcess(t *testing.T, f *fakeCH, clock *vclock) {
	t.Helper()
	firstProcessOf(t, f, clock, testBlock(0, 0, 0, 39, t0))
}

func firstProcessOf(t *testing.T, f *fakeCH, clock *vclock, blk Block) {
	t.Helper()
	s1, _ := newTestSink(t, f, clock, nil)
	armed := true
	f.dropMV = func(req InsertRequest) bool {
		if !armed || len(req.Rows) == 0 || req.Rows[0].Offset != blk.Rows[0].Offset {
			return false // only the INSERT of this block's claim is cancelled (not a heal of an older part)
		}
		armed = false
		s1.Close() // synchronously: the process is gone before any identical retry
		return true
	}
	rollupBefore := len(f.rollup[0])
	_, err := s1.Write(context.Background(), blk)
	if err == nil {
		t.Fatal("the first process should have been stopped")
	}
	f.dropMV = nil
	if n := len(f.rollup[0]); n != rollupBefore {
		t.Fatalf("rollup grew from %d to %d rows after the cancelled INSERT (the push was lost)", rollupBefore, n)
	}
	if n := len(f.rawCount("ch-1-1")) + len(f.rawCount("ch-1-2")); n == 0 {
		t.Fatal("raw part did not commit")
	}
}

func rollupRows(f *fakeCH, from, to int64) (missing, over int) {
	for o := from; o <= to; o++ {
		switch c := f.rollup[0][identity{0, o, t0}]; {
		case c == 0:
			missing++
		case c > 1:
			over++
		}
	}
	return
}

func rawOver(f *fakeCH) int {
	over := 0
	for _, r := range []string{"ch-1-1", "ch-1-2"} {
		for _, c := range f.rawCount(r) {
			if c > 1 {
				over++
			}
		}
	}
	return over
}

// The next owner (a restarted process whose block is cut differently: rows 0..99, the first 40 already
// stored) finds the 40 rows stored although it sent none of them. It heals their rollup with the
// identical INSERT, recovered exactly from the part's INSERT (token, row count).
func TestRestartAfterCancelledInsertHealsTheRollup(t *testing.T) {
	for _, merged := range []bool{false, true} { // true: the stored part is a merge result (rows found by _block_number)
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1})
		f.mergedNames = merged
		firstProcess(t, f, clock)
		clock.Add(time.Minute) // restart takes a minute: the part merged away, its name is not the original's
		s2, m := newTestSink(t, f, clock, nil)
		if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
			t.Fatal(err)
		}
		if miss, over := rollupRows(f, 0, 99); miss != 0 || over != 0 {
			t.Errorf("merged=%v: rollup missing %d, over %d, want 0/0", merged, miss, over)
		}
		if rawOver(f) != 0 {
			t.Errorf("merged=%v: raw has duplicates", merged)
		}
		if m.healCount(HealOK) != 1 || m.rollupsUnver.Load() != 0 {
			t.Errorf("merged=%v: heals %d, counted %d", merged, m.healCount(HealOK), m.rollupsUnver.Load())
		}
	}
}

// Not exactly recoverable: counted, rollup left short, raw never touched (no INSERT of the stored rows).
func TestRestartAfterCancelledInsertCountsWhatItCannotHeal(t *testing.T) {
	type tc struct {
		name   string
		setup  func(f *fakeCH, clock *vclock)
		from   int64 // the second process's block
		reason string
	}
	cases := []tc{
		{"no log", func(f *fakeCH, _ *vclock) { f.noQueryLog = true }, 0, HealNoLog},
		{"claim starts before this block", nil, 10, HealNotInClaim},
		{"block number reused by another INSERT (partition emptied)", func(f *fakeCH, _ *vclock) { f.blockReused = true }, 0, HealRowSet},
		// inside a merge result too: a young INSERT of this partition whose pushes are not logged is counted, not skipped
		{"merged, block number holds another partition's rows", func(f *fakeCH, _ *vclock) { f.blockReused = true; f.mergedNames = true }, 0, HealRowSet},
		{"merged before migration 0205 (no _block_number)", func(f *fakeCH, _ *vclock) { f.mergedNames = true; f.preBlock = true }, 0, HealMerged},
	}
	for _, c := range cases {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1})
		firstProcess(t, f, clock)
		if c.setup != nil {
			c.setup(f, clock)
		}
		before := f.insertCalls
		lc := &logCapture{}
		s2, m := newTestSink(t, f, clock, func(c *Config) { c.Log = slog.New(lc) })
		if _, err := s2.Write(context.Background(), testBlock(0, 1, c.from, 99, t0)); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if m.healCount(HealOK) != 0 || m.healCount(c.reason) < 1 || m.rollupsUnver.Load() < 1 {
			t.Errorf("%s: heals ok=%d %s=%d counted=%d, want a count for %s", c.name, m.healCount(HealOK), c.reason, m.healCount(c.reason), m.rollupsUnver.Load(), c.reason)
		}
		if miss, over := rollupRows(f, 0, 39); miss != 40 || over != 0 {
			t.Errorf("%s: rollup of the stored part: missing %d over %d, want 40/0 (not healed, counted)", c.name, miss, over)
		}
		if rawOver(f) != 0 {
			t.Errorf("%s: raw has duplicates", c.name)
		}
		if c.reason == HealNoLog { // the WARN says which part of the history is missing
			found := false
			lc.mu.Lock()
			for _, r := range lc.recs {
				found = found || strings.Contains(r, "reason=no_log") && strings.Contains(r, "detail=no_log: leaf without token: ") && strings.Contains(r, " partition=")
			}
			lc.mu.Unlock()
			if !found {
				t.Errorf("%s: no WARN naming the missing token: %q", c.name, lc.recs)
			}
		}
		_ = before
	}
}

// A part older than identical_retry_timeout is the normal replay of an old claim: nothing runs.
func TestRestartAfterTheTimeoutDoesNotHealOrCount(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	firstProcess(t, f, clock)
	clock.Add(11 * time.Minute)
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
		t.Fatal(err)
	}
	if m.healCount(HealOK) != 0 || m.rollupsUnver.Load() != 0 {
		t.Errorf("heals %d counted %d, want none", m.healCount(HealOK), m.rollupsUnver.Load())
	}
}

// The sender's claim can skip rows that were stored already (its rem shrank by hits): the claim is not
// "the next Rows rows from the token's first row". Sender: {10,11,12,13,15} (14 stored earlier by another
// part). The healer holds 10..99 and must re-send exactly the sender's rows: 15 gets its rollup once,
// 14 is not fed to the rollup a second time.
func TestHealReproducesAClaimThatSkippedStoredRows(t *testing.T) {
	for _, merged := range []bool{false, true} {
		t.Run(fmt.Sprintf("merged=%v", merged), func(t *testing.T) { healSkippedRows(t, merged) })
	}
}

func healSkippedRows(t *testing.T, merged bool) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	f.mergedNames = merged
	s0, _ := newTestSink(t, f, clock, nil)
	if _, err := s0.Write(context.Background(), testBlock(0, 0, 14, 14, t0)); err != nil { // row 14, whole and healthy
		t.Fatal(err)
	}
	firstProcessOf(t, f, clock, testBlock(0, 0, 10, 15, t0)) // its claim: 10..13 and 15 (14 is a hit)
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 10, 99, t0)); err != nil {
		t.Fatal(err)
	}
	if miss, over := rollupRows(f, 10, 99); miss != 0 || over != 0 {
		t.Errorf("rollup missing %d, over %d, want 0/0 (14 once, 15 healed)", miss, over)
	}
	if rawOver(f) != 0 {
		t.Error("raw has duplicates")
	}
	if m.healCount(HealOK) != 1 || m.healCount(HealMVOK) != 1 || m.rollupsUnver.Load() != 0 {
		t.Errorf("heals %d (the sender's part), mv_ok %d (row 14's healthy part), counted %d", m.healCount(HealOK), m.healCount(HealMVOK), m.rollupsUnver.Load())
	}
}

// A missing grant on part_log/query_log only disables the heal (counted, with a WARN): it must never
// block ingestion (a config error on the normal path would hold the partition).
func TestHealWithoutGrantsCountsAndDoesNotBlock(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	firstProcess(t, f, clock)
	f.originsErr = NewCHError(403, 497, "Code: 497. DB::Exception: sanzu_ingest: Not enough privileges. (ACCESS_DENIED)")
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
		t.Fatal(err)
	}
	if m.healCount(HealNoLog) < 1 || m.rollupsUnver.Load() < 1 {
		t.Errorf("no_log %d counted %d, want a count", m.healCount(HealNoLog), m.rollupsUnver.Load())
	}
}

// stubDetail answers Detail with a fixed list, everything else by the fake.
type stubDetail struct {
	Backend
	hits []PartHit
}

func (b stubDetail) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	var ans []string
	for _, reps := range b.Backend.(*fakeCH).reps {
		ans = append(ans, reps...)
	}
	return b.hits, ans, nil
}

// Part names repeat per shard. A part on ONE replica of shard 0 (not committed, young) and a same-named
// part on shard 1 are two parts: the name must not count as present on two replicas.
func TestConfirmDoesNotMixSameNamedPartsOfOtherShards(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 2, faultCfg{})
	reps := f.reps
	if len(reps) < 2 || len(reps[0]) < 1 || len(reps[1]) < 1 {
		t.Skip("needs two shards")
	}
	hit := func(rep string) PartHit {
		return PartHit{Offset: 5, Time: t0, Part: "20261209_0_0_0", Replica: rep, Age: time.Second}
	}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: &countMetrics{}, ReportInterval: -1,
		ConfirmAge: time.Hour, IdenticalRetryTimeout: 10 * time.Minute}, stubDetail{Backend: f, hits: []PartHit{hit(reps[0][0]), hit(reps[1][0])}})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rem := []*item{{row: &Row{Partition: 0, Offset: 5, Time: t0}}}
	confirmed, _, _, _, err := s.confirm(context.Background(), claimInfo{partition: 0, day: 20261209, shard: 0}, rem, map[int64]bool{5: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if confirmed[5] {
		t.Error("row 5 confirmed by a part that is on one replica of its shard (young, not in Keeper) plus a same-named part of another shard")
	}
}

// A restart that finds a stored part whose rollup parts are logged (its INSERT completed, only the
// reply or the ack was lost): nothing was short: no re-send, no count, result mv_ok.
func TestRestartAfterCompletedInsertIsMVOK(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 3})
	s0, _ := newTestSink(t, f, clock, nil)
	if _, err := s0.Write(context.Background(), testBlock(0, 0, 0, 39, t0)); err != nil {
		t.Fatal(err)
	}
	s0.Close()
	before := f.insertCalls
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
		t.Fatal(err)
	}
	if m.healCount(HealMVOK) < 1 || m.healCount(HealOK) != 0 || m.rollupsUnver.Load() != 0 {
		t.Errorf("mv_ok %d healed %d counted %d, want mv_ok>=1, 0, 0", m.healCount(HealMVOK), m.healCount(HealOK), m.rollupsUnver.Load())
	}
	if n := f.insertCalls - before; n != 1 { // only the 60 new rows
		t.Errorf("%d INSERTs after the restart, want 1 (the unstored rest)", n)
	}
}

// The log of the rollup parts has not flushed when the new owner looks: it asks once more after
// HealLogWait, finds them, and stays quiet.
func TestMVLogLagIsWaitedOutNotHealed(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 3})
	s0, _ := newTestSink(t, f, clock, nil)
	if _, err := s0.Write(context.Background(), testBlock(0, 0, 0, 39, t0)); err != nil {
		t.Fatal(err)
	}
	s0.Close()
	f.mvLogLag = 1 // the first PartOrigins answer lacks the rollup parts
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 39, t0)); err != nil {
		t.Fatal(err)
	}
	if m.healCount(HealMVOK) != 1 || m.healCount(HealOK) != 0 || m.rollupsUnver.Load() != 0 {
		t.Errorf("mv_ok %d healed %d counted %d, want 1, 0, 0", m.healCount(HealMVOK), m.healCount(HealOK), m.rollupsUnver.Load())
	}
}

// A rollup log that never shows the parts is taken as missing, never as OK: the identical re-send is
// harmless when nothing was short (everything deduplicates).
func TestMVLogMissingIsTreatedAsMissing(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 3})
	s0, _ := newTestSink(t, f, clock, nil)
	if _, err := s0.Write(context.Background(), testBlock(0, 0, 0, 39, t0)); err != nil {
		t.Fatal(err)
	}
	s0.Close()
	f.mvLogLag = 1000
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 39, t0)); err != nil {
		t.Fatal(err)
	}
	if m.healCount(HealMVOK) != 0 || m.healCount(HealOK) != 1 {
		t.Errorf("mv_ok %d healed %d, want 0 and 1 (missing is not assumed OK)", m.healCount(HealMVOK), m.healCount(HealOK))
	}
}

// A part first seen just inside identical_retry_timeout is healed even when the part_log wait of the
// heal itself carries the clock past the timeout: the decision is made at the moment the part was seen
// (property seeds 14017, 7545, 12718 counted nothing and healed nothing on this boundary).
func TestHealDecidesAtTheTimeThePartWasSeen(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	firstProcess(t, f, clock)
	clock.Add(10*time.Minute - time.Second)
	s2, m := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
		t.Fatal(err)
	}
	if miss, over := rollupRows(f, 0, 99); miss != 0 || over != 0 {
		t.Errorf("rollup missing %d, over %d, want 0/0", miss, over)
	}
	if m.healCount(HealOK) != 1 || m.rollupsUnver.Load() != 0 {
		t.Errorf("heals %d, counted %d, want 1, 0", m.healCount(HealOK), m.rollupsUnver.Load())
	}
}

// EO-N1 at the heal: PartOrigins gets the time elapsed since the sink first saw the part, including the
// heal's own wait for the logs to flush, so the age is judged as of seenAt.
func TestHealPassesTimeSinceSeen(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 3})
	s0, _ := newTestSink(t, f, clock, nil)
	if _, err := s0.Write(context.Background(), testBlock(0, 0, 0, 39, t0)); err != nil {
		t.Fatal(err)
	}
	s0.Close()
	f.mvLogLag = 1 // the first answer lacks the rollup parts: the heal waits HealLogWait and asks again
	s2, _ := newTestSink(t, f, clock, nil)
	if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 39, t0)); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.originsSince)
	if n < 2 {
		t.Fatalf("PartOrigins called %d times, want the first and the retry", n)
	}
	last := f.originsSince[n-1]
	if last < s2.cfg.HealLogWait {
		t.Errorf("the retry passed %v since seen, want at least HealLogWait %v", last, s2.cfg.HealLogWait)
	}
	if f.originsSince[0] > last {
		t.Errorf("elapsed time went backwards: %v", f.originsSince)
	}
}
