package sink

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenFormat(t *testing.T) {
	if got, want := Token("flows-raw", 7, 1234, 1767312066, 1, 0), "flows-raw:7:1234:1767312066:s1"; got != want {
		t.Errorf("token %q want %q", got, want)
	}
	if got, want := Token("flows-raw", 7, 1234, 1767312066, 2, 3), "flows-raw:7:1234:1767312066:s2:v3"; got != want {
		t.Errorf("token %q want %q", got, want)
	}
}

func TestClassify(t *testing.T) {
	ch := func(http, code int, text string) error { return NewCHError(http, code, text) }
	cases := []struct {
		name string
		err  error
		want Class
	}{
		{"http 400", ch(400, 0, "bad request"), ClassData},
		{"cannot parse (117)", ch(500, 0, "Code: 117. DB::Exception: Cannot parse input"), ClassData},
		{"unknown field is transient", ch(400, 0, "Code: 117. DB::Exception: Unknown field found while parsing JSONEachRow format: foo"), ClassTransient},
		{"type mismatch 53", ch(500, 0, "Code: 53. DB::Exception: Type mismatch"), ClassData},
		{"value out of range 321", ch(500, 0, "Code: 321. DB::Exception: x"), ClassData},
		{"access denied 497", ch(403, 0, "Code: 497. DB::Exception: Not enough privileges"), ClassConfig},
		{"unknown table 60", ch(404, 0, "Code: 60. DB::Exception: Table sanzu.flows does not exist"), ClassConfig},
		{"unknown database 81", ch(404, 0, "Code: 81. DB::Exception: Database x does not exist"), ClassConfig},
		{"auth failed 516", ch(401, 0, "Code: 516. DB::Exception: x: Authentication failed"), ClassConfig},
		{"unknown user 192", ch(401, 0, "Code: 192. DB::Exception: x"), ClassConfig},
		{"wrong password 194", ch(401, 0, "Code: 194. DB::Exception: x"), ClassConfig},
		{"170", ch(500, 0, "Code: 170. DB::Exception: x"), ClassConfig},
		{"readonly 164 (a profile forbids a pinned INSERT setting)", ch(400, 0, "Code: 164. DB::Exception: Cannot modify 'input_format_parallel_parsing' setting in readonly mode. (READONLY)"), ClassConfig},
		{"constraint 452 (a profile forbids a pinned INSERT setting)", ch(400, 0, "Code: 452. DB::Exception: Setting input_format_parallel_parsing should not be changed. (SETTING_CONSTRAINT_VIOLATION)"), ClassConfig},
		{"too many parts 252", ch(500, 0, "Code: 252. DB::Exception: Too many parts"), ClassTransient},
		{"keeper 999", ch(500, 0, "Code: 999. DB::Exception: Coordination error"), ClassTransient},
		{"unknown status 319", ch(500, 0, "Code: 319. DB::Exception: x"), ClassTransient},
		{"network", errors.New("connection refused"), ClassTransient},
		{"context deadline", context.DeadlineExceeded, ClassTransient},
		{"code in header", ch(500, 38, "x"), ClassData},
	}
	for _, c := range cases {
		if got := Classify(c.err); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
	for _, code := range []int{6, 16, 26, 27, 38, 41, 53, 69, 70, 72, 117, 131, 321, 349, 441, 467, 469, 675, 676} {
		if got := Classify(NewCHError(500, code, "")); got != ClassData {
			t.Errorf("code %d: got %v want data", code, got)
		}
	}
	for _, code := range []int{497, 170, 60, 81, 516, 192, 194, 164, 452} {
		if got := Classify(NewCHError(500, code, "")); got != ClassConfig {
			t.Errorf("code %d: got %v want config", code, got)
		}
	}
}

func mkItems(p int32, from, to, t0, step int64) []*item {
	var out []*item
	for o := from; o <= to; o++ {
		out = append(out, &item{row: &Row{Partition: p, Offset: o, Time: t0 + (o-from)*step}})
	}
	return out
}

func claimOffsets(c *claim) (int64, int64) {
	return c.items[0].row.Offset, c.items[len(c.items)-1].row.Offset
}

func TestCutClaimsMidnight(t *testing.T) {
	midnight := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).Unix()
	// 10 rows a minute apart, the day changes after the 5th
	items := mkItems(3, 100, 109, midnight-5*60, 60)
	cs := cutClaims(items, cutOpts{loc: time.UTC, maxRows: 50000, shards: 1})
	if len(cs) != 2 {
		t.Fatalf("want 2 claims (one per day), got %d", len(cs))
	}
	if a, b := claimOffsets(cs[0]); a != 100 || b != 104 || cs[0].day != 20260228 {
		t.Errorf("claim 0: %d..%d day %d", a, b, cs[0].day)
	}
	if a, b := claimOffsets(cs[1]); a != 105 || b != 109 || cs[1].day != 20260301 {
		t.Errorf("claim 1: %d..%d day %d", a, b, cs[1].day)
	}
	// a claim that spans days is exactly what the broken variant does
	cs = cutClaims(items, cutOpts{loc: time.UTC, maxRows: 50000, shards: 1, spanDays: true})
	if len(cs) != 1 {
		t.Errorf("spanDays variant should give one claim, got %d", len(cs))
	}
	// the day is taken in the server's zone
	ny, _ := time.LoadLocation("America/New_York")
	cs = cutClaims(mkItems(3, 0, 1, midnight+3600, 60), cutOpts{loc: ny, maxRows: 10, shards: 1})
	if len(cs) != 1 || cs[0].day != 20260228 {
		t.Errorf("zone day: %+v", cs[0].day)
	}
}

func TestCutClaimsMaxRowsAndInterleavedDays(t *testing.T) {
	items := mkItems(0, 0, 24, time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC).Unix(), 1)
	cs := cutClaims(items, cutOpts{loc: time.UTC, maxRows: 10, shards: 1})
	if len(cs) != 3 {
		t.Fatalf("25 rows / 10: want 3 claims, got %d", len(cs))
	}
	for i, want := range []int{10, 10, 5} {
		if len(cs[i].items) != want {
			t.Errorf("claim %d has %d rows, want %d", i, len(cs[i].items), want)
		}
	}
	// the day changes back and forth: one claim per day (cell), in offset order (a unit token does not
	// name a first offset, so a claim need not be a contiguous run)
	var odd []*item
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).Unix()
	for i, d := range []int64{0, 0, 1, 0, 1, 1} {
		odd = append(odd, &item{row: &Row{Partition: 0, Offset: int64(i), Time: base + d*86400}})
	}
	cs = cutClaims(odd, cutOpts{loc: time.UTC, maxRows: 100, shards: 1})
	if len(cs) != 2 {
		t.Fatalf("days: want 2 claims, got %d", len(cs))
	}
	for i, want := range [][]int64{{0, 1, 3}, {2, 4, 5}} {
		var got []int64
		for _, it := range cs[i].items {
			got = append(got, it.row.Offset)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("claim %d offsets %v, want %v", i, got, want)
		}
	}
}

func TestCutClaimsShards(t *testing.T) {
	items := mkItems(5, 0, 999, time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC).Unix(), 1)
	cs := cutClaims(items, cutOpts{loc: time.UTC, maxRows: 50000, shards: 2})
	if len(cs) != 2 {
		t.Fatalf("want one claim per shard, got %d", len(cs))
	}
	total := 0
	for _, c := range cs {
		total += len(c.items)
		for _, it := range c.items {
			if ShardOf(it.row.Partition, it.row.Offset, UniformWeights(2)) != c.shard {
				t.Fatalf("row %d in claim of shard %d but hashes to %d", it.row.Offset, c.shard, ShardOf(5, it.row.Offset, UniformWeights(2)))
			}
		}
		if n := len(c.items); n < 400 || n > 600 {
			t.Errorf("shard %d got %d of 1000 rows: not balanced", c.shard, n)
		}
	}
	if total != 1000 {
		t.Errorf("%d rows in claims, want 1000", total)
	}
	// deterministic
	if ShardOf(5, 77, UniformWeights(4)) != ShardOf(5, 77, UniformWeights(4)) || ShardOf(1, 1, UniformWeights(1)) != 0 {
		t.Error("ShardOf is not deterministic")
	}
}

// ---- helpers over the fake ----

func newTestSink(t *testing.T, f *fakeCH, clock *vclock, mod func(*Config)) (*Sink, *countMetrics) {
	t.Helper()
	m := &countMetrics{}
	cfg := Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: m, ReportInterval: -1}
	if mod != nil {
		mod(&cfg)
	}
	s := New(cfg, f)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, m
}

func testBlock(p int32, seq uint64, from, to int64, t0 int64) Block {
	b := Block{Topic: "flows-raw", Partition: p, Seq: seq}
	for o := from; o <= to; o++ {
		b.Rows = append(b.Rows, Row{Partition: p, Offset: o, Time: t0, Body: []byte(fmt.Sprintf(`{"o":%d}`, o))})
	}
	return b
}

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC).Unix()

func TestBisectInsertCount(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 2})
	f.markBad(0, 7777)
	s, m := newTestSink(t, f, clock, nil)
	res, err := s.Write(context.Background(), testBlock(0, 1, 0, 9999, t0))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Failures) != 1 || res.Failures[0].Index != 7777 {
		t.Fatalf("failures: %+v", res.Failures)
	}
	if Classify(res.Failures[0].Err) != ClassData {
		t.Errorf("failure should carry the ClickHouse error: %v", res.Failures[0].Err)
	}
	// one bad row in 10,000: about 2*log2(10000) = 28 INSERTs (+ the first failing one)
	if f.insertCalls < 26 || f.insertCalls > 32 {
		t.Errorf("%d INSERTs for one bad row in 10,000, want about 28", f.insertCalls)
	}
	raw := f.rawCount("ch-1-1")
	for o := int64(0); o < 10000; o++ {
		want := 1
		if o == 7777 {
			want = 0
		}
		if got := raw[identity{0, o, t0}]; got != want {
			t.Fatalf("row %d stored %d times, want %d", o, got, want)
		}
	}
	if m.dlq.Load() != 1 || m.inserted.Load() != 9999 {
		t.Errorf("metrics dlq=%d inserted=%d", m.dlq.Load(), m.inserted.Load())
	}
	t.Logf("bisect: %d INSERTs, %d lookups", f.insertCalls, f.lookupCalls)
}

func TestDecodeFailuresAndPlainRows(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	s, _ := newTestSink(t, f, clock, nil)
	blk := testBlock(0, 1, 0, 4, t0)
	blk.Rows[2].Err = errors.New("bad protobuf")
	blk.Rows = append(blk.Rows, Row{Partition: NoProvenance, Time: t0, Body: []byte(`{"plain":1}`)})
	res, err := s.Write(context.Background(), blk)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Failures) != 1 || res.Failures[0].Index != 2 || !res.Failures[0].Decode {
		t.Fatalf("failures: %+v", res.Failures)
	}
	raw := f.rawCount("ch-1-1")
	if raw[identity{0, 2, t0}] != 0 || raw[identity{0, 1, t0}] != 1 {
		t.Errorf("raw: %v", raw)
	}
	if raw[identity{NoProvenance, 0, t0}] != 1 {
		t.Errorf("row without provenance not inserted: %v", raw)
	}
}

func TestSequencingWaitsForPredecessor(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	s, _ := newTestSink(t, f, clock, nil)
	done2 := make(chan Result, 1)
	go func() {
		r, _ := s.Write(context.Background(), testBlock(0, 2, 10, 19, t0))
		done2 <- r
	}()
	select {
	case <-done2:
		t.Fatal("block 2 was written before block 1 arrived")
	case <-time.After(100 * time.Millisecond):
	}
	if f.insertCalls != 0 {
		t.Fatalf("%d INSERTs before block 1", f.insertCalls)
	}
	if _, err := s.Write(context.Background(), testBlock(0, 1, 0, 9, t0)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done2:
	case <-time.After(5 * time.Second):
		t.Fatal("block 2 never resolved")
	}
	// the two blocks are seq- and offset-adjacent, but block 1 was alone when it started:
	// what matters is that rows 0..19 are all there exactly once
	raw := f.rawCount("ch-1-1")
	for o := int64(0); o < 20; o++ {
		if raw[identity{0, o, t0}] != 1 {
			t.Fatalf("row %d stored %d times", o, raw[identity{0, o, t0}])
		}
	}
	// a re-send of an already resolved seq is processed without sequencing and stores nothing new
	n := f.insertCalls
	if _, err := s.Write(context.Background(), testBlock(0, 1, 0, 9, t0)); err != nil {
		t.Fatal(err)
	}
	if f.insertCalls != n {
		t.Errorf("a re-sent block caused %d INSERTs", f.insertCalls-n)
	}
}

func TestCoalescingAdjacentBlocks(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	s, _ := newTestSink(t, f, clock, func(c *Config) { c.MinInsertInterval = 5 * time.Second })
	// block 1 starts the pump; 2 and 3 queue up behind it (adjacent), 4 has a gap
	var wg sync.WaitGroup
	write := func(b Block) {
		wg.Add(1)
		go func() { defer wg.Done(); s.Write(context.Background(), b) }()
	}
	// queue blocks 2..4 first: nothing starts without block 1
	write(testBlock(0, 2, 10, 19, t0))
	write(testBlock(0, 3, 20, 29, t0))
	write(testBlock(0, 4, 40, 49, t0)) // gap: offsets 30..39 missing
	time.Sleep(50 * time.Millisecond)
	write(testBlock(0, 1, 0, 9, t0))
	wg.Wait()
	// 1+2+3 are adjacent: one INSERT of 30 rows; 4 follows alone
	if len(f.insertSizes) != 2 || f.insertSizes[0] != 30 || f.insertSizes[1] != 10 {
		t.Errorf("INSERT sizes %v, want [30 10]", f.insertSizes)
	}
}

func TestIdentityDedupWithinInsert(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	s, _ := newTestSink(t, f, clock, nil)
	blk := testBlock(0, 1, 0, 4, t0)
	blk.Rows = append(blk.Rows, blk.Rows[1], blk.Rows[3]) // same-process re-delivery inside one group
	if _, err := s.Write(context.Background(), blk); err != nil {
		t.Fatal(err)
	}
	if f.insertSizes[0] != 5 {
		t.Errorf("INSERT of %d rows, want 5 (duplicates removed)", f.insertSizes[0])
	}
	raw := f.rawCount("ch-1-1")
	for o := int64(0); o < 5; o++ {
		if raw[identity{0, o, t0}] != 1 {
			t.Errorf("row %d stored %d times", o, raw[identity{0, o, t0}])
		}
	}
}

func TestReplayIsANoOp(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 2})
	s, m := newTestSink(t, f, clock, nil)
	if _, err := s.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
		t.Fatal(err)
	}
	f.settle()
	// a different process replays the same rows with other block boundaries
	s2, m2 := newTestSink(t, f, clock, nil)
	n := f.insertCalls
	for i, r := range [][2]int64{{0, 30}, {31, 99}} {
		if _, err := s2.Write(context.Background(), testBlock(0, uint64(i+1), r[0], r[1], t0)); err != nil {
			t.Fatal(err)
		}
	}
	if f.insertCalls != n {
		t.Errorf("replay sent %d INSERTs", f.insertCalls-n)
	}
	if m.inserted.Load() != 100 || m2.already.Load() != 100 {
		t.Errorf("inserted=%d already_stored=%d", m.inserted.Load(), m2.already.Load())
	}
}

// A winner's part holding the claim's rows sits only on a replica that is down (5 h; the other never
// fetched it). The claim holds past the visibility timeout: Keeper lists the part uncovered on any replica
// that answers, so an INSERT would store the rows twice. When the replica is back the rows are found:
// stored once, no INSERT. (Before the ghost-proof rules the claim went on after 60 min under index 0 and
// stored the rows a second time, counted unverified.)
func TestVisibilityHoldsWhileAPartIsOnlyOnADownReplica(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1, lagMax: 1000 * time.Hour})
	// someone committed [0..9] (token of first row) on ch-1-1; then ch-1-1 dies and ch-1-2 never got it
	first := Token("flows-raw", 0, 0, t0, 1, 0)
	rows := make([]*Row, 10)
	for i := range rows {
		rows[i] = &Row{Partition: 0, Offset: int64(i), Time: t0, Body: []byte("{}")}
	}
	f.rng.Seed(5)
	f.cfg.lagMax = 0
	if err := f.Insert(context.Background(), InsertRequest{Rows: rows, Token: first, Partition: 0, Day: Day(t0, time.UTC)}); err != nil {
		t.Fatal(err)
	}
	for _, p := range f.parts {
		for r := range p.visibleAt {
			if r == "ch-1-2" {
				p.visibleAt[r] = clock.Now().Add(1000 * time.Hour) // not fetched yet
			}
		}
	}
	// whichever replica got it, make that one silent
	holder := f.parts[0].local
	f.down[holder] = clock.Now().Add(5 * time.Hour)
	f.cfg.pDown = 0

	lc := &logCapture{}
	s, m := newTestSink(t, f, clock, func(c *Config) { c.VisibilityTimeout = 60 * time.Minute; c.Log = slog.New(lc) })
	hidden := f.partName(f.parts[0])
	res, err := s.Write(context.Background(), testBlock(0, 1, 0, 9, t0))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Failures) != 0 {
		t.Fatalf("failures %+v", res.Failures)
	}
	if el := clock.Now().Sub(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)); el < 5*time.Hour {
		t.Errorf("went on before the replica holding the part was back: %s elapsed", el)
	}
	for _, p := range f.parts {
		if p.token == UnitToken("flows-raw", 0, Day(t0, time.UTC), 0, 1) {
			t.Errorf("the claim sent its rows (part %s): a second copy of the hidden part's rows", f.partName(p))
		}
	}
	if m.already.Load() != 10 {
		t.Errorf("already_stored %d, want 10", m.already.Load())
	}
	// before the ERROR (at visibility_timeout), the first WARN already names them: lookups of a shard with a
	// silent replica read Keeper
	var warns []string
	for _, r := range lc.recs {
		if strings.HasPrefix(r, "claim is waiting") {
			warns = append(warns, r)
		}
	}
	if len(warns) == 0 || !strings.Contains(warns[0], "silent_replicas="+holder) ||
		!strings.Contains(warns[0], "blocking_parts="+hidden+" (listed by "+holder+")") || !strings.Contains(warns[0], "waiting=3") {
		t.Errorf("first WARN does not name the replica and part (or is not the 30 s one): %v", warns)
	}
	// the operator's ERROR: once per claim, naming the down replica and the part only it holds
	var errs []string
	for _, r := range lc.recs {
		if strings.HasPrefix(r, "claim holding past the visibility timeout") {
			errs = append(errs, r)
		}
	}
	if len(errs) != 1 {
		t.Fatalf("%d hold ERROR lines, want 1: %v", len(errs), lc.recs)
	}
	t.Logf("%s", errs[0])
	for _, k := range []string{"partition=0", fmt.Sprintf("day=%d", Day(t0, time.UTC)), "shard=0", "first=0", "rows=10", "silent_replicas=" + holder,
		"blocking_parts=" + hidden + " (listed by " + holder + ")", "SYSTEM DROP REPLICA"} {
		if !strings.Contains(errs[0], k) {
			t.Errorf("hold ERROR lacks %q: %s", k, errs[0])
		}
	}
}

func TestIdenticalRetryHealsRollup(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 2})
	// the first attempt commits raw and fails the push to a rollup; the sink must re-send identically
	attempts := 0
	f.extraInsert = nil
	f.cfg.pMVFail = 1
	s, m := newTestSink(t, f, clock, nil)
	f.mu.Lock()
	f.cfg.pMVFail = 1 // every first attempt of a token fails its MV push 1-3 times
	f.mu.Unlock()
	res, err := s.Write(context.Background(), testBlock(0, 1, 0, 49, t0))
	if err != nil || len(res.Failures) != 0 {
		t.Fatalf("%v %+v", err, res.Failures)
	}
	_ = attempts
	f.settle()
	for j, tbl := range f.rollup {
		for o := int64(0); o < 50; o++ {
			if tbl[identity{0, o, t0}] != 1 {
				t.Fatalf("rollup %d row %d counted %d times, want 1", j, o, tbl[identity{0, o, t0}])
			}
		}
	}
	if m.rollupsUnver.Load() != 0 {
		t.Errorf("rollups_unverified %d on a healed push", m.rollupsUnver.Load())
	}
	if f.insertCalls < 2 {
		t.Errorf("only %d INSERT(s): no identical re-send happened", f.insertCalls)
	}
}

type failCheck struct {
	*fakeCH
	err error
}

func (f failCheck) Check(ctx context.Context) (Topology, error) { return Topology{}, f.err }

func TestStartFailsOnBadInstall(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{})
	s := New(Config{Topic: "t", Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1}, failCheck{f, NewCHError(403, 497, "Code: 497. Not enough privileges")})
	if err := s.Start(context.Background()); err == nil {
		t.Fatal("Start should return the check error")
	}
}

func TestConfigErrorKeepsRetryingAndFailsHealth(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	calls := 0
	f.extraInsert = func(req InsertRequest) error {
		calls++
		if calls <= 5 {
			return NewCHError(403, 497, "Code: 497. DB::Exception: Not enough privileges")
		}
		return nil
	}
	s, _ := newTestSink(t, f, clock, nil)
	var sawUnhealthy bool
	go func() {
		for i := 0; i < 200 && !sawUnhealthy; i++ {
			if s.Healthy() != nil {
				sawUnhealthy = true
			}
			time.Sleep(time.Millisecond)
		}
	}()
	res, err := s.Write(context.Background(), testBlock(0, 1, 0, 4, t0))
	if err != nil || len(res.Failures) != 0 {
		t.Fatalf("%v %+v", err, res.Failures)
	}
	if calls <= 5 {
		t.Errorf("only %d attempts", calls)
	}
}

func TestShutdownReturnsError(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	f.extraInsert = func(InsertRequest) error { return errors.New("down") }
	s, _ := newTestSink(t, f, clock, nil)
	errc := make(chan error, 1)
	go func() { _, err := s.Write(context.Background(), testBlock(0, 1, 0, 4, t0)); errc <- err }()
	time.Sleep(20 * time.Millisecond)
	s.Close()
	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("Write returned nil after shutdown with the rows unstored")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write did not return after Close")
	}
}

// A row seen only in an unknown-outcome local part (Keeper did not commit it) is
// not stored: the sink must insert it, and must not trust the hit.
func TestUncommittedHitIsNotStored(t *testing.T) {
	run := func(v Variant) int {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1})
		now := clock.Now()
		day := Day(t0, time.UTC)
		// someone's INSERT of [0..4] failed with 319; a local part exists on ch-1-1 for a while
		f.parts = append(f.parts, &fpart{id: 99, day: day, token: "stale", local: "ch-1-1", created: now,
			visibleAt: map[string]time.Time{"ch-1-1": now}, discardAt: now.Add(2 * time.Minute),
			rows: []frow{{0, 0, t0, "{}"}, {0, 1, t0, "{}"}, {0, 2, t0, "{}"}}})
		s, _ := newTestSink(t, f, clock, func(c *Config) { c.Variant = v })
		if _, err := s.Write(context.Background(), testBlock(0, 1, 0, 2, t0)); err != nil {
			t.Fatal(err)
		}
		f.settle() // the local part is dropped
		return f.rawCount("ch-1-1")[identity{0, 1, t0}]
	}
	if n := run(Variant{}); n != 1 {
		t.Errorf("row stored %d times, want 1", n)
	}
	if n := run(Variant{NoConfirm: true}); n != 0 {
		t.Errorf("broken variant (hits not confirmed): row stored %d times; the test should show the loss (0)", n)
	}
}

// The Distributed sharding key is kafka_partition + kafka_offset; shard = key % total weight
// walked through the cumulative weights (design: shard routing equals the table's own).
func TestShardOfIsDistributedMapping(t *testing.T) {
	for off := int64(0); off < 20; off++ {
		if got, want := ShardOf(3, off, UniformWeights(2)), int((3+off)%2); got != want {
			t.Fatalf("offset %d: shard %d want %d", off, got, want)
		}
	}
	// weights 1,3: slots 0 -> shard 0, 1..3 -> shard 1
	for key, want := range map[int64]int{0: 0, 1: 1, 2: 1, 3: 1, 4: 0, 5: 1} {
		if got := ShardOf(0, key, []int{1, 3}); got != want {
			t.Errorf("key %d: shard %d want %d", key, got, want)
		}
	}
	if ShardOf(7, 9, nil) != 0 {
		t.Error("nil weights is shard 0")
	}
}

func TestExporterOf(t *testing.T) {
	for body, want := range map[string]string{
		`{"exporter_address":"10.0.0.8","x":1}`:       "::ffff:10.0.0.8",
		`{"a":1, "exporter_address" : "2001:db8::1"}`: "2001:db8::1",
		`{"exporter_address":"::ffff:10.0.0.8"}`:      "::ffff:10.0.0.8",
		`{"exporter_address":""}`:                     "",
		`{"exporter_address":"fe80::1%eth0"}`:         "",
		`{"exporter_address":"not an ip"}`:            "",
		`{"exporter_address":10}`:                     "",
		`{"exporter_address":"10.0.0.\u0038"}`:        "",
		`{"x":1}`:                                     "",
	} {
		if got := ExporterOf([]byte(body)); got != want {
			t.Errorf("%s: %q want %q", body, got, want)
		}
	}
}

// swallowingBackend acknowledges INSERTs and stores nothing: rows that can never be found again.
type swallowingBackend struct {
	Backend
	inserts int
}

func (b *swallowingBackend) Insert(ctx context.Context, req InsertRequest) error {
	b.inserts++
	return nil
}

// InsertCreated: the server logs say each INSERT created a part (stored where the lookup cannot see it).
// Without that answer the claim holds instead (TestGhostsWithoutLogsHoldWithoutLoss, CE4).
func (b *swallowingBackend) InsertCreated(context.Context, int, int, []string) (bool, bool, error) {
	return true, true, nil
}

// Rows whose own INSERTs return OK, logged as created, but that the lookup never sees must not be
// inserted forever.
func TestInvisibleRowsAreNotInsertedForever(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	be := &swallowingBackend{Backend: f}
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: m, ReportInterval: -1}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan error, 1)
	go func() {
		_, err := s.Write(context.Background(), testBlock(1, 1, 0, 3, clock.Now().Unix()))
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Write did not return: the claim loop re-inserts forever")
	}
	if be.inserts != 2 || m.unverifiedBlocks.Load() != 1 {
		t.Fatalf("%d inserts (max %d), unverified blocks %d (want 1)", be.inserts, 2, m.unverifiedBlocks.Load())
	}
}

type logCapture struct {
	mu   sync.Mutex
	recs []string
}

func (c *logCapture) Enabled(context.Context, slog.Level) bool { return true }
func (c *logCapture) Handle(_ context.Context, r slog.Record) error {
	if r.Level < slog.LevelWarn {
		return nil
	}
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool { fmt.Fprintf(&b, " %s=%v", a.Key, a.Value); return true })
	c.mu.Lock()
	c.recs = append(c.recs, b.String())
	c.mu.Unlock()
	return nil
}
func (c *logCapture) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *logCapture) WithGroup(string) slog.Handler      { return c }

// a claim held by a silent replica with a part still being fetched
type holdingBackend struct{ Backend }

func (b holdingBackend) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	r, err := b.Backend.Lookup(ctx, q)
	if len(r.Answered) > 1 {
		r.Answered = r.Answered[:1]
	}
	return r, err
}
func (b holdingBackend) FetchesPending(context.Context, int, int) (bool, error) { return true, nil }

func TestLongWaitIsLoggedAtWarnOnceThenEvery5Minutes(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	lc := &logCapture{}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: &countMetrics{}, ReportInterval: -1,
		VisibilityTimeout: 13 * time.Minute, Log: slog.New(lc)}, holdingBackend{f})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Write(context.Background(), testBlock(1, 1, 0, 2, clock.Now().Unix())); err != nil {
		t.Fatal(err)
	}
	var waits []string
	for _, r := range lc.recs {
		if strings.HasPrefix(r, "claim is waiting") {
			waits = append(waits, r)
		}
	}
	// 13 minutes of visibility hold: at 30 s, then at most every 5 minutes (about 3 lines)
	if len(waits) < 2 || len(waits) > 4 {
		t.Fatalf("%d waiting lines, want 2-4: %v", len(waits), lc.recs)
	}
	for _, k := range []string{"partition=1", "first=0", "rows=3", "token=flows-raw:1:d20260101:u0:s1", "reason=visibility"} {
		if !strings.Contains(waits[0], k) {
			t.Errorf("waiting line lacks %q: %s", k, waits[0])
		}
	}
}

// Rows mode, no provenance: the row's token is used, one INSERT per row, no lookup.
func TestRowsModePlainRowKeepsItsToken(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	var tokens []string
	var lookups int
	be := &recordingBackend{Backend: f, onInsert: func(r InsertRequest) { tokens = append(tokens, r.Token) }, onLookup: func() { lookups++ }}
	s := New(Config{Topic: "flows-raw", Mode: "rows", Now: clock.Now, Sleep: clock.Sleep, Metrics: &countMetrics{}, ReportInterval: -1}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rows := []Row{
		{Partition: NoProvenance, Time: clock.Now().Unix(), Body: []byte(`{"a":1}`), Token: "sanzu-dlq:a"},
		{Partition: NoProvenance, Time: clock.Now().Unix(), Body: []byte(`{"a":2}`), Token: "sanzu-dlq:b"},
	}
	if _, err := s.Write(context.Background(), Block{Topic: "flows-raw", Rows: rows}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(tokens) != "[sanzu-dlq:a sanzu-dlq:b]" || lookups != 0 {
		t.Fatalf("tokens %v, %d lookups: want one INSERT per row with its own token and no lookup", tokens, lookups)
	}
}

type recordingBackend struct {
	Backend
	onInsert func(InsertRequest)
	onLookup func()
}

func (b *recordingBackend) Insert(ctx context.Context, r InsertRequest) error {
	b.onInsert(r)
	return b.Backend.Insert(ctx, r)
}
func (b *recordingBackend) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	b.onLookup()
	return b.Backend.Lookup(ctx, q)
}

// scriptBackend plays a fixed history: which INSERT becomes visible and how.
type scriptBackend struct {
	Backend
	t0       int64
	visible  map[int64]bool
	unitOf   map[int64]uint32 // the unit of a visible row
	tokens   []string
	onInsert func(n int, req InsertRequest, s *scriptBackend)
	reps     []string
	ghost    map[int64]bool // the lookup reports these offsets (another row's identity); detail never lists them
}

func (b *scriptBackend) Insert(ctx context.Context, req InsertRequest) error {
	b.tokens = append(b.tokens, req.Token)
	b.onInsert(len(b.tokens), req, b)
	return nil
}
func (b *scriptBackend) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	res := LookupResult{Answered: b.reps}
	for _, o := range q.Offsets {
		if b.visible[o] || b.ghost[o] {
			res.Hits = append(res.Hits, o)
		}
	}
	units := map[uint32]bool{}
	for o, u := range b.unitOf {
		if b.visible[o] && u > 0 && !units[u] {
			units[u] = true
			for _, r := range b.reps {
				res.Units = append(res.Units, UnitPart{Lo: u, Hi: u, Part: fmt.Sprintf("u%d", u), Replica: r})
			}
		}
	}
	return res, nil
}
func (b *scriptBackend) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	var out []PartHit
	for _, o := range q.Offsets {
		if b.visible[o] {
			for _, r := range b.reps {
				out = append(out, PartHit{Offset: o, Time: b.t0, Part: "p", Replica: r, InKeeper: true})
			}
		}
	}
	return out, b.reps, nil
}
func (b *scriptBackend) FetchesPending(context.Context, int, int) (bool, error) { return false, nil }

// The evidence "an OK at an index we bumped to whose rows stay invisible" belongs to one position of
// the claim. After partial progress the claim is at a new position: a winner that vanished there must
// lead to settle and a bump again, not to giving up (and treating rows as stored).
func TestFreshOKDoesNotSurvivePartialProgress(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	t0 := clock.Now().Unix()
	be := &scriptBackend{Backend: f, t0: t0, visible: map[int64]bool{}, unitOf: map[int64]uint32{}, reps: f.reps[0]}
	be.onInsert = func(n int, req InsertRequest, s *scriptBackend) {
		switch n {
		case 1: // index 0 is used without rows (a ghost): OK, nothing appears
		case 2: // the next index: OK; only rows 0..2 become visible (the rest is the vanished winner's part)
			for o := int64(0); o <= 2; o++ {
				s.visible[o], s.unitOf[o] = true, req.Unit
			}
		case 3: // new position: deduplicated by a part that then vanishes: OK, invisible
		case 4: // the next index at the new position: everything shows
			for o := int64(3); o <= 5; o++ {
				s.visible[o], s.unitOf[o] = true, req.Unit
			}
		}
	}
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: m, ReportInterval: -1}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan error, 1)
	go func() { _, err := s.Write(context.Background(), testBlock(1, 1, 0, 5, t0)); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Write did not return")
	}
	want := []string{"flows-raw:1:d20260101:u0:s1", "flows-raw:1:d20260101:u1:s1", "flows-raw:1:d20260101:u2:s1", "flows-raw:1:d20260101:u3:s1"}
	if len(be.tokens) != 4 {
		t.Fatalf("%d INSERTs %v, want 4: the claim must settle and re-insert at the new position", len(be.tokens), be.tokens)
	}
	for i, w := range want {
		if got := be.tokens[i]; got != w {
			t.Errorf("INSERT %d token %q want %q", i+1, got, w)
		}
	}
	if m.unverifiedBlocks.Load() != 0 {
		t.Errorf("unverified blocks %d: the claim gave up", m.unverifiedBlocks.Load())
	}
}

// A row of another time_received/exporter with the same (partition, offset) is a lookup hit the detail
// query never finds: with every replica answering and nothing queued it must not wedge the partition
// for the visibility timeout (seen after a DLQ-replay fixture reused a stored identity).
func TestForeignIdentityHitDoesNotWedgeTheClaim(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	t0 := clock.Now().Unix()
	be := &scriptBackend{Backend: f, t0: t0, visible: map[int64]bool{}, reps: f.reps[0], ghost: map[int64]bool{2: true}}
	be.onInsert = func(n int, req InsertRequest, s *scriptBackend) {
		for o := int64(0); o <= 5; o++ {
			s.visible[o] = true
		}
	}
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: m, ReportInterval: -1,
		VisibilityTimeout: 60 * time.Minute}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	start := clock.Now()
	done := make(chan error, 1)
	go func() { _, err := s.Write(context.Background(), testBlock(1, 1, 0, 5, t0)); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Write did not return")
	}
	if waited := clock.Now().Sub(start); waited > 2*time.Minute {
		t.Errorf("the claim waited %v for a hit that no row backs", waited)
	}
	if len(be.tokens) != 1 {
		t.Errorf("%d INSERTs %v, want 1", len(be.tokens), be.tokens)
	}
	if m.foreign.Load() != 1 {
		t.Errorf("foreign offsets counted %d, want 1", m.foreign.Load())
	}
}

// 'block waits for its predecessor' is logged once, then at most every 5 minutes (the report runs
// every second: 309 lines in 10 minutes before).
func TestPredecessorWaitLogIsRateLimited(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	lc := &logCapture{}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: &countMetrics{}, ReportInterval: -1,
		Log: slog.New(lc)}, f)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.mu.Lock()
	s.parts[1] = &partState{next: 1, queue: map[uint64]*pending{2: {enq: clock.Now()}}}
	s.mu.Unlock()
	for i := 0; i < 15*60; i++ { // 15 minutes, one report per second
		clock.Add(time.Second)
		s.report()
	}
	n := 0
	for _, r := range lc.recs {
		if strings.HasPrefix(r, "block waits for its predecessor") {
			n++
		}
	}
	// the watchdog is 5 minutes: lines at 5:01, 10:02 and 15:03 at the latest
	if n < 2 || n > 3 {
		t.Fatalf("%d predecessor lines in 15 minutes, want 2-3", n)
	}
}

// The predecessor watchdog: a seq that never reached the sink wedges its partition, which only a
// restart can cure (unacknowledged offsets are re-read and deduplicated): OnFatal fires once after
// the watchdog. A head block that is being written (however slowly) is not a gap.
func TestPredecessorWatchdogFiresOnlyForAMissingSeq(t *testing.T) {
	run := func(running bool, minutes int) (fatal int, unhealthy bool) {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 0})
		var n int
		s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: &countMetrics{}, ReportInterval: -1,
			PredecessorWatchdog: 5 * time.Minute, OnFatal: func(string) { n++ }}, f)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		s.mu.Lock()
		// block 2 is queued; block 1 is either being written by the pump (running) or was never received
		s.parts[1] = &partState{next: 1, running: running, queue: map[uint64]*pending{2: {enq: clock.Now()}}}
		s.mu.Unlock()
		for i := 0; i < minutes*60; i++ {
			clock.Add(time.Second)
			s.report()
		}
		return n, s.Healthy() != nil
	}
	if n, bad := run(false, 20); n != 1 || !bad {
		t.Errorf("missing seq: OnFatal called %d times, unhealthy %v; want once and unhealthy", n, bad)
	}
	if n, bad := run(false, 4); n != 0 || bad {
		t.Errorf("missing seq for 4 minutes (watchdog 5): OnFatal %d, unhealthy %v; want neither yet", n, bad)
	}
	if n, bad := run(true, 20); n != 0 || bad {
		t.Errorf("head block being written for 20 minutes: OnFatal %d, unhealthy %v; want neither (slow, not a gap)", n, bad)
	}
}

// A Write for the seq the pump is writing right now (a re-send racing the first attempt) used to be
// queued under that seq, never taken (the pump had moved on) and to hang for ever.
func TestResendOfTheBlockBeingWrittenDoesNotHang(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 0})
	t0 := clock.Now().Unix()
	release := make(chan struct{})
	inserted := make(chan struct{}, 8)
	be := &scriptBackend{Backend: f, t0: t0, visible: map[int64]bool{}, reps: f.reps[0]}
	be.onInsert = func(n int, req InsertRequest, s *scriptBackend) {
		if n == 1 {
			inserted <- struct{}{}
			<-release // the first attempt's INSERT is slow
		}
		for o := int64(0); o <= 3; o++ {
			s.visible[o] = true
		}
	}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: &countMetrics{}, ReportInterval: -1}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a, b := make(chan error, 1), make(chan error, 1)
	go func() { _, err := s.Write(context.Background(), testBlock(1, 1, 0, 3, t0)); a <- err }()
	<-inserted
	go func() { _, err := s.Write(context.Background(), testBlock(1, 1, 0, 3, t0)); b <- err }()
	select {
	case err := <-b:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the re-send of the block being written hangs")
	}
	close(release)
	select {
	case err := <-a:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first attempt did not finish")
	}
}

// Drain (graceful shutdown) ends the hold for MinInsertInterval: a queued block is written at once
// instead of seconds later, so that the engine's graceful stop can acknowledge it in time.
func TestDrainSkipsTheMinimumInsertInterval(t *testing.T) {
	clock := newVClock()
	f := newFake(clock, 1, 1, faultCfg{rollups: 1})
	s, _ := newTestSink(t, f, clock, func(c *Config) {
		c.MinInsertInterval = 3 * time.Second
		c.Now = time.Now // real time: the hold is a real sleep that Drain must cut short
		c.Sleep = func(ctx context.Context, d time.Duration) error {
			select {
			case <-time.After(d):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	if _, err := s.Write(context.Background(), testBlock(0, 1, 0, 9, t0)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	start := time.Now()
	go func() { _, err := s.Write(context.Background(), testBlock(0, 2, 20, 29, t0)); done <- err }()
	time.Sleep(100 * time.Millisecond) // the pump is now holding block 2 for the interval
	s.Drain()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("block 2 is still held back after Drain")
	}
	if el := time.Since(start); el > 1500*time.Millisecond {
		t.Errorf("block 2 took %v after Drain", el)
	}
	if len(f.insertSizes) != 2 {
		t.Errorf("INSERT sizes %v, want two", f.insertSizes)
	}
}

type delayBackend struct {
	Backend
	d time.Duration
}

func (b *delayBackend) Insert(ctx context.Context, r InsertRequest) error {
	time.Sleep(b.d)
	return b.Backend.Insert(ctx, r)
}
func (b *delayBackend) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	time.Sleep(b.d)
	return b.Backend.Lookup(ctx, q)
}
func (b *delayBackend) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	time.Sleep(b.d)
	return b.Backend.Detail(ctx, q)
}

// A block whose rows change day at every record (collector clocks interleaved around midnight) is cut
// into one claim per day (cell), not one per run of a day. Claims of different cells are independent and
// resolved concurrently: here 8 days at ClickHouse latency.
func TestShortDayRunsAreResolvedConcurrently(t *testing.T) {
	run := func(conc int) (time.Duration, int) {
		clock := newVClock()
		f := newFake(clock, 1, 1, faultCfg{rollups: 1})
		be := &delayBackend{Backend: f, d: 10 * time.Millisecond}
		s := New(Config{Topic: "flows-raw", Now: time.Now, Sleep: func(ctx context.Context, d time.Duration) error { return nil },
			Metrics: &countMetrics{}, ReportInterval: -1, ClaimConcurrency: conc}, be)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		blk := Block{Topic: "flows-raw", Partition: 0, Seq: 1}
		for o := int64(0); o < 64; o++ {
			ts := t0 + int64(o%8)*86400 // the day changes on every record
			blk.Rows = append(blk.Rows, Row{Partition: 0, Offset: o, Time: ts, Body: []byte(fmt.Sprintf(`{"o":%d}`, o))})
		}
		start := time.Now()
		res, err := s.Write(context.Background(), blk)
		if err != nil || len(res.Failures) != 0 {
			t.Fatalf("conc %d: %v %v", conc, err, res.Failures)
		}
		for o := int64(0); o < 64; o++ {
			if n := f.rawCount("ch-1-1")[identity{0, o, t0 + (o%8)*86400}]; n != 1 {
				t.Errorf("conc %d: offset %d stored %d times", conc, o, n)
			}
		}
		return time.Since(start), len(f.insertSizes)
	}
	seq, nSeq := run(1)
	par, nPar := run(8)
	if nSeq != 8 || nPar != 8 {
		t.Errorf("INSERTs: sequential %d, concurrent %d, want 8 claims each (one per day)", nSeq, nPar)
	}
	if par*3 > seq {
		t.Errorf("concurrent %v is not at least 3x faster than sequential %v", par, seq)
	}
}

// slowFailBackend: the first INSERT hangs for d and then fails (a timeout: its outcome is unknown),
// the rest pass through.
type slowFailBackend struct {
	Backend
	d     time.Duration
	first atomic.Bool
	sent  chan struct{}
}

func (b *slowFailBackend) Insert(ctx context.Context, r InsertRequest) error {
	if b.first.CompareAndSwap(false, true) {
		close(b.sent)
		time.Sleep(b.d)
		return errors.New("read tcp: i/o timeout")
	}
	return b.Backend.Insert(ctx, r)
}

// A graceful stop must not abandon an INSERT whose outcome is unknown: Close waits (CloseGrace) for
// the group being written, whose identical retry then settles it. Without the grace the write is
// cancelled with the INSERT possibly committed and its rollups lost.
func TestCloseWaitsForTheInsertBeingRetried(t *testing.T) {
	run := func(grace time.Duration) (stored int, werr error) {
		f := newFake(newVClock(), 1, 1, faultCfg{rollups: 1})
		be := &slowFailBackend{Backend: f, d: 200 * time.Millisecond, sent: make(chan struct{})}
		s := New(Config{Topic: "flows-raw", Now: time.Now, Sleep: func(ctx context.Context, d time.Duration) error { return ctx.Err() },
			Metrics: &countMetrics{}, ReportInterval: -1, CloseGrace: grace}, be)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		blk := Block{Topic: "flows-raw", Partition: 0, Seq: 1}
		for o := int64(0); o < 10; o++ {
			blk.Rows = append(blk.Rows, Row{Partition: 0, Offset: o, Time: t0, Body: []byte(fmt.Sprintf(`{"o":%d}`, o))})
		}
		done := make(chan error, 1)
		go func() { _, err := s.Write(context.Background(), blk); done <- err }()
		<-be.sent
		s.Close() // the SIGTERM path: the INSERT is in flight
		select {
		case werr = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Write did not return")
		}
		return len(f.insertSizes), werr
	}
	if _, err := run(0); err == nil {
		t.Errorf("without a grace the write should be cancelled (documents the old behaviour)")
	}
	n, err := run(5 * time.Second)
	if err != nil || n < 1 {
		t.Errorf("with a grace: err %v, INSERTs %d: want the identical retry to finish", err, n)
	}
}

// A re-send processed directly (a retried block) keeps its INSERT's identical retry when the
// caller's context is cancelled (the engine at shutdown): the caller stops waiting, the sink goes on.
func TestDirectWriteKeepsItsRetryWhenTheCallerIsCancelled(t *testing.T) {
	f := newFake(newVClock(), 1, 1, faultCfg{rollups: 1})
	be := &slowFailBackend{Backend: f, d: 200 * time.Millisecond, sent: make(chan struct{})}
	s := New(Config{Topic: "flows-raw", Now: time.Now, Sleep: func(ctx context.Context, d time.Duration) error { return ctx.Err() },
		Metrics: &countMetrics{}, ReportInterval: -1, CloseGrace: 5 * time.Second}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	blk := Block{Topic: "flows-raw", Partition: 0, Seq: 0} // Seq 0: processed directly
	for o := int64(0); o < 10; o++ {
		blk.Rows = append(blk.Rows, Row{Partition: 0, Offset: o, Time: t0, Body: []byte(fmt.Sprintf(`{"o":%d}`, o))})
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := s.Write(ctx, blk); done <- err }()
	<-be.sent
	cancel() // the engine cancels the caller while the INSERT hangs
	if err := <-done; err == nil {
		t.Fatal("the caller should stop waiting with its context error")
	}
	s.Close() // waits for the claim's retry
	if len(f.insertSizes) < 1 {
		t.Errorf("the identical retry did not complete: INSERTs %d", len(f.insertSizes))
	}
}
