package sink

import (
	"context"
	"errors"
	"log/slog"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

type ownEnv struct {
	clock *vclock
	f     *fakeCH
	m     *uncheckedCount
	lc    *logCapture
	s     *Sink
	reads []time.Duration           // TokenLogs: how far back
	err   error                     // TokenLogs fails
	mute  string                    // a replica whose logs cannot be read
	first func(InsertRequest) error // in place of the first INSERT
}

type ownBackend struct {
	*fakeCH
	e *ownEnv
}

func (b ownBackend) Insert(ctx context.Context, r InsertRequest) error {
	if h := b.e.first; h != nil {
		b.e.first = nil
		return h(r)
	}
	return b.fakeCH.Insert(ctx, r)
}

func (b ownBackend) TokenLogs(ctx context.Context, tokens []string, since time.Duration) (TokenLogs, error) {
	b.e.reads = append(b.e.reads, since)
	if b.e.err != nil {
		return TokenLogs{}, b.e.err
	}
	if b.e.mute != "" {
		b.e.f.mu.Lock()
		b.e.f.down[b.e.mute] = b.e.clock.Now().Add(time.Second)
		b.e.f.mu.Unlock()
		defer func() { b.e.f.mu.Lock(); delete(b.e.f.down, b.e.mute); b.e.f.mu.Unlock() }()
	}
	return b.fakeCH.TokenLogs(ctx, tokens, since)
}

func newOwnEnv(t *testing.T) *ownEnv {
	e := &ownEnv{clock: newVClock(), m: &uncheckedCount{}, lc: &logCapture{}}
	e.f = newFake(e.clock, 2, 1, faultCfg{rollups: 2, pOvertake: 1})
	e.f.ovRNG, e.f.pushRows = rand.New(rand.NewSource(1)), map[pushKey]string{}
	e.s = New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: e.m, Log: slog.New(e.lc), HealLogWait: time.Second, CloseGrace: 5 * time.Second}, ownBackend{e.f, e})
	if err := e.s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.s.Close)
	return e
}

// other: another process's INSERT with the unit 0 token and the rows 0..to.
func (e *ownEnv) other(t *testing.T, to int64) {
	blk := testBlock(0, 1, 0, to, t0)
	r := InsertRequest{Token: ceToken(0), Unit: 1, Day: ceDay}
	for i := range blk.Rows {
		r.Rows = append(r.Rows, &blk.Rows[i])
	}
	r.QueryID = QueryID{Process: "bb", Seq: 1, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
	if err := e.f.Insert(context.Background(), r); err != nil {
		t.Error(err)
	}
}

// inGap runs do once, between the next raw commit and its first push.
func (e *ownEnv) inGap(do func()) { e.f.inGap = func() { e.f.inGap = nil; do() } }

func (e *ownEnv) write(t *testing.T, seq uint64, from, to int64) {
	t.Helper()
	if _, err := e.s.Write(context.Background(), testBlock(0, seq, from, to, t0)); err != nil {
		t.Fatal(err)
	}
}

func (e *ownEnv) after(d time.Duration) { e.clock.Add(d); e.s.checkOwn(context.Background()) }

func (e *ownEnv) want(t *testing.T, when string, other, unchecked, pending int) {
	t.Helper()
	if o, un := int(e.m.healCount(HealOtherInsert)), int(e.m.rollupsUnver.Load()); o != other || un != other || e.m.unchecked != unchecked || len(e.s.own.pending) != pending {
		t.Errorf("%s: other_insert %d, unverified %d, unchecked %d, pending %d; want %d, %d, %d, %d", when, o, un, e.m.unchecked, len(e.s.own.pending), other, other, unchecked, pending)
	}
}

// Nobody looks at the stored part again here: each of the two writers finds the overtaken token by itself.
func TestOwnCheckFindsAnOvertakenToken(t *testing.T) {
	t.Run("the winner", func(t *testing.T) {
		e := newOwnEnv(t)
		e.inGap(func() { e.other(t, 15) })
		e.write(t, 1, 0, 20)
		e.after(29 * time.Second)
		e.want(t, "too early", 0, 0, 1)
		e.after(2 * time.Second)
		e.want(t, "after 31 s", 1, 0, 0)
		e.after(time.Hour)
		e.want(t, "later", 1, 0, 0)
	})
	for name, to := range map[string]int64{"the loser, over": 9, "the loser, same rows as raw": 25} {
		t.Run(name, func(t *testing.T) { // its lost claim
			e := newOwnEnv(t)
			e.first = func(r InsertRequest) error { // raw takes the other one's rows, then ours come, then its pushes
				var err error
				e.inGap(func() { err = e.f.Insert(context.Background(), r) })
				e.other(t, to)
				return err
			}
			e.write(t, 1, 0, 25)
			want := 1
			if to == 25 {
				want = 0
			}
			e.after(time.Minute)
			e.want(t, "after the check", want, 0, 0)
		})
	}
}

// A replica that does not answer keeps the token open; what stays open is "not checked" after 10 minutes, not wrong.
func TestOwnCheckWaitsForEveryReplica(t *testing.T) {
	for _, back := range []bool{true, false} {
		e := newOwnEnv(t)
		e.write(t, 1, 0, 20)
		e.mute = e.f.allReplicas()[1]
		e.after(time.Minute)
		e.want(t, "one silent", 0, 0, 1)
		if back {
			e.mute = ""
			e.after(time.Minute)
			e.want(t, "back", 0, 0, 0)
			if len(e.reads) != 2 || e.reads[1] < 20*time.Minute {
				t.Errorf("reads %v, want the second to reach further back", e.reads)
			}
			continue
		}
		for range 10 {
			e.after(time.Minute)
		}
		e.want(t, "silent for 11 min", 0, 1, 0)
	}
	e := newOwnEnv(t)
	e.write(t, 1, 0, 20)
	e.err = errors.New("no grant")
	for range 8 {
		e.after(time.Minute)
	}
	e.want(t, "reads fail", 0, 0, 1)
	if n := len(slices.DeleteFunc(slices.Clone(e.lc.recs), func(l string) bool { return !strings.Contains(l, "no grant") })); n != 2 {
		t.Errorf("%d log lines in 8 min, want one per 5 min", n)
	}
}

// A clean stop looks once more, also at the newest INSERT; what it cannot read is no count: it happens at every stop.
func TestOwnCheckAtTheStop(t *testing.T) {
	for _, mute := range []bool{false, true} {
		e := newOwnEnv(t)
		e.inGap(func() { e.other(t, 15) })
		e.write(t, 1, 0, 20)
		e.write(t, 2, 21, 30)
		if mute {
			e.mute = e.f.allReplicas()[1]
		}
		e.s.Close()
		if o := e.m.healCount(HealOtherInsert); (!mute && o != 1) || e.m.unchecked != 0 || len(e.s.own.pending) != 0 || len(e.reads) != 1 {
			t.Errorf("silent %v: other_insert %d, unchecked %d, pending %d, reads %d", mute, o, e.m.unchecked, len(e.s.own.pending), len(e.reads))
		}
	}
}

func TestOwnCheckIsBounded(t *testing.T) {
	e := newOwnEnv(t)
	for i := range ownCheckMax + 7 {
		e.s.noteOwn(claimInfo{day: ceDay}, InsertRequest{Token: ceToken(i), Unit: uint32(i + 1)}, e.clock.Now())
	}
	if n := len(e.s.own.pending); n != ownCheckMax || e.s.own.pending[0].token != ceToken(7) {
		t.Fatalf("%d pending, the first %s", n, e.s.own.pending[0].token)
	}
	e.after(time.Minute)
	if e.m.unchecked != 7 || len(e.reads) != 1 {
		t.Errorf("unchecked %d, reads %d; want 7 and 1", e.m.unchecked, len(e.reads))
	}
}

// What must not be counted, from the INSERT to the check.
func TestOwnCheckFalseAlarms(t *testing.T) {
	t.Run("a push fails, the identical retry", func(t *testing.T) {
		e := newOwnEnv(t)
		e.f.mvFail[bkey{0, ceDay, ceToken(0)}] = 1
		e.write(t, 1, 0, 20)
		e.after(time.Minute)
		e.want(t, "", 0, 0, 0)
	})
	t.Run("a block split by a data error", func(t *testing.T) {
		e := newOwnEnv(t)
		e.f.markBad(0, 7)
		res, err := e.s.Write(context.Background(), testBlock(0, 1, 0, 20, t0))
		if err != nil || len(res.Failures) != 1 {
			t.Fatalf("%+v %v, want one failed row", res, err)
		}
		e.after(time.Minute)
		e.want(t, "", 0, 0, 0)
	})
	t.Run("a heal re-sends the rows", func(t *testing.T) {
		e := newOwnEnv(t)
		e.f.dropMV = func(InsertRequest) bool { return true }
		blk := testBlock(0, 1, 0, 20, t0)
		r := InsertRequest{Token: ceToken(0), Unit: 1, Day: ceDay}
		for i := range blk.Rows {
			r.Rows = append(r.Rows, &blk.Rows[i])
		}
		r.QueryID = QueryID{Process: "bb", Seq: 1, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
		_ = e.f.Insert(context.Background(), r)
		e.f.dropMV = nil
		e.write(t, 1, 0, 20)
		if e.m.healCount(HealOK) != 1 {
			t.Fatal("no heal")
		}
		e.after(time.Minute)
		e.want(t, "", 0, 0, 0)
	})
	t.Run("rows mode", func(t *testing.T) {
		e := newOwnEnv(t)
		e.s.cfg.Mode = "rows"
		e.write(t, 1, 0, 0)
		e.after(time.Minute)
		e.want(t, "", 0, 0, 0)
		if len(e.reads) != 0 {
			t.Errorf("%d reads", len(e.reads))
		}
	})
}

// contested: raw has cc's rows 0..20, the rollups have bb's 0..15 under the same token.
func (e *ownEnv) contested(t *testing.T) {
	t.Helper()
	blk := testBlock(0, 1, 0, 20, t0)
	r := InsertRequest{Token: ceToken(0), Unit: 1, Day: ceDay}
	for i := range blk.Rows {
		r.Rows = append(r.Rows, &blk.Rows[i])
	}
	r.QueryID = QueryID{Process: "cc", Seq: 1, Weights: []int{1}, Rows: rowSetOf(r.Rows)}.String()
	e.inGap(func() { e.other(t, 15) })
	if err := e.f.Insert(context.Background(), r); err != nil {
		t.Fatal(err)
	}
}

// The rollup holds another INSERT's rows, and the log row that says so is lost. The heal takes the part for missing and
// its re-send is dropped: that must not be reported as a repair, and it is counted once, also when the own check asks
// about the re-send later.
func TestHealThatWasDroppedIsNotHealed(t *testing.T) {
	e := newOwnEnv(t)
	e.contested(t)
	e.f.logs.mvParts = nil
	e.write(t, 1, 0, 20)
	if e.f.rollup[0][identity{0, 20, t0}] != 0 || e.m.healCount(HealOK) != 0 || e.m.healCount(HealMVOK) != 0 {
		t.Fatalf("rollup has row 20 %d times, healed %d, mv_ok %d; want a rollup that stays short, 0 and 0", e.f.rollup[0][identity{0, 20, t0}], e.m.healCount(HealOK), e.m.healCount(HealMVOK))
	}
	e.want(t, "at the heal", 0, 1, 1)
	for range 12 {
		e.after(time.Minute)
	}
	e.want(t, "after 12 min", 0, 1, 0)
}

// The replica that logged the other INSERT is silent: its rows look like a part that is missing. Then it is back.
func TestHealWithoutTheOtherInsertsReplica(t *testing.T) {
	for _, denied := range []bool{false, true} {
		e := newOwnEnv(t)
		e.contested(t)
		for _, q := range e.f.logs.queries {
			if processOf(q.qid) == "bb" {
				e.mute = q.replica
			}
		}
		if denied {
			e.mute, e.err = "", &IdentityError{HostName: "x"}
		}
		e.write(t, 1, 0, 20)
		if e.m.healCount(HealOK)+e.m.healCount(HealMVOK)+e.m.healCount(HealOtherInsert) != 0 || e.m.unchecked != 1 {
			t.Errorf("denied %v: healed %d, mv_ok %d, other_insert %d, unchecked %d; want 0, 0, 0, 1", denied, e.m.healCount(HealOK), e.m.healCount(HealMVOK), e.m.healCount(HealOtherInsert), e.m.unchecked)
		}
		e.mute, e.err = "", nil
		if _, err := e.s.Write(context.Background(), testBlock(0, 2, 0, 20, t0)); err != nil {
			t.Fatal(err)
		}
		if n := e.m.healCount(HealOtherInsert); n != 1 {
			t.Errorf("denied %v, back: other_insert %d, want 1", denied, n)
		}
	}
}
