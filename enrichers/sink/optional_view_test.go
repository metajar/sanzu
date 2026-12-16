package sink

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
)

// filterView: rollup2 belongs to a view whose WHERE let no row through, so no log has a part there. named: rollup_tables
// names the table.
type filterView struct {
	ownBackend
	named bool
}

func (b filterView) TokenLogs(ctx context.Context, tokens []string, since time.Duration) (TokenLogs, error) {
	l, err := b.ownBackend.TokenLogs(ctx, tokens, since)
	for _, x := range l.Tokens {
		delete(x.Rollups, "rollup2")
	}
	if !b.named {
		l.Tables, l.Optional = []string{"rollup1"}, []string{"rollup2"}
	}
	return l, err
}

func (b filterView) PartOrigins(ctx context.Context, day int, names, hosts []string, since time.Duration) ([]PartOrigin, string, error) {
	os, why, err := b.ownBackend.PartOrigins(ctx, day, names, hosts, since)
	for i := range os {
		os[i].MVOK = !b.named
	}
	return os, why, err
}

func TestOwnViewThatFilters(t *testing.T) {
	for _, named := range []bool{false, true} {
		e := newOwnEnv(t)
		be := filterView{ownBackend{e.f, e}, named}
		e.s.be = be
		for i := range int64(20) {
			e.write(t, uint64(i+1), i*10, i*10+9)
		}
		warned := func() int {
			return len(slices.DeleteFunc(slices.Clone(e.lc.recs), func(l string) bool { return !strings.Contains(l, "name the table in rollup_tables") }))
		}
		e.after(time.Minute)
		if named {
			e.want(t, "named, after the first round", 0, 0, 20)
			for range 12 {
				e.after(time.Minute)
			}
			e.want(t, "named, after 13 min", 0, 20, 0)
			if warned() != 0 {
				t.Error("named: warned")
			}
			continue
		}
		e.want(t, "after the first round", 0, 0, 0)
		// the claim comes again, to another process
		m := &uncheckedCount{}
		s := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1, Metrics: m, Log: slog.New(e.lc), HealLogWait: 10 * time.Second}, be)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		n, at := len(e.f.logs.queries), e.clock.Now()
		if _, err := s.Write(context.Background(), testBlock(0, 1, 0, 9, t0)); err != nil {
			t.Fatal(err)
		}
		if d := e.clock.Now().Sub(at); d >= 10*time.Second || len(e.f.logs.queries) != n || m.healCount(HealMVOK) != 1 || m.unchecked != 0 {
			t.Errorf("redelivered: took %v, %d INSERTs, mv_ok %d, unchecked %d; want no wait, 0, 1, 0", d, len(e.f.logs.queries)-n, m.healCount(HealMVOK), m.unchecked)
		}
		if n := warned(); n != 2 { // one per process
			t.Errorf("%d warnings of two processes, want 2", n)
		}
	}
}

func TestOptionalTableVerdict(t *testing.T) {
	a, b := qidOf("aa", 1, "1"), qidOf("bb", 1, "2")
	logs := TokenLogs{Tables: []string{"r1"}, Optional: []string{"own"}}
	log := func(own []string, dropped ...string) TokenLog {
		return TokenLog{Inserts: []string{a, b}, Raw: []string{a}, Rollups: map[string][]string{"r1": {a}, "own": own}, Dropped: dropped}
	}
	if v := log(nil).judge(logs, true); len(v.missing)+len(v.other)+len(v.unknown) != 0 || strings.Join(v.absent, ",") != "own" {
		t.Errorf("no part: %+v", v)
	}
	if v := log([]string{b}).judge(logs, true); strings.Join(v.other, ",") != "own" {
		t.Errorf("a part of other rows: %+v", v)
	}
	if v := log(nil, "own").judge(logs, true); strings.Join(v.unknown, ",") != "own" {
		t.Errorf("a part of an unknown creator: %+v", v)
	}
}

// mv_ok asks for a part in rollup_tables and the shipped sketches, not in the target of an operator's own view.
func TestRequiredViewTargets(t *testing.T) {
	for _, c := range []struct {
		name, target string
		rollups      []string
		ok           bool
	}{
		{"an own view", "d.mine", []string{"r1"}, true},
		{"named in rollup_tables", "d.mine", []string{"r1", "mine"}, false},
		{"a sketch", "d.flows_distinct_5m_local", []string{"r1"}, false},
	} {
		f := keeper([]map[string]any{ev("ch-01", "20261210_5_5_0", "NewPart", "q5", 10)})
		f.rollups, f.targets = c.rollups, []string{"d.r1", c.target}
		f.pushes = []viewPush{{"q5", "r1", 0}}
		o, _ := f.run(t, []string{"20261210_5_5_0"})
		if len(o) != 1 || o[0].MVOK != c.ok {
			t.Errorf("%s: %+v, want MVOK %v", c.name, o, c.ok)
		}
	}
}
