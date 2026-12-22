package sink

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// rollup_short_unchecked: only for the token that the WARN names, and only if the simulator itself knows why the logs
// could not decide. With whole logs a short rollup that ends as unchecked is a failure.
func TestShortUnchecked(t *testing.T) {
	const day = 20260102
	tok, other := UnitToken("flows-raw", 0, day, 5, 0, 0, 1), UnitToken("flows-raw", 0, day, 5, 1, 0, 1)
	qa, qb := qidOf("aa", 1, "1"), qidOf("bb", 1, "2")
	ct, _ := parseClaimToken(tok)
	row := func(now time.Time, q string) queryRow {
		return queryRow{ct: ct, replica: "ch-1-1", at: now, flushed: now, finished: true, qid: q}
	}
	for _, c := range []struct {
		name  string
		token string // in the WARN; "part=<name>": it names no token but that part
		setup func(f *fakeCH, now time.Time)
		class string
		bad   string
	}{
		{"whole logs", tok, func(*fakeCH, time.Time) {}, "", "SHORT: only unchecked although the logs were whole"},
		{"the WARN names another token", other, func(f *fakeCH, now time.Time) { f.originsErr = errConn }, "", "nobody counted it"},
		{"the WARN names the part only", "part=p7", func(f *fakeCH, now time.Time) { f.originsErr = errConn }, "rollup_short_unchecked_denied", ""},
		{"the WARN names another part only", "part=p8", func(f *fakeCH, now time.Time) { f.originsErr = errConn }, "", "nobody counted it"},
		{"the WARN names the part only, whole logs", "part=p7", func(*fakeCH, time.Time) {}, "", "SHORT: only unchecked although the logs were whole"},
		{"a replica is silent", tok, func(f *fakeCH, now time.Time) { f.down["ch-1-2"] = now.Add(time.Hour) }, "rollup_short_unchecked_silent", ""},
		{"a replica restarted after the INSERT", tok, func(f *fakeCH, now time.Time) { f.down["ch-1-2"] = now.Add(-time.Minute) }, "rollup_short_unchecked_silent", ""},
		{"a replica restarted before the INSERT", tok, func(f *fakeCH, now time.Time) { f.down["ch-1-2"] = now.Add(-30 * time.Minute) }, "", "SHORT: only unchecked"},
		{"log rows lost", tok, func(f *fakeCH, now time.Time) {
			f.logs.gone = append(f.logs.gone, goneRow{row(now.Add(-time.Hour), qb), "lost"})
		}, "rollup_short_unchecked_log_lost", ""},
		{"log rows lost long ago", tok, func(f *fakeCH, now time.Time) {
			f.logs.gone = append(f.logs.gone, goneRow{row(now.Add(-3*time.Hour), qb), "lost"})
		}, "", "SHORT: only unchecked"},
		{"a row is not flushed", tok, func(f *fakeCH, now time.Time) { f.logs.queries[0].flushed = now.Add(time.Second) }, "rollup_short_unchecked_not_flushed", ""},
		{"a denied read", tok, func(f *fakeCH, now time.Time) { f.originsErr = errConn }, "rollup_short_unchecked_denied", ""},
		{"two sets of rows", tok, func(f *fakeCH, now time.Time) { f.logs.queries = append(f.logs.queries, row(now, qb)) }, "rollup_short_unchecked_two_sets", ""},
		{"two INSERTs with the same rows", tok, func(f *fakeCH, now time.Time) {
			f.logs.queries = append(f.logs.queries, row(now, qidOf("bb", 1, "1")))
		}, "", "SHORT: only unchecked"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := newVClock()
			f := newFakeR(clock, 1, 1, 2, faultCfg{rollups: 1})
			f.useStates(1, 1000, time.Hour, 0)
			now := clock.Now()
			id, own := identity{0, 5, 100}, bkey{0, day, tok}
			p := &fpart{id: 9, seq: 7, shard: 0, day: day, token: tok, created: now.Add(-10 * time.Minute), inKeeper: true}
			f.parts = append(f.parts, p, &fpart{id: 10, seq: 8, shard: 0, day: day, token: other, created: p.created, inKeeper: true})
			f.truth.raw[own] = []identity{id}
			f.truth.failed[pushKey{1, own}] = true
			f.truth.sends = map[bkey][]*sendRec{own: {{proc: 1, start: now.Add(-10 * time.Minute)}}}
			f.truth.seen[seenKey{9, 2}] = now.Add(-5 * time.Minute)
			f.truth.acked = map[identity]map[int]time.Time{id: {2: now}}
			f.logs.queries = []queryRow{row(now.Add(-10*time.Minute), qa)}
			c.setup(f, now)
			m := &uncheckedCount{}
			s := &Sink{cfg: Config{Now: clock.Now, Metrics: m, Log: slog.New(&countLog{t: f.truth, f: f, proc: 2})}}
			s.ctx = context.Background()
			s.loc.Store(time.UTC)
			token, part, named := strings.Cut(c.token, "part=")
			var more []any
			if named {
				more = []any{"part", part}
			}
			s.countUnchecked(claimInfo{partition: 0, day: day, shard: 0}, token, "test", []string{"rollup1"}, nil, more...)
			if m.unchecked != 1 {
				t.Fatalf("unchecked %d, want 1", m.unchecked)
			}
			class, bad := f.rollupVerdict(1, id, p, nil)
			if class != c.class || (bad == "") != (c.bad == "") || !strings.Contains(bad, c.bad) {
				t.Errorf("class %q bad %q, want %q %q", class, bad, c.class, c.bad)
			}
		})
	}
}
