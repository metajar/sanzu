package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

func qidOf(process string, seq int, hash string) string {
	return QueryID{Process: process, Seq: uint64(seq), Weights: []int{1}, Rows: RowSet{N: 10, Hash: strings.Repeat(hash, 16)}}.String()
}

func TestTokenVerdict(t *testing.T) {
	a, a2, b, sameAsA := qidOf("aa", 1, "1"), qidOf("aa", 2, "1"), qidOf("bb", 1, "2"), qidOf("bb", 2, "1")
	tables := []string{"r1", "r2"}
	log := func(inserts, raw []string, r1, r2 []string, dropped ...string) TokenLog {
		return TokenLog{Inserts: inserts, Raw: raw, Rollups: map[string][]string{"r1": r1, "r2": r2}, Dropped: dropped}
	}
	type l = []string
	c3 := qidOf("cc", 1, "3")
	old1, old2 := "sanzu-sink-aa-1", "sanzu-sink-aa-2"
	for name, c := range map[string]struct {
		log                     TokenLog
		other, unknown, missing string
	}{
		"one INSERT":                         {log(l{a}, l{a}, l{a}, l{a}), "", "", ""},
		"identical retry":                    {log(l{a, a2}, l{a}, l{a}, l{a2}, "r1"), "", "", ""},
		"identical retry by another process": {log(l{a, sameAsA}, l{a}, l{sameAsA}, l{a}, "r1", "r2"), "", "", ""},
		"other rows, raw first everywhere":   {log(l{a, b}, l{a}, l{a}, l{a}, "r1", "r2"), "", "", ""},
		"one table from other rows":          {log(l{a, b}, l{a}, l{a}, l{b}, "r1", "r2"), "r2", "", ""},
		"a table twice":                      {log(l{a, b}, l{a}, l{a, b}, l{a}), "r1", "", ""},
		// the part exists (389), no log names its creator: a time limit between the commit and the log row
		"creator not logged, one row set":    {log(l{a, a2}, l{a}, l{a}, nil, "r1", "r2"), "", "", ""},
		"creator not logged, two row sets":   {log(l{a, b}, l{a}, l{a}, nil, "r1", "r2"), "", "r2", ""},
		"raw's creator not logged, one set":  {log(l{a, a2}, nil, l{a}, nil, "r2"), "", "", ""},
		"raw's creator not logged, two sets": {log(l{a, b}, nil, l{a}, l{a}), "", "r1,r2", ""},
		"no part in any log, one row set":    {log(l{a, a2}, l{a}, l{a}, nil, "r1"), "", "", "r2"},
		"no part in any log, two row sets":   {log(l{a, b}, l{a}, l{a}, nil, "r1"), "", "", "r2"},
		// not every INSERT of the token is known: never right
		"creator not logged, one row set, a gap":     {log(l{a, a2}, l{a}, l{a}, nil, "r1", "r2"), "", "r2", ""},
		"creator not logged, an older sink's INSERT": {log(l{old1, old2}, l{old1}, l{old1}, nil, "r2"), "", "r2", ""},
		"creator not logged, a foreign query id":     {log(l{a, "generated"}, l{a}, l{a}, nil, "r2"), "", "r2", ""},
		"raw's creator not logged, one set, a gap":   {log(l{a, a2}, nil, l{a}, l{a}), "", "r1,r2", ""},
		"every creator logged, a gap":                {log(l{a, a2}, l{a}, l{a}, l{a2}), "", "", ""},
		"two raw parts, other rows":                  {log(l{a, b}, l{a, b}, l{a}, l{b}), "", "r1,r2", ""},
		"two raw parts, the other order":             {log(l{b, a}, l{b, a}, l{a}, l{b}), "", "r1,r2", ""},
		"two raw parts, a third INSERT in a rollup":  {log(l{a, b, c3}, l{b, a}, l{c3}, l{b}), "r1", "r1,r2", ""},
		"two raw parts, the same rows":               {log(l{a, a2}, l{a2, a}, l{a}, l{a2}), "", "", ""},
		"one of each":                                {log(l{a, b}, l{a}, l{b}, nil, "r2"), "r1", "r2", ""},
		"nothing logged":                             {TokenLog{}, "", "", "r1,r2"},
		"older sink, its own retry":                  {log(l{old1, old2}, l{old1}, l{old2}, l{old1}), "", "", ""},
		"older sink, a second writer":                {log(l{old1, b}, l{b}, l{old1}, l{b}), "r1", "", ""},
	} {
		v := c.log.judge(TokenLogs{Tables: tables}, !strings.HasSuffix(name, "a gap"))
		if strings.Join(v.other, ",") != c.other || strings.Join(v.unknown, ",") != c.unknown || strings.Join(v.missing, ",") != c.missing || v.logged != (name != "nothing logged") {
			t.Errorf("%s: %+v, want other %q unknown %q missing %q", name, v, c.other, c.unknown, c.missing)
		}
	}
}

// uncheckedCount: countMetrics with the optional RollupsUnchecked.
type uncheckedCount struct {
	countMetrics
	unchecked int
}

func (m *uncheckedCount) RollupsUnchecked(n int) { m.unchecked += n }

// A rollup part that no server logged (the INSERT hit its time limit after the commit, seen live in a hand-over): its
// identical retry is dropped there. A new owner must not conclude that the part was never written.
func TestPartWithoutALoggedCreator(t *testing.T) {
	for _, c := range []struct {
		name                  string
		second                int64 // the last offset of the second INSERT (the first has 0..9); -1: there is none
		claim                 int64 // the new owner's claim is 0..claim
		unver, unchecked, ins int
	}{
		{"identical retry", 9, 9, 0, 0, 0},
		{"identical retry, the claim holds only some of the rows", 9, 4, 0, 0, 0},
		{"identical retry, a gap in the logs", 9, 9, 0, 1, 0},
		{"other rows", 4, 9, 0, 1, 0},
		{"no 389 row: the part is missing for all the logs say", -1, 9, 0, 0, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock, m := newVClock(), &uncheckedCount{}
			f := newFake(clock, 2, 1, faultCfg{rollups: 2})
			f.pushRows = map[pushKey]string{} // MVOK comes from the logs
			send := func(seq uint64, to int64) {
				blk := testBlock(0, 1, 0, to, t0)
				req := InsertRequest{Token: ceToken(0), Unit: 1, Day: ceDay}
				for i := range blk.Rows {
					req.Rows = append(req.Rows, &blk.Rows[i])
				}
				req.QueryID = QueryID{Process: "aa", Seq: seq, Weights: []int{1}, Rows: rowSetOf(req.Rows)}.String()
				if err := f.Insert(context.Background(), req); err != nil {
					t.Fatal(err)
				}
			}
			send(1, 9)
			f.logs.mvParts = slices.DeleteFunc(f.logs.mvParts, func(r mvRow) bool { return r.table == 2 })
			if c.second >= 0 {
				send(2, c.second)
			}
			if strings.HasSuffix(c.name, "a gap in the logs") { // another INSERT with the token may be missing
				f.logs.gone = append(f.logs.gone, goneRow{queryRow{replica: f.allReplicas()[0], at: clock.Now()}, "crash"})
			}
			inserts := 0
			be := &insertHook{f, func(ctx context.Context, r InsertRequest) error { inserts++; return f.Insert(ctx, r) }}
			s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1, Metrics: m, HealLogWait: 10 * time.Second}, be)
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err := s.Write(context.Background(), testBlock(0, 1, 0, c.claim, t0)); err != nil {
				t.Fatal(err)
			}
			if int(m.rollupsUnver.Load()) != c.unver || m.unchecked != c.unchecked || inserts != c.ins {
				t.Errorf("unverified %d, unchecked %d, INSERTs %d; want %d, %d, %d", m.rollupsUnver.Load(), m.unchecked, inserts, c.unver, c.unchecked, c.ins)
			}
		})
	}
}

// otherRun: A and B send the unit 0 token; B's INSERT runs between A's raw commit and A's push (overtaken) or after
// both. Then a successor gets all the rows again and finds them stored.
func otherRun(t *testing.T, aTo, bTo int64, overtaken bool, rollups int) (*countMetrics, []string, *fakeCH) {
	t.Helper()
	clock, lc, m := newVClock(), &logCapture{}, &countMetrics{}
	f := newFake(clock, 2, 1, faultCfg{rollups: rollups, pOvertake: 1})
	f.ovRNG, f.pushRows = rand.New(rand.NewSource(1)), map[pushKey]string{}
	send := func(p string, to int64) {
		blk := testBlock(0, 1, 0, to, t0)
		var rows []*Row
		for i := range blk.Rows {
			rows = append(rows, &blk.Rows[i])
		}
		id := QueryID{Process: p, Seq: 1, Weights: []int{1}, Rows: rowSetOf(rows)}.String()
		if err := f.Insert(context.Background(), InsertRequest{Rows: rows, Token: ceToken(0), Unit: 1, Day: ceDay, QueryID: id}); err != nil {
			t.Fatal(err)
		}
	}
	f.inGap = func() {
		f.inGap = nil
		if overtaken {
			send("bb", bTo)
		}
	}
	send("aa", aTo)
	f.inGap = nil
	if !overtaken {
		send("bb", bTo)
	}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1, Metrics: m, Log: slog.New(lc), HealLogWait: 10 * time.Second}, f)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	for range 2 { // a second look at the same part counts nothing more
		if _, err := s.Write(context.Background(), testBlock(0, 1, 0, max(aTo, bTo), t0)); err != nil {
			t.Fatal(err)
		}
	}
	return m, slices.DeleteFunc(lc.recs, func(l string) bool { return !strings.Contains(l, " verify_rollups=") }), f
}

// Reviewer A's two cases and two controls: a rollup that differs from raw is counted, one that does not is not.
func TestOtherInsertInARollupIsCounted(t *testing.T) {
	for _, c := range []struct {
		name      string
		a, b      int64
		overtaken bool
		want      int
	}{
		{"short", 20, 15, true, 1}, {"over", 9, 25, true, 1}, {"control short", 20, 15, false, 0}, {"control over", 9, 25, false, 0},
		{"same rows, another process", 20, 20, true, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, lines, f := otherRun(t, c.a, c.b, c.overtaken, 1)
			differs := 0
			for o := int64(0); o <= min(c.a, 25); o++ { // A's rows are raw's under the contested token
				if f.rollup[0][identity{0, o, t0}] != 1 {
					differs = 1
				}
			}
			if c.b > c.a && f.rollup[0][identity{0, c.b, t0}] != 1 {
				differs = 1
			}
			if differs != c.want {
				t.Fatalf("the rollup differs %d, the case expects %d", differs, c.want)
			}
			if int(m.rollupsUnver.Load()) != c.want || int(m.healCount(HealOtherInsert)) != c.want || len(lines) != c.want {
				t.Fatalf("unverified %d, other_insert %d, want %d; lines %q", m.rollupsUnver.Load(), m.healCount(HealOtherInsert), c.want, lines)
			}
			if c.want == 1 && (!strings.Contains(lines[0], "token="+ceToken(0)+" ") || !strings.Contains(lines[0], "tables=rollup1 ") ||
				!strings.Contains(lines[0], "raw_insert=sanzu-sink-aa-1-") || !strings.Contains(lines[0], "rollup_inserts=sanzu-sink-bb-1-")) {
				t.Errorf("line %q", lines[0])
			}
		})
	}
}

// TestTokenLogs: the SQL's answer is put together: a forwarded INSERT under its own id, a server that is silent in one
// of the queries, and only created parts asked for.
func TestTokenLogs(t *testing.T) {
	a, b := qidOf("aa", 1, "1"), qidOf("bb", 1, "2")
	var sqls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body)
		row := func(h, a, b, c string) { json.NewEncoder(w).Encode(map[string]string{"h": h, "a": a, "b": b, "c": c}) }
		if !strings.Contains(q, "SELECT hostName() AS h, '' AS a") {
			return
		}
		sqls = append(sqls, q)
		row("ch-01", "", "", "")
		switch {
		case strings.Contains(q, "uptime()"):
			for h, up := range map[string]string{"ch-01": "3601", "ch-02": "3599"} {
				row(h, "", "", "")
				row(h, "up", up, "")
				row(h, "older", "query_log", "")
				row(h, "older", "part_log", "")
			}
		case strings.Contains(q, "system.part_log"):
			row("ch-01", a, "t_local", "0")
			row("ch-01", a, "r1", "0")
			row("ch-01", a, "r2", "389")
			row("ch-01", "generated", "r2", "0")
			row("ch-01", "generated", "t_local", "389")
		case strings.Contains(q, "query_id != initial_query_id"):
			row("ch-02", "", "", "")
			row("ch-02", "generated", b, "")
		default:
			row("ch-02", "", "", "")
			row("ch-01", a, a, "tok")
			row("ch-02", b, b, "tok")
		}
	}))
	defer srv.Close()
	be, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", RollupTables: []string{"r1", "r2"}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := be.TokenLogs(context.Background(), []string{"tok"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprint(l.Tables, l.Answered, l.Whole), "[r1 r2] [ch-01] [ch-01]"; got != want {
		t.Errorf("tables and answered %s, want %s", got, want)
	}
	v := l.Tokens["tok"].judge(l, true)
	if len(l.Tokens["tok"].Inserts) != 2 || v.raw != a || strings.Join(v.other, ",") != "r2" || strings.Join(v.by, ",") != b || fmt.Sprint(l.Tokens["tok"].Dropped) != "[r2]" {
		t.Errorf("%+v, verdict %+v", l.Tokens["tok"], v)
	}
	granted := strings.Fields("query_id initial_query_id type event_date event_time Settings database table partition_id part_name event_type error rows merged_from")
	for _, q := range sqls { // the sink's user may read these columns only (sanzu-users.xml)
		for _, w := range regexp.MustCompile(`[a-z]+_[a-z_]+`).FindAllString(q, -1) {
			if (strings.HasPrefix(w, "query_") || strings.HasPrefix(w, "event_") || strings.HasPrefix(w, "part_")) && w != "query_log" && w != "part_log" && !slices.Contains(granted, w) {
				t.Errorf("column %s is not granted", w)
			}
		}
	}
	if len(sqls) != 4 || !strings.Contains(sqls[2], "error IN (0, 389)") || !strings.Contains(sqls[2], "'generated'") {
		t.Errorf("queries %q", sqls)
	}
}
