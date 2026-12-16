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
	for name, c := range map[string]struct {
		log            TokenLog
		other, missing string
		contested      bool
	}{
		"one INSERT":                         {TokenLog{[]string{a}, []string{a}, map[string][]string{"r1": {a}, "r2": {a}}}, "", "", false},
		"identical retry":                    {TokenLog{[]string{a, a2}, []string{a}, map[string][]string{"r1": {a}, "r2": {a2}}}, "", "", false},
		"identical retry by another process": {TokenLog{[]string{a, sameAsA}, []string{a}, map[string][]string{"r1": {sameAsA}, "r2": {a}}}, "", "", false},
		"other rows, raw first everywhere":   {TokenLog{[]string{a, b}, []string{a}, map[string][]string{"r1": {a}, "r2": {a}}}, "", "", true},
		"one table from other rows":          {TokenLog{[]string{a, b}, []string{a}, map[string][]string{"r1": {a}, "r2": {b}}}, "r2", "", true},
		"a table twice":                      {TokenLog{[]string{a, b}, []string{a}, map[string][]string{"r1": {a, b}, "r2": {a}}}, "r1", "", true},
		"creator not logged, one row set":    {TokenLog{[]string{a, a2}, []string{a}, map[string][]string{"r1": {a}}}, "", "r2", false},
		"creator not logged, two row sets":   {TokenLog{[]string{a, b}, []string{a}, map[string][]string{"r1": {a}}}, "", "r2", true},
		"raw's creator not logged":           {TokenLog{[]string{a}, nil, map[string][]string{"r1": {a}}}, "", "raw", false},
		"nothing logged":                     {TokenLog{}, "", "raw", false},
		"older sink, its own retry": {TokenLog{[]string{"sanzu-sink-aa-1", "sanzu-sink-aa-2"}, []string{"sanzu-sink-aa-1"},
			map[string][]string{"r1": {"sanzu-sink-aa-2"}, "r2": {"sanzu-sink-aa-1"}}}, "", "", false},
		"older sink, a second writer": {TokenLog{[]string{"sanzu-sink-aa-1", b}, []string{b},
			map[string][]string{"r1": {"sanzu-sink-aa-1"}, "r2": {b}}}, "r1", "", true},
	} {
		v := c.log.judge(tables)
		if got := strings.Join(v.other, ","); got != c.other || strings.Join(v.missing, ",") != c.missing || v.contested != c.contested {
			t.Errorf("%s: %+v, want other %q missing %q contested %v", name, v, c.other, c.missing, c.contested)
		}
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
		case strings.Contains(q, "system.part_log"):
			row("ch-01", a, "t_local", "")
			row("ch-01", a, "r1", "")
			row("ch-01", "generated", "r2", "")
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
	if got, want := fmt.Sprint(l.Tables, l.Answered), "[r1 r2] [ch-01]"; got != want {
		t.Errorf("tables and answered %s, want %s", got, want)
	}
	v := l.Tokens["tok"].judge(l.Tables)
	if len(l.Tokens["tok"].Inserts) != 2 || v.raw != a || strings.Join(v.other, ",") != "r2" || strings.Join(v.by, ",") != b {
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
	if len(sqls) != 3 || !strings.Contains(sqls[2], "error = 0") || !strings.Contains(sqls[2], "'generated'") {
		t.Errorf("queries %q", sqls)
	}
}
