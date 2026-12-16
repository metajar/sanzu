package sink

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var (
	periodRe = regexp.MustCompile(`ctime > now\(\) - (\d+)`)
	windowRe = regexp.MustCompile(`event_time >= now\(\) - (\d+)`)
)

// sqlInt returns the first capture of re in q.
func sqlInt(re *regexp.Regexp, q string) int64 {
	m := re.FindStringSubmatch(q)
	if m == nil {
		return -1
	}
	n, _ := strconv.ParseInt(m[1], 10, 64)
	return n
}

// partLogCH is a fake ClickHouse for PartOrigins. It answers the part_log walk with events, the shard's
// zookeeper_path lookup with zkPath ("" none), the Keeper deduplication records with n records whose oldest is
// oldest seconds old and whose recent ones (committed within identical_retry_timeout + margin) name the parts
// in young, and the token lookup with a token for every logged NewPart. It records the queries.
type partLogCH struct {
	events    []map[string]any
	zkPath    string
	n, oldest int64
	young     []string
	hosts     []string // nil: PartOrigins gets no shard hosts
	queries   []string

	since        time.Duration     // elapsed since the sink first saw the parts, as the heal passes it
	youngAge     map[string]int64  // when set: young = the records younger (seconds) than the period the query asks for
	eventAge     map[string]int64  // part name -> age of its part_log events (s); older than the query's window: not returned
	blocksOldest int64             // age of the oldest legacy /blocks record; the query must not let it vouch for coverage
	edgeAge      int64             // age (s) of the count window's oldest kept record (0: fewer records than the window: -1)
	why          string            // the last run's incomplete reason
	noToken      map[string]bool   // query ids query_log has no row for
	tokenOf      map[string]string // the token of a query id (default: one made of the id)

	unlogged []string // the last run: young parts of one INSERT without a creating event

	rollups []string            // RollupTables
	targets []string            // view targets, as system.tables shows them (db.table)
	pushes  []viewPush          // part_log of the rollup tables
	tokenQ  map[string][]tokenQ // per token: the INSERTs that carried it, by query_log
}

// viewPush: a NewPart row of a rollup table (error 0: the part was created; 389: dropped as a duplicate).
type viewPush struct {
	qid, table string
	error      int
}

type tokenQ struct{ qid, typ string }

// shows: a part_log row with this error passes the query's filter.
func shows(q string, err any) bool {
	n, _ := err.(int)
	return n == 0 || !strings.Contains(q, "error = 0")
}

// ask: the answer of the real PartOrigins.
func (f *partLogCH) ask(t *testing.T, names []string) ([]PartOrigin, string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body) + r.URL.Query().Get("query")
		f.queries = append(f.queries, q)
		write := func(v any) {
			b, _ := json.Marshal(v)
			w.Write(append(b, '\n'))
		}
		switch {
		case strings.Contains(q, "create_table_query"):
			for _, t := range f.targets {
				write(map[string]any{"target": t})
			}
		case strings.Contains(q, "system.part_log") && !strings.Contains(q, "merged_from"):
			for _, p := range f.pushes {
				if shows(q, p.error) && strings.Contains(q, "'"+p.qid+"'") {
					write(map[string]any{"query_id": p.qid, "table": p.table})
				}
			}
		case strings.Contains(q, "system.query_log") && strings.Contains(q, "Settings['insert_deduplication_token'] IN ("):
			for tok, qs := range f.tokenQ {
				for _, x := range qs {
					if strings.Contains(q, "'"+tok+"'") && (x.typ == "QueryFinish" || !strings.Contains(q, "type = 'QueryFinish'")) {
						write(map[string]any{"query_id": x.qid, "tok": tok})
					}
				}
			}
		case strings.Contains(q, "system.part_log") && strings.Contains(q, "merged_from"):
			win := sqlInt(windowRe, q)
			for _, e := range f.events {
				if !shows(q, e["error"]) || strings.Contains(q, "hostName() IN (") && !strings.Contains(q, "'"+e["h"].(string)+"'") {
					continue
				}
				if age, ok := f.eventAge[e["part_name"].(string)]; ok && win >= 0 && age > win {
					continue // a part_log event the query's window does not reach
				}
				write(e)
			}
		case strings.Contains(q, "system.replicas") && strings.Contains(q, "zookeeper_path"):
			if f.zkPath != "" {
				write(map[string]any{"p": f.zkPath})
			}
		case strings.Contains(q, "system.zookeeper") && strings.Contains(q, "deduplication_hashes"):
			y := f.young
			if f.youngAge != nil {
				y = nil
				per := sqlInt(periodRe, q)
				for n, age := range f.youngAge {
					if age < per {
						y = append(y, n)
					}
				}
			}
			if y == nil {
				y = []string{}
			}
			oldest := f.oldest
			// the records of /blocks count for the reach only when the query does not restrict "oldest" to the
			// deduplication_hashes path
			if !strings.Contains(q, "maxIf(dateDiff('second', ctime, now()), path = '"+f.zkPath+"/deduplication_hashes')") && f.blocksOldest > oldest {
				oldest = f.blocksOldest
			}
			edge := int64(-1)
			if f.edgeAge > 0 {
				edge = f.edgeAge
			}
			write(map[string]any{"n": f.n, "oldest": oldest, "edge": edge, "young": y})
		case strings.Contains(q, "system.query_log") && strings.Contains(q, "initial_query_id"):
			for _, e := range f.events {
				if id, _ := e["query_id"].(string); id != "" && e["event_type"] == "NewPart" && !f.noToken[id] {
					write(map[string]string{"query_id": id, "initial_query_id": id, "tok": cmp.Or(f.tokenOf[id], "flows-raw:3:"+id+":1:s1")})
				}
			}
		}
	}))
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupSeconds: 1200, RollupTables: f.rollups})
	if err != nil {
		t.Fatal(err)
	}
	o, why, err := b.PartOrigins(context.Background(), 20261210, names, f.hosts, f.since)
	if err != nil {
		t.Fatal(err)
	}
	return o, why
}

func (f *partLogCH) run(t *testing.T, names []string) ([]PartOrigin, bool) {
	t.Helper()
	o, why := f.ask(t, names)
	f.why = why
	complete := why == ""
	f.unlogged = nil
	o = slices.DeleteFunc(o, func(x PartOrigin) bool {
		if x.Unlogged != "" {
			f.unlogged = append(f.unlogged, x.Part)
			f.why += x.Unlogged
			complete = false // not known: the heal has to judge it
		}
		return x.Unlogged != ""
	})
	return o, complete
}

var shard1 = []string{"ch-01", "ch-02"}

// keeper returns a fake whose Keeper records reach back an hour (every recent INSERT is listed) and name young
// as the parts committed within identical_retry_timeout + margin.
func keeper(events []map[string]any, young ...string) *partLogCH {
	return &partLogCH{events: events, zkPath: "/clickhouse/tables/01/d/t_local", n: 500, oldest: 3600, young: young, hosts: shard1}
}

func ev(host, part, typ, qid string, rows int64, from ...string) map[string]any {
	if from == nil {
		from = []string{}
	}
	return map[string]any{"h": host, "part_name": part, "event_type": typ, "rows": rows, "query_id": qid, "at": 1765000000, "merged_from": from}
}

func origParts(o []PartOrigin) []string {
	var p []string
	for _, x := range o {
		p = append(p, x.Part)
	}
	return p
}

// A part with no creating event in part_log must be counted unless Keeper's deduplication records prove that
// no INSERT committed within identical_retry_timeout + margin wrote any of its blocks. Before the fix a merge
// source with no event was taken as old and skipped: complete = true without that INSERT, so the heal neither
// healed nor counted it (verifier rounds 1 and 2). One case each:
func TestYoungPartWithoutCreatingEventIsCounted(t *testing.T) {
	merged := func(part string, from ...string) []map[string]any {
		return []map[string]any{ev("ch-01", part, "MergeParts", "", 2000, from...)}
	}
	cases := []struct {
		name string
		f    *partLogCH
		part string
	}{
		// the verifier's reproduction: the inserting replica crashed right after committing 11_11_0, before its
		// log flush; after its restart it merged 10 and 11 (logged); the other replica never fetched 11
		{"crashed before the fetch, merged after the restart", keeper([]map[string]any{
			ev("ch-01", "20261210_10_11_1", "MergeParts", "", 2000, "20261210_10_10_0", "20261210_11_11_0"),
			ev("ch-01", "20261210_10_10_0", "NewPart", "q10", 1000),
			ev("ch-02", "20261210_10_10_0", "DownloadPart", "", 1000),
		}, "20261210_10_10_0", "20261210_11_11_0"), "20261210_10_11_1"},
		// the other replica fetched 13_13_0 and merged it, its DownloadPart row not flushed yet; the inserting
		// replica's NewPart lost in a crash
		{"fetch not logged yet", keeper(append(merged("20261210_12_13_1", "20261210_12_12_0", "20261210_13_13_0"),
			ev("ch-01", "20261210_12_12_0", "NewPart", "q12", 1000)), "20261210_13_13_0"), "20261210_12_13_1"},
		// a shard with one replica: nobody fetches, the crashed replica's NewPart is lost
		{"single replica", &partLogCH{events: append(merged("20261210_20_21_1", "20261210_20_20_0", "20261210_21_21_0"),
			ev("ch-01", "20261210_20_20_0", "NewPart", "q20", 1000)), zkPath: "/z", n: 90, oldest: 3600,
			young: []string{"20261210_21_21_0"}, hosts: []string{"ch-01"}}, "20261210_20_21_1"},
		// an INSERT committed minutes after higher blocks (a stalled Keeper commit): young by its record
		{"late commit with a low block", keeper(merged("20261210_100_111_2", "20261210_100_110_1", "20261210_111_111_0"),
			"20261210_438_438_0", "20261210_111_111_0"), "20261210_100_111_2"},
		// a merged source whose blocks include a recent INSERT's
		{"source spans a recent INSERT", keeper(merged("20261210_10_51_2", "20261210_10_50_1", "20261210_51_51_0"),
			"20261210_30_30_0"), "20261210_10_51_2"},
		{"requested part, young", keeper(nil, "20261210_21_21_0"), "20261210_21_21_0"},
		{"mutation source, young", keeper([]map[string]any{
			ev("ch-01", "20261210_21_21_0_25", "MutatePart", "", 1000, "20261210_21_21_0")}, "20261210_21_21_0"), "20261210_21_21_0_25"},
		{"downloaded only, young", keeper([]map[string]any{
			ev("ch-02", "20261210_40_41_1", "MergeParts", "", 2000, "20261210_40_40_0", "20261210_41_41_0"),
			ev("ch-02", "20261210_40_40_0", "DownloadPart", "", 1000),
			ev("ch-02", "20261210_41_41_0", "DownloadPart", "", 1000)}, "20261210_41_41_0"), "20261210_40_41_1"},
		// the records do not reach back identical_retry_timeout + margin (a young table, or records evicted):
		// a recent INSERT may be missing from them
		{"records too young", &partLogCH{events: merged("20261210_0_1_1", "20261210_0_0_0", "20261210_1_1_0"),
			zkPath: "/z", n: 40, oldest: 700, hosts: shard1}, "20261210_0_1_1"},
		{"no records", &partLogCH{events: merged("20261210_0_1_1", "20261210_0_0_0", "20261210_1_1_0"),
			zkPath: "/z", hosts: shard1}, "20261210_0_1_1"},
		{"no zookeeper_path", &partLogCH{events: merged("20261210_0_1_1", "20261210_0_0_0", "20261210_1_1_0"),
			n: 500, oldest: 3600, hosts: shard1}, "20261210_0_1_1"},
		// without the shard's hosts another shard's records could be read
		{"no shard hosts", &partLogCH{events: merged("20261210_0_1_1", "20261210_0_0_0", "20261210_1_1_0"),
			zkPath: "/z", n: 500, oldest: 3600}, "20261210_0_1_1"},
		{"unparsable record", keeper(merged("20261210_0_1_1", "20261210_0_0_0", "20261210_1_1_0"), "odd"), "20261210_0_1_1"},
		{"unparsable source name", keeper(merged("20261210_30_31_1", "20261210_30_30_0", "weird")), "20261210_30_31_1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, complete := c.f.run(t, []string{c.part}); complete {
				t.Fatal("a part of unknown or young age was skipped: complete = true, so the heal neither heals nor counts it")
			}
		})
	}
}

// A part none of whose blocks a recent INSERT wrote is older than anything a retry could be about: skipped, no
// count. This covers a replica that catches up, is added, or re-fetches a part, and a mutation of old data
// (verifier round 2, finding 3).
func TestProvablyOldPartsAreSkipped(t *testing.T) {
	src := keeper([]map[string]any{
		ev("ch-02", "20261210_1_11_2", "MergeParts", "", 3000, "20261210_1_9_1", "20261210_10_10_0", "20261210_11_11_0"),
		// 1_9_1: no event in the window at all; 10_10_0: re-fetched by a replica that caught up
		ev("ch-02", "20261210_10_10_0", "DownloadPart", "", 1000),
		ev("ch-01", "20261210_11_11_0", "NewPart", "q11", 1000),
	}, "20261210_11_11_0", "20261210_12_12_0")
	o, complete := src.run(t, []string{"20261210_1_11_2"})
	if !complete {
		t.Fatal("old merge sources made the history incomplete (a false count)")
	}
	if p := origParts(o); len(p) != 1 || p[0] != "20261210_11_11_0" {
		t.Fatalf("origins %v, want the one logged INSERT 20261210_11_11_0", p)
	}
	if _, complete := keeper(nil, "20261210_501_501_0").run(t, []string{"20261210_0_500_6"}); !complete {
		t.Error("a requested part fetched by a catching-up replica, old by Keeper's records, was counted")
	}
	mut := keeper([]map[string]any{ev("ch-01", "20261210_0_500_6_700", "MutatePart", "", 1000, "20261210_0_500_6")}, "20261210_501_501_0")
	if _, complete := mut.run(t, []string{"20261210_0_500_6_700"}); !complete {
		t.Error("an old mutation source was counted")
	}
	// the records reach back exactly identical_retry_timeout + margin (600 + 120 s): covered
	edge := &partLogCH{zkPath: "/z", n: 3, oldest: 720, young: []string{"20261210_22_22_0"}, hosts: shard1}
	if _, complete := edge.run(t, []string{"20261210_21_21_0"}); !complete {
		t.Error("records reaching back exactly the period, a part adjacent to the recent INSERT: counted")
	}
}

// Count eviction: when the count window's oldest kept record (its window-th newest) is inside the period,
// records the period needs may have been evicted by count: an old-looking part is not provably old.
func TestProvablyOldCountEdge(t *testing.T) {
	for _, tc := range []struct {
		edge     int64
		complete bool
	}{{0, true}, {3000, true}, {300, false}} {
		f := keeper(nil)
		f.edgeAge = tc.edge
		if _, complete := f.run(t, []string{"20261210_1_1_0"}); complete != tc.complete {
			t.Errorf("count edge %d s old: complete %v, want %v", tc.edge, complete, tc.complete)
		}
	}
}

// An incomplete history says which branch made it so: the heal's no_log detail names it.
func TestPartOriginsSaysWhyIncomplete(t *testing.T) {
	many := []map[string]any{}
	var from []string
	for i := 1; i <= maxHealLeaves+1; i++ {
		n := fmt.Sprintf("20261210_%d_%d_0", i, i)
		many = append(many, ev("ch-01", n, "NewPart", fmt.Sprintf("q%d", i), 1))
		from = append(from, n)
	}
	many = append(many, ev("ch-01", fmt.Sprintf("20261210_1_%d_1", maxHealLeaves+1), "MergeParts", "m", int64(maxHealLeaves+1), from...))
	for _, tc := range []struct {
		name, part string
		f          *partLogCH
		want       string
	}{
		{"records do not reach back", "20261210_1_1_0", &partLogCH{zkPath: "/z", n: 5, oldest: 100, hosts: shard1}, "source without event, keeper not covering: Keeper's oldest deduplication record is 100 s old"},
		{"no records", "20261210_1_1_0", &partLogCH{zkPath: "/z", n: 0, oldest: 0, hosts: shard1}, "source without event, keeper not covering: Keeper holds no deduplication records"},
		{"count edge inside the period", "20261210_1_1_0", func() *partLogCH { f := keeper(nil); f.edgeAge = 300; return f }(), "source without event, keeper not covering: the count window's oldest kept record is 300 s old"},
		{"young overlap", "20261210_7_7_0", keeper(nil, "20261210_7_7_0"), "source without event, young-overlap: its blocks 7..7 overlap blocks 7..7"},
		{"unparsable name", "garbage", keeper(nil), "source without event, unparsable"},
		{"no shard hosts", "20261210_1_1_0", &partLogCH{zkPath: "/z", n: 500, oldest: 3600}, "source without event, hosts unknown"},
		{"leaf without a token", "20261210_9_9_0", func() *partLogCH {
			f := keeper([]map[string]any{ev("ch-01", "20261210_9_9_0", "NewPart", "q9", 10)})
			f.noToken = map[string]bool{"q9": true}
			return f
		}(), "leaf without token: INSERT q9 (part 20261210_9_9_0) has no insert_deduplication_token"},
		{"leaf cap", fmt.Sprintf("20261210_1_%d_1", maxHealLeaves+1), keeper(many), fmt.Sprintf("leaf cap: the merge history has more than %d INSERT parts", maxHealLeaves)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, complete := tc.f.run(t, []string{tc.part}); complete || !strings.Contains(tc.f.why, tc.want) {
				t.Errorf("complete %v, why %q: want it to contain %q", complete, tc.f.why, tc.want)
			}
		})
	}
	if _, complete := keeper(nil).run(t, []string{"20261210_1_1_0"}); !complete {
		t.Error("an old part with covering records: incomplete")
	}
}

// The Keeper lookups read the claim's shard and table, the deduplication records of that partition, and
// identical_retry_timeout (MinDedupSeconds/2 = 600 s) + 120 s.
func TestKeeperQueries(t *testing.T) {
	f := keeper(nil)
	if _, complete := f.run(t, []string{"20261210_1_1_0"}); !complete {
		t.Fatal("old part counted")
	}
	var zp, rec string
	for _, q := range f.queries {
		if strings.Contains(q, "system.replicas") {
			zp = q
		}
		if strings.Contains(q, "system.zookeeper") {
			rec = q
		}
	}
	for _, want := range []string{"hostName() IN ('ch-01','ch-02')", "table = 't_local'", "database = 'd'"} {
		if !strings.Contains(zp, want) {
			t.Errorf("zookeeper_path query lacks %q:\n%s", want, zp)
		}
	}
	for _, want := range []string{"'/clickhouse/tables/01/d/t_local/deduplication_hashes'", "groupArrayIf(value, ctime > now() - 720 AND startsWith(name, '20261210_')) AS young"} {
		if !strings.Contains(rec, want) {
			t.Errorf("Keeper records query lacks %q:\n%s", want, rec)
		}
	}
}

func TestPartBlocks(t *testing.T) {
	for name, want := range map[string][2]int64{
		"20261210_10_11_1":      {10, 11},
		"20261210_0_233_19_186": {0, 233},
	} {
		lo, hi, ok := partBlocks(name)
		if !ok || lo != want[0] || hi != want[1] {
			t.Errorf("%s: %d %d %v", name, lo, hi, ok)
		}
	}
	for _, name := range []string{"weird", "20261210_x_1_0", "20261210_5_4_0", "a_b"} {
		if _, _, ok := partBlocks(name); ok {
			t.Errorf("%s parsed", name)
		}
	}
}

// EO-N1: a part's age is judged as of when the sink first saw it, not when the heal's query runs. A part
// committed 9 min before the sink saw it (younger than identical_retry_timeout, 600 s) is still recent when the
// query runs 5 min later (14 min old by then, past the 720 s period): it must be counted, not skipped as old.
// The part_log window is widened the same way, so the INSERT's events are still found.
func TestHealAgeAnchoredAtSeenAt(t *testing.T) {
	mk := func(since time.Duration) *partLogCH {
		return &partLogCH{
			events: []map[string]any{ev("ch-01", "20261210_21_21_0", "NewPart", "q21", 1000)},
			zkPath: "/z", n: 500, oldest: 7200, hosts: shard1, since: since,
			youngAge: map[string]int64{"20261210_21_21_0": 840},
			eventAge: map[string]int64{"20261210_21_21_0": 840},
		}
	}
	// the query runs right away: 840 s old = older than the 720 s period, and its events are out of the
	// 720 s window: the only moment the old code was right, and it stays a skip (nothing is recent)
	if o, _ := mk(0).run(t, []string{"20261210_21_21_0"}); len(o) != 0 {
		t.Fatalf("control: a part 14 min old at seenAt has origins %v", origParts(o))
	}
	// seen 9 min after its commit, the query 5 min later: 840 s old at the query, 540 s at seenAt
	f := mk(5 * time.Minute)
	f.youngAge["20261210_21_21_0"] = 840
	f.eventAge["20261210_21_21_0"] = 840
	o, _ := f.run(t, []string{"20261210_21_21_0"})
	if len(o) != 1 {
		t.Fatalf("the part's INSERT events are outside the part_log window although the part was young at seenAt: origins %v", origParts(o))
	}
}

// The Keeper side of EO-N1: a part with no creating event is judged by the records as of seenAt.
func TestHealAgeAnchoredAtSeenAtKeeper(t *testing.T) {
	g := &partLogCH{zkPath: "/z", n: 500, oldest: 7200, hosts: shard1, since: 5 * time.Minute,
		youngAge: map[string]int64{"20261210_21_21_0": 840}}
	if _, complete := g.run(t, []string{"20261210_21_21_0"}); complete {
		t.Fatal("a part young at seenAt was judged old because the heal's query ran 5 min late (skipped, neither healed nor counted)")
	}
	var rec string
	for _, q := range g.queries {
		if strings.Contains(q, "system.zookeeper") {
			rec = q
		}
	}
	if !strings.Contains(rec, "ctime > now() - 1020 ") { // 600 + 120 + 300
		t.Errorf("the Keeper period is not widened by the time since seenAt:\n%s", rec)
	}
}

// EO-N2: Keeper's reach ("oldest") comes from deduplication_hashes only. Legacy /blocks records (a migrated
// instance) are old forever and would make records that stop 3 min back look like they reach 2 h back.
func TestKeeperReachFromDeduplicationHashesOnly(t *testing.T) {
	f := keeper(nil)
	f.oldest = 180 // deduplication_hashes reaches back 3 min only: not covered
	f.blocksOldest = 7200
	f.youngAge = map[string]int64{} // no young record is listed: a recent INSERT may be missing
	if _, complete := f.run(t, []string{"20261210_21_21_0"}); complete {
		t.Fatal("a legacy /blocks record vouched for coverage: a part with no young record was skipped as old")
	}
	var rec string
	for _, q := range f.queries {
		if strings.Contains(q, "system.zookeeper") {
			rec = q
		}
	}
	if !strings.Contains(rec, "maxIf(dateDiff('second', ctime, now()), path = '/clickhouse/tables/01/d/t_local/deduplication_hashes')") {
		t.Errorf("oldest is not restricted to deduplication_hashes:\n%s", rec)
	}
	// /blocks stays in the read for young records: they can only make a part count
	if !strings.Contains(rec, "/blocks'") {
		t.Errorf("young records are no longer read from /blocks:\n%s", rec)
	}
}

// A dropped INSERT's part_log row (error 389) carries a part name that a real part gets later (seen on 26.8.55.16:
// 20251215_2_2_0). It is no origin of that part.
func TestADroppedInsertIsNoOrigin(t *testing.T) {
	const name = "20261210_2_2_0"
	dropped := ev("ch-01", name, "NewPart", "dropped", 16)
	dropped["error"] = 389
	for _, want := range []string{name, "20261210_0_3_1"} { // the part itself, and through a merge
		f := keeper([]map[string]any{dropped, ev("ch-01", name, "NewPart", "stored", 21), ev("ch-01", "20261210_0_3_1", "MergeParts", "", 21, name)})
		o, complete := f.run(t, []string{want})
		if !complete || len(o) != 1 || o[0].Rows != 21 || o[0].Token != "flows-raw:3:stored:1:s1" {
			t.Errorf("%s: complete %v, origins %+v; want the stored INSERT's 21 rows alone", want, complete, o)
		}
	}
}

// Pushed: every rollup's part was created, by whichever INSERT with the token, also by one that failed later. A
// dropped push alone (389) does not show who created the part, nor that it was created.
func TestRollupPartsMustHaveBeenCreated(t *testing.T) {
	const tok = "flows-raw:3:a:1:s1"
	for name, c := range map[string]struct {
		pushes []viewPush
		others []tokenQ
		want   bool
	}{
		"created by the INSERT itself":   {[]viewPush{{"a", "r1", 0}, {"a", "r2", 0}}, nil, true},
		"one dropped, creator not shown": {[]viewPush{{"a", "r1", 0}, {"a", "r2", 389}}, nil, false},
		"one failed":                     {[]viewPush{{"a", "r1", 0}, {"a", "r2", 252}}, nil, false},
		"created by its retry":           {[]viewPush{{"a", "r1", 0}, {"b", "r1", 389}, {"b", "r2", 0}}, []tokenQ{{"b", "QueryFinish"}}, true},
		"created by a retry that failed": {[]viewPush{{"b", "r1", 0}, {"c", "r1", 389}, {"c", "r2", 0}}, []tokenQ{{"b", "ExceptionWhileProcessing"}, {"c", "QueryFinish"}}, true},
	} {
		f := keeper([]map[string]any{ev("ch-01", "20261210_5_5_0", "NewPart", "a", 10)})
		f.rollups, f.pushes, f.tokenQ = []string{"r1", "r2"}, c.pushes, map[string][]tokenQ{tok: append(c.others, tokenQ{"a", "QueryFinish"})}
		o, _ := f.run(t, []string{"20261210_5_5_0"})
		if len(o) != 1 || o[0].MVOK != c.want {
			t.Errorf("%s: %+v, want MVOK %v", name, o, c.want)
		}
	}
}

// A young part of one INSERT without an event is handed to the heal, which judges it by its rows. One that stands for
// several INSERTs cannot be judged so: the history is incomplete.
func TestYoungPartWithoutAnEventIsNamed(t *testing.T) {
	f := keeper([]map[string]any{ev("ch-02", "20261210_1_2_1", "MergeParts", "", 60, "20261210_1_1_0", "20261210_2_2_0"), ev("ch-01", "20261210_2_2_0", "NewPart", "q2", 70)},
		"20261210_1_1_0", "20261210_2_2_0")
	o, _ := f.run(t, []string{"20261210_1_2_1"})
	if len(f.unlogged) != 1 || f.unlogged[0] != "20261210_1_1_0" {
		t.Errorf("unlogged %v, want 20261210_1_1_0", f.unlogged)
	}
	if p := origParts(o); len(p) != 1 || p[0] != "20261210_2_2_0" {
		t.Errorf("origins %v, want the logged INSERT too", p)
	}
	f = keeper(nil, "20261210_1_2_1")
	if _, complete := f.run(t, []string{"20261210_1_2_1"}); complete || len(f.unlogged) != 0 {
		t.Errorf("a part of two INSERTs: complete %v, unlogged %v", complete, f.unlogged)
	}
}
