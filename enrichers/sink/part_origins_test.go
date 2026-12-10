package sink

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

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
}

func (f *partLogCH) run(t *testing.T, names []string) ([]PartOrigin, bool) {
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
		case strings.Contains(q, "system.part_log") && strings.Contains(q, "merged_from"):
			for _, e := range f.events {
				write(e)
			}
		case strings.Contains(q, "system.replicas") && strings.Contains(q, "zookeeper_path"):
			if f.zkPath != "" {
				write(map[string]any{"p": f.zkPath})
			}
		case strings.Contains(q, "system.zookeeper") && strings.Contains(q, "deduplication_hashes"):
			y := f.young
			if y == nil {
				y = []string{}
			}
			write(map[string]any{"n": f.n, "oldest": f.oldest, "young": y})
		case strings.Contains(q, "system.query_log") && strings.Contains(q, "initial_query_id"):
			for _, e := range f.events {
				if id, _ := e["query_id"].(string); id != "" && e["event_type"] == "NewPart" {
					write(map[string]string{"query_id": id, "initial_query_id": id, "tok": "flows-raw:3:" + id + ":1:s1"})
				}
			}
		}
	}))
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupSeconds: 1200})
	if err != nil {
		t.Fatal(err)
	}
	o, complete, err := b.PartOrigins(context.Background(), 20261210, names, f.hosts)
	if err != nil {
		t.Fatal(err)
	}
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
