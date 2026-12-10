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

// partLogCH is a fake ClickHouse for PartOrigins: it answers the part_log walk with events, the reference query
// (highest block an INSERT created at least identical_retry_timeout + margin ago) with ref (< 0: no such part),
// the active-parts check with top (< 0: no active part), and the token lookup with a token for every logged
// NewPart. It records the queries.
type partLogCH struct {
	events   []map[string]any
	ref, top int64
	hosts    []string // nil: PartOrigins gets no shard hosts
	queries  []string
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
		case strings.Contains(q, "system.part_log") && strings.Contains(q, "max(hi)"):
			if f.ref >= 0 {
				write(map[string]any{"ref": f.ref, "n": 1})
			} else {
				write(map[string]any{"ref": 0, "n": 0})
			}
		case strings.Contains(q, "system.parts") && strings.Contains(q, "max_block_number"):
			if f.top >= 0 {
				write(map[string]any{"top": f.top, "n": 1})
			} else {
				write(map[string]any{"top": 0, "n": 0})
			}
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

// partOrigins runs PartOrigins for shard ch-01/ch-02 with a reference block ref whose partition still holds an
// active part at or above it.
func partOrigins(t *testing.T, events []map[string]any, ref int64, names []string) ([]PartOrigin, bool) {
	t.Helper()
	f := &partLogCH{events: events, ref: ref, top: ref + 100, hosts: shard1}
	return f.run(t, names)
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

// A merge source with no creating event in the window must be counted unless its block numbers prove it older
// than identical_retry_timeout. Before the fix it was taken as old and skipped: complete = true without that
// INSERT, so the heal neither healed nor counted it (verifier rounds 1 and 2). One case each:
func TestYoungMergeSourceWithoutCreatingEventIsCounted(t *testing.T) {
	cases := []struct {
		name   string
		events []map[string]any
		ref    int64
		part   string
	}{
		// the verifier's reproduction: the inserting replica crashed right after committing 11_11_0, before its
		// log flush; after its restart it merged 10 and 11 (logged); the other replica never fetched 11
		{"crashed before the fetch, merged after the restart", []map[string]any{
			ev("ch-01", "20261210_10_11_1", "MergeParts", "", 2000, "20261210_10_10_0", "20261210_11_11_0"),
			ev("ch-01", "20261210_10_10_0", "NewPart", "q10", 1000),
			ev("ch-02", "20261210_10_10_0", "DownloadPart", "", 1000),
		}, 9, "20261210_10_11_1"},
		// the other replica fetched 13_13_0 and merged it, but its DownloadPart row is not flushed yet, and the
		// inserting replica's NewPart was lost in a crash
		{"fetch not logged yet", []map[string]any{
			ev("ch-02", "20261210_12_13_1", "MergeParts", "", 2000, "20261210_12_12_0", "20261210_13_13_0"),
			ev("ch-01", "20261210_12_12_0", "NewPart", "q12", 1000),
		}, 11, "20261210_12_13_1"},
		// a shard with one replica: nobody fetches, the crashed replica's NewPart is lost
		{"single replica", []map[string]any{
			ev("ch-01", "20261210_20_21_1", "MergeParts", "", 2000, "20261210_20_20_0", "20261210_21_21_0"),
			ev("ch-01", "20261210_20_20_0", "NewPart", "q20", 1000),
		}, 19, "20261210_20_21_1"},
		// no part of the partition was created long enough ago to compare with: age unknown, so counted
		{"no reference part", []map[string]any{
			ev("ch-01", "20261210_0_1_1", "MergeParts", "", 2000, "20261210_0_0_0", "20261210_1_1_0"),
			ev("ch-01", "20261210_0_0_0", "NewPart", "q0", 1000),
		}, -1, "20261210_0_1_1"},
		// a merge source whose name is not a part name cannot be ordered: counted
		{"unparsable source name", []map[string]any{
			ev("ch-01", "20261210_30_31_1", "MergeParts", "", 2000, "20261210_30_30_0", "weird"),
			ev("ch-01", "20261210_30_30_0", "NewPart", "q30", 1000),
		}, 100, "20261210_30_31_1"},
		// a merged source whose blocks span the reference: its last INSERT is younger than the reference
		{"source spans the reference", []map[string]any{
			ev("ch-01", "20261210_10_51_2", "MergeParts", "", 2000, "20261210_10_50_1", "20261210_51_51_0"),
			ev("ch-01", "20261210_51_51_0", "NewPart", "q51", 1000),
		}, 20, "20261210_10_51_2"},
		// a source one block above the reference
		{"source one block above the reference", []map[string]any{
			ev("ch-01", "20261210_21_22_1", "MergeParts", "", 2000, "20261210_21_21_0", "20261210_22_22_0"),
			ev("ch-01", "20261210_22_22_0", "NewPart", "q22", 1000),
		}, 20, "20261210_21_22_1"},
		// a requested part with no history and a young block (its INSERT not logged)
		{"requested part, young block", nil, 20, "20261210_21_21_0"},
		// a mutation's source with no history and a young block
		{"mutation source, young block", []map[string]any{
			ev("ch-01", "20261210_21_21_0_25", "MutatePart", "", 1000, "20261210_21_21_0"),
		}, 20, "20261210_21_21_0_25"},
		// a source a replica fetched recently whose INSERT is not logged (round 1's case): still counted
		{"downloaded only, young block", []map[string]any{
			ev("ch-02", "20261210_40_41_1", "MergeParts", "", 2000, "20261210_40_40_0", "20261210_41_41_0"),
			ev("ch-02", "20261210_40_40_0", "DownloadPart", "", 1000),
			ev("ch-02", "20261210_41_41_0", "DownloadPart", "", 1000),
		}, 39, "20261210_40_41_1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, complete := partOrigins(t, c.events, c.ref, []string{c.part}); complete {
				t.Fatal("a merge source of unknown or young age was skipped: complete = true, so the heal neither heals nor counts it")
			}
		})
	}
}

// A source whose highest block is not above the reference part's (an INSERT created at least
// identical_retry_timeout + margin ago) is older than anything a retry could be about: skipped, no count.
// This also covers a replica that catches up, is added, or re-fetches a broken part: its fetch is young but
// the part's blocks are old, so nothing is counted (verifier round 2, finding 3).
func TestProvablyOldMergeSourceStaysSkipped(t *testing.T) {
	events := []map[string]any{
		ev("ch-02", "20261210_1_11_2", "MergeParts", "", 3000, "20261210_1_9_1", "20261210_10_10_0", "20261210_11_11_0"),
		// 1_9_1: no event in the window at all; 10_10_0: re-fetched by a replica that caught up
		ev("ch-02", "20261210_10_10_0", "DownloadPart", "", 1000),
		ev("ch-01", "20261210_11_11_0", "NewPart", "q11", 1000),
	}
	o, complete := partOrigins(t, events, 10, []string{"20261210_1_11_2"})
	if !complete {
		t.Fatal("sources at or below the reference block made the history incomplete (a false count)")
	}
	if p := origParts(o); len(p) != 1 || p[0] != "20261210_11_11_0" {
		t.Fatalf("origins %v, want the one logged INSERT 20261210_11_11_0", p)
	}
}

// A requested part (a replica that caught up fetched it, so its local copy is young) and a mutation's source
// with no history in the window are skipped when their blocks are provably old: no false count.
func TestProvablyOldRequestedAndMutatedPartsAreSkipped(t *testing.T) {
	if _, complete := partOrigins(t, nil, 600, []string{"20261210_0_500_6"}); !complete {
		t.Error("a requested part fetched by a catching-up replica, old by its blocks, was counted")
	}
	events := []map[string]any{ev("ch-01", "20261210_0_500_6_700", "MutatePart", "", 1000, "20261210_0_500_6")}
	if _, complete := partOrigins(t, events, 600, []string{"20261210_0_500_6_700"}); !complete {
		t.Error("an old mutation source was counted")
	}
}

// The reference is trusted only within the claim's shard and while the partition still holds an active part at
// or above it: else a part with a low block is not provably old.
func TestReferenceNotTrusted(t *testing.T) {
	events := []map[string]any{
		ev("ch-01", "20261210_10_11_1", "MergeParts", "", 2000, "20261210_10_10_0", "20261210_11_11_0"),
		ev("ch-01", "20261210_11_11_0", "NewPart", "q11", 1000),
	}
	for name, f := range map[string]*partLogCH{
		// a re-created table restarted the numbering: the old reference 50000 has no active part at or above it
		"numbering restarted": {events: events, ref: 50000, top: 11, hosts: shard1},
		"no active part":      {events: events, ref: 50000, top: -1, hosts: shard1},
		// without the shard's hosts the reference would be read across shards, which number blocks separately
		"no shard hosts": {events: events, ref: 50000, top: 60000},
	} {
		if _, complete := f.run(t, []string{"20261210_10_11_1"}); complete {
			t.Errorf("%s: a source with no creating event was taken as old", name)
		}
	}
}

// The reference query reads only the claim's shard, table and partition, only INSERT-created parts, and only
// those at least identical_retry_timeout (MinDedupSeconds/2 = 600 s) + 120 s old.
func TestReferenceQuery(t *testing.T) {
	f := &partLogCH{events: []map[string]any{
		ev("ch-01", "20261210_10_11_1", "MergeParts", "", 2000, "20261210_10_10_0", "20261210_11_11_0"),
		ev("ch-01", "20261210_11_11_0", "NewPart", "q11", 1000),
	}, ref: 10, top: 20, hosts: shard1}
	if _, complete := f.run(t, []string{"20261210_10_11_1"}); !complete {
		t.Fatal("old source counted")
	}
	var ref, act string
	for _, q := range f.queries {
		if strings.Contains(q, "max(hi)") {
			ref = q
		}
		if strings.Contains(q, "max_block_number") {
			act = q
		}
	}
	for _, want := range []string{"event_time <= now() - 720", "hostName() IN ('ch-01','ch-02')", "partition_id = '20261210'",
		"event_type = 'NewPart'", "table = 't_local'", "splitByChar('_', part_name)[3]"} {
		if !strings.Contains(ref, want) {
			t.Errorf("reference query lacks %q:\n%s", want, ref)
		}
	}
	for _, want := range []string{"hostName() IN ('ch-01','ch-02')", "partition_id = '20261210'", "AND active", "table = 't_local'"} {
		if !strings.Contains(act, want) {
			t.Errorf("active-parts query lacks %q:\n%s", want, act)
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
