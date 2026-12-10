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

// partLogServer is a fake ClickHouse for PartOrigins: it answers the part_log walk with events, the reference
// query (highest block an INSERT created at least identical_retry_timeout + margin ago) with refBlock (< 0:
// no such part), and the token lookup with a token for every logged NewPart.
func partLogServer(t *testing.T, events []map[string]any, refBlock int64) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body) + r.URL.Query().Get("query")
		write := func(v any) {
			b, _ := json.Marshal(v)
			w.Write(append(b, '\n'))
		}
		switch {
		case strings.Contains(q, "system.part_log") && strings.Contains(q, "merged_from"):
			for _, e := range events {
				write(e)
			}
		case strings.Contains(q, "system.part_log") && strings.Contains(q, "toInt64OrNull"):
			if refBlock >= 0 {
				write(map[string]any{"m": refBlock, "n": 1})
			} else {
				write(map[string]any{"m": 0, "n": 0})
			}
		case strings.Contains(q, "system.query_log") && strings.Contains(q, "initial_query_id"):
			for _, e := range events {
				if id, _ := e["query_id"].(string); id != "" && e["event_type"] == "NewPart" {
					write(map[string]string{"query_id": id, "initial_query_id": id, "tok": "flows-raw:3:" + id + ":1:s1"})
				}
			}
		}
	}))
}

func partOrigins(t *testing.T, events []map[string]any, refBlock int64, names []string) ([]PartOrigin, bool) {
	t.Helper()
	srv := partLogServer(t, events, refBlock)
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupSeconds: 1200})
	if err != nil {
		t.Fatal(err)
	}
	o, complete, err := b.PartOrigins(context.Background(), 20261210, names, nil)
	if err != nil {
		t.Fatal(err)
	}
	return o, complete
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
