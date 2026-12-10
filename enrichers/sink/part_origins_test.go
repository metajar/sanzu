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

// partLogServer answers PartOrigins' part_log query with the given events and every other query with no
// rows, and records whether the part_log query asked for DownloadPart events.
func partLogServer(t *testing.T, events []map[string]any, askedDownload *bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body) + r.URL.Query().Get("query")
		if strings.Contains(q, "system.part_log") && strings.Contains(q, "merged_from") {
			if askedDownload != nil {
				*askedDownload = strings.Contains(q, "'DownloadPart'")
			}
			for _, e := range events {
				b, _ := json.Marshal(e)
				w.Write(append(b, '\n'))
			}
			return
		}
		if strings.Contains(q, "system.query_log") && strings.Contains(q, "initial_query_id") {
			for _, e := range events { // every logged INSERT carries its token
				if id, _ := e["query_id"].(string); id != "" && e["event_type"] == "NewPart" {
					b, _ := json.Marshal(map[string]string{"query_id": id, "initial_query_id": id, "tok": "flows-raw:3:" + id + ":1:s1"})
					w.Write(append(b, '\n'))
				}
			}
		}
	}))
}

func partOrigins(t *testing.T, events []map[string]any, names []string) ([]PartOrigin, bool, bool) {
	t.Helper()
	var asked bool
	srv := partLogServer(t, events, &asked)
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupSeconds: 1200})
	if err != nil {
		t.Fatal(err)
	}
	o, complete, err := b.PartOrigins(context.Background(), 20261210, names, nil)
	if err != nil {
		t.Fatal(err)
	}
	return o, complete, asked
}

// A young merge source whose creating INSERT is not in part_log (the inserting replica crashed before its
// log flush, or is down) has only a DownloadPart on the other replica. It must not be taken as older than
// the window: the heal cannot identify the INSERT, so PartOrigins reports the history incomplete and the
// heal counts it (no_log). Before the fix the source was skipped and complete stayed true: nothing healed,
// nothing counted (verifier finding 2).
func TestMergeSourceOnlyDownloadedIsCountedNotSkipped(t *testing.T) {
	events := []map[string]any{
		{"h": "ch-02", "part_name": "20261210_10_11_1", "event_type": "MergeParts", "rows": 2000, "query_id": "", "at": 1765000000, "age": 30, "merged_from": []string{"20261210_10_10_0", "20261210_11_11_0"}},
		{"h": "ch-02", "part_name": "20261210_10_10_0", "event_type": "DownloadPart", "rows": 1000, "query_id": "", "at": 1765000000, "age": 40, "merged_from": []string{}},
		{"h": "ch-02", "part_name": "20261210_11_11_0", "event_type": "DownloadPart", "rows": 1000, "query_id": "", "at": 1765000000, "age": 40, "merged_from": []string{}},
	}
	_, complete, asked := partOrigins(t, events, []string{"20261210_10_11_1"})
	if !asked {
		t.Error("the part_log query does not read DownloadPart events")
	}
	if complete {
		t.Fatal("a young merge source with only a DownloadPart was taken as old: complete = true, so the heal neither heals nor counts it")
	}
}

// A source fetched only before identical_retry_timeout, or with no event at all, is older than anything a
// retry could be about: it stays skipped, so a merge with an old part does not raise a false count.
func TestOldMergeSourceStaysSkipped(t *testing.T) {
	events := []map[string]any{
		{"h": "ch-02", "part_name": "20261210_1_11_2", "event_type": "MergeParts", "rows": 2000, "query_id": "", "at": 1765000000, "age": 30, "merged_from": []string{"20261210_1_9_1", "20261210_10_10_0", "20261210_11_11_0"}},
		// 20261210_1_9_1: no event in the window at all
		{"h": "ch-02", "part_name": "20261210_10_10_0", "event_type": "DownloadPart", "rows": 1000, "query_id": "", "at": 1765000000, "age": 650, "merged_from": []string{}},
		{"h": "ch-01", "part_name": "20261210_11_11_0", "event_type": "NewPart", "rows": 1000, "query_id": "q11", "at": 1765000000, "age": 40, "merged_from": []string{}},
		{"h": "ch-02", "part_name": "20261210_11_11_0", "event_type": "DownloadPart", "rows": 1000, "query_id": "", "at": 1765000000, "age": 39, "merged_from": []string{}},
	}
	o, complete, _ := partOrigins(t, events, []string{"20261210_1_11_2"})
	if !complete {
		t.Fatal("an old source (no event, or fetched before identical_retry_timeout) made the history incomplete")
	}
	if len(o) != 1 || o[0].Part != "20261210_11_11_0" {
		t.Fatalf("origins %+v, want the one logged INSERT 20261210_11_11_0", o)
	}
}
