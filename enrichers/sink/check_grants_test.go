package sink

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A user without SELECT on system.tables / system.settings / system.merge_tree_settings must still
// connect (with warnings): a failing start-up check keeps Connect retrying forever and every message
// waits, with the cause only in an ERROR log line.
func TestCheckToleratesMissingOptionalGrants(t *testing.T) {
	denied := func(w http.ResponseWriter) {
		w.Header().Set("X-ClickHouse-Exception-Code", "497")
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, "Code: 497. DB::Exception: u: Not enough privileges. (ACCESS_DENIED)")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body) + r.URL.Query().Get("query")
		switch {
		case strings.Contains(q, "system.tables"), strings.Contains(q, "system.settings"), strings.Contains(q, "merge_tree_settings"):
			denied(w)
		case strings.Contains(q, "system.clusters"):
			io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n"+`{"shard_num":1,"shard_weight":1,"replica_num":2,"host_name":"b"}`+"\n")
		case strings.Contains(q, "timezone()"):
			io.WriteString(w, `{"tz":"UTC"}`+"\n")
		case strings.Contains(q, "system.one"):
			// the sink must not need this grant any more
			denied(w)
		default: // lookup, detail, replication_queue: nothing stored, nothing pending
		}
	}))
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupWindow: 100000})
	if err != nil {
		t.Fatal(err)
	}
	topo, err := b.Check(context.Background())
	if err != nil {
		t.Fatalf("Check failed on missing optional grants: %v", err)
	}
	if topo.Shards != 1 || len(topo.Warnings) != 3 {
		t.Fatalf("topology %+v: want 1 shard and 3 warnings (window, MV dedup setting, foreground insert)", topo)
	}
}

// deduplicate_blocks_in_dependent_materialized_views off makes the identical re-send (and so the heal)
// unsound: start-up fails rather than warns.
func TestCheckFailsWhenRollupsDoNotDeduplicate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body) + r.URL.Query().Get("query")
		switch {
		case strings.Contains(q, "deduplicate_blocks_in_dependent_materialized_views"):
			io.WriteString(w, `{"value":"0"}`+"\n")
		case strings.Contains(q, "system.clusters"):
			io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n")
		case strings.Contains(q, "timezone()"):
			io.WriteString(w, `{"tz":"UTC"}`+"\n")
		case strings.Contains(q, "system.tables"):
			io.WriteString(w, `{"engine_full":"ReplicatedMergeTree replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600"}`+"\n")
		}
	}))
	defer srv.Close()
	b, _ := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupWindow: 100000, MinDedupSeconds: 1200})
	if _, err := b.Check(context.Background()); err == nil || !strings.Contains(err.Error(), "deduplicate_blocks_in_dependent_materialized_views") {
		t.Fatalf("want a config error naming the setting, got %v", err)
	}
}
