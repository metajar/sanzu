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
		case strings.Contains(q, "system.columns"):
			io.WriteString(w, `{"table":"t"}`+"\n"+`{"table":"t_local"}`+"\n")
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
	if topo.Shards != 1 || len(topo.Warnings) != 4 {
		t.Fatalf("topology %+v: want 1 shard and 4 warnings (projection, window, MV dedup setting, foreground insert)", topo)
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
			io.WriteString(w, `{"engine_full":"ReplicatedMergeTree replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600","q":"CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT 1)) ENGINE = ReplicatedMergeTree"}`+"\n")
		case strings.Contains(q, "system.columns"):
			io.WriteString(w, `{"table":"t"}`+"\n"+`{"table":"t_local"}`+"\n")
		}
	}))
	defer srv.Close()
	b, _ := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupWindow: 100000, MinDedupSeconds: 1200})
	if _, err := b.Check(context.Background()); err == nil || !strings.Contains(err.Error(), "deduplicate_blocks_in_dependent_materialized_views") {
		t.Fatalf("want a config error naming the setting, got %v", err)
	}
}

// Without the column sanzu_unit on either table, or the projection prov_units, start-up fails and names
// the migration (consult F).
func TestCheckFailsWithoutUnitSchema(t *testing.T) {
	for _, tc := range []struct {
		name, columns, ddl, want string
	}{
		{"no column on the Distributed table", `{"table":"t_local"}`, "PROJECTION prov_units (SELECT 1)", "d.t has no column sanzu_unit"},
		{"no column on the local table", `{"table":"t"}`, "PROJECTION prov_units (SELECT 1)", "d.t_local has no column sanzu_unit"},
		{"no projection", `{"table":"t"}` + "\n" + `{"table":"t_local"}`, "PROJECTION prov_bm (SELECT 1)", "has no projection prov_units"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				q := string(body) + r.URL.Query().Get("query")
				switch {
				case strings.Contains(q, "system.clusters"):
					io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n")
				case strings.Contains(q, "timezone()"):
					io.WriteString(w, `{"tz":"UTC"}`+"\n")
				case strings.Contains(q, "system.columns"):
					io.WriteString(w, tc.columns+"\n")
				case strings.Contains(q, "system.tables"):
					io.WriteString(w, `{"q":"CREATE TABLE d.t_local (x UInt8, `+tc.ddl+`) ENGINE = ReplicatedMergeTree"}`+"\n")
				}
			}))
			defer srv.Close()
			b, _ := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c"})
			_, err := b.Check(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "0215") {
				t.Fatalf("want an error with %q naming migration 0215, got %v", tc.want, err)
			}
		})
	}
}

// Without SELECT(error) ON system.part_log the sink cannot tell a ghost from its own INSERT stored under
// another identity; such a claim would hold for ever: start-up fails rather than warns.
func TestCheckFailsWithoutInsertOutcomes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body) + r.URL.Query().Get("query")
		switch {
		case strings.Contains(q, "system.part_log") && strings.Contains(q, "SELECT error"):
			w.Header().Set("X-ClickHouse-Exception-Code", "497")
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, "Code: 497. DB::Exception: u: Not enough privileges. (Missing permissions: SELECT(error) ON system.part_log). (ACCESS_DENIED)")
		case strings.Contains(q, "system.clusters"):
			io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n")
		case strings.Contains(q, "timezone()"):
			io.WriteString(w, `{"tz":"UTC"}`+"\n")
		case strings.Contains(q, "system.columns"):
			io.WriteString(w, `{"table":"t"}`+"\n"+`{"table":"t_local"}`+"\n")
		case strings.Contains(q, "create_table_query"):
			io.WriteString(w, `{"q":"CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT x GROUP BY x)) ENGINE = MergeTree"}`+"\n")
		default:
		}
	}))
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupWindow: 100000})
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.Check(context.Background())
	if err == nil || !strings.Contains(err.Error(), "SELECT(error) ON system.part_log") {
		t.Fatalf("Check: %v, want a refusal naming the part_log grant", err)
	}
}

// Keeper's parts list is required too: without it claims would hold silently at the first ghost.
func TestCheckFailsWithoutKeeperParts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body) + r.URL.Query().Get("query")
		switch {
		case strings.Contains(q, "zookeeper_path AS p, replica_name AS r FROM clusterAllReplicas"):
			w.Header().Set("X-ClickHouse-Exception-Code", "497")
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, "Code: 497. DB::Exception: u: Not enough privileges. (Missing permissions: SELECT(zookeeper_path) ON system.replicas). (ACCESS_DENIED)")
		case strings.Contains(q, "system.clusters"):
			io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n")
		case strings.Contains(q, "timezone()"):
			io.WriteString(w, `{"tz":"UTC"}`+"\n")
		case strings.Contains(q, "system.columns"):
			io.WriteString(w, `{"table":"t"}`+"\n"+`{"table":"t_local"}`+"\n")
		case strings.Contains(q, "create_table_query"):
			io.WriteString(w, `{"q":"CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT x GROUP BY x)) ENGINE = MergeTree"}`+"\n")
		default:
		}
	}))
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupWindow: 100000})
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.Check(context.Background())
	if err == nil || !strings.Contains(err.Error(), "reading Keeper's parts") {
		t.Fatalf("Check: %v, want a refusal naming the Keeper parts read", err)
	}
}
