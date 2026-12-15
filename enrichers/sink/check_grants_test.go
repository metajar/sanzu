package sink

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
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
			io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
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
	if topo.Shards != 1 || len(topo.Warnings) != 5 {
		t.Fatalf("topology %+v: want 1 shard and 5 warnings (projection, window, rollup windows, MV dedup setting, foreground insert)", topo)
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
		case strings.Contains(q, "AS dw"):
			io.WriteString(w, windowsReply(map[string]string{"a t_local": "100000 3600"}))
		case strings.Contains(q, "system.clusters"):
			io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n")
		case strings.Contains(q, "timezone()"):
			io.WriteString(w, `{"tz":"UTC"}`+"\n")
		case strings.Contains(q, "system.tables"):
			io.WriteString(w, `{"engine_full":"ReplicatedMergeTree replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600","q":"CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT 1)) ENGINE = ReplicatedMergeTree"}`+"\n")
		case strings.Contains(q, "system.columns"):
			io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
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
		{"no column on the Distributed table", `{"table":"t_local","type":"UInt64"}`, "PROJECTION prov_units (SELECT 1)", "d.t has no column sanzu_unit"},
		{"no column on the local table", `{"table":"t","type":"UInt64"}`, "PROJECTION prov_units (SELECT 1)", "d.t_local has no column sanzu_unit"},
		{"no projection", `{"table":"t","type":"UInt64"}` + "\n" + `{"table":"t_local","type":"UInt64"}`, "PROJECTION prov_bm (SELECT 1)", "has no projection prov_units"},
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
			io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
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
			io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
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

// windowsReply answers checkWindowsEqual's query: "host table" -> "window seconds" (an empty seconds: not in
// the definition, the default 3600 applies).
func windowsReply(v map[string]string) string {
	var out string
	keys := make([]string, 0, len(v))
	for k := range v {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h, t, _ := strings.Cut(k, " ")
		n, sec, _ := strings.Cut(v[k], " ")
		e := "ReplicatedMergeTree SETTINGS replicated_deduplication_window = " + n
		if sec != "" {
			e += ", replicated_deduplication_window_seconds = " + sec
		}
		out += fmt.Sprintf(`{"h":%q,"t":%q,"e":%q,"dw":"10000","ds":"3600"}`, h, t, e) + "\n"
	}
	return out
}

// Raw and every rollup must evict the same deduplication records (design 3.3): unequal windows on any table
// or replica refuse the start, naming both; a value left to the default counts as the default.
func TestCheckFailsWhenDedupWindowsDiffer(t *testing.T) {
	all := func(sec1h string) map[string]string {
		m := map[string]string{}
		for _, h := range []string{"a", "b"} {
			for _, tb := range []string{"t_local", "r1m", "r1h"} {
				m[h+" "+tb] = "100000 3600"
			}
		}
		m["b r1h"] = "100000 " + sec1h
		return m
	}
	for _, tc := range []struct {
		name string
		v    map[string]string
		want string // "" = no window error
	}{
		{"equal", all("3600"), ""},
		{"equal through the default", all(""), ""},
		{"one rollup on one replica differs", all("7200"), "a t_local has replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600; b r1h has 100000, 7200"},
		{"a rollup missing", map[string]string{"a t_local": "100000 3600", "a r1m": "100000 3600"}, "r1h does not exist on a"},
		{"a replica did not answer: a warning", map[string]string{"a t_local": "100000 3600", "a r1m": "100000 3600", "a r1h": "100000 3600"}, "warn:compared on 1 of 2 replicas"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				q := string(body) + r.URL.Query().Get("query")
				switch {
				case strings.Contains(q, "AS dw"):
					io.WriteString(w, windowsReply(tc.v))
				case strings.Contains(q, "system.clusters"):
					io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n"+`{"shard_num":1,"shard_weight":1,"replica_num":2,"host_name":"b"}`+"\n")
				case strings.Contains(q, "timezone()"):
					io.WriteString(w, `{"tz":"UTC"}`+"\n")
				case strings.Contains(q, "system.tables"):
					io.WriteString(w, `{"engine_full":"ReplicatedMergeTree replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600","q":"CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT 1)) ENGINE = ReplicatedMergeTree"}`+"\n")
				case strings.Contains(q, "system.columns"):
					io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
				case strings.Contains(q, "system.settings"):
					io.WriteString(w, `{"value":"1"}`+"\n")
				}
			}))
			defer srv.Close()
			b, _ := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c",
				MinDedupWindow: 100000, MinDedupSeconds: 1200, RollupTables: []string{"r1m", "r1h"}})
			topo, err := b.Check(context.Background())
			if tc.want == "" {
				if err != nil {
					t.Fatalf("equal windows refused: %v", err)
				}
				if len(topo.Warnings) != 0 {
					t.Fatalf("warnings %v, want none (both replicas answered)", topo.Warnings)
				}
				return
			}
			if w, ok := strings.CutPrefix(tc.want, "warn:"); ok {
				if err != nil || len(topo.Warnings) != 1 || !strings.Contains(topo.Warnings[0], w) {
					t.Fatalf("want one warning with %q, got %v / %v", w, topo.Warnings, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want an error with %q, got %v", tc.want, err)
			}
		})
	}
}

// The window-edge guard's reads are exercised at start: a missing grant on any of them (query_log
// event_time; its unit and token reads; system.replicas/system.zookeeper for the records) fails at deploy,
// naming the grant, rather than holding every unit claim at the first delete.
func TestCheckFailsWithoutQueryLogEventTime(t *testing.T) {
	for _, tc := range []struct{ name, deny, want string }{
		{"event_time probe", "event_time > now()", "system.query_log event_time"},
		{"unit read", "maxMap(", "read of unit tokens"},
		{"token read", "Settings['insert_deduplication_token'] = 'sanzu-sink-check:", "read of a token's INSERTs"},
		{"record read", "table AS t, zookeeper_path AS p", "read of the deduplication records"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				q := string(body) + r.URL.Query().Get("query")
				switch {
				case strings.Contains(q, tc.deny):
					w.Header().Set("X-ClickHouse-Exception-Code", "497")
					w.WriteHeader(http.StatusForbidden)
					io.WriteString(w, "Code: 497. DB::Exception: u: Not enough privileges. (ACCESS_DENIED)")
				case strings.Contains(q, "system.clusters"):
					io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n")
				case strings.Contains(q, "timezone()"):
					io.WriteString(w, `{"tz":"UTC"}`+"\n")
				case strings.Contains(q, "system.columns"):
					io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
				case strings.Contains(q, "create_table_query"):
					io.WriteString(w, `{"q":"CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT x GROUP BY x)) ENGINE = MergeTree"}`+"\n")
				}
			}))
			defer srv.Close()
			b, _ := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupWindow: 100000})
			_, err := b.Check(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "event_time, Settings) ON system.query_log") {
				t.Fatalf("Check: %v, want a refusal with %q naming the grant", err, tc.want)
			}
		})
	}
}

// A materialized view on the local table whose target is not in rollup_tables (the distinct-address
// sketches) is compared too: its records must match raw's like every rollup's.
func TestCheckComparesEveryViewTarget(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    map[string]string
		want string
	}{
		{"the view target holds the same windows", map[string]string{"a t_local": "100000 3600", "a r1m": "100000 3600", "a dst": "100000 3600"}, ""},
		{"the view target has the default count window", map[string]string{"a t_local": "100000 3600", "a r1m": "100000 3600", "a dst": "10000 3600"}, "a dst has 10000, 3600"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				q := string(body) + r.URL.Query().Get("query")
				switch {
				case strings.Contains(q, "dependencies_table"):
					io.WriteString(w, `{"target":"d.r1m"}`+"\n"+`{"target":"d.dst"}`+"\n")
				case strings.Contains(q, "AS dw"):
					if !strings.Contains(q, "'dst'") {
						t.Errorf("the windows query does not read the view target: %s", q)
					}
					io.WriteString(w, windowsReply(tc.v))
				case strings.Contains(q, "system.clusters"):
					io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}`+"\n")
				case strings.Contains(q, "timezone()"):
					io.WriteString(w, `{"tz":"UTC"}`+"\n")
				case strings.Contains(q, "system.tables"):
					io.WriteString(w, `{"engine_full":"ReplicatedMergeTree replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600","q":"CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT 1)) ENGINE = ReplicatedMergeTree"}`+"\n")
				case strings.Contains(q, "system.columns"):
					io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
				case strings.Contains(q, "system.settings"):
					io.WriteString(w, `{"value":"1"}`+"\n")
				}
			}))
			defer srv.Close()
			b, _ := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c",
				MinDedupWindow: 100000, MinDedupSeconds: 1200, RollupTables: []string{"r1m"}})
			_, err := b.Check(context.Background())
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("Check: %v, want %q", err, tc.want)
			}
		})
	}
}
