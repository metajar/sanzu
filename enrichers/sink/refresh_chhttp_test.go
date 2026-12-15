package sink

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// checkCH answers every query of a healthy start-up on one shard (checks on), so that Check reaches its last
// one; queries are recorded.
type checkCH struct {
	mu       sync.Mutex
	replicas []string
	engine   string                    // LocalTable's SETTINGS
	fail     func(q string) (code int) // ClickHouse error code for a query (0: answer)
	queries  []string
}

func (f *checkCH) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	q := string(body) + r.URL.Query().Get("query")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, q)
	if f.fail != nil {
		if code := f.fail(q); code != 0 {
			w.Header().Set("X-ClickHouse-Exception-Code", fmt.Sprint(code))
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, "Code: %d. DB::Exception", code)
			return
		}
	}
	ddl := "CREATE TABLE d.t_local (x UInt8, PROJECTION prov_units (SELECT 1)) ENGINE = ReplicatedMergeTree"
	engine := "ReplicatedMergeTree SETTINGS " + f.engine
	switch {
	case strings.Contains(q, "is_local"):
		for i, h := range f.replicas {
			fmt.Fprintf(w, `{"h":%q,"shard_num":1,"host_name":%q,"port":%d}`+"\n", h, h, 9000+i)
			fmt.Fprintf(w, `{"h":%q,"shard_num":0,"host_name":"","port":0}`+"\n", h)
		}
	case strings.Contains(q, "system.clusters"):
		for i, h := range f.replicas {
			fmt.Fprintf(w, `{"shard_num":1,"shard_weight":1,"replica_num":%d,"host_name":%q,"port":%d}`+"\n", i+1, h, 9000+i)
		}
	case strings.Contains(q, "timezone()"):
		io.WriteString(w, `{"tz":"UTC"}`+"\n")
	case strings.Contains(q, "dependencies_table"):
		io.WriteString(w, `{"target":"d.r1m"}`+"\n")
	case strings.Contains(q, "zookeeper_path AS p"):
		for _, h := range f.replicas {
			for _, t := range []string{"t_local", "r1m"} {
				fmt.Fprintf(w, `{"h":%q,"t":%q,"p":"/ch/%s","r":%q}`+"\n", h, t, t, h)
			}
		}
	case strings.Contains(q, "system.zookeeper") && strings.Contains(q, "count()"):
		io.WriteString(w, `{"n":250000,"lo":1,"hi":2,"nth":1}`+"\n")
	case strings.Contains(q, "engine_full AS e, (SELECT value") && strings.Contains(q, "clusterAllReplicas"):
		for _, h := range f.replicas {
			for _, t := range []string{"t_local", "r1m"} {
				fmt.Fprintf(w, `{"h":%q,"t":%q,"e":%q,"dw":"10000","ds":"3600"}`+"\n", h, t, engine)
			}
		}
	case strings.Contains(q, "system.columns"):
		io.WriteString(w, `{"table":"t","type":"UInt64"}`+"\n"+`{"table":"t_local","type":"UInt64"}`+"\n")
	case strings.Contains(q, "system.tables"):
		fmt.Fprintf(w, `{"engine_full":%q,"e":%q,"dw":"10000","ds":"3600","q":%q}`+"\n", engine, engine, ddl)
	case strings.Contains(q, "system.settings"):
		io.WriteString(w, `{"value":"1"}`+"\n")
	}
}

func (f *checkCH) set(change func()) { f.mu.Lock(); defer f.mu.Unlock(); change() }

// take returns the queries since the last call.
func (f *checkCH) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.queries
	f.queries = nil
	return q
}

func newCheckCH(t *testing.T) (*checkCH, *HTTPBackend) {
	t.Helper()
	f := &checkCH{replicas: []string{"a", "b"}, engine: "replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600"}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", MinDedupSeconds: 1200})
	if err != nil {
		t.Fatal(err)
	}
	return f, b
}

// listsRecords: the query reads the children of a deduplication_hashes node (every record of the table).
func listsRecords(q string) bool {
	return strings.Contains(q, "system.zookeeper") && strings.Contains(q, "/deduplication_hashes'")
}

func startChecked(t *testing.T, b Backend, log *logCapture) *Sink {
	t.Helper()
	cfg := Config{ReportInterval: -1}
	if log != nil {
		cfg.Log = slog.New(log)
	}
	s := New(cfg, b)
	t.Cleanup(s.Close)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

// The start-up check proves the grants on the deduplication records without listing them: at a full window
// that is 250,000 Keeper nodes per table.
func TestStartUpDoesNotListDedupRecords(t *testing.T) {
	f, b := newCheckCH(t)
	if s := startChecked(t, b, nil); len(s.topology().Warnings) != 0 {
		t.Fatalf("warnings %v: the fixture does not answer every check", s.topology().Warnings)
	}
	node := 0
	for _, q := range f.take() {
		if listsRecords(q) {
			t.Errorf("start-up lists the deduplication records: %s", q)
		}
		if strings.Contains(q, "system.zookeeper WHERE path = '/ch/t_local' AND name = 'deduplication_hashes'") {
			node++
		}
	}
	if node != 1 {
		t.Errorf("%d reads of raw's deduplication_hashes node, want 1 (the grant check)", node)
	}
	// and that read still refuses the start when Keeper may not be read
	f.set(func() {
		f.fail = func(q string) int {
			if strings.Contains(q, "system.zookeeper") && strings.Contains(q, "deduplication_hashes") {
				return 497
			}
			return 0
		}
	})
	if _, err := b.Check(context.Background()); err == nil || !strings.Contains(err.Error(), "read of the deduplication records") {
		t.Errorf("Check without the grant: %v, want a refusal", err)
	}
}

// The periodic refresh reads the topology and the window settings, nothing else: no grant check, no Keeper.
// It picks up a replica change although the start-up checks would fail, and keeps what only they read.
func TestRefreshReadsOnlyTheTopology(t *testing.T) {
	f, b := newCheckCH(t)
	s := startChecked(t, b, nil)
	f.take()
	f.set(func() {
		f.replicas = []string{"a", "b", "c"}
		f.fail = func(q string) int { // Keeper is slow: what used to end the refresh before the replicas were stored
			if strings.Contains(q, "system.zookeeper") {
				return 159
			}
			return 0
		}
	})
	s.refreshTopology()
	for _, q := range f.take() {
		if !strings.Contains(q, "system.clusters") && !strings.Contains(q, "system.merge_tree_settings") || strings.Contains(q, "zookeeper") {
			t.Errorf("the periodic refresh sends more than the topology reads: %s", q)
		}
	}
	tp := s.topology()
	if len(tp.Replicas) != 1 || len(tp.Replicas[0]) != 3 {
		t.Errorf("replicas %v, want a, b, c", tp.Replicas)
	}
	if tp.Timezone != "UTC" || tp.DedupWindowSeconds != 3600 {
		t.Errorf("topology %+v: lost what the start-up check read", tp)
	}
}

// The guards compute with the window settings: a change on a running deployment counts from the next
// refresh; a failed read keeps the last values and does not cost the replicas.
func TestRefreshFollowsTheWindowSettings(t *testing.T) {
	f, b := newCheckCH(t)
	s := startChecked(t, b, nil)
	f.set(func() {
		f.engine = "replicated_deduplication_window = 500000, replicated_deduplication_window_seconds = 7200"
	})
	s.refreshTopology()
	if w, sec := b.countWindow(), s.topology().DedupWindowSeconds; w != 500000 || sec != 7200 {
		t.Errorf("window %d / %d s after the change, want 500000 / 7200", w, sec)
	}
	f.set(func() {
		f.replicas = []string{"a"}
		f.fail = func(q string) int {
			if strings.Contains(q, "system.tables") {
				return 497
			}
			return 0
		}
	})
	s.refreshTopology()
	if w, tp := b.countWindow(), s.topology(); w != 500000 || tp.DedupWindowSeconds != 7200 || len(tp.Replicas[0]) != 1 {
		t.Errorf("window %d, topology %+v after a failed settings read, want 500000, 7200 s and one replica", w, tp)
	}
}

// A refresh that fails says so: replica changes are not picked up meanwhile.
func TestFailedRefreshIsLogged(t *testing.T) {
	f, b := newCheckCH(t)
	log := &logCapture{}
	s := startChecked(t, b, log)
	f.set(func() { f.fail = func(string) int { return 159 } })
	s.refreshTopology()
	log.mu.Lock()
	defer log.mu.Unlock()
	if !strings.Contains(strings.Join(log.recs, "\n"), "topology refresh failed") {
		t.Errorf("a failed refresh left no log line: %v", log.recs)
	}
}
