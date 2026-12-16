package sink

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func settingsBackend(t *testing.T, urls []string) *HTTPBackend {
	t.Helper()
	b, err := NewHTTPBackend(HTTPConfig{URLs: urls, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c"})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// What the fence and the INSERT log depend on is sent, whatever the profile says.
func TestInsertSettings(t *testing.T) {
	v := url.Values{}
	setInsertSettings(v)
	for k, want := range map[string]string{
		"deduplicate_insert": "enable", "deduplicate_blocks_in_dependent_materialized_views": "1", "distributed_foreground_insert": "1", "materialized_views_ignore_errors": "0",
		"log_queries": "1", "log_query_settings": "1", "log_queries_min_type": "QUERY_START", "log_queries_min_query_duration_ms": "0", "log_queries_probability": "1",
		"async_insert": "0", "input_format_parallel_parsing": "0",
	} {
		if v.Get(k) != want {
			t.Errorf("%s = %q, want %q", k, v.Get(k), want)
		}
	}
}

// A profile that forbids a setting is refused at the start, with ClickHouse's name of the setting, the server and the
// user. It is sent with a query that stores nothing.
func TestCheckInsertSettings(t *testing.T) {
	server := func(refuse string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if q := string(body) + r.URL.Query().Get("query"); q != "SELECT 1" {
				t.Errorf("sent %q", q)
			}
			if refuse != "" && r.URL.Query().Has(refuse) {
				w.Header().Set("X-ClickHouse-Exception-Code", "452")
				w.WriteHeader(500)
				fmt.Fprintf(w, "Code: 452. DB::Exception: Setting %s should not be changed. (SETTING_CONSTRAINT_VIOLATION)", refuse)
				return
			}
			io.WriteString(w, "1\n")
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	gone := server("")
	gone.Close()
	if err := settingsBackend(t, []string{gone.URL, server("").URL}).checkInsertSettings(context.Background()); err != nil {
		t.Errorf("a server that is down is no refusal: %v", err)
	}
	for _, name := range []string{"deduplicate_insert", "log_query_settings", "async_insert", "insert_shard_id"} {
		bad := server(name)
		err := settingsBackend(t, []string{server("").URL, bad.URL}).checkInsertSettings(context.Background())
		if err == nil {
			t.Errorf("%s: it starts", name)
			continue
		}
		for _, want := range []string{"Connect does not start", "Setting " + name, bad.URL, "user u", "deduplicate_insert=enable"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: no %q in %v", name, want, err)
			}
		}
	}
}

func TestCheckLogs(t *testing.T) {
	defer func(w, p time.Duration) { logsWait, logsPoll = w, p }(logsWait, logsPoll)
	logsWait, logsPoll = 50*time.Millisecond, 5*time.Millisecond
	const old = 1765000000
	for _, c := range []struct {
		name       string
		tables     func(n int) string // the answer to the n-th look for the tables
		ages       string
		warn, fail string
	}{
		{"both, fresh", func(int) string { return `{"h":"a","query_log":1,"part_log":1}` }, `{"h":"a","query_log":3,"part_log":"60"}`, "", ""},
		{"no part_log on b", func(int) string {
			return `{"h":"a","query_log":1,"part_log":1}` + "\n" + `{"h":"b","query_log":"1","part_log":"0"}`
		}, "", "", "no system.part_log on b"},
		{"a fresh server creates them", func(n int) string {
			if n < 3 {
				return `{"h":"a","query_log":0,"part_log":0}`
			}
			return `{"h":"a","query_log":1,"part_log":1}`
		}, `{"h":"a","query_log":3,"part_log":3}`, "", ""},
		{"no longer written", func(int) string { return `{"h":"a","query_log":1,"part_log":1}` }, fmt.Sprintf(`{"h":"a","query_log":%d,"part_log":3}`, old), "system.query_log on a", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			n := 0
			b := chReply(t, func(q string) string {
				if strings.Contains(q, "system.tables") {
					n++
					return c.tables(n) + "\n"
				}
				return c.ages + "\n"
			})
			warn, err := b.checkLogs(context.Background())
			if (err != nil) != (c.fail != "") || err != nil && !strings.Contains(err.Error(), c.fail) {
				t.Errorf("error %v, want %q", err, c.fail)
			}
			if (warn != "") != (c.warn != "") || !strings.Contains(warn, c.warn) {
				t.Errorf("warning %q, want %q", warn, c.warn)
			}
		})
	}
}

// internal_replication 0 on a shard with two or more replicas: a warning that names the shards.
func TestCheckReplication(t *testing.T) {
	for _, c := range []struct{ reply, want string }{
		{"", ""},
		{`{"s":1,"n":"2"}` + "\n" + `{"s":3,"n":"3"}`, "shards 1, 3"},
	} {
		b := chReply(t, func(q string) string {
			for _, want := range []string{"system.clusters", "internal_replication = 0", "count() > 1", "cluster = 'c'"} {
				if !strings.Contains(q, want) {
					t.Errorf("no %q in %s", want, q)
				}
			}
			return c.reply + "\n"
		})
		warn, err := b.checkReplication(context.Background())
		if err != nil || (warn != "") != (c.want != "") || !strings.Contains(warn, c.want) || c.want != "" && !strings.Contains(warn, "internal_replication") {
			t.Errorf("%q, %v; want %q", warn, err, c.want)
		}
	}
}
