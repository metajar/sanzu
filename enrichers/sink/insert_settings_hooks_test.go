package sink

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// Every INSERT carries the settings the fence and the INSERT log depend on, and Check tries them before anything else.
func TestInsertAndCheckSendTheSettings(t *testing.T) {
	var ins, probe url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		v := r.URL.Query()
		switch q := string(body) + v.Get("query"); {
		case strings.Contains(q, "INSERT INTO"):
			ins = v
		case strings.HasPrefix(q, "SELECT 1") && !strings.Contains(q, "FROM"):
			probe = v
			w.Header().Set("X-ClickHouse-Exception-Code", "164")
			w.WriteHeader(500)
			io.WriteString(w, "Code: 164. DB::Exception: Cannot modify 'deduplicate_insert' setting in readonly mode. (READONLY)")
		case strings.Contains(q, "is_local"):
			io.WriteString(w, `{"h":"a","shard_num":1,"host_name":"a","port":9000}`+"\n"+`{"h":"a","shard_num":0,"host_name":"","port":0}`+"\n")
		case strings.Contains(q, "system.clusters"):
			io.WriteString(w, `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a","port":9000}`+"\n")
		case strings.Contains(q, "timezone()"):
			io.WriteString(w, `{"tz":"UTC"}`+"\n")
		}
	}))
	defer srv.Close()
	b := settingsBackend(t, []string{srv.URL})
	if _, err := b.Check(context.Background()); err == nil || !strings.Contains(err.Error(), "'deduplicate_insert'") {
		t.Errorf("Check does not refuse by the name of the setting: %v", err)
	}
	if err := b.Insert(context.Background(), InsertRequest{Rows: []*Row{{Body: []byte(`{"a":1}`)}}, Token: "x", Unit: 1}); err != nil {
		t.Fatal(err)
	}
	want := url.Values{}
	setInsertSettings(want)
	for k := range want {
		if ins.Get(k) != want.Get(k) || probe.Get(k) != want.Get(k) {
			t.Errorf("%s: the INSERT has %q, the check %q, want %q", k, ins.Get(k), probe.Get(k), want.Get(k))
		}
	}
	for k := range ins { // a new setting of Insert belongs into the check too
		if k != "query" && k != "query_id" && !probe.Has(k) {
			t.Errorf("the INSERT carries %s, the check at the start does not try it", k)
		}
	}
}

// The refresh reads raw's TTL with the query it has sent before.
func TestTopologyReadsTheTTL(t *testing.T) {
	f, b := newCheckCH(t)
	f.set(func() { f.engine += " TTL x" })
	topo, err := b.Topology(context.Background())
	if err != nil || topo.RawTTLRead && topo.RawTTL != 0 {
		t.Fatalf("%+v, %v", topo, err)
	}
	rb := chReply(t, func(string) string {
		return `{"e":"ReplicatedMergeTree('/x') ORDER BY a TTL toDateTime(time_received) + toIntervalDay(9) SETTINGS replicated_deduplication_window = 5","dw":"1","ds":"2"}` + "\n"
	})
	if sec, ttl, ok := rb.refreshWindows(context.Background()); sec != 2 || ttl != 9*24*time.Hour || !ok {
		t.Errorf("%d, %s, %v; want 2, 216h, true", sec, ttl, ok)
	}
}
