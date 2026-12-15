package sink

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// Offsets and units of a lookup come from two branches of one UNION ALL: they describe the same moment only
// if each replica reads both from one snapshot. The setting is sent, whatever the server's or profile's default.
func TestLookupAsksForOneSnapshot(t *testing.T) {
	var mu sync.Mutex
	var got []string
	f := &checkCH{replicas: []string{"a"}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, strings.Join(r.URL.Query()["enable_shared_storage_snapshot_in_query"], ","))
		mu.Unlock()
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Lookup(context.Background(), LookupQuery{Partition: 3, Day: 20261210, Offsets: []int64{10}}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != "1" {
		t.Fatalf("enable_shared_storage_snapshot_in_query sent as %q, want one lookup with 1", got)
	}
}
