package sink

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

// Every INSERT must be parsed as one block: with parallel parsing, ClickHouse 26.8 derives the
// deduplication id of a body over 10 MiB per chunk, and two writers' INSERTs with the same token but
// different rows were both stored (rebalance-leave-graceful, 1,000 duplicate rows).
func TestInsertIsOneBlockSoTheTokenAloneDeduplicates(t *testing.T) {
	var mu sync.Mutex
	var got []url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		if strings.HasPrefix(r.URL.Query().Get("query"), "INSERT") {
			mu.Lock()
			got = append(got, r.URL.Query())
			mu.Unlock()
		}
	}))
	defer srv.Close()
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c"})
	if err != nil {
		t.Fatal(err)
	}
	rows := []*Row{{Partition: 1, Offset: 7, Time: 1, Body: []byte(`{"a":1}`)}}
	if err := b.Insert(context.Background(), InsertRequest{Rows: rows, Token: "flows-raw:1:7:1:s1", Shard: 0, Partition: 1}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("%d INSERTs seen, want 1", len(got))
	}
	q := got[0]
	if q.Get("insert_deduplication_token") != "flows-raw:1:7:1:s1" {
		t.Errorf("token %q", q.Get("insert_deduplication_token"))
	}
	if q.Get("input_format_parallel_parsing") != "0" {
		t.Errorf("input_format_parallel_parsing = %q, want 0 (a body over 10 MiB would get a per-chunk deduplication id)", q.Get("input_format_parallel_parsing"))
	}
	// the backend knows of one shard or none here (no Check ran): the INSERT is pinned all the same
	if q.Get("insert_shard_id") != "1" {
		t.Errorf("insert_shard_id %q, want 1 (a cluster that grew from one shard would split the INSERT)", q.Get("insert_shard_id"))
	}
	if q.Get("async_insert") != "0" {
		t.Errorf("async_insert = %q, want 0 (concurrent INSERTs would share a block)", q.Get("async_insert"))
	}
	if q.Get("max_insert_block_size_bytes") != "0" || q.Get("max_insert_block_size") != "1048576" {
		t.Errorf("block size settings %q / %q, want 1048576 / 0", q.Get("max_insert_block_size"), q.Get("max_insert_block_size_bytes"))
	}
}
