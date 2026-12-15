package sink

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// Runs against a real ClickHouse (the lead's stack): SINK_CH_URL=http://127.0.0.1:11323
// SINK_CH_USER=default. Reads sanzu.*; writes only to scratch_u1 (created and dropped here).
func chBackend(t *testing.T, db, table, local string) *HTTPBackend {
	u := os.Getenv("SINK_CH_URL")
	if u == "" {
		t.Skip("SINK_CH_URL not set")
	}
	user := os.Getenv("SINK_CH_USER")
	if user == "" {
		user = "default"
	}
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{u}, User: user, Database: db, Table: table, LocalTable: local, Cluster: "{cluster}", SkipChecks: true})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func exec(t *testing.T, b *HTTPBackend, sql string) {
	t.Helper()
	v := url.Values{}
	if _, err := b.do(context.Background(), v, []byte(sql), 60*time.Second); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func TestHTTPBackendAgainstClickHouse(t *testing.T) {
	b := chBackend(t, "scratch_u1", "t", "t_local")
	ctx := context.Background()
	exec(t, b, "CREATE DATABASE IF NOT EXISTS scratch_u1 ON CLUSTER sanzu")
	t.Cleanup(func() { exec(t, b, "DROP DATABASE IF EXISTS scratch_u1 ON CLUSTER sanzu SYNC") })
	exec(t, b, `CREATE TABLE scratch_u1.t_local ON CLUSTER sanzu (time_received DateTime, exporter_address IPv6, kafka_partition UInt16, kafka_offset UInt64, v String)
		ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/scratch_u1/t_local', '{replica}')
		PARTITION BY toYYYYMMDD(time_received) ORDER BY (toStartOfFiveMinute(time_received), exporter_address, kafka_partition, kafka_offset)
		SETTINGS replicated_deduplication_window = 250000`)
	exec(t, b, "CREATE TABLE scratch_u1.t ON CLUSTER sanzu AS scratch_u1.t_local ENGINE = Distributed('{cluster}', scratch_u1, t_local, cityHash64(kafka_partition, kafka_offset))")

	topo, err := b.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if topo.Shards != 1 || len(topo.Replicas[0]) != 2 || topo.Timezone == "" {
		t.Fatalf("topology %+v", topo)
	}
	t.Logf("topology %+v", topo)

	now := time.Now().UTC().Truncate(time.Second).Unix()
	mk := func(o int64) *Row {
		return &Row{Partition: 4, Offset: o, Time: now, Exporter: "::ffff:10.0.0.8", Body: []byte(fmt.Sprintf(`{"time_received":%d,"exporter_address":"10.0.0.8","kafka_partition":4,"kafka_offset":%d,"v":"x"}`, now, o))}
	}
	day := Day(now, time.UTC)
	tok := Token("scratch", 4, 100, now, 1, 0)
	req := InsertRequest{Rows: []*Row{mk(100), mk(101), mk(102)}, Token: tok, Partition: 4, Day: day}
	if err := b.Insert(ctx, req); err != nil {
		t.Fatal(err)
	}
	// same token, different (longer) content: Keeper drops it, the reply says OK
	if err := b.Insert(ctx, InsertRequest{Rows: []*Row{mk(100), mk(101), mk(102), mk(103)}, Token: tok, Partition: 4, Day: day}); err != nil {
		t.Fatal(err)
	}
	// plain data error
	bad := &Row{Partition: 4, Offset: 200, Time: now, Body: []byte(`{"time_received":"not a time","kafka_partition":4,"kafka_offset":200}`)}
	err = b.Insert(ctx, InsertRequest{Rows: []*Row{bad}, Token: "x", Partition: 4, Day: day})
	if err == nil || Classify(err) != ClassData {
		t.Fatalf("bad row: %v (class %v)", err, Classify(err))
	}
	var res LookupResult
	for i := 0; i < 50; i++ { // replication lag
		res, err = b.Lookup(ctx, LookupQuery{Partition: 4, Day: day, Offsets: []int64{99, 100, 101, 102, 103, 5000}})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Answered) == 2 && len(res.Hits) == 3 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if fmt.Sprint(res.Hits) != "[100 101 102]" || len(res.Answered) != 2 {
		t.Fatalf("lookup: %+v (row 103 must be missing: the token claimed the position)", res)
	}
	parts, ans, err := b.Detail(ctx, LookupQuery{Partition: 4, Day: day, Offsets: []int64{100, 101}, Times: []int64{now, now}, Exporters: []string{ExporterOf([]byte(`{"exporter_address":"10.0.0.8"}`))}})
	if err != nil {
		t.Fatal(err)
	}
	if len(ans) != 2 || len(parts) < 2 {
		t.Fatalf("detail: %v %v", ans, parts)
	}
	for _, p := range parts {
		if !p.InKeeper || p.Time != now {
			t.Errorf("part hit %+v: want in Keeper, time %d", p, now)
		}
	}
	pend, err := b.FetchesPending(ctx, day, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("pending=%v hits=%v detail=%+v", pend, res.Hits, parts[0])
	// a full-size claim: 50000 offsets must not exceed max_query_size, and the range detail
	// query must still find the stored rows and ignore the others
	big := make([]int64, 50000)
	times := make([]int64, 50000)
	for i := range big {
		big[i] = 100 + int64(i)*2 // gaps, as with 2 shards
		times[i] = now
	}
	bres, err := b.Lookup(ctx, LookupQuery{Partition: 4, Day: day, Offsets: big})
	if err != nil || fmt.Sprint(bres.Hits) != "[100 102]" {
		t.Fatalf("50000-offset lookup: %v %v", bres.Hits, err)
	}
	bparts, _, err := b.Detail(ctx, LookupQuery{Partition: 4, Day: day, Offsets: big, Times: times, Exporters: []string{"::ffff:10.0.0.8"}})
	if err != nil {
		t.Fatalf("50000-offset detail: %v", err)
	}
	for _, p := range bparts {
		if p.Offset != 100 && p.Offset != 102 {
			t.Errorf("detail returned an unrequested offset %d", p.Offset)
		}
	}
	// an empty lookup (the start-up check shape)
	if _, err := b.Lookup(ctx, LookupQuery{Partition: 0, Day: 19700101}); err != nil {
		t.Fatalf("empty lookup: %v", err)
	}
}

// Two writers' claims at one position carry the same token with different rows; Keeper must keep one.
// A body over 10 MiB (min_chunk_bytes_for_parallel_parsing) parsed in parallel got a per-chunk
// deduplication id on ClickHouse 26.8, and both INSERTs were stored. The backend's INSERT is one block.
func TestSameTokenDeduplicatesWhateverTheBodySize(t *testing.T) {
	// straight into the local table: the default user's Distributed INSERT is asynchronous (the
	// background sender sends native blocks, which hides the bug); the sink's profile pins
	// distributed_foreground_insert = 1, where the local INSERT parses the body itself
	b := chBackend(t, "scratch_lead", "t_local", "t_local")
	ctx := context.Background()
	exec(t, b, "CREATE DATABASE IF NOT EXISTS scratch_lead ON CLUSTER sanzu")
	t.Cleanup(func() { exec(t, b, "DROP DATABASE IF EXISTS scratch_lead ON CLUSTER sanzu SYNC") })
	exec(t, b, `CREATE TABLE scratch_lead.t_local ON CLUSTER sanzu (time_received DateTime, kafka_partition UInt16, kafka_offset UInt64, v String)
		ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/scratch_lead/t_local', '{replica}')
		PARTITION BY toYYYYMMDD(time_received) ORDER BY (kafka_partition, kafka_offset)
		SETTINGS replicated_deduplication_window = 250000`)
	exec(t, b, "CREATE TABLE scratch_lead.t ON CLUSTER sanzu AS scratch_lead.t_local ENGINE = Distributed('{cluster}', scratch_lead, t_local, cityHash64(kafka_partition, kafka_offset))")
	now := time.Now().UTC().Truncate(time.Second).Unix()
	pad := strings.Repeat("x", 1500)
	rows := func(n int) []*Row {
		out := make([]*Row, n)
		for i := range out {
			out[i] = &Row{Partition: 4, Offset: int64(i), Time: now, Body: []byte(fmt.Sprintf(`{"time_received":%d,"kafka_partition":4,"kafka_offset":%d,"v":"%s"}`, now, i, pad))}
		}
		return out
	}
	day := Day(now, time.UTC)
	for _, order := range [][2]int{{1000, 11000}, {11000, 1000}} { // 1.5 MB and 16.5 MB bodies
		exec(t, b, "TRUNCATE TABLE scratch_lead.t_local ON CLUSTER sanzu SYNC")
		tok := fmt.Sprintf("scratch:4:0:%d:s1:%d", now, order[0])
		for _, n := range order {
			if err := b.Insert(ctx, InsertRequest{Rows: rows(n), Token: tok, Partition: 4, Day: day}); err != nil {
				t.Fatal(err)
			}
		}
		v := url.Values{}
		out, err := b.do(ctx, v, []byte("SELECT count() FROM scratch_lead.t_local"), 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.TrimSpace(string(out.body)); got != fmt.Sprint(order[0]) {
			t.Errorf("same token, %d rows then %d rows: %s rows stored, want %d (the second must be dropped)", order[0], order[1], got, order[0])
		}
	}
}
