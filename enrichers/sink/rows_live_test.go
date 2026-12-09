package sink

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Rows mode against a real ClickHouse (SINK_CH_URL), real clock: two records one after the other
// must both complete.
func TestRowsModeLive(t *testing.T) {
	b := chBackend(t, "scratch_u1", "flows", "flows_local")
	exec(t, b, "CREATE DATABASE IF NOT EXISTS scratch_u1 ON CLUSTER sanzu")
	t.Cleanup(func() { exec(t, b, "DROP DATABASE IF EXISTS scratch_u1 ON CLUSTER sanzu SYNC") })
	exec(t, b, `CREATE TABLE scratch_u1.flows_local ON CLUSTER sanzu (time_received DateTime, exporter_address IPv6, kafka_partition UInt16, kafka_offset UInt64, bytes UInt64)
		ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/scratch_u1/flows_local', '{replica}')
		PARTITION BY toYYYYMMDD(time_received) ORDER BY (toStartOfFiveMinute(time_received), exporter_address)
		SETTINGS replicated_deduplication_window = 100000`)
	exec(t, b, "CREATE TABLE scratch_u1.flows ON CLUSTER sanzu AS scratch_u1.flows_local ENGINE = Distributed('{cluster}', scratch_u1, flows_local, kafka_partition + kafka_offset)")
	s := New(Config{Topic: "flows-raw", Mode: "rows", ReportInterval: -1}, b)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Now().Unix()
	for i := 0; i < 3; i++ {
		row := Row{Partition: 3, Offset: 987654321 + int64(i*5), Time: now, Token: fmt.Sprintf("sanzu-dlq:live-%d-%d", now, i),
			Body: []byte(fmt.Sprintf(`{"time_received":%d,"exporter_address":"::ffff:198.18.7.7","kafka_partition":3,"kafka_offset":%d,"bytes":1}`, now, 987654321+int64(i*5)))}
		done := make(chan error, 1)
		go func() {
			_, err := s.Write(context.Background(), Block{Topic: "flows-raw", Partition: 3, Rows: []Row{row}})
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("record %d did not complete in 30 s", i)
		}
	}
}
