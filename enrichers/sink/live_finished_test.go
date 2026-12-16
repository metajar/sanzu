package sink

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// An INSERT through the Distributed table, sent to a server of one shard for another shard, is found by
// FinishedUnits under the shard its token names, also in the log of the server it was sent to. It runs as the
// sink's own user, with the grants and the profile of sanzu-users.xml, on a stack with at least two shards:
//
//	SINK_CH_URL=http://127.0.0.1:8123 SINK_CH_USER=sanzu_ingest SINK_CH_PASSWORD=... \
//	  go test -count=1 -v -run '^TestLiveFinishedUnitsAcrossShards$' .
//
// It leaves one row in sanzu.flows (partition 65535, received now) and in its rollups: for test stacks only.
func TestLiveFinishedUnitsAcrossShards(t *testing.T) {
	u, user := os.Getenv("SINK_CH_URL"), os.Getenv("SINK_CH_USER")
	if u == "" || user != "sanzu_ingest" {
		t.Skip("needs SINK_CH_URL and SINK_CH_USER=sanzu_ingest: it writes a row to sanzu.flows")
	}
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{u}, User: user, Password: os.Getenv("SINK_CH_PASSWORD"),
		Database: "sanzu", Table: "flows", LocalTable: "flows_local", Cluster: "{cluster}", SkipChecks: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	query := func(sql string) []map[string]string {
		t.Helper()
		rows, _, err := b.selectJSON(ctx, sql, b.lookupParams(""), 15*time.Second)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		var out []map[string]string
		for _, r := range rows {
			m := map[string]string{}
			for k, v := range r {
				m[k] = strings.Trim(string(v), `"`)
			}
			out = append(out, m)
		}
		return out
	}
	topo, err := b.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if topo.Shards < 2 {
		t.Skipf("%d shard: needs two", topo.Shards)
	}
	if v := query("SELECT value FROM system.settings WHERE name = 'distributed_foreground_insert'"); len(v) != 1 || v[0]["value"] != "1" {
		t.Fatalf("distributed_foreground_insert: %v, want 1", v)
	}
	sender := query("SELECT hostName() AS h")[0]["h"]
	// the first shard the sender is no replica of
	target := -1
	for shard, reps := range topo.Replicas {
		names, omitted, err := b.hostNames(ctx, reps)
		if err != nil || len(omitted) > 0 {
			t.Fatalf("shard %d: replicas %v, not answering %v: %v", shard+1, reps, omitted, err)
		}
		if target < 0 && !slices.Contains(names, sender) {
			target = shard
		}
	}
	if target < 0 {
		t.Fatalf("%s is a replica of every shard of %v", sender, topo.Replicas)
	}

	now := time.Now()
	loc, err := time.LoadLocation(topo.Timezone)
	if err != nil {
		t.Fatal(err)
	}
	const partition, unit = 65535, 4
	day := Day(now.Unix(), loc)
	topic := fmt.Sprintf("sanzu-live-test-%d", now.UnixNano()) // its own tokens: the sinks of the stack never see them
	token := UnitToken(topic, partition, day, 0, unit, target, topo.Shards)
	row := &Row{Partition: partition, Offset: now.UnixNano(), Time: now.Unix(), Body: []byte(fmt.Sprintf(
		`{"time_received":%d,"kafka_partition":%d,"kafka_offset":%d}`, now.Unix(), partition, now.UnixNano()))}
	if err := b.Insert(ctx, InsertRequest{Rows: []*Row{row}, Token: token, Unit: unit + 1, Shard: target, Partition: partition, Day: day}); err != nil {
		t.Fatal(err)
	}
	t.Logf("sent to %s for shard %d of %d: %s", sender, target+1, topo.Shards, token)

	ask := func(shard int) FinishedQuery {
		return FinishedQuery{Topic: topic, Shard: shard, Shards: topo.Shards, Replicas: slices.Concat(topo.Replicas...), Since: now.Add(-time.Minute), Until: now.Add(5 * time.Minute)}
	}
	cluster, err := b.clusterName(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// the log is flushed every 7.5 s
	loggedBy := func() (hosts []string) {
		for _, r := range query(finishedUnitsSQL(cluster, ask(target))) {
			if r["us"] != "[]" {
				hosts = append(hosts, r["h"])
			}
		}
		return hosts
	}
	var hosts []string
	for end := time.Now().Add(45 * time.Second); time.Now().Before(end); time.Sleep(time.Second) {
		if hosts = loggedBy(); slices.Contains(hosts, sender) && len(hosts) >= 2 {
			break
		}
	}
	t.Logf("logged by %v", hosts)
	if !slices.Contains(hosts, sender) || len(hosts) != 2 {
		t.Errorf("logged by %v, want %s, where it was sent, and one replica of shard %d", hosts, sender, target+1)
	}
	for shard := range topo.Replicas {
		us, silent, err := b.FinishedUnits(ctx, ask(shard))
		if err != nil || len(silent) > 0 {
			t.Fatalf("shard %d: silent %v, %v", shard+1, silent, err)
		}
		var want []FinishedUnit
		if shard == target {
			want = []FinishedUnit{{Day: day, Partition: partition, Index: unit, Lowest: unit}}
		}
		if us = slices.Compact(us); !slices.Equal(us, want) { // one per server that logged it
			t.Errorf("shard %d: %+v, want %+v", shard+1, us, want)
		}
	}
}
