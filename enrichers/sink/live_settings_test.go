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

// An INSERT that is sent again is dropped in raw and in every table a view writes to, and both are in system.query_log,
// on a real server whose profile has every one of these settings wrong. Without the settings the same two INSERTs are
// stored twice, which shows that the profile is wrong.
//
//	SINK_CH_URL=http://127.0.0.1:8123 SINK_CH_USER=<a user with sanzu_ingest's grants and such a profile> \
//	  SINK_CH_ADMIN=default go test -count=1 -v -run '^TestLiveInsertSettings$' .
//
// SINK_CH_REFUSE=<setting>: the profile forbids this one; the test is that Check names it. It leaves rows in sanzu.flows:
// for throwaway stacks only.
func TestLiveInsertSettings(t *testing.T) {
	u, user, admin := os.Getenv("SINK_CH_URL"), os.Getenv("SINK_CH_USER"), os.Getenv("SINK_CH_ADMIN")
	if u == "" || user == "" || admin == "" {
		t.Skip("needs SINK_CH_URL, SINK_CH_USER and SINK_CH_ADMIN")
	}
	ctx := context.Background()
	mk := func(user string) *HTTPBackend {
		b, err := NewHTTPBackend(HTTPConfig{URLs: []string{u}, User: user, Database: "sanzu", Table: "flows", LocalTable: "flows_local", Cluster: "{cluster}"})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b, adm := mk(user), mk(admin)
	topo, err := b.Check(ctx)
	if name := os.Getenv("SINK_CH_REFUSE"); name != "" {
		if err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "Connect does not start") {
			t.Fatalf("want a refusal that names %s, got %v", name, err)
		}
		t.Logf("refused: %.400s", err)
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("warnings %q, raw's TTL %s", topo.Warnings, topo.RawTTL)
	if r, err := b.Topology(ctx); err != nil || !r.RawTTLRead || r.RawTTL != topo.RawTTL {
		t.Errorf("the refresh reads the TTL %s (%v), the start %s, %v", r.RawTTL, r.RawTTLRead, topo.RawTTL, err)
	}
	one := func(sql string) int64 {
		t.Helper()
		rows, _, err := adm.selectJSON(ctx, sql, url.Values{}, 20*time.Second)
		if err != nil || len(rows) != 1 {
			t.Fatalf("%s: %v, %v", sql, rows, err)
		}
		return jint(rows[0], "n")
	}
	loc, _ := time.LoadLocation(topo.Timezone)
	const partition = 65535
	twice := func(send func(InsertRequest) error) (offset int64, ids []string) {
		t.Helper()
		now := time.Now()
		offset = now.UnixNano()
		topic := fmt.Sprintf("sanzu-live-test-%d", offset)
		for i := range 2 {
			req := InsertRequest{Partition: partition, Day: Day(now.Unix(), loc), Unit: 1, Token: UnitToken(topic, partition, Day(now.Unix(), loc), 0, 0, 0, topo.Shards),
				QueryID: fmt.Sprintf("sanzu-sink-%x-%d", offset, i),
				Rows: []*Row{{Partition: partition, Offset: offset, Time: now.Unix(), Body: []byte(fmt.Sprintf(
					`{"time_received":%d,"kafka_partition":%d,"kafka_offset":%d,"bytes":7,"packets":1}`, now.Unix(), partition, offset))}}}
			if err := send(req); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, req.QueryID)
		}
		return offset, ids
	}
	stored := func(o int64) int64 {
		return one(fmt.Sprintf("SELECT count() AS n FROM sanzu.flows WHERE kafka_partition = %d AND kafka_offset = %d", partition, o))
	}
	logged := func(ids []string) int64 {
		if _, err := adm.do(ctx, url.Values{}, []byte("SYSTEM FLUSH LOGS query_log, part_log"), 30*time.Second); err != nil {
			t.Fatal(err)
		}
		return one(fmt.Sprintf("SELECT count() AS n FROM system.query_log WHERE type = 'QueryFinish' AND query_id IN ('%s') AND Settings['insert_deduplication_token'] != ''", strings.Join(ids, "','")))
	}

	before := one("SELECT sum(packets) AS n FROM sanzu.flows_1m_local")
	o, ids := twice(func(r InsertRequest) error { return b.Insert(ctx, r) })
	if n := stored(o); n != 1 {
		t.Errorf("raw holds the row %d times", n)
	}
	if n := one("SELECT sum(packets) AS n FROM sanzu.flows_1m_local") - before; n != 1 {
		t.Errorf("flows_1m counts the row %d times", n)
	}
	if n := logged(ids); n != 2 {
		t.Errorf("%d of 2 INSERTs are in query_log with their token", n)
	}
	for _, table := range b.dedupTables(ctx) {
		events := func(id string, deduplicated bool) int64 {
			op := "!="
			if deduplicated {
				op = "="
			}
			return one(fmt.Sprintf("SELECT count() AS n FROM system.part_log WHERE event_type = 'NewPart' AND query_id = '%s' AND database = 'sanzu' AND table = '%s' AND error %s 389", id, table, op))
		}
		c1, d1, c2, d2 := events(ids[0], false), events(ids[0], true), events(ids[1], false), events(ids[1], true)
		t.Logf("%s: first INSERT %d created, %d dropped; second %d created, %d dropped", table, c1, d1, c2, d2)
		if c1 < 1 || d1 != 0 || c2 != 0 || d2 < 1 {
			t.Errorf("%s: the second INSERT was not dropped", table)
		}
	}

	o, ids = twice(func(r InsertRequest) error { // as the sink did before
		v := url.Values{"query": {"INSERT INTO sanzu.flows FORMAT JSONEachRow"}, "insert_deduplication_token": {r.Token}, "query_id": {r.QueryID}, "insert_shard_id": {"1"}}
		for k, val := range insertBlockSettings {
			v.Set(k, val)
		}
		_, err := b.do(ctx, v, withUnit(r.Rows[0].Body, 1), 20*time.Second)
		return err
	})
	time.Sleep(2 * time.Second)
	t.Logf("control, without the settings: raw holds the row %d times, %d of 2 INSERTs logged", stored(o), logged(ids))
	if stored(o) != 2 && logged(ids) != 0 {
		t.Error("the control was dropped and logged as with the settings: the profile is not wrong")
	}
}

// An INSERT whose view throws must fail, with a profile that has materialized_views_ignore_errors 1. The control sends the
// same without the setting and gets OK. SINK_CH_IGNORE=1: SINK_CH_USER has such a profile. It creates a view on
// sanzu.flows_local and drops it again.
func TestLiveFailingView(t *testing.T) {
	u, user, admin := os.Getenv("SINK_CH_URL"), os.Getenv("SINK_CH_USER"), os.Getenv("SINK_CH_ADMIN")
	if u == "" || user == "" || admin == "" || os.Getenv("SINK_CH_IGNORE") != "1" {
		t.Skip("needs SINK_CH_URL, SINK_CH_USER, SINK_CH_ADMIN and SINK_CH_IGNORE=1")
	}
	ctx := context.Background()
	mk := func(user string) *HTTPBackend {
		b, err := NewHTTPBackend(HTTPConfig{URLs: []string{u}, User: user, Database: "sanzu", Table: "flows", LocalTable: "flows_local", Cluster: "{cluster}"})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b, adm := mk(user), mk(admin)
	sql := func(q string) {
		t.Helper()
		if _, err := adm.do(ctx, url.Values{}, []byte(q), 30*time.Second); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	const partition = 65534
	sql("CREATE TABLE sanzu.live_throw (n UInt8) ENGINE = Null")
	defer sql("DROP TABLE sanzu.live_throw SYNC")
	sql(fmt.Sprintf("CREATE MATERIALIZED VIEW sanzu.live_throw_mv TO sanzu.live_throw AS SELECT toUInt8(throwIf(kafka_partition = %d, 'live_throw')) AS n FROM sanzu.flows_local", partition))
	defer sql("DROP VIEW sanzu.live_throw_mv SYNC")

	now := time.Now()
	body := []byte(fmt.Sprintf(`{"time_received":%d,"kafka_partition":%d,"kafka_offset":%d,"bytes":7,"packets":1}`, now.Unix(), partition, now.UnixNano()))
	v := url.Values{"query": {"INSERT INTO sanzu.flows FORMAT JSONEachRow"}}
	setInsertSettings(v)
	v.Del("materialized_views_ignore_errors")
	if _, err := b.do(ctx, v, withUnit(body, 1), 20*time.Second); err != nil {
		t.Errorf("the control, without the setting, fails too, so the profile is not wrong: %v", err)
	}
	err := b.Insert(ctx, InsertRequest{Partition: partition, Unit: 1, Token: fmt.Sprintf("live-throw-%d", now.UnixNano()), QueryID: fmt.Sprintf("sanzu-sink-throw-%d", now.UnixNano()),
		Rows: []*Row{{Partition: partition, Offset: now.UnixNano(), Time: now.Unix(), Body: body}}})
	if err == nil || !strings.Contains(err.Error(), "live_throw") {
		t.Errorf("the INSERT must fail with the view's error, got %v", err)
	}
	t.Logf("the INSERT: %.300v", err)
}

// SINK_CH_TWOR names a cluster whose shard has two replicas and internal_replication false.
func TestLiveReplicationWarning(t *testing.T) {
	u, user, twor := os.Getenv("SINK_CH_URL"), os.Getenv("SINK_CH_USER"), os.Getenv("SINK_CH_TWOR")
	if u == "" || user == "" || twor == "" {
		t.Skip("needs SINK_CH_URL, SINK_CH_USER and SINK_CH_TWOR")
	}
	for cluster, want := range map[string]bool{twor: true, "{cluster}": false} {
		b, err := NewHTTPBackend(HTTPConfig{URLs: []string{u}, User: user, Database: "sanzu", Table: "flows", LocalTable: "flows_local", Cluster: cluster})
		if err != nil {
			t.Fatal(err)
		}
		warn, err := b.checkReplication(context.Background())
		t.Logf("%s: %q, %v", cluster, warn, err)
		if err != nil || (warn != "") != want {
			t.Errorf("%s: warning %q, %v; want one: %v", cluster, warn, err, want)
		}
	}
}
