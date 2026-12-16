package sink

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// The start-up check of the shard layout on a real server, with the sink's own user and grants. Every failure of that
// check ends in a WARN and a start, so only this test shows that it works:
//
//	SINK_CH_URL=http://127.0.0.1:8123 SINK_CH_USER=sanzu_ingest SINK_CH_ADMIN=default \
//	  go test -count=1 -v -run '^TestLiveStartUpLayout$' .
//
// It raises the sink's generation and leaves a few rows in sanzu.flows: for throwaway stacks only.
func TestLiveStartUpLayout(t *testing.T) {
	u, user, admin := os.Getenv("SINK_CH_URL"), os.Getenv("SINK_CH_USER"), os.Getenv("SINK_CH_ADMIN")
	if u == "" || user != "sanzu_ingest" || admin == "" {
		t.Skip("needs SINK_CH_URL, SINK_CH_USER=sanzu_ingest and SINK_CH_ADMIN: it raises the generation")
	}
	ctx := context.Background()
	mk := func(user string) *HTTPBackend {
		b, err := NewHTTPBackend(HTTPConfig{URLs: []string{u}, User: user, Database: "sanzu", Table: "flows", LocalTable: "flows_local", Cluster: "{cluster}"})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	topic := fmt.Sprintf("sanzu-live-test-%d", time.Now().UnixNano()) // the sinks of the stack never see its tokens
	start := func(b *HTTPBackend) (*Sink, error) {
		log := &logCapture{}
		s := New(Config{Topic: topic, ReportInterval: -1, Log: slog.New(log)}, b)
		t.Cleanup(s.Close)
		at := time.Now()
		err := s.Start(ctx)
		t.Logf("start took %s: %v", time.Since(at).Round(time.Millisecond), err)
		for _, l := range log.recs {
			t.Log("log: ", l)
			if strings.Contains(l, "shard layout of earlier INSERTs") {
				t.Errorf("the check could not be made: %s", l)
			}
		}
		return s, err
	}
	const partition = 65535
	write := func(s *Sink) {
		t.Helper()
		now := time.Now()
		blk := Block{Partition: partition, Seq: 1, Rows: []Row{{Partition: partition, Offset: now.UnixNano(), Time: now.Unix(),
			Body: []byte(fmt.Sprintf(`{"time_received":%d,"kafka_partition":%d,"kafka_offset":%d}`, now.Unix(), partition, now.UnixNano()))}}}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if res, err := s.Write(wctx, blk); err != nil || len(res.Failures) > 0 {
			t.Fatalf("write: %+v, %v", res, err)
		}
	}
	gen := func(s *Sink) uint32 { return s.genSeen.Load() }
	logged := func(b *HTTPBackend, g uint32, n int) { // the log is flushed every 7.5 s
		t.Helper()
		var got []SentLayout
		var err error
		for end := time.Now().Add(45 * time.Second); time.Now().Before(end); time.Sleep(time.Second) {
			got, err = b.LastLayouts(ctx, LayoutQuery{Topic: topic, Gen: g, Since: time.Now().Add(-10 * time.Minute), Until: time.Now().Add(time.Minute)})
			if err == nil && len(got) >= n {
				t.Logf("logged: %+v", got)
				return
			}
		}
		t.Fatalf("not logged: %+v, %v", got, err)
	}

	b := mk(user)
	a, err := start(b)
	if err != nil {
		t.Fatal(err)
	}
	write(a) // token and query id are the sink's own
	logged(b, gen(a), 1)
	if _, err := start(mk(user)); err != nil {
		t.Fatalf("a restart with the same layout: %v", err)
	}

	// an INSERT of a process that saw one shard more, newer by more than the servers' clocks differ
	time.Sleep(clockSkew + 2*time.Second)
	topo := a.topo.Load()
	own := layoutOf(*topo)
	now := time.Now()
	loc, err := time.LoadLocation(topo.Timezone)
	if err != nil {
		t.Fatal(err)
	}
	day, g := Day(now.Unix(), loc), gen(a)
	row := &Row{Partition: partition, Offset: now.UnixNano(), Time: now.Unix(), Body: []byte(fmt.Sprintf(
		`{"time_received":%d,"kafka_partition":%d,"kafka_offset":%d}`, now.Unix(), partition, now.UnixNano()))}
	if err := b.Insert(ctx, InsertRequest{Rows: []*Row{row}, Gen: g, Unit: 10, Partition: partition, Day: day,
		Token:   UnitToken(topic, partition, day, g, 9, 0, topo.Shards+1),
		QueryID: QueryID{Process: "0a1b2c3d4e5f", Seq: 1, Weights: append(append([]int{}, own...), 1), Rows: RowSet{N: 1, Hash: "00112233445566ff"}}.String()}); err != nil {
		t.Fatal(err)
	}
	logged(b, g, 2)
	if _, err := start(mk(user)); err == nil || !strings.Contains(err.Error(), "Connect does not start") {
		t.Fatalf("it starts after an INSERT under another layout: %v", err)
	}

	// the way out: a raise
	if _, err := mk(admin).do(ctx, url.Values{}, []byte("INSERT INTO sanzu.sink_generation SELECT toUnixTimestamp(now()), now(), now(), 'live test'"), 15*time.Second); err != nil {
		t.Fatal(err)
	}
	c, err := start(mk(user))
	if err != nil {
		t.Fatalf("after a raise: %v", err)
	}
	if gen(c) <= g {
		t.Errorf("generation %d after the raise, %d before", gen(c), g)
	}
	write(c)
}
