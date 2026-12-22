package sink

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// The owner check (owner_check.go) on a real server with Sanzu's schema, as the sink's own user:
//
//	SINK_CH_URL=http://127.0.0.1:8123 SINK_CH_USER=sanzu_ingest SINK_CH_ADMIN=default SINK_CH_ALTER=1 go test -count=1 -v -run '^TestLiveOwnerCheck' .
//
// TestLiveOwnerCheckHandover makes the pushes of its own rows to flows_5m_local fail for a moment (a CHECK constraint), and both leave
// rows in sanzu.flows: for throwaway stacks only.
func liveOwner(t *testing.T) (b, adm *HTTPBackend, topo Topology, loc *time.Location) {
	u, user, admin := os.Getenv("SINK_CH_URL"), os.Getenv("SINK_CH_USER"), os.Getenv("SINK_CH_ADMIN")
	if u == "" || user == "" || admin == "" {
		t.Skip("needs SINK_CH_URL, SINK_CH_USER and SINK_CH_ADMIN")
	}
	mk := func(user string) *HTTPBackend {
		b, err := NewHTTPBackend(HTTPConfig{URLs: []string{u}, User: user, Database: "sanzu", Table: "flows", LocalTable: "flows_local", Cluster: "{cluster}",
			RollupTables: []string{"flows_1m_local", "flows_5m_local", "flows_1h_local"}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b, adm = mk(user), mk(admin)
	topo, err := b.Check(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if loc, err = time.LoadLocation(topo.Timezone); err != nil {
		t.Fatal(err)
	}
	return b, adm, topo, loc
}

// liveCell: a Kafka partition for one run, so that it does not meet the units of another one.
func liveCell(base int64) int32 { return int32(50000 + base%15000) }

// liveRows: n rows from offset lo on, all of one exporter, one flow each.
func liveRows(partition int32, exporter string, at, lo int64, n int) []Row {
	out := make([]Row, n)
	for i := range out {
		o := lo + int64(i)
		out[i] = Row{Partition: partition, Offset: o, Time: at, Exporter: exporter, Body: []byte(fmt.Sprintf(
			`{"time_received":%d,"exporter_address":"%s","bytes":1,"packets":1,"kafka_partition":%d,"kafka_offset":%d}`, at, exporter, partition, o))}
	}
	return out
}

func rowPtrs(rows []Row) []*Row {
	out := make([]*Row, len(rows))
	for i := range rows {
		out[i] = &rows[i]
	}
	return out
}

func TestLiveOwnerCheckQuery(t *testing.T) {
	b, adm, topo, loc := liveOwner(t)
	ctx := context.Background()
	now := time.Now()
	day, base := Day(now.Unix(), loc), now.UnixMicro() // offsets of its own
	topic, exporter := fmt.Sprintf("owner-query-%d", base), fmt.Sprintf("2001:db8::%x:%x", base>>16&0xffff, base&0xffff)
	partition, gen := liveCell(base), uint32(7)
	send := func(gen, unit uint32, rows []Row) {
		t.Helper()
		if err := b.Insert(ctx, InsertRequest{Rows: rowPtrs(rows), Token: UnitToken(topic, partition, day, gen, int(unit)-1, 0, topo.Shards), Gen: gen, Unit: unit, Partition: partition, Day: day}); err != nil {
			t.Fatal(err)
		}
	}
	s := New(Config{Topic: topic, ReportInterval: -1}, b)
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	big := liveRows(partition, exporter, now.Unix(), base, 50000)
	send(gen, 1, big[:500])
	send(gen, 2, big)
	for u := uint32(3); u <= 20; u++ { // a cell with more units: the check reads one of them
		send(gen, u, liveRows(partition, exporter, now.Unix(), base+100000+int64(u)*10, 5))
	}
	for name, c := range map[string]struct {
		gen, unit uint32
		rows      []Row
		lost      bool
	}{
		"same rows":            {gen, 1, big[:500], false},
		"same rows, 50000":     {gen, 2, big, false},
		"the gate's case":      {gen, 1, big[:2823], true},
		"fewer rows":           {gen, 1, big[:499], true},
		"as many, one differs": {gen, 1, big[1:501], true},
		"absent unit":          {gen, 9999, big[:500], false},
		"another generation":   {gen + 1, 1, big[:2823], false},
	} {
		req := InsertRequest{Rows: rowPtrs(c.rows), Gen: c.gen, Unit: c.unit}
		start := time.Now()
		lost, err := s.unitLost(ctx, claimInfo{partition: partition, day: day}, req)
		if err != nil || lost != c.lost {
			t.Errorf("%s: lost %v (%v), want %v", name, lost, err, c.lost)
		}
		t.Logf("%s: lost %v in %s", name, lost, time.Since(start).Round(time.Millisecond))
	}
	// after a merge the part is another one and the unit's rows are the same
	if _, err := adm.do(ctx, url.Values{}, []byte(fmt.Sprintf("OPTIMIZE TABLE sanzu.flows_local PARTITION %d FINAL", day)), time.Minute); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{500, 2823} {
		if lost, err := s.unitLost(ctx, claimInfo{partition: partition, day: day}, InsertRequest{Rows: rowPtrs(big[:n]), Gen: gen, Unit: 1}); err != nil || lost != (n != 500) {
			t.Errorf("merged, %d rows: lost %v (%v)", n, lost, err)
		}
	}
	// what it reads
	hs, answered, err := b.UnitRows(ctx, UnitQuery{Partition: partition, Day: day, Gen: gen, Unit: 1, Offsets: []int64{base, base + 1, base + 5000}})
	if err != nil || len(answered) != len(topo.Replicas[0]) || len(hs) == 0 || hs[0].Rows != 500 || hs[0].Asked != 2 {
		t.Errorf("UnitRows: %+v, answered %v, %v", hs, answered, err)
	}
}

// liveWriter is one Connect's view of the server, with a hook before its n-th INSERT.
type liveWriter struct {
	*HTTPBackend
	onInsert func(n int) error
	n        atomic.Int32
}

func (w *liveWriter) Insert(ctx context.Context, r InsertRequest) error {
	if err := w.onInsert(int(w.n.Add(1))); err != nil {
		return err
	}
	return w.HTTPBackend.Insert(ctx, r)
}

// The gate's case: B's 500 rows create raw's part and a push of theirs fails with Code 395; A's 2823 rows under the same
// token were not stored. A's next attempt must not go out. Without the check it does, and the rollups count 2323 twice.
func TestLiveOwnerCheckHandover(t *testing.T) {
	if os.Getenv("SINK_CH_ALTER") != "1" {
		t.Skip("needs SINK_CH_ALTER=1: it alters sanzu.flows_5m_local")
	}
	b, adm, topo, _ := liveOwner(t)
	ctx := context.Background()
	admin := func(sql string) {
		t.Helper()
		if _, err := adm.do(ctx, url.Values{}, []byte(sql), time.Minute); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	const drop = "ALTER TABLE sanzu.flows_5m_local ON CLUSTER '{cluster}' DROP CONSTRAINT IF EXISTS owner_check"
	t.Cleanup(func() { admin(drop) })
	for i, broken := range []bool{true, false} {
		now := time.Now()
		base := now.UnixMicro()
		topic, exporter := fmt.Sprintf("owner-handover-%d", base), fmt.Sprintf("2001:db8:1::%x:%x", base>>16&0xffff, base&0xffff)
		partition, m := liveCell(base), &uncheckedCount{}
		sink := func(w *liveWriter, m Metrics, part string) *Sink {
			s := New(Config{Topic: topic, ReportInterval: -1, Metrics: m, Variant: Variant{NoOwnerCheck: broken},
				Log: slog.New(slog.NewTextHandler(testWriter{t, part}, &slog.HandlerOptions{Level: slog.LevelInfo}))}, w)
			if err := s.Start(ctx); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			return s
		}
		held, goOn, bEnd := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		bw := &liveWriter{HTTPBackend: b, onInsert: func(n int) error {
			if n == 2 {
				close(held)
				<-goOn
			}
			return nil
		}}
		bs := sink(bw, NopMetrics{}, "B")
		write := func(s *Sink, n int) error {
			blk := Block{Topic: topic, Partition: partition, Seq: 1, Rows: liveRows(partition, exporter, now.Unix(), base, n)}
			res, err := s.Write(ctx, blk)
			if err == nil && len(res.Failures) > 0 {
				err = fmt.Errorf("%d failures, the first %w", len(res.Failures), res.Failures[0].Err)
			}
			return err
		}
		aw := &liveWriter{HTTPBackend: b, onInsert: func(n int) error {
			if n > 1 {
				return nil
			}
			admin("ALTER TABLE sanzu.flows_5m_local ON CLUSTER '{cluster}' ADD CONSTRAINT owner_check CHECK throwIf(exporter_address = toIPv6('" + exporter + "')) = 0")
			go func() { bEnd <- write(bs, 500) }()
			select {
			case <-held:
			case err := <-bEnd:
				t.Errorf("B ended before its retry: %v", err)
			}
			admin(drop)
			return errConn
		}}
		as := sink(aw, m, "A")
		if err := write(as, 2823); err != nil {
			t.Fatal("A:", err)
		}
		close(goOn)
		if err := <-bEnd; err != nil {
			t.Fatal("B:", err)
		}
		count := func(what, table string) int64 {
			rows, _, err := adm.selectJSON(ctx, fmt.Sprintf("SELECT toInt64(%s) AS n FROM sanzu.%s WHERE exporter_address = toIPv6('%s')", what, table, exporter), url.Values{}, 20*time.Second)
			if err != nil || len(rows) != 1 {
				t.Fatalf("%s: %v %v", table, rows, err)
			}
			return jint(rows[0], "n")
		}
		raw, uniq := count("count()", "flows"), count("uniqExact(kafka_offset)", "flows")
		r1, r5, rh := count("sum(flow_count)", "flows_1m"), count("sum(flow_count)", "flows_5m"), count("sum(flow_count)", "flows_1h")
		t.Logf("run %d, without the check %v, %d replicas: raw %d (%d offsets), flows_1m %d, flows_5m %d, flows_1h %d; healed %d, other_insert %d", i, broken, len(topo.Replicas[0]), raw, uniq, r1, r5, rh, m.healCount(HealOK), m.healCount(HealOtherInsert))
		if raw != 2823 || uniq != 2823 {
			t.Errorf("raw holds %d rows, %d offsets; want 2823", raw, uniq)
		}
		if exact := r1 == 2823 && r5 == 2823 && rh == 2823; exact == broken {
			t.Errorf("without the check %v: rollups %d, %d, %d", broken, r1, r5, rh)
		}
	}
}

// testWriter sends a sink's log to the test's.
type testWriter struct {
	t    *testing.T
	name string
}

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Logf("%s %s", w.name, p)
	return len(p), nil
}
