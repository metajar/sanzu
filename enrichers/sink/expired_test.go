package sink

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const day24 = 24 * time.Hour

func TestParseDeleteTTL(t *testing.T) {
	const head = "CREATE TABLE sanzu.flows_local (`a` String TTL time_received + toIntervalDay(1), `time_received` DateTime) ENGINE = ReplicatedMergeTree('/x', '{replica}') PARTITION BY toYYYYMMDD(time_received) ORDER BY a"
	for _, c := range []struct {
		ttl  string
		want time.Duration
		ok   bool
	}{
		// 0213's text, as written and as ClickHouse prints it: moving to the cold volume deletes nothing
		{" TTL time_received + INTERVAL 3 DAY TO VOLUME 'cold',\n               time_received + INTERVAL 15 DAY DELETE", 15 * day24, true},
		{" TTL time_received + toIntervalDay(3) TO VOLUME 'cold', time_received + toIntervalDay(15)", 15 * day24, true},
		{" TTL time_received + toIntervalDay(15)", 15 * day24, true}, // 0001
		{" TTL toDateTime(time_received) + toIntervalHour(96) DELETE", 96 * time.Hour, true},
		{" TTL time_received + toIntervalDay(30), time_received + toIntervalWeek(1)", 7 * day24, true},
		{" TTL time_received + toIntervalDay(3) TO DISK 'cold'", 0, true},
		{"", 0, true},
		{" TTL time_received + toIntervalDay(15) DELETE WHERE a = 'x'", 0, false},
		{" TTL toStartOfDay(time_received) + toIntervalDay(15)", 0, false},
	} {
		got, ok := parseDeleteTTL(head + c.ttl + " SETTINGS storage_policy = 'sanzu_tiered', ttl_only_drop_parts = 1")
		if got != c.want || ok != c.ok {
			t.Errorf("%q: %s %v, want %s %v", c.ttl, got, ok, c.want, c.ok)
		}
	}
}

type expiredCount struct {
	countMetrics
	rows       atomic.Int64
	ttl, limit float64
}

func (m *expiredCount) ExpiredRows(n int)              { m.rows.Add(int64(n)) }
func (m *expiredCount) RowAgeLimit(ttl, limit float64) { m.ttl, m.limit = ttl, limit }

// ttlBackend: raw deletes its rows at this age.
type ttlBackend struct {
	Backend
	ttl time.Duration
}

func (b ttlBackend) Check(ctx context.Context) (Topology, error) {
	t, err := b.Backend.Check(ctx)
	t.RawTTL = b.ttl
	return t, err
}

// R7: a row older than raw's TTL minus 2 days goes to the DLQ with its own reason and counter; one that Kafka can
// still hold never does, however short the TTL is; rows mode (the DLQ replay) and a raw without a TTL take all.
func TestExpiredRowsGoToTheDLQ(t *testing.T) {
	for _, c := range []struct {
		name    string
		ttl     time.Duration
		mode    string
		age     time.Duration
		expired bool
		log     string
	}{
		{"young", 15 * day24, "claims", 13*day24 - time.Minute, false, ""},
		{"old", 15 * day24, "claims", 13*day24 + time.Minute, true, ""},
		{"short TTL, still in Kafka", 3 * day24, "claims", 59 * time.Hour, false, "INGEST CAN STALL"},
		{"short TTL, old", 3 * day24, "claims", 61 * time.Hour, true, "min_raw_ttl=108h0m0s"},
		{"the shortest safe TTL", minRawTTL, "claims", 61 * time.Hour, true, ""},
		{"no TTL", 0, "claims", 1000 * day24, false, ""},
		{"rows mode", 15 * day24, "rows", 20 * day24, false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := newVClock()
			f := newFake(clock, 1, 1, faultCfg{rollups: 1})
			m, lc := &expiredCount{}, &logCapture{}
			s := New(Config{Topic: "flows-raw", Mode: c.mode, Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1, Metrics: m, Log: slog.New(lc)}, ttlBackend{f, c.ttl})
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			blk := testBlock(0, 1, 0, 1, clock.Now().Unix())
			blk.Rows[0].Time = clock.Now().Add(-c.age).Unix()
			res, err := s.Write(context.Background(), blk)
			if err != nil {
				t.Fatal(err)
			}
			if !c.expired {
				if len(res.Failures) != 0 || m.rows.Load() != 0 {
					t.Fatalf("failures %+v, counted %d", res.Failures, m.rows.Load())
				}
			} else if len(res.Failures) != 1 || res.Failures[0].Index != 0 || res.Failures[0].Decode || !strings.HasPrefix(res.Failures[0].Err.Error(), "expired: ") || m.rows.Load() != 1 {
				t.Fatalf("failures %+v, counted %d: want row 0 expired", res.Failures, m.rows.Load())
			}
			if c.mode == "claims" && (m.ttl != c.ttl.Seconds() || m.limit != rowAgeLimit(c.ttl).Seconds()) {
				t.Errorf("gauges %v, %v", m.ttl, m.limit)
			}
			logs := strings.Join(lc.recs, "\n")
			if !strings.Contains(logs, c.log) || c.log == "" && strings.Contains(logs, "STALL") {
				t.Errorf("log %q, want %q", logs, c.log)
			}
		})
	}
}
