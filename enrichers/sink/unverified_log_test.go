package sink

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Every count of unverified rollups has one WARN that names the INSERT's token, not a later one's, and the hours as
// verify_rollups.sh takes them.
func TestUnverifiedCountsNameTheInsert(t *testing.T) {
	type env struct {
		clock *vclock
		f     *fakeCH
	}
	cases := map[string]struct {
		prep   func(e env) Backend
		reason string
	}{
		"given up": {func(e env) Backend { // raw commits, every answer is lost until the sink gives up
			n := 0
			return &insertHook{e.f, func(ctx context.Context, r InsertRequest) error {
				if n++; n == 1 {
					_ = e.f.Insert(ctx, r)
				}
				e.clock.Add(time.Minute)
				return errConn
			}}
		}, unverifiedGaveUp},
		"data error after raw": {func(e env) Backend {
			return &insertHook{e.f, func(ctx context.Context, r InsertRequest) error {
				_ = e.f.Insert(ctx, r)
				return dataErr()
			}}
		}, unverifiedDataError},
		"found stored, no log": {func(e env) Backend {
			blk := testBlock(0, 1, 0, 9, t0)
			blk.Rows[9].Time = t0 + 3600
			var rows []*Row
			for i := range blk.Rows {
				rows = append(rows, &blk.Rows[i])
			}
			e.f.dropMV = func(InsertRequest) bool { return true }
			_ = e.f.Insert(context.Background(), InsertRequest{Rows: rows, Token: UnitToken("other", 0, ceDay, 0, 0, 0, 1), Unit: 1, Partition: 0, Day: ceDay})
			e.f.dropMV = nil
			return e.f
		}, HealForeign},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			clock, lc, m := newVClock(), &logCapture{}, &countMetrics{}
			be := c.prep(env{clock, newFake(clock, 1, 1, faultCfg{rollups: 1})})
			s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1, Metrics: m, Log: slog.New(lc), HealLogWait: time.Second}, be)
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			blk := testBlock(0, 1, 0, 9, t0)
			blk.Rows[9].Time = t0 + 3600
			if _, err := s.Write(context.Background(), blk); err != nil {
				t.Fatal(err)
			}
			var lines []string
			for _, l := range lc.recs {
				if strings.Contains(l, " verify_rollups=") {
					lines = append(lines, l)
				}
			}
			if m.rollupsUnver.Load() != 1 || len(lines) != 1 {
				t.Fatalf("%d counts, lines %q; want one of each", m.rollupsUnver.Load(), lines)
			}
			topic := "flows-raw"
			if c.reason == HealForeign {
				topic = "other"
			}
			hour := time.Unix(t0, 0).UTC().Truncate(time.Hour)
			hours := "--from '" + hour.Format("2006-01-02 15:04") + "' --to '" + hour.Add(2*time.Hour).Format("2006-01-02 15:04") + "'"
			if c.reason == HealForeign { // the part's rows were not read
				hours = s.hoursArgs(ceDay, nil)
			}
			for _, want := range []string{"reason=" + c.reason + " ", "token=" + UnitToken(topic, 0, ceDay, 0, 0, 0, 1) + " ", "partition=0 ", "day=" + strconv.Itoa(ceDay) + " ",
				hours} {
				if !strings.Contains(lines[0], want) {
					t.Errorf("no %q in %q", want, lines[0])
				}
			}
		})
	}
}

// insertHook sends every INSERT to f.
type insertHook struct {
	*fakeCH
	f func(context.Context, InsertRequest) error
}

func (h *insertHook) Insert(ctx context.Context, r InsertRequest) error { return h.f(ctx, r) }

// Unknown hours: the whole day; the zone is the server's.
func TestHoursArgs(t *testing.T) {
	s := New(Config{Topic: "x", ReportInterval: -1}, newFake(newVClock(), 1, 1, faultCfg{}))
	defer s.Close()
	zone := time.FixedZone("half", 5*3600+1800)
	s.loc.Store(zone)
	if got, want := s.hoursArgs(20261231, nil), "--from '2026-12-31 00:00' --to '2027-01-01 00:00'"; got != want {
		t.Errorf("%s, want %s", got, want)
	}
	at := time.Date(2026, 12, 31, 22, 59, 59, 0, zone).Unix()
	if got, want := s.hoursArgs(20261231, []int64{at + 1, at}), "--from '2026-12-31 22:00' --to '2027-01-01 00:00'"; got != want {
		t.Errorf("%s, want %s", got, want)
	}
}
