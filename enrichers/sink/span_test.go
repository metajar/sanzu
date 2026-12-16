package sink

import (
	"context"
	"testing"
	"time"
)

// noSpan hides the fake's SpanBackend: the sink without the span guard.
type noSpan struct {
	Backend
	WindowBackend
}

func spanSink(t *testing.T, f *fakeCH, clock *vclock, guarded bool) (*Sink, *countMetrics) {
	t.Helper()
	var be Backend = f
	if !guarded {
		be = noSpan{f, f}
	}
	m := &countMetrics{}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, Metrics: m, ReportInterval: -1}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, m
}

// The span guard (span.go; design 3.5 "The count window"). The count window is 60 records here, and other
// writers make 70 INSERTs on the shard right after the claim's INSERT committed (its reply lost): every
// table's newest 60 records no longer include it. An identical retry would then be stored again (raw twice,
// the rollup twice). With the guard the retry is not sent: the claim looks its rows up, finds them stored,
// and counts the rollup unverified. Raw stays exact.
func TestSpanGuardIdenticalRetry(t *testing.T) {
	for _, guarded := range []bool{false, true} {
		name := map[bool]string{false: "without the guard", true: "with the guard"}[guarded]
		t.Run(name, func(t *testing.T) {
			clock := newVClock()
			f := newFake(clock, 1, 1, faultCfg{rollups: 1})
			f.cfg.window = 60
			calls := 0
			f.extraInsert = func(req InsertRequest) error {
				calls++
				f.cfg.pLostReply = 0
				if calls == 1 {
					f.cfg.pLostReply = 1 // committed, the reply lost
				}
				return nil
			}
			f.afterInsert = func(req InsertRequest) {
				if calls == 1 {
					f.otherWritersLocked(0, 70)
				}
			}
			s, m := spanSink(t, f, clock, guarded)
			if _, err := s.Write(context.Background(), testBlock(0, 0, 0, 39, t0)); err != nil {
				t.Fatal(err)
			}
			miss, over := rollupRows(f, 0, 39)
			if !guarded {
				if rawOver(f) == 0 {
					t.Fatalf("without the guard the retry should have stored raw twice (insert calls %d)", calls)
				}
				return
			}
			if rawOver(f) != 0 || miss != 0 || over != 0 {
				t.Fatalf("raw over %d, rollup missing %d over %d: want 0/0/0", rawOver(f), miss, over)
			}
			if calls != 1 {
				t.Errorf("%d INSERTs: the retry was sent", calls)
			}
			if m.rollupsUnver.Load() == 0 {
				t.Error("the rollup was not counted unverified")
			}
			if sp, ok := m.span(1, "table0"); !ok || sp >= 960 {
				t.Errorf("span gauge of table0: %v (set %v), want below the 16 min margin", sp, ok)
			}
		})
	}
}

// A heal re-sends the identical INSERT of a stored part whose rollup push died (heal.go): raw must still hold
// its record. Here other writers made 70 INSERTs since (window 60): the re-send would store raw twice. With
// the guard the heal counts "window_short" (the rollup stays short, counted). At a low rate (10 other
// INSERTs) the guard lets the heal go and the rollup is healed. A burst already over when the counters were
// last read (the rate since looks low) is still seen: the count edge itself is young.
func TestSpanGuardHeal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		others  int
		guarded bool
		quiet   bool // the counters were read after the burst, then nothing for 2 min: the rate looks low
	}{
		{"window overrun/without the guard", 70, false, false},
		{"window overrun/with the guard", 70, true, false},
		{"window overrun, burst over/with the guard", 70, true, true},
		{"low rate/with the guard", 10, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFake(clock, 1, 1, faultCfg{rollups: 1})
			f.cfg.window = 60
			firstProcess(t, f, clock)
			f.otherWriters(0, tc.others)
			clock.Add(time.Minute)
			s2, m := spanSink(t, f, clock, tc.guarded)
			if tc.quiet {
				if _, err := s2.readSpans(context.Background(), f, 0, 0); err != nil {
					t.Fatal(err)
				}
				clock.Add(2 * time.Minute)
			}
			if _, err := s2.Write(context.Background(), testBlock(0, 1, 0, 99, t0)); err != nil {
				t.Fatal(err)
			}
			miss, over := rollupRows(f, 0, 99)
			switch {
			case !tc.guarded:
				if rawOver(f) == 0 {
					t.Fatal("without the guard the heal's re-send should have stored raw twice")
				}
			case tc.others > 60:
				if rawOver(f) != 0 || over != 0 || miss != 40 {
					t.Fatalf("raw over %d, rollup over %d missing %d: want 0, 0, 40 (counted)", rawOver(f), over, miss)
				}
				if m.healCount(HealWindowShort) != 1 || m.rollupsUnver.Load() == 0 {
					t.Fatalf("heals window_short %d, counted %d: want 1, > 0", m.healCount(HealWindowShort), m.rollupsUnver.Load())
				}
			default:
				if rawOver(f) != 0 || over != 0 || miss != 0 || m.healCount(HealOK) != 1 {
					t.Fatalf("raw over %d, rollup over %d missing %d, healed %d: want 0/0/0/1", rawOver(f), over, miss, m.healCount(HealOK))
				}
			}
		})
	}
}

// A heal's record is as old as the INSERT. Here the part is 9 minutes old when its new owner, a process that runs already, finds it, the server
// refuses the re-send for 9 more, and other writers store steadily: the count window holds a record for 17 minutes,
// more than a fresh INSERT's retry needs (spanMargin), less than this one.
func TestSpanGuardOldHeal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window int           // one other INSERT a second
		burst  int           // other INSERTs just before the heal
		age    time.Duration // of the part when it is found
		refuse time.Duration // the server refuses the re-send for this long
		rise   bool          // the others store 5 in 4 seconds from then on
		healed bool
	}{
		{"the window ends during the re-send", 17 * 60, 0, 9 * time.Minute, 9 * time.Minute, false, false},
		{"a roomy window", 50 * 60, 0, 9 * time.Minute, 9 * time.Minute, false, true},
		{"a burst has just moved the edge", 50 * 60, 49 * 60, 9 * time.Minute, 9 * time.Minute, false, false},
		{"the rate rises during the re-send", 1280, 0, 9*time.Minute + 50*time.Second, 9*time.Minute + 15*time.Second, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFake(clock, 1, 1, faultCfg{rollups: 1})
			f.cfg.window = tc.window
			last := clock.Now()
			var found time.Time
			others := func() { // those due by now
				for ; clock.Now().Sub(last) >= time.Second; last = last.Add(time.Second) {
					n := 1
					if tc.rise && !found.IsZero() && last.Unix()%4 == 0 {
						n = 2
					}
					f.otherWriters(0, n)
				}
			}
			sleep := func(ctx context.Context, d time.Duration) error {
				for ; d > 0; d -= time.Second {
					if err := clock.Sleep(ctx, min(d, time.Second)); err != nil {
						return err
					}
					others()
				}
				return ctx.Err()
			}
			_ = sleep(context.Background(), 30*time.Minute)
			firstProcess(t, f, clock)
			be := &insertHook{f, func(ctx context.Context, r InsertRequest) error {
				if clock.Now().Sub(found) < tc.refuse {
					return errConn
				}
				return f.Insert(ctx, r)
			}}
			m := &countMetrics{}
			s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: sleep, Metrics: m, ReportInterval: -1}, be)
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			for range 3 { // the process has other partitions: it has measured the rate when it gets this one
				if _, err := s.readSpans(context.Background(), f, 0, 0); err != nil {
					t.Fatal(err)
				}
				_ = sleep(context.Background(), tc.age/3)
			}
			f.otherWriters(0, tc.burst)
			found = clock.Now()
			if _, err := s.Write(context.Background(), testBlock(0, 1, 0, 39, t0)); err != nil {
				t.Fatal(err)
			}
			if tc.rise { // it was sent, refused, and given up when the rate had risen
				if miss, over := rollupRows(f, 0, 39); rawOver(f) != 0 || over != 0 || miss != 40 || m.healCount(HealFailed) != 1 || m.rollupsUnver.Load() == 0 {
					t.Errorf("raw over %d, rollup over %d missing %d, healed %d, failed %d, unverified %d; want 0, 0, 40, 0, 1, > 0", rawOver(f), over, miss, m.healCount(HealOK), m.healCount(HealFailed), m.rollupsUnver.Load())
				}
				return
			}
			healed, short := 0, 1
			if tc.healed {
				healed, short = 1, 0
			}
			miss, over := rollupRows(f, 0, 39)
			if rawOver(f) != 0 || over != 0 || miss != 40*short || int(m.healCount(HealOK)) != healed || int(m.healCount(HealWindowShort)) != short || int(m.rollupsUnver.Load()) != short {
				t.Errorf("raw over %d, rollup over %d missing %d, healed %d, window_short %d, unverified %d; want 0, 0, %d, %d, %d, %d",
					rawOver(f), over, miss, m.healCount(HealOK), m.healCount(HealWindowShort), m.rollupsUnver.Load(), 40*short, healed, short, short)
			}
		})
	}
}
