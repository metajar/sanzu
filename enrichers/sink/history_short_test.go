package sink

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// shortCH: genCH with the start of each server's INSERT log.
type shortCH struct {
	*genCH
	oldest map[string]time.Time // absent: the server does not answer
	err    error
	asked  int
}

func (c *shortCH) LogStarts(_ context.Context, servers []string) (map[string]time.Time, error) {
	c.asked++
	return c.oldest, c.err
}

type shortEnv struct {
	*genEnv
	ch  *shortCH
	s   *Sink
	m   *countMetrics
	log *logCapture
}

func newShortEnv(t *testing.T) *shortEnv {
	g := newGenEnv(t)
	e := &shortEnv{genEnv: g, ch: &shortCH{genCH: g.ch, oldest: map[string]time.Time{}}, m: &countMetrics{}, log: &logCapture{}}
	e.s = New(Config{Topic: "flows-raw", Now: g.clock.Now, Sleep: g.clock.Sleep, ReportInterval: -1, Metrics: e.m, Log: slog.New(e.log)}, e.ch)
	t.Cleanup(e.s.Close)
	if err := e.s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return e
}

func (e *shortEnv) logged(ago time.Duration, n int, server string, ok bool) {
	e.genEnv.ch.log = append(e.genEnv.ch.log, logRow{e.clock.Now().Add(-ago), claimToken{day: ceDay, shard: 1, shards: 1, units: true, n: n}, server, ok})
}

// run asks for the history every 10 s for d, as claims do, and returns the WARNs about a short log.
func (e *shortEnv) run(d time.Duration) (warns []string) {
	e.t.Helper()
	for end := e.clock.Now().Add(d); e.clock.Now().Before(end); e.clock.Add(10 * time.Second) {
		if _, why, err := e.s.historyNext(context.Background(), claimInfo{partition: 0, day: ceDay}, 0, time.Time{}); why != "" || err != nil {
			e.t.Fatalf("the claim is held: %q, %v", why, err)
		}
	}
	for _, r := range e.log.recs {
		if strings.Contains(r, "does not reach back") {
			warns = append(warns, r)
		}
	}
	return warns
}

// ClickHouse renamed query_log an hour ago: the units used before are in no log. The sink says so, names the
// servers, and goes on.
func TestShortInsertLogWarns(t *testing.T) {
	e := newShortEnv(t)
	start := e.clock.Now().Add(-time.Hour)
	e.ch.oldest = map[string]time.Time{"ch-1-1": start, "ch-1-2": start.Add(-30 * 24 * time.Hour)}
	e.logged(50*time.Minute, 7, "ch-1-1", true)
	e.logged(40*time.Minute, 8, "ch-1-1", true)
	if w := e.run(2 * time.Minute); len(w) != 0 {
		t.Errorf("warned after one read, the log may not be flushed yet: %q", w)
	}
	w := e.run(10 * time.Minute)
	if len(w) != 1 {
		t.Fatalf("%d WARNs, want 1: %q", len(w), w)
	}
	need := e.s.dayStart(ceDay).Add(-historyDayMargin)
	for _, want := range []string{"ch-1-1", start.UTC().Format(time.RFC3339), need.UTC().Format(time.RFC3339), "first_logged=7"} {
		if !strings.Contains(w[0], want) {
			t.Errorf("the WARN does not say %s: %s", want, w[0])
		}
	}
	if strings.Contains(w[0], "ch-1-2") {
		t.Errorf("the WARN names a server whose log is long enough: %s", w[0])
	}
	if n := e.m.windowRead("units_short"); n != 1 {
		t.Errorf("units_short counted %d times, want 1", n)
	}
	if w = e.run(5 * time.Hour); len(w) < 4 || len(w) > 7 {
		t.Errorf("%d WARNs in 5 hours, want about one per hour", len(w))
	}
	if e.ch.asked > 8 {
		t.Errorf("the start of the log was read %d times in 5 hours", e.ch.asked)
	}
}

// A server whose query_log is empty has the shortest log of all.
func TestEmptyInsertLogWarns(t *testing.T) {
	e := newShortEnv(t)
	e.ch.oldest = map[string]time.Time{"ch-1-1": {}, "ch-1-2": e.clock.Now().Add(-30 * 24 * time.Hour)}
	e.logged(time.Minute, 7, "ch-1-2", true)
	if w := e.run(10 * time.Minute); len(w) != 1 || !strings.Contains(w[0], "ch-1-1 (empty)") {
		t.Errorf("got %q, want one WARN that names ch-1-1 as empty", w)
	}
}

// Nothing is missing, or nothing can be said: no WARN.
func TestShortInsertLogNoFalseAlarm(t *testing.T) {
	young := func(e *shortEnv) {
		at := e.clock.Now().Add(-time.Hour)
		e.ch.oldest = map[string]time.Time{"ch-1-1": at, "ch-1-2": at}
	}
	for _, c := range []struct {
		name  string
		setup func(e *shortEnv)
	}{
		{"fresh install: the log starts with the first unit", func(e *shortEnv) {
			young(e)
			e.logged(50*time.Minute, 0, "ch-1-1", true)
			e.logged(40*time.Minute, 1, "ch-1-1", true)
		}},
		{"fresh install: nothing was sent yet", young},
		{"fresh install: the INSERT of the first unit failed, and committed", func(e *shortEnv) {
			young(e)
			e.logged(50*time.Minute, 0, "ch-1-1", false)
			e.logged(40*time.Minute, 1, "ch-1-1", true)
		}},
		{"the other server logged the first units", func(e *shortEnv) {
			young(e)
			e.logged(50*time.Minute, 5, "ch-1-1", true)
			e.logged(55*time.Minute, 0, "ch-1-2", true)
		}},
		{"the logs go back far enough", func(e *shortEnv) {
			at := e.clock.Now().Add(-30 * 24 * time.Hour)
			e.ch.oldest = map[string]time.Time{"ch-1-1": at, "ch-1-2": at}
			e.logged(50*time.Minute, 5, "ch-1-1", true)
		}},
		{"a server is silent: it may have them, and has a WARN of its own", func(e *shortEnv) {
			young(e)
			e.logged(50*time.Minute, 5, "ch-1-1", true)
			setDown(e.handoffEnv, "ch-1-2", 24*time.Hour)
		}},
		{"the start of the log cannot be read", func(e *shortEnv) { young(e); e.logged(50*time.Minute, 5, "ch-1-1", true); e.ch.err = errors.New("no") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newShortEnv(t)
			c.setup(e)
			if w := e.run(2 * time.Hour); len(w) != 0 {
				t.Errorf("false alarm: %q", w)
			}
		})
	}
}

// The log is flushed every 7.5 s: the first unit can show after the second.
func TestShortInsertLogWaitsForTheFlush(t *testing.T) {
	e := newShortEnv(t)
	at := e.clock.Now().Add(-time.Hour)
	e.ch.oldest = map[string]time.Time{"ch-1-1": at, "ch-1-2": at}
	e.logged(5*time.Second, 1, "ch-1-1", true)
	e.run(time.Minute)
	e.genEnv.ch.log = append(e.genEnv.ch.log, logRow{at.Add(time.Hour - 10*time.Second), claimToken{day: ceDay, shard: 1, shards: 1, units: true, n: 0}, "ch-1-2", true})
	if w := e.run(time.Hour); len(w) != 0 {
		t.Errorf("false alarm: %q", w)
	}
}

// LogStarts: a server without an answer is left out, one with an empty log has the zero time.
func TestLogStarts(t *testing.T) {
	b := chReply(t, func(q string) string {
		if !strings.Contains(q, "ORDER BY event_date, event_time LIMIT 1") {
			t.Errorf("scans the log: %s", q)
		}
		return `{"h":"a","o":"1000"}` + "\n" + `{"h":"a","o":"0"}` + "\n" + `{"h":"b","o":"0"}` + "\n"
	})
	got, err := b.LogStarts(context.Background(), []string{"a", "b", "c"})
	if err != nil || len(got) != 2 || !got["a"].Equal(time.Unix(1000, 0)) || !got["b"].IsZero() {
		t.Fatalf("got %v, %v", got, err)
	}
	if _, ok := got["b"]; !ok {
		t.Error("the server with an empty log is missing")
	}
}
