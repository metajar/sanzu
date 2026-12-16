package sink

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The fake's logs answer as the server's do (ch_http.go InsertCreated, ch_finished.go): what is not flushed, on a
// replica that is down, of another shard or an INSERT that failed does not count.
func TestFakeServerLogs(t *testing.T) {
	ctx := context.Background()
	clock := newVClock()
	f := newFakeR(clock, 1, 2, 2, faultCfg{rollups: 1})
	at := clock.Now()
	entry := func(shard, n int, rep string, flushed time.Duration, finished bool) queryRow {
		ct, ok := parseClaimToken(UnitToken("flows-raw", 3, 20260101, 7, n, shard, 2))
		if !ok {
			t.Fatal("token")
		}
		return queryRow{ct: ct, replica: rep, at: at, flushed: at.Add(flushed), finished: finished}
	}
	high := func(shard int) (int, bool) {
		t.Helper()
		us, silent, err := f.FinishedUnits(ctx, FinishedQuery{Topic: "flows-raw", Shard: shard, Shards: 2, Replicas: f.allReplicas(), Since: at.Add(-time.Minute), Until: at.Add(time.Minute)})
		if err != nil || len(us) > 1 {
			t.Fatal(us, err)
		}
		if len(us) == 0 {
			return -1, len(silent) == 0
		}
		if us[0].Partition != 3 || us[0].Day != 20260101 || us[0].Gen != 7 {
			t.Fatalf("%+v", us[0])
		}
		return us[0].Index, len(silent) == 0
	}
	f.logs.queries = []queryRow{
		entry(0, 1, "ch-1-1", 0, true),
		entry(0, 2, "ch-1-2", 0, true),
		entry(0, 4, "ch-1-1", 0, false),
		entry(1, 9, "ch-1-1", 0, true), // sent through a replica of the other shard
		entry(0, 3, "ch-1-1", time.Minute, true),
	}
	if n, known := high(0); n != 2 || !known {
		t.Errorf("high %d known %v, want 2 true", n, known)
	}
	if n, known := high(1); n != 9 || !known {
		t.Errorf("shard 2: high %d known %v, want 9 true: the server of shard 1 it was sent through logged it", n, known)
	}
	f.down["ch-1-1"] = at.Add(30 * time.Second)
	if n, known := high(1); n != -1 || known {
		t.Errorf("that server down: high %d known %v, want none and false", n, known)
	}
	delete(f.down, "ch-1-1")
	f.logs.countFailed = true
	if n, _ := high(0); n != 4 {
		t.Errorf("with the failed INSERTs: %d, want 4", n)
	}
	f.logs.countFailed = false
	f.down["ch-1-2"] = at.Add(30 * time.Second)
	if n, known := high(0); n != 1 || known {
		t.Errorf("a replica down: high %d known %v, want 1 false", n, known)
	}
	clock.Add(2 * time.Minute)
	if n, known := high(0); n != 3 || !known {
		t.Errorf("flushed, and the replica back: high %d known %v, want 3 true", n, known)
	}

	// InsertCreated
	now := clock.Now()
	for _, tc := range []struct {
		name           string
		parts          []partRow
		ended          map[string]time.Time
		down           bool
		created, known bool
	}{
		{name: "nothing logged"},
		{name: "created", parts: []partRow{{qid: "b", replica: "ch-1-1", flushed: now, created: true}}, created: true, known: true},
		{name: "created, not flushed", parts: []partRow{{qid: "b", replica: "ch-1-1", flushed: now.Add(time.Minute), created: true}, {qid: "a", replica: "ch-1-1", flushed: now, created: false}},
			ended: map[string]time.Time{"b": now.Add(time.Minute)}},
		{name: "all logged, a replica down", parts: []partRow{{qid: "a", replica: "ch-1-1", flushed: now, created: false}, {qid: "b", replica: "ch-1-1", flushed: now, created: false}}, down: true, known: true},
		{name: "one attempt not logged, ended long ago", parts: []partRow{{qid: "a", replica: "ch-1-1", flushed: now, created: false}}, known: true},
		{name: "one attempt not logged, a replica down", parts: []partRow{{qid: "a", replica: "ch-1-1", flushed: now, created: false}}, down: true},
	} {
		f.logs.parts, f.logs.ended, f.down = tc.parts, tc.ended, map[string]time.Time{}
		if tc.down {
			f.down["ch-1-2"] = now.Add(time.Hour)
		}
		created, known, err := f.InsertCreated(ctx, 20260101, 0, []string{"a", "b"})
		if err != nil || created != tc.created || known != tc.known {
			t.Errorf("%s: created %v known %v err %v, want %v %v", tc.name, created, known, err, tc.created, tc.known)
		}
	}

	// generations: a replica that is down shows a raise once it is back, and the next one is higher
	f.down = map[string]time.Time{"ch-2-1": now.Add(time.Hour)}
	g1 := f.raise(time.Minute, 0)
	if a, b := f.genOf("ch-1-1").Gen, f.genOf("ch-2-1").Gen; a != g1 || b != 0 {
		t.Errorf("generations %d and %d, want %d and 0", a, b, g1)
	}
	if g2 := f.raise(0, 0); g2 != g1+1 {
		t.Errorf("second raise %d, want %d", g2, g1+1)
	}
}

// An INSERT is logged as finished when the server finished it, also when the answer is lost or it was deduplicated.
func TestFakeLogsWhatTheServerDid(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		cfg      faultCfg
		again    bool
		finished int
	}{
		{"ok", faultCfg{}, false, 1},
		{"deduplicated", faultCfg{}, true, 2},
		{"answer lost", faultCfg{pLostReply: 1}, false, 1},
		{"connection lost before any effect", faultCfg{pErrBefore: 1}, false, 0},
		{"unknown outcome", faultCfg{p319: 1}, false, 0},
		{"a rollup push failed", faultCfg{pMVFail: 1, rollups: 1}, false, 0},
	} {
		f := newFake(newVClock(), 1, 1, tc.cfg)
		req := InsertRequest{Rows: []*Row{{Offset: 1, Time: t0}}, Gen: 5, Unit: 1, Token: UnitToken("flows-raw", 0, 20260101, 5, 0, 0, 1), QueryID: "q", Day: 20260101}
		n := 1
		if tc.again {
			n = 2
		}
		for i := 0; i < n; i++ {
			if err := f.Insert(ctx, req); errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
		got := 0
		for _, q := range f.logs.queries {
			if q.finished {
				got++
			}
		}
		if got != tc.finished || len(f.logs.queries) != n {
			t.Errorf("%s: %d of %d rows finished, want %d of %d", tc.name, got, len(f.logs.queries), tc.finished, n)
		}
		for _, p := range f.parts {
			if p.gen != 5 || p.unit != 1 {
				t.Errorf("%s: part of generation %d unit %d", tc.name, p.gen, p.unit)
			}
		}
	}
}

// setDown: the replica that committed a part shows it as soon as it is back (measured on a 26.8.55.16 server:
// 30 SIGKILLs mid-INSERT, every committed row in the first answer after the restart); the others fetch it once
// they are up, and two outages that overlap do not add their lengths.
func TestFakeSetDownPartVisibility(t *testing.T) {
	clock := newVClock()
	f := newFakeR(clock, 1, 1, 3, faultCfg{rollups: 1})
	f.useStates(1, 1000, time.Hour, 0)
	now := clock.Now()
	p := &fpart{id: 1, shard: 0, day: 20260101, inKeeper: true, local: "ch-1-1",
		visibleAt: map[string]time.Time{"ch-1-1": now.Add(5 * time.Second), "ch-1-2": now.Add(20 * time.Second), "ch-1-3": now.Add(20 * time.Second)}}
	f.parts = append(f.parts, p)
	f.setDown([]string{"ch-1-1"}, now.Add(10*time.Minute)) // the committer is killed before its part was shown
	f.setDown([]string{"ch-1-2"}, now.Add(10*time.Minute))
	f.setDown([]string{"ch-1-2"}, now.Add(12*time.Minute)) // a second outage, overlapping the first
	if !p.visibleOn("ch-1-1", now.Add(10*time.Minute+time.Second)) {
		t.Errorf("the replica that committed the part must show it when it is back: %v", p.visibleAt)
	}
	if got := p.visibleAt["ch-1-2"]; got.After(now.Add(12*time.Minute)) || got.Before(now.Add(12*time.Minute)) {
		t.Errorf("a replica down until +12m fetches the part at +12m, not at %s", got.Sub(now))
	}
	if got := p.visibleAt["ch-1-3"]; got != now.Add(20*time.Second) {
		t.Errorf("a replica that stayed up shows it as planned, not at %s", got.Sub(now))
	}
}
