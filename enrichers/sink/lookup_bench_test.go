package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// An end-of-day cell (consult D): 17,000 units in the parts of one (partition, day) on both replicas of
// shard 1. Merges leave a few large parts with contiguous runs and a tail of small recent ones; ten parts
// hold units with gaps (another writer's units interleaved), sent as a list.
func endOfDayLookup(h string) []map[string]any {
	rows := []map[string]any{{"h": h, "part": "", "umin": 0, "umax": 0, "un": 0, "ulist": []int{}, "found": []int{}}}
	u := 1
	add := func(name string, n int, gaps bool) {
		r := map[string]any{"h": h, "part": name, "umin": u, "umax": u + n - 1, "un": n, "ulist": []int{}, "found": []int{}}
		if gaps {
			var l []int
			for i := 0; i < n; i += 2 {
				l = append(l, u+i)
			}
			r["umax"], r["un"], r["ulist"] = l[len(l)-1], len(l), l
		}
		rows = append(rows, r)
		u += n
	}
	for i := 0; i < 6; i++ { // merged: 2,500 units each
		add("20261210_"+bitoa(i*10000)+"_"+bitoa(i*10000+9999)+"_5", 2500, false)
	}
	for i := 0; i < 10; i++ { // with gaps: 100 units each, every other one ours
		add("20261210_"+bitoa(60000+i*100)+"_"+bitoa(60000+i*100+99)+"_2", 100, true)
	}
	for u <= 17000 { // recent, unmerged: one unit each
		add("20261210_"+bitoa(70000+u)+"_"+bitoa(70000+u)+"_0", 1, false)
	}
	return rows
}

func bitoa(i int) string { b, _ := json.Marshal(i); return string(b) }

// BenchmarkLookupEndOfDay: Go-side cost of one lookup of a 17,000-unit cell (parse the answer, count the
// units, take the index): allocations per lookup with -benchmem.
func BenchmarkLookupEndOfDay(b *testing.B) {
	f := newPodCH()
	var body bytes.Buffer
	for _, h := range []string{"chi-x-0-0-0", "chi-x-0-1-0"} {
		for _, r := range endOfDayLookup(h) {
			j, _ := json.Marshal(r)
			body.Write(append(j, '\n'))
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q, _ := io.ReadAll(r.Body)
		if strings.Contains(string(q)+r.URL.Query().Get("query"), "groupBitmap") {
			w.Write(body.Bytes())
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(q))
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	be, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", SkipChecks: true})
	if err != nil {
		b.Fatal(err)
	}
	topo, err := be.Check(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	s := New(Config{Topic: "flows-raw", Metrics: &countMetrics{}, ReportInterval: -1}, be)
	s.topo.Store(&topo)
	ci := claimInfo{partition: 3, day: 20261210, shard: 0}
	q := LookupQuery{Partition: 3, Day: 20261210, Offsets: make([]int64, 1600)}
	for i := range q.Offsets {
		q.Offsets[i] = int64(17_000_000 + i)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	idx := 0
	for i := 0; i < b.N; i++ {
		res, err := be.Lookup(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		v, err := s.countUnits(ctx, ci, res.Units)
		if err != nil {
			b.Fatal(err)
		}
		idx = s.index(ci, v)
	}
	b.StopTimer()
	if idx != 15001 { // units 1..15000 contiguous, then 15001 and a gap: index 15001 (unit 15002)
		b.Fatalf("index %d, want 15001", idx)
	}
}
