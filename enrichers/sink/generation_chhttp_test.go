package sink

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// chReply is an HTTP backend against a server that answers each query with reply(query).
func chReply(t *testing.T, reply func(q string) string) *HTTPBackend {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		io.WriteString(w, reply(string(body)+r.URL.Query().Get("query")))
	}))
	t.Cleanup(srv.Close)
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c"})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The lookup returns the units split by generation and each replica's generation row, also with a
// generation that uses the top bit of the UInt32.
func TestLookupReadsUnitsAndGenerations(t *testing.T) {
	b := chReply(t, func(q string) string {
		if !strings.Contains(q, "d.sink_generation") {
			t.Errorf("the lookup does not read the generation: %s", q)
		}
		return `{"h":"a","part":"","gen":0,"rgen":4000000000,"usable":1000,"tnow":1060,"umin":0,"umax":0,"un":0,"ulist":[],"found":[5]}
{"h":"a","part":"p1","gen":0,"rgen":0,"usable":0,"tnow":0,"umin":1,"umax":3,"un":3,"ulist":[],"found":[]}
{"h":"a","part":"p1","gen":4000000000,"rgen":0,"usable":0,"tnow":0,"umin":1,"umax":4,"un":3,"ulist":[4,1,2],"found":[]}
{"h":"b","part":"","gen":0,"rgen":0,"usable":0,"tnow":1061,"umin":0,"umax":0,"un":0,"ulist":[],"found":[]}
`
	})
	res, err := b.Lookup(context.Background(), LookupQuery{Partition: 1, Day: 20260101, Offsets: []int64{5}})
	if err != nil {
		t.Fatal(err)
	}
	wantU := []UnitPart{{Gen: 0, Lo: 1, Hi: 3, Part: "p1", Replica: "a"}, {Gen: 4000000000, Lo: 1, Hi: 2, Part: "p1", Replica: "a"}, {Gen: 4000000000, Lo: 4, Hi: 4, Part: "p1", Replica: "a"}}
	if !reflect.DeepEqual(res.Units, wantU) {
		t.Errorf("units %+v, want %+v", res.Units, wantU)
	}
	wantG := []ReplicaGen{{"a", 4000000000, time.Unix(1000, 0), time.Unix(1060, 0)}, {"b", 0, time.Unix(0, 0), time.Unix(1061, 0)}}
	if !reflect.DeepEqual(res.Gens, wantG) {
		t.Errorf("generations %+v, want %+v", res.Gens, wantG)
	}
	if len(res.Hits) != 1 || len(res.Answered) != 2 {
		t.Errorf("hits %v, answered %v", res.Hits, res.Answered)
	}
}

func TestSanzuUnitRoundTrip(t *testing.T) {
	for _, c := range []struct {
		gen, unit uint32
		want      uint64
	}{{0, 7, 7}, {1, 1, 1<<32 | 1}, {4000000000, 4294967295, 4000000000<<32 | 4294967295}, {5, 0, 0}} {
		v := sanzuUnit(c.gen, c.unit)
		if v != c.want {
			t.Errorf("sanzuUnit(%d, %d) = %d, want %d", c.gen, c.unit, v, c.want)
		}
		if g, u := splitUnit(v); c.unit != 0 && (g != c.gen || u != c.unit) {
			t.Errorf("splitUnit(%d) = %d, %d", v, g, u)
		}
	}
	if got := string(withUnit([]byte(`{"a":1}`), sanzuUnit(4000000000, 2))); got != `{"a":1,"sanzu_unit":17179869184000000002}` {
		t.Errorf("row %s", got)
	}
}

// Only INSERTs that finished count, only of this shard, per generation; a server without an answer is named.
func TestFinishedUnits(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		silent      string
		n           int
	}{
		{"all answered", `{"h":"a","us":["20260301:0:0:6:0","20260228:3:17:3:2","20260301:1:0:0:4"]}` + "\n" + `{"h":"b","us":[]}` + "\n" + `{"h":"c","us":[]}` + "\n", "", 3},
		{"one did not answer", `{"h":"a","us":["20260301:0:0:6:0"]}` + "\n" + `{"h":"c","us":[]}` + "\n", "b", 1},
		{"two did not answer", `{"h":"c","us":["20260301:0:0:6:0"]}` + "\n", "a b", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := chReply(t, func(q string) string {
				for _, want := range []string{`^(\\d+):d(\\d{8}):g(\\d+):u(\\d+):s2of3$`, "type = 'QueryFinish'", "type != 'QueryStart'", "event_time >= toDateTime(100)", "event_time < toDateTime(200)", "'flows-raw:'"} {
					if !strings.Contains(q, want) {
						t.Errorf("no %s in %s", want, q)
					}
				}
				if strings.Contains(q, " IN (") {
					t.Errorf("reads only some servers: %s", q)
				}
				return tc.reply
			})
			got, silent, err := b.FinishedUnits(context.Background(), FinishedQuery{Topic: "flows-raw", Shard: 1, Shards: 3, Replicas: []string{"a", "b", "c"},
				Since: time.Unix(100, 0), Until: time.Unix(200, 0)})
			if err != nil || strings.Join(silent, " ") != tc.silent || len(got) != tc.n {
				t.Fatalf("got %+v, silent %v, %v", got, silent, err)
			}
			if got[0] != (FinishedUnit{Day: 20260301, Partition: 0, Gen: 0, Index: 5, Lowest: 0}) || tc.n > 1 && (got[1] != FinishedUnit{Day: 20260228, Partition: 3, Gen: 17, Index: 2, Lowest: 2} ||
				got[2] != FinishedUnit{Day: 20260301, Partition: 1, Gen: 0, Index: -1, Lowest: 4}) { // the last: only INSERTs that failed
				t.Fatalf("got %+v", got)
			}
		})
	}
	b := chReply(t, func(string) string { return `{"h":"a","us":["20260301:0:0:5"]}` + "\n" })
	if _, _, err := b.FinishedUnits(context.Background(), FinishedQuery{Topic: "x", Shards: 1, Replicas: []string{"a"}}); err == nil {
		t.Fatal("an unreadable value must be an error, not a lower mark")
	}
}

func TestParseClaimToken(t *testing.T) {
	for _, c := range []struct {
		tok  string
		want claimToken
		ok   bool
	}{
		{"flows-raw:3:d20261215:g1797357963:u7:s1of2", claimToken{topic: "flows-raw", partition: 3, shards: 2, units: true, day: 20261215, gen: 1797357963, shard: 1, n: 7}, true},
		{"a:b:3:d20261215:g0:u0:s2of2", claimToken{topic: "a:b", partition: 3, shards: 2, units: true, day: 20261215, shard: 2}, true},
		{"flows-raw:3:d20261215:u7:s2", claimToken{topic: "flows-raw", partition: 3, shards: 2, units: true, day: 20261215, n: 7}, true},
		{"flows-raw:3:100:1797357963:s2:v1", claimToken{topic: "flows-raw", partition: 3, shards: 2, offset: 100, time: 1797357963, v: 1}, true},
		{"flows-raw:3:d20261215:g0:u7:s3of2", claimToken{}, false},
		{"flows-raw:3:d20261215:g4294967296:u7:s1of2", claimToken{}, false},
		{"nonsense", claimToken{}, false},
	} {
		if got, ok := parseClaimToken(c.tok); ok != c.ok || ok && got != c.want {
			t.Errorf("%s: %+v %v, want %+v %v", c.tok, got, ok, c.want, c.ok)
		}
	}
}

// A stack that ran the UInt32 form of 0203 / 0215 is refused.
func TestCheckRefusesUInt32Unit(t *testing.T) {
	b := chReply(t, func(q string) string {
		switch {
		case strings.Contains(q, "system.clusters"):
			return `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a"}` + "\n"
		case strings.Contains(q, "timezone()"):
			return `{"tz":"UTC"}` + "\n"
		case strings.Contains(q, "system.columns"):
			return fmt.Sprintln(`{"table":"t","type":"UInt64"}`) + fmt.Sprintln(`{"table":"t_local","type":"UInt32"}`)
		}
		return ""
	})
	if _, err := b.Check(context.Background()); err == nil || !strings.Contains(err.Error(), "d.t_local.sanzu_unit is UInt32, need UInt64") {
		t.Fatalf("got %v", err)
	}
}
