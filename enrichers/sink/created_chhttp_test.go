package sink

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// logEvent: one raw NewPart event in a replica's system.part_log.
type logEvent struct {
	host    string
	queryID string // as part_log has it: the attempt's, or a forwarded one's
	initial string // query_log's initial_query_id of queryID ("": the attempt ran on this replica)
	code    int    // part_log.error: 0 created, 389 deduplicated
}

// InsertCreated says "deduplicated" only when no attempt can have created a part unseen: every attempt is
// logged, or every replica of the shard answered. It used to say so as soon as one attempt was logged, even
// with the replica that created the part silent: the claim then took the next index and stored its rows again.
func TestInsertCreatedNeedsEveryAttemptOrReplica(t *testing.T) {
	replicas := map[string][]string{"1": {"a", "b"}, "2": {"c", "d"}}
	for _, tc := range []struct {
		name           string
		silent         string
		log            []logEvent
		created, known bool
	}{
		{"an attempt unlogged, a replica silent", "b", []logEvent{{"a", "q2", "", 389}}, false, false},
		{"the same with the forwarded attempt logged twice", "b", []logEvent{{"a", "f2", "q2", 389}, {"a", "f3", "q2", 389}}, false, false},
		{"every attempt logged, a replica silent", "b", []logEvent{{"a", "q1", "", 389}, {"a", "f2", "q2", 389}}, false, true},
		{"an attempt unlogged, every replica of the shard answered", "", []logEvent{{"a", "q2", "", 389}}, false, true},
		{"only another shard's replica silent", "c", []logEvent{{"b", "q2", "", 389}}, false, true},
		{"created, a replica silent", "b", []logEvent{{"a", "f1", "q1", 0}}, true, true},
		{"nothing logged, every replica answered: not flushed", "", nil, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				q := string(body)
				switch {
				case strings.Contains(q, "is_local"):
					for sh, hs := range replicas {
						for _, h := range hs {
							fmt.Fprintf(w, `{"h":%q,"shard_num":%s,"host_name":%q,"port":9000}`+"\n"+`{"h":%q,"shard_num":0,"host_name":"","port":0}`+"\n", "pod-"+h, sh, h, "pod-"+h)
						}
					}
				case strings.Contains(q, "system.clusters"):
					for _, sh := range []string{"1", "2"} {
						for i, h := range replicas[sh] {
							fmt.Fprintf(w, `{"shard_num":%s,"shard_weight":1,"replica_num":%d,"host_name":%q,"port":9000}`+"\n", sh, i+1, h)
						}
					}
				case strings.Contains(q, "timezone()"):
					io.WriteString(w, `{"tz":"UTC"}`+"\n")
				case strings.Contains(q, "countIf(error = 0) AS created"): // the one-row form this test was written against
					n, c := 0, 0
					for _, e := range tc.log {
						if n++; e.code == 0 {
							c++
						}
					}
					fmt.Fprintf(w, `{"created":%d,"logged":%d}`+"\n", c, n)
				case strings.Contains(q, "system.part_log"):
					for _, hs := range replicas {
						for _, h := range hs {
							if h != tc.silent {
								fmt.Fprintf(w, `{"k":"answer","h":%q,"q":"","i":"","e":0}`+"\n", "pod-"+h)
							}
						}
					}
					for _, e := range tc.log {
						fmt.Fprintf(w, `{"k":"part","h":%q,"q":%q,"i":"","e":%d}`+"\n", "pod-"+e.host, e.queryID, e.code)
						if e.initial != "" {
							fmt.Fprintf(w, `{"k":"query","h":%q,"q":%q,"i":%q,"e":0}`+"\n", "pod-"+e.host, e.queryID, e.initial)
						}
					}
				}
			}))
			defer srv.Close()
			b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", SkipChecks: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := b.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
			created, known, err := b.InsertCreated(context.Background(), 20261210, 0, []string{"q1", "q2"})
			if err != nil || created != tc.created || known != tc.known {
				t.Fatalf("created %v known %v err %v, want %v %v", created, known, err, tc.created, tc.known)
			}
		})
	}
}

// An attempt that returned OK a moment ago and is not logged yet (the logs flush every few seconds), next to one
// logged as deduplicated, every replica answering: unknown. It may have created a part. Once its log entry would
// have been flushed, its absence says that it created nothing.
func TestInsertCreatedWaitsForTheLogFlush(t *testing.T) {
	b := chReply(t, func(q string) string {
		switch {
		case strings.Contains(q, "is_local"):
			return `{"h":"a","shard_num":1,"host_name":"a","port":9000}` + "\n" + `{"h":"a","shard_num":0,"host_name":"","port":0}` + "\n"
		case strings.Contains(q, "system.clusters"):
			return `{"shard_num":1,"shard_weight":1,"replica_num":1,"host_name":"a","port":9000}` + "\n"
		case strings.Contains(q, "timezone()"):
			return `{"tz":"UTC"}` + "\n"
		case strings.Contains(q, "system.part_log"):
			return `{"k":"answer","h":"a","q":"","i":"","e":0}` + "\n" + `{"k":"part","h":"a","q":"q1","i":"","e":389}` + "\n"
		}
		return ""
	})
	b.cfg.SkipChecks = true
	if _, err := b.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	row := &Row{Body: []byte(`{"a":1}`)}
	for _, q := range []string{"q1", "q2"} {
		if err := b.Insert(context.Background(), InsertRequest{Rows: []*Row{row}, Token: "x", QueryID: q}); err != nil {
			t.Fatal(err)
		}
	}
	ask := func() bool {
		created, known, err := b.InsertCreated(context.Background(), 20261210, 0, []string{"q1", "q2"})
		if err != nil || created {
			t.Fatalf("created %v, err %v", created, err)
		}
		return known
	}
	if ask() {
		t.Fatal("an attempt that is not logged yet was taken as deduplicated")
	}
	b.smu.Lock()
	for q, at := range b.unlogged {
		b.unlogged[q] = at.Add(-logFlushed)
	}
	b.smu.Unlock()
	if !ask() {
		t.Fatal("still unknown after the logs were flushed")
	}
}
