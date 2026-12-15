package sink

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// UnitsUsed: one aggregate row per replica of the shard (an empty one included), the highest unit per
// partition over them; a replica missing from the answer makes it unknown.
func TestUnitsUsedReadsEveryReplica(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply string
		known bool
		want  map[int32]int
	}{
		{"both answered", `{"h":"a","ps":[0,3],"us":[5,2]}` + "\n" + `{"h":"b","ps":[0],"us":[7]}` + "\n", true, map[int32]int{0: 7, 3: 2}},
		{"one answered with nothing", `{"h":"a","ps":[0],"us":[1]}` + "\n" + `{"h":"b","ps":[],"us":[]}` + "\n", true, map[int32]int{0: 1}},
		{"one did not answer", `{"h":"a","ps":[0],"us":[1]}` + "\n", false, map[int32]int{0: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				q := string(body) + r.URL.Query().Get("query")
				switch {
				case strings.Contains(q, "system.clusters"):
					io.WriteString(w, `{"cluster":"c"}`+"\n")
				case strings.Contains(q, "query_log"):
					if !strings.Contains(q, `^(\\d+):d20260301:u(\\d+):s\\d+$`) || !strings.Contains(q, "startsWith(Settings['insert_deduplication_token'], 'flows-raw:')") {
						t.Errorf("query: %s", q)
					}
					io.WriteString(w, tc.reply)
				}
			}))
			defer srv.Close()
			b, _ := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c"})
			got, known, err := b.UnitsUsed(context.Background(), "flows-raw", 20260301, []string{"a", "b"}, time.Time{})
			if err != nil || known != tc.known || len(got) != len(tc.want) {
				t.Fatalf("got %v %v %v, want %v %v", got, known, err, tc.want, tc.known)
			}
			for p, n := range tc.want {
				if got[p] != n {
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			}
		})
	}
}
