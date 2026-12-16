package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// podCH is a fake 2 shards x 2 replicas cluster as Kubernetes runs it: system.clusters names the
// per-replica Service (chi-x-0-0), hostName() is the pod (chi-x-0-0-0). Offsets 10 and 11 are stored in
// podPart on both replicas of shard 1.
type podCH struct {
	mu      sync.Mutex
	pods    []*pod
	getPart map[string]int // hostName() -> GET_PART entries in its replication queue
	ghost   string         // a hostName() that answers data queries but never the identity query
	queries []string
	// KeeperParts: Keeper's parts per shard (1-based) and Keeper replica name, Active parts per hostName()
	zkParts map[int]map[string][]string
	active  map[string][]string
	// afterDetail runs after the detail query's answer (mu held)
	afterDetail func()
}

type pod struct {
	name  string // hostName()
	entry clusterEntry
	local []clusterEntry // its is_local rows
	down  bool
}

const podPart = "20261210_1_1_0"

func newPodCH() *podCH {
	f := &podCH{getPart: map[string]int{}}
	for sh := 0; sh < 2; sh++ {
		for r := 0; r < 2; r++ {
			e := clusterEntry{shard: sh + 1, host: "chi-x-" + strconv.Itoa(sh) + "-" + strconv.Itoa(r), port: 9440}
			f.pods = append(f.pods, &pod{name: e.host + "-0", entry: e, local: []clusterEntry{e}})
		}
	}
	return f
}

var shardNumRE = regexp.MustCompile(`_shard_num = (\d+)`)

var prefixRE = regexp.MustCompile(`startsWith\(name, '([^']*)'\)`)

func (f *podCH) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	q := string(body) + r.URL.Query().Get("query")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, q)
	write := func(v map[string]any) {
		b, _ := json.Marshal(v)
		w.Write(append(b, '\n'))
	}
	up := func(do func(p *pod, h string)) {
		for _, p := range f.pods {
			if !p.down {
				do(p, p.name)
			}
		}
	}
	withGhost := func() {
		if f.ghost != "" {
			write(map[string]any{"h": f.ghost, "found": []int{}, "replica_path": "/ghost"})
		}
	}
	switch {
	case strings.Contains(q, "SELECT hostName() AS h, zookeeper_path AS p, replica_name AS r FROM clusterAllReplicas"):
		up(func(p *pod, h string) {
			write(map[string]any{"h": h, "p": "/zk/" + strconv.Itoa(p.entry.shard), "r": "r" + p.entry.host[len(p.entry.host)-1:]})
		})
		return
	case strings.Contains(q, "system.zookeeper") && strings.Contains(q, "/replicas' "), strings.Contains(q, "system.zookeeper") && strings.HasSuffix(strings.TrimSpace(q), "/replicas'"):
		for sh, reps := range f.zkParts {
			if strings.Contains(q, "'/zk/"+strconv.Itoa(sh)+"/replicas'") {
				for name := range reps {
					write(map[string]any{"name": name})
				}
			}
		}
		return
	case strings.Contains(q, "system.zookeeper") && strings.Contains(q, "/parts'") && strings.Contains(q, "startsWith(name"):
		for sh, reps := range f.zkParts {
			for name, parts := range reps {
				path := "/zk/" + strconv.Itoa(sh) + "/replicas/" + name + "/parts"
				if !strings.Contains(q, "'"+path+"'") {
					continue
				}
				for _, pt := range parts {
					if m := prefixRE.FindStringSubmatch(q); m != nil && !strings.HasPrefix(pt, m[1]) {
						continue
					}
					write(map[string]any{"path": path, "name": pt})
				}
			}
		}
		return
	case strings.Contains(q, "system.parts") && strings.Contains(q, "AND active AND partition_id"):
		up(func(_ *pod, h string) {
			for _, pt := range f.active[h] {
				write(map[string]any{"h": h, "name": pt})
			}
		})
		return
	case strings.Contains(q, "is_local"):
		up(func(p *pod, h string) {
			for _, e := range p.local {
				write(map[string]any{"h": h, "shard_num": e.shard, "host_name": e.host, "port": e.port})
			}
			write(map[string]any{"h": h, "shard_num": 0, "host_name": "", "port": 0})
		})
	case strings.Contains(q, "system.clusters"):
		for i, p := range f.pods {
			write(map[string]any{"shard_num": p.entry.shard, "shard_weight": 1, "replica_num": i%2 + 1, "host_name": p.entry.host, "port": p.entry.port})
		}
	case strings.Contains(q, "timezone()"):
		write(map[string]any{"tz": "UTC"})
	case strings.Contains(q, "system.replication_queue"):
		if m := shardNumRE.FindStringSubmatch(q); m != nil { // as ClickHouse does: _shard_num numbers the replicas
			n, _ := strconv.Atoi(m[1])
			write(map[string]any{"c": f.getPart[f.pods[n-1].name]})
			return
		}
		up(func(_ *pod, h string) {
			if c := f.getPart[h]; c > 0 {
				write(map[string]any{"h": h, "c": c})
			}
		})
	case strings.Contains(q, "groupBitmap"):
		up(func(p *pod, h string) {
			found := []int{}
			if p.entry.shard == 1 {
				found = []int{10, 11}
			}
			write(map[string]any{"h": h, "found": found})
		})
		withGhost()
	case strings.Contains(q, "PREWHERE kafka_offset"):
		up(func(p *pod, h string) {
			if p.entry.shard == 1 {
				for _, o := range []int{10, 11} {
					write(map[string]any{"h": h, "part": podPart, "o": o, "t": 1765000000})
				}
			}
			write(map[string]any{"h": h, "part": "", "o": 0, "t": 0})
		})
		withGhost()
		if f.afterDetail != nil {
			f.afterDetail()
		}
	case strings.Contains(q, "_block_number"):
		write(map[string]any{"o": 10, "t": 1765000000, "p": 3})
	case strings.Contains(q, "system.parts"):
		up(func(p *pod, h string) {
			age := 30
			if p.entry.host == "chi-x-0-1" {
				age = 45
			}
			if p.entry.shard == 1 {
				write(map[string]any{"h": h, "name": podPart, "m": 1000, "n": 1000 + age})
			}
		})
	case strings.Contains(q, "merged_from"):
		write(map[string]any{"h": "chi-x-0-1-0", "part_name": podPart, "event_type": "NewPart", "rows": 2, "query_id": "q1", "at": 1765000000, "merged_from": []string{}})
	case strings.Contains(q, "initial_query_id"):
		write(map[string]any{"query_id": "q1", "initial_query_id": "q1", "tok": "flows-raw:3:10:1765000000:s2"})
	case strings.Contains(q, "system.zookeeper"):
		if strings.Contains(q, "'/z/chi-x-0-0-0/parts'") { // listed on one replica only
			write(map[string]any{"name": podPart})
		}
	case strings.Contains(q, "system.replicas"):
		up(func(_ *pod, h string) { write(map[string]any{"h": h, "replica_path": "/z/" + h}) })
		withGhost()
	}
}

// count returns how many recorded queries contain s.
func (f *podCH) count(s string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, q := range f.queries {
		if strings.Contains(q, s) {
			n++
		}
	}
	return n
}

func (f *podCH) set(change func()) { f.mu.Lock(); defer f.mu.Unlock(); change() }

func podBackend(t testing.TB, f *podCH) *HTTPBackend {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	b, err := NewHTTPBackend(HTTPConfig{URLs: []string{srv.URL}, User: "u", Database: "d", Table: "t", LocalTable: "t_local", Cluster: "c", SkipChecks: true})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func checked(t testing.TB, f *podCH) *HTTPBackend {
	t.Helper()
	b := podBackend(t, f)
	if _, err := b.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	return b
}

var (
	allServices = []string{"chi-x-0-0", "chi-x-0-1", "chi-x-1-0", "chi-x-1-1"}
	podQuery    = LookupQuery{Partition: 3, Day: 20261210, Offsets: []int64{10, 11}, Times: []int64{1765000000, 1765000000}}
)

// A replica that the detail query skipped and that is back for the next query did not answer for its rows.
func TestDetailNamesOnlyReplicasItsRowsCameFrom(t *testing.T) {
	f := newPodCH()
	b := checked(t, f)
	f.set(func() {
		f.pods[1].down = true
		f.afterDetail = func() { f.pods[1].down = false }
	})
	for _, q := range []LookupQuery{podQuery, {Partition: 3, Day: 20261210, Offsets: []int64{99}, Times: []int64{1765000000}}} { // with and without hits
		f.set(func() { f.pods[1].down = true })
		_, answered, err := b.Detail(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"chi-x-0-0", "chi-x-1-0", "chi-x-1-1"}; !slices.Equal(answered, want) {
			t.Errorf("offsets %v: answered %v, want %v", q.Offsets, answered, want)
		}
	}
}

// Lookup and Detail speak system.clusters names, the names of Topology.Replicas.
func TestPodHostNamesAreTranslated(t *testing.T) {
	f := newPodCH()
	b := podBackend(t, f)
	ctx := context.Background()
	topo, err := b.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Concat(topo.Replicas...); !slices.Equal(got, allServices) {
		t.Fatalf("topology %v", got)
	}
	res, err := b.Lookup(ctx, podQuery)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(res.Answered, allServices) {
		t.Errorf("Lookup.Answered %v, want %v", res.Answered, allServices)
	}
	hits, answered, err := b.Detail(ctx, podQuery)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(answered, allServices) {
		t.Errorf("Detail answered %v, want %v", answered, allServices)
	}
	if len(hits) != 4 {
		t.Fatalf("hits %+v", hits)
	}
	for _, h := range hits {
		age, inKeeper := 30*time.Second, true
		if h.Replica == "chi-x-0-1" {
			age, inKeeper = 45*time.Second, false
		} else if h.Replica != "chi-x-0-0" {
			t.Errorf("hit replica %q is not a system.clusters name of shard 1", h.Replica)
		}
		if h.Age != age || h.InKeeper != inKeeper {
			t.Errorf("hit %+v: want age %s, inKeeper %v", h, age, inKeeper)
		}
	}
}

type skipped struct {
	NopMetrics
	mu       sync.Mutex
	replicas []string
}

func (s *skipped) ReplicaSkipped(r string, _ int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replicas = append(s.replicas, r)
}

// The failure seen on the cluster: rows that are stored are confirmed and the claim ends, with no INSERT
// and no healthy replica counted as silent. With untranslated names every hit "vanished" and it held.
func TestStoredRowsResolveWithPodHostNames(t *testing.T) {
	f := newPodCH()
	b := podBackend(t, f)
	m := &skipped{}
	s := New(Config{Topic: "flows-raw", ReportInterval: -1, NoHeal: true, MinInsertInterval: -1, Metrics: m}, b)
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	ci := claimInfo{partition: 3, day: 20261210, shard: 0}
	var items []*item
	for _, o := range []int64{10, 11} {
		items = append(items, &item{row: &Row{Partition: 3, Offset: o, Time: 1765000000, Body: []byte("{}")}})
	}
	if _, err := s.resolve(ctx, ci, items); err != nil {
		t.Fatalf("the claim of stored rows did not resolve: %v", err)
	}
	if len(m.replicas) != 0 {
		t.Errorf("replicas counted as silent: %v", m.replicas)
	}
	if n := f.count("INSERT INTO"); n != 0 {
		t.Errorf("%d INSERTs of stored rows", n)
	}
}

// Only the shard's own two replicas count, whatever _shard_num would say.
func TestFetchesPendingCountsTheShardsReplicas(t *testing.T) {
	for _, host := range []string{"chi-x-0-0-0", "chi-x-0-1-0"} {
		f := newPodCH()
		b := checked(t, f)
		f.set(func() { f.getPart[host] = 3 })
		for shard, want := range []bool{true, false} {
			got, err := b.FetchesPending(context.Background(), 20261210, shard)
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("GET_PART on %s: FetchesPending(shard index %d) = %v, want %v", host, shard, got, want)
			}
		}
	}
}

func TestHostFiltersUseHostNames(t *testing.T) {
	f := newPodCH()
	b := checked(t, f)
	ctx := context.Background()
	shard := []string{"chi-x-0-0", "chi-x-0-1"}
	const filter = "hostName() IN ('chi-x-0-0-0','chi-x-0-1-0')"
	_, answered, err := b.PartRows(ctx, 20261210, 3, 1, shard)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(answered, allServices) || f.count(filter) != 1 {
		t.Errorf("PartRows: answered %v, %d queries with %q", answered, f.count(filter), filter)
	}
	origins, why, err := b.PartOrigins(ctx, 20261210, []string{podPart}, shard, 0)
	complete := why == ""
	if err != nil {
		t.Fatal(err)
	}
	if !complete || len(origins) != 1 || origins[0].Host != "chi-x-0-1" {
		t.Errorf("PartOrigins %+v complete=%v, want one origin on chi-x-0-1", origins, complete)
	}
	if f.count(filter) != 2 {
		t.Errorf("part_log query lacks %q", filter)
	}
}

// A replica that is down does not stop the start. It stays unmapped (silent), is left out of the filters
// and is not counted as having answered for rows it was not asked for; once back it is mapped on demand.
func TestDownReplica(t *testing.T) {
	f := newPodCH()
	f.pods[1].down = true
	b := checked(t, f)
	ctx := context.Background()
	res, err := b.Lookup(ctx, podQuery)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"chi-x-0-0", "chi-x-1-0", "chi-x-1-1"}; !slices.Equal(res.Answered, want) {
		t.Fatalf("answered %v, want %v", res.Answered, want)
	}
	// no replica of the asked hosts is known: nothing is read, least of all unfiltered
	_, why, err := b.PartOrigins(ctx, 20261210, []string{podPart}, []string{"chi-x-0-1"}, 0)
	complete := why == ""
	if err != nil || complete || f.count("system.part_log") != 0 {
		t.Fatalf("complete=%v err=%v part_log queries=%d", complete, err, f.count("system.part_log"))
	}
	rows, _, err := b.PartRows(ctx, 20261210, 3, 1, []string{"chi-x-0-1"})
	if err != nil || len(rows) != 0 || f.count("_block_number") != 0 {
		t.Fatalf("rows %v err %v, row queries %d", rows, err, f.count("_block_number"))
	}
	if _, _, err := b.PartRows(ctx, 20261210, 3, 1, []string{"chi-x-0-0", "chi-x-0-1"}); err != nil || f.count("hostName() IN ('chi-x-0-0-0')") != 1 {
		t.Fatalf("filter with a down replica: %v", err)
	}
	// back, but the on-demand re-read is throttled (used above): not a configuration error, not another host
	f.set(func() { f.pods[1].down = false })
	if _, err := b.Lookup(ctx, podQuery); err == nil || Classify(err) != ClassTransient {
		t.Fatalf("throttled re-read: %v", err)
	}
	b.ident.last = time.Now().Add(-identityRetry)
	res, err = b.Lookup(ctx, podQuery)
	if err != nil || !slices.Equal(res.Answered, allServices) {
		t.Fatalf("after the re-read: %v %v", res.Answered, err)
	}
	// down again at the next Check: what is known stays
	f.set(func() { f.pods[1].down = true })
	if _, err := b.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if b.ident.snapshot()["chi-x-0-1-0"].host != "chi-x-0-1" {
		t.Error("the mapping of a replica that is down was dropped")
	}
}

// A pod that is replaced under another hostName() takes over its entry.
func TestReplacedPodTakesOverItsEntry(t *testing.T) {
	f := newPodCH()
	b := checked(t, f)
	f.set(func() { f.pods[0].name = "new-pod" })
	res, err := b.Lookup(context.Background(), podQuery)
	if err != nil || !slices.Equal(res.Answered, allServices) {
		t.Fatalf("%v %v", res.Answered, err)
	}
	if _, old := b.ident.snapshot()["chi-x-0-0-0"]; old {
		t.Error("two hostName()s for one entry")
	}
}

func TestCheckRefusesAmbiguousIdentity(t *testing.T) {
	cases := []struct {
		name   string
		broken func(f *podCH)
		host   string // IdentityError.HostName
		names  []string
	}{
		{"no is_local entry", func(f *podCH) { f.pods[2].local = nil }, "chi-x-1-0-0", []string{"chi-x-1-0-0", "chi-x-1-0", "has no is_local entry"}},
		{"two is_local entries", func(f *podCH) { f.pods[0].local = []clusterEntry{f.pods[0].entry, f.pods[1].entry} }, "chi-x-0-0-0", []string{"chi-x-0-0-0", "chi-x-0-0, chi-x-0-1"}},
		{"two replicas, one entry", func(f *podCH) { f.pods[1].local = f.pods[0].local }, "chi-x-0-1-0", []string{"chi-x-0-0-0", "chi-x-0-1-0", "say they are chi-x-0-0"}},
		{"same hostName()", func(f *podCH) { f.pods[1].name, f.pods[1].local = f.pods[0].name, nil }, "chi-x-0-0-0", []string{"chi-x-0-0-0", "same hostName()", "chi-x-0-1"}},
		{"entry not in the list", func(f *podCH) { f.pods[3].local = []clusterEntry{{shard: 2, host: "elsewhere", port: 9440}} }, "chi-x-1-1-0", []string{"chi-x-1-1-0", "elsewhere", "chi-x-1-1"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newPodCH()
			c.broken(f)
			s := New(Config{ReportInterval: -1}, podBackend(t, f))
			defer s.Close()
			err := s.Start(context.Background())
			var ie *IdentityError
			if !errors.As(err, &ie) || ie.HostName != c.host {
				t.Fatalf("want an IdentityError for %s, got %v", c.host, err)
			}
			if Classify(err) != ClassConfig {
				t.Errorf("class %v", Classify(err))
			}
			for _, n := range c.names {
				if !strings.Contains(err.Error(), n) {
					t.Errorf("%q lacks %q", err, n)
				}
			}
		})
	}
}

// A hostName() nobody reports as itself: one re-read, then an IdentityError, from every translated query.
func TestUnknownHostNameAtRuntime(t *testing.T) {
	f := newPodCH()
	b := checked(t, f)
	f.set(func() { f.ghost = "stranger" })
	reads := f.count("is_local")
	for i := 0; i < 3; i++ {
		_, err := b.Lookup(context.Background(), podQuery)
		var ie *IdentityError
		if !errors.As(err, &ie) || ie.HostName != "stranger" || Classify(err) != ClassConfig {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	var ie *IdentityError
	if _, _, err := b.Detail(context.Background(), podQuery); !errors.As(err, &ie) {
		t.Errorf("Detail: %v", err)
	}
	if _, _, err := b.PartRows(context.Background(), 20261210, 3, 1, []string{"chi-x-0-0"}); !errors.As(err, &ie) {
		t.Errorf("PartRows: %v", err)
	}
	if n := f.count("is_local") - reads; n != 1 {
		t.Errorf("%d identity re-reads, want 1", n)
	}
}

// The periodic topology check makes the sink unready on an IdentityError, and ready again once the
// replicas can be told apart.
func TestRefreshTopologyReportsIdentityError(t *testing.T) {
	f := newPodCH()
	s := New(Config{ReportInterval: -1}, podBackend(t, f))
	defer s.Close()
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	local := f.pods[2].local
	f.set(func() { f.pods[2].local = nil })
	s.refreshTopology()
	if err := s.Healthy(); err == nil || !strings.Contains(err.Error(), "chi-x-1-0-0") {
		t.Fatalf("Healthy() = %v", err)
	}
	f.set(func() { f.pods[2].local = local })
	s.refreshTopology()
	if err := s.Healthy(); err != nil {
		t.Fatalf("still unready: %v", err)
	}
	other := "sink: shard count changed from 2 to 3: restart required"
	s.unhealthy.Store(&other)
	s.refreshTopology()
	if err := s.Healthy(); err == nil || err.Error() != other {
		t.Fatalf("another reason was cleared: %v", err)
	}
}

// A replica that was down during Check does not stay silent: the first answer carrying its hostName() maps
// it, and so does the next periodic Check.
func TestReplicaDownDuringCheckIsMappedWhenItAnswers(t *testing.T) {
	start := func(t *testing.T) (*podCH, *HTTPBackend, *Sink, *skipped) {
		f := newPodCH()
		f.pods[1].down = true
		b, m := podBackend(t, f), &skipped{}
		s := New(Config{ReportInterval: -1, Metrics: m}, b)
		t.Cleanup(s.Close)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, ok := b.ident.snapshot()["chi-x-0-1-0"]; ok {
			t.Fatal("the down replica is mapped")
		}
		return f, b, s, m
	}
	ctx := context.Background()
	items := []*item{{row: &Row{Partition: 3, Offset: 10, Time: 1765000000}}}
	ci := claimInfo{partition: 3, day: 20261210, shard: 0}

	t.Run("by a query result", func(t *testing.T) {
		f, b, s, m := start(t)
		out, err := s.lookup(ctx, ci, items)
		if err != nil || out.complete || !slices.Equal(m.replicas, []string{"chi-x-0-1"}) {
			t.Fatalf("while down: complete=%v skipped=%v err=%v", out.complete, m.replicas, err)
		}
		m.replicas = nil
		f.set(func() { f.pods[1].down = false })
		out, err = s.lookup(ctx, ci, items)
		if err != nil || !out.complete || len(m.replicas) != 0 {
			t.Fatalf("back: complete=%v skipped=%v err=%v", out.complete, m.replicas, err)
		}
		hits, answered, err := b.Detail(ctx, podQuery)
		if err != nil || !slices.Equal(answered, allServices) {
			t.Fatalf("Detail answered %v err %v", answered, err)
		}
		if !slices.ContainsFunc(hits, func(h PartHit) bool { return h.Replica == "chi-x-0-1" }) {
			t.Fatalf("no hit named chi-x-0-1: %+v", hits)
		}
	})
	t.Run("by the periodic check", func(t *testing.T) {
		f, b, s, _ := start(t)
		f.set(func() { f.pods[1].down = false })
		s.refreshTopology()
		if b.ident.snapshot()["chi-x-0-1-0"].host != "chi-x-0-1" {
			t.Fatal("not mapped by the refresh")
		}
	})
	t.Run("back but unplaceable", func(t *testing.T) {
		f, b, _, _ := start(t)
		f.set(func() { f.pods[1].down, f.pods[1].local = false, nil })
		_, err := b.Lookup(ctx, podQuery)
		var ie *IdentityError
		if !errors.As(err, &ie) || ie.HostName != "chi-x-0-1-0" || Classify(err) != ClassConfig {
			t.Fatalf("want an IdentityError for chi-x-0-1-0, got %v", err)
		}
	})
}

// A heal that gives up names the real cause: an unidentifiable replica is not a missing grant.
func TestHealDeniedDetail(t *testing.T) {
	ie := &IdentityError{HostName: "chi-x-1-1-0", Detail: "a query answered with hostName() chi-x-1-1-0, which no replica reports as its identity"}
	cases := []struct {
		cause     error
		want, not string
	}{
		{fmt.Errorf("wrapped: %w", ie), "no_log: read failed, replica unidentified: ", "grants"},
		{NewCHError(500, 497, "Code: 497. DB::Exception: ACCESS_DENIED"), "no_log: read failed, grants: ", "unidentified"},
		{errors.New("dial tcp: connection refused"), "no_log: read failed: ", "grants"},
	}
	for _, c := range cases {
		got := healDeniedDetail("system.part_log / system.query_log", c.cause)
		if !strings.Contains(got, c.want) || strings.Contains(got, c.not) {
			t.Errorf("cause %v: detail %q, want it to contain %q and not %q", c.cause, got, c.want, c.not)
		}
	}
}

// KeeperParts (a lookup's Keeper evidence): every part Keeper lists for the shard's replicas, down
// or not, covered only by Active parts of that shard on replicas that answer (the part, a merge, a
// mutation); another shard's identical name does not count.
func TestKeeperPartsCoverage(t *testing.T) {
	f := newPodCH()
	f.zkParts = map[int]map[string][]string{
		2: {"r0": {"20261210_1_1_0", "20261210_2_2_0"}, "r1": {"20261210_1_1_0", "20261210_3_3_0", "20261210_4_4_0", "20261209_9_9_0"}},
		1: {"r0": {"20261210_7_7_0"}},
	}
	f.active = map[string][]string{
		"chi-x-1-0-0": {"20261210_1_1_0"},
		"chi-x-1-1-0": {"20261210_2_3_1_5"}, // a merge (and mutation) of blocks 2..3
		"chi-x-0-0-0": {"20261210_4_4_0"},   // shard 1's block 4: not shard 2's
		"chi-x-1-0-1": {"20261210_7_7_0"},   // not a pod of the cluster
	}
	b := checked(t, f)
	view, ok, err := b.KeeperParts(context.Background(), 20261210, 1)
	if err != nil || !ok {
		t.Fatalf("ok %v err %v", ok, err)
	}
	parts := view.Parts
	// Keeper's replicas of the shard, each with the host that answered as it
	if got := fmt.Sprint(view.Replicas); got != "[{r0 chi-x-1-0} {r1 chi-x-1-1}]" {
		t.Fatalf("replicas %s", got)
	}
	got := map[string][]string{}
	for _, p := range parts {
		slices.Sort(p.CoveredOn)
		got[p.Name] = p.CoveredOn
	}
	want := map[string][]string{
		"20261210_1_1_0": {"chi-x-1-0"},
		"20261210_2_2_0": {"chi-x-1-1"},
		"20261210_3_3_0": {"chi-x-1-1"},
		"20261210_4_4_0": nil, // committed, Active on no replica of the shard
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
	// who lists each part (the hold's ERROR names them): one entry per part, every replica listing it
	listed := map[string][]string{}
	for _, p := range parts {
		slices.Sort(p.ListedBy)
		listed[p.Name] = p.ListedBy
	}
	wantListed := map[string][]string{
		"20261210_1_1_0": {"r0", "r1"}, "20261210_2_2_0": {"r0"}, "20261210_3_3_0": {"r1"}, "20261210_4_4_0": {"r1"},
	}
	if fmt.Sprint(listed) != fmt.Sprint(wantListed) || len(parts) != 4 {
		t.Fatalf("listed by %v (%d parts)\nwant %v", listed, len(parts), wantListed)
	}
	// the replica holding the merge goes down: blocks 2..3 are covered nowhere that answers
	f.set(func() { f.pods[3].down = true })
	view, ok, err = b.KeeperParts(context.Background(), 20261210, 1)
	if err != nil || !ok {
		t.Fatalf("ok %v err %v", ok, err)
	}
	parts = view.Parts
	if got := fmt.Sprint(view.Replicas); got != "[{r0 chi-x-1-0} {r1 }]" { // down: Keeper knows it, no host answered
		t.Fatalf("replicas with r1 down %s", got)
	}
	for _, p := range parts {
		if (p.Name == "20261210_2_2_0" || p.Name == "20261210_3_3_0") && len(p.CoveredOn) > 0 {
			t.Errorf("%s covered on %v by a down replica", p.Name, p.CoveredOn)
		}
	}
	// no replica of the shard answers: no Keeper path, no evidence
	f.set(func() { f.pods[2].down = true })
	if _, ok, err = b.KeeperParts(context.Background(), 20261210, 1); err != nil || ok {
		t.Fatalf("no replica of the shard: ok %v err %v (want no evidence)", ok, err)
	}
}
