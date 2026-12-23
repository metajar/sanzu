package sink

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// HTTPConfig configures the ClickHouse HTTP client.
type HTTPConfig struct {
	URLs       []string // tried in order, starting at the last one that worked
	User       string
	Password   string
	TLS        *tls.Config // nil: system roots
	Database   string
	Table      string // Distributed table INSERTs go to
	LocalTable string
	Cluster    string // name, or a macro such as "{cluster}"

	LookupTimeout time.Duration // 10 s
	InsertTimeout time.Duration // 30 s
	// MinDedupWindow is the replicated_deduplication_window the start-up check demands on LocalTable.
	MinDedupWindow int // 250000 (migration 0216)
	// MinDedupSeconds is the replicated_deduplication_window_seconds demanded on LocalTable: the heal
	// of a stored part re-sends its INSERT within IdenticalRetryTimeout, so the block must outlive it
	// (the adapter sets twice that). 0: not checked.
	MinDedupSeconds int
	// RollupTables are the local rollup tables the materialized views of LocalTable push to: an INSERT whose
	// query id has a NewPart in every one of them was pushed completely (nothing to heal). Empty: never known.
	RollupTables []string
	// SkipChecks disables the start-up checks beyond reading the topology (tests).
	SkipChecks bool
}

// HTTPBackend implements Backend over ClickHouse's HTTP interface.
type HTTPBackend struct {
	cfg     HTTPConfig
	client  *http.Client
	cur     atomic.Int32
	cluster atomic.Pointer[string] // resolved cluster name
	// replicas of each shard (system.clusters host_name) as Check or the last refresh of the same layout read them
	// (nil: not read)
	replicas atomic.Pointer[[][]string]
	// layout (layoutOf) of the last Check that succeeded: the claims are cut by it. While the cluster shows another
	// one, replicas stays and the identity map numbers the shards as before (placeHost).
	layout   atomic.Pointer[[]int]
	ident    identityState // hostName() <-> system.clusters host_name (identity.go)
	window   atomic.Int64  // replicated_deduplication_window of LocalTable as Check or the last refresh read it (0: unknown)
	tmu      sync.Mutex
	targets  []string // tables the materialized views on LocalTable write to (nil: not read yet; dedupTables)
	smu      sync.Mutex
	unlogged map[string]time.Time // recent INSERT attempts, by query id: from when on their log entries are flushed
}

// logFlushed: how long after an INSERT ended its system.part_log and system.query_log entries are certain to be
// readable. The servers flush every 7.5 s (flush_interval_milliseconds, set in clickhouse/config and the Helm
// chart; no system table shows it).
const logFlushed = 30 * time.Second

// attemptEnded notes when an INSERT attempt's log entries will have been flushed. This process's monotonic clock
// measures it, so no clock is compared with a server's. An attempt whose outcome is unknown may still be running
// on the server, until max_execution_time at the latest.
func (b *HTTPBackend) attemptEnded(queryID string, err error) {
	if queryID == "" {
		return
	}
	now := time.Now()
	at := now.Add(logFlushed)
	if err != nil {
		at = at.Add(b.cfg.InsertTimeout)
	}
	b.smu.Lock()
	defer b.smu.Unlock()
	if b.unlogged == nil {
		b.unlogged = map[string]time.Time{}
	}
	for q, t := range b.unlogged {
		if !now.Before(t) {
			delete(b.unlogged, q)
		}
	}
	b.unlogged[queryID] = at
}

// mayBeUnlogged: the attempt ended too recently for its absence from the logs to say anything. An attempt that is
// not in the map ended long ago.
func (b *HTTPBackend) mayBeUnlogged(queryID string, now time.Time) bool {
	b.smu.Lock()
	defer b.smu.Unlock()
	t, ok := b.unlogged[queryID]
	return ok && now.Before(t)
}

// NewHTTPBackend builds the backend; nothing is contacted until Check.
func NewHTTPBackend(cfg HTTPConfig) (*HTTPBackend, error) {
	if len(cfg.URLs) == 0 {
		return nil, errors.New("sink: no ClickHouse URL")
	}
	for i, u := range cfg.URLs {
		cfg.URLs[i] = strings.TrimRight(strings.TrimSpace(u), "/")
	}
	if cfg.LookupTimeout <= 0 {
		cfg.LookupTimeout = 10 * time.Second
	}
	if cfg.InsertTimeout <= 0 {
		cfg.InsertTimeout = 30 * time.Second
	}
	if cfg.MinDedupWindow <= 0 {
		cfg.MinDedupWindow = 250000
	}
	tr := &http.Transport{
		DialContext:         newDialer(30 * time.Second).DialContext,
		TLSClientConfig:     cfg.TLS,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     60 * time.Second,
		ForceAttemptHTTP2:   false,
	}
	return &HTTPBackend{cfg: cfg, client: &http.Client{Transport: tr}}, nil
}

// SplitURLs splits a comma separated URL list (the env var form).
func SplitURLs(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (b *HTTPBackend) tbl(name string) string { return b.cfg.Database + "." + name }

type chResponse struct {
	body    []byte
	summary struct{ ReadRows int64 }
}

// do sends one request, failing over to the next URL on transport errors only
// (never on an answer from ClickHouse: a data error must not be retried elsewhere).
func (b *HTTPBackend) do(ctx context.Context, params url.Values, body []byte, timeout time.Duration) (*chResponse, error) {
	n := len(b.cfg.URLs)
	start := int(b.cur.Load())
	var lastErr error
	for i := 0; i < n; i++ {
		idx := (start + i) % n
		resp, err := b.once(ctx, b.cfg.URLs[idx], params, body, timeout)
		if err == nil {
			b.cur.Store(int32(idx))
			return resp, nil
		}
		var ce *CHError
		if errors.As(err, &ce) || ctx.Err() != nil {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}

func (b *HTTPBackend) once(ctx context.Context, base string, params url.Values, body []byte, timeout time.Duration) (*chResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/?"+params.Encode(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-ClickHouse-User", b.cfg.User)
	if b.cfg.Password != "" {
		req.Header.Set("X-ClickHouse-Key", b.cfg.Password)
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		code, _ := strconv.Atoi(resp.Header.Get("X-ClickHouse-Exception-Code"))
		text := string(data)
		if len(text) > 2000 {
			text = text[:2000]
		}
		return nil, NewCHError(resp.StatusCode, code, text)
	}
	out := &chResponse{body: data}
	var sum struct {
		ReadRows string `json:"read_rows"`
	}
	if h := resp.Header.Get("X-ClickHouse-Summary"); h != "" && json.Unmarshal([]byte(h), &sum) == nil {
		out.summary.ReadRows, _ = strconv.ParseInt(sum.ReadRows, 10, 64)
	}
	return out, nil
}

func secs(d time.Duration) string {
	s := int(d / time.Second)
	if s < 1 {
		s = 1
	}
	return strconv.Itoa(s)
}

// lookupSettings are pinned on every lookup (3.4).
func (b *HTTPBackend) lookupParams(query string) url.Values {
	v := url.Values{}
	v.Set("use_query_cache", "0")
	v.Set("use_query_condition_cache", "0")
	v.Set("skip_unavailable_shards", "1")
	v.Set("connect_timeout_with_failover_ms", "300")
	v.Set("connect_timeout_with_failover_secure_ms", "300")
	v.Set("connections_with_failover_max_tries", "1")
	v.Set("max_execution_time", secs(b.cfg.LookupTimeout))
	v.Set("receive_timeout", secs(b.cfg.LookupTimeout))
	v.Set("log_queries_min_query_duration_ms", "1000")
	v.Set("max_result_rows", "0")
	v.Set("enable_parallel_replicas", "0")
	// offsets and units are two branches of one UNION ALL: with two snapshots a unit committed in between
	// would be counted while its rows are not seen, and the claim would store them again
	v.Set("enable_shared_storage_snapshot_in_query", "1")
	// a claim of 50000 offsets is a ~400 KB array literal; the default max_query_size is 256 KiB
	v.Set("max_query_size", "16777216")
	v.Set("max_ast_elements", "10000000")
	v.Set("max_expanded_ast_elements", "10000000")
	return v
}

func (b *HTTPBackend) selectJSON(ctx context.Context, sql string, params url.Values, timeout time.Duration) ([]map[string]json.RawMessage, *chResponse, error) {
	resp, err := b.do(ctx, params, []byte(sql+" FORMAT JSONEachRow"), timeout)
	if err != nil {
		return nil, nil, err
	}
	var rows []map[string]json.RawMessage
	for _, line := range bytes.Split(resp.body, []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(line, &m); err != nil {
			return nil, nil, fmt.Errorf("sink: unreadable ClickHouse answer %q: %w", truncate(string(line), 200), err)
		}
		rows = append(rows, m)
	}
	return rows, resp, nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func jstr(m map[string]json.RawMessage, k string) string {
	var s string
	if json.Unmarshal(m[k], &s) != nil {
		return strings.Trim(string(m[k]), `"`)
	}
	return s
}

func jint(m map[string]json.RawMessage, k string) int64 {
	var n int64
	if json.Unmarshal(m[k], &n) == nil {
		return n
	}
	n, _ = strconv.ParseInt(strings.Trim(string(m[k]), `"`), 10, 64)
	return n
}

// juint: a UInt64, which may be over the int64 range (sanzu_unit of a generation raised after 2038).
func juint(m map[string]json.RawMessage, k string) uint64 {
	n, _ := strconv.ParseUint(strings.Trim(string(m[k]), `"`), 10, 64)
	return n
}

func sqlStr(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

func (b *HTTPBackend) clusterName(ctx context.Context) (string, error) {
	if p := b.cluster.Load(); p != nil {
		return *p, nil
	}
	name := b.cfg.Cluster
	if strings.HasPrefix(name, "{") && strings.HasSuffix(name, "}") {
		rows, _, err := b.selectJSON(ctx, "SELECT getMacro("+sqlStr(name[1:len(name)-1])+") AS c", url.Values{}, b.cfg.LookupTimeout)
		if err != nil {
			return "", err
		}
		if len(rows) != 1 {
			return "", fmt.Errorf("sink: macro %s is not defined", name)
		}
		name = jstr(rows[0], "c")
	}
	b.cluster.Store(&name)
	return name, nil
}

var windowRE = regexp.MustCompile(`replicated_deduplication_window\s*=\s*(\d+)`)
var windowSecRE = regexp.MustCompile(`replicated_deduplication_window_seconds\s*=\s*(\d+)`)

// Topology reads what can change while the sink runs (TopologyBackend): the cluster's shards and replicas,
// which replica answers under which hostName(), and the deduplication window settings the guards compute with.
// No grant check, no read of Keeper or of the deduplication records: it runs every TopologyRefresh.
func (b *HTTPBackend) Topology(ctx context.Context) (Topology, error) {
	topo, err := b.readTopology(ctx)
	if err != nil || b.cfg.SkipChecks {
		return topo, err
	}
	topo.DedupWindowSeconds, topo.RawTTL, topo.RawTTLRead = b.refreshWindows(ctx)
	return topo, nil
}

// refreshWindows re-reads LocalTable's deduplication window settings (an operator may change them on a running
// deployment) and its DELETE TTL: the count window is stored, the seconds (0: unknown) and the TTL are returned
// (ttlOK: it could be read). A failed read, or a missing optional grant, keeps what the start-up check read: it must
// not cost the replicas just read.
func (b *HTTPBackend) refreshWindows(ctx context.Context) (seconds int, ttl time.Duration, ttlOK bool) {
	rows, _, err := b.selectJSON(ctx, "SELECT engine_full AS e, "+
		"(SELECT value FROM system.merge_tree_settings WHERE name = 'replicated_deduplication_window') AS dw, "+
		"(SELECT value FROM system.merge_tree_settings WHERE name = 'replicated_deduplication_window_seconds') AS ds "+
		"FROM system.tables WHERE database = "+sqlStr(b.cfg.Database)+" AND name = "+sqlStr(b.cfg.LocalTable), url.Values{}, b.cfg.LookupTimeout)
	if err != nil || len(rows) != 1 {
		return 0, 0, false
	}
	value := func(re *regexp.Regexp, dflt string) int64 {
		if m := re.FindStringSubmatch(jstr(rows[0], "e")); m != nil {
			n, _ := strconv.ParseInt(m[1], 10, 64)
			return n
		}
		return jint(rows[0], dflt)
	}
	if w := value(windowRE, "dw"); w > 0 {
		b.window.Store(w)
	}
	ttl, ttlOK = engineTTL(jstr(rows[0], "e"))
	return int(value(windowSecRE, "ds")), ttl, ttlOK
}

// readTopology reads the cluster definition and the replicas' identities.
func (b *HTTPBackend) readTopology(ctx context.Context) (Topology, error) {
	var topo Topology
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return topo, err
	}
	entries, weights, err := b.readCluster(ctx, cluster)
	if err != nil {
		return topo, err
	}
	topo = topologyOf(entries, weights)
	// also with SkipChecks: no query that reports hostName() can be read without it
	b.ident.resolveMu.Lock()
	err = b.loadIdentity(ctx, cluster, entries, b.otherLayout(topo))
	b.ident.resolveMu.Unlock()
	if err != nil {
		return topo, err
	}
	if !b.otherLayout(topo) {
		b.replicas.Store(&topo.Replicas)
	}
	return topo, nil
}

func topologyOf(entries []clusterEntry, weights []int) (topo Topology) {
	for i, e := range entries {
		sh := e.shard
		for len(topo.Replicas) < sh {
			topo.Replicas = append(topo.Replicas, nil)
		}
		topo.Replicas[sh-1] = append(topo.Replicas[sh-1], e.host)
		for len(topo.Weights) < sh {
			topo.Weights = append(topo.Weights, 1)
		}
		if w := weights[i]; w > 0 {
			topo.Weights[sh-1] = w
		}
	}
	topo.Shards = len(topo.Replicas)
	return topo
}

// otherLayout: the cluster has another shard layout than the one Check returned.
func (b *HTTPBackend) otherLayout(t Topology) bool {
	l := b.layout.Load()
	return l != nil && !slices.Equal(*l, layoutOf(t))
}

// placeHost: the shard number of a host while the cluster has another layout: the one it had, or -1 (none) for a host
// that was not in the cluster. So no new host answers for a shard of the claims under way.
func (b *HTTPBackend) placeHost(host string) int {
	if reps := b.replicas.Load(); reps != nil {
		for i, shard := range *reps {
			if slices.Contains(shard, host) {
				return i + 1
			}
		}
	}
	return -1
}

// Check runs the start-up checks (3.3-3.6) and returns the topology. Start-up only: the periodic refresh
// reads Topology. The claims are cut by the layout it returns.
func (b *HTTPBackend) Check(ctx context.Context) (Topology, error) {
	old, reps := b.layout.Swap(nil), b.replicas.Load()
	topo, err := b.check(ctx)
	if err != nil {
		if old != nil { // a Check that fails changes nothing
			b.layout.Store(old)
			b.replicas.Store(reps)
		}
		return topo, err
	}
	l := slices.Clone(layoutOf(topo))
	b.layout.Store(&l)
	return topo, nil
}

func (b *HTTPBackend) check(ctx context.Context) (Topology, error) {
	topo, err := b.readTopology(ctx)
	if err != nil {
		return topo, err
	}
	tz, _, err := b.selectJSON(ctx, "SELECT timezone() AS tz", url.Values{}, b.cfg.LookupTimeout)
	if err != nil || len(tz) != 1 {
		return topo, fmt.Errorf("sink: reading the server time zone: %v", err)
	}
	topo.Timezone = jstr(tz[0], "tz")
	if b.cfg.SkipChecks {
		return topo, nil
	}
	// Checks that read settings or the schema: a user without those grants (ACCESS_DENIED) only gets a
	// warning, so that a missing optional grant cannot keep the output from ever connecting.
	denied := func(what string, err error) bool {
		var ce *CHError
		if errors.As(err, &ce) && ce.Code == 497 {
			topo.Warnings = append(topo.Warnings, fmt.Sprintf("%s not checked: %v", what, err))
			return true
		}
		return false
	}
	if err := b.checkInsertSettings(ctx); err != nil {
		return topo, err
	}
	if err := b.checkUnitSchema(ctx, &topo, denied); err != nil {
		return topo, err
	}
	if warn, err := b.checkLogs(ctx); err != nil && !denied("system.query_log and system.part_log", err) {
		return topo, err
	} else if warn != "" {
		topo.Warnings = append(topo.Warnings, warn)
	}
	if warn, err := b.checkReplication(ctx); err != nil && !denied("internal_replication", err) {
		return topo, err
	} else if warn != "" {
		topo.Warnings = append(topo.Warnings, warn)
	}
	// the lookup as the configured user (grants: READ ON REMOTE, SELECT on the tables)
	if _, err := b.Lookup(ctx, LookupQuery{Partition: 0, Day: 19700101, Offsets: nil}); err != nil {
		return topo, fmt.Errorf("sink: the lookup query fails for user %s (it reads %s and %s: migrations 0215 and 0217): %w", b.cfg.User, b.tbl(b.cfg.LocalTable), b.tbl(GenerationTable), err)
	}
	if _, _, err := b.Detail(ctx, LookupQuery{Partition: 0, Day: 19700101, Offsets: []int64{0}, Times: []int64{0}}); err != nil {
		return topo, fmt.Errorf("sink: the detail query fails for user %s: %w", b.cfg.User, err)
	}
	if _, err := b.FetchesPending(ctx, 19700101, 0); err != nil {
		return topo, fmt.Errorf("sink: reading system.replication_queue as %s: %w", b.cfg.User, err)
	}
	// Keeper's list of committed parts: it tells a unit that is gone from one no replica shows yet, and it
	// alone lets claims go on while a replica is down
	if _, _, err := b.KeeperParts(ctx, 19700101, 0); err != nil {
		return topo, fmt.Errorf("sink: reading Keeper's parts (system.replicas, system.zookeeper, system.parts) as %s: %w", b.cfg.User, err)
	}
	// the insert outcome (system.part_log column error, query_log initial_query_id): a claim two of whose
	// INSERTs stored none of its rows holds until the logs say whether they created a part
	if _, _, err := b.InsertCreated(ctx, 19700101, 0, []string{"sanzu-sink-check"}); err != nil {
		return topo, fmt.Errorf("sink: reading insert outcomes (system.part_log column error, system.query_log) as %s: %w; "+
			"grant SELECT(error) ON system.part_log (clickhouse/config/server/users.d/sanzu-users.xml)", b.cfg.User, err)
	}
	// the units that INSERTs used (history.go), the exact query: a missing grant would hold every claim at its
	// first read. The time range is empty: a replica that does not answer is no grant problem.
	grantHint := "grant SELECT(query_id, initial_query_id, type, event_date, event_time, Settings) ON system.query_log, " +
		"SELECT ON system.replicas and system.zookeeper (clickhouse/config/server/users.d/sanzu-users.xml)"
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return topo, err
	}
	now := time.Now()
	if _, _, err := b.selectJSON(ctx, finishedUnitsSQL(cluster, FinishedQuery{Topic: "sanzu-sink-check", Shards: 1, Since: now, Until: now}),
		b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second); err != nil {
		return topo, fmt.Errorf("sink: reading the units that INSERTs used (system.query_log) fails as %s: %w; %s", b.cfg.User, err, grantHint)
	}
	if err := b.checkDedupRecords(ctx); err != nil {
		var ce *CHError
		if errors.As(err, &ce) {
			return topo, fmt.Errorf("sink: the span guard's read of the deduplication records (system.replicas, system.zookeeper) fails as %s: %w; %s", b.cfg.User, err, grantHint)
		}
	}
	// replicated_deduplication_window on the local table
	w, _, err := b.selectJSON(ctx, "SELECT engine_full FROM system.tables WHERE database = "+sqlStr(b.cfg.Database)+" AND name = "+sqlStr(b.cfg.LocalTable), url.Values{}, b.cfg.LookupTimeout)
	if err != nil && !denied("replicated_deduplication_window", err) || err == nil && len(w) != 1 {
		return topo, fmt.Errorf("sink: reading %s: %v", b.tbl(b.cfg.LocalTable), err)
	}
	if err == nil {
		window := int64(-1)
		if m := windowRE.FindStringSubmatch(jstr(w[0], "engine_full")); m != nil {
			window, _ = strconv.ParseInt(m[1], 10, 64)
		} else {
			d, _, err := b.selectJSON(ctx, "SELECT value FROM system.merge_tree_settings WHERE name = 'replicated_deduplication_window'", url.Values{}, b.cfg.LookupTimeout)
			if err != nil && !denied("replicated_deduplication_window", err) || err == nil && len(d) != 1 {
				return topo, fmt.Errorf("sink: reading the default replicated_deduplication_window: %v", err)
			}
			if err == nil {
				window = jint(d[0], "value")
			}
		}
		if window > 0 {
			b.window.Store(window)
		}
		if window >= 0 && window < int64(b.cfg.MinDedupWindow) {
			return topo, fmt.Errorf("sink: replicated_deduplication_window of %s is %d, need >= %d (migration 0216)", b.tbl(b.cfg.LocalTable), window, b.cfg.MinDedupWindow)
		}
	}
	// the dedup window in seconds (the heal re-sends an INSERT up to IdenticalRetryTimeout after it)
	if b.cfg.MinDedupSeconds > 0 && err == nil {
		sec := int64(-1)
		if m := windowSecRE.FindStringSubmatch(jstr(w[0], "engine_full")); m != nil {
			sec, _ = strconv.ParseInt(m[1], 10, 64)
		} else {
			d, _, derr := b.selectJSON(ctx, "SELECT value FROM system.merge_tree_settings WHERE name = 'replicated_deduplication_window_seconds'", url.Values{}, b.cfg.LookupTimeout)
			if derr != nil && !denied("replicated_deduplication_window_seconds", derr) || derr == nil && len(d) != 1 {
				return topo, fmt.Errorf("sink: reading the default replicated_deduplication_window_seconds: %v", derr)
			}
			if derr == nil {
				sec = jint(d[0], "value")
			}
		}
		topo.DedupWindowSeconds = int(sec)
		if sec >= 0 && sec < int64(b.cfg.MinDedupSeconds) {
			return topo, fmt.Errorf("sink: replicated_deduplication_window_seconds of %s is %d, need >= %d (twice the identical retry timeout): a block must outlive the identical retry and the heal", b.tbl(b.cfg.LocalTable), sec, b.cfg.MinDedupSeconds)
		}
	}
	// raw and every rollup, on every replica, evict deduplication records by the same two settings
	if msg, err := b.checkWindowsEqual(ctx, denied, topo); err != nil {
		return topo, err
	} else if msg != "" {
		topo.Warnings = append(topo.Warnings, msg)
	}
	return topo, nil
}

// checkDedupRecords reads the columns the guards read (DedupEdges, DedupStats) from the paths they read them
// from, but of raw's deduplication_hashes node itself: one node, whatever the number of records under it
// (listing them costs seconds and Keeper memory at a full window).
func (b *HTTPBackend) checkDedupRecords(ctx context.Context) error {
	_, zk, err := b.dedupPaths(ctx, 0)
	if err != nil {
		return err
	}
	_, _, err = b.selectJSON(ctx, "SELECT path, ctime, numChildren, cversion FROM system.zookeeper WHERE path = "+sqlStr(zk[b.cfg.LocalTable])+
		" AND name = 'deduplication_hashes'", b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	return err
}

// checkWindowsEqual: replicated_deduplication_window and replicated_deduplication_window_seconds are equal on
// LocalTable and every table a materialized view on it writes to (dedupTables), on every replica that answers (migration 0216). The sink assumes
// raw and every rollup hold the same deduplication records (design 3.3): a block raw deduplicates must be
// deduplicated by each rollup, and a token raw has no record of must be new to each rollup. Each table evicts
// by its own settings, so unequal settings break it at the window's edge (a rollup counts a claim twice, or
// drops it), silently. A value not in the table definition is the replica's merge_tree_settings default.
// Returns a warning (not an error) when the grants to read it are missing or a replica did not answer.
func (b *HTTPBackend) checkWindowsEqual(ctx context.Context, denied func(string, error) bool, topo Topology) (string, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return "", err
	}
	tables := b.dedupTables(ctx)
	var tl []string
	for _, t := range tables {
		tl = append(tl, sqlStr(t))
	}
	params := b.lookupParams("")
	rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT h, t, e, dw, ds FROM clusterAllReplicas(%s, view(SELECT hostName() AS h, `+
		`name AS t, engine_full AS e, (SELECT value FROM system.merge_tree_settings WHERE name = 'replicated_deduplication_window') AS dw, `+
		`(SELECT value FROM system.merge_tree_settings WHERE name = 'replicated_deduplication_window_seconds') AS ds `+
		`FROM system.tables WHERE database = %s AND name IN (%s)))`, sqlStr(cluster), sqlStr(b.cfg.Database), strings.Join(tl, ",")),
		params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		if denied("the deduplication windows of the rollups", err) {
			return "", nil
		}
		return "", fmt.Errorf("sink: reading the deduplication windows of %s: %w", strings.Join(tables, ", "), err)
	}
	type win struct{ n, sec string }
	got := map[string]map[string]win{} // host -> table -> settings
	for _, r := range rows {
		e := jstr(r, "e")
		w := win{jstr(r, "dw"), jstr(r, "ds")}
		if m := windowRE.FindStringSubmatch(e); m != nil {
			w.n = m[1]
		}
		if m := windowSecRE.FindStringSubmatch(e); m != nil {
			w.sec = m[1]
		}
		h := jstr(r, "h")
		if got[h] == nil {
			got[h] = map[string]win{}
		}
		got[h][jstr(r, "t")] = w
	}
	var ref *win
	var refAt string
	var hosts []string
	for h := range got {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	for _, h := range hosts {
		for _, t := range tables {
			w, ok := got[h][t]
			if !ok {
				return "", fmt.Errorf("sink: %s.%s does not exist on %s: the deduplication windows of raw and its rollups cannot be compared (rollup_tables)", b.cfg.Database, t, h)
			}
			if ref == nil {
				ref, refAt = &w, h+" "+t
				continue
			}
			if w != *ref {
				return "", fmt.Errorf("sink: deduplication windows differ: %s has replicated_deduplication_window = %s, replicated_deduplication_window_seconds = %s; %s has %s, %s. Raw and every rollup must evict the same records (migration 0216): a rollup would count a claim twice or drop it at the window's edge",
					refAt, ref.n, ref.sec, h+" "+t, w.n, w.sec)
			}
		}
	}
	if len(hosts) == 0 {
		return "", fmt.Errorf("sink: no replica reported %s: the deduplication windows cannot be compared", strings.Join(tables, ", "))
	}
	all := 0
	for _, r := range topo.Replicas {
		all += len(r)
	}
	if len(hosts) < all {
		return fmt.Sprintf("deduplication windows compared on %d of %d replicas (%s answered): the others are not checked", len(hosts), all, strings.Join(hosts, ", ")), nil
	}
	return "", nil
}

// checkUnitSchema: the column sanzu_unit, UInt64, on the Distributed and the local table and the projection
// prov_units on the local table (migrations 0203 / 0215). Without them every INSERT would fail (Unknown
// field) or every lookup would read the whole day. A UInt32 column cannot hold the generation: ClickHouse
// would store the value cut to its low half, so units of different generations would look the same.
func (b *HTTPBackend) checkUnitSchema(ctx context.Context, topo *Topology, denied func(string, error) bool) error {
	rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT table, type FROM system.columns WHERE database = %s AND table IN (%s, %s) AND name = 'sanzu_unit'`,
		sqlStr(b.cfg.Database), sqlStr(b.cfg.Table), sqlStr(b.cfg.LocalTable)), url.Values{}, b.cfg.LookupTimeout)
	if err != nil && !denied("column sanzu_unit", err) {
		return fmt.Errorf("sink: reading the columns of %s: %w", b.cfg.Database, err)
	}
	if err == nil {
		have := map[string]bool{}
		for _, r := range rows {
			have[jstr(r, "table")] = true
			if typ := jstr(r, "type"); typ != "UInt64" {
				return fmt.Errorf("sink: %s.sanzu_unit is %s, need UInt64: this stack ran an unreleased form of migration 0203 or 0215; rebuild it (ADD COLUMN IF NOT EXISTS does not change an existing column)", b.tbl(jstr(r, "table")), typ)
			}
		}
		for _, t := range []string{b.cfg.Table, b.cfg.LocalTable} {
			if !have[t] {
				return fmt.Errorf("sink: %s has no column sanzu_unit: run migration 0215 (clickhouse/migrations/0215_sanzu_unit.sql) before starting the exactly-once output", b.tbl(t))
			}
		}
	}
	ddl, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT create_table_query AS q FROM system.tables WHERE database = %s AND name = %s`,
		sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable)), url.Values{}, b.cfg.LookupTimeout)
	if err != nil && denied("projection "+UnitProjection, err) {
		return nil
	}
	if err != nil || len(ddl) != 1 {
		return fmt.Errorf("sink: reading the definition of %s: %v", b.tbl(b.cfg.LocalTable), err)
	}
	if !strings.Contains(jstr(ddl[0], "q"), "PROJECTION "+UnitProjection+" ") {
		return fmt.Errorf("sink: %s has no projection %s: run migration 0215 (clickhouse/migrations/0215_sanzu_unit.sql) before starting the exactly-once output", b.tbl(b.cfg.LocalTable), UnitProjection)
	}
	ttl, ok := parseDeleteTTL(jstr(ddl[0], "q"))
	if !ok {
		topo.Warnings = append(topo.Warnings, fmt.Sprintf("the TTL of %s has a rule the sink cannot read: rows older than it may be sent, and their claims can hold", b.tbl(b.cfg.LocalTable)))
	}
	topo.RawTTL = ttl
	return nil
}

// Insert sends the claim as one JSONEachRow INSERT.
func (b *HTTPBackend) Insert(ctx context.Context, req InsertRequest) error {
	var buf bytes.Buffer
	for _, r := range req.Rows {
		buf.Write(withUnit(bytes.TrimRight(r.Body, "\n"), sanzuUnit(req.Gen, req.Unit)))
		buf.WriteByte('\n')
	}
	v := url.Values{}
	v.Set("query", "INSERT INTO "+b.tbl(b.cfg.Table)+" FORMAT JSONEachRow")
	if req.Token != "" {
		v.Set("insert_deduplication_token", req.Token)
	}
	if req.QueryID != "" {
		v.Set("query_id", req.QueryID)
	}
	if req.Shard >= 0 {
		// also with one shard: a cluster that has just grown would split the INSERT over its shards until the sink knows
		v.Set("insert_shard_id", strconv.Itoa(req.Shard+1))
	}
	v.Set("max_execution_time", secs(b.cfg.InsertTimeout))
	setInsertSettings(v)
	_, err := b.do(ctx, v, buf.Bytes(), b.cfg.InsertTimeout+5*time.Second)
	b.attemptEnded(req.QueryID, err)
	return err
}

// insertBlockSettings make every INSERT one block, so that its deduplication id is the token's alone.
// ClickHouse 26.8 parses a body larger than min_chunk_bytes_for_parallel_parsing (10 MiB) in several
// chunks and then derives the INSERT's deduplication id per chunk: two INSERTs with the same
// insert_deduplication_token but different rows (two writers racing for one claim position, design 3.3)
// were both stored when one of them was over 10 MiB (measured: 1,000 rows stored twice in
// rebalance-leave-graceful). Identical re-sends were not affected (same content, same chunks). A claim
// holds at most max_rows (50,000) rows, far below max_insert_block_size; the bytes limit is off.
// async_insert (on by default in 26.8) would put concurrent INSERTs into one block, and part_log would no longer
// name our query (InsertCreated). The shipped profile of sanzu_ingest turns it off; a stack without it must not differ.
var insertBlockSettings = map[string]string{
	"async_insert":                  "0",
	"input_format_parallel_parsing": "0",
	"max_insert_block_size":         "1048576",
	"max_insert_block_size_bytes":   "0",
}

// sanzuUnit is the stored value: the generation above, the unit within it (index + 1) below. Unit 0 (a row
// without a unit) is 0 in every generation.
func sanzuUnit(gen, unit uint32) uint64 {
	if unit == 0 {
		return 0
	}
	return uint64(gen)<<32 | uint64(unit)
}

// splitUnit is the inverse of sanzuUnit.
func splitUnit(v uint64) (gen, unit uint32) { return uint32(v >> 32), uint32(v) }

// withUnit appends "sanzu_unit":unit to a JSON object line (unit 0: the line as it is). A line that is
// not an object is left alone: ClickHouse rejects it as a data error.
func withUnit(line []byte, unit uint64) []byte {
	if unit == 0 {
		return line
	}
	t := bytes.TrimRight(line, " \t\r")
	if len(t) < 2 || t[len(t)-1] != '}' {
		return line
	}
	head := bytes.TrimRight(t[:len(t)-1], " \t\r\n")
	out := make([]byte, 0, len(t)+24)
	out = append(out, head...)
	if len(head) > 0 && head[len(head)-1] != '{' {
		out = append(out, ',')
	}
	out = append(out, `"sanzu_unit":`...)
	out = strconv.AppendUint(out, unit, 10)
	return append(out, '}')
}

func offsetsList(offs []int64) string {
	var sb strings.Builder
	for i, o := range offs {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(strconv.FormatInt(o, 10))
	}
	return sb.String()
}

// UnitProjection is the aggregate projection of flows_local the lookup reads (migrations 0203, 0215): per
// (day, partition, offset / 1024, sanzu_unit) the bitmap of stored Kafka offsets.
const UnitProjection = "prov_units"

// GenerationTable holds the generations the operator raised (migration 0217), the same rows on every replica
// of every shard.
const GenerationTable = "sink_generation"

// Lookup returns which offsets are stored, the cell's units per replica and part, and which replicas
// answered and which generation each of them shows, from one query: the projection prov_units (migration 0215) answers it from projection rows
// (one per part, unit and 1024 offsets; parts without it answer slower). The bitmap is read for the
// offsets' buckets, the units for the whole cell (day, partition). A unit range without holes comes
// back as min and max, otherwise as a list. Each replica returns at least one row, so a missing
// replica did not answer. The generation is read in the same query: no second round trip per claim, and
// units and generation are one view.
func (b *HTTPBackend) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return LookupResult{}, err
	}
	lo, hi := int64(0), int64(0)
	if len(q.Offsets) > 0 {
		lo, hi = q.Offsets[0], q.Offsets[len(q.Offsets)-1]
	}
	// Two branches over the prov_units projection. Hits: the claim's buckets only (WHERE on the bucket, as before
	// unit tokens), bitmap states read for those buckets alone. Units: the whole cell, per generation, but grouped by key columns only, so no bitmap state is read; the empty state is added outside the
	// projection query. Plus one row per replica from sink_generation (an aggregate: also from an empty table).
	tbl := b.tbl(b.cfg.LocalTable)
	sql := fmt.Sprintf(`SELECT h, part, gen, max(g) AS rgen, toUnixTimestamp(max(uf)) AS usable, toUnixTimestamp(max(t)) AS tnow, minIf(u, u > 0) AS umin, maxIf(u, u > 0) AS umax, uniqExactIf(u, u > 0) AS un, `+
		`if(un = 0 OR un = umax - umin + 1, [], groupUniqArrayIf(u, u > 0)) AS ulist, `+
		`bitmapToArray(bitmapAnd(groupBitmapMergeState(s), bitmapBuild(CAST([%[1]s] AS Array(UInt64))))) AS found `+
		`FROM clusterAllReplicas(%[2]s, view(`+
		`SELECT hostName() AS h, '' AS part, toUInt32(0) AS gen, toUInt32(0) AS u, groupBitmapState(kafka_offset) AS s, toUInt32(0) AS g, toDateTime(0) AS uf, toDateTime(0) AS t FROM %[3]s `+
		`WHERE toYYYYMMDD(time_received) = %[4]d AND kafka_partition = %[5]d AND intDiv(kafka_offset, 1024) BETWEEN %[6]d AND %[7]d `+
		`GROUP BY toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024) `+
		`UNION ALL SELECT h, part, toUInt32(bitShiftRight(su, 32)) AS gen, toUInt32(bitAnd(su, 4294967295)) AS u, groupBitmapStateIf(toUInt64(0), 0) AS s, toUInt32(0) AS g, toDateTime(0) AS uf, toDateTime(0) AS t FROM (`+
		`SELECT hostName() AS h, _part AS part, sanzu_unit AS su FROM %[3]s `+
		`WHERE toYYYYMMDD(time_received) = %[4]d AND kafka_partition = %[5]d `+
		`GROUP BY toYYYYMMDD(time_received), kafka_partition, sanzu_unit, _part) GROUP BY h, part, gen, u `+
		`UNION ALL SELECT hostName() AS h, '' AS part, toUInt32(0) AS gen, toUInt32(0) AS u, groupBitmapStateIf(toUInt64(0), 0) AS s, `+
		`max(sg.gen) AS g, argMax(sg.usable_from, (sg.gen, sg.usable_from)) AS uf, now() AS t FROM %[8]s AS sg)) `+
		`GROUP BY h, part, gen ORDER BY h, part, gen`,
		offsetsList(q.Offsets), sqlStr(cluster), tbl, q.Day, q.Partition, lo/1024, hi/1024, b.tbl(GenerationTable))
	rows, resp, err := b.selectJSON(ctx, sql, b.lookupParams(sql), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return LookupResult{}, err
	}
	res := LookupResult{RowsRead: resp.summary.ReadRows}
	seen := map[int64]bool{}
	answered := map[string]bool{}
	for _, r := range rows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return LookupResult{}, err
		}
		answered[rep.host] = true
		var found []json.Number
		if err := json.Unmarshal(r["found"], &found); err != nil {
			return LookupResult{}, fmt.Errorf("sink: lookup answer: %w", err)
		}
		for _, f := range found {
			o, _ := strconv.ParseInt(f.String(), 10, 64)
			if !seen[o] {
				seen[o] = true
				res.Hits = append(res.Hits, o)
			}
		}
		part := jstr(r, "part")
		if part == "" {
			res.Gens = append(res.Gens, ReplicaGen{Replica: rep.host, Gen: uint32(jint(r, "rgen")),
				UsableFrom: time.Unix(jint(r, "usable"), 0), Now: time.Unix(jint(r, "tnow"), 0)})
			continue
		}
		if jint(r, "un") == 0 {
			continue
		}
		gen := uint32(jint(r, "gen"))
		var list []json.Number
		if err := json.Unmarshal(r["ulist"], &list); err != nil {
			return LookupResult{}, fmt.Errorf("sink: lookup answer: %w", err)
		}
		if len(list) == 0 { // contiguous: umin..umax
			res.Units = append(res.Units, UnitPart{Gen: gen, Lo: uint32(jint(r, "umin")), Hi: uint32(jint(r, "umax")), Part: part, Replica: rep.host})
			continue
		}
		us := make([]uint32, 0, len(list))
		for _, u := range list {
			n, _ := strconv.ParseUint(u.String(), 10, 32)
			us = append(us, uint32(n))
		}
		slices.Sort(us)
		for i := 0; i < len(us); {
			j := i
			for j+1 < len(us) && us[j+1] == us[j]+1 {
				j++
			}
			res.Units = append(res.Units, UnitPart{Gen: gen, Lo: us[i], Hi: us[j], Part: part, Replica: rep.host})
			i = j + 1
		}
	}
	for a := range answered {
		res.Answered = append(res.Answered, a)
	}
	sort.Strings(res.Answered)
	sort.Slice(res.Hits, func(i, j int) bool { return res.Hits[i] < res.Hits[j] })
	return res, nil
}

// Detail returns, for the offsets, the parts that hold them on every replica,
// the part ages and whether Keeper lists the part (committed).
func (b *HTTPBackend) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, nil, err
	}
	// The primary key starts with toStartOfFiveMinute(time_received): a plain time_received range
	// prunes by it (an equality on toStartOfFiveMinute(...) or a toUnixTimestamp(...) IN does not:
	// measured on the lead's stack, 30M rows read per replica instead of the bucket's 4.8M).
	timeFilter := ""
	if len(q.Times) > 0 {
		tmin, tmax := q.Times[0], q.Times[0]
		for _, t := range q.Times {
			tmin, tmax = min(tmin, t), max(tmax, t)
		}
		timeFilter = fmt.Sprintf(" AND time_received >= toDateTime(%d) AND time_received <= toDateTime(%d)", tmin, tmax)
	}
	want := map[int64]bool{}
	lo, hi := int64(0), int64(0)
	for i, o := range q.Offsets {
		want[o] = true
		if i == 0 || o < lo {
			lo = o
		}
		if i == 0 || o > hi {
			hi = o
		}
	}
	params := b.lookupParams("")
	// A range, not an IN list: a 50000-row claim's list would exceed max_query_size; rows of other
	// claims inside the range are dropped below.
	expFilter := ""
	if len(q.Exporters) > 0 {
		var el []string
		for _, e := range q.Exporters {
			el = append(el, "toIPv6("+sqlStr(e)+")")
		}
		expFilter = " AND exporter_address IN (" + strings.Join(el, ",") + ")"
	}
	// PREWHERE on the offset range: read that column first, then the others only for matching rows.
	// time_received and exporter_address are the primary key's first two columns.
	// Plus one row without a part per replica: it answered THIS query. Asked apart, a replica that is skipped here
	// and back a moment later would count as "answered, has no such row".
	sql := fmt.Sprintf(`SELECT h, part, o, t, g, u FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, toString(_part) AS part, kafka_offset AS o, toUnixTimestamp(time_received) AS t, `+
		`toUInt32(bitShiftRight(sanzu_unit, 32)) AS g, toUInt32(bitAnd(sanzu_unit, 4294967295)) AS u `+
		`FROM %s PREWHERE kafka_offset BETWEEN %d AND %d `+
		`WHERE toYYYYMMDD(time_received) = %d%s%s AND kafka_partition = %d `+
		`UNION ALL SELECT hostName() AS h, '' AS part, toUInt64(0) AS o, toUInt32(0) AS t, toUInt32(0) AS g, toUInt32(0) AS u))`,
		sqlStr(cluster), b.tbl(b.cfg.LocalTable), lo, hi, q.Day, timeFilter, expFilter, q.Partition)
	rows, _, err := b.selectJSON(ctx, sql, params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	var hits []PartHit
	parts := map[string]bool{}
	answered := map[string]bool{}
	for _, r := range rows {
		marker := jstr(r, "part") == ""
		if !marker && !want[jint(r, "o")] {
			continue
		}
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return nil, nil, err
		}
		if marker {
			answered[rep.host] = true
			continue
		}
		h := PartHit{Offset: jint(r, "o"), Time: jint(r, "t"), Part: jstr(r, "part"), Replica: rep.host, Gen: uint32(jint(r, "g")), Unit: uint32(jint(r, "u"))}
		hits = append(hits, h)
		parts[h.Part] = true
	}
	var pl []string
	for p := range parts {
		pl = append(pl, p)
	}
	ans := slices.Sorted(maps.Keys(answered))
	if len(hits) == 0 {
		return nil, ans, nil
	}
	// a replica that is silent now leaves its parts without facts: no evidence that they are committed
	facts, _, err := b.partFacts(ctx, cluster, params, q.Day, pl)
	if err != nil {
		return nil, nil, err
	}
	for i := range hits {
		f := facts[partKey{hits[i].Replica, hits[i].Part}]
		hits[i].Age = f.Age
		hits[i].InKeeper = f.InKeeper
	}
	return hits, ans, nil
}

type partKey struct{ h, p string }

// partFacts returns, per replica and part of the day partition (names), the part's age and whether its
// replica's Keeper node lists it, and the replicas that answered (system.replicas). A part a replica does
// not have is missing from facts.
func (b *HTTPBackend) partFacts(ctx context.Context, cluster string, params url.Values, day int, names []string) (map[partKey]PartState, []string, error) {
	// Which replicas answered: system.replicas has one row per replica for the table (and gives
	// each replica_path for the Keeper check below); no grant on system.one is needed.
	rrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h, replica_path FROM clusterAllReplicas(%s, system.replicas) WHERE database = %s AND table = %s`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable)), params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	answered := map[string]bool{}
	paths := map[string]string{} // replica -> replica_path
	for _, r := range rrows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return nil, nil, err
		}
		answered[rep.host] = true
		paths[rep.host] = jstr(r, "replica_path")
	}
	var ans []string
	for a := range answered {
		ans = append(ans, a)
	}
	sort.Strings(ans)
	facts := map[partKey]PartState{}
	if len(names) == 0 {
		return facts, ans, nil
	}
	var pl []string
	for _, p := range names {
		pl = append(pl, sqlStr(p))
	}
	sort.Strings(pl)
	// part ages
	prows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h, name, toUnixTimestamp(modification_time) AS m, toUnixTimestamp(now()) AS n `+
		`FROM clusterAllReplicas(%s, system.parts) WHERE database = %s AND table = %s AND partition_id = %s AND name IN (%s)`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), sqlStr(strconv.Itoa(day)), strings.Join(pl, ",")), params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	for _, r := range prows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return nil, nil, err
		}
		k := partKey{rep.host, jstr(r, "name")}
		facts[k] = PartState{Part: k.p, Replica: k.h, Age: time.Duration(jint(r, "n")-jint(r, "m")) * time.Second}
	}
	// Keeper: is the part listed under its replica's parts node?
	for _, h := range ans {
		path := paths[h]
		zrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT name FROM system.zookeeper WHERE path = %s AND name IN (%s)`, sqlStr(path+"/parts"), strings.Join(pl, ",")), params, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return nil, nil, err
		}
		for _, z := range zrows {
			k := partKey{h, jstr(z, "name")}
			f := facts[k]
			f.Part, f.Replica, f.InKeeper = k.p, k.h, true
			facts[k] = f
		}
	}
	return facts, ans, nil
}

// PartStates: age and Keeper listing of the named parts of the day partition (design: commit evidence
// of a unit). Every replica's answer is returned; the caller keeps the shard's.
func (b *HTTPBackend) PartStates(ctx context.Context, day int, shard int, names []string) ([]PartState, []string, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, nil, err
	}
	facts, ans, err := b.partFacts(ctx, cluster, b.lookupParams(""), day, names)
	if err != nil {
		return nil, nil, err
	}
	out := make([]PartState, 0, len(facts))
	for _, f := range facts {
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Part != out[j].Part {
			return out[i].Part < out[j].Part
		}
		return out[i].Replica < out[j].Replica
	})
	return out, ans, nil
}

// UnitRows reads the projection prov_units, like Lookup: the entries of one sanzu_unit in the cell (one per part and 1024
// offsets), as the number of offsets per part and how many of them are in q.Offsets. Plus one row without a part per
// replica: it answered.
func (b *HTTPBackend) UnitRows(ctx context.Context, q UnitQuery) ([]UnitHolder, []string, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, nil, err
	}
	sql := fmt.Sprintf(`SELECT h, part, bitmapCardinality(groupBitmapMergeState(s)) AS n, `+
		`bitmapAndCardinality(groupBitmapMergeState(s), bitmapBuild(CAST([%s] AS Array(UInt64)))) AS a `+
		`FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, _part AS part, groupBitmapState(kafka_offset) AS s FROM %s `+
		`WHERE toYYYYMMDD(time_received) = %d AND kafka_partition = %d AND sanzu_unit = %d `+
		`GROUP BY toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024), sanzu_unit, _part `+
		`UNION ALL SELECT hostName() AS h, '' AS part, groupBitmapStateIf(toUInt64(0), 0) AS s)) GROUP BY h, part`,
		offsetsList(q.Offsets), sqlStr(cluster), b.tbl(b.cfg.LocalTable), q.Day, q.Partition, sanzuUnit(q.Gen, q.Unit))
	rows, _, err := b.selectJSON(ctx, sql, b.lookupParams(sql), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	var out []UnitHolder
	answered := map[string]bool{}
	for _, r := range rows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return nil, nil, err
		}
		answered[rep.host] = true
		if part := jstr(r, "part"); part != "" {
			out = append(out, UnitHolder{Part: part, Replica: rep.host, Rows: int(jint(r, "n")), Asked: int(jint(r, "a"))})
		}
	}
	return out, slices.Sorted(maps.Keys(answered)), nil
}

// InsertCreated reads system.part_log on every replica for the raw NewPart events of the INSERT attempts
// (the query ids the sink set, or a query a Distributed INSERT forwarded under that initial query id):
// error 0 is a created part, 389 (INSERT_WAS_DEDUPLICATED) a deduplicated one. Needs async_insert = 0
// (the sink's profile): an asynchronous flush logs under a query id of its own.
//
// "Not created" is known only when no attempt can have created a part unseen: every attempt is logged, or
// every replica of the shard answered (and at least one attempt is logged) and the attempts without an entry
// ended so long ago that it would have been flushed. Every attempt counts, also one
// that returned an error: it may have committed.
func (b *HTTPBackend) InsertCreated(ctx context.Context, day int, shard int, queryIDs []string) (bool, bool, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return false, false, err
	}
	var ql []string
	attempts := map[string]bool{}
	for _, q := range queryIDs {
		ql = append(ql, sqlStr(q))
		attempts[q] = true
	}
	if len(ql) == 0 {
		return false, false, nil
	}
	list := strings.Join(ql, ",")
	// per replica: its NewPart events, the queries forwarded to it (to name the attempt), and a row that says it answered
	sql := fmt.Sprintf(`SELECT k, h, q, i, e FROM clusterAllReplicas(%s, view(`+
		`SELECT error AS e, hostName() AS h, query_id AS q, '' AS i, 'part' AS k FROM system.part_log WHERE event_date >= today() - 1 AND event_type = 'NewPart' AND database = %s AND table = %s `+
		`AND partition_id = %s AND (query_id IN (%s) OR query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= today() - 1 AND initial_query_id IN (%s))) `+
		`UNION ALL SELECT toUInt16(0) AS e, hostName() AS h, query_id AS q, initial_query_id AS i, 'query' AS k FROM system.query_log WHERE event_date >= today() - 1 AND initial_query_id IN (%s) `+
		`UNION ALL SELECT toUInt16(0) AS e, hostName() AS h, '' AS q, '' AS i, 'answer' AS k))`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), sqlStr(strconv.Itoa(day)), list, list, list)
	asked := time.Now()
	rows, _, err := b.selectJSON(ctx, sql, b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return false, false, err
	}
	initial := map[string]string{} // a forwarded query -> the attempt
	answered := map[string]bool{}
	var parts []string
	for _, r := range rows {
		switch jstr(r, "k") {
		case "part":
			if jint(r, "e") == 0 {
				return true, true, nil
			}
			parts = append(parts, jstr(r, "q"))
		case "query":
			initial[jstr(r, "q")] = jstr(r, "i")
		case "answer":
			rep, err := b.replica(ctx, jstr(r, "h"))
			if err != nil {
				return false, false, err
			}
			answered[rep.host] = true
		}
	}
	logged := map[string]bool{}
	for _, q := range parts {
		if !attempts[q] {
			q = initial[q]
		}
		if attempts[q] {
			logged[q] = true
		}
	}
	if len(logged) == 0 {
		return false, false, nil
	}
	if len(logged) == len(attempts) {
		return false, true, nil
	}
	for q := range attempts {
		if !logged[q] && b.mayBeUnlogged(q, asked) {
			return false, false, nil
		}
	}
	return false, b.shardAnswered(shard, answered), nil
}

// shardAnswered: every replica of the shard (0-based) is in answered; false while the topology is not read.
func (b *HTTPBackend) shardAnswered(shard int, answered map[string]bool) bool {
	reps := b.replicas.Load()
	if reps == nil || shard < 0 || shard >= len(*reps) || len((*reps)[shard]) == 0 {
		return false
	}
	for _, r := range (*reps)[shard] {
		if !answered[r] {
			return false
		}
	}
	return true
}

// FetchesPending reports whether a live replica of the shard has GET_PART
// entries for the day partition (a committed part it has not fetched yet).
func (b *HTTPBackend) FetchesPending(ctx context.Context, day int, shard int) (bool, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return false, err
	}
	// Not filtered by _shard_num: under clusterAllReplicas it numbers the replicas, not the shards.
	sql := fmt.Sprintf(`SELECT hostName() AS h, count() AS c FROM clusterAllReplicas(%s, system.replication_queue) `+
		`WHERE database = %s AND table = %s AND type = 'GET_PART' AND startsWith(new_part_name, %s) GROUP BY h`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), sqlStr(strconv.Itoa(day)+"_"))
	rows, _, err := b.selectJSON(ctx, sql, b.lookupParams(sql), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return false, err
	}
	var n int64
	for _, r := range rows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return false, err
		}
		if rep.shard == shard+1 || rep.shard == 0 { // 0: no identity map (Check not run)
			n += jint(r, "c")
		}
	}
	return n > 0, nil
}

// KeeperParts: the shard's Keeper path from a replica of the shard (system.replicas), the replicas Keeper
// knows for it (<zk>/replicas, down or not), every part those replicas' Keeper nodes list for the day
// partition (<zk>/replicas/<r>/parts), and the Active parts of the day partition on every replica that
// answers (system.parts). A Keeper part is covered on a replica that has an Active part whose block range
// contains it (the part itself, a merge, a mutation). Keeper is read whatever the replicas' state, so a
// committed part that sits only on a down replica, or Active nowhere, is listed with no cover.
func (b *HTTPBackend) KeeperParts(ctx context.Context, day int, shard int) (KeeperView, bool, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return KeeperView{}, false, err
	}
	params := b.lookupParams("")
	tmo := b.cfg.LookupTimeout + 2*time.Second
	zrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h, zookeeper_path AS p, replica_name AS r FROM clusterAllReplicas(%s, system.replicas) `+
		`WHERE database = %s AND table = %s`, sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable)), params, tmo)
	if err != nil {
		return KeeperView{}, false, err
	}
	zk := ""
	hostOf := map[string]string{} // Keeper replica name -> the host that answered as it
	for _, r := range zrows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return KeeperView{}, false, err
		}
		if rep.shard != shard+1 {
			continue
		}
		hostOf[jstr(r, "r")] = rep.host
		if p := jstr(r, "p"); zk == "" {
			zk = p
		} else if p != zk {
			return KeeperView{}, false, nil // two Keeper paths for one shard: no evidence
		}
	}
	if zk == "" {
		return KeeperView{}, false, nil
	}
	reps, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT name FROM system.zookeeper WHERE path = %s`, sqlStr(zk+"/replicas")), params, tmo)
	if err != nil {
		return KeeperView{}, false, err
	}
	if len(reps) == 0 {
		return KeeperView{}, false, nil
	}
	var view KeeperView
	var paths []string
	for _, r := range reps {
		name := jstr(r, "name")
		view.Replicas = append(view.Replicas, KeeperReplica{Name: name, Host: hostOf[name]})
		paths = append(paths, sqlStr(zk+"/replicas/"+name+"/parts"))
	}
	sort.Strings(paths)
	sort.Slice(view.Replicas, func(i, j int) bool { return view.Replicas[i].Name < view.Replicas[j].Name })
	prefix := sqlStr(strconv.Itoa(day) + "_")
	kp, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT path, name FROM system.zookeeper WHERE path IN (%s) AND startsWith(name, %s)`,
		strings.Join(paths, ","), prefix), params, tmo)
	if err != nil {
		return KeeperView{}, false, err
	}
	act, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h, name FROM clusterAllReplicas(%s, system.parts) `+
		`WHERE database = %s AND table = %s AND active AND partition_id = %s`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), sqlStr(strconv.Itoa(day))), params, tmo)
	if err != nil {
		return KeeperView{}, false, err
	}
	type active struct {
		host   string
		lo, hi int64
	}
	var actives []active
	for _, r := range act {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return KeeperView{}, false, err
		}
		if rep.shard != shard+1 {
			continue
		}
		if lo, hi, ok := partBlocks(jstr(r, "name")); ok {
			actives = append(actives, active{rep.host, lo, hi})
		}
	}
	listed := map[string][]string{} // part -> Keeper replicas listing it
	var names []string
	for _, r := range kp {
		name := jstr(r, "name")
		if _, ok := listed[name]; !ok {
			names = append(names, name)
		}
		rep := strings.TrimSuffix(strings.TrimPrefix(jstr(r, "path"), zk+"/replicas/"), "/parts")
		listed[name] = append(listed[name], rep)
	}
	sort.Strings(names)
	for _, name := range names {
		lo, hi, ok := partBlocks(name)
		if !ok {
			return KeeperView{}, false, nil // a name this check cannot read: no evidence
		}
		k := KeeperPart{Name: name, ListedBy: listed[name]}
		seen := map[string]bool{}
		for _, a := range actives {
			if a.lo <= lo && hi <= a.hi && !seen[a.host] {
				seen[a.host] = true
				k.CoveredOn = append(k.CoveredOn, a.host)
			}
		}
		view.Parts = append(view.Parts, k)
	}
	return view, true, nil
}

const maxHealLeaves = 2000 // INSERTs inside one merge result looked at; more: counted, not healed

// partBlocks returns the block numbers of a part name <partition>_<min>_<max>_<level>[_<mutation>].
func partBlocks(name string) (lo, hi int64, ok bool) {
	f := strings.Split(name, "_")
	if len(f) != 4 && len(f) != 5 {
		return 0, 0, false
	}
	lo, e1 := strconv.ParseInt(f[1], 10, 64)
	hi, e2 := strconv.ParseInt(f[2], 10, 64)
	return lo, hi, e1 == nil && e2 == nil && lo <= hi
}

// oldRefMargin is added to identical_retry_timeout when a part's age is decided from Keeper: it covers clock
// differences between Keeper and the ClickHouse server.
const oldRefMargin = 120 * time.Second

// recentCommits is what Keeper's deduplication records say about the INSERTs a shard committed recently.
type recentCommits struct {
	loaded  bool
	covered bool       // the records provably include every INSERT committed in the period (none evicted)
	why     string     // when not covered: why (no_log detail)
	young   [][2]int64 // block ranges of the parts committed in the period
}

// provablyOld reports whether a part with no creating event in the heal window is older than a retry could
// be about. Every INSERT into a replicated table with deduplication commits a deduplication record in Keeper
// in the same transaction as the part: its value is the part's name and its ctime the commit time, and a
// ClickHouse crash cannot lose it (unlike part_log). Records are evicted oldest first (by count, by age). So
// when the oldest record of the shard is older than identical_retry_timeout + oldRefMargin, the records hold
// every INSERT committed since, and a part none of whose blocks belongs to one of those INSERTs is older:
// skipped. Anything else (a block of a recent INSERT, an unparsable name, records that do not reach back that
// far: a young table or a window too small, no shard hosts, no zookeeper_path) is not provably old: counted.
// Assumes every INSERT into the table deduplicates (exactly-once mode; the sink checks it at start-up).
//
// The age is judged as of when the sink first saw the part (seenAt), not when this query runs: healAge is
// identical_retry_timeout + the time elapsed since seenAt, so a part younger than identical_retry_timeout at
// seenAt stays "recent" however late the query runs (every ClickHouse URL down, slow Keeper).
//
// The records' reach ("oldest") is read from <zookeeper_path>/deduplication_hashes only. /blocks is the legacy
// record set (ClickHouse before 26.8, or kept by an outside migration) that is never evicted by the current
// window, so its old records must not vouch for coverage; /blocks is still read for the young records, which
// can only make a part count, never be skipped.
//
// Count eviction: deduplication_hashes is evicted by age (replicated_deduplication_window_seconds, at least
// twice identical_retry_timeout) and by count (replicated_deduplication_window, migration 0216). The
// oldest-record test proves coverage only while count eviction has not reached into the period (a heal
// reading between two batches of a cleanup could see records that look old but miss a young one that was
// evicted). A record evicted by count leaves at least the window's number of newer records: when the
// window-th newest is inside the period, nothing is provably old (counted).
func (b *HTTPBackend) provablyOld(ctx context.Context, cluster string, day int, name, hostFilter string, healAge time.Duration, params url.Values, rc *recentCommits) (string, error) {
	lo, hi, ok := partBlocks(name)
	if !ok {
		return "unparsable: its name has no block range", nil
	}
	if hostFilter == "" { // without the shard's hosts another shard's Keeper path could be read
		return "hosts unknown: Keeper's records cannot be read without the shard's hosts", nil
	}
	if !rc.loaded {
		rc.loaded = true
		zp, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT DISTINCT zookeeper_path AS p FROM clusterAllReplicas(%s, view(`+
			`SELECT zookeeper_path FROM system.replicas WHERE database = %s AND table = %s%s))`,
			sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), hostFilter), params, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return "", err
		}
		if len(zp) != 1 || jstr(zp[0], "p") == "" {
			rc.why = fmt.Sprintf("keeper not covering: the shard's replicas report %d Keeper paths for the table", len(zp))
			return rc.why, nil
		}
		path := jstr(zp[0], "p")
		period := int((healAge + oldRefMargin) / time.Second)
		hashes := sqlStr(path + "/deduplication_hashes")
		win := b.countWindow()
		rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT countIf(path = %s) AS n, maxIf(dateDiff('second', ctime, now()), path = %s) AS oldest, `+
			`if(n >= %d, dateDiff('second', arrayElement(arrayReverseSort(groupArrayIf(ctime, path = %s)), %d), now()), -1) AS edge, `+
			`groupArrayIf(value, ctime > now() - %d AND startsWith(name, %s)) AS young FROM system.zookeeper WHERE path IN (%s, %s)`,
			hashes, hashes, win, hashes, win, period, sqlStr(strconv.Itoa(day)+"_"), hashes, sqlStr(path+"/blocks")),
			params, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return "", err
		}
		if len(rows) != 1 || jint(rows[0], "n") == 0 {
			rc.why = "keeper not covering: Keeper holds no deduplication records for the table"
			return rc.why, nil
		}
		if o := jint(rows[0], "oldest"); o < int64(period) {
			rc.why = fmt.Sprintf("keeper not covering: Keeper's oldest deduplication record is %d s old, the period is %d s (records cleared or a young table)", o, period)
			return rc.why, nil
		}
		if e := jint(rows[0], "edge"); e >= 0 && e < int64(period) {
			// the count edge (the window-th newest record) is inside the period: count eviction may have reached into it
			rc.why = fmt.Sprintf("keeper not covering: the count window's oldest kept record is %d s old, the period is %d s", e, period)
			return rc.why, nil
		}
		var young []string
		if err := json.Unmarshal(rows[0]["young"], &young); err != nil {
			rc.why = "keeper not covering: Keeper's recent records could not be read"
			return rc.why, nil
		}
		for _, y := range young {
			l, h, ok := partBlocks(y)
			if !ok {
				rc.why = fmt.Sprintf("keeper not covering: a recent deduplication record names %q (unparsable)", y) // nothing is provably old
				return rc.why, nil
			}
			rc.young = append(rc.young, [2]int64{l, h})
		}
		rc.covered = true
	}
	if !rc.covered {
		return rc.why, nil
	}
	for _, y := range rc.young {
		if y[0] <= hi && lo <= y[1] {
			return fmt.Sprintf("young-overlap: its blocks %d..%d overlap blocks %d..%d an INSERT committed in the period", lo, hi, y[0], y[1]), nil
		}
	}
	return "", nil
}

// PartOrigins traces parts back through merges to the parts INSERTs created (system.part_log:
// MergeParts.merged_from, NewPart.rows) and reads each creating INSERT's insert_deduplication_token
// from system.query_log (the row of the part's query_id; a secondary query forwarded by a Distributed
// INSERT carries the settings too, else its initial query does). incomplete is empty when the history is
// complete, else why not (a part with no part_log history that is not provably old, a leaf without a token,
// the leaf cap): the heal's no_log detail.
// sinceSeen is the time elapsed since the sink first saw the parts: the part_log window and the age
// Keeper's records must cover are widened by it, so a part's age is judged as of that moment (negative: 0).
func (b *HTTPBackend) PartOrigins(ctx context.Context, day int, names []string, hosts []string, sinceSeen time.Duration) ([]PartOrigin, string, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, "", err
	}
	params := b.lookupParams("")
	type leaf struct {
		part, qid, host string
		rows            int64
		at              time.Time
		viaMerge        bool
	}
	hostFilter := ""
	if len(hosts) > 0 {
		names, _, err := b.hostNames(ctx, hosts)
		if err != nil {
			return nil, "", err
		}
		if len(names) == 0 {
			return nil, "source without event, hosts unknown: none of the shard's replicas can be named (system.clusters)", nil // read nothing, unfiltered least of all
		}
		var hl []string
		for _, h := range names {
			hl = append(hl, sqlStr(h))
		}
		hostFilter = " AND hostName() IN (" + strings.Join(hl, ",") + ")"
	}
	healAge := 10 * time.Minute
	if b.cfg.MinDedupSeconds > 0 {
		healAge = time.Duration(b.cfg.MinDedupSeconds) * time.Second / 2 // the sink's identical_retry_timeout
	}
	if sinceSeen < 0 {
		sinceSeen = 0
	}
	healAge += sinceSeen // ages are judged as of seenAt: a part young then is young now
	var leaves []leaf
	var why []string // why the history is incomplete (empty: complete), one entry per cause
	incomplete := func(format string, a ...any) {
		if len(why) < 3 {
			why = append(why, fmt.Sprintf(format, a...))
		} else if len(why) == 3 {
			why = append(why, "...")
		}
	}
	var recent recentCommits // see provablyOld
	// Each costs the caller a read of raw. Those above the limit make the history incomplete, which is counted as no_log
	// per claim, as is a part without an event that stands for several INSERTs.
	const maxUnlogged = 8
	var unlogged []PartOrigin
	// One query for the window a retry could be about: every part event of the day partition younger than
	// that (plus a margin), on the claim's shard. The chain of merges is hundreds of levels deep under
	// load, so it is followed here, not one query per level. Only events that made a part (error = 0): an INSERT that
	// was dropped as a duplicate is logged too (NewPart, error 389), under a part name that a real part gets later.
	type ev struct {
		typ, qid, host string
		rows           int64
		at             time.Time
		from           []string
	}
	window := int(healAge/time.Second) + 120
	rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT h, part_name, event_type, rows, query_id, at, merged_from FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, part_name, event_type, rows, query_id, toUnixTimestamp(event_time) AS at, merged_from `+
		`FROM system.part_log WHERE database = %s AND table = %s AND partition_id = %s%s `+
		`AND event_date >= today() - 1 AND event_time >= now() - %d AND event_type IN ('NewPart', 'MergeParts', 'MutatePart') AND error = 0))`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), sqlStr(strconv.Itoa(day)), hostFilter, window), params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, "", err
	}
	byName := map[string][]ev{}
	for _, r := range rows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return nil, "", err
		}
		e := ev{typ: jstr(r, "event_type"), qid: jstr(r, "query_id"), host: rep.host, rows: jint(r, "rows"), at: time.Unix(jint(r, "at"), 0)}
		_ = json.Unmarshal(r["merged_from"], &e.from)
		n := jstr(r, "part_name")
		byName[n] = append(byName[n], e)
	}
	seen := map[string]bool{}
	type fr struct {
		name string
		via  bool
	}
	frontier := make([]fr, 0, len(names))
	for _, n := range names {
		frontier = append(frontier, fr{n, false})
	}
	for len(frontier) > 0 {
		f := frontier[0]
		frontier = frontier[1:]
		if seen[f.name] {
			continue
		}
		seen[f.name] = true
		evs := byName[f.name]
		created := false
		for _, e := range evs {
			created = created || e.typ == "NewPart" || e.typ == "MergeParts" || e.typ == "MutatePart"
		}
		if !created {
			// A part (requested, a merge source or a mutation source) with no creating event in the window.
			// It is skipped only when it is provably older than anything a retry could be about; otherwise
			// it is counted, never taken as old (its INSERT may be young but unlogged: the inserting replica
			// crashed before its log flush or is down, a fetch is not logged yet, or the shard has one
			// replica). A replica that caught up or re-fetched an old part: skipped, not counted.
			notOld, err := b.provablyOld(ctx, cluster, day, f.name, hostFilter, healAge, params, &recent)
			if err != nil {
				return nil, "", err
			}
			if lo, hi, ok := partBlocks(f.name); notOld != "" && ok && lo == hi && len(unlogged) < maxUnlogged {
				// the caller finds its INSERT by the unit of its rows
				unlogged = append(unlogged, PartOrigin{Part: f.name, Block: lo, Unlogged: "source without event, " + notOld})
			} else if notOld != "" {
				incomplete("source without event, %s (part %s, no part_log event in the last %d s)", notOld, f.name, window)
			}
			continue
		}
		for _, e := range evs {
			switch e.typ {
			case "NewPart":
				leaves = append(leaves, leaf{host: e.host, part: f.name, qid: e.qid, rows: e.rows, at: e.at, viaMerge: f.via})
			case "MergeParts", "MutatePart":
				for _, s := range e.from {
					frontier = append(frontier, fr{s, f.via || e.typ == "MergeParts"})
				}
			}
		}
		if len(leaves) > maxHealLeaves {
			incomplete("leaf cap: the merge history has more than %d INSERT parts", maxHealLeaves)
			break
		}
	}
	if len(leaves) == 0 {
		return unlogged, strings.Join(why, "; "), nil
	}
	var qids []string
	seenQ := map[string]bool{}
	for _, l := range leaves {
		if l.qid != "" && !seenQ[l.qid] {
			seenQ[l.qid] = true
			qids = append(qids, sqlStr(l.qid))
		}
	}
	tokOf := map[string]string{}
	initOf := map[string]string{}
	if len(qids) > 0 {
		sort.Strings(qids)
		qrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT query_id, initial_query_id, tok FROM clusterAllReplicas(%s, view(`+
			`SELECT query_id, initial_query_id, Settings['insert_deduplication_token'] AS tok `+
			`FROM system.query_log WHERE event_date >= today() - 2 AND query_id IN (%s) `+
			`AND type IN ('QueryStart', 'QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')))`,
			sqlStr(cluster), strings.Join(qids, ",")), params, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return nil, "", err
		}
		var inits []string
		for _, r := range qrows {
			q := jstr(r, "query_id")
			if t := jstr(r, "tok"); t != "" {
				tokOf[q] = t
			} else if iq := jstr(r, "initial_query_id"); iq != "" && iq != q {
				initOf[q] = iq
				inits = append(inits, sqlStr(iq))
			}
		}
		if len(inits) > 0 {
			sort.Strings(inits)
			irows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT query_id, tok FROM clusterAllReplicas(%s, view(`+
				`SELECT query_id, Settings['insert_deduplication_token'] AS tok `+
				`FROM system.query_log WHERE event_date >= today() - 2 AND query_id IN (%s)))`,
				sqlStr(cluster), strings.Join(inits, ",")), params, b.cfg.LookupTimeout+2*time.Second)
			if err != nil {
				return nil, "", err
			}
			for _, r := range irows {
				if t := jstr(r, "tok"); t != "" {
					tokOf[jstr(r, "query_id")] = t
				}
			}
		}
	}
	// Were the materialized views pushed? Every rollup table has a NewPart that was created (error = 0; a dropped
	// push is logged with 389 and does not say who created the part) under the INSERT's query id, or the id of any
	// other query that carried the same insert_deduplication_token, also one that failed later (an identical retry
	// of this process or another, a heal): the rollup block of the token is stored whichever query made it.
	mvOK := map[string]bool{} // by leaf query id
	rollups, _ := b.judgedTables(ctx)
	if len(rollups) > 0 && len(leaves) > 0 {
		tokenOfLeaf := func(l leaf) string {
			if t := tokOf[l.qid]; t != "" {
				return t
			}
			return tokOf[initOf[l.qid]]
		}
		toks := map[string]bool{}
		for _, l := range leaves {
			if t := tokenOfLeaf(l); t != "" {
				toks[t] = true
			}
		}
		qidsOfTok := map[string][]string{}
		allQ := map[string]bool{}
		for _, l := range leaves {
			if l.qid != "" {
				allQ[l.qid] = true
			}
		}
		if len(toks) > 0 {
			var tl []string
			for t := range toks {
				tl = append(tl, sqlStr(t))
			}
			sort.Strings(tl)
			trows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT query_id, tok FROM clusterAllReplicas(%s, view(`+
				`SELECT DISTINCT query_id, Settings['insert_deduplication_token'] AS tok FROM system.query_log `+
				`WHERE event_date >= today() - 1 AND Settings['insert_deduplication_token'] IN (%s)))`,
				sqlStr(cluster), strings.Join(tl, ",")), params, b.cfg.LookupTimeout+2*time.Second)
			if err != nil {
				return nil, "", err
			}
			for _, r := range trows {
				q, t := jstr(r, "query_id"), jstr(r, "tok")
				qidsOfTok[t] = append(qidsOfTok[t], q)
				allQ[q] = true
			}
		}
		var q []string
		for id := range allQ {
			q = append(q, sqlStr(id))
		}
		sort.Strings(q)
		var tl []string
		for _, t := range rollups {
			tl = append(tl, sqlStr(t))
		}
		mrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT query_id, table FROM clusterAllReplicas(%s, view(`+
			`SELECT query_id, table FROM system.part_log WHERE database = %s AND table IN (%s)%s `+
			`AND event_date >= today() - 1 AND event_type = 'NewPart' AND error = 0 AND query_id IN (%s) GROUP BY query_id, table))`,
			sqlStr(cluster), sqlStr(b.cfg.Database), strings.Join(tl, ","), hostFilter, strings.Join(q, ",")), params, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return nil, "", err
		}
		have := map[string]map[string]bool{}
		for _, r := range mrows {
			qid := jstr(r, "query_id")
			if have[qid] == nil {
				have[qid] = map[string]bool{}
			}
			have[qid][jstr(r, "table")] = true
		}
		for _, l := range leaves {
			tabs := map[string]bool{}
			for t := range have[l.qid] {
				tabs[t] = true
			}
			for _, q := range qidsOfTok[tokenOfLeaf(l)] {
				for t := range have[q] {
					tabs[t] = true
				}
			}
			ok := true
			for _, t := range rollups {
				if !tabs[t] {
					ok = false
				}
			}
			if ok {
				mvOK[l.qid] = true
			}
		}
	}
	out := unlogged
	done := map[string]bool{}
	for _, l := range leaves {
		tok := tokOf[l.qid]
		if tok == "" {
			tok = tokOf[initOf[l.qid]]
		}
		if tok == "" && !mvOK[l.qid] {
			incomplete("leaf without token: INSERT %s (part %s) has no insert_deduplication_token in query_log (not flushed, or a writer without one)", l.qid, l.part)
			continue
		}
		k := l.part + "\x00" + tok
		if done[k] {
			continue
		}
		done[k] = true
		out = append(out, PartOrigin{Part: l.part, Host: l.host, Block: blockOfPart(l.part), ViaMerge: l.viaMerge, MVOK: mvOK[l.qid], Rows: l.rows, Token: tok, At: l.at})
	}
	return out, strings.Join(why, "; "), nil
}

// blockOfPart is the block number of a level-0 part name <partition>_<min>_<max>_<level>.
func blockOfPart(name string) int64 {
	f := strings.Split(name, "_")
	if len(f) < 4 {
		return -1
	}
	n, err := strconv.ParseInt(f[len(f)-3], 10, 64)
	if err != nil {
		return -1
	}
	return n
}

// PartRows returns the rows of the INSERT whose block number is block: _block_number is persisted per
// row (migration 0205), so it still identifies them after the part was merged.
func (b *HTTPBackend) PartRows(ctx context.Context, day int, partition int32, block int64, replicas []string) ([]RawRow, []string, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, nil, err
	}
	params := b.lookupParams("")
	names, omitted, err := b.hostNames(ctx, replicas)
	if err != nil {
		return nil, nil, err
	}
	var hl []string
	for _, h := range names {
		hl = append(hl, sqlStr(h))
	}
	var rows []map[string]json.RawMessage
	if len(hl) > 0 {
		rows, _, err = b.selectJSON(ctx, fmt.Sprintf(`SELECT kafka_offset AS o, toUnixTimestamp(time_received) AS t, kafka_partition AS p, sanzu_unit AS u, toString(exporter_address) AS e `+
			`FROM clusterAllReplicas(%s, %s) WHERE hostName() IN (%s) AND _partition_id = %s AND _block_number = %d GROUP BY o, t, p, u, e`,
			sqlStr(cluster), b.tbl(b.cfg.LocalTable), strings.Join(hl, ","), sqlStr(strconv.Itoa(day)), block), params, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return nil, nil, err
		}
	}
	out := make([]RawRow, 0, len(rows))
	for _, r := range rows {
		if int32(jint(r, "p")) != partition {
			return nil, nil, blockOfOther{block, int32(jint(r, "p"))}
		}
		gen, unit := splitUnit(juint(r, "u"))
		out = append(out, RawRow{Offset: jint(r, "o"), Time: jint(r, "t"), Gen: gen, Unit: unit, Exporter: ipv6Literal(jstr(r, "e"))})
	}
	rrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h FROM clusterAllReplicas(%s, system.replicas) WHERE database = %s AND table = %s`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable)), params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	var ans []string
	for _, r := range rrows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return nil, nil, err
		}
		if !omitted[rep.host] { // a replica the rows were not read from did not answer for them
			ans = append(ans, rep.host)
		}
	}
	sort.Strings(ans)
	return out, ans, nil
}
