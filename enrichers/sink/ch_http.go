package sink

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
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
	MinDedupWindow int // 100000
	// SkipChecks disables the start-up checks beyond reading the topology (tests).
	SkipChecks bool
}

// HTTPBackend implements Backend over ClickHouse's HTTP interface.
type HTTPBackend struct {
	cfg     HTTPConfig
	client  *http.Client
	cur     atomic.Int32
	cluster atomic.Pointer[string] // resolved cluster name
	nShards atomic.Int32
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
		cfg.MinDedupWindow = 100000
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

// Check runs the start-up checks (3.3-3.6) and returns the topology.
func (b *HTTPBackend) Check(ctx context.Context) (Topology, error) {
	var topo Topology
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return topo, err
	}
	rows, _, err := b.selectJSON(ctx, "SELECT shard_num, shard_weight, replica_num, host_name FROM system.clusters WHERE cluster = "+sqlStr(cluster)+" ORDER BY shard_num, replica_num", url.Values{}, b.cfg.LookupTimeout)
	if err != nil {
		return topo, fmt.Errorf("sink: reading system.clusters as %s: %w", b.cfg.User, err)
	}
	if len(rows) == 0 {
		return topo, fmt.Errorf("sink: cluster %q not found in system.clusters", cluster)
	}
	for _, r := range rows {
		sh := int(jint(r, "shard_num"))
		for len(topo.Replicas) < sh {
			topo.Replicas = append(topo.Replicas, nil)
		}
		topo.Replicas[sh-1] = append(topo.Replicas[sh-1], jstr(r, "host_name"))
		for len(topo.Weights) < sh {
			topo.Weights = append(topo.Weights, 1)
		}
		if w := int(jint(r, "shard_weight")); w > 0 {
			topo.Weights[sh-1] = w
		}
	}
	topo.Shards = len(topo.Replicas)
	b.nShards.Store(int32(topo.Shards))
	tz, _, err := b.selectJSON(ctx, "SELECT timezone() AS tz", url.Values{}, b.cfg.LookupTimeout)
	if err != nil || len(tz) != 1 {
		return topo, fmt.Errorf("sink: reading the server time zone: %v", err)
	}
	topo.Timezone = jstr(tz[0], "tz")
	if b.cfg.SkipChecks {
		return topo, nil
	}
	// the lookup as the configured user (grants: READ ON REMOTE, SELECT on the tables)
	if _, err := b.Lookup(ctx, LookupQuery{Partition: 0, Day: 19700101, Offsets: nil}); err != nil {
		return topo, fmt.Errorf("sink: the lookup query fails for user %s: %w", b.cfg.User, err)
	}
	if _, _, err := b.Detail(ctx, LookupQuery{Partition: 0, Day: 19700101, Offsets: []int64{0}, Times: []int64{0}}); err != nil {
		return topo, fmt.Errorf("sink: the detail query fails for user %s: %w", b.cfg.User, err)
	}
	if _, err := b.FetchesPending(ctx, 19700101, 0); err != nil {
		return topo, fmt.Errorf("sink: reading system.replication_queue as %s: %w", b.cfg.User, err)
	}
	// The remaining checks read settings; a user without those grants (ACCESS_DENIED) only gets a
	// warning, so that a missing optional grant cannot keep the output from ever connecting.
	denied := func(what string, err error) bool {
		var ce *CHError
		if errors.As(err, &ce) && ce.Code == 497 {
			topo.Warnings = append(topo.Warnings, fmt.Sprintf("%s not checked: %v", what, err))
			return true
		}
		return false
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
		if window >= 0 && window < int64(b.cfg.MinDedupWindow) {
			return topo, fmt.Errorf("sink: replicated_deduplication_window of %s is %d, need >= %d (migration 0203)", b.tbl(b.cfg.LocalTable), window, b.cfg.MinDedupWindow)
		}
	}
	// the profile must make a Distributed INSERT return after it reached the shard
	d, _, err := b.selectJSON(ctx, "SELECT value FROM system.settings WHERE name = 'distributed_foreground_insert'", url.Values{}, b.cfg.LookupTimeout)
	if err != nil && !denied("distributed_foreground_insert", err) || err == nil && (len(d) != 1 || jstr(d[0], "value") != "1") {
		return topo, fmt.Errorf("sink: distributed_foreground_insert is not 1 for user %s (profile): %v", b.cfg.User, err)
	}
	return topo, nil
}

// Insert sends the claim as one JSONEachRow INSERT.
func (b *HTTPBackend) Insert(ctx context.Context, req InsertRequest) error {
	var buf bytes.Buffer
	for _, r := range req.Rows {
		buf.Write(bytes.TrimRight(r.Body, "\n"))
		buf.WriteByte('\n')
	}
	v := url.Values{}
	v.Set("query", "INSERT INTO "+b.tbl(b.cfg.Table)+" FORMAT JSONEachRow")
	if req.Token != "" {
		v.Set("insert_deduplication_token", req.Token)
	}
	if req.Shard >= 0 && b.shards() > 1 {
		v.Set("insert_shard_id", strconv.Itoa(req.Shard+1))
	}
	v.Set("max_execution_time", secs(b.cfg.InsertTimeout))
	_, err := b.do(ctx, v, buf.Bytes(), b.cfg.InsertTimeout+5*time.Second)
	return err
}

func (b *HTTPBackend) shards() int {
	// set by the Sink through Topology; the backend learns it in Check
	return int(b.nShards.Load())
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

// Lookup returns which offsets are stored and which replicas answered. The
// aggregate projection prov_bm (migration 0203) makes it read ~128 projection
// rows; parts without it answer slower. Each replica returns one row, so a
// missing row means a replica that did not answer.
func (b *HTTPBackend) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return LookupResult{}, err
	}
	lo, hi := int64(0), int64(0)
	if len(q.Offsets) > 0 {
		lo, hi = q.Offsets[0], q.Offsets[len(q.Offsets)-1]
	}
	sql := fmt.Sprintf(`SELECT h, bitmapToArray(bitmapAnd(groupBitmapMergeState(s), bitmapBuild(CAST([%s] AS Array(UInt64))))) AS found `+
		`FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, groupBitmapState(kafka_offset) AS s FROM %s `+
		`WHERE toYYYYMMDD(time_received) = %d AND kafka_partition = %d AND intDiv(kafka_offset, 1024) BETWEEN %d AND %d `+
		`GROUP BY toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024) `+
		`UNION ALL SELECT hostName() AS h, groupBitmapStateIf(toUInt64(0), 0) AS s)) GROUP BY h ORDER BY h`,
		offsetsList(q.Offsets), sqlStr(cluster), b.tbl(b.cfg.LocalTable), q.Day, q.Partition, lo/1024, hi/1024)
	rows, resp, err := b.selectJSON(ctx, sql, b.lookupParams(sql), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return LookupResult{}, err
	}
	res := LookupResult{RowsRead: resp.summary.ReadRows}
	seen := map[int64]bool{}
	for _, r := range rows {
		res.Answered = append(res.Answered, jstr(r, "h"))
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
	}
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
	sql := fmt.Sprintf(`SELECT hostName() AS h, _part AS part, kafka_offset AS o, toUnixTimestamp(time_received) AS t `+
		`FROM clusterAllReplicas(%s, %s) PREWHERE kafka_offset BETWEEN %d AND %d `+
		`WHERE toYYYYMMDD(time_received) = %d%s%s AND kafka_partition = %d`,
		sqlStr(cluster), b.tbl(b.cfg.LocalTable), lo, hi, q.Day, timeFilter, expFilter, q.Partition)
	rows, _, err := b.selectJSON(ctx, sql, params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	var hits []PartHit
	answered := map[string]bool{}
	parts := map[string]bool{}
	for _, r := range rows {
		if !want[jint(r, "o")] {
			continue
		}
		h := PartHit{Offset: jint(r, "o"), Time: jint(r, "t"), Part: jstr(r, "part"), Replica: jstr(r, "h")}
		hits = append(hits, h)
		parts[h.Part] = true
	}
	// Which replicas answered: system.replicas has one row per replica for the table (and gives
	// each replica_path for the Keeper check below); no grant on system.one is needed.
	rrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h, replica_path FROM clusterAllReplicas(%s, system.replicas) WHERE database = %s AND table = %s`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable)), params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	for _, r := range rrows {
		answered[jstr(r, "h")] = true
	}
	var ans []string
	for a := range answered {
		ans = append(ans, a)
	}
	sort.Strings(ans)
	if len(hits) == 0 {
		return nil, ans, nil
	}
	// part ages
	var pl []string
	for p := range parts {
		pl = append(pl, sqlStr(p))
	}
	sort.Strings(pl)
	prows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h, name, toUnixTimestamp(modification_time) AS m, toUnixTimestamp(now()) AS n `+
		`FROM clusterAllReplicas(%s, system.parts) WHERE database = %s AND table = %s AND partition_id = %s AND name IN (%s)`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), sqlStr(strconv.Itoa(q.Day)), strings.Join(pl, ",")), params, b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	type key struct{ h, p string }
	age := map[key]time.Duration{}
	for _, r := range prows {
		age[key{jstr(r, "h"), jstr(r, "name")}] = time.Duration(jint(r, "n")-jint(r, "m")) * time.Second
	}
	// Keeper: is the part listed under its replica's parts node?
	inKeeper := map[key]bool{}
	for _, r := range rrows {
		h, path := jstr(r, "h"), jstr(r, "replica_path")
		zrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT name FROM system.zookeeper WHERE path = %s AND name IN (%s)`, sqlStr(path+"/parts"), strings.Join(pl, ",")), params, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return nil, nil, err
		}
		for _, z := range zrows {
			inKeeper[key{h, jstr(z, "name")}] = true
		}
	}
	for i := range hits {
		k := key{hits[i].Replica, hits[i].Part}
		hits[i].Age = age[k]
		hits[i].InKeeper = inKeeper[k]
	}
	return hits, ans, nil
}

// FetchesPending reports whether a live replica of the shard has GET_PART
// entries for the day partition (a committed part it has not fetched yet).
func (b *HTTPBackend) FetchesPending(ctx context.Context, day int, shard int) (bool, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return false, err
	}
	sql := fmt.Sprintf(`SELECT count() AS c FROM clusterAllReplicas(%s, system.replication_queue) `+
		`WHERE database = %s AND table = %s AND type = 'GET_PART' AND startsWith(new_part_name, %s) AND _shard_num = %d`,
		sqlStr(cluster), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable), sqlStr(strconv.Itoa(day)+"_"), shard+1)
	rows, _, err := b.selectJSON(ctx, sql, b.lookupParams(sql), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return false, err
	}
	return len(rows) == 1 && jint(rows[0], "c") > 0, nil
}
