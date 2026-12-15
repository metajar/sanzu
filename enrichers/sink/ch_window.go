package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// The window-edge guard's reads (WindowBackend, window.go).

// logHosts translates the shard's replicas to hostName() values for a query_log filter; ok is false when
// one of them has not answered an identity read (its logs cannot be told apart).
func (b *HTTPBackend) logHosts(ctx context.Context, replicas []string) (in string, n int, ok bool, err error) {
	hn, omitted, err := b.hostNames(ctx, replicas)
	if err != nil || len(omitted) > 0 || len(hn) == 0 {
		return "", 0, false, err
	}
	var q []string
	for _, h := range hn {
		q = append(q, sqlStr(h))
	}
	return strings.Join(q, ","), len(hn), true, nil
}

// UnitsUsed reads system.query_log on the shard's replicas (an INSERT into the Distributed table is logged
// on its initiator and, forwarded, on the shard's replica that took it: the latter carries the token too):
// per partition, the highest unit index of the day's unit tokens. Each replica answers with one row (an
// aggregate), so a replica that did not answer is seen.
func (b *HTTPBackend) UnitsUsed(ctx context.Context, topic string, day int, replicas []string, since time.Time) (map[int32]int, bool, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, false, err
	}
	hosts, nHosts, ok, err := b.logHosts(ctx, replicas)
	if err != nil || !ok {
		return nil, false, err
	}
	rows, _, err := b.selectJSON(ctx, unitsUsedSQL(cluster, topic, day, since, hosts), b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]bool{}
	out := map[int32]int{}
	for _, r := range rows {
		answered[jstr(r, "h")] = true
		var ps, us []json.Number
		if json.Unmarshal(r["ps"], &ps) != nil || json.Unmarshal(r["us"], &us) != nil || len(ps) != len(us) {
			return nil, false, fmt.Errorf("sink: reading the unit tokens INSERTs used: unexpected row %s %s", r["ps"], r["us"])
		}
		for i := range ps {
			p, err1 := ps[i].Int64()
			u, err2 := us[i].Int64()
			if err1 != nil || err2 != nil {
				return nil, false, fmt.Errorf("sink: reading the unit tokens INSERTs used: unexpected row %s %s", r["ps"], r["us"])
			}
			if m, ok := out[int32(p)]; !ok || int(u) > m {
				out[int32(p)] = int(u)
			}
		}
	}
	return out, len(answered) >= nHosts, nil
}

// TokenUse reads the INSERTs under one token from system.query_log on the shard's replicas.
func (b *HTTPBackend) TokenUse(ctx context.Context, token string, day int, replicas []string) (TokenUse, bool, bool, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return TokenUse{}, false, false, err
	}
	hosts, nHosts, ok, err := b.logHosts(ctx, replicas)
	if err != nil || !ok {
		return TokenUse{}, false, false, err
	}
	rows, _, err := b.selectJSON(ctx, tokenUseSQL(cluster, token, hosts), b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return TokenUse{}, false, false, err
	}
	var use TokenUse
	used := false
	for _, r := range rows {
		if jint(r, "n") == 0 {
			continue
		}
		lo, hi := time.Unix(jint(r, "lo"), 0), time.Unix(jint(r, "hi"), 0)
		if !used || lo.Before(use.First) {
			use.First = lo
		}
		if !used || hi.After(use.Last) {
			use.Last = hi
		}
		used = true
	}
	return use, used, len(rows) >= nHosts, nil
}

// DedupEdges reads each table's deduplication records on the shard from Keeper
// (<zookeeper_path>/deduplication_hashes, the path a replica of the shard reports in system.replicas).
func (b *HTTPBackend) DedupEdges(ctx context.Context, shard int) ([]DedupEdge, error) {
	tables, zk, err := b.dedupPaths(ctx, shard)
	if err != nil {
		return nil, err
	}
	params := b.lookupParams("")
	tmo := b.cfg.LookupTimeout + 2*time.Second
	window := b.countWindow()
	var out []DedupEdge
	for _, t := range tables {
		p := zk[t]
		rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT count() AS n, toUnixTimestamp(min(ctime)) AS lo, toUnixTimestamp(max(ctime)) AS hi, `+
			`if(count() >= %d, toUnixTimestamp(arrayElement(arrayReverseSort(groupArray(ctime)), %d)), 0) AS nth `+
			`FROM system.zookeeper WHERE path = %s`, window, window, sqlStr(p+"/deduplication_hashes")), params, tmo)
		if err != nil {
			return nil, err
		}
		if len(rows) != 1 {
			return nil, fmt.Errorf("sink: reading the deduplication records of %s: %d rows", t, len(rows))
		}
		e := DedupEdge{Table: t, Count: int(jint(rows[0], "n"))}
		if e.Count > 0 {
			e.Oldest, e.Newest = time.Unix(jint(rows[0], "lo"), 0), time.Unix(jint(rows[0], "hi"), 0)
			if nth := jint(rows[0], "nth"); nth > 0 {
				e.NthNewest = time.Unix(nth, 0)
			}
		}
		out = append(out, e)
	}
	return out, nil
}

var _ WindowBackend = (*HTTPBackend)(nil)
var _ SpanBackend = (*HTTPBackend)(nil)

// unitsUsedSQL: UnitsUsed's query; hosts is the hostName() filter (a SQL list). Columns: the sink's grant on
// system.query_log (query_id, initial_query_id, type, event_date, event_time, Settings); only INSERTs carry
// an insert_deduplication_token.
func unitsUsedSQL(cluster, topic string, day int, since time.Time, hosts string) string {
	when := "event_date >= today() - 2"
	if !since.IsZero() {
		when = fmt.Sprintf("event_date >= toDate(toDateTime(%d)) AND event_time >= toDateTime(%d)", since.Unix(), since.Unix())
	}
	return fmt.Sprintf(`SELECT h, m.1 AS ps, m.2 AS us FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, maxMap([toInt32(g[1])], [toInt32(g[2])]) AS m FROM (`+
		`SELECT extractGroups(substring(Settings['insert_deduplication_token'], %d), %s) AS g FROM system.query_log `+
		`WHERE %s AND startsWith(Settings['insert_deduplication_token'], %s) AND length(g) = 2)`+
		`)) WHERE h IN (%s)`,
		sqlStr(cluster), len(topic)+2, sqlStr(fmt.Sprintf(`^(\d+):d%d:u(\d+):s\d+$`, day)), when, sqlStr(topic+":"), hosts)
}

// tokenUseSQL: TokenUse's query.
func tokenUseSQL(cluster, token, hosts string) string {
	return fmt.Sprintf(`SELECT h, n, lo, hi FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, count() AS n, toUnixTimestamp(min(event_time)) AS lo, toUnixTimestamp(max(event_time)) AS hi `+
		`FROM system.query_log WHERE event_date >= today() - 2 AND Settings['insert_deduplication_token'] = %s`+
		`)) WHERE h IN (%s)`, sqlStr(cluster), sqlStr(token), hosts)
}

// dedupTables: the tables whose deduplication records must match raw's: LocalTable and every table a
// materialized view on it writes to (read from system.tables: the views depending on LocalTable and their TO
// targets, so a rollup missing from rollup_tables, such as the distinct-address sketches, is included), plus
// RollupTables. The views' targets are read once; a failed read falls back to RollupTables.
func (b *HTTPBackend) dedupTables(ctx context.Context) []string {
	b.tmu.Lock()
	defer b.tmu.Unlock()
	if b.targets == nil {
		rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT extract(create_table_query, ' TO ([A-Za-z0-9_]+\\.[A-Za-z0-9_]+)') AS target `+
			`FROM system.tables WHERE database = %s AND name IN (SELECT arrayJoin(dependencies_table) FROM system.tables WHERE database = %s AND name = %s)`,
			sqlStr(b.cfg.Database), sqlStr(b.cfg.Database), sqlStr(b.cfg.LocalTable)), b.lookupParams(""), b.cfg.LookupTimeout)
		if err != nil {
			return append([]string{b.cfg.LocalTable}, b.cfg.RollupTables...)
		}
		b.targets = []string{}
		for _, r := range rows {
			db, t, ok := strings.Cut(jstr(r, "target"), ".")
			if ok && db == b.cfg.Database && t != "" {
				b.targets = append(b.targets, t)
			}
		}
	}
	seen := map[string]bool{b.cfg.LocalTable: true}
	out := []string{b.cfg.LocalTable}
	for _, t := range append(append([]string{}, b.cfg.RollupTables...), b.targets...) {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

// countWindow: replicated_deduplication_window as Check read it; unknown: the server default (the smallest
// window gives the latest count edge and the shortest span: cautious).
func (b *HTTPBackend) countWindow() int64 {
	if w := b.window.Load(); w > 0 {
		return w
	}
	return 10000
}

// dedupPaths: the tables whose deduplication records the guards read (raw and every view target) and the
// Keeper path of each on the shard.
func (b *HTTPBackend) dedupPaths(ctx context.Context, shard int) ([]string, map[string]string, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, nil, err
	}
	tables := b.dedupTables(ctx)
	var tl []string
	for _, t := range tables {
		tl = append(tl, sqlStr(t))
	}
	zrows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT hostName() AS h, table AS t, zookeeper_path AS p FROM clusterAllReplicas(%s, system.replicas) `+
		`WHERE database = %s AND table IN (%s)`, sqlStr(cluster), sqlStr(b.cfg.Database), strings.Join(tl, ",")), b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	zk := map[string]string{}
	for _, r := range zrows {
		rep, err := b.replica(ctx, jstr(r, "h"))
		if err != nil {
			return nil, nil, err
		}
		if rep.shard != shard+1 {
			continue
		}
		t, p := jstr(r, "t"), jstr(r, "p")
		if old, ok := zk[t]; ok && old != p {
			return nil, nil, fmt.Errorf("sink: %s has two Keeper paths on shard %d (%s, %s)", t, shard+1, old, p)
		}
		zk[t] = p
	}
	for _, t := range tables {
		if _, ok := zk[t]; !ok {
			return nil, nil, fmt.Errorf("sink: no replica of shard %d reported the Keeper path of %s", shard+1, t)
		}
	}
	return tables, zk, nil
}

// DedupStats reads the stat of each table's deduplication_hashes node (SpanBackend): one Keeper read per
// table, no listing of the records.
func (b *HTTPBackend) DedupStats(ctx context.Context, shard int) ([]DedupStat, error) {
	tables, zk, err := b.dedupPaths(ctx, shard)
	if err != nil {
		return nil, err
	}
	var pl []string
	for _, t := range tables {
		pl = append(pl, sqlStr(zk[t]))
	}
	rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT path AS p, numChildren AS n, cversion AS cv FROM system.zookeeper `+
		`WHERE path IN (%s) AND name = 'deduplication_hashes'`, strings.Join(pl, ",")), b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, err
	}
	byPath := map[string][2]int64{}
	for _, r := range rows {
		byPath[jstr(r, "p")] = [2]int64{jint(r, "n"), jint(r, "cv")}
	}
	window := int(b.countWindow())
	var out []DedupStat
	for _, t := range tables {
		v, ok := byPath[zk[t]]
		if !ok {
			return nil, fmt.Errorf("sink: %s has no deduplication_hashes node under %s on shard %d", t, zk[t], shard+1)
		}
		out = append(out, DedupStat{Table: t, Records: int(v[0]), Created: (v[1] + v[0]) / 2, Window: window})
	}
	return out, nil
}
