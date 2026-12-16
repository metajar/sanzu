package sink

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// The span guard's reads (WindowBackend, SpanBackend; span.go).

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

// sketchTables: the shipped view targets that rollup_tables does not name by default.
var sketchTables = []string{"flows_distinct_5m_local", "flows_distinct_1h_local"}

// judgedTables: the view targets whose parts are compared with raw's. required: rollup_tables and the shipped sketches;
// each gets a part from every INSERT, so a missing one means something. optional: the target of a view of the
// operator's own; its WHERE may let no row of an INSERT through, so a missing part there means nothing.
func (b *HTTPBackend) judgedTables(ctx context.Context) (required, optional []string) {
	for _, t := range b.dedupTables(ctx)[1:] {
		if slices.Contains(b.cfg.RollupTables, t) || slices.Contains(sketchTables, t) {
			required = append(required, t)
		} else {
			optional = append(optional, t)
		}
	}
	return required, optional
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
