package main

// Rollup keys: enricher outputs flagged `rollup` become key columns of
// flows_{1m,5m,1h}_local. The core SELECT and key list below are the single
// source of truth in Go; TestRollupCoreMatchesMigrations checks them against
// 0100-0102, so a change to one without the other fails.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/metajar/sanzu/enrichers/sdk"
)

type rollupTable struct {
	suffix string // 1m, 5m, 1h
	bucket string // the time_received expression of the MV
}

var rollupTables = []rollupTable{
	{"1m", "toStartOfMinute(time_received)"},
	{"5m", "toStartOfFiveMinute(time_received)"},
	{"1h", "toStartOfHour(time_received)"},
}

// rollupCoreSelect is the dimension list of the MV SELECT (after the bucketed
// time_received) and of its GROUP BY, as in 0100-0102.
const rollupCoreSelect = `    sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status`

// rollupCoreOrderBy is the sorting key of the rollup tables in 0100-0102.
const rollupCoreOrderBy = `time_received, exporter_address, in_if_index, out_if_index,
          sampling_rate, flow_type, exporter_name, exporter_site, exporter_role,
          in_if_name, in_if_description, in_if_boundary,
          out_if_name, out_if_description, out_if_boundary, in_if_speed, out_if_speed,
          src_as, dst_as, src_country, dst_country,
          src_net_name, src_net_site, src_net_role, src_net_tenant,
          dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
          ip_version, proto, tcp_flags, ip_tos, forwarding_status`

// rollupSelect renders the MV query for one table with the given extra key columns.
func rollupSelect(t rollupTable, extra []string) string {
	dims := rollupCoreSelect
	if len(extra) > 0 {
		dims += ",\n    " + strings.Join(extra, ", ")
	}
	return fmt.Sprintf(`SELECT
    %s AS time_received,
%s,
    sum(bytes) AS bytes,
    sum(packets) AS packets,
    count() AS flow_count
FROM sanzu.flows_local
GROUP BY
    time_received, %s`, t.bucket, dims, strings.TrimLeft(dims, " "))
}

// rollupColumn is a rollup key column as the migrations know it.
type rollupColumn struct{ name, typ string }

// migratedRollupColumns lists, in migration order, the columns the 03xx
// migrations already added to the flows_1m_local key.
func migratedRollupColumns(root string, files map[string]int) ([]rollupColumn, error) {
	names := make([]string, 0, len(files))
	for f, n := range files {
		if n >= 300 && n <= 399 {
			names = append(names, f)
		}
	}
	slices.Sort(names)
	var out []rollupColumn
	for _, f := range names {
		data, err := os.ReadFile(filepath.Join(root, "clickhouse", "migrations", f))
		if err != nil {
			return nil, err
		}
		table := ""
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "--") {
				continue
			}
			if m := alterRe.FindStringSubmatch(line); m != nil {
				table = m[1]
			}
			if m := addColRe.FindStringSubmatch(line); m != nil && table == "sanzu.flows_1m_local" {
				out = append(out, rollupColumn{m[1], m[2]})
			}
		}
	}
	return out, nil
}

// rollupMigration returns the migration that adds the flagged outputs missing
// from the rollup tables, or nil when there are none.
func rollupMigration(number int, infos []sdk.Info, have []rollupColumn) ([]byte, error) {
	var add []rollupColumn
	for _, in := range infos {
		for _, c := range in.Columns {
			if !c.Rollup {
				continue
			}
			if i := slices.IndexFunc(have, func(h rollupColumn) bool { return h.name == c.Name }); i >= 0 {
				if have[i].typ != c.CHType {
					return nil, fmt.Errorf("rollup column %s is %s in the migrations but %s in the %s enricher: changing a type needs a hand-written migration (or rename the field)", c.Name, have[i].typ, c.CHType, in.Name)
				}
				continue
			}
			add = append(add, rollupColumn{c.Name, c.CHType})
		}
	}
	if len(add) == 0 {
		return nil, nil
	}
	all := slices.Clone(have)
	all = append(all, add...)
	var keys, order []string
	for _, c := range all {
		keys = append(keys, c.name)
	}
	order = append([]string{rollupCoreOrderBy}, keys...)

	var b bytes.Buffer
	fmt.Fprintf(&b, "-- %04d: enricher outputs as rollup keys (written by `sanzu-enrich gen`). Additive only.\n", number)
	b.WriteString(`-- Each flows_{1m,5m,1h}_local gets the columns appended to its sorting key; the Distributed
-- tables get the columns; every replica is then checked to have them; only then is each MV
-- replaced in place (ALTER ... MODIFY QUERY, never dropped), then renamed away and back in one
-- statement so that its pushes are deduplicated as after a restart (the ALTER alone leaves
-- re-sent blocks counted twice in the rollups once a replica restarts). STOP CONNECT while this
-- runs (docs/enrichers.md#outputs-as-rollup-keys): an INSERT starting within a rename (~0.2 ms
-- per view) skips that view, and one landing between MODIFY QUERY and the rename and re-sent
-- later counts twice there (SanzuRollupMismatch, then a rebuild from raw).
-- Rows around the change may carry the empty value for the new keys (rows the old MV wrote
-- before the swap, rows already stored); totals stay exact, only the split by the new key is
-- partial for them. alter_sync = 2 makes every ALTER wait for all replicas: a replica must not
-- apply its MODIFY QUERY before it has the columns, or every INSERT on it fails its MV push.
-- Re-running is harmless: ADD COLUMN IF NOT EXISTS, and MODIFY ORDER BY / MODIFY QUERY / the
-- rename to the state already in place change nothing. See docs/rollups.md and
-- docs/benchmarks/enricher-rollups.md#mv-dedup-after-alter.

SET alter_sync = 2;
SET distributed_ddl_task_timeout = 900;
`)
	for _, t := range rollupTables {
		fmt.Fprintf(&b, "\nALTER TABLE sanzu.flows_%s_local ON CLUSTER '{cluster}'\n", t.suffix)
		for _, c := range add {
			fmt.Fprintf(&b, "    ADD COLUMN IF NOT EXISTS %s %s,\n", c.name, c.typ)
		}
		fmt.Fprintf(&b, "    MODIFY ORDER BY (%s);\n", strings.Join(order, ", "))
		fmt.Fprintf(&b, "\nALTER TABLE sanzu.flows_%s ON CLUSTER '{cluster}'\n", t.suffix)
		for i, c := range add {
			end := ","
			if i == len(add)-1 {
				end = ";"
			}
			fmt.Fprintf(&b, "    ADD COLUMN IF NOT EXISTS %s %s%s\n", c.name, c.typ, end)
		}
	}
	// Fail (migrate.sh stops) unless every replica has every new column in the key of
	// every rollup table.
	var quoted []string
	for _, c := range add {
		quoted = append(quoted, "'"+c.name+"'")
	}
	fmt.Fprintf(&b, `
SELECT throwIf(count() != (SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster')) * %d * %d,
    'rollup columns are not yet on every replica: not replacing the materialized views')
FROM clusterAllReplicas('{cluster}', system.columns)
WHERE database = 'sanzu' AND table IN ('flows_1m_local', 'flows_5m_local', 'flows_1h_local')
  AND name IN (%s) AND is_in_sorting_key;
`, len(rollupTables), len(add), strings.Join(quoted, ", "))
	for _, t := range rollupTables {
		fmt.Fprintf(&b, "\nALTER TABLE sanzu.flows_%s_mv ON CLUSTER '{cluster}'\nMODIFY QUERY\n%s;\n", t.suffix, rollupSelect(t, keys))
		// Any ALTER on a materialized view makes the server name it by UUID in the
		// deduplication token of its pushes until the next restart, which names it by
		// database.table again: a block re-sent across that difference (another replica,
		// a restart) is counted twice in the rollup. Renaming the view away and back
		// re-registers it by name right away, the form every restart, CREATE and ATTACH
		// use. See docs/benchmarks/enricher-rollups.md#mv-dedup-after-alter.
		fmt.Fprintf(&b, "\nRENAME TABLE sanzu.flows_%[1]s_mv TO sanzu.flows_%[1]s_mv_%04[2]d, sanzu.flows_%[1]s_mv_%04[2]d TO sanzu.flows_%[1]s_mv\n    ON CLUSTER '{cluster}';\n", t.suffix, number)
	}
	return b.Bytes(), nil
}

var errRollupRange = errors.New("the enricher migration range 0300-0399 is full")
