package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var _ FinishedBackend = (*HTTPBackend)(nil)

// FinishedUnits reads system.query_log on every server of the cluster. An INSERT is logged where it was sent and,
// forwarded by the Distributed table, on the replica that took it, with the token in both. The server it was sent
// to, often one of another shard, can be the only one left that has the entry.
// Its QueryFinish says that the INSERT finished on the target shard, because distributed_foreground_insert is 1.
// internal_replication is true where a shard has two or more replicas (Docker, the chart); the operator writes false for
// one with a single replica, where it changes nothing. In any case the entry
// proves that the unit was used, so the worst it can cause is a hold, not a wrong row.
// The shard is the one the token names (s<shard>of<S>), never that of the server that logged it.
// Each server answers with one row (an aggregate), so one that did not answer is seen, and named in silent: the
// history reads what it missed again when it answers, whichever shard it is of.
func (b *HTTPBackend) FinishedUnits(ctx context.Context, q FinishedQuery) (units []FinishedUnit, silent []string, err error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows, _, err := b.selectJSON(ctx, finishedUnitsSQL(cluster, q), b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, nil, err
	}
	answered := map[string]bool{}
	for _, r := range rows {
		answered[jstr(r, "h")] = true
		var us []string
		if err := json.Unmarshal(r["us"], &us); err != nil {
			return nil, nil, fmt.Errorf("sink: reading the units of finished INSERTs: %w", err)
		}
		for _, u := range us {
			var n [5]uint64 // day, partition, generation, 1 + the highest index that finished (0: none), the lowest index
			f := strings.Split(u, ":")
			ok := len(f) == len(n)
			for i := 0; ok && i < len(n); i++ {
				n[i], err = strconv.ParseUint(f[i], 10, 32)
				ok = err == nil
			}
			if !ok {
				return nil, nil, fmt.Errorf("sink: reading the units of finished INSERTs: unexpected value %q", u)
			}
			units = append(units, FinishedUnit{Day: int(n[0]), Partition: int32(n[1]), Gen: uint32(n[2]), Index: int(n[3]) - 1, Lowest: int(n[4])})
		}
	}
	names, omitted, err := b.hostNames(ctx, q.Replicas)
	if err != nil {
		return nil, nil, err
	}
	for _, host := range q.Replicas { // names: of those that are not omitted, in the same order
		if !omitted[host] {
			name := names[0]
			if names = names[1:]; answered[name] {
				continue
			}
		}
		silent = append(silent, host)
	}
	return units, silent, nil
}

// finishedUnitsSQL reads the columns the sink's user is granted on system.query_log. Only INSERTs carry an
// insert_deduplication_token. The filter on type also halves the rows whose Settings map is read, which is
// nearly all of the query's cost. INSERTs that failed are read for the lowest index alone: one whose answer was an
// error may have committed, and then no INSERT that finished has its index.
func finishedUnitsSQL(cluster string, q FinishedQuery) string {
	re := fmt.Sprintf(`^(\d+):d(\d{8}):g(\d+):u(\d+):s%dof%d$`, q.Shard+1, q.Shards)
	return fmt.Sprintf(`SELECT h, us FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, groupArray(concat(d, ':', p, ':', gn, ':', toString(nx), ':', toString(lo))) AS us FROM (`+
		`SELECT g[2] AS d, g[1] AS p, g[3] AS gn, maxIf(toUInt64(g[4]) + 1, fin) AS nx, min(toUInt64(g[4])) AS lo FROM (`+
		`SELECT extractGroups(substring(Settings['insert_deduplication_token'], %d), %s) AS g, type = 'QueryFinish' AS fin FROM system.query_log `+
		`WHERE type != 'QueryStart' AND event_date >= toDate(toDateTime(%d)) AND event_time >= toDateTime(%d) AND event_time < toDateTime(%d) `+
		`AND startsWith(Settings['insert_deduplication_token'], %s) AND length(g) = 4) GROUP BY d, p, gn)`+
		`))`,
		sqlStr(cluster), len(q.Topic)+2, sqlStr(re), q.Since.Unix(), q.Since.Unix(), q.Until.Unix(), sqlStr(q.Topic+":"))
}
