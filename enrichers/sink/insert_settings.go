package sink

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"
)

// What exactly-once depends on is sent with every INSERT, so a profile without it (another user, a hand-written
// users.xml, a server upgrade that changes a default) changes nothing. A profile can still forbid a setting: the
// start-up check sends the same ones with SELECT 1, which stores nothing, and the sink refuses to start.

// fenceSettings: an INSERT that is sent again is dropped, in raw and in every rollup, and returns only when it is stored.
var fenceSettings = map[string]string{
	// over insert_deduplicate and async_insert_deduplicate, whatever their values
	"deduplicate_insert": "enable",
	// a rollup push deduplicates by the block's derived token: an identical re-send is safe and can heal a rollup
	"deduplicate_blocks_in_dependent_materialized_views": "1",
	// 0: the INSERT into the Distributed table returns before its rows are on the shard, and Kafka's offset is committed
	"distributed_foreground_insert": "1",
	// 1: an INSERT whose push to a rollup failed returns OK, and the rollup stays short without an error anywhere
	"materialized_views_ignore_errors": "0",
}

// logSettings: every INSERT is in system.query_log on the server that takes it and on the one it is forwarded to, with
// its token (Settings). The INSERT history (history.go), the outcome of a claim that stays invisible, the heal and the
// start-up check of the shard layout read it.
var logSettings = map[string]string{
	"log_queries":                       "1",
	"log_query_settings":                "1",
	"log_queries_min_type":              "QUERY_START",
	"log_queries_min_query_duration_ms": "0",
	"log_queries_probability":           "1",
}

// setInsertSettings adds every setting that an INSERT must carry.
func setInsertSettings(v url.Values) {
	for _, m := range []map[string]string{insertBlockSettings, fenceSettings, logSettings} {
		for k, val := range m {
			v.Set(k, val)
		}
	}
}

// checkInsertSettings sends what every INSERT carries with SELECT 1. Each server has its own users.xml, so every URL is
// asked; one that does not answer is left out (the other checks need one that does). A profile that has a setting readonly
// or constrained to the value the sink sends is accepted by ClickHouse. Two must stay free, because the sink's reads send
// other values: log_queries_min_query_duration_ms and max_execution_time. The reads before this check fail on those, with
// ClickHouse's name of the setting too.
func (b *HTTPBackend) checkInsertSettings(ctx context.Context) error {
	v := url.Values{}
	setInsertSettings(v)
	v.Set("insert_deduplication_token", "sanzu-sink-check")
	v.Set("insert_shard_id", "1")
	v.Set("max_execution_time", secs(b.cfg.InsertTimeout))
	for _, u := range b.cfg.URLs {
		_, err := b.once(ctx, u, v, []byte("SELECT 1"), b.cfg.LookupTimeout)
		var ce *CHError
		if errors.As(err, &ce) && ce.Code != 0 {
			return fmt.Errorf("sink: Connect does not start: %s does not accept a setting that every INSERT must carry (ClickHouse names it): %w. "+
				"Let the profile of user %s change it, or give it there the value the sink sends: %s", u, err, b.cfg.User, settingsText())
		}
	}
	return ctx.Err()
}

func settingsText() string {
	var out []string
	for _, m := range []map[string]string{insertBlockSettings, fenceSettings, logSettings} {
		for k, val := range m {
			out = append(out, k+"="+val)
		}
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}

// The logs themselves. No setting of an INSERT helps where the server has no query_log or part_log (removed from its
// configuration).
var (
	logsWait  = 30 * time.Second // a server creates its log tables with the first flush (7.5 s): a fresh one gets this long
	logsPoll  = 2 * time.Second
	logsFresh = 10 * time.Minute
)

// checkLogs looks at system.query_log and system.part_log on every replica that answers.
//
// Missing: refuse. Without them the sink cannot see that an INSERT used a unit whose rows are not in raw (a commit that
// shows late, rows lost with a disk): it would use the unit again and ClickHouse drop the new rows as a repetition; and a
// claim that stays invisible would hold for ever. The query of this check is logged itself, so on a fresh server the
// tables appear while it waits, and Connect tries again after a refusal.
//
// There but without a row of the last minutes, although this check was just logged: WARN. The log may only be flushed
// late (a longer flush interval, a full queue), and that must not stop the ingestion.
func (b *HTTPBackend) checkLogs(ctx context.Context) (warning string, err error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return "", err
	}
	v := b.lookupParams("")
	for k, val := range logSettings {
		v.Set(k, val)
	}
	read := func(sql string, bad func(n int64) bool) (out []string, err error) {
		rows, _, err := b.selectJSON(ctx, sql, v, b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			for _, t := range []string{"query_log", "part_log"} {
				if _, ok := r[t]; ok && bad(jint(r, t)) {
					out = append(out, "system."+t+" on "+jstr(r, "h"))
				}
			}
		}
		sort.Strings(out)
		return out, nil
	}
	missing := fmt.Sprintf(`SELECT h, query_log, part_log FROM clusterAllReplicas(%s, view(SELECT hostName() AS h, countIf(name = 'query_log') AS query_log, `+
		`countIf(name = 'part_log') AS part_log FROM system.tables WHERE database = 'system' AND name IN ('query_log', 'part_log')))`, sqlStr(cluster))
	age := fmt.Sprintf(`SELECT h, toUnixTimestamp(now()) - max(q) AS query_log, toUnixTimestamp(now()) - max(p) AS part_log FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, toInt64(toUnixTimestamp(max(event_time))) AS q, toInt64(0) AS p FROM system.query_log WHERE event_date >= today() - 1 `+
		`UNION ALL SELECT hostName() AS h, toInt64(0) AS q, toInt64(toUnixTimestamp(max(event_time))) AS p FROM system.part_log WHERE event_date >= today() - 1)) GROUP BY h`, sqlStr(cluster))
	end := time.Now().Add(logsWait)
	for {
		gone, err := read(missing, func(n int64) bool { return n == 0 })
		if err != nil {
			return "", fmt.Errorf("sink: looking for system.query_log and system.part_log: %w", err)
		}
		var old []string
		if len(gone) == 0 {
			if old, err = read(age, func(n int64) bool { return n > int64(logsFresh/time.Second) }); err != nil {
				return "", fmt.Errorf("sink: reading system.query_log and system.part_log: %w", err)
			}
			if len(old) == 0 {
				return "", nil
			}
		}
		if time.Now().After(end) {
			if len(gone) > 0 {
				return "", fmt.Errorf("sink: Connect does not start: there is no %s. Exactly-once needs both logs on every server: without them rows can be lost or a partition can stop for good. "+
					"Put them into the server's configuration (clickhouse/config/server/config.d/sanzu.xml has them). On a server that has just started this ends by itself", strings.Join(gone, ", no "))
			}
			return fmt.Sprintf("nothing was written in the last %s to %s, although this check was: is the log still in the server's configuration? Without it rows can be lost or a partition can stop for good", logsFresh, strings.Join(old, ", ")), nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(logsPoll):
		}
	}
}

// checkReplication: with internal_replication 0 the Distributed table sends an INSERT to every replica of the shard
// instead of to one. Neither Docker nor the chart does that with two or more replicas (the operator writes 0 for a shard
// with one, where it means nothing), so it is a cluster definition edited by hand: a warning, no refusal. Raw stays right
// (each replica gets the same token; tried on 26.8.55.16). For the rollups that is not shown: it needs two servers, since
// a push is deduplicated by the name of its view.
func (b *HTTPBackend) checkReplication(ctx context.Context) (warning string, err error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return "", err
	}
	rows, _, err := b.selectJSON(ctx, "SELECT shard_num AS s, count() AS n FROM system.clusters WHERE internal_replication = 0 AND cluster = "+sqlStr(cluster)+
		" GROUP BY s HAVING count() > 1 ORDER BY s", url.Values{}, b.cfg.LookupTimeout)
	if err != nil {
		return "", fmt.Errorf("sink: reading internal_replication from system.clusters: %w", err)
	}
	var shards []string
	for _, r := range rows {
		if n := jint(r, "s"); n > 0 {
			shards = append(shards, fmt.Sprint(n))
		}
	}
	if len(shards) == 0 {
		return "", nil
	}
	return fmt.Sprintf("internal_replication is false in cluster %s for shards %s, which have two or more replicas: every INSERT goes to each replica. What that does to exactly-once is not worked out. Set it to true", cluster, strings.Join(shards, ", ")), nil
}
