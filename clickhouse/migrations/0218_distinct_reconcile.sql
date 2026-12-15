-- 0218: reconciliation of the distinct-address sketches (0211) with raw. 0201/0202 compare flows_1m, flows_5m
-- and flows_1h only; this is the same check for flows_distinct_5m and flows_distinct_1h, the other two tables
-- the views on flows_local write to. Both feed SanzuRollupMismatch.
--
-- Per closed hour and exporter: the distinct source and destination addresses from raw (uniqCombined64(14)) and
-- from the merged states of the sketch table. The same function at the same precision over the same rows gives
-- the same number, so any difference is a difference in the rows. differing_exporters counts the exporters
-- that differ, and differs is that count > 0; the sums over the exporters are recorded to show the size and the
-- direction only (one exporter short and another over can cancel in them).
-- What it cannot see, because a sketch is a set: a block pushed twice (it changes nothing, the sketch is
-- still right), and a lost block whose addresses the exporter also had elsewhere in that hour. The
-- additive rollups (0201/0202) show those.
--
-- A table and a view of their own, so that reading the address columns (much larger than bytes and packets)
-- can fail or be slow without stopping the check of the additive rollups. Same hours as 0202. The view runs
-- every 15 minutes too, 10 minutes after the quarter hour: hours close at 10 past, and the two views do not
-- scan raw at the same moment.
--
-- checks_from: the sketches hold nothing from before 0211, so on an upgrade the older hours would all differ.
-- Only hours that start at or after checks_from are compared: the time of the first check on this replica,
-- or 1970 if raw was still empty then (a fresh install). Every row carries it, so it outlives the TTL.
-- Each check also writes a row for hour 1970-01-01 per sketch, with nothing to compare: the newest check_time
-- shows that the checks run even while there is no hour to check.

CREATE TABLE IF NOT EXISTS sanzu.distinct_reconcile ON CLUSTER '{cluster}'
(
    check_time        DateTime64(3),
    replica           LowCardinality(String),
    hour              DateTime,
    rollup            LowCardinality(String),
    raw_src_addrs     UInt64,
    raw_dst_addrs     UInt64,
    rollup_src_addrs  UInt64,
    rollup_dst_addrs  UInt64,
    differing_exporters UInt64,
    checks_from       DateTime,
    differs           UInt8 ALIAS differing_exporters > 0
)
ENGINE = MergeTree
ORDER BY (hour, rollup, check_time)
TTL toDateTime(check_time) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.distinct_reconcile_mv ON CLUSTER '{cluster}'
REFRESH EVERY 15 MINUTE OFFSET 10 MINUTE APPEND TO sanzu.distinct_reconcile
AS WITH
    -- (checks_from, hours). One scalar subquery, evaluated once per refresh, so that hours[N] below is a
    -- constant and the primary keys prune. The hours of 0202 (3 recent, 1 rotating, 1 at 48 hours, up to 12
    -- still differing) without those before checks_from. An index past the end reads as 1970-01-01: the range
    -- of that hour is empty unless raw holds flows stamped 1970. Those would be read and recorded under
    -- hour 1970, which nothing looks at (every reader takes the last 6 days only).
    (
        SELECT (c, arrayFilter(h -> h >= c, arrayConcat(
            [last_closed - INTERVAL 2 HOUR, last_closed - INTERVAL 1 HOUR, last_closed],
            [last_closed - toIntervalHour(3 + intDiv(toUnixTimestamp(now()), 900) % 45)],
            [last_closed - INTERVAL 48 HOUR],
            (
                SELECT groupArray(h) FROM
                (
                    SELECT h FROM
                    (
                        SELECT hour AS h, argMax(differs, check_time) AS d, max(check_time) AS t
                        FROM sanzu.distinct_reconcile
                        WHERE hour >= now() - INTERVAL 6 DAY
                        GROUP BY hour, rollup
                    )
                    WHERE d
                    GROUP BY h
                    ORDER BY min(t), h
                    LIMIT 12
                )
            ))))
        FROM
        (
            SELECT toStartOfHour(now() - INTERVAL 10 MINUTE) - INTERVAL 1 HOUR AS last_closed,
                   if(count() > 0, min(checks_from),
                      if((SELECT count() FROM sanzu.flows_local) = 0, toDateTime(0), now())) AS c
            FROM sanzu.distinct_reconcile
        )
    ) AS checked,
    checked.1 AS first_hour,
    checked.2 AS hours
SELECT
    now64(3) AS check_time,
    hostName() AS replica,
    hour,
    rollup,
    sum(xrs) AS raw_src_addrs,
    sum(xrd) AS raw_dst_addrs,
    sum(xus) AS rollup_src_addrs,
    sum(xud) AS rollup_dst_addrs,
    countIf(xrs != xus OR xrd != xud) AS differing_exporters,
    first_hour AS checks_from
FROM
(
    SELECT hour, rollup, e, sum(rs) AS xrs, sum(rd) AS xrd, sum(us) AS xus, sum(ud) AS xud
    FROM
    (
        SELECT arrayJoin(arrayPushBack(hours, toDateTime(0))) AS hour, arrayJoin(['distinct_5m', 'distinct_1h']) AS `rollup`,
               toIPv6('::') AS e, 0 AS rs, 0 AS rd, 0 AS us, 0 AS ud
        UNION ALL
        SELECT hour, arrayJoin(['distinct_5m', 'distinct_1h']) AS `rollup`, e, s AS rs, d AS rd, 0 AS us, 0 AS ud
        FROM
        (
            SELECT toStartOfHour(time_received) AS hour, exporter_address AS e,
                   uniqCombined64(14)(src_addr) AS s, uniqCombined64(14)(dst_addr) AS d
            FROM sanzu.flows_local
            WHERE (time_received >= hours[1] AND time_received < hours[1] + INTERVAL 1 HOUR)
               OR (time_received >= hours[2] AND time_received < hours[2] + INTERVAL 1 HOUR)
               OR (time_received >= hours[3] AND time_received < hours[3] + INTERVAL 1 HOUR)
               OR (time_received >= hours[4] AND time_received < hours[4] + INTERVAL 1 HOUR)
               OR (time_received >= hours[5] AND time_received < hours[5] + INTERVAL 1 HOUR)
               OR (time_received >= hours[6] AND time_received < hours[6] + INTERVAL 1 HOUR)
               OR (time_received >= hours[7] AND time_received < hours[7] + INTERVAL 1 HOUR)
               OR (time_received >= hours[8] AND time_received < hours[8] + INTERVAL 1 HOUR)
               OR (time_received >= hours[9] AND time_received < hours[9] + INTERVAL 1 HOUR)
               OR (time_received >= hours[10] AND time_received < hours[10] + INTERVAL 1 HOUR)
               OR (time_received >= hours[11] AND time_received < hours[11] + INTERVAL 1 HOUR)
               OR (time_received >= hours[12] AND time_received < hours[12] + INTERVAL 1 HOUR)
               OR (time_received >= hours[13] AND time_received < hours[13] + INTERVAL 1 HOUR)
               OR (time_received >= hours[14] AND time_received < hours[14] + INTERVAL 1 HOUR)
               OR (time_received >= hours[15] AND time_received < hours[15] + INTERVAL 1 HOUR)
               OR (time_received >= hours[16] AND time_received < hours[16] + INTERVAL 1 HOUR)
               OR (time_received >= hours[17] AND time_received < hours[17] + INTERVAL 1 HOUR)
            GROUP BY hour, e
        )
        UNION ALL
        SELECT toStartOfHour(time_received) AS hour, 'distinct_5m' AS `rollup`, exporter_address AS e, 0 AS rs, 0 AS rd,
               uniqCombined64Merge(14)(src_addrs) AS us, uniqCombined64Merge(14)(dst_addrs) AS ud
        FROM sanzu.flows_distinct_5m_local
        WHERE (time_received >= hours[1] AND time_received < hours[1] + INTERVAL 1 HOUR)
           OR (time_received >= hours[2] AND time_received < hours[2] + INTERVAL 1 HOUR)
           OR (time_received >= hours[3] AND time_received < hours[3] + INTERVAL 1 HOUR)
           OR (time_received >= hours[4] AND time_received < hours[4] + INTERVAL 1 HOUR)
           OR (time_received >= hours[5] AND time_received < hours[5] + INTERVAL 1 HOUR)
           OR (time_received >= hours[6] AND time_received < hours[6] + INTERVAL 1 HOUR)
           OR (time_received >= hours[7] AND time_received < hours[7] + INTERVAL 1 HOUR)
           OR (time_received >= hours[8] AND time_received < hours[8] + INTERVAL 1 HOUR)
           OR (time_received >= hours[9] AND time_received < hours[9] + INTERVAL 1 HOUR)
           OR (time_received >= hours[10] AND time_received < hours[10] + INTERVAL 1 HOUR)
           OR (time_received >= hours[11] AND time_received < hours[11] + INTERVAL 1 HOUR)
           OR (time_received >= hours[12] AND time_received < hours[12] + INTERVAL 1 HOUR)
           OR (time_received >= hours[13] AND time_received < hours[13] + INTERVAL 1 HOUR)
           OR (time_received >= hours[14] AND time_received < hours[14] + INTERVAL 1 HOUR)
           OR (time_received >= hours[15] AND time_received < hours[15] + INTERVAL 1 HOUR)
           OR (time_received >= hours[16] AND time_received < hours[16] + INTERVAL 1 HOUR)
           OR (time_received >= hours[17] AND time_received < hours[17] + INTERVAL 1 HOUR)
        GROUP BY hour, e
        UNION ALL
        SELECT toStartOfHour(time_received) AS hour, 'distinct_1h' AS `rollup`, exporter_address AS e, 0 AS rs, 0 AS rd,
               uniqCombined64Merge(14)(src_addrs) AS us, uniqCombined64Merge(14)(dst_addrs) AS ud
        FROM sanzu.flows_distinct_1h_local
        WHERE (time_received >= hours[1] AND time_received < hours[1] + INTERVAL 1 HOUR)
           OR (time_received >= hours[2] AND time_received < hours[2] + INTERVAL 1 HOUR)
           OR (time_received >= hours[3] AND time_received < hours[3] + INTERVAL 1 HOUR)
           OR (time_received >= hours[4] AND time_received < hours[4] + INTERVAL 1 HOUR)
           OR (time_received >= hours[5] AND time_received < hours[5] + INTERVAL 1 HOUR)
           OR (time_received >= hours[6] AND time_received < hours[6] + INTERVAL 1 HOUR)
           OR (time_received >= hours[7] AND time_received < hours[7] + INTERVAL 1 HOUR)
           OR (time_received >= hours[8] AND time_received < hours[8] + INTERVAL 1 HOUR)
           OR (time_received >= hours[9] AND time_received < hours[9] + INTERVAL 1 HOUR)
           OR (time_received >= hours[10] AND time_received < hours[10] + INTERVAL 1 HOUR)
           OR (time_received >= hours[11] AND time_received < hours[11] + INTERVAL 1 HOUR)
           OR (time_received >= hours[12] AND time_received < hours[12] + INTERVAL 1 HOUR)
           OR (time_received >= hours[13] AND time_received < hours[13] + INTERVAL 1 HOUR)
           OR (time_received >= hours[14] AND time_received < hours[14] + INTERVAL 1 HOUR)
           OR (time_received >= hours[15] AND time_received < hours[15] + INTERVAL 1 HOUR)
           OR (time_received >= hours[16] AND time_received < hours[16] + INTERVAL 1 HOUR)
           OR (time_received >= hours[17] AND time_received < hours[17] + INTERVAL 1 HOUR)
        GROUP BY hour, e
    )
    GROUP BY hour, rollup, e
)
GROUP BY hour, rollup
SETTINGS max_threads = 2;
