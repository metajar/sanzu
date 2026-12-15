-- 0219: rollup reconciliation per exporter. 0201/0202 compare the totals of an hour, in which one exporter short
-- and another over by the same flows, bytes and packets cancel. The view now compares every exporter and records
-- how many differ; the totals stay as they were, to show the size and the direction.
--
-- rollup_reconcile gets one column, differing_exporters (0 in older rows), and differs is also 1 when it is
-- above 0. Hours, schedule and everything else as in 0202. As there, an index past the end of hours reads as
-- 1970-01-01: flows stamped 1970 would be read and recorded under that hour, which nothing looks at.

DROP VIEW IF EXISTS sanzu.rollup_reconcile_mv ON CLUSTER '{cluster}' SYNC;

ALTER TABLE sanzu.rollup_reconcile ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS differing_exporters UInt64 DEFAULT 0 AFTER rollup_packets;

ALTER TABLE sanzu.rollup_reconcile ON CLUSTER '{cluster}'
    MODIFY COLUMN differs UInt8 ALIAS differing_exporters > 0 OR raw_flows != rollup_flows OR raw_bytes != rollup_bytes OR raw_packets != rollup_packets;

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.rollup_reconcile_mv ON CLUSTER '{cluster}'
REFRESH EVERY 15 MINUTE APPEND TO sanzu.rollup_reconcile
AS WITH
    -- Evaluated once per refresh: [1..3] the recent closed hours (oldest first), [4] the rotating
    -- older hour, [5] the hour 48 hours before the last closed one, [6..17] hours still differing.
    -- An index past the end reads as 1970-01-01, an empty range.
    (
        SELECT arrayConcat(
            [last_closed - INTERVAL 2 HOUR, last_closed - INTERVAL 1 HOUR, last_closed],
            [last_closed - toIntervalHour(3 + intDiv(toUnixTimestamp(now()), 900) % 45)],
            [last_closed - INTERVAL 48 HOUR],
            (
                SELECT groupArray(h) FROM
                (
                    SELECT h FROM
                    (
                        SELECT hour AS h, argMax(differs, check_time) AS d, max(check_time) AS t
                        FROM sanzu.rollup_reconcile
                        WHERE hour >= now() - INTERVAL 6 DAY
                        GROUP BY hour, rollup
                    )
                    WHERE d
                    GROUP BY h
                    ORDER BY min(t), h
                    LIMIT 12
                )
            ))
        FROM (SELECT toStartOfHour(now() - INTERVAL 10 MINUTE) - INTERVAL 1 HOUR AS last_closed)
    ) AS hours
SELECT
    now64(3) AS check_time,
    hostName() AS replica,
    hour,
    rollup,
    sum(xrf) AS raw_flows,
    sum(xrb) AS raw_bytes,
    sum(xrp) AS raw_packets,
    sum(xuf) AS rollup_flows,
    sum(xub) AS rollup_bytes,
    sum(xup) AS rollup_packets,
    countIf(xrf != xuf OR xrb != xub OR xrp != xup) AS differing_exporters
FROM
(
    SELECT hour, rollup, e, sum(rf) AS xrf, sum(rb) AS xrb, sum(rp) AS xrp, sum(uf) AS xuf, sum(ub) AS xub, sum(up) AS xup
    FROM
    (
        SELECT arrayJoin(hours) AS hour, arrayJoin(['1m', '5m', '1h']) AS rollup, toIPv6('::') AS e,
               0 AS rf, 0 AS rb, 0 AS rp, 0 AS uf, 0 AS ub, 0 AS up
        UNION ALL
        SELECT hour, arrayJoin(['1m', '5m', '1h']) AS rollup, e, f AS rf, b AS rb, p AS rp, 0 AS uf, 0 AS ub, 0 AS up
        FROM
        (
            SELECT toStartOfHour(time_received) AS hour, exporter_address AS e, count() AS f, sum(bytes) AS b, sum(packets) AS p
            FROM sanzu.flows_local
            WHERE (time_received >= hours[1] AND time_received < hours[3] + INTERVAL 1 HOUR)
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
        SELECT toStartOfHour(time_received) AS hour, '1m' AS rollup, exporter_address AS e, 0 AS rf, 0 AS rb, 0 AS rp,
               sum(flow_count) AS uf, sum(bytes) AS ub, sum(packets) AS up
        FROM sanzu.flows_1m_local
        WHERE (time_received >= hours[1] AND time_received < hours[3] + INTERVAL 1 HOUR)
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
        SELECT toStartOfHour(time_received) AS hour, '5m' AS rollup, exporter_address AS e, 0 AS rf, 0 AS rb, 0 AS rp,
               sum(flow_count) AS uf, sum(bytes) AS ub, sum(packets) AS up
        FROM sanzu.flows_5m_local
        WHERE (time_received >= hours[1] AND time_received < hours[3] + INTERVAL 1 HOUR)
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
        SELECT toStartOfHour(time_received) AS hour, '1h' AS rollup, exporter_address AS e, 0 AS rf, 0 AS rb, 0 AS rp,
               sum(flow_count) AS uf, sum(bytes) AS ub, sum(packets) AS up
        FROM sanzu.flows_1h_local
        WHERE (time_received >= hours[1] AND time_received < hours[3] + INTERVAL 1 HOUR)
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
