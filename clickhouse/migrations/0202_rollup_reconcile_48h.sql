-- 0202: rollup reconciliation, one more look at every hour. Replaces the view of 0201 (the table
-- stays). See "Which hours are checked" in docs/rollups.md.
--
-- In 0201 an hour's last visit by the rotation came 33.5 to 48 hours after the hour ended, so a
-- difference that appeared after it (late data stored after a long outage, within Kafka's 48 h)
-- was never seen. New fixed slot: the hour 48 hours before the last closed one. Every hour is
-- therefore checked at the four runs 48 h 15 min to 49 h after it ends, when Kafka's 48 h
-- retention has passed for all of its flows. A difference found there stays in the "still
-- differing" slots until it is repaired, as before. The horizon is fixed: it does not follow
-- kafka.retentionHours, and a DLQ replay can add rows to older hours.
--
-- Everything else is as in 0201: each hour has its own time_received range so that the primary
-- keys prune, now one OR term per slot of 3 recent (one range) + 1 rotating + 1 at 48 h + 12
-- differing. Dropping the view keeps sanzu.rollup_reconcile and its rows; the new view runs once
-- when it is created.

DROP VIEW IF EXISTS sanzu.rollup_reconcile_mv ON CLUSTER '{cluster}' SYNC;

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
    sum(rf) AS raw_flows,
    sum(rb) AS raw_bytes,
    sum(rp) AS raw_packets,
    sum(uf) AS rollup_flows,
    sum(ub) AS rollup_bytes,
    sum(up) AS rollup_packets
FROM
(
    SELECT arrayJoin(hours) AS hour, arrayJoin(['1m', '5m', '1h']) AS rollup,
           0 AS rf, 0 AS rb, 0 AS rp, 0 AS uf, 0 AS ub, 0 AS up
    UNION ALL
    SELECT hour, arrayJoin(['1m', '5m', '1h']) AS rollup, f AS rf, b AS rb, p AS rp, 0 AS uf, 0 AS ub, 0 AS up
    FROM
    (
        SELECT toStartOfHour(time_received) AS hour, count() AS f, sum(bytes) AS b, sum(packets) AS p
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
        GROUP BY hour
    )
    UNION ALL
    SELECT toStartOfHour(time_received) AS hour, '1m' AS rollup, 0 AS rf, 0 AS rb, 0 AS rp,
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
    GROUP BY hour
    UNION ALL
    SELECT toStartOfHour(time_received) AS hour, '5m' AS rollup, 0 AS rf, 0 AS rb, 0 AS rp,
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
    GROUP BY hour
    UNION ALL
    SELECT toStartOfHour(time_received) AS hour, '1h' AS rollup, 0 AS rf, 0 AS rb, 0 AS rp,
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
    GROUP BY hour
)
GROUP BY hour, rollup
SETTINGS max_threads = 2;
