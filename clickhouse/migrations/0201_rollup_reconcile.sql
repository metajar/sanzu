-- 0201: rollup reconciliation. See "Reconciliation" in docs/rollups.md.
-- The rollup MVs are not atomic with the raw insert (ClickHouse issue 104661), so a crash or a
-- retry can leave flows_{1m,5m,1h}_local out of step with flows_local. This does not repair
-- anything: it records, per closed hour, what the raw table and each rollup hold.
--
-- rollup_reconcile: one per replica, deliberately NOT replicated: each replica checks its own
-- tables. One row per check, hour and rollup. An hour with no rows anywhere gets an all-zero row,
-- so the newest check_time also shows that the checks still run.
--
-- rollup_reconcile_mv: refreshable MV, every 15 minutes on every replica. An hour is closed 10
-- minutes after it ends. Each run checks:
--   * the last 3 closed hours;
--   * one older closed hour (3 to 47 hours before the last closed one) in rotation, for data that
--     arrived late (Kafka keeps 48 h) and drifted after its hour left the 3-hour window;
--   * up to 12 hours (least recently checked first) whose newest check differed, as long as they
--     are less than 6 days old (flows_1m keeps 7), so a difference is not forgotten when its hour
--     leaves the window and a repaired hour clears.
-- Each hour is filtered with its own time_received range, one OR term per slot of the list
-- (3 recent as one range + 1 rotating + 12), so the primary keys prune: has()/IN over the list
-- would read every row between the oldest and newest differing hour of flows_local. The UNION ALL with
-- all-zero rows is a full outer join: an hour present on one side only shows up as a difference.

CREATE TABLE IF NOT EXISTS sanzu.rollup_reconcile ON CLUSTER '{cluster}'
(
    check_time      DateTime64(3),
    replica         LowCardinality(String),
    hour            DateTime,
    rollup          LowCardinality(String),
    raw_flows       UInt64,
    raw_bytes       UInt64,
    raw_packets     UInt64,
    rollup_flows    UInt64,
    rollup_bytes    UInt64,
    rollup_packets  UInt64,
    differs         UInt8 ALIAS raw_flows != rollup_flows OR raw_bytes != rollup_bytes OR raw_packets != rollup_packets
)
ENGINE = MergeTree
ORDER BY (hour, rollup, check_time)
TTL toDateTime(check_time) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.rollup_reconcile_mv ON CLUSTER '{cluster}'
REFRESH EVERY 15 MINUTE APPEND TO sanzu.rollup_reconcile
AS WITH
    -- Evaluated once per refresh: [1..3] the recent closed hours (oldest first), [4] the rotating
    -- older hour, [5..16] hours still differing. An index past the end reads as 1970-01-01, an
    -- empty range.
    (
        SELECT arrayConcat(
            [last_closed - INTERVAL 2 HOUR, last_closed - INTERVAL 1 HOUR, last_closed],
            [last_closed - toIntervalHour(3 + intDiv(toUnixTimestamp(now()), 900) % 45)],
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
    GROUP BY hour
)
GROUP BY hour, rollup
SETTINGS max_threads = 2;
