-- 0204: scheduled provenance duplicate check. Monitors the exactly-once guarantee (docs/delivery.md):
-- no record of the raw Kafka topic (kafka_partition, kafka_offset) is stored twice in raw.
-- This does not repair anything: it records, per closed hour, how many rows flows_local holds and
-- how many distinct offsets they carry, so duplicates = rows - distinct_offsets. The full audit
-- (clickhouse/audit/provenance.py) reads the same numbers first, then lists the pairs.
--
-- provenance_check: one per replica, deliberately NOT replicated (like rollup_reconcile in 0201):
-- each replica checks its own flows_local. One row per check and hour. An hour without rows gets an
-- all-zero row, so the newest check_time also shows that the checks still run. Rows without
-- provenance (kafka_partition 65535: stored before 0200, replayed from the DLQ of 0.1.x, inserted by
-- hand) are not counted. Copies of one record share time_received, so an hour never splits a pair.
--
-- provenance_check_mv: refreshable MV, every 15 minutes on every replica. Each run checks the last 3
-- closed hours (an hour is closed 10 minutes after it ends) and the hour 48 hours before the last
-- closed one, the revisit after Kafka's 48 h retention has passed for all of its flows (a replay or
-- DLQ re-send can still store an old record again). Cost: count() and a roaring bitmap per
-- (hour, partition), no per-row hash set, so memory stays small at any flow rate.

CREATE TABLE IF NOT EXISTS sanzu.provenance_check ON CLUSTER '{cluster}'
(
    check_time        DateTime64(3),
    replica           LowCardinality(String),
    hour              DateTime,
    raw_rows          UInt64,
    distinct_offsets  UInt64,
    duplicate_rows    UInt64 ALIAS raw_rows - distinct_offsets
)
ENGINE = MergeTree
ORDER BY (hour, check_time)
TTL toDateTime(check_time) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.provenance_check_mv ON CLUSTER '{cluster}'
REFRESH EVERY 15 MINUTE APPEND TO sanzu.provenance_check
AS WITH
    -- [1..3] the last closed hours (oldest first), [4] the hour 48 hours before the last closed one.
    (
        SELECT [last_closed - INTERVAL 2 HOUR, last_closed - INTERVAL 1 HOUR, last_closed,
                last_closed - INTERVAL 48 HOUR]
        FROM (SELECT toStartOfHour(now() - INTERVAL 10 MINUTE) - INTERVAL 1 HOUR AS last_closed)
    ) AS hours
SELECT
    now64(3) AS check_time,
    hostName() AS replica,
    hour,
    sum(n) AS raw_rows,
    sum(d) AS distinct_offsets
FROM
(
    SELECT arrayJoin(hours) AS hour, 0 AS n, 0 AS d
    UNION ALL
    SELECT toStartOfHour(time_received) AS hour, count() AS n, groupBitmap(kafka_offset) AS d
    FROM sanzu.flows_local
    WHERE ((time_received >= hours[1] AND time_received < hours[3] + INTERVAL 1 HOUR)
        OR (time_received >= hours[4] AND time_received < hours[4] + INTERVAL 1 HOUR))
      AND kafka_partition != 65535
    GROUP BY hour, kafka_partition
)
GROUP BY hour
SETTINGS max_threads = 2;
