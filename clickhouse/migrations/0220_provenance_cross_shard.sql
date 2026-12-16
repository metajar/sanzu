-- 0220: the provenance duplicate check over all shards. provenance_check_mv (0204) compares the rows of one
-- replica's own flows_local, so a record stored once on each of two shards is no duplicate to it. Such copies
-- come from a change of the shard count or the shard weights while Connect runs: processes with the old and the
-- new layout send the same record to different shards. Like 0204, it compares (partition, offset) per hour and
-- not the records: a topic deleted and created again within an hour can show different records as copies.
--
-- provenance_cross_shard_mv compares the shards with each other, per closed hour and Kafka partition: every
-- shard builds one roaring bitmap of its offsets, and the replica that runs the check adds up their sizes
-- (stored) and unites them (distinct_offsets). cross_shard_copies = stored - distinct_offsets: the copies of
-- records that are on more than one shard (a record on three shards counts 2). Copies within one shard are
-- 0204's and not counted here: the two numbers never overlap. Same hours as 0204, 5 minutes later, so that
-- the two do not read raw at the same moment. No hash set per row; a bitmap costs at most 1 bit per offset.
--
-- Who runs it: the replicas of shard 1. A check needs an answer from every shard, so whenever one is possible
-- a replica of shard 1 is up. Every replica has the view (a later change of the cluster needs no migration);
-- the others, and every replica of a cluster with one shard, read no raw rows. A replica that cannot tell
-- its own shard from system.clusters (is_local) runs the check too, rather than nobody.
--
-- "Not checked" is never recorded as 0. If a shard does not answer, or every replica of it is more than 300 s
-- behind in replication, the refresh fails (the SETTINGS at the end) and writes nothing: the newest check_time
-- gets old, and SanzuProvenanceCheckStale fires. A replica behind is passed over for another one of its
-- shard; one less than 300 s behind holds the closed hours, except for rows stored late, which the later
-- checks of the same hour see.
--
-- provenance_cross_shard: one per replica, not replicated. Each successful run writes one row per compared
-- hour and one for hour 1970-01-01, which only says that the view ran, and with how many shards.

CREATE TABLE IF NOT EXISTS sanzu.provenance_cross_shard ON CLUSTER '{cluster}'
(
    check_time          DateTime64(3),
    replica             LowCardinality(String),
    hour                DateTime,
    shards              UInt32,
    stored              UInt64,
    distinct_offsets    UInt64,
    cross_shard_copies  UInt64 ALIAS stored - distinct_offsets
)
ENGINE = MergeTree
ORDER BY (hour, check_time)
TTL toDateTime(check_time) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.provenance_cross_shard_mv ON CLUSTER '{cluster}'
REFRESH EVERY 15 MINUTE OFFSET 5 MINUTE APPEND TO sanzu.provenance_cross_shard
AS WITH
    -- (number of shards, hours to compare). No hours: one shard, or a replica of another shard than the first.
    -- An index past the end of hours reads as 1970-01-01, an empty range.
    (
        SELECT (toUInt32(uniqExact(shard_num)),
                if(uniqExact(shard_num) > 1 AND (countIf(is_local AND shard_num = 1) > 0 OR countIf(is_local) = 0),
                   [last_closed - INTERVAL 2 HOUR, last_closed - INTERVAL 1 HOUR, last_closed, last_closed - INTERVAL 48 HOUR],
                   CAST([], 'Array(DateTime)')))
        FROM system.clusters
        CROSS JOIN (SELECT toStartOfHour(now() - INTERVAL 10 MINUTE) - INTERVAL 1 HOUR AS last_closed) AS t
        WHERE cluster = getMacro('cluster')
        GROUP BY last_closed
    ) AS run,
    run.1 AS shard_count,
    run.2 AS hours
SELECT
    now64(3) AS check_time,
    hostName() AS replica,
    hour,
    shard_count AS shards,
    sum(n) AS stored,
    sum(d) AS distinct_offsets
FROM
(
    SELECT arrayJoin(arrayPushBack(hours, toDateTime(0))) AS hour, 0 AS n, 0 AS d
    UNION ALL
    SELECT hour, sum(bitmapCardinality(offsets)) AS n, groupBitmapMerge(offsets) AS d
    FROM
    (
        SELECT toStartOfHour(time_received) AS hour, kafka_partition, _shard_num AS shard, groupBitmapState(kafka_offset) AS offsets
        FROM sanzu.flows
        WHERE ((time_received >= hours[1] AND time_received < hours[3] + INTERVAL 1 HOUR)
            OR (time_received >= hours[4] AND time_received < hours[4] + INTERVAL 1 HOUR))
          AND kafka_partition != 65535
          AND length(hours) > 0
        GROUP BY hour, kafka_partition, shard
    )
    GROUP BY hour, kafka_partition
)
GROUP BY hour
SETTINGS max_threads = 2, skip_unavailable_shards = 0,
         max_replica_delay_for_distributed_queries = 300, fallback_to_stale_replicas_for_distributed_queries = 0;
