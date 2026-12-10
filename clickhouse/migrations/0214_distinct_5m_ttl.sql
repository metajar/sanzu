-- 0214: keep the 5-minute distinct-address sketches 30 days instead of 90 (T13,
-- docs/benchmarks/tiered-retention.md#5-minute-sketch-retention). flows_distinct_1h (365 days) holds the
-- same flows at hourly grain, and the dashboard reads it for ranges that start more than 30 days ago.
-- Only the replicated target table changes; no materialized view is altered.
--
-- THIS DELETES DATA: 5-minute sketches older than 30 days are dropped soon after it runs.
--
-- Unlike 0213, existing parts are materialized: otherwise they would keep their 90-day delete time.
-- materialize_ttl_recalculate_only = 1 FIRST, and it stays on: the MATERIALIZE TTL mutation then only
-- recalculates the delete time, and ordinary TTL merges (ttl_only_drop_parts = 1, 0211) drop the expired
-- parts. Do not remove it: without it ClickHouse 26.8.55.16 empties expired parts inside the mutation
-- itself, and every later mutation of this table (ALTER ... DELETE) then never finishes (observed on a
-- ReplicatedMergeTree: it waits for a part name that does not exist).
-- materialize_ttl_after_modify is spelled out so that a profile that turns it off does not leave the old
-- delete times. The ALTER waits for the mutation on each replica. If it times out, the mutation goes on in
-- the background (system.mutations) and running the migration again is safe: an unchanged TTL starts none.

ALTER TABLE sanzu.flows_distinct_5m_local ON CLUSTER '{cluster}'
    MODIFY SETTING materialize_ttl_recalculate_only = 1;

ALTER TABLE sanzu.flows_distinct_5m_local ON CLUSTER '{cluster}'
    MODIFY TTL time_received + INTERVAL 30 DAY
    SETTINGS materialize_ttl_after_modify = 1;
