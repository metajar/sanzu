-- 0214: keep the 5-minute distinct-address sketches 30 days instead of 90 (T13,
-- docs/benchmarks/tiered-retention.md#5-minute-sketch-retention). flows_distinct_1h (365 days) holds the
-- same flows at hourly grain, and the dashboard reads it for ranges that start more than 30 days ago.
-- Only the replicated target table changes; no materialized view is altered.
--
-- THIS DELETES DATA: 5-minute sketches older than 30 days are dropped soon after it runs.
--
-- Unlike 0213, existing parts are materialized: otherwise they would keep their 90-day delete time. It
-- is cheap here because this table's only TTL deletes rows and it has ttl_only_drop_parts = 1 (0211):
-- the MATERIALIZE TTL mutation then only recalculates the delete time (it reads time_received and keeps
-- the sketch columns of large parts as they are) and replaces parts that are wholly expired with empty
-- ones. materialize_ttl_recalculate_only is left off: it would skip that immediate drop.
-- The setting is spelled out so that a profile that turns it off does not leave the old delete times.
-- The statement waits for the mutation on each replica. If it times out, the mutation goes on in the
-- background (system.mutations) and running the migration again is safe: an unchanged TTL starts none.

ALTER TABLE sanzu.flows_distinct_5m_local ON CLUSTER '{cluster}'
    MODIFY TTL time_received + INTERVAL 30 DAY
    SETTINGS materialize_ttl_after_modify = 1;
