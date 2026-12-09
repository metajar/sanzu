-- 0203: what the exactly-once sink (sanzu_clickhouse, docs/delivery.md) needs from the schema.
-- Safe to run twice: every statement is IF NOT EXISTS / OR REPLACE / a repeatable MODIFY.
--
-- 1. Projection prov_bm on flows_local: per (day, partition, offset / 1024) the bitmap of stored
--    Kafka offsets. The sink asks "which of these offsets are already stored?" before every INSERT;
--    this answers from ~128 projection rows (6-7 ms CPU) instead of reading the block's exporters
--    (120-640 ms). ~0.007 B/row. index_granularity 64 keeps a lookup to a few granules.
--    Without the projection (or on parts not yet materialized) the lookup still answers, slowly.
-- 2. replicated_deduplication_window 100000 (default 10000 blocks) on flows_local and the rollup
--    locals: at 4.8 INSERT/s the 3600 s time limit then binds, not the block count.
-- 3. sanzu.flows gets the sharding key kafka_partition + kafka_offset (plain integer arithmetic, so the sink reproduces the shard exactly; consecutive offsets balance): a record always
--    goes to the same shard, so a retry or a second writer reaches the shard that holds its token
--    (rand() would pick another). CREATE OR REPLACE swaps the table atomically; an INSERT that
--    races the swap sees a short "table does not exist"-type error, which the pipelines retry
--    (both treat anything but a data error as transient).

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD PROJECTION IF NOT EXISTS prov_bm
    (
        SELECT
            toYYYYMMDD(time_received),
            kafka_partition,
            intDiv(kafka_offset, 1024),
            groupBitmapState(kafka_offset)
        GROUP BY
            toYYYYMMDD(time_received),
            kafka_partition,
            intDiv(kafka_offset, 1024)
    ) WITH SETTINGS (index_granularity = 64);

-- Existing parts. A mutation: it returns at once and runs in the background.
ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MATERIALIZE PROJECTION prov_bm;

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000;
ALTER TABLE sanzu.flows_1m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000;
ALTER TABLE sanzu.flows_5m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000;
ALTER TABLE sanzu.flows_1h_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000;

CREATE OR REPLACE TABLE sanzu.flows ON CLUSTER '{cluster}'
AS sanzu.flows_local
ENGINE = Distributed('{cluster}', sanzu, flows_local, kafka_partition + kafka_offset);
