-- 0216: the deduplication windows of flows_local and of every table its materialized views write to (the
-- three rollup locals and the two distinct-address sketches), set explicitly and equal
-- (exactly-once sink; design exactly-once-design.md 3.3, "Raw and every rollup hold the same
-- deduplication records").
--
-- The sink assumes raw and every rollup hold the same deduplication records: a block raw deduplicates is
-- deduplicated by each rollup too (ClickHouse pushes the materialized views of a deduplicated block, each
-- rollup checking only its own records). Each table evicts its records by its own two settings, relative
-- to its own newest record; with equal settings and the same INSERTs the four tables evict the same tokens.
-- 0203 set the count window on flows_local and the three rollups only: the distinct-address sketches
-- (0211) kept the server default of 10000 records, which at the default 4.8 INSERT/s per shard is about
-- 35 min, so their records went before raw's. The time window was left at the server default (3600 s) on
-- all of them, which a server profile or a later ALTER could change for one table only. The sink refuses to
-- start unless flows_local and every view target hold equal values on every replica (it reads the views'
-- targets from system.tables). A missed push only lowers a sketch (a repeated one changes nothing).
--
-- The count window is 250000 (0203: 100000). The sink's INSERT rate per shard is at most
-- partitions x claim_concurrency / the shortest INSERT (24 x 1 / 0.205 s measured on Docker = about
-- 117/s, every partition writing one shard back to back). At 250000 records the window spans at least
-- 32 min up to 130 INSERT/s per shard (twice the 16 min an identical re-send needs), and the time window
-- (1 h) binds below 69/s. Above that the sink's span guard counts instead of re-sending, and
-- SanzuSinkDedupWindowShort fires. Cost: Keeper holds min(window, rate x 1 h) records per table and shard,
-- about 500 bytes of Keeper memory each (measured on 26.8, 211 bytes of node data): at the full window, six
-- tables x 250000 = 1.5 M records, about 750 MB per shard. At 4.8 INSERT/s it is 17000 per table (50 MB).
--
-- MODIFY SETTING is idempotent: a fresh install and an upgrade end in the same state.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_1m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_5m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_1h_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_distinct_5m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_distinct_1h_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600;
