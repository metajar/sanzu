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
-- MODIFY SETTING is idempotent: a fresh install and an upgrade end in the same state.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_1m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_5m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_1h_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_distinct_5m_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600;
ALTER TABLE sanzu.flows_distinct_1h_local ON CLUSTER '{cluster}'
    MODIFY SETTING replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600;
