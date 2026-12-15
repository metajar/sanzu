-- 0216: the deduplication windows of flows_local and its three rollup locals, set explicitly and equal
-- (exactly-once sink; design exactly-once-design.md 3.3, "Raw and every rollup hold the same
-- deduplication records").
--
-- The sink assumes raw and every rollup hold the same deduplication records: a block raw deduplicates is
-- deduplicated by each rollup too (ClickHouse pushes the materialized views of a deduplicated block, each
-- rollup checking only its own records). Each table evicts its records by its own two settings, relative
-- to its own newest record; with equal settings and the same INSERTs the four tables evict the same tokens.
-- 0203 set the count window on all four; the time window was left at the server default (3600 s), which
-- a server profile or a later ALTER could change for one table only. The sink refuses to start unless all
-- four tables hold equal values on every replica.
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
