-- 0205: persist _block_number per row on flows_local (ClickHouse MergeTree setting
-- enable_block_number_column). Why: the exactly-once sink (docs/delivery.md) heals the rollups of a part
-- that an unknown-outcome INSERT left short by re-sending that INSERT's rows. Which rows an INSERT carried
-- is only recoverable after the part was merged if each row still knows the block (INSERT) it came from.
-- Cost measured on 26.8: ~0.17 % of the compressed size (38.7 KB of 22.5 MB per 1M rows).
-- Applies to parts written (and merges done) from now on; older parts are healed as before only while
-- they are unmerged, otherwise counted (sanzu_sink_rollup_heals_total{result="merged"}).
-- Safe to run twice: MODIFY SETTING to the value it already has is a no-op.
ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY SETTING enable_block_number_column = 1;
