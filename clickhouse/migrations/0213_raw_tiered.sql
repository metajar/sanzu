-- 0213: tiered raw retention (T13, docs/benchmarks/tiered-retention.md). flows_local keeps 3 days on
-- the data disk, then moves its parts to the `cold` volume; rows are still deleted after 15 days
-- (PRD S5/X3; the query-log TTL in config.d follows this number). 3 days of hot data covers the rollup
-- reconciliation, which rereads raw up to about 49 h back (0202).
-- Needs the storage policy `sanzu_tiered` (config.d/storage.xml) on every replica.
--
-- The policy has the volume `default` of the built-in policy, which ClickHouse requires to allow the
-- change. materialize_ttl_after_modify = 0: with its default (1), MODIFY TTL starts a mutation of every
-- existing part, and with a move rule next to the delete rule that mutation REWRITES every column
-- (ttl_only_drop_parts only avoids that for a table whose only TTL deletes rows). With 0 no mutation runs:
--   * parts written before this migration keep their recorded delete time (also 15 days, so they are
--     deleted as before) and have no move time: they stay on the data disk until deleted. The data
--     disk therefore shrinks over the 15 days after the upgrade, not at once.
--   * parts inserted after it carry both rules.
-- To move old parts sooner, see "Moving existing parts" in the doc.
-- Safe to run twice.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY SETTING storage_policy = 'sanzu_tiered';

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY TTL time_received + INTERVAL 3 DAY TO VOLUME 'cold',
               time_received + INTERVAL 15 DAY DELETE
    SETTINGS materialize_ttl_after_modify = 0;
