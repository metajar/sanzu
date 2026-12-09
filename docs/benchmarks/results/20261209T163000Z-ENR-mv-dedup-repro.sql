-- ClickHouse 26.8.55.16-lts: an ALTER on a materialized view changes the deduplication token of
-- its pushes until the server restarts, so an identical block re-sent across the ALTER (or across
-- a later restart, or to another replica in the other state) is deduplicated in the source table
-- but inserted again into the view's target.
--
-- Mechanism (source at v26.8.55.16-lts): the dedup hash of a view push is
--   data-hash ":" ... ":" Extra::toString(VIEW_ID) ...   (src/Interpreters/InsertDeduplication.cpp:429-466)
-- and a VIEW_ID renders as `id.hasUUID() ? toString(id.uuid) : id.getFullNameNotQuoted()` (:1087).
-- The id comes from DatabaseCatalog::getDependentViews (InsertDependenciesBuilder.cpp:987), i.e. the
-- view_dependencies graph node of the view. CREATE (InterpreterCreateQuery.cpp:1766), ATTACH and
-- server start register that node by QualifiedTableName (no UUID); RENAME re-keys it by name too.
-- Every ALTER on the view goes through DatabaseOrdinary::alterTable -> DatabaseCatalog::updateDependencies
-- (DatabaseOrdinary.cpp:825, DatabaseCatalog.cpp:1890) with the view's StorageID WITH its UUID.
-- So: after CREATE / restart the token names the view "db.mv"; after any ALTER it names it by UUID.
-- Expected: the token of a view push does not depend on how the view was last registered.
--
-- Run with clickhouse-client --multiquery on any 26.8 server (Atomic database, no Keeper needed).
-- Output on 26.8.55.16 (columns: step, src rows, dst rows; want dst = src = 2 throughout):
--   before ALTER     2  2
--   after ALTER      2  4     <- the re-sent block is deduplicated in src, not in dst
--   after RENAME x2  2  4     <- renaming away and back names the view by "db.mv" again: deduplicated
DROP DATABASE IF EXISTS u6_repro SYNC;
CREATE DATABASE u6_repro ENGINE = Atomic;
CREATE TABLE u6_repro.src (k UInt32, v UInt64) ENGINE = MergeTree ORDER BY k
    SETTINGS non_replicated_deduplication_window = 1000;
CREATE TABLE u6_repro.dst (k UInt32, s UInt64, c UInt64) ENGINE = SummingMergeTree ORDER BY k
    SETTINGS non_replicated_deduplication_window = 1000;
CREATE MATERIALIZED VIEW u6_repro.mv TO u6_repro.dst AS
    SELECT k, sum(v) AS s, count() AS c FROM u6_repro.src GROUP BY k;
SET deduplicate_blocks_in_dependent_materialized_views = 1;

INSERT INTO u6_repro.src VALUES (1, 10), (2, 20);
INSERT INTO u6_repro.src VALUES (1, 10), (2, 20);          -- same block: deduplicated in src and dst
SELECT 'before ALTER', (SELECT count() FROM u6_repro.src) AS src_rows, (SELECT sum(c) FROM u6_repro.dst) AS dst_rows;

ALTER TABLE u6_repro.mv MODIFY COMMENT 'any ALTER on the view';  -- MODIFY QUERY to the same query does the same
INSERT INTO u6_repro.src VALUES (1, 10), (2, 20);          -- same block again
SELECT 'after ALTER', (SELECT count() FROM u6_repro.src) AS src_rows, (SELECT sum(c) FROM u6_repro.dst) AS dst_rows;

RENAME TABLE u6_repro.mv TO u6_repro.mv_tmp, u6_repro.mv_tmp TO u6_repro.mv;
INSERT INTO u6_repro.src VALUES (1, 10), (2, 20);          -- same block again
SELECT 'after RENAME x2', (SELECT count() FROM u6_repro.src) AS src_rows, (SELECT sum(c) FROM u6_repro.dst) AS dst_rows;
DROP DATABASE u6_repro SYNC;

-- Variants measured the same way (dst after one re-send of the same block; 1 = deduplicated):
--   ALTER on the source table (ADD CONSTRAINT, ADD COLUMN) or on dst (ADD COLUMN): 1   (no effect)
--   DETACH TABLE mv; ATTACH TABLE mv (never ALTERed):                               1
--   ALTER TABLE mv MODIFY QUERY <the same query>:                                    2   (doubled)
--   then DETACH/ATTACH, re-send:                                                     2   (deduplicated
--                                                       against the pre-ALTER part again: name form)
-- Replicated (the Sanzu stack, 2 replicas, flows_local + flows_1m_local, block via each replica):
--   after 0303 on both, same block to clickhouse-01 then clickhouse-02: raw 50, 1m 50
--   after `docker compose restart clickhouse-01` only, same probe:        raw 50, 1m 100 (both replicas)
--   keeper: one deduplication_hashes node in flows_local, two in flows_1m_local for that block
--   after RENAME away/back of flows_1m_mv on clickhouse-02 only:         raw 50, 1m 50, 5m 100 (control)
