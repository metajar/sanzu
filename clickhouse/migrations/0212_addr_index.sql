-- 0212: bloom_filter skip indexes on the raw address columns (T11, docs/benchmarks/addr-lookup.md).
-- "Which flows involve 203.0.113.7?" over the 15 days of flows_local read 100 % of the granules of
-- src_addr / dst_addr; with the index, a rare address reads about 1 % of them (CPU 29x lower on 102M
-- rows). Equality only: a CIDR range, or a host that talks in every granule, is not helped (see the doc).
-- Cost: ~0.7 B/row per column on disk (~3.7 % of flows_local), no measurable INSERT CPU change.
--
-- Safe to run twice: ADD INDEX IF NOT EXISTS, and MATERIALIZE INDEX is repeatable.
-- Coexists with the exactly-once projection prov_bm (0203): the sink's offset lookup still reads prov_bm only.
--
-- OPERATOR STEP. MATERIALIZE INDEX is a mutation of every existing part of flows_local, per replica. It returns
-- at once and runs in the background; until it finishes, old parts have no index and answer address lookups
-- as before (slowly, correctly). It hardlinks the existing column files and writes only the index files
-- (~0.7 B/row per index). Measured on 102M rows (7.3 GB of parts), one replica, a quiet host:
-- ~7 s per index. Watch it with:
--   SELECT * FROM system.mutations WHERE database = 'sanzu' AND table = 'flows_local' AND NOT is_done;
-- New parts get the index on INSERT. Lightweight DELETE is unaffected (skip indexes do not block it).

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD INDEX IF NOT EXISTS src_addr_bf src_addr TYPE bloom_filter(0.01) GRANULARITY 4,
    ADD INDEX IF NOT EXISTS dst_addr_bf dst_addr TYPE bloom_filter(0.01) GRANULARITY 4;

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MATERIALIZE INDEX src_addr_bf;

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MATERIALIZE INDEX dst_addr_bf;
