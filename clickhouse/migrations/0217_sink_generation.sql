-- 0217: the generation of the exactly-once sink (docs/delivery.md).
--
-- The sink numbers its INSERTs per cell (Kafka partition, day, shard) and never uses a number twice. Rows
-- removed by hand (DELETE, DROP/DETACH/TRUNCATE PARTITION), restored from a backup or lost with a replica take
-- their numbers with them, and the sink then holds. The operator raises the generation, and every cell starts
-- again at index 0 under tokens and sanzu_unit values (generation << 32 | index + 1) never used before.
--
-- One row per raise, append-only; no row means generation 0. Written by clickhouse/raise_generation.sh only:
-- it checks that nothing is inserting and that every replica shows the new row.
--   gen          unix time of the raise, or the previous generation + 1 or the highest one in raw + 1 if that is
--                higher, so that a lost raise or a restored old copy of this table cannot bring a used value back
--   usable_from  the sink neither sends nor heals before this time (an INSERT of the old generation may still
--                be on its way)
--   at, reason   when and why
--
-- ONE Keeper path for all shards (no {shard}), unlike every other table here: each replica of each shard is a
-- replica of the same table, holds every row and answers for itself. The replica name therefore carries the
-- shard. No Distributed table: it would ask one replica per shard, and the sink has to know what each one
-- shows. Read it per replica (an empty table still answers, with 0):
--   SELECT h, g, u, t FROM clusterAllReplicas('{cluster}', view(
--     SELECT hostName() AS h, max(gen) AS g, argMax(usable_from, (gen, usable_from)) AS u, now() AS t
--     FROM sanzu.sink_generation))
--
-- sanzu_ingest reads it (SELECT on sanzu.*) but cannot write it: its INSERT on sanzu.* is revoked for this table
-- (users.d/sanzu-users.xml, the Helm chart's chi.yaml). The admin user writes it.

CREATE TABLE IF NOT EXISTS sanzu.sink_generation ON CLUSTER '{cluster}'
(
    gen          UInt32,
    usable_from  DateTime,
    at           DateTime,
    reason       String
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/global/{database}/{table}', '{shard}-{replica}')
ORDER BY gen
-- synced to disk when written, fetched and merged: a raise lost in a power failure sends every writer back unnoticed
SETTINGS fsync_after_insert = 1, fsync_part_directory = 1,
         min_compressed_bytes_to_fsync_after_fetch = 1, min_compressed_bytes_to_fsync_after_merge = 1;
