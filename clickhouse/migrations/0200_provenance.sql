-- 0200: Kafka provenance of every raw flow (docs/schema.md "Provenance").
-- kafka_partition / kafka_offset: the Kafka record of the raw topic that the row came from. goflow2 writes one
-- record per flow, so the pair identifies a flow.
-- Rows without provenance (stored before this migration, dead-lettered by 0.1.x and replayed,
-- or inserted by hand) read as 65535 / 18446744073709551615, which no real record has: the
-- audit excludes them. Rollups name their columns, so they do not change.
-- Codecs: measured on load-test rows (docs/schema.md); offsets rise within a sort-key run.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS kafka_partition UInt16 DEFAULT 65535 CODEC(ZSTD(1)),
    ADD COLUMN IF NOT EXISTS kafka_offset UInt64 DEFAULT 18446744073709551615 CODEC(Delta(8), ZSTD(1));

ALTER TABLE sanzu.flows ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS kafka_partition UInt16 DEFAULT 65535,
    ADD COLUMN IF NOT EXISTS kafka_offset UInt64 DEFAULT 18446744073709551615;
