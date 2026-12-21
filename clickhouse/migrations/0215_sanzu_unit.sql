-- 0215: the unit column and projection of the exactly-once sink (sink-handoff-race; docs/delivery.md),
-- for clusters that ran the pre-release 0203 (column-less, projection prov_bm). The current 0203 creates
-- both on a fresh install, so there every statement here is a no-op (IF [NOT] EXISTS only).
--
-- * sanzu_unit on flows_local and on the Distributed sanzu.flows (the 0300 pattern): the sink writes it
--   in every row; without it on sanzu.flows every INSERT fails with "Unknown field".
-- * projection prov_units on flows_local (the lookup's; definition as in 0203). Parts written from now
--   on get it. NOT materialized here (a full mutation of the table): until it is, a lookup that touches
--   an older part reads that part's columns (slow, still correct). Materialize it by hand, at a quiet
--   time: ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}' MATERIALIZE PROJECTION prov_units
--   (docs/delivery.md, upgrade notes).
-- * projection prov_bm is dropped: no query reads it any more (the lookup needs sanzu_unit), and it
--   costs a projection part on every INSERT. A fresh install never builds it (current 0203).
--
-- sanzu_unit is UInt64 (generation << 32 | index + 1, see 0203 and 0217). ADD COLUMN IF NOT EXISTS does not
-- change the type of an existing column: a development stack that ran an earlier, UInt32 form of 0203 or 0215
-- is rebuilt (no release had it), and the sink refuses to start on it.
--
-- Stop Connect (0 replicas) before this migration: a running pre-upgrade sink would keep writing
-- first-offset tokens next to the unit tokens of the upgraded one.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS sanzu_unit UInt64 DEFAULT 0;

ALTER TABLE sanzu.flows ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS sanzu_unit UInt64 DEFAULT 0;

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD PROJECTION IF NOT EXISTS prov_units
    (
        SELECT
            toYYYYMMDD(time_received),
            kafka_partition,
            intDiv(kafka_offset, 1024),
            sanzu_unit,
            groupBitmapState(kafka_offset)
        GROUP BY
            toYYYYMMDD(time_received),
            kafka_partition,
            intDiv(kafka_offset, 1024),
            sanzu_unit
    ) WITH SETTINGS (index_granularity = 64);

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    DROP PROJECTION IF EXISTS prov_bm;
