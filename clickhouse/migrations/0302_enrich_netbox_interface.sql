-- 0302: columns of the netbox_interface enricher (written by `sanzu-enrich gen`). Additive only.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS in_if_nb_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_description String,
    ADD COLUMN IF NOT EXISTS in_if_nb_speed UInt64,
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_tags Array(LowCardinality(String)),
    ADD COLUMN IF NOT EXISTS out_if_nb_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_description String,
    ADD COLUMN IF NOT EXISTS out_if_nb_speed UInt64,
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_tags Array(LowCardinality(String));

ALTER TABLE sanzu.flows ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS in_if_nb_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_description String,
    ADD COLUMN IF NOT EXISTS in_if_nb_speed UInt64,
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_tags Array(LowCardinality(String)),
    ADD COLUMN IF NOT EXISTS out_if_nb_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_description String,
    ADD COLUMN IF NOT EXISTS out_if_nb_speed UInt64,
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_tags Array(LowCardinality(String));
