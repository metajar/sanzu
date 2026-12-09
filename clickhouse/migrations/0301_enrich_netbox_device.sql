-- 0301: columns of the netbox_device enricher (written by `sanzu-enrich gen`). Additive only.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS exporter_nb_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_platform LowCardinality(String);

ALTER TABLE sanzu.flows ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS exporter_nb_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_platform LowCardinality(String);
