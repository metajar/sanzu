-- 0300: columns of the customer enricher (written by `sanzu-enrich gen`). Additive only.

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS src_customer_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_name LowCardinality(String);

ALTER TABLE sanzu.flows ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS src_customer_name LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_name LowCardinality(String);
