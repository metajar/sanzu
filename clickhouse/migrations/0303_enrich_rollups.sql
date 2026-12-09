-- 0303: enricher outputs as rollup keys (written by `sanzu-enrich gen`). Additive only.
-- Each flows_{1m,5m,1h}_local gets the columns appended to its sorting key; the Distributed
-- tables get the columns; every replica is then checked to have them; only then is each MV
-- replaced in place (ALTER ... MODIFY QUERY, never dropped), then renamed away and back in one
-- statement so that its pushes are deduplicated as after a restart (the ALTER alone leaves
-- re-sent blocks counted twice in the rollups once a replica restarts). STOP CONNECT while this
-- runs (docs/enrichers.md#outputs-as-rollup-keys): an INSERT starting within a rename (~0.2 ms
-- per view) skips that view, and one landing between MODIFY QUERY and the rename and re-sent
-- later counts twice there (SanzuRollupMismatch, then a rebuild from raw).
-- Rows around the change may carry the empty value for the new keys (rows the old MV wrote
-- before the swap, rows already stored); totals stay exact, only the split by the new key is
-- partial for them. alter_sync = 2 makes every ALTER wait for all replicas: a replica must not
-- apply its MODIFY QUERY before it has the columns, or every INSERT on it fails its MV push.
-- Re-running is harmless: ADD COLUMN IF NOT EXISTS, and MODIFY ORDER BY / MODIFY QUERY / the
-- rename to the state already in place change nothing. See docs/rollups.md and
-- docs/benchmarks/enricher-rollups.md#mv-dedup-after-alter.

SET alter_sync = 2;
SET distributed_ddl_task_timeout = 900;

ALTER TABLE sanzu.flows_1m_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String),
    MODIFY ORDER BY (time_received, exporter_address, in_if_index, out_if_index,
          sampling_rate, flow_type, exporter_name, exporter_site, exporter_role,
          in_if_name, in_if_description, in_if_boundary,
          out_if_name, out_if_description, out_if_boundary, in_if_speed, out_if_speed,
          src_as, dst_as, src_country, dst_country,
          src_net_name, src_net_site, src_net_role, src_net_tenant,
          dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
          ip_version, proto, tcp_flags, ip_tos, forwarding_status, src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type);

ALTER TABLE sanzu.flows_1m ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String);

ALTER TABLE sanzu.flows_5m_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String),
    MODIFY ORDER BY (time_received, exporter_address, in_if_index, out_if_index,
          sampling_rate, flow_type, exporter_name, exporter_site, exporter_role,
          in_if_name, in_if_description, in_if_boundary,
          out_if_name, out_if_description, out_if_boundary, in_if_speed, out_if_speed,
          src_as, dst_as, src_country, dst_country,
          src_net_name, src_net_site, src_net_role, src_net_tenant,
          dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
          ip_version, proto, tcp_flags, ip_tos, forwarding_status, src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type);

ALTER TABLE sanzu.flows_5m ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String);

ALTER TABLE sanzu.flows_1h_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String),
    MODIFY ORDER BY (time_received, exporter_address, in_if_index, out_if_index,
          sampling_rate, flow_type, exporter_name, exporter_site, exporter_role,
          in_if_name, in_if_description, in_if_boundary,
          out_if_name, out_if_description, out_if_boundary, in_if_speed, out_if_speed,
          src_as, dst_as, src_country, dst_country,
          src_net_name, src_net_site, src_net_role, src_net_tenant,
          dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
          ip_version, proto, tcp_flags, ip_tos, forwarding_status, src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type);

ALTER TABLE sanzu.flows_1h ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS src_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS dst_customer_id LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_site LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_role LowCardinality(String),
    ADD COLUMN IF NOT EXISTS exporter_nb_tenant LowCardinality(String),
    ADD COLUMN IF NOT EXISTS in_if_nb_type LowCardinality(String),
    ADD COLUMN IF NOT EXISTS out_if_nb_type LowCardinality(String);

SELECT throwIf(count() != (SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster')) * 3 * 7,
    'rollup columns are not yet on every replica: not replacing the materialized views')
FROM clusterAllReplicas('{cluster}', system.columns)
WHERE database = 'sanzu' AND table IN ('flows_1m_local', 'flows_5m_local', 'flows_1h_local')
  AND name IN ('src_customer_id', 'dst_customer_id', 'exporter_nb_site', 'exporter_nb_role', 'exporter_nb_tenant', 'in_if_nb_type', 'out_if_nb_type') AND is_in_sorting_key;

ALTER TABLE sanzu.flows_1m_mv ON CLUSTER '{cluster}'
MODIFY QUERY
SELECT
    toStartOfMinute(time_received) AS time_received,
    sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type,
    sum(bytes) AS bytes,
    sum(packets) AS packets,
    count() AS flow_count
FROM sanzu.flows_local
GROUP BY
    time_received, sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type;

RENAME TABLE sanzu.flows_1m_mv TO sanzu.flows_1m_mv_0303, sanzu.flows_1m_mv_0303 TO sanzu.flows_1m_mv
    ON CLUSTER '{cluster}';

ALTER TABLE sanzu.flows_5m_mv ON CLUSTER '{cluster}'
MODIFY QUERY
SELECT
    toStartOfFiveMinute(time_received) AS time_received,
    sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type,
    sum(bytes) AS bytes,
    sum(packets) AS packets,
    count() AS flow_count
FROM sanzu.flows_local
GROUP BY
    time_received, sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type;

RENAME TABLE sanzu.flows_5m_mv TO sanzu.flows_5m_mv_0303, sanzu.flows_5m_mv_0303 TO sanzu.flows_5m_mv
    ON CLUSTER '{cluster}';

ALTER TABLE sanzu.flows_1h_mv ON CLUSTER '{cluster}'
MODIFY QUERY
SELECT
    toStartOfHour(time_received) AS time_received,
    sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type,
    sum(bytes) AS bytes,
    sum(packets) AS packets,
    count() AS flow_count
FROM sanzu.flows_local
GROUP BY
    time_received, sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    src_customer_id, dst_customer_id, exporter_nb_site, exporter_nb_role, exporter_nb_tenant, in_if_nb_type, out_if_nb_type;

RENAME TABLE sanzu.flows_1h_mv TO sanzu.flows_1h_mv_0303, sanzu.flows_1h_mv_0303 TO sanzu.flows_1h_mv
    ON CLUSTER '{cluster}';
