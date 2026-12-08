-- 0101: 5-minute rollup of sanzu.flows (PRD S5, S7, S8). See docs/rollups.md.
-- flows_5m_local: one per replica, ReplicatedSummingMergeTree keyed by every dimension;
-- bytes, packets, flow_count are summed on merge (unscaled: sampling_rate is a key column).
-- flows_5m_mv: fires on inserts into each replica's flows_local (Distributed inserts land on
-- one replica; the replicated target copies the rollup part to the other). New rows only.

CREATE TABLE IF NOT EXISTS sanzu.flows_5m_local ON CLUSTER '{cluster}'
(
    time_received       DateTime,
    sampling_rate       UInt64,
    flow_type           LowCardinality(String),

    exporter_address    IPv6,
    exporter_name       LowCardinality(String),
    exporter_site       LowCardinality(String),
    exporter_role       LowCardinality(String),

    in_if_index         UInt32,
    out_if_index        UInt32,
    in_if_name          LowCardinality(String),
    in_if_description   LowCardinality(String),
    in_if_boundary      LowCardinality(String),
    out_if_name         LowCardinality(String),
    out_if_description  LowCardinality(String),
    out_if_boundary     LowCardinality(String),
    in_if_speed         UInt64,
    out_if_speed        UInt64,

    src_as              UInt32,
    dst_as              UInt32,
    src_country         LowCardinality(String),
    dst_country         LowCardinality(String),
    src_net_name        LowCardinality(String),
    src_net_site        LowCardinality(String),
    src_net_role        LowCardinality(String),
    src_net_tenant      LowCardinality(String),
    dst_net_name        LowCardinality(String),
    dst_net_site        LowCardinality(String),
    dst_net_role        LowCardinality(String),
    dst_net_tenant      LowCardinality(String),

    ip_version          UInt8,
    proto               UInt8,
    tcp_flags           UInt16,
    ip_tos              UInt8,
    forwarding_status   UInt8,

    bytes               UInt64,
    packets             UInt64,
    flow_count          UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', (bytes, packets, flow_count))
PARTITION BY toYYYYMMDD(time_received)
ORDER BY (time_received, exporter_address, in_if_index, out_if_index,
          sampling_rate, flow_type, exporter_name, exporter_site, exporter_role,
          in_if_name, in_if_description, in_if_boundary,
          out_if_name, out_if_description, out_if_boundary, in_if_speed, out_if_speed,
          src_as, dst_as, src_country, dst_country,
          src_net_name, src_net_site, src_net_role, src_net_tenant,
          dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
          ip_version, proto, tcp_flags, ip_tos, forwarding_status)
TTL time_received + INTERVAL 90 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS sanzu.flows_5m ON CLUSTER '{cluster}'
AS sanzu.flows_5m_local
ENGINE = Distributed('{cluster}', sanzu, flows_5m_local, rand());

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.flows_5m_mv ON CLUSTER '{cluster}'
TO sanzu.flows_5m_local
AS SELECT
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
    ip_version, proto, tcp_flags, ip_tos, forwarding_status;
