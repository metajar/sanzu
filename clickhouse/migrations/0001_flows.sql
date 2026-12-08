-- 0001: per-flow table. Columns are the contract published in docs/schema.md.
-- flows_local holds the data on every replica; flows is the Distributed table Connect writes to.

CREATE TABLE IF NOT EXISTS sanzu.flows_local ON CLUSTER '{cluster}'
(
    time_received       DateTime,
    time_flow_start     DateTime,
    time_flow_end       DateTime,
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

    src_addr            IPv6,
    dst_addr            IPv6,
    src_port            UInt16,
    dst_port            UInt16,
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

    enrich_missing      Array(LowCardinality(String))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
PARTITION BY toYYYYMMDD(time_received)
ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)
TTL time_received + INTERVAL 15 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS sanzu.flows ON CLUSTER '{cluster}'
AS sanzu.flows_local
ENGINE = Distributed('{cluster}', sanzu, flows_local, rand());
