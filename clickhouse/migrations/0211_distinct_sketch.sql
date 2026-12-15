-- 0211: distinct-address sketch tables (T10, docs/benchmarks/distinct-sketch.md).
-- flows_distinct_5m_local / flows_distinct_1h_local: ReplicatedAggregatingMergeTree keyed by time bucket,
-- exporter and interface pair; src_addrs / dst_addrs hold uniqCombined64(14) states over src_addr /
-- dst_addr. Merge the states (uniqCombined64Merge(14)) over any set of rows for "how many distinct
-- source / destination addresses" without a raw scan. Estimates only: the dashboard shows the measured
-- error next to every value. Precision 14 per the pick rule in the benchmark doc.
-- The MVs read sanzu.flows_local, like the rollup MVs; the 0201 reconcile checks do not read these tables (0218
-- has their own).
-- New rows only (no backfill: states cannot be rebuilt from the rollups, which have no addresses).

CREATE TABLE IF NOT EXISTS sanzu.flows_distinct_5m_local ON CLUSTER '{cluster}'
(
    time_received       DateTime,
    exporter_address    IPv6,
    in_if_index         UInt32,
    out_if_index        UInt32,
    in_if_boundary      LowCardinality(String),
    out_if_boundary     LowCardinality(String),
    src_addrs           AggregateFunction(uniqCombined64(14), IPv6),
    dst_addrs           AggregateFunction(uniqCombined64(14), IPv6)
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
PARTITION BY toYYYYMMDD(time_received)
ORDER BY (time_received, exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary)
TTL time_received + INTERVAL 90 DAY
SETTINGS ttl_only_drop_parts = 1, replicated_deduplication_window = 100000;

CREATE TABLE IF NOT EXISTS sanzu.flows_distinct_5m ON CLUSTER '{cluster}'
AS sanzu.flows_distinct_5m_local
ENGINE = Distributed('{cluster}', sanzu, flows_distinct_5m_local, rand());

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.flows_distinct_5m_mv ON CLUSTER '{cluster}'
TO sanzu.flows_distinct_5m_local
AS SELECT
    toStartOfFiveMinutes(time_received) AS time_received,
    exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary,
    uniqCombined64State(14)(src_addr) AS src_addrs,
    uniqCombined64State(14)(dst_addr) AS dst_addrs
FROM sanzu.flows_local
GROUP BY time_received, exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary;

CREATE TABLE IF NOT EXISTS sanzu.flows_distinct_1h_local ON CLUSTER '{cluster}'
(
    time_received       DateTime,
    exporter_address    IPv6,
    in_if_index         UInt32,
    out_if_index        UInt32,
    in_if_boundary      LowCardinality(String),
    out_if_boundary     LowCardinality(String),
    src_addrs           AggregateFunction(uniqCombined64(14), IPv6),
    dst_addrs           AggregateFunction(uniqCombined64(14), IPv6)
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
PARTITION BY toYYYYMM(time_received)
ORDER BY (time_received, exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary)
TTL time_received + INTERVAL 365 DAY
SETTINGS ttl_only_drop_parts = 1, replicated_deduplication_window = 100000;

CREATE TABLE IF NOT EXISTS sanzu.flows_distinct_1h ON CLUSTER '{cluster}'
AS sanzu.flows_distinct_1h_local
ENGINE = Distributed('{cluster}', sanzu, flows_distinct_1h_local, rand());

CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.flows_distinct_1h_mv ON CLUSTER '{cluster}'
TO sanzu.flows_distinct_1h_local
AS SELECT
    toStartOfHour(time_received) AS time_received,
    exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary,
    uniqCombined64State(14)(src_addr) AS src_addrs,
    uniqCombined64State(14)(dst_addr) AS dst_addrs
FROM sanzu.flows_local
GROUP BY time_received, exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary;
