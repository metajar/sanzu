# ClickHouse schema: `sanzu.flows`

ClickHouse image: `clickhouse/clickhouse-server:26.8.55.16` and `clickhouse/clickhouse-keeper:26.8.55.16` (26.8 LTS), pinned in `deploy/docker/clickhouse.yaml`.

This file publishes the column contract that the Connect pipeline writes and the dashboards read. The DDL is in `clickhouse/migrations/0001_flows.sql`.

## Tables

| Table | Engine | Notes |
|---|---|---|
| `sanzu.flows_local` | `ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')` | One per replica. `PARTITION BY toYYYYMMDD(time_received)`, `ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)`, `TTL time_received + INTERVAL 15 DAY`, `ttl_only_drop_parts = 1`. |
| `sanzu.flows` | `Distributed(sanzu, sanzu, flows_local, rand())` | Connect inserts here (PRD S3). Queries read here. |
| `sanzu.schema_migrations` | `ReplicatedMergeTree`, `version String, applied_at DateTime` | Written by `clickhouse/migrate.sh`. |

The rollup tables `flows_1m`, `flows_5m` and `flows_1h` are described in [docs/rollups.md](rollups.md).

Cluster `sanzu`: 1 shard (`{shard}` = `01`), replicas `clickhouse-01` and `clickhouse-02`, coordinated by `clickhouse-keeper:9181`. All DDL uses `IF NOT EXISTS` and `ON CLUSTER '{cluster}'` (the `cluster` macro, `sanzu` in Docker, `clickhouse.cluster` in Helm); `Distributed` tables name `'{cluster}'` too.

## Columns

Omitted fields take their type's default: strings `''`, numbers `0`, arrays `[]`, IPv6 `::`. Times are unix seconds. IP addresses are IPv6 text; IPv4 is written as `::ffff:a.b.c.d`.

| Column | Type | Default | Filled by |
|---|---|---|---|
| `time_received` | `DateTime` | 0 | normalize (goflow2 `time_received_ns`) |
| `time_flow_start` | `DateTime` | 0 | normalize |
| `time_flow_end` | `DateTime` | 0 | normalize |
| `sampling_rate` | `UInt64` | 0 | normalize |
| `flow_type` | `LowCardinality(String)` | '' | normalize (goflow2 type name, e.g. `NETFLOW_V9`, `IPFIX`, `SFLOW_5`) |
| `exporter_address` | `IPv6` | `::` | normalize (`sampler_address`) |
| `exporter_name` | `LowCardinality(String)` | '' | enrich_exporter |
| `exporter_site` | `LowCardinality(String)` | '' | enrich_exporter |
| `exporter_role` | `LowCardinality(String)` | '' | enrich_exporter |
| `in_if_index` | `UInt32` | 0 | normalize |
| `out_if_index` | `UInt32` | 0 | normalize |
| `in_if_name` | `LowCardinality(String)` | '' | enrich_interface |
| `in_if_description` | `LowCardinality(String)` | '' | enrich_interface |
| `in_if_boundary` | `LowCardinality(String)` | '' | enrich_interface (`''`, `external`, `internal`) |
| `out_if_name` | `LowCardinality(String)` | '' | enrich_interface |
| `out_if_description` | `LowCardinality(String)` | '' | enrich_interface |
| `out_if_boundary` | `LowCardinality(String)` | '' | enrich_interface (`''`, `external`, `internal`) |
| `in_if_speed` | `UInt64` (bit/s) | 0 | enrich_interface |
| `out_if_speed` | `UInt64` (bit/s) | 0 | enrich_interface |
| `src_addr` | `IPv6` | `::` | normalize |
| `dst_addr` | `IPv6` | `::` | normalize |
| `src_port` | `UInt16` | 0 | normalize |
| `dst_port` | `UInt16` | 0 | normalize |
| `src_as` | `UInt32` | 0 | normalize (flow AS); enrich_geoip fills it when 0 (N7) |
| `dst_as` | `UInt32` | 0 | normalize (flow AS); enrich_geoip fills it when 0 (N7) |
| `src_country` | `LowCardinality(String)` | '' | enrich_geoip (ISO 3166 alpha-2) |
| `dst_country` | `LowCardinality(String)` | '' | enrich_geoip (ISO 3166 alpha-2) |
| `src_net_name` | `LowCardinality(String)` | '' | enrich_prefix |
| `src_net_site` | `LowCardinality(String)` | '' | enrich_prefix |
| `src_net_role` | `LowCardinality(String)` | '' | enrich_prefix |
| `src_net_tenant` | `LowCardinality(String)` | '' | enrich_prefix |
| `dst_net_name` | `LowCardinality(String)` | '' | enrich_prefix |
| `dst_net_site` | `LowCardinality(String)` | '' | enrich_prefix |
| `dst_net_role` | `LowCardinality(String)` | '' | enrich_prefix |
| `dst_net_tenant` | `LowCardinality(String)` | '' | enrich_prefix |
| `ip_version` | `UInt8` | 0 | normalize (from etype: 4, 6, 0 = unknown) |
| `proto` | `UInt8` | 0 | normalize |
| `tcp_flags` | `UInt16` | 0 | normalize |
| `ip_tos` | `UInt8` | 0 | normalize |
| `forwarding_status` | `UInt8` | 0 | normalize |
| `bytes` | `UInt64` | 0 | normalize (as reported, unscaled; PRD S8) |
| `packets` | `UInt64` | 0 | normalize (as reported, unscaled; PRD S8) |
| `enrich_missing` | `Array(LowCardinality(String))` | `[]` | each processor appends its own name (`exporter`, `interface`, `geoip`, `prefix`) on a miss |

How the `enrich_*` processors fill their columns and when they flag `enrich_missing` is described in [enrichment.md](enrichment.md).

The [enrichers](enrichers.md) add their own columns after these (migrations `03NN_enrich_<name>.sql`; empty unless the enricher is on) and their own flags (`<name>`, `<name>:unavailable`, `<name>:stale`). The generated list is [schema-enrichers.md](schema-enrichers.md).

Bytes and packets are not multiplied by `sampling_rate`; queries scale them, e.g. `sum(bytes * sampling_rate)`.

## Example row

One line of `INSERT INTO sanzu.flows FORMAT JSONEachRow`, as normalize writes it with every column set (shown wrapped here; on the wire it is one line):

```json
{"time_received":1764892800,"time_flow_start":1764892790,"time_flow_end":1764892799,
 "sampling_rate":1000,"flow_type":"IPFIX",
 "exporter_address":"::ffff:192.0.2.1","exporter_name":"edge-1","exporter_site":"central","exporter_role":"edge",
 "in_if_index":10,"out_if_index":20,
 "in_if_name":"xe-0/0/1","in_if_description":"transit-a","in_if_boundary":"external",
 "out_if_name":"xe-0/0/2","out_if_description":"core-1","out_if_boundary":"internal",
 "in_if_speed":10000000000,"out_if_speed":10000000000,
 "src_addr":"::ffff:198.51.100.7","dst_addr":"::ffff:10.1.2.3","src_port":443,"dst_port":51234,
 "src_as":64500,"dst_as":0,"src_country":"US","dst_country":"",
 "src_net_name":"","src_net_site":"","src_net_role":"","src_net_tenant":"",
 "dst_net_name":"office-lan","dst_net_site":"central","dst_net_role":"users","dst_net_tenant":"corp",
 "ip_version":4,"proto":6,"tcp_flags":24,"ip_tos":0,"forwarding_status":64,
 "bytes":1500,"packets":1,"enrich_missing":["prefix"]}
```

## Access

| User | Password | Rights |
|---|---|---|
| `default` | none | Everything (Docker only, PRD X2). Used by the migrator. |
| `sanzu_ingest` | none | Connect. `GRANT INSERT, SELECT ON sanzu.*`, profile `sanzu_ingest` (`distributed_foreground_insert = 1`), the same user and profile as the Helm chart. |
| `grafana` | `grafana` | `readonly = 2`, `GRANT SELECT ON sanzu.*`. |

Each replica serves Prometheus metrics on `:9363/metrics`.

## Migrations

`clickhouse/migrate.sh` (service `clickhouse-migrate`) waits for Keeper and every replica in cluster `sanzu`, creates database `sanzu` and `sanzu.schema_migrations` ON CLUSTER, then applies `clickhouse/migrations/NNNN_*.sql` in numeric order. It skips files already recorded and stops with a non-zero exit at the first failure. Env vars: `CLICKHOUSE_HOST` (`clickhouse-01`), `CLICKHOUSE_PORT` (`9000`), `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `MIGRATIONS_DIR` (`/migrations`). Changes are additive (PRD S9).

In Docker, the `clickhouse-ready` service starts only after `clickhouse-migrate` exits 0. It exists because `docker compose up --wait` counts any exited container as a failure, including one that exited 0, unless another service depends on it with `service_completed_successfully`. Other services can depend on `clickhouse-migrate` (`service_completed_successfully`) or on `clickhouse-ready`.
