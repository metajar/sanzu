# Rollup tables: `sanzu.flows_1m`, `flows_5m`, `flows_1h`

Pre-aggregated copies of `sanzu.flows` (PRD S5, S7, S8) for dashboards over longer time ranges. The DDL is in `clickhouse/migrations/0100_flows_1m.sql`, `0101_flows_5m.sql` and `0102_flows_1h.sql`; `tests/rollups.sh` checks them against a running stack.

## Tables

For each rollup `R` in `1m`, `5m`, `1h`:

| Object | Kind | Notes |
|---|---|---|
| `sanzu.flows_R_local` | `ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', (bytes, packets, flow_count))` | One per replica. Holds the data. |
| `sanzu.flows_R` | `Distributed(sanzu, sanzu, flows_R_local, rand())` | Queries read here. |
| `sanzu.flows_R_mv` | Materialized view `TO sanzu.flows_R_local`, `FROM sanzu.flows_local` | Aggregates each insert block. |

| Rollup | `time_received` bucket | Partition | TTL (`ttl_only_drop_parts = 1`) |
|---|---|---|---|
| `flows_1m` | `toStartOfMinute` | `toYYYYMMDD(time_received)` | 7 days |
| `flows_5m` | `toStartOfFiveMinute` | `toYYYYMMDD(time_received)` | 90 days |
| `flows_1h` | `toStartOfHour` | `toYYYYMM(time_received)` | 365 days |

`sanzu.flows` keeps raw rows for 15 days.

### How rows get there

Connect inserts into the Distributed table `sanzu.flows`. With `internal_replication`, each insert block goes to one replica's `flows_local`. The MVs live on every replica and fire on that local insert; they write the aggregated block into that replica's `flows_R_local`, and replication copies the rollup part to the other replica. Parts fetched by replication do not fire MVs, so nothing is counted twice.

The MVs see new inserts only. Rows already in `flows` when the migrations ran are not rolled up (see [Backfill](#backfill)).

## Columns

The rollups have the same column names and types as `flows`, so dashboard SQL works against any of the four tables by swapping the table name.

- `time_received DateTime`: the bucket start.
- Dimensions, all part of `ORDER BY` (in this order after `time_received`): `exporter_address`, `in_if_index`, `out_if_index`, `sampling_rate`, `flow_type`, `exporter_name`, `exporter_site`, `exporter_role`, `in_if_name`, `in_if_description`, `in_if_boundary`, `out_if_name`, `out_if_description`, `out_if_boundary`, `in_if_speed`, `out_if_speed`, `src_as`, `dst_as`, `src_country`, `dst_country`, `src_net_name`, `src_net_site`, `src_net_role`, `src_net_tenant`, `dst_net_name`, `dst_net_site`, `dst_net_role`, `dst_net_tenant`, `ip_version`, `proto`, `tcp_flags`, `ip_tos`, `forwarding_status`.
- Measures, all `UInt64`: `bytes` = `sum(bytes)`, `packets` = `sum(packets)`, `flow_count` = `count()` of raw flows. Unscaled.
- Not in the rollups: `src_addr`, `dst_addr`, `src_port`, `dst_port` (PRD S5, X3: addresses and ports stay in `flows` only, 15 days), `time_flow_start`, `time_flow_end` (not the bucketing time), `enrich_missing` (a data-quality flag, kept in `flows`).

## Querying

- Always `sum()` the measures and `GROUP BY` what you need. SummingMergeTree collapses rows with equal keys only when parts merge, and merges happen in the background, so one key can be in several unmerged rows.
- Flow counts: `count()` on `flows`, `sum(flow_count)` on a rollup.
- Rates: divide by the bucket width, never less than the table resolution (60, 300 or 3600 s).

### Sampling rate

`bytes` and `packets` are stored as reported. Scaling happens only at query time, which is why `sampling_rate` is a key column: each rollup row has a single sampling rate, so scaling stays exact after aggregation.

A `sampling_rate` of 0 means neither the flow nor the exporter inventory knew the rate. When goflow2 reports 0, `enrich_exporter` fills in the exporter's `sampling_rate` from `connect/data/exporters.csv` if it has one ([docs/enrichment.md](enrichment.md#exporter-sampling-rate)), so a 0 that reaches ClickHouse is a genuine unknown. Such flows carry `sampling` in `enrich_missing` in the raw `flows` table (the rollups do not keep `enrich_missing`). The Docker generator always sends 0 from exporters that are not in the inventory, so its flows are flagged.

Rate 0 is still treated as 1 (unsampled). Every dashboard uses exactly:

```sql
sum(bytes   * if(sampling_rate = 0, 1, sampling_rate))
sum(packets * if(sampling_rate = 0, 1, sampling_rate))
```

If an exporter really samples but neither reports its rate nor has one in the inventory, its traffic is under-counted by that rate. The traffic overview dashboard shows the share of bytes with `sampling_rate = 0` ("Traffic with unknown sampling rate"), and the Prometheus alert `SanzuExporterUnknownSamplingRate` fires per exporter when that share is above 1% for 15 minutes. The share is over reported bytes, unscaled on both sides (`sumIf(bytes, sampling_rate = 0) / sum(bytes)`), so it is the share of the exporter's records' bytes that lost their rate: a 1:100 exporter with 1 record in 10 at rate 0 reads 10%. Dividing by scaled bytes would read about 0.1% and the alert would miss it. The fix is to make the exporter send its sampler option table, or to set its `sampling_rate` in `exporters.csv`. The inventory rate applies only to flows ingested after Connect restarts with it; stored rows are not rescaled.

## Backfill

To roll up rows that were in `flows` before the migrations ran (a one-off on an existing install), run once per rollup, picking a cut-off `T` before which the MVs were not yet running (for example the `applied_at` of `0100_flows_1m.sql` in `sanzu.schema_migrations`). Rows at or after `T` are already rolled up; including them would count them twice.

```sql
INSERT INTO sanzu.flows_1m   -- likewise flows_5m with toStartOfFiveMinute, flows_1h with toStartOfHour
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
    sum(bytes) AS bytes, sum(packets) AS packets, count() AS flow_count
FROM (SELECT * FROM sanzu.flows
      WHERE time_received < T)   -- e.g. toDateTime('2026-12-04 12:00:00'); filter in a subquery so
GROUP BY ALL;                    -- it applies to the raw time, not the bucket alias
```

The raw table holds only 15 days, so a backfill can recover at most that much history.

## Tests

`tests/rollups.sh` (after `make up`) checks, quiet on success:

1. Schema on both replicas: engine, partition key, TTL, sort key prefix and exact column list of each `_local` table; the Distributed tables; the MVs reading `flows_local`.
2. Exact per-bucket `sum(bytes)`, `sum(packets)`, `sum(flow_count)` for synthetic rows (unique `flow_type = 'TEST-...'`, mixed sampling rates including 0, spread over one minute, two 5-minute buckets and two hours), read through each Distributed table and each replica's `_local` table.
3. Generator rows reach `flows` and all three rollups within 90 s.
