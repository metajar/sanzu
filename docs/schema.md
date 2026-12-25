# ClickHouse schema: `sanzu.flows`

ClickHouse image: `clickhouse/clickhouse-server:26.8.55.16` and `clickhouse/clickhouse-keeper:26.8.55.16` (26.8 LTS), pinned in `deploy/docker/clickhouse.yaml`.

This file publishes the column contract that the Connect pipeline writes and the dashboards read. The DDL is in `clickhouse/migrations/0001_flows.sql` and, for the provenance columns, `0200_provenance.sql`, and for what exactly-once delivery needs (the `sanzu_unit` column, the `prov_units` projection, the deduplication window, the sharding key), `0203_exactly_once.sql`, `0204_provenance_check.sql`, `0205_block_number.sql` and `0215_sanzu_unit.sql` (since 0.2.0, see [Exactly-once delivery: what it needs from the schema](#exactly-once-delivery-what-it-needs-from-the-schema)).

## Tables

| Table | Engine | Notes |
|---|---|---|
| `sanzu.flows_local` | `ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')` | One per replica. `PARTITION BY toYYYYMMDD(time_received)`, `ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)`, `TTL time_received + INTERVAL 3 DAY TO VOLUME 'cold', time_received + INTERVAL 15 DAY DELETE`, `ttl_only_drop_parts = 1`, storage policy `sanzu_tiered` (0213): 3 days on the data disk, then the `cold` disk; queries read both unchanged ([tiered retention](benchmarks/tiered-retention.md); tested on a Docker stack; installed on kind, single node). Since 0203 (0.2.0): column `sanzu_unit`, projection `prov_units` (which replaced `prov_bm`), `replicated_deduplication_window = 250000` (0216). |
| `sanzu.flows` | `Distributed(sanzu, sanzu, flows_local, kafka_partition + kafka_offset)` (before 0203, i.e. 0.1.x: `rand()`) | Queries read here. Connect in at-least-once mode inserts here (PRD S3); in exactly-once mode (the default since 0.2.0) the sink inserts into `flows_local` of the shard it computes from the same key. |
| `sanzu.schema_migrations` | `ReplicatedMergeTree`, `version String, applied_at DateTime` | Written by `clickhouse/migrate.sh`: one row per applied file, plus `started:<file>` rows ([more than one shard](#more-than-one-shard)). Replicated per shard. |
| `sanzu.flows_distinct_5m_local` / `flows_distinct_1h_local` | `ReplicatedAggregatingMergeTree`, `replicated_deduplication_window = 250000` | Migration 0211. Per time bucket, exporter, interface pair and boundary pair: `src_addrs`, `dst_addrs` as `AggregateFunction(uniqCombined64(14), IPv6)`. Partitioned by day (5m) and by month (1h), `TTL` 30 days (5m; 0214) / 365 days (1h). Filled by materialized views on `flows_local`, new rows only. |
| `sanzu.flows_distinct_5m` / `flows_distinct_1h` | `Distributed(sanzu, sanzu, flows_distinct_*_local, rand())` | Queries read here: `uniqCombined64Merge(14)(src_addrs)`. Estimates, not counts; compared with raw by `sanzu.distinct_reconcile` (0218). [Rollups: sketch tables](rollups.md#distinct-addresses-beyond-15-days-sketch-tables). |

The rollup tables `flows_1m`, `flows_5m` and `flows_1h` are described in [docs/rollups.md](rollups.md), and so is `sanzu.rollup_reconcile` (per replica, 30 days), where the refreshable view `sanzu.rollup_reconcile_mv` writes a raw-against-rollup check every 15 minutes ([Reconciliation](rollups.md#reconciliation-raw-against-the-rollups)).

`sanzu.flows_local` has two skip indexes (migration 0212): `src_addr_bf` and `dst_addr_bf`, `bloom_filter(0.01)`, granularity 4, on `src_addr` and `dst_addr`. They serve equality filters only (not CIDR ranges or busy hosts) and coexist with the projection `prov_units` (0203/0215): the sink's offset lookup reads `prov_units`. The migration materializes them for existing parts as a background mutation ([rollups.md](rollups.md#searching-raw-flows-by-address)).

The three rollup tables also have seven enricher key columns (migration 0303): `exporter_nb_site`, `exporter_nb_role`, `exporter_nb_tenant`, `in_if_nb_type`, `out_if_nb_type`, `src_customer_id`, `dst_customer_id`, appended to their sorting keys. They are the "Rollup" column of [schema-enrichers.md](schema-enrichers.md); rows rolled up before the migration carry the empty value ([rollups.md](rollups.md#enricher-keys)).

Bytes on disk per flow (3,000,000 zipf flows, enrichers on): 38.6 in `flows_local`; 16.0, 14.5 and 13.8 per row in `flows_1m`, `flows_5m` and `flows_1h`. The rollup figures are an upper bound for the independent-dimension zipf generator, not a forecast ([rollups.md](rollups.md#sizing-rows-and-disk-per-flow)). Per-column codecs were measured and not adopted, so no codec migration exists (no `0210`).

Cluster `sanzu`: 1 shard (`{shard}` = `01`), replicas `clickhouse-01` and `clickhouse-02`, coordinated by `clickhouse-keeper:9181`. `sanzu.provenance_check` (one per replica, 30 days) holds the duplicate check of [Exactly-once delivery](#exactly-once-delivery-what-it-needs-from-the-schema). All `CREATE` statements use `IF NOT EXISTS` and `ON CLUSTER '{cluster}'` (the `cluster` macro, `sanzu` in Docker, `clickhouse.cluster` in Helm); `Distributed` tables name `'{cluster}'` too.

## Columns

Omitted fields take their type's default: strings `''`, numbers `0`, arrays `[]`, IPv6 `::` (the two provenance columns have their own defaults). Times are unix seconds. IP addresses are IPv6 text; IPv4 is written as `::ffff:a.b.c.d`.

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
| `kafka_partition` | `UInt16` | **65535** | normalize: partition of the `flows-raw` record ([Provenance](#provenance)) |
| `kafka_offset` | `UInt64` | **18446744073709551615** | normalize: offset of the `flows-raw` record |
| `sanzu_unit` | `UInt64` | 0 | the exactly-once sink, not the pipeline's row: `gen<<32 | n+1`, the generation and the INSERT's unit index + 1 (migration 0203/0215) |

How the `enrich_*` processors fill their columns and when they flag `enrich_missing` is described in [enrichment.md](enrichment.md).

The [enrichers](enrichers.md) add their own columns after these (migrations `03NN_enrich_<name>.sql`; empty unless the enricher is on) and their own flags (`<name>`, `<name>:unavailable`, `<name>:stale`). The generated list is [schema-enrichers.md](schema-enrichers.md).

Bytes and packets are not multiplied by `sampling_rate`; queries scale them, e.g. `sum(bytes * sampling_rate)`.

## Example row

One line of `INSERT INTO sanzu.flows FORMAT JSONEachRow`, as normalize writes it with every column set (shown wrapped here; on the wire it is one line):

```json
{"time_received":1764892800,"time_flow_start":1764892790,"time_flow_end":1764892799,
 "sampling_rate":1000,"flow_type":"IPFIX",
 "exporter_address":"::ffff:192.168.1.1","exporter_name":"edge-1","exporter_site":"central","exporter_role":"edge",
 "in_if_index":3,"out_if_index":7,
 "in_if_name":"xe-0/0/1","in_if_description":"transit-a","in_if_boundary":"external",
 "out_if_name":"xe-0/0/2","out_if_description":"core-1","out_if_boundary":"internal",
 "in_if_speed":10000000000,"out_if_speed":10000000000,
 "src_addr":"::ffff:198.51.100.7","dst_addr":"::ffff:10.20.2.3","src_port":443,"dst_port":51234,
 "src_as":64500,"dst_as":0,"src_country":"US","dst_country":"",
 "src_net_name":"","src_net_site":"","src_net_role":"","src_net_tenant":"",
 "dst_net_name":"office-lan","dst_net_site":"central","dst_net_role":"users","dst_net_tenant":"corp",
 "ip_version":4,"proto":6,"tcp_flags":24,"ip_tos":0,"forwarding_status":64,
 "bytes":1500,"packets":1,"enrich_missing":[],
 "kafka_partition":7,"kafka_offset":1224}
```

It is what the pipeline makes of `connect/tests/fixtures/flow_doc_example.json` with the sample data in `connect/data/` (checked by `connect/tests/pipeline_test.yaml`). The source is a public address outside our prefixes and the destination is private with no AS or country in the test GeoIP data; neither is a miss.

## Provenance

Every raw row names the `flows-raw` Kafka record it came from. goflow2 writes one record per flow, so `(kafka_partition, kafka_offset)` identifies a flow:

- the same pair stored twice is the same flow stored twice (in at-least-once mode a redelivery after a retry, restart or rebalance; in exactly-once mode it should not happen: [delivery.md](delivery.md));
- an offset between a partition's first and last that no row has is a record that was not stored: dead-lettered to `flows-dlq`, or lost.

The rollups do not have these columns. In at-least-once mode duplicate rows are counted twice in the rollups too, since they fire on insert.

**Rows without provenance** read as `kafka_partition = 65535`, `kafka_offset = 18446744073709551615`: rows stored before migration 0200, rows of a 0.1.x `flows-dlq` record replayed later, and rows inserted by hand without the columns. No real record has these values. Filter `kafka_partition != 65535` in any query on the pair.

**What it can and cannot see.** The audit covers flows that got a `flows-raw` offset, over the window you give it, while both the raw rows (15-day TTL) and, for the dead-letter split, the `flows-dlq` records are retained. Within that scope it finds redelivered duplicates exactly, and acknowledged records that are neither stored nor dead-lettered (a record dropped inside Connect without a DLQ record shows as `unexplained`), as long as they lie between stored rows of their partition in the window. Offsets before the first or after the last stored row of a partition in the window are not seen, except that a window reaching the newest stored row is extended to Connect's committed offset when Kafka is read (`--docker` or `--committed`); a partition with no stored row in the window is not seen at all (see below). **A clean audit does not prove nothing was lost:** if records were lost with nothing of theirs stored around them (for example Connect committing offsets before ClickHouse had the rows and then dying), the audit reports 0 missing. Measured: a deliberately early-committing pipeline lost all 150,000 records of a fault and the audit reported nothing ([benchmarks/insert-faults.md](benchmarks/insert-faults.md)). Loss of that kind shows as a gap between Kafka's offsets and the stored rows only when the window holds stored rows on both sides. It cannot see:

- **loss before Kafka**: UDP drops ahead of or inside goflow2 (counted separately: `goflow2/README.md`), and records that goflow2 up to 0.1.1 had produced with `acks=1` and that a crashing broker lost before replicating them (the new leader reuses those offsets, so no gap appears; `deploy/helm/README.md`, known limit);
- **duplicates made before Kafka**: an exporter or goflow2 sending a flow twice gives two offsets;
- **anything outside the scope above**: offsets lost at a window's edges, a partition with no stored row in the window, rows past the raw TTL, and dead-letter records past `flows-dlq` retention (those then count as `unexplained`);
- **another topic incarnation**: the pair is only unique within one `flows-raw` topic. Deleting and recreating the topic (or losing Kafka's data) restarts offsets, and two Kafka clusters writing into one table share them; the audit warns when different flows share a pair (`conflicting_pairs`), and then its other counts cannot be trusted.

It assumes offsets in `flows-raw` are consecutive, which holds for its producers (goflow2 and the DLQ replay, neither transactional) and its delete retention policy. A transactional producer or a compacted topic would leave offsets that never held a record; those would show as `unexplained`, never hide a loss. A decode-stage DLQ replay re-produces the record under a new offset; its original offset is explained by the `sanzu_source` header while the DLQ record is retained ([dlq-replay.md](dlq-replay.md#provenance-of-replayed-rows)).

**Repair.** There is no tested procedure for removing duplicate raw rows. The copies are identical in every column, so a delete `WHERE kafka_partition = p AND kafka_offset = o` removes **all** of them, not the extra ones. A redelivery duplicate (at-least-once mode) was counted in the rollups too, so after raw is repaired those hours must also be rebuilt from raw ([rollups.md](rollups.md#rebuild-a-rollup-from-raw)); a block doubled in raw alone by a ClickHouse crash left the rollups right ([benchmarks/insert-faults.md](benchmarks/insert-faults.md)). Until then, leave the rows and record the hours. Once raw rows have expired, rollups cannot be repaired from them. How to delete rows at all, on a table with the `prov_units` projection: [Deleting raw rows](#deleting-raw-rows-gdpr-style).

**Upgrading.** The migration runs before Connect writes the columns (Docker: Connect depends on `clickhouse-migrate`; Helm: the migration hook runs before the rollout). A running Connect only starts writing provenance once it restarts with the new `pipeline.yaml`; until all replicas have, their rows have none. **Docker:** `make up` applies the migration but does not restart a running Connect, whose container definition did not change: run `docker compose -f deploy/docker/compose.yaml restart connect` (with `--env-file .env` if you use one).

**Connect newer than the schema** (a column not migrated yet, this one or a later one): the rows are held, never stored without the value and never dead-lettered. The `sanzu_ingest` profile sets `input_format_skip_unknown_fields=0`, so ClickHouse rejects the INSERT with `Code: 117 ... Unknown field found while parsing`, and the pipeline treats that one error as transient: it retries, commits no offset, and consumer lag rises. Apply the migration and the held rows are stored; nothing needs restarting. (The exactly-once sink does not get that far without `sanzu_unit`: it refuses to start and names migration 0215.) Consequences:

- Ingest of the affected batches stops until the column exists, also for a field no migration will ever add (a misspelt field from a custom processor). `flows-raw` retention (48 h) is the deadline: records older than that are lost. `SanzuConnectOutputErrors` watches the failing outputs and `SanzuKafkaConsumerLagHigh` the backlog.
- Any other ClickHouse user that Connect is pointed at needs the same setting. With `1` (the ClickHouse default) the value is silently dropped.
- A migration must add a column to `flows_local` before `flows`, as 0200 does. With the column only on `flows`, ClickHouse answers `Code: 16`, a data error, and the rows go to `flows-dlq` (not stored, replayable as `insert:16`).

Measured on the Docker stack (2026-12-08, load average 15-29) by dropping both columns under a running Connect for about 2 minutes, including a Connect restart: nothing reached `flows-dlq`, no row was stored and no offset committed while they were missing; lag rose from 336 to 9,120 records. After re-running 0200, all 9,696 held offsets were stored once each (`audit` over the period: 0 duplicates, 0 missing), the last of them within 65 s of the migration.

### Audit

```sh
clickhouse/audit/provenance.py --docker                    # last 24 h up to 5 minutes ago
clickhouse/audit/provenance.py --docker --from 2026-12-07T00:00:00Z --to 2026-12-08T00:05:00Z
```

It reports, for the rows with `time_received` in the window:

| Result | Meaning |
|---|---|
| `duplicate_rows`, `duplicate_pairs` | rows beyond the first of a pair, and the number of pairs. Exact: every copy has the same `time_received`, so a window edge cannot split one |
| `missing` | per partition, offsets between the window's first and last that no row has (a row with an earlier or later `time_received` counts: see `--lookback`, default 7 days before the window) |
| `dead_lettered` | missing offsets that a `flows-dlq` record names (header `sanzu_source`) |
| `pending` | missing offsets Connect has not committed yet |
| `unexplained` | the rest: investigate these |
| `conflicting_pairs`, `reused_offsets` | different flows share a pair (see above): the other counts cannot be trusted |

Exit status: 0 clean, 1 duplicates or unexplained offsets, 2 the audit could not run. `--json` gives the per-partition figures and examples.

- `--docker` reads the committed offsets and `flows-dlq` of this directory's Docker stack. Elsewhere, set `CLICKHOUSE_URL`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` and pass `--committed FILE` (lines `partition offset`, from `kafka-consumer-groups.sh --describe`) and `--dlq-headers FILE` (`kcat -C -e -q -f '%h\n'` of `flows-dlq`). Without them, dead-lettered records count as unexplained. A read-only user is enough.
- **Window edges.** Offsets lost just before the window's first or after its last stored offset are not counted, and a partition with no stored row at all is not reported. Overlap consecutive windows by a few minutes. When the window reaches the newest stored row and committed offsets are known, it is extended to them, so acknowledged records that were never stored show.
- **Dead-lettered records** can only be matched while they are in `flows-dlq` (its retention), and only those written since 0.2.0 (older ones have no `sanzu_source`).
- Rows older than the 15-day TTL are gone: audit well inside it. Run it on a settled window; a replica that lags can show offsets as missing that are on the other one.

A `flows-dlq` replay keeps the invariant: [dlq-replay.md](dlq-replay.md#provenance-of-replayed-rows).

**Dashboard.** *Pipeline health* has a row *Provenance*, collapsed so that it queries only when opened: duplicate rows over time (exact) and the number of offsets without a row (a quick count that does not separate dead-lettered or pending ones; its description lists what else it includes).

**Cost** (measured 2026-12-08, Docker stack on a 16-core host that other stacks loaded, load average 15-20, ClickHouse limited to 3 CPUs; a synthetic 57.6 million rows in 24 partitions, one hour at 16,000 flows/s):

| | Time | Peak query memory |
|---|---|---|
| duplicate panel | 4.4-5.2 s | 26 MB |
| missing-offsets panel | 4.5-4.8 s | 16 MB |
| audit, nothing wrong | 7.5 s | 13 MB |
| audit, 1,000 duplicates and 500 gaps to list | 22 s | 513 MB |

The Grafana user is limited to 1 GB and 120 s, so over the default 1 h range there is ample room. Longer ranges were not measured: if time grows linearly, 6 h at 16,000 flows/s takes about 30 s and the 120 s limit is reached at about a day (the panel then shows an error, not a partial figure). The missing-offsets panel reads from the start of the range to now, so a range in the past costs as much as the whole time since then.

### Storage

Measured 2026-12-08 on 1,200,000 rows of load-test traffic (`make bench-loadtest LOADTEST_RATE=8000 LOADTEST_DURATION=150`: 260 exporters, 24 partitions), one merged part, `system.parts_columns`; load average about 19:

| `kafka_offset` codec | bytes/row |
|---|---|
| default (LZ4) | 4.10 |
| `ZSTD(1)` | 2.36 |
| `DoubleDelta, ZSTD(1)` | 2.10 |
| `T64, ZSTD(1)` | 2.05 |
| **`Delta(8), ZSTD(1)`** (used) | **1.80** |

`kafka_partition` takes 0.010 bytes/row by default and 0.002 with `ZSTD(1)` (used). The two columns add about **1.8 bytes per row**. From the same run's per-column sizes, a raw row is 8.9 bytes of compressed column data without them and 10.7 with them, so they are about **17 %** of it. Real traffic and other partition counts will differ.

## Exactly-once delivery: what it needs from the schema

Migrations 0203, 0204, 0205, 0215, 0216, 0217 and 0220 (0205: persist `_block_number` per row on `flows_local`, +0.17 % of its compressed size, so that the sink can identify an INSERT's rows after a merge) belong to exactly-once delivery ([delivery.md](delivery.md)); they are applied by the same migrator as every other and are safe to run twice.

| Piece | What it is | Why |
|---|---|---|
| Column `sanzu_unit UInt64 DEFAULT 0` on `flows_local` and `flows` (the sink refuses to start on `UInt32`, the type before the release) | `gen<<32 | n+1`: the generation and the unit index of the INSERT that wrote the row, plus 1. 0 for rows written without it (before the upgrade, at-least-once, 0.1.1). One value per part, so it compresses to about nothing | It is what the sink counts to choose the next token ([delivery.md](delivery.md#how-it-works)). Without it the sink refuses to start |
| Projection `prov_units` on `flows_local` | An aggregate projection per (day, `kafka_partition`, `kafka_offset / 1024`, `sanzu_unit`) holding the bitmap of stored offsets, `index_granularity = 64`. A fresh 0203 builds it for existing parts with a background `MATERIALIZE PROJECTION` mutation. It replaces `prov_bm` (the same without `sanzu_unit`) of the pre-release 0203 | Before every INSERT the sink asks which offsets of its block are already stored and which units its cell holds. With `prov_bm` this read about 128 projection rows: 6-7 ms of ClickHouse CPU per lookup on 40 million rows, against 130 ms without it (measured while designing it, one replica), and added about 0.007 bytes per row (40 million rows: 277 KiB). Those figures were not measured again for `prov_units`. Cost of the count query: at the top of a synthetic end-of-day cell (17,000 units), the lookup reads 0.69 MB in 104-181 ms, both of its halves through `prov_units` (see [delivery](delivery.md#cost)). Without the projection on a part, the lookup still answers for it, only slower; the sink refuses to start if the table has no `prov_units` |
| `replicated_deduplication_window = 250000` on `flows_local`, `flows_1m_local`, `flows_5m_local`, `flows_1h_local`, `flows_distinct_5m_local`, `flows_distinct_1h_local` | ClickHouse remembers the block ids of the last 250,000 inserts (default 10,000) | The sink inserts with a deduplication token. With the default window and about 5 INSERTs per second the window would hold less than an hour of tokens, which `replicated_deduplication_window_seconds` (3,600 s) already caps; the larger count means the time limit binds, not the block count. Keeper holds one znode per remembered block: the measured Keeper znode count and memory with this window are in [benchmarks/exactly-once.md](benchmarks/exactly-once.md) |
| Sharding key of `sanzu.flows`: `kafka_partition + kafka_offset` | Replaces `rand()` | A record always goes to the same shard, so a retry or a second writer reaches the shard that already holds its token. With more than one shard the sink computes the shard itself and sends to `flows_local` there (`insert_shard_id`). The key is integer arithmetic so the sink reproduces it exactly. `CREATE OR REPLACE TABLE` swaps the Distributed table atomically; an INSERT that races the swap gets a short error that the pipelines treat as transient and retry |
| `sanzu.provenance_check` and `provenance_check_mv` (0204) | Per replica, not replicated, 30 days. A refreshable view writes, every 15 minutes, `raw_rows` and `distinct_offsets` per closed hour: the last 3 closed hours and the hour 48 hours before the last closed one. `duplicate_rows` = `raw_rows - distinct_offsets` | The standing check of the guarantee. Prometheus scrapes it (job `clickhouse-provenance`): `SanzuProvenanceDuplicates` fires when any recent hour holds a row beyond the first of one pair, `SanzuProvenanceCheckStale` when no check has run for an hour ([operations-runbook.md](operations-runbook.md#sanzuprovenanceduplicates)). Rows without provenance (`kafka_partition = 65535`) are not counted. It does not list pairs: the [audit](#audit) does |
| `sanzu.provenance_cross_shard` and `provenance_cross_shard_mv` (0220) | Per replica, not replicated, 30 days. Every 15 minutes the replicas of shard 1 compare all shards over the same hours as 0204: `stored` (distinct offsets per shard, added up), `distinct_offsets` (over all shards) and `cross_shard_copies`, their difference. Hour 1970-01-01 only says that the view ran. | Finds a record stored on more than one shard, which 0204 cannot see. If a shard does not answer or is more than 5 minutes behind, nothing is recorded and `SanzuProvenanceCheckStale` fires. With one shard it reads no raw rows. |

`sanzu_ingest` has what the sink reads, beyond `INSERT, SELECT ON sanzu.*`: `REMOTE` (shown as `READ ON REMOTE`), and `SELECT` on `system.clusters`, `system.macros`, `system.merge_tree_settings`, `system.parts`, `system.replicas`, `system.replication_queue`, `system.zookeeper`, `sanzu.provenance_check` and (columns only, for the heal of rollups after an unknown INSERT and to learn whether an INSERT created a part or was deduplicated) `system.part_log`, including `error`, and `system.query_log`, including `event_time` ([sanzu-users.xml](../clickhouse/config/server/users.d/sanzu-users.xml)). A missing grant is a `config` error of the sink (`SanzuSinkConfigError`). Without `error` on `system.part_log` or `event_time` on `system.query_log` the sink refuses to start and names the grant. Another ClickHouse user pointed at by Connect needs the same.

### Deleting raw rows (GDPR style)

On a table with a projection, ClickHouse 26.8 refuses a lightweight `DELETE FROM sanzu.flows_local WHERE ...`: it fails with Code 344 (found while building exactly-once delivery: a projection is why, then `prov_bm`, now `prov_units`). Use a mutation, and wait for it:

```sql
-- on one replica of each shard (the mutation replicates), against the _local table
ALTER TABLE sanzu.flows_local
    DELETE WHERE src_addr = toIPv6('2001:db8::1') OR dst_addr = toIPv6('2001:db8::1')
    SETTINGS mutations_sync = 2;
```

`mutations_sync = 2` returns when every replica has applied it. Check `system.mutations` (`is_done`, `latest_fail_reason`) when it does not return. A mutation rewrites every part that holds a matching row, projection included, so a wide range on a busy table is expensive: delete in a bounded `time_received` range when you can.

The rollups do not hold addresses or ports ([rollups.md](rollups.md#columns)), so a deletion by address changes nothing there; the contribution of the deleted flows stays in the sums, as bytes, packets and flow counts of an aggregate. If that is not acceptable, rebuild the affected hours of each rollup from raw once raw is cleaned ([rollups.md](rollups.md#rebuild-a-rollup-from-raw)). When the criterion is a dimension the rollups do have (exporter, interface, `src_net_tenant`, ...), delete from `flows_1m_local`, `flows_5m_local` and `flows_1h_local` the same way (`ALTER TABLE sanzu.flows_1m_local DELETE WHERE ... SETTINGS mutations_sync = 2`), against the `_local` tables.

Run on a Docker stack (ClickHouse 26.8.55.16, 2026-12-09): the lightweight `DELETE FROM sanzu.flows_local WHERE ...` fails with `Code: 344 ... because it has projections and setting lightweight_mutation_projection_mode is set to THROW`; `ALTER TABLE sanzu.flows_local DELETE WHERE ... SETTINGS mutations_sync = 2` removed rows by `src_addr` / `dst_addr` and by `kafka_offset` (`system.mutations` showed `is_done = 1`). Not tested: deletion by a rollup dimension, on a multi-shard cluster, and the audit's reaction to a deletion.

**Deleting rows of a day the sink still writes or replays.** In exactly-once mode, removing every row of an INSERT removes a whole unit, which the sink notices (hold `unit_missing`) rather than reusing its index. Raising the generation is not enough: the replay also needs the consumer group's offsets set back, and the plan for them must be made before the delete. [The backfill procedure](operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill) has the steps (`clickhouse/replay_offsets.sh`, the raise, the audit and `clickhouse/verify_rollups.sh`). A delete of single addresses normally leaves some rows of each INSERT, so it does not remove a unit.

Two limits. The deletion does not touch Kafka: while a record is still in `flows-raw` (48 hours) a consumer-group reset or a replay stores the row again, and so does a replay of `flows-dlq`. Delete again after the replay, or after the topic's retention has passed. And the offsets of deleted rows have no row any more, so the provenance audit will list them as missing for that window (expected, not tested): note the hours you cleaned.

## Access

| User | Password | Rights |
|---|---|---|
| `default` | none | Everything (Docker only, PRD X2). Used by the migrator. |
| `sanzu_ingest` | none | Connect. `GRANT INSERT, SELECT ON sanzu.*`, profile `sanzu_ingest` (`distributed_foreground_insert = 1`), the same user and profile as the Helm chart. |
| `grafana` | `grafana` | Dashboards. `readonly = 2`, `GRANT SELECT ON sanzu.*`, 120 s and 1 GB per query, query priority 1, query cache with a 60 s TTL. |
| `grafana_forensics` | `grafana_forensics` | Raw-flow search and ad-hoc queries (data source `clickhouse-forensics`). Same grant; 600 s, 800 MB per query and 1.2 GB for all of them, 4 threads, 4 concurrent queries, priority 10, no query cache; these are the Docker values, on Helm `clickhouse.forensicsLimits` (default 2 GB per query, 4 GB for all of them) ([query lanes](benchmarks/query-lanes.md); limits run on a Docker stack only; on kind the data source answered). |
| `sanzu_metrics` | `sanzu_metrics` | Prometheus (`clickhouse-tables` and `clickhouse-exporters` scrapes). `readonly = 1`, 10 s query limit; `SELECT` on `system.parts`, `SHOW TABLES` on `sanzu.*`, `SELECT` on a few columns of `flows_1m` / `flows_1h`, and `SELECT` on `sanzu.rollup_reconcile` and `sanzu.distinct_reconcile` (`clickhouse-rollup-reconcile` scrape) and on `sanzu.provenance_check` and `sanzu.provenance_cross_shard` (`clickhouse-provenance` scrape). No access to raw flows. |

Each replica serves Prometheus metrics on `:9363/metrics`.

## Migrations

`clickhouse/migrate.sh` (service `clickhouse-migrate`, Helm hook Job) applies `clickhouse/migrations/NNNN_*.sql` in numeric order and skips files already recorded. Env vars: `CLICKHOUSE_HOST` (`clickhouse-01`), `CLICKHOUSE_PORT` (`9000`), `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `MIGRATIONS_DIR` (`/migrations`), `CLUSTER` (`sanzu`), `WAIT_TIMEOUT` (180 s). Changes are additive (PRD S9), except that 0203 (0.2.0) replaces `sanzu.flows` with a Distributed table that has a different sharding key and 0215 drops the pre-release projection `prov_bm`.

### More than one shard

`sanzu.schema_migrations` is replicated **per shard** (Keeper path `/clickhouse/tables/{shard}/{database}/{table}`), and on Helm `CLICKHOUSE_HOST` is the Service for the whole installation: a connection can reach any shard. 0.1.1 recorded a file on the shard one connection reached and asked another shard the next time; its four files (0001, 0100, 0101, 0102) are harmless to run again. The damage concerns clusters with several shards that ran unreleased builds: 0203 again without 0216 (deduplication windows back to 100000 on four tables, which stops Connect), 0202 without 0219, 0213 over a TTL the operator had changed. Since 0.2.0 the runner works like this:

1. `CLICKHOUSE_HOST` is only the seed for the server list of cluster `CLUSTER` in `system.clusters`. The runner waits for every listed server, by name, and every one must list the same servers (otherwise it stops and names the server). Every later statement runs on one fixed server, the first of the list; no statement goes through the Service. Every client call passes `--distributed_ddl_output_mode=throw`, so an `ON CLUSTER` statement fails when one server fails it, whatever the server setting.
2. **One read, before anything is applied**, of `sanzu.schema_migrations` on every server over a direct connection. A server that does not answer, or whose answer is empty, cut or not rows of version and time, stops the run (exit 1, the server named, nothing applied, nothing recorded): it is never read as "no records". The to-do list is built from this one read.
3. **A file is applied if it is recorded on any server of any shard.** This holds for every shard: a record is written only after every `ON CLUSTER` statement of the file succeeded, and such a statement succeeds only if every server listed at that moment ran it.
4. **Records are repaired by adding.** Before anything runs, each applied version is written to every shard that lacks it (one log line per shard). Nothing is deleted and no migration runs. This is how a shard added later gets the records.
5. **A new shard gets its tables from whoever adds the server, never from old migrations.** On Kubernetes the Altinity operator copies the schema when it creates the server (not tested by us). If `0001_flows.sql` is applied and a listed server has no `sanzu.flows_local`, the runner stops before anything runs or is recorded (**exit 3**), names the server and says what to do: create the tables on it from a server that has them, then run again. Replaying old files `ON CLUSTER` would change shards that are already right.
6. **A file that stops half way.** Before a file runs, `started:<file>` is recorded on one server of every shard (a row in the same table, `version` with that prefix); after it succeeded, the file is recorded on one server of every shard. A file that is started and not applied is reported at the start of the next run, with the time (`WARNING: <file> was started at <time>`), and runs again: write migrations so that they can. `started:` never counts as applied; an older runner ignores the rows. If the record cannot be written on one shard, the runner stops and names the shard; the next run repairs it and does not run the file again. **Anything that reads `sanzu.schema_migrations` must leave out `version LIKE 'started:%'`.**
7. **The schema is compared at the end of every run**, also when nothing was applied, because records cannot show a cluster in which 0203 ran again without 0216. Every server is compared with the fixed one from `system.tables` and `system.columns` (nothing else is read). **Exit 4**, every difference named, for: a table or view of `sanzu` missing on a server; another engine, sorting key, set of columns (name, type) or `SELECT` of a materialized view; and, when 0216 is applied, deduplication settings on its six tables (read from the 0216 file) that are not one equal pair on every server, or below 0216's values (250000 / 3600); an equal, higher pair passes quietly, and the `ALTER` printed uses the highest values found, never lower ones. Every exit-4 line ends with the repair: the exact `ALTER` for a setting; for a missing table, view or column, copy the statement from a server that is right (never run an old migration file again). Only **warnings**: other differences in the `CREATE` statement (an operator may have set a TTL) and a table that exists on some servers and that no migration creates.

Mutations a file starts (`MATERIALIZE` in 0203 and 0212) may still be running when it is recorded as applied: the runner does not wait for them and says so in the log.

Exit codes: 0 done; 1 any error (a server that does not answer, a failed file, an unreadable answer); 3 a listed server without the tables; 4 the schema differs between servers (files may have been applied and recorded before it).

Tested without a cluster by `tests/migrate_runner.py` (a fake `clickhouse-client` with per-server state, a Service that reaches a server the test chooses, injected faults, and checks that removing each of five rules makes its case fail; part of `make test`). Tested on a real 2 x 2 cluster by `tests/migrate_2shard.sh` (`make test-migrate-2shard`, needs Docker): passed on 2026-12-16, 74 checks in 284 s, about 1.2 GiB ([output](benchmarks/results/20261216T055006Z-migrate-2shard.txt)). Not run on Kubernetes, nor with Connect writing.

`0216_dedup_windows.sql` sets `replicated_deduplication_window = 250000` and `replicated_deduplication_window_seconds = 3600` explicitly on `flows_local`, `flows_1m_local`, `flows_5m_local`, `flows_1h_local`, `flows_distinct_5m_local` and `flows_distinct_1h_local`. It is idempotent and applies on fresh installs and upgrades alike. The exactly-once sink refuses to start unless all six tables hold equal values for both settings (and 250000 or more) on every replica ([delivery.md](delivery.md#how-it-works), condition 7); never change them on one table without the others.

`0215_sanzu_unit.sql` is for clusters that ran the pre-release 0203: it adds `sanzu_unit` to `flows_local` and `flows`, adds `prov_units` and drops `prov_bm`; after a current 0203 it does nothing. It does not materialize the projection. Those clusters scale Connect to 0 first and run `MATERIALIZE PROJECTION prov_units` by hand: [upgrade steps](delivery.md#upgrading-a-cluster-that-ran-the-pre-release-exactly-once-sink).

Migrations of 0.2.0, besides `0200`-`0202` (provenance, rollup reconciliation), `0203`-`0205`, `0215`-`0217` and `0220` (exactly-once), `0218` and `0219` (reconciliation of the sketches and per exporter) and `0300`-`0302` (enrichers):

| File | What it does |
|---|---|
| `0211_distinct_sketch.sql` | Creates `flows_distinct_5m` / `flows_distinct_1h` (`_local` tables, Distributed tables and the two materialized views). New rows only. |
| `0212_addr_index.sql` | Adds `src_addr_bf` and `dst_addr_bf` to `flows_local` and starts `MATERIALIZE INDEX` for both without waiting; idempotent. |
| `0303_enrich_rollups.sql` | Generated by `sanzu-enrich gen`. Adds the seven enricher key columns to the three rollups, checks that every replica has them, then replaces the rollup views with `MODIFY QUERY`. |

Tiered storage and the shorter sketch TTL (applied to a stack with data on Docker, [results](benchmarks/results/20261209T224047Z-T13-upgrade.txt); on Helm, upgraded from 0.1.1 on kind, [results](benchmarks/results/20261210T012013Z-T13-helm-kind.txt)):

| File | What it does |
|---|---|
| `0213_raw_tiered.sql` | Moves `flows_local` to the storage policy `sanzu_tiered` and adds the 3-day move to `cold`; starts no mutation. **Needs `config.d/storage.xml` and the cold storage on every replica before it runs, and is one way** ([upgrading](benchmarks/tiered-retention.md#upgrading-an-existing-deployment)). |
| `0214_distinct_5m_ttl.sql` | `flows_distinct_5m_local` TTL 90 to 30 days. **Deletes 5-minute sketches older than 30 days.** |

In Docker, the `clickhouse-ready` service starts only after `clickhouse-migrate` exits 0. It exists because `docker compose up --wait` counts any exited container as a failure, including one that exited 0, unless another service depends on it with `service_completed_successfully`. Other services can depend on `clickhouse-migrate` (`service_completed_successfully`) or on `clickhouse-ready`.
