# Migrating NetFlow analytics from Apache Druid to Sanzu

Draft for the public docs. It is for a team that today sends flow records into Druid (a collector,
then Kafka, then a Druid Kafka supervisor) and wants to move to Sanzu v0.1.1.

**Conventions.** Repository citations are Sanzu **v0.1.1** (`32d325a`). Anything marked
**unreleased (branch @ hash)** is not in a release yet. "Not verified" means no source was found.

**Update 2026-12-09 (unreleased, wave-c):** R9 and R10 are implemented on the development branch, not yet released; tested on a
Docker stack (`docs/benchmarks/results/*-T13-*`, `*-T14-*`); the Helm chart was installed on kind, single node. Raw flows move to a `cold` disk after 3 days and are still deleted at 15 (migration 0213; longer raw
retention is an operator option, `docs/benchmarks/tiered-retention.md`). Grafana has a forensics query lane and a 60 s
dashboard query cache (`docs/benchmarks/query-lanes.md`). The 5-minute distinct-address sketches are kept 30 days
(0214). The v0.1.1 rows below that say "No tiers" or "None configured" describe the release, not the development branch.

**Before you start, read "What you lose" (section 4).** A few Druid capabilities have no Sanzu
equivalent yet, and one of them is about accuracy.

---

## 1. Concept map

| Druid concept | Sanzu / ClickHouse equivalent | Notes |
|---|---|---|
| Datasource | Raw table `sanzu.flows` plus summary tables `sanzu.flows_1m`, `flows_5m`, `flows_1h` (`docs/rollups.md:7-19`) | One logical flow datasource becomes four tables: raw plus three rollups. |
| `__time` / `timestampSpec` | `time_received`: receipt time at the collector, whole seconds (`connect/pipeline.yaml:127`). Raw also keeps `time_flow_start` and `time_flow_end`. | Rollups bucket **receipt** time, not flow start (`docs/rollups.md:15-17`). If your Druid `__time` was flow start, hourly totals near boundaries will differ. Sub-second precision is lost. |
| Segment, time chunk | MergeTree part inside a daily or monthly partition (`clickhouse/migrations/0001_flows.sql:56`) | Merges happen automatically; there is no compaction task to schedule. Sanzu ships no Druid segment importer; a third-party one is not verified. |
| Secondary partitioning, shard spec | Sort key `(toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)` (`0001_flows.sql:57`); shards via a Distributed table | There is no index on addresses, AS or ports. See section 4. |
| Ingestion spec / supervisor | goflow2 (decode) → Kafka `flows-raw` → Redpanda Connect `connect/pipeline.yaml` (normalize, enrich, insert) | There is no spec to write. Sanzu's schema is fixed (`docs/schema.md`). Extra fields need a pipeline change and a migration. |
| `transformSpec` / filters | Bloblang in `connect/pipeline.yaml` and `connect/processors/*.yaml` | Editing them is development work, not configuration. |
| `metricsSpec`: `longSum` bytes and packets, `count` | Raw: one row per flow. Rollups: `bytes`, `packets` and `flow_count` = `count()` of raw rows (`docs/rollups.md:33`) | Druid `SUM(count)` becomes `count()` on raw or `sum(flow_count)` on a rollup. |
| `granularitySpec.rollup` + `queryGranularity` | Materialized views into SummingMergeTree at 1m, 5m and 1h (`docs/rollups.md:13-17`) | Both are best-effort in storage. **Always `sum()` measures and GROUP BY** (`docs/rollups.md:40-41`). |
| HLL / Theta sketch metrics | **None shipped.** Exact `uniqExact` on raw only (15 days). | Distinct counts beyond 15 days are not available. Sketch tables are recommendation R7. |
| Lookups (query time) | Enrichment at processing time, from CSV inventories and an `.mmdb` file, loaded when Connect starts (`docs/enrichment.md:3-20`) | Different semantics: see section 3. |
| Load and drop rules | Fixed per-table TTL: raw 15 d, 1m 7 d, 5m 90 d, 1h 365 d, whole parts dropped (`docs/rollups.md:15-19`) | No tiers and no deep-storage queries. Change TTLs only by migration. |
| Kill task | Part drop by TTL | Deletion runs in the background. The TTL is not an exact erasure deadline. |
| Deep storage | None for live data. Optional S3 backup of the 5m and 1h tables only (`deploy/helm/README.md:209-213`) | Raw rows and the 1m table are not backed up. |
| Druid SQL | ClickHouse SQL | See section 5. |
| Native JSON queries, Pivot | Grafana dashboards (provisioned JSON; UI edits cannot be saved, `grafana/dashboards/README.md:3`) | Rebuild them by hand. Sanzu ships no Pivot importer; a third-party one is not verified. |
| Query laning, tiers, result cache | None configured in v0.1.1 | ClickHouse has profiles, workloads and a query cache. Recommendation R10. |

---

## 2. Step by step

### Step 0: write down your Druid contract
For each flow datasource, record:
- the `__time` source and precision;
- the dimension list, metrics and whether a `count` metric exists;
- `queryGranularity` and `segmentGranularity`;
- every sketch metric;
- the lookups used and whether reports expect current or historical names;
- the retention rules per tier, and how far back raw-grain data is queried;
- the queries and dashboards in use, with their SQL context flags (`useApproximateCountDistinct`,
  `useApproximateTopN`).

Also list the queries that need **source or destination addresses or ports older than 15 days**.
Sanzu cannot answer them (section 4).

### Step 1: stand up Sanzu next to Druid
- **Evaluation:** Docker Compose. One broker, one Keeper, one Connect: not HA
  (`deploy/docker/compose.yaml`).
- **Production:** Helm (`deploy/helm/README.md:13-35`).
  1. Install the Strimzi and Altinity operators.
  2. Provide a UDP-capable LoadBalancer.
  3. Choose the enrichment data. The chart refuses to render without it, unless you pass
     `connect.sampleData=true` for a demo.
- **Sizing:** see the README's sizing table. Load test B's figures were measured on one 16-vCPU
  host with UDP bypassed. Above 16k flows/s they are extrapolated (`docs/benchmarks/load-test-b.md`).

### Step 2: point exporters at Sanzu (ingestion spec → goflow2 + Connect)
- **Preferred: send exporters' UDP to Sanzu's collectors.**
  - Sanzu's pipeline expects goflow2's framed protobuf on `flows-raw`. It cannot consume the JSON
    your Druid supervisor reads.
  - Preserve the exporter source address through the load balancer: `externalTrafficPolicy: Local`
    and ClientIP affinity (`deploy/helm/README.md:6`).
- **For a parallel run:** duplicate the UDP stream with a UDP fan-out or exporter-side second
  destination, so Druid and Sanzu see the same packets.
  - Kafka-level fan-out works only if both consume goflow2 protobuf.
  - Not verified for your collector.
- **Sampling.** Check every exporter reports its sampling rate, or put it in
  `connect/data/exporters.csv`. A rate of 0 means unknown: the flow is flagged `sampling` and
  scaled as 1:1 (`docs/rollups.md:44-48`, `docs/onboarding-exporter.md`).

### Step 3: rollup spec → materialized views
- Sanzu's rollups have a fixed key: the time bucket plus 33 dimension columns (`docs/rollups.md:34`). They hold no addresses or ports.
  - If your Druid rollup kept a dimension Sanzu lacks (for example /24 prefixes, ports, ASN pairs
    by prefix), you need a new MV and a migration.
  - Additive migrations only: they run before the new Connect, against the old ClickHouse
    (`deploy/helm/README.md:39`).
- New MVs see **new inserts only**. To fill history, follow the backfill procedure (`docs/rollups.md`
  §Backfill).
  - Never insert the same range twice: SummingMergeTree adds the copies.

### Step 4: lookups → enrichment
- Map each Druid lookup to a Sanzu processor:
  - **exporter:** name, site, role and sampling rate, keyed by exporter address;
  - **interface:** name, description, speed and boundary;
  - **prefix:** network name, site, role and tenant, by longest prefix match;
  - **geoip:** country, plus AS when the flow reports 0.
- See `docs/enrichment.md:7-20`.
- Workflow:
  1. Edit the CSV.
  2. Run `make enrich-data`.
  3. Commit `connect/data/gen/`.
  4. Restart Connect (`docs/enrichment.md:59-66`).
- **The restart rebalances the consumer group, so uncommitted batches are re-read and can be stored
  twice** (`deploy/helm/README.md:155-157,182`). Refresh at a quiet time, and expect possible
  duplicates until task A0 ships. The size of this window on a graceful restart is not measured.
- On Kubernetes, supply a real data volume. The sample GeoIP database is synthetic.

### Step 5: retention rules → TTL
- Compare your load and drop rules with Sanzu's fixed TTLs (section 1).
- Longer raw retention, or a cold tier, is not shipped (recommendation R9). Size disk from measured
  bytes per flow; Sanzu has not published a real-cardinality figure (R9).
- Plan where data older than Sanzu's TTLs lives: keep Druid read-only, or export it (step 7).

### Step 6: Druid SQL → ClickHouse SQL
Rewrite each query; section 5 has the common translations. For parity tests, run Druid with
`useApproximateCountDistinct=false` and `useApproximateTopN=false`, and check EXPLAIN. Otherwise
you are comparing an approximation with an exact answer.

### Step 7: history and cutover (the historical-data contract)
1. **Do not load Druid's aggregated rows into `sanzu.flows`.**
   - Each raw row counts as one flow in every rollup. A historical row that represents 500 flows
     would be counted as 1.
   - Keep history at its own grain: leave Druid running read-only, or export query results
     (https://druid.apache.org/docs/latest/tutorials/tutorial-extern/) into a separate ClickHouse
     table that your queries union on purpose.
2. **Split backfill from live** with an offset or ingestion watermark, not a wall-clock time. Late
   records can cross a wall-clock handover.
3. **An aggregated datasource cannot give back dropped fields.** If Druid discarded addresses,
   neither system can recover them.
4. **Acceptance gate, proposed, not a shipped test.** Over closed UTC windows, per exporter and
   interface, reconcile:
   - input observations;
   - stored rows plus classified DLQ rejects;
   - unscaled bytes and packets;
   - scaled estimates and the unknown-rate share;
   - IPv4/IPv6 subnet membership;
   - exact ranked talkers with a tie-break.
   
   Check gaps and duplicates separately by identity; equal totals let them cancel. Exercise a
   restart, a DLQ replay, a late arrival, and a query that spans the 15-day raw boundary.
5. Keep Druid and its cold history until the gate passes.

---

## 3. Three clocks: what an attribute means

| Where the label comes from | When it was decided |
|---|---|
| Druid query-time lookup | **Query time.** "Lookups do not have history. They always use the current data." (https://druid.apache.org/docs/latest/querying/lookups/) Old data shows today's interface names. |
| Sanzu enrichment | **Processing time.** Set when Connect processes the record, from files loaded at Connect start (`docs/enrichment.md:3`). In steady state this is seconds after receipt (run B newest-row age p50/p99 1.2/2.2 s, `docs/benchmarks/load-test-b.md`). During a backlog, a replay or after a missed restart, it can be later or stale. |
| Sanzu DLQ replay | Decode-stage records are re-processed **at replay time**, with today's files. Insert-stage records keep the attributes stamped first time (`docs/dlq-replay.md:8-12`). |

- Neither is true event-time history.
- To restate old data with new names, you must rebuild or correct the rows; Sanzu has no tool for
  it.
- A "current name" overlay at query time (ClickHouse dictionaries) is recommendation R12, not
  shipped.

---

## 4. What you lose, and what has no equivalent yet

| Druid capability | Sanzu v0.1.1 | Workaround or plan |
|---|---|---|
| Exactly-once Kafka → segment publication | At-least-once. A consumer crash **or any consumer-group rebalance** (scaling, a rolling restart for an enrichment refresh, an upgrade) re-reads uncommitted batches. They can be stored twice, in raw and in every rollup (`deploy/helm/README.md:155-157,182`). DLQ replay has its own duplicate windows (`docs/dlq-replay.md:120-137`). Measured: 0.67% duplicate raw rows in one hard-kill run, with an acks=all marker producer bypassing UDP and goflow2; rollups were not checked (`deploy/helm/README.md:266`). Details: comparison.md, "Double counting today". | Detection: **unreleased (am/lead-accuracy-guard @ 7762250)** provenance audit. Prevention: task A0, no verified design. |
| Raw-grain data beyond 15 days | Addresses and ports only in raw, 15 days | None shipped. R9 (cold tier, longer raw) |
| Distinct counts over months (sketches) | None after 15 days | R7 (sketch tables) |
| Bitmap filter on any string dimension | Sort-key pruning only; IP filters scan the time range | R8 (skip index or projection, to be benchmarked) |
| Querying cold segments from deep storage | No | R9 |
| Query lanes and tiers | Grafana profile limits only | R10 |
| Current-value lookups | Processing-time stamps only | R12 |
| Analyst-built cubes, UI-saved dashboards | Provisioned dashboards; UI edits cannot be saved | Edit the JSON, or add your own Grafana folder (not tested) |
| Native query API, Druid clients | ClickHouse HTTP and native protocols | Rewrite clients |
| Several teams' datasets in one shared cluster | Sanzu is a single-purpose flow store | Run something else for non-flow data |
| Experimental projections that keep raw and precompute (https://druid.apache.org/docs/latest/querying/projections/, "not recommend[ed] for production") | ClickHouse projections exist but none are shipped | R8 |

---

## 5. Query translation crib

| Druid SQL | ClickHouse SQL on Sanzu |
|---|---|
| `TIME_FLOOR(__time, 'PT5M')` | `toStartOfFiveMinute(time_received)` |
| `SUM("count")` | `count()` on `flows`; `sum(flow_count)` on a rollup |
| `SUM(bytes)` (with sampling pre-scaled at ingest) | `sum(bytes * if(sampling_rate = 0, 1, sampling_rate))`. Sanzu stores unscaled values; check how your Druid spec scaled them. |
| `COUNT(DISTINCT src_addr)` (approximate by default) | `uniqExact(src_addr)` on `flows` (15 days only) |
| `GROUP BY x ORDER BY SUM(bytes) DESC LIMIT 10` (may run as approximate TopN) | the same SQL; exact. Add a tie-break column for stable ranks. |
| `LOOKUP(if_index, 'ifnames')` | the stamped column, e.g. `in_if_name` |
| `IPV4_MATCH(src, '10.0.0.0/8')` | `isIPAddressInRange(toString(src_addr), '::ffff:10.0.0.0/104')`, or compare against the mapped range. **Not tested in this study.** IPv4 is stored v4-mapped, so verify the expression on your data. |
| Query from a rollup datasource | choose the table by time range: 1m (7 d), 5m (90 d), 1h (365 d), as the dashboards do |
