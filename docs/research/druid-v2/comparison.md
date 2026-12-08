# Sanzu for people leaving Apache Druid

This is a draft for the public docs section "Coming from Apache Druid", written 2026-12-08 and
revised after the round-5 sign-off (`signoff.md`). It comes from a two-model study:
- Codex's round 1 (`codex-r1-findings.md`, `codex-r1-challenges.md`);
- Claude's round 2 (`claude-r2-response.md`);
- Codex's flag on Kafka publication (`codex-flag-kafka-publication.md`);
- an independent sign-off.

**Conventions.**
- Repository citations are Sanzu **v0.1.1** (`32d325a`), unless marked **unreleased (branch @
  hash)**. Unreleased work may change or may not ship.
- Druid citations are the Apache docs as of 39.0.0, released 19 Nov 2026
  (https://druid.apache.org/downloads/).
- "Not verified" means no source was found.
- No number here comes from a test of Druid and Sanzu on the same workload, because no such test
  exists.

---

## One-page summary

**What Sanzu is.** A NetFlow / IPFIX / sFlow pipeline shipped as one product:
- **Collect:** goflow2 collectors.
- **Transport:** Kafka.
- **Enrich:** Redpanda Connect stamps exporter, interface, prefix and GeoIP attributes on each flow
  (`docs/enrichment.md:3`).
- **Store:** ClickHouse, with a raw flow table and three rollups (`docs/rollups.md:13-19`).
- **View:** Grafana dashboards.
- **Deploy:** Docker Compose for evaluation, a Helm chart for production.

**What Druid is.** A general real-time analytics database. For flow data you still bring:
- a collector and Kafka or Kinesis. Druid lists no NetFlow, IPFIX or sFlow input format and no UDP
  source (https://druid.apache.org/docs/latest/ingestion/data-formats/). Its community extensions
  were not checked;
- an ingestion spec, a rollup design, lookups and dashboards.

**What you mainly gain:**
- **A flow model you do not have to build.** Collector, decoding, enrichment, schema, rollups,
  dashboards and alert rules ship together and are tested together. An operations runbook is
  **unreleased (am/ops-rules @ dac9207)**.
- **Fewer kinds of server.**
  - Storage and coordination are two server types, ClickHouse and ClickHouse Keeper, against six
    Druid process roles plus ZooKeeper.
  - No separate SQL metadata database.
  - No deep storage needed for normal operation
    (https://druid.apache.org/docs/latest/design/architecture/).
  - Kafka, Connect and goflow2 come on top. A Druid flow pipeline needs a collector and a stream
    too.
- **Exact defaults for counting.**
  - ClickHouse `COUNT(DISTINCT)` is `uniqExact`
    (https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/count), and ranking
    uses an exact GROUP BY.
  - Druid SQL defaults both `useApproximateCountDistinct` and `useApproximateTopN` to true
    (https://druid.apache.org/docs/latest/querying/sql-query-context/).
  - Sampled traffic is still an estimate in both systems.
- **Native IPv6 storage** for raw flow addresses, with IPv4 mapped into IPv6 (`docs/schema.md:21`).

**What you mainly lose:**
- **Exactly-once publication from Kafka.**
  - Druid commits segments and Kafka offsets in one metadata transaction
    (https://druid.apache.org/docs/latest/design/storage/).
  - Sanzu v0.1.1 is at-least-once. After a consumer crash, **or any consumer-group rebalance**
    (scaling, a rolling restart such as an enrichment refresh, an upgrade), uncommitted batches are
    re-read and can be stored twice, in raw **and** in every rollup (`deploy/helm/README.md:155-157,182`).
  - See "Double counting today" below.
- **Long raw history.**
  - Sanzu keeps source and destination addresses and ports for **15 days**, in raw only. The 90-day
    and 365-day rollups have none (`docs/rollups.md:19,35`).
  - Druid can keep raw-grain segments in deep storage and query them, with conditions
    (https://druid.apache.org/docs/latest/querying/query-deep-storage/).
- **Off-key filtering by index.**
  - Druid string dimensions get bitmap indexes: `createBitmapIndex` defaults to true
    (https://druid.apache.org/docs/latest/ingestion/ingestion-spec/). "Only string columns and
    columns produced with the 'auto' ingestion spec … have bitmap indexes"
    (https://druid.apache.org/docs/latest/querying/filters/).
  - Sanzu's raw table is sorted by time bucket, exporter and interfaces, with no secondary index on
    addresses, AS or ports (`clickhouse/migrations/0001_flows.sql:57`). A filter on an IP scans the
    time range.
  - The speed difference is **not verified**.
- **Current-value lookups, analyst-owned cubes, query lanes and tiers, native Druid clients.**
  - Sanzu stamps attributes at processing time.
  - Its dashboards are provisioned JSON: "Edits made in the UI cannot be saved"
    (`grafana/dashboards/README.md:3`).

**Is it easier to run?**
- **Sanzu has fewer *kinds* of moving part than self-hosted Druid, but it is not small.**
  - **[estimate, from chart defaults]** 15 application pods: 3 Kafka, 2 ClickHouse, 3 Keeper,
    3 goflow2 with sidecars, 3 Connect, 1 Grafana. That is 17 with Strimzi's entity operator and
    Kafka Exporter (`deploy/helm/sanzu/templates/kafka/kafka.yaml:37,52`), plus the two operators.
  - It runs two quorum systems (Kafka KRaft and ClickHouse Keeper), needs two Kubernetes operators,
    and needs a UDP load balancer.
- **Operator hours per week are not verified for either system.**
- **If you already run Druid well,** adding a flow datasource may cost less than deploying Sanzu.
  That depends on your existing capacity and skills (Codex r1 §E).

---

## Comparison table

| | Apache Druid, self-hosted | Imply (Enterprise / Hybrid / Polaris) | Sanzu v0.1.1 |
|---|---|---|---|
| **Components to run** | Coordinator, Overlord, Broker, Historical, MiddleManager + Peons or Indexer (https://druid.apache.org/docs/latest/design/architecture/); Router "if used" (https://druid.apache.org/docs/latest/tutorials/cluster/). For flows, also a collector and Kafka. | Enterprise: Druid plus Imply Manager and Pivot (https://docs.imply.io/2026.10/install/) and Clarity (https://docs.imply.io/lifecycle-policy/), run by you. Hybrid: Imply runs the control plane; the data plane is in your AWS VPC (https://docs.imply.io/2026.10/cloud-overview/). Polaris: Imply runs Druid. **All three: for flows, you still run a collector and a stream source.** | goflow2, Kafka, Redpanda Connect, ClickHouse, ClickHouse Keeper, Grafana. Helm defaults: 3 / 3 / 3 / 1 shard × 2 / 3 / 1 (`deploy/helm/sanzu/values.yaml:29,83-84,92,178,203`). Docker Compose: 15 services, not HA (`deploy/docker/compose.yaml:5-12`). |
| **External dependencies** | ZooKeeper (3 or 5 nodes), or Kubernetes discovery, labelled EXPERIMENTAL (https://druid.apache.org/docs/latest/development/extensions-core/kubernetes/); a replicated MySQL or PostgreSQL metadata store; deep storage (https://druid.apache.org/docs/latest/operations/high-availability/). | Enterprise: as Apache. Hybrid: AWS account, VPC peering. Polaris: none to run. | Kubernetes ≥ 1.32; Strimzi 1.3.1 and Altinity 0.27.4 operators; a UDP-capable LoadBalancer. Optional: prometheus-operator, cert-manager, metrics-server, S3 for backups (`deploy/helm/README.md:15-25`). |
| **Minimum HA node count** | Not stated by Apache. The tutorial's 1 master + 1 query + 2 data is not HA (tutorial above). One illustrative layout is 2 master + 2 query + ≥2 data hosts, plus ZooKeeper, the RDBMS and deep storage. That is an inference, not an Apache minimum (Codex r1 §A). | Polaris: not your concern. Others: as Apache. | Not stated. Three failure domains is a derived lower bound for 3-voter Kafka and Keeper quorums. HA has only been tested on **one kind node**, killing one pod at a time (`deploy/helm/README.md:266-274`). |
| **Resource requests at defaults** | No published default sizing. Memory is set per process, e.g. Historical direct memory = (`numThreads` + `numMergeBuffers` + 1) × `buffer.sizeBytes` (https://druid.apache.org/docs/latest/operations/basic-cluster-tuning/). | Polaris billing dimensions: project size (hours run), ingestion bytes, file storage, deep storage, async query DPU-minutes (https://docs.imply.io/polaris/billing-overview/). No list prices were found (see "Where we still disagree", item 18). | **[estimate]** about 12.4 CPU and 33.5 GiB of requests for the 15 application pods. The 8 stateful pods request 7.75 CPU, 29.5 GiB and 1,330 GiB of PVCs (`values.yaml:29-36,83-98`). These are scheduling budgets, not measured use. |
| **Upgrade effort** | Six roles in a fixed order: Historical → MiddleManager/Indexer → Broker → Router → Overlord → Coordinator (https://druid.apache.org/docs/latest/operations/rolling-updates/). Release cadence, which is not upgrade effort: 38.0.0 on Oct 1 2026 and 39.0.0 on Nov 19 2026, seven weeks apart (downloads page). | STS: "you can only upgrade to a new version from the STS version that immediately precedes it". LTS: fixes for one year, security fixes for two (https://docs.imply.io/lifecycle-policy/). Polaris: done for you. | Two operators; Kafka, ClickHouse and Keeper versions; the chart. Migrations run as a pre-upgrade hook against the *old* ClickHouse while the old Connect still writes, so they must be additive (`deploy/helm/README.md:37-40`). A Connect rollout rebalances the consumer group, which re-reads uncommitted batches (`deploy/helm/README.md:182`). Hours: not verified. |
| **Tuning surface** | Segment size (~5 M rows and 300–700 MB as starting points), task slots, compaction, per-process heap, direct memory and page cache, caches (https://druid.apache.org/docs/latest/operations/segment-optimization/; basic-cluster-tuning). | Polaris: project size, table grain. Others: as Apache. | Connect replicas vs partitions (24 by default; one exporter must fit one replica, ~9,800 flows/s at 4 cores); Kafka retention headroom; ClickHouse memory and parts; node UDP receive buffers, set by sysctl followed by a restart (`deploy/helm/README.md:153-174,251`). |
| **Ingestion guarantee** | Exactly-once from Kafka offset to published segment, in one metadata transaction. Data not yet published "can be rolled back if ingestion tasks fail" (https://druid.apache.org/docs/latest/design/storage/). Records the producer wrote twice are kept twice. | Same engine. | **At-least-once.** Offsets are committed after ClickHouse acknowledges. A crash or any rebalance re-reads uncommitted batches (`deploy/helm/README.md:155-157,182`). Measured in one hard-kill run: 0.67% duplicate rows in raw, 0 missing markers. The scope of that run is given below (`deploy/helm/README.md:266`). Prevention is queued as task A0 (recommendations.md). |
| **Upstream loss (both)** | Not covered by Druid. With goflow2 as the collector, the exposure is the same as Sanzu's. | Same. | goflow2 v2.2.7 hard-codes Kafka acks=1. A broker crash can lose records it accepted but had not replicated (`deploy/helm/README.md:185`). UDP socket drops are counted per pod (`deploy/helm/README.md:240-246`). |
| **Accuracy defaults** | SQL `COUNT(DISTINCT)` is approximate by default. A single-column GROUP BY + ORDER BY + LIMIT "may be executed using the TopN engine, which uses an approximate algorithm" (https://druid.apache.org/docs/latest/querying/sql-translation/). Both can be turned off. | Polaris: approximation options that "depend on your selected engine" (https://docs.imply.io/polaris/query/), and a cube-level setting (https://docs.imply.io/polaris/managing-data-cubes/). | Counting is exact unless you ask for an approximation; dashboards use `uniqExact` and exact GROUP BY. Bytes and packets are stored unscaled and the sampling rate is a rollup key, so aggregation does not distort query-time scaling. **Scaled values are still sampling estimates.** Rate 0 (unknown) is scaled as 1:1, which under-counts a sampling exporter. It is flagged in raw rows only; the unknown-rate share is on a dashboard and has an alert (`docs/rollups.md:44-57`). |
| **Rollup** | Enabled by default. Streaming rollup is "Always best-effort": one key can sit in several rows, and SUM over them is correct (https://druid.apache.org/docs/latest/ingestion/rollup/). Compaction tidies storage. | Same. | Three materialized views into SummingMergeTree (1m / 5m / 1h), keyed by the time bucket and 33 dimension columns. Storage is also best-effort, so always `sum()` (`docs/rollups.md:29-41`). Raw and rollup writes are not one transaction, so a crash can leave them disagreeing (https://github.com/ClickHouse/ClickHouse/issues/104661). Detection is **unreleased (am/lead-accuracy-guard @ 7762250)**. |
| **High-cardinality filtering** | Bitmap index on string and `auto` columns; others are scanned (filters and ingestion-spec pages above). | Same. | Sparse primary index on (5-min bucket, exporter, in_if, out_if). No address, AS or port index. Skip indexes and projections are possible but not shipped. |
| **IP handling** | IPv4 functions and `IPV6_MATCH`; no IP type (https://druid.apache.org/docs/latest/querying/sql-scalar/). | Enterprise: `ipAddress`/`ipPrefix` types (extension `imply-utility-belt`); "IPv6 support is a beta feature"; "Most Druid operations… require string-typed IP addresses" (https://docs.imply.io/2026.10/druid/querying/enhanced-ip/). Polaris: typed IP parse functions (https://docs.imply.io/polaris/input-expressions-reference/). | Native `IPv6` columns; IPv4 stored as `::ffff:a.b.c.d`; missing stored as `::` (`docs/schema.md:21`). Raw only, so no addresses after 15 days. |
| **Retention / tiering** | Load, drop and kill rules per tier and period; deep storage is the source of truth (https://druid.apache.org/docs/latest/operations/rule-configuration/). Segments with zero replicas can be queried through the MSQ engine's async SQL statements API, if "at least one segment from the datasource is loaded onto a Historical" or centralized schema is enabled (https://druid.apache.org/docs/latest/querying/query-deep-storage/). | Polaris: precache and retention policies (https://docs.imply.io/polaris/data-lifecycle-management/). | Fixed TTLs: raw 15 d, 1m 7 d, 5m 90 d, 1h 365 d (`docs/rollups.md:15-19`). No cold tier shipped. Backups are off by default, cover 5m and 1h only, and restore needs the same shard count and empty tables (`deploy/helm/README.md:209-230`). |
| **Query language** | Druid SQL and native JSON queries. | Plus Pivot and the Polaris APIs. | ClickHouse SQL. Grafana dashboards are provisioned JSON. |
| **Ops tasks per week** | Not verified. | Not verified. | Not verified. Alert surface: 10 alert rules (`prometheus/rules/sanzu-alerts.yaml`). There is no runbook or duty list in v0.1.1: see recommendations D5, which is not yet published. **Unreleased (am/ops-rules @ dac9207):** 25 more alert rules and a 301-line runbook. |

### Double counting today (v0.1.1)

**What happens.**
- **When batches are re-read.** Connect commits a Kafka offset only after ClickHouse acknowledges
  the insert. Uncommitted batches are re-read when:
  - a consumer crashes after ClickHouse stored a batch but before the commit;
  - the consumer group rebalances. The Helm README names adding or removing a replica, switching
    to the HPA, and pod loss (`deploy/helm/README.md:155-164,182`). Refreshing enrichment needs a
    Connect restart, which is a rolling restart on Kubernetes (`docs/enrichment.md:64`). So does
    any upgrade that changes the Connect pods.
  
  How large the duplicate window is on a *graceful* rebalance is **not measured**.
- **Whether a re-read batch is dropped** depends on ClickHouse block deduplication. That needs an
  identical block, inside a window of 10,000 blocks or 1 hour by default (ClickHouse 26.8 defaults,
  `docs/dlq-replay.md:127-130`), on the same shard.
- **The insert settings in v0.1.1.**
  - Pinned: the single-row fallback (`async_insert=0`, `connect/pipeline.yaml:269-271`) and DLQ
    replay (`async_insert=0`, `distributed_foreground_insert=1`, `insert_deduplicate=1`, MV dedup;
    `connect/dlq/replay.yaml:137`).
  - Not pinned: the main batch INSERT (`connect/pipeline.yaml:243`). It uses ClickHouse
    26.8.55.16's defaults (`deploy/helm/sanzu/values.yaml:11`). Per the ClickHouse dedup guide,
    "Version 26.2 also changed the defaults of `async_insert` and
    `deduplicate_blocks_in_dependent_materialized_views` to enabled"
    (https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries). v0.1.1 sets no
    `compatibility` setting that would undo that.
- **Unresolved conflict.**
  - The same guide says async inserts "are deduplicated on retries in the same way as synchronous
    inserts".
  - An unreleased commit says the opposite: with `async_insert=1`, concurrent INSERTs are flushed
    as one block, "so a retried batch is stored again" (am/ag-insert-faults, commit `4260bdf`). Its
    results document is not in the branch.
  - Neither side is **verified** for Sanzu's path.
- **DLQ replay has its own duplicate windows.**
  - A replay killed hard, or an INSERT whose reply timed out, sends records again. Decode records
    are then stored twice. Insert rows are protected only by a dedup token, within the dedup window
    and on a single shard (`docs/dlq-replay.md:120-137`; `deploy/helm/README.md:200-203`).
  - Choosing `--include-batched` or `--include-legacy` wrongly duplicates rows that were already
    stored (`docs/dlq-replay.md:40,110-114`).
  - A filtered live run advances past the records it skips (`docs/dlq-replay.md:145`).
- **Duplicates reach every rollup.** The MVs fire on insert, so raw and rollups can agree while all
  of them overcount.

**What is measured.**
- One hard-kill run on one kind node: 15,364 of 15,364 acknowledged markers stored, and 0.67%
  duplicate rows (`deploy/helm/README.md:266`).
- **Scope of that run:**
  - It counted raw `flows` only; rollups were not checked.
  - The marker producer used acks=all and wrote straight to Kafka, bypassing UDP and goflow2.
  - The run killed Connect, Kafka, ClickHouse and Keeper pods, and goflow2 (gracefully only), one at
    a time.
- It is not an end-to-end loss figure and not a production duplicate rate.

**What is coming.**
- **Detection, unreleased (am/lead-accuracy-guard @ 7762250):** Kafka partition and offset columns
  on raw rows, with an audit that counts redelivered duplicates exactly, within raw retention.
- **Prevention:** task **A0**. No design for it is **verified** yet.

**If you use Druid flow data for billing, or for capacity accounting keyed to Kafka offsets, Sanzu
v0.1.1 does not replace that.** The PRD excludes billing use (`docs/prd-netflow-pipeline.md:30`).

### Operating signatures, both sides

These are public reports and documented failure modes. They are not incident rates; weekly ops
hours are not verified for either system.

**Druid:**
- **Ingestion lag spikes when tasks roll.** Issue #11414 was opened in 2021 against 0.21; a later
  comment says "still an issue on Druid 27.0.0". It is open
  (https://github.com/apache/druid/issues/11414).
- **OutOfMemoryError in Kafka ingestion** with several `HLLSketchBuild` metrics. Issue #18560 was
  opened in 2025 against 33.0.0 and closed "not planned" in 2026 after going stale
  (https://github.com/apache/druid/issues/18560).
- **GroupBy does not spill by default.** `maxOnDiskStorage` is 0, so large group-bys fail rather
  than spill (https://druid.apache.org/docs/latest/querying/groupbyquery/).
- **Caching is off by default.** `useCache` and `populateCache` default to `false` in 39.0.0
  `CacheConfig.java`
  (https://raw.githubusercontent.com/apache/druid/druid-39.0.0/server/src/main/java/org/apache/druid/client/cache/CacheConfig.java).
  The Apache nano-quickstart Historical config sets both to `true`
  (https://github.com/apache/druid/blob/master/examples/conf/druid/single-server/nano-quickstart/historical/runtime.properties).
  So a deployment's effective caching is a profile choice. It is separate from the OS
  page cache over memory-mapped segments.
- **Small segments, exhausted task slots, offsets past Kafka retention, direct-memory exhaustion**
  (https://druid.apache.org/docs/latest/operations/segment-optimization/,
  https://druid.apache.org/docs/latest/operations/basic-cluster-tuning/,
  https://druid.apache.org/docs/latest/ingestion/supervisor/).

**Sanzu v0.1.1:**
- **One hot exporter saturates one partition.** The busiest exporter must fit one Connect replica
  (`deploy/helm/README.md:172`).
- **UDP receive-buffer drops** need a node-level sysctl and a pod restart (`deploy/helm/README.md:251`).
- **Kafka retention headroom.** Lag beyond raw-topic retention loses data. Retention defaults to
  48 h (`deploy/helm/sanzu/values.yaml:51`).
- **Enrichment freshness.** Updating the files needs a Connect restart, which rebalances
  (`docs/enrichment.md:59-66`).
- **Backup restore preconditions.** Restore needs the same shard count and empty target tables
  (`deploy/helm/README.md:220-221`).
- **DLQ ownership.** Someone must review `flows-dlq` and choose replay flags (`docs/dlq-replay.md`).

### Druid's strengths that remain

Sanzu does not match these today:
- **Transactional Kafka publication.** It covers the hop from Kafka to published segments; it does
  not cover the collector.
- **Raw-grain history kept online** in object storage.
- **Bitmap filtering** on arbitrary string dimensions.
- **Scale-out query serving** with service tiers and query lanes
  (https://druid.apache.org/docs/latest/operations/mixed-workloads/).
- **Lookups that show the current value** for old data.
- **For teams buying a service:** Polaris removes server operations.

---

## Where we still disagree

Codex could not reply after round 2. These are the round-1 points Claude did not fully concede, plus
the open sub-questions, each with both sides' evidence.
- **Conceded or agreed, and reflected in these deliverables:** items 1, 2, 3, 6, 7, 9, 10, 12–17
  and 20–23.
  - Item 2's Druid rollback point and item 14's deep-storage condition are in the table above.
  - Items 22 and 23 are under "Operating signatures".
  - Item 17's replay duties are under "Double counting today".
- **Partly reflected:** item 4, whose label is disputed below; its substance is in "What is
  measured".

| # | Codex's position | Claude's position | Status |
|---|---|---|---|
| 4 | The failure evidence is "outdated": v0.1.1 already reports the hard-kill run (`deploy/helm/README.md:266`). | It is a miss, not outdated. The same text was in the repo at `c8709a4`, the commit the first study was based on. Claude concedes the substance in full. | Label only. The substance is agreed. |
| 5 (sub-question) | Deterministic routing alone does not make retries dedupe (https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries). | Agrees, and goes further: on v0.1.1's async default, retries may not dedupe even on one shard. That rests on unreleased commit `4260bdf` ("a retried batch is stored again"). It conflicts with the ClickHouse guide's statement that async inserts "are deduplicated on retries in the same way as synchronous inserts". | **Unresolved.** It decides whether v0.1.1 batch retries are ever deduplicated. The branch's results document is absent. |
| 8 | "Approximate by default" needs qualifying by engine, function and query shape. TopN is used only for eligible plans; its candidate width is max(1000, threshold) and can be raised; Dart is always exact (https://druid.apache.org/docs/latest/querying/topnquery/, https://druid.apache.org/docs/latest/querying/dart/). | Agrees with the qualification; the table says "may be executed using the TopN engine" (sql-translation). Holds that the *default posture* differs: both approximation flags default to true in Druid SQL, while ClickHouse `COUNT(DISTINCT)` is exact. | Narrow. The sign-off verified the max(1000, threshold) width. |
| 11 | Ingest-time labels are processing-time history, not event-time. Delayed records and decode-stage replays get whatever reference data is loaded at the time (`docs/enrichment.md:5`; `docs/dlq-replay.md:10`). | Concedes the wording ("as of processing"). Holds that in steady state processing follows receipt within seconds (run B newest-row age p50/p99 1.2/2.2 s, `docs/benchmarks/load-test-b.md`). So the labels are closer to event-time history than Druid lookups, which "always use the current data" (https://druid.apache.org/docs/latest/querying/lookups/). The gap appears during backlogs, replays and stale enrichment files. | Emphasis. Both statements are in the migration guide. |
| 18 | Polaris advertises Starter at $100/month and Standard at $600/month (https://imply.io/polaris-pricing/). | Claude's fetch of that URL and of https://imply.io/pricing/ found no plan names or dollar figures. The sign-off also checked https://docs.imply.io/polaris/billing-plans: "Starter" is a project size, and the only dollar figure is a US$500 trial credit. | **Unresolved.** No dollar figures are printed. |
| 19 | Drop the performance and cost extrapolations: ClickBench, "store is not the bottleneck", "double storage" (https://clickhouse.com/resources/engineering/fastest-olap-databases; `docs/benchmarks/load-test-b.md:78,135,149`). | Concedes the substance. ClickBench is out, and the CPU claim is limited to "in load test B, Connect used ~4x the CPU of ClickHouse per flow". Notes the first study had labelled ClickBench a vendor claim. | Resolved in substance; only the history is disputed. |
| new | (Not raised by Codex.) | Druid's ZooKeeper-free Kubernetes discovery, which Codex r1 §A offered as a replacement, is labelled **EXPERIMENTAL** on its own page (https://druid.apache.org/docs/latest/development/extensions-core/kubernetes/). | Not reviewed by Codex. The sign-off verified the label. |
| flag | Prevention must be proved by readers seeing correct contributions after recovery. Provenance and reconciliation are diagnostics (`codex-flag-kafka-publication.md`). | Agrees. A0 adopts Codex's three acceptance tests (recommendations.md). | Agreed. No design is verified. |
