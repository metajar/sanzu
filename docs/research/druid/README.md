# What Sanzu should take from Apache Druid (and Kentik)

Date: 2026-12-08. Author: research agent. Based on this repository at commit c8709a4.

Notes and quotes behind every section are in [`notes/`](notes/). The full source list
is [`sources.md`](sources.md).

How to read the evidence:
- **[doc]**: a primary source (Druid, DataSketches, ClickHouse, Kentik docs, a paper or source file),
  with its URL.
- **[measured]**: something I ran myself on 2026-12-08 in a throwaway `clickhouse-local` from the
  pinned image `clickhouse/clickhouse-server:26.8.55.16`, or a read-only query on a running Sanzu
  Docker stack. Commands are in §8.
- **[estimate]**: my own arithmetic, labelled as such.
- **not verified**: I could not confirm it from a source.

The Druid docs pages print no version. The GitHub releases API reported `druid-39.0.0` as the
latest release (2026-12-02), so treat "Druid latest" as about Druid 39 (inferred). Most Imply blog
URLs now redirect to marketing pages, and web.archive.org was blocked, so **Imply-specific claims
and numbers are mostly not verified** (§5).

---

## 1. Executive summary

### Verdict: stay on ClickHouse and borrow Druid's ideas. Do not switch to Druid, and do not add it.

1. **Druid's headline strengths answer problems Sanzu does not have, or has already solved
   differently.**
   - Druid wins when you roll up at ingest and keep only the aggregates. But
     streaming ingestion in Druid is *always* best-effort rollup: "Kafka: Always best-effort"
     (https://druid.apache.org/docs/latest/ingestion/rollup), so a compaction job is needed to finish
     it.
   - Sanzu's rollups are already exact, perfect aggregations. They are ClickHouse materialized
     views into SummingMergeTree, keyed by every dimension, with sampling rate kept as a key column
     (`clickhouse/migrations/0100_flows_1m.sql`, `docs/rollups.md`).
   - Sanzu also needs 15 days of raw per-flow forensics with IPs and ports (PRD S5). Raw,
     un-rolled-up data is where ClickHouse is strongest and Druid weakest.
   - In ClickHouse's own ClickBench write-up, a vendor claim, Druid "Fails 14 queries", takes about
     5.5 h to load and uses 42.09 GiB, about 3x ClickHouse
     (https://clickhouse.com/resources/engineering/fastest-olap-databases).
2. **The store is not Sanzu's bottleneck.**
   - ClickHouse costs about 0.11 cores per 1,000 flows/s across both replicas, including the three
     rollup MVs.
   - Redpanda Connect costs about 0.41 cores per 1,000 flows/s (2,450 flows/s per core). That makes
     the ETL about 4x the store (`docs/benchmarks/load-test-b.md`, Sizing; `CHANGELOG.md`).
   - Swapping the store cannot move headline throughput.
3. **Druid's defaults go against Sanzu's "accuracy first" rule.**
   - Druid SQL `COUNT(DISTINCT)` is approximate by default (`useApproximateCountDistinct=true`), and
     the default function is the built-in legacy HLL collector (`APPROX_COUNT_DISTINCT_BUILTIN`)
     (https://druid.apache.org/docs/latest/querying/sql-translation,
     https://druid.apache.org/docs/latest/configuration).
   - DataSketches measured that legacy collector at "7 times the RSE Specification" and "16 percent
     low" after merging 8,192 sketches
     (https://datasketches.apache.org/docs/HLL/HllSketchVsDruidHyperLogLogCollector.html).
   - Single-column GROUP BY + ORDER BY + LIMIT runs as an approximate TopN by default
     (`useApproximateTopN=true`) (https://druid.apache.org/docs/latest/querying/topnquery).
   - All of this can be switched off, but ClickHouse is exact unless you ask otherwise.
4. **Druid has no IP type.**
   - Apache Druid offers only scalar `IPV4_MATCH`/`IPV6_MATCH` functions
     (https://druid.apache.org/docs/latest/querying/sql-scalar).
   - Imply's `ipAddress` type "has not been optimized for performance", and "Most Druid
     operations—including grouping, distinct count, and JOIN operations—require string-typed IP
     addresses" (https://docs.imply.io/2026.04/druid/querying/enhanced-ip).
   - ClickHouse has native `IPv4`/`IPv6` types and `ip_trie` dictionaries.
5. **Kentik, the product to beat, evaluated Druid and rejected it.**
   - Its 2017 Network Field Day slides list "Elasticsearch, Hadoop, Cassandra, Storm, Spark, SILK,
     Druid, and Kafka" as evaluated and found wanting
     (https://www.slideshare.net/slideshow/kentik-detect-engine-network-field-day-2017/72516794;
     paraphrase via fetch).
   - Kentik built its own engine instead (https://info.kentik.com/rs/869-PAD-887/images/Kentik-KDE-whitepaper-Jul2015.pdf).
6. **Adding Druid next to ClickHouse would double storage, ops and query languages for Grafana,**
   to buy features ClickHouse already has in some form: rollups, sketches, tiering, caching and
   laning.

**Where Druid genuinely does better, and ClickHouse cannot fully match it:**
- **(a) Transactional exactly-once from Kafka.** Druid commits the Kafka offset range in the same
  metadata-DB transaction as the segments, with a compare-and-swap on the stored offsets
  (https://druid.apache.org/docs/latest/ingestion/kafka-ingestion;
  `server/src/main/java/org/apache/druid/metadata/IndexerSQLMetadataStorageCoordinator.java`, per
  notes 02). ClickHouse offers only *windowed* deduplication: by default 10,000 blocks or 1 hour.
- **(b) An inverted (bitmap) index on every string dimension, by default**
  (https://druid.apache.org/docs/latest/design/segments). ClickHouse has one sparse sort-key index,
  plus opt-in skip indexes and projections.
- **(c) A coordinator-driven, rule-based tier and retention system over a deep-storage source of
  truth** (https://druid.apache.org/docs/latest/operations/rule-configuration). ClickHouse's storage
  policies and TTL moves do the same job less automatically.

Items (a) and (c) can be approached in ClickHouse; §4 and §5 say how. Item (b) can be approached per
column with skip indexes or projections, at a design and storage cost.

### Top 10 recommendations

Ranked by accuracy value first, then performance, per unit of effort. Details are in §§2-9.

| # | Recommendation | Why (accuracy / perf) | Effort |
|---|---|---|---|
| 1 | **Pin the insert semantics and prove them under failure.** Set `async_insert`, `wait_for_async_insert` and `deduplicate_insert` explicitly in the `sanzu_ingest` profile. Add a fault-injection test that kills Connect or ClickHouse mid-insert and counts duplicates in raw *and* rollups. | ClickHouse 26.2 silently changed three defaults Sanzu relies on: `async_insert` 0→1, `deduplicate_insert` →`enable`, and `deduplicate_blocks_in_dependent_materialized_views` 0→1 [measured: `system.settings_changes`]. Sanzu's 10k-row batches *already* go through the async-insert path [measured: `system.asynchronous_insert_log` on a running stack]. Nothing in the repo fixes or tests this. | S |
| 2 | **Reconcile rollups against raw for every closed hour, and alert.** Compare `sum(bytes)`, `sum(packets)` and `count()` in `flows` against each rollup. | ClickHouse says an INSERT with MVs "is not crash-durable as a cross-table operation" (https://github.com/ClickHouse/ClickHouse/issues/104661, closed "not planned"). Its dedup guide says "materialized views could be out of sync with the source table" (https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries). Druid avoids this by building rollups *in* the ingesting task; Sanzu must detect the drift instead. | S |
| 3 | **Make retries dedupe across shards before adding a second shard.** Replace `rand()` with a deterministic row-hash sharding key. | Distributed splits each block per row by the sharding key (`DistributedSink.cpp`, notes 06). With `rand()`, a retried batch lands as different sub-blocks with different hashes, so it is **not** deduplicated (inference from source; undocumented, and https://github.com/ClickHouse/ClickHouse/issues/76405 is open with no answer). Today there is one shard, so this is latent. PRD S2/S4 promise "add a shard, no schema change". | S |
| 4 | **Add Kafka provenance columns** (`kafka_partition`, `kafka_offset`) to raw `flows`, plus a duplicate/loss audit. | This is Druid's core idea, offsets as the identity of data, applied as an *audit*. It turns "rare duplicates accepted" (PRD §6) into a measured number. It also catches the crash-replay case that windowed dedup cannot: a replay after more than 1 h, or a re-batched replay after a Connect restart. | S-M |
| 5 | **Show sampling error next to every number.** For a cell with `c` sampled packets, 95% error ≤ 196·√(1/c) % (https://sflow.org/packetSamplingBasics/index.htm). The unscaled `packets` column already *is* `c` for packet-sampled data (schema.md, PRD S8). | Accuracy transparency neither Druid nor Kentik offers. Kentik publishes no error bound; its only public test is one flow at 1:10,000 (https://www.kentik.com/blog/accuracy-in-low-volume-netflow-sampling/). Dashboard SQL only. | S |
| 6 | **Measure rollup ratio per tier and per dimension** (Druid's discipline), then decide rollup key hygiene. Candidates are `tcp_flags` and `ip_tos` (Akvorado leaves them out of aggregated tables by default) and interface description/speed as non-key attributes. | Performance and storage. Exact sums are unaffected; only *which* questions a tier can answer changes. The load-test generator draws from a pool of 20,000 pre-encoded records (`loadtest/gen_data.py`), so today's data cannot measure this. It needs realistic cardinality or pilot data. | M |
| 7 | **Add distinct-count sketch tables.** Use AggregatingMergeTree MVs with `uniqCombined64State(14)` of `src_addr`/`dst_addr` per (bucket, exporter, interface, boundary), kept 1 y; add `uniqThetaState` only where set operations are needed. | New capability: "distinct sources per hour/day/month" at 1-year retention, mergeable across any range. Bounded error: 0.92% RMSE after merging 720 hourly states [measured]. Kentik's "unique" metrics are only per time slice, "not between different time slices" (https://kb.kentik.com/docs/general-metrics). | M |
| 8 | **Speed up raw-flow forensics on IP.** Test a `bloom_filter` skip index on `src_addr`/`dst_addr` against a `_part_offset`-style projection ordered by address (25.5+). | Performance for "who talked to this IP last Tuesday" (PRD goal 2). Today the raw sort key `(5-min bucket, exporter, in_if, out_if)` cannot prune by address, so the query scans the day's partition. Druid gets this for free via bitmaps; ClickHouse needs a choice. | M |
| 9 | **Tier the raw table to cheaper disk** (storage policy plus `TTL … TO VOLUME`), and extend raw retention from 15 d towards Kentik's 45-day forensic window. Measure codecs and bytes per flow first. | Retention and cost. Kentik's public plans: "Forensic Retention Data (Days)" 45, "Traffic Visibility Retention Data (Days)" 120 (https://kentik.com/product/plans-pricing-international). Sanzu's raw retention is 15 d. Do not use zero-copy replication: it is "not ready for production" (notes 06). | M |
| 10 | **Protect dashboards from heavy queries** (Druid query laning). Use separate profiles with `max_threads`/`priority` or workload scheduling, and the query cache (TTL 60 s) for dashboard panels. | Performance under concurrency. The ClickHouse query cache "is not invalidated when the underlying data changes" (https://clickhouse.com/docs/operations/query-cache), so cap its TTL at the dashboard refresh interval. | S-M |

What I would **not** do:
- Replace ingest-time enrichment with query-time lookups. Druid's own docs say "Lookups do not have
  history. They always use the current data." (https://druid.apache.org/docs/latest/querying/lookups),
  so a query-time lookup rewrites history when an interface is renamed or a prefix reassigned.
  Sanzu's ingest-time enrichment is "as of the flow", which is the accurate choice. Kentik does
  the same: flow tags "cannot be applied retroactively" (https://kb.kentik.com/docs/flow-tags.md).
- Use `topK()` for dashboards. ClickHouse says it "does not provide a guaranteed result"
  (https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/topk). Exact `GROUP BY …
  ORDER BY … LIMIT` on the rollups is cheap enough.

---

## 2. Q1: Druid storage, and why its filters and group-bys are fast

### What Druid does [doc]

- **Time chunks and segments.** Data is partitioned first by time (`segmentGranularity`), then
  into segments. A segment is a self-contained columnar file. The recommended size is about 5 million
  rows and 300-700 MB, and row count wins if the two conflict
  (https://druid.apache.org/docs/latest/design/segments,
  https://druid.apache.org/docs/latest/operations/segment-optimization). The 2014 paper says
  "5–10 million rows" (http://static.druid.io/docs/druid.pdf).
- **Per-column layout of a string dimension:**
  - a dictionary mapping values to integer IDs
  - the column's values as dictionary IDs
  - one bitmap per distinct value ("also known as inverted indexes")
  
  The docs do not say in so many words that the dictionary is per segment; it is implied by the
  self-contained segment (notes 01, inference). The docs also say: "high cardinality columns have
  extremely sparse, and therefore highly compressible, bitmaps."
- **Compression.**
  - Blocks use LZ4 by default; lzf, zstd and uncompressed are also allowed. Bitmaps are Roaring by
    default, with Concise optional.
  - `longEncoding` is `longs` by default; `auto` gives offset or table encoding.
  - Front-coded string dictionaries are optional (`bucketSize` 4).
  - Source: https://druid.apache.org/docs/latest/ingestion/ingestion-spec.
  - The Roaring paper claims it "often compress[es] significantly better (e.g., 2x)" and is "up to
    900x faster for intersections" than WAH/Concise (https://arxiv.org/abs/1402.6407).
- **Bitmap indexes exist only for strings and 'auto'-typed columns:** "only string columns and
  columns produced with the 'auto' ingestion spec also used by type aware schema discovery have
  bitmap indexes. Queries that filter on other column types must scan those columns."
  (https://druid.apache.org/docs/latest/querying/filters, verified by a second fetch.)
- **Secondary partitioning.**
  - `dynamic` gives best-effort rollup and no pruning.
  - `hashed`, `single_dim` and `range` give perfect rollup and let the broker prune segments when the
    partition dimension is in the WHERE clause. LIKE does not prune.
  - Source: https://druid.apache.org/docs/latest/ingestion/native-batch (via summariser).
- **Compaction.** It rewrites segments. It can coarsen segment granularity and query granularity,
  drop columns and re-apply rollup (https://druid.apache.org/docs/latest/data-management/compaction).
  MSQ compaction accepts only mergeable, idempotent aggregators, so not `count` and not partial
  sketches such as `HLLSketchBuild` (https://druid.apache.org/docs/latest/data-management/automatic-compaction).
- **Why filtering is fast.** Dictionary lookup, then bitmap AND/OR, then read only the matching rows.
  That works on *any* string dimension, regardless of sort order.
- **When filtering is not fast:**
  - numeric columns without `auto` indexing (scan)
  - regex and LIKE patterns that are not prefixes (the docs prefer LIKE over regex for prefixes)
  - `IPV4_MATCH`-style scalar functions (scan, inference)
- **Group-by.**
  - groupBy v2 needs merge buffers. Spill to disk is off by default (`maxOnDiskStorage` 0), so a
    large group-by fails with "Resource limit exceeded" rather than spilling
    (https://druid.apache.org/docs/latest/querying/groupbyquery).
  - TopN is faster but approximate above 1,000 values per segment (§4).
- **Paper numbers (2014, Metamarkets production):**
  - ~50 B rows, ~10 TB of segments, 672 cores
  - average query ~550 ms; 90% of queries under 1 s, 99% under 10 s
  - scans of 53.5 M rows/s/core for `count(*)` and 36.2 M rows/s/core for `sum(float)`
  - peak ingest 22,914 events/s/core with 30 dimensions and 19 metrics
  
  Source: http://static.druid.io/docs/druid.pdf, extracted locally (notes 01). The paper's "Concise
  42% smaller" figure disagrees with its own byte counts, so do not rely on it.

### ClickHouse and Sanzu today

| Druid technique | ClickHouse equivalent | Sanzu today | Better/worse |
|---|---|---|---|
| Time chunks, segment size | Partitions (`PARTITION BY`) + parts; merges grow parts | `PARTITION BY toYYYYMMDD(time_received)` raw/1m/5m, `toYYYYMM` 1h (`0001_flows.sql`, `0102_flows_1h.sql`) | Equivalent. `ttl_only_drop_parts = 1` drops whole parts on expiry, like Druid dropping whole segments |
| Dictionary encoding | `LowCardinality(String)`: good below 10,000 distinct values, "can perform worse" above 100,000 (https://clickhouse.com/docs/sql-reference/data-types/lowcardinality); `low_cardinality_max_dictionary_size` = 8192 [measured, 26.8] | All names/descriptions/countries are `LowCardinality(String)` (`0001_flows.sql`) | Equivalent for low cardinality. Druid dictionary-encodes every string dimension regardless of cardinality |
| Bitmap index on every string dimension | **None by default.** Sparse primary index, one entry per 8,192-row granule, on the ORDER BY prefix (https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes). Opt-in skip indexes (`minmax`, `set`, `bloom_filter`, default FPR 0.025) and the text index, GA from 26.2 (https://clickhouse.com/docs/optimize/skipping-indexes, https://clickhouse.com/docs/engines/table-engines/mergetree-family/textindexes) | No skip indexes, no projections | **Druid better** for ad-hoc filters on columns outside the sort key. Skip indexes need "a strong correlation between the primary key and the targeted, non-primary column" (https://clickhouse.com/docs/optimize/skipping-indexes). Projections can give a second sort order at a storage cost |
| Secondary partitioning for pruning | ORDER BY prefix + skip indexes + partition key | Raw `ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)` | Equivalent for the chosen key; Druid's range partitioning is similar to a ClickHouse sort key |
| Compression (LZ4, Roaring, front coding) | Per-column codecs: ZSTD(3) default, LZ4 for small parts; Delta, DoubleDelta, T64, Gorilla (https://clickhouse.com/docs/reference/statements/create/table/codec) | Defaults everywhere (no `CODEC(...)` in migrations) | ClickHouse is more flexible (per-column codecs); ClickBench storage (vendor) favours ClickHouse ~3x |
| Compaction to coarser granularity | `TTL … GROUP BY` re-rollup in place, or MV cascades (§6) | Three MVs from raw, each tier independent (`0100`-`0102`) | Equivalent [measured, §6] |
| Group-by spill | `max_bytes_before_external_group_by` (0 = off) / `max_bytes_ratio_before_external_group_by` = 0.5 [measured, 26.8] | Grafana profile caps memory at 1 GB (`clickhouse/config/server/users.d/sanzu-users.xml`) | ClickHouse spills by ratio by default in 26.8 (setting value read from 26.8; exact semantics not verified) |
| IP type | Native `IPv4`/`IPv6`, `isIPAddressInRange`, `ip_trie` dictionary | `IPv6` for all addresses | **ClickHouse better** |

**Where Sanzu could use it.** The one Druid storage property worth copying is the *address index*
on the raw table (recommendation 8):

- Raw is sorted by time bucket, exporter and interfaces, so a filter `src_addr = X` cannot prune
  granules within a day partition.
- Option A: a `bloom_filter` skip index on `src_addr`/`dst_addr`. It is cheap and helps for rare
  IPs only. A popular IP appears in nearly every granule (inference from the skip-index docs).
- Option B: a projection ordered by `(src_addr, time_received)`, or the newer `_part_offset`
  projection index (25.5+, which "works like an index"; https://clickhouse.com/docs/data-modeling/projections).
  It gives Druid-like point lookups.
- Projection caveats:
  - They "cannot use a different TTL" from the base table.
  - Lightweight updates/deletes are unsupported by default.
  - `deduplicate_merge_projection_mode` = `throw` [measured, 26.8].
- How to prove: load-test with realistic IP cardinality. Record `system.parts` bytes before and
  after, and `query_log` `read_rows` and latency for "all flows of IP X in one day" and "in 15 days".

---

## 3. Q2: Ingestion-time rollup

### Druid [doc]

- **Perfect rollup:** "Druid perfectly aggregates input data at ingestion time."
- **Best-effort rollup:** "multiple segments might contain rows with the same timestamp and dimension
  values."
- **Which ingestion gives which:** SQL batch is always perfect. Native batch is perfect only with
  `forceGuaranteedRollup` + hashed or range partitioning. Kafka and Kinesis are "Always best-effort"
  (https://druid.apache.org/docs/latest/ingestion/rollup, verified twice).
- **Accuracy effect of best-effort:** none on answers. Queries "combine those two rows together at
  query time" (https://druid.apache.org/docs/latest/data-management/update); the cost is storage and
  speed. That answers do not change is my reading of that sentence; no Druid page says it outright.
- **`queryGranularity`** truncates timestamps before rows are combined. It is lossy: you cannot
  query finer than it.
- **`count(*)` vs the count metric.** After rollup, `COUNT(*)` counts stored rows. You must store a
  `count` metric and sum it (https://druid.apache.org/docs/latest/ingestion/schema-design). Sanzu
  already does exactly this: `flow_count`, and "Flow counts: `count()` on `flows`, `sum(flow_count)`
  on a rollup" (`docs/rollups.md`).
- **Rollup ratio:** `SELECT SUM("num_rows") / (COUNT(*) * 1.0) FROM datasource` (rollup docs).
  Druid's guidance: "Design your schema with fewer dimensions and lower cardinality dimensions to
  yield better rollup ratios", and "Use sketches to avoid storing high cardinality dimensions"
  (https://druid.apache.org/docs/latest/ingestion/rollup).
- **Typical ratios for flow data: not verified.**
  - No Druid or Imply page I could read gives a ratio for flow data.
  - The only measured figure is Salesforce's: rollup ratio 115 on ~2.3 M rows, not flow data, via
    summariser
    (https://engineering.salesforce.com/delivering-high-quality-insights-interactively-using-apache-druid-at-salesforce-7a038f0fe3d1/).
  - The Imply Polaris rollup doc uses a network-flow example (https://docs.imply.io/polaris/rollup/),
    but I found no Imply guidance on which flow dimensions to drop.

### Mapping to Sanzu

- **Sanzu is at the "perfect rollup" end already, and exactly.**
  - Each MV aggregates its insert block. SummingMergeTree then collapses equal keys on merge, so
    *storage* is best-effort, like Druid streaming.
  - *Answers* are exact because every query does `sum()` + `GROUP BY` (`docs/rollups.md`, "Always
    `sum()` the measures").
  - Same accuracy as Druid perfect rollup; storage converges as merges happen.
- **Sampling rate as a rollup key** keeps scaling exact after aggregation (`docs/rollups.md`,
  Sampling rate). Akvorado does the same (notes 08). Kentik's Fast dataset instead is "Downsampled
  (30 fps)" with "7-tuple aggregation" and "Ports > 32767 grouped to 65535"
  (https://kb.kentik.com/docs/resolution-overview.md, verified). **Sanzu's rollups are more accurate
  than Kentik's Fast tier:** lossless sums, against downsampled data.
- **Rollup key width is the open performance question.** Sanzu's rollup ORDER BY has 34 columns,
  including:
  - `tcp_flags`: UInt16, OR-ed across a flow's packets, so many combinations
  - `ip_tos`
  - `in_if_description` / `out_if_description`, `in_if_speed` / `out_if_speed`
  - `exporter_name`, `exporter_site`, `exporter_role`, which are functionally dependent on
    `exporter_address`
- **What Akvorado does:**
  - It leaves `TCPFlags` and `IPTos` disabled by default.
  - It marks interface description, speed, provider and boundary, and exporter
    name/site/role, as `NotSortingKey`. They ride along with the key rather than widen it.
  - Source: https://raw.githubusercontent.com/akvorado/akvorado/main/common/schema/definition.go
    (facts only; AGPL, no code reused).
- **Effect of copying that:**
  - Functionally dependent attributes (`exporter_name` given `exporter_address`): no change to the
    row count, but a shorter sort key and cheaper merges.
  - Independent dimensions (`tcp_flags`, `ip_tos`): fewer rows, and those questions can no longer be
    answered from the rollup.
  - Neither changes the accuracy of the sums that remain.
- **Accuracy caveat for "ride-along" columns.** In SummingMergeTree, a non-key, non-summed column
  takes an arbitrary value on merge (https://clickhouse.com/docs/engines/table-engines/mergetree-family/summingmergetree).
  If an interface is renamed mid-bucket, the bucket shows one of the names. Use
  `SimpleAggregateFunction(anyLast, …)` to make that explicit.
- **[estimate] Why the ratio matters.**
  - If the 1-minute rollup ratio on real traffic were only ~2-5x (it is 2.3-2.5x on the tiny
    synthetic stack I read: 13,680 raw rows vs 5,823 1m rows, *not representative*), `flows_1m`
    would hold 20-50% as many rows as raw. Bytes per row differ, since rollups carry no addresses.
  - At ~10x+, it is negligible. Measure before choosing.

**How to prove (task R6):**
1. Generate traffic with realistic cardinality. Today's loader replays a 20,000-record pool
   (`loadtest/gen_data.py`), so every dimension tuple repeats and the ratio is meaningless.
2. Alternatively, use one day of pilot data.
3. Compute `sum(flow_count)/count()` per tier after `OPTIMIZE … FINAL` on a copy.
4. Recompute with each candidate dimension removed (`GROUP BY` without it).
5. Report the ratio, bytes per tier from `system.parts`, and MV insert CPU from `query_log`.

---

## 4. Q3: Sketches, error bounds and mergeability

### Error bounds [doc unless marked]

| Sketch | Error (1 SD unless noted) | Size | Mergeable? | Set ops |
|---|---|---|---|---|
| DataSketches HLL lgK=12 | RSE 1.619% | HLL_4 max 2,216 B; HLL_6 3,113 B; HLL_8 4,136 B | Union. A merged sketch at lgK12 has RSE 0.01623 vs 0.01301 for a solo sketch: a fixed penalty, not growing with the number of merges | Union only |
| DataSketches HLL lgK=14 | RSE 0.812% | HLL_4 8,488 B | same | Union only |
| CPC lgK=11 | "about 5.7% better" than HLL when merged | 1,229 B ("41% smaller than HLL4"), but slow to deserialize (11,638 ns vs 150 ns) | Union | Union only |
| Theta (KMV), K nominal entries | RSE = 1/√(K−1): K=1,024 3.127%; K=16,384 0.781% | 8 B per entry; K=4,096 compact up to 61,464 B | Union keeps the same RSE "no matter how many sketches are unioned together" | Intersection/AnotB: RSE_intersection = √F × RSE, F = union/intersection. Their example gives 50% error for a 4K overlap of 4M sets |
| KLL k=200 (Druid default) | Normalized *rank* error 1.65% double-sided (1.33% single-sided) | not recorded | Yes | n/a |
| Frequent items (maxMapSize M) | (UB−LB) ≤ W·ε, ε = 3.5/M (W = total weight) | not recorded | Yes | n/a |

Sources: https://datasketches.apache.org/docs/HLL/HllMaxSizeAndErrorTable.html,
https://datasketches.apache.org/docs/DistinctCountMeritComparisons.html,
https://datasketches.apache.org/docs/Theta/ThetaSketches.html (and its accuracy/set-ops pages),
https://datasketches.apache.org/docs/KLL/KLLSketch.html,
https://datasketches.apache.org/docs/Frequency/FrequencySketches.html.

Notes on the table:
- HllSketches.html gives a different lgK14 constant (0.8326/√2^14 = 0.65%) from the table's 0.812%.
  I did not resolve the discrepancy, so use the table.
- T-Digest "has no mathematical basis for estimating its error"
  (https://datasketches.apache.org/docs/QuantilesAll/QuantilesOverview.html).

**Tuple sketches** carry a summary per hash, for example summed bytes per distinct key. Druid exposes
them as `arrayOfDoublesSketch` (default nominalEntries 16,384). No error figures were published for
the summed values (notes 03).

### Where Druid is approximate by default [doc]

- `COUNT(DISTINCT)` is approximate by default (`useApproximateCountDistinct=true`), using
  `druid.sql.approxCountDistinct.function` = `APPROX_COUNT_DISTINCT_BUILTIN`, the legacy collector.
  Exact mode allows only one distinct count per query unless `useGroupingSetForExactDistinct` is on
  (https://druid.apache.org/docs/latest/querying/sql-translation, https://druid.apache.org/docs/latest/configuration).
- TopN: "The current TopN algorithm is an approximate algorithm." Each segment returns
  "max(1000, threshold)" rows. It is approximate only with more than 1,000 dimension values, and then
  you are "potentially going to get aggregates back that are missing data"
  (https://druid.apache.org/docs/latest/querying/topnquery).
- In Sanzu terms: "top 10 source ASes over a week" on a datasource with more than 1,000 ASes could
  return slightly wrong totals or a mis-ranked AS in Druid by default.
- **ClickHouse's `GROUP BY … ORDER BY … LIMIT` is exact**, and Sanzu's dashboards use it.
  The only distinct function in `grafana/dashboards/*.json` is `uniqExact`. Keep it that way:
  **exact by default, approximate only in tables labelled as sketches.**

### ClickHouse equivalents

From the docs, plus my measurements on 26.8.

- **Mergeability.** All the functions below are mergeable via `-State`/`-Merge`/`-MergeState` in
  AggregatingMergeTree (https://clickhouse.com/docs/sql-reference/aggregate-functions/combinators).
- **Set operations.** `uniqThetaUnion`, `uniqThetaIntersect` and `uniqThetaNot` exist in 26.8
  [measured: `system.functions`], so Theta set operations are available.
- **Stated errors and sizes:**

  | Function | Stated error | State size |
  |---|---|---|
  | `uniqCombined` (default precision 17) | — | "effectively 96 KiB" |
  | `uniqHLL12` | ~1.6% at high cardinality, "up to ~10%" below 10K elements; "We do not recommend using this function." | ~2.5 KB |
  | `uniqTheta` | 3.125% at 95% (K=4,096) | ~41 KB |
  | `quantileDD` | "relative-error guarantees" | — |
  | `topK` | Filtered Space-Saving, "does not provide a guaranteed result" | — |
  | `quantile` | reservoir sampling of up to 8,192 values, non-deterministic | — |

  Sources: https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqcombined and
  sibling pages (notes 03, 05).
- **[measured] Serialized state size in bytes** (`length(CAST(state AS String))`, 26.8.55.16;
  on-disk compression not measured):

  | distinct n | uniqCombined64(12) | uniqCombined64(14) | uniqCombined64 (17) | uniqTheta | uniqHLL12 | uniqExact |
  |---|---|---|---|---|---|---|
  | 100 | 802 | 802 | 802 | 818 | 2,651 | 401 |
  | 1,000 | 3,291 | 12,499 | 8,003 | 8,018 | 2,651 | 4,002 |
  | 10,000 | 3,291 | 12,499 | 98,505 | 42,547 | 2,651 | 40,002 |
  | 1,000,000 | 3,291 | 12,499 | 98,505 | 52,259 | 2,651 | 4,000,003 |

- **[measured] Error after merging 720 hourly states** of 200,000 distinct values (each value seen
  in 2 of the 720 hours), 40 trials:

  | function | bias | RMSE | max \|error\| |
  |---|---|---|---|
  | uniqCombined64(12) | −0.37% | 1.70% | 3.41% |
  | uniqCombined64(14) | −0.32% | 0.92% | 2.42% |
  | uniqCombined64 (17) | −0.02% | 0.25% | 0.74% |
  | uniqTheta (K 4,096) | −0.18% | 1.56% | 3.36% |
  | uniqHLL12 | 0.00% | 1.71% | 4.29% |

  These match the published RSEs. Merging did not inflate error beyond the single-sketch figures.
- **[measured] Small sets.** `uniqCombined64(12)` was exact in 200/200 trials at 100 distinct values.
  At 400 values it was wrong in 181/200 trials, by at most 11, so it is *not* exact for small sets
  beyond ~100 values.

### What sketches make possible for Sanzu

1. **Distinct source/destination IPs per hour, day or month, kept 1 year** (recommendation 7). Today
   that is impossible beyond 15 days: rollups drop addresses (PRD S5).
2. **[estimate] Storage for one key layout.** Suppose a per-hour key of (exporter, in_if, out_if,
   boundary) has 10,000 active combinations per hour; that number is a placeholder, so measure it.
   - Two `uniqCombined64(14)` states at ≤12.5 KB each, at worst 25 KB per row, give ≤250 MB/hour or
     ≤2.2 TB/year *uncompressed worst case*.
   - Most interface pairs see far fewer than 1,000 sources, where the state is 8 B per value.
   - **Use a narrower key** (exporter, in_if, boundary) **or precision 12** (3.3 KB, 1.7% RMSE).
     Decide from measured key counts.
3. **Set operations with Theta:**
   - "sources seen on transit A and also on transit B": intersection
   - "new sources this week not seen last month": AnotB
   - The intersection error grows with √(union/intersection) [doc], so this only suits large
     overlaps. Label it in the UI.
4. **Heavy hitters beyond 15 days.** Prefer an exact rollup keyed by IP *prefix* (/24 v4, /48 v6) with
   90-day TTL over `topKState` (no guarantee). Its size depends on prefix cardinality. Measure it
   (task T12).
5. **Quantiles** of flow size or duration. Use `quantileDD` (relative-error guarantee) or exact
   quantiles on raw. Avoid `quantileTDigest` where accuracy matters.

---

## 5. Q4: Exactly-once ingestion

### Druid [doc]

- "Kafka indexing tasks read events using Kafka partition and offset mechanism to guarantee
  exactly-once ingestion." (https://druid.apache.org/docs/latest/ingestion/kafka-ingestion, verified.)
- **Mechanism (from source, notes 02):**
  - `IndexerSQLMetadataStorageCoordinator.commitSegmentsAndMetadata` inserts the new segments and
    compare-and-swaps the stored partition offsets, `UPDATE … WHERE commit_metadata_sha1 = old`,
    in **one** metadata-DB transaction.
  - A task whose start offsets do not match the stored end offsets fails its publish. The
    supervisor then replaces it.
  - Replica tasks read the same offsets on different workers; only one publish wins.
- Druid reads with `read_committed` by default.
- **The guarantee covers Kafka offset to segment only.** A producer that writes a record twice
  (two offsets) is ingested twice (inference).
- **Late data.**
  - `lateMessageRejectionPeriod` and `earlyMessageRejectionPeriod` drop records outside a window.
  - Otherwise late rows create small segments in old chunks, which wait for compaction: "With
    streaming ingestion, data can arrive out of chronological order creating many small segments"
    (https://druid.apache.org/docs/latest/data-management/compaction).
  - Concurrent append and replace lets compaction run alongside streaming ingestion
    (https://druid.apache.org/docs/latest/ingestion/concurrent-append-replace).
- **Replays.** Overwrite time intervals with batch re-ingestion (`dropExisting`). A Kafka replay of
  an offset range has no dedup, so the interval must be overwritten
  (https://druid.apache.org/docs/latest/data-management/update).

### Sanzu today

`connect/pipeline.yaml`, `docs/benchmarks/load-test-b.md`, `CHANGELOG.md`:
- Kafka offsets are committed only after ClickHouse acks (at-least-once, PRD E4).
- Inserts are 10,000-row JSONEachRow batches over HTTP into the Distributed table (`rand()`
  sharding, `distributed_foreground_insert=1`, profile `sanzu_ingest`).
- A transient failure is retried without limit by the outer `retry` output.
- On a data error the batch is split into single-row inserts, which set `async_insert=0`
  explicitly; rejected rows go to `flows-dlq`.
- Load test B2 counted *no loss and no duplicates* in a clean run: 3,854,032 produced vs 3,853,920
  and 3,853,936 stored, the gap being replication lag. That run did not inject failures.

### ClickHouse 26.8 facts that matter here

Measured on 26.8.55.16 and confirmed in the docs:
- **Default dedup windows.** `replicated_deduplication_window` = 10,000 blocks;
  `replicated_deduplication_window_seconds` = 3,600 [measured]. The setting pages that still say
  "only 100" are stale (notes 06).
- **26.2 changed three defaults** [measured, `system.settings_changes`]:
  - `async_insert` 0→1 ("Enable async inserts by default.")
  - `deduplicate_insert` → `enable`, which supersedes `insert_deduplicate`
  - `deduplicate_blocks_in_dependent_materialized_views` 0→1
- **Sanzu's batch inserts are async today.**
  - `system.asynchronous_insert_log` on a running Sanzu stack held 185 `sanzu.flows` entries from
    user `sanzu_ingest` [measured].
  - The batch URL does not set `async_insert`; only the single-row fallback does
    (`connect/pipeline.yaml`, lines ~232 and ~260).
  - `wait_for_async_insert` = 1 by default, so the ack still comes after the flush.
  - Async inserts "are deduplicated on retries in the same way as synchronous inserts"
    (https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries, verified).
  - The load-test numbers were measured with this behaviour, so performance is not in question. But
    the behaviour came from a server default, not a repo decision.
- **How dedup works.** A block's `block_id` is "a hash of the data in that block". With MVs, "the
  transformed data is also deduplicated on retries", and MV dedup is "enabled by default since
  version 26.2". The same guide warns: "The materialized views could be out of sync with the source
  table." (Same URL, verified.)
- **MVs are not crash-durable across tables.** ClickHouse issue #104661: "An `INSERT INTO` a table
  that has materialized views attached is **not crash-durable** as a cross-table operation", with
  "no journal/sentinel that binds the three commits together across a crash". It was closed as not
  planned (https://github.com/ClickHouse/ClickHouse/issues/104661, verified). A crash can leave raw
  committed and a rollup missing that block, or the reverse. It is not verified whether the retry
  back-fills the missing target, so it must be detected (recommendation 2).
- **Distributed tables.**
  - The docs say nothing about dedup through Distributed, and issue #76405 asking exactly this is
    open with no answer (https://github.com/ClickHouse/ClickHouse/issues/76405, verified).
  - From `src/Storages/Distributed/DistributedSink.cpp` (notes 06): blocks are split per row by the
    sharding key, and settings, including `insert_deduplication_token`, are forwarded to each shard.
  - **Inference:** with `rand()` and more than one shard, a retry produces different per-shard
    blocks, so dedup fails and duplicates appear.
  - **Inference:** with a token *and* `rand()`, a shard that already committed would drop a
    *different* subset, so the retry becomes lossy.
  - With one shard, as today, the per-shard block is the whole batch, so retries dedupe.
- **The ClickPipes pattern** is the closest thing to Druid's mechanism in the ClickHouse world:
  - "Each insert block covers a contiguous range of offsets and carries a deterministic
    deduplication token of the form `topic:partition:firstOffset-lastOffset`."
  - Limit: "Data replayed after its token has left the window can be inserted again, so exactly-once
    isn't guaranteed in that case."
  - Source: https://clickhouse.com/docs/integrations/clickpipes/kafka/best-practices (verified).
  - The official Kafka Connect sink stores per-partition offset state in Keeper
    (https://github.com/ClickHouse/clickhouse-kafka-connect/blob/main/docs/DESIGN.md, notes 06).
- **Kafka table engine with offsets in Keeper.** Still experimental (`allow_experimental_kafka_offsets_storage_in_keeper`
  = 0 [measured]) and documented as "not production ready"
  (https://clickhouse.com/docs/engines/table-engines/integrations/kafka). It would also move
  enrichment out of Connect, so it is not a fit.
- **ReplacingMergeTree** dedups only at merge time and never protects MV rollups, which fire at insert
  time (https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree).
  Not a fix.

### What Sanzu should do (accuracy first)

1. **Recommendation 1: make the semantics explicit and tested.**
   - Set `async_insert`, `wait_for_async_insert=1` and `deduplicate_insert=enable` in the
     `sanzu_ingest` profile, both Docker `users.d` and Helm `chi.yaml`.
   - Add a fault-injection test with these cases:
     - `docker kill` the ClickHouse replica receiving the insert, mid-batch
     - `kill -9` Connect after the insert is sent and before the offset commit
     - a 30 s HTTP timeout, via `tc` or a paused container
   - Assert: produced = stored in `flows_local` and `sum(flow_count)` in each rollup = `count()`
     in raw, per hour.
   - The existing B2 method (Kafka end offsets vs stored counts) is the measurement.
2. **Recommendation 3: deterministic routing before shard #2.**
   - Change the sharding key from `rand()` to a row hash, for example
     `cityHash64(exporter_address, src_addr, dst_addr, src_port, dst_port, time_received)`.
     Rows still spread evenly, and a retried batch produces identical per-shard blocks.
   - This changes only the `Distributed` table definition (it is re-creatable), but it is a schema
     change under PRD S9. Write it up.
   - Do **not** add a dedup token while sharding is `rand()` (lossy retry, above).
3. **Recommendation 4: provenance columns.**
   - Add `kafka_partition UInt16` and `kafka_offset UInt64`, from Connect metadata `kafka_partition`
     / `kafka_offset`, to raw `flows` (additive migration 02xx).
   - Daily audit: `SELECT kafka_partition, kafka_offset, count() c FROM flows WHERE … GROUP BY 1,2
     HAVING c > 1`, plus gap detection per partition against Kafka's offsets.
   - This is Druid's offsets-as-identity applied as a check rather than a transaction. It detects
     the replay classes windowed dedup cannot cover:
     - a replay more than 1 h later
     - a replay re-batched after a Connect restart, which gives different blocks and so different
       hashes
   - It also enables an exact repair: delete the duplicated offsets from raw and re-derive the
     affected rollup hours.
   - [estimate] Storage cost should be small because offsets within a partition are near-monotonic.
     Measure `system.columns` compressed bytes per row with and without `CODEC(Delta, ZSTD)`.
4. **Optional, more effort: tokens per offset range.** If the audit shows crash-replay duplicates
   matter, follow the ClickPipes pattern.
   - Form batches per Kafka partition with deterministic boundaries.
   - Send `insert_deduplication_token=flows-raw:<p>:<first>-<last>`.
   - It is not verified that Redpanda Connect can form per-partition, offset-aligned batches and
     template a per-batch URL parameter. Run a spike first.
   - Even then, the guarantee holds only within the 1-hour or 10,000-block window, while Kafka
     retention is 24-48 h (PRD K2). Raising `replicated_deduplication_window_seconds` costs Keeper
     state. Its size was not measured.

**Honest comparison.** Druid's guarantee is stronger: transactional, with no window. ClickHouse can
get "effectively once" for in-process retries and, with recommendations 3 and 4, *measure* the rest.
PRD §3 says Sanzu is not for billing, so at-least-once plus audited duplicate rates is adequate.

---

## 6. Q5: Retention and tiering

### Druid [doc]

- **Retention rules.**
  - Rules are first-match ("Each segment can only match a single rule"). Load rules
    (`loadForever`, `loadByPeriod`, `loadByInterval`) set replicas per tier via `tieredReplicants`.
  - To keep only a window, "you must also define a drop rule"
    (https://druid.apache.org/docs/latest/operations/rule-configuration).
  - Dropping only marks segments unused; a kill task frees storage
    (https://druid.apache.org/docs/latest/data-management/delete).
- **Deep storage** (S3, HDFS and similar) holds every segment and is the source of truth.
  Historicals cache segments locally.
- **Query from deep storage.** With 0 replicas, segments stay only in deep storage and are queried
  through MSQ async queries. "Running a query from deep storage is slower". No latency figure is given
  (https://druid.apache.org/docs/latest/querying/query-deep-storage).
- **Hot/cold tiers** via `druid.server.tier` and a Router `tierToBrokerMap`
  (https://druid.apache.org/docs/latest/operations/mixed-workloads).
- **Downsampling with age.**
  - Auto-compaction accepts `granularitySpec`, `dimensionsSpec`, `metricsSpec` and
    `skipOffsetFromLatest`, so older data can be compacted to coarser query granularity with
    dimensions dropped (https://druid.apache.org/docs/latest/data-management/automatic-compaction).
  - Caveats:
    - one config per datasource, so a 1m/5m/1h ladder needs separate datasources (inference)
    - MSQ compaction rejects non-idempotent aggregators
    - `skipOffsetFromLatest` is relative to the latest segment, not to now
    - finer data is lost permanently once killed

### ClickHouse equivalents and Sanzu today

| Druid | ClickHouse | Sanzu today | Assessment |
|---|---|---|---|
| Drop rules by period | `TTL … DELETE` + `ttl_only_drop_parts` | Raw 15 d, 1m 7 d, 5m 90 d, 1h 365 d, all `ttl_only_drop_parts = 1` (`0001`, `0100`-`0102`) | Equivalent |
| Hot/cold tiers | Storage policies with volumes, `move_factor` (default 0.1), `TTL … TO VOLUME/TO DISK` (https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-multiple-volumes) | Not used. PRD §3 lists "Hot/cold storage tiering to object storage" as a later option | Equivalent capability; Druid automates rebalancing across tiers |
| Deep storage as source of truth | S3 disk type with a cache disk. Zero-copy replication is "not ready for production" and off by default since 22.8; SharedMergeTree is Cloud/Private only (notes 06) | Backups of `flows_5m`/`flows_1h` to S3 (PRD S10, Helm `clickhouse/backup.yaml`) | **Druid better.** Self-hosted ClickHouse on S3 still stores one copy per replica |
| Query from deep storage | Queries read S3-backed parts directly, no special mode. Published latency is Cloud only: S3 p99.99 ~500 ms and ~2 GB/s vs SSD 1 ms and 4 GB/s (notes 06) | — | ClickHouse simpler; self-hosted performance not verified |
| Compaction to coarser granularity | `TTL <age> GROUP BY <key prefix> SET col = agg(col)`, in place | Separate MV-fed tables per tier | **Equivalent** [measured, below] |
| Kill tasks, unused segments | Parts dropped by TTL | same | Equivalent |

**[measured] `TTL GROUP BY` re-rollup in ClickHouse 26.8:**
- Table `ORDER BY (toStartOfHour(t), k, src_as, t)` with
  `TTL t + INTERVAL 1 DAY GROUP BY toStartOfHour(t), k SET t = min(toStartOfHour(t)), bytes = sum(bytes), flow_count = sum(flow_count), ips = uniqCombined64MergeState(12)(ips)`.
- After `OPTIMIZE FINAL`, 30,000 minute-level rows older than a day became 360 hourly rows.
  `sum(bytes)` and `sum(flow_count)` were unchanged and the sketch merged correctly. Recent rows were
  untouched.
- **Caveat 1 (verified):** a key column left out of `GROUP BY` (`src_as`) keeps an *arbitrary*
  value. ClickHouse would not let me reset it, because `SET` needs an aggregate over existing
  columns. A query grouping by that column on aged rows would be **wrong**.
- **Caveat 2:** the `GROUP BY` must be a prefix of the sort key (TTL docs,
  https://clickhouse.com/docs/guides/developer/ttl). TTL runs only at merges
  (`merge_with_ttl_timeout` = 14,400 s [measured]), so recent-but-expired rows can be un-rolled for
  hours. Sums stay correct either way.
- **For Sanzu:** keep the three independent MVs. They are simpler, exact, and each tier has its own
  key. Use `TTL GROUP BY` only where a *single* table must coarsen with age, for example a sketch
  table going from 5-minute to hourly states after 7 days.

**Mapping to Sanzu (recommendation 9):**
- Kentik's public plans list 45 days of forensic retention and 120 days of traffic visibility
  (https://kentik.com/product/plans-pricing-international, verified). Kentik's Raw Flow Explorer keeps
  raw flow 7 days (https://kb.kentik.com/docs/raw-flow-explorer.md, verified). Reading "forensic" as
  Kentik's Full dataset is an inference.
- **Sanzu's 1h rollup already beats 120 days** (365 d, exact sums), and its 5m tier (90 d) is
  close. Sanzu's 15-day raw window is shorter than Kentik's 45 days.
- **[estimate] Raw size if extended.** Akvorado's author reports "half a terabyte" for 15 days at
  ~30,000 flows/s (https://vincent.bernat.ch/en/blog/2022-clickhouse-meetup-akvorado). That derives
  to ~13 B per flow compressed, order of magnitude only.
  - At 50,000 flows/s: 15 d ≈ 0.85 TB and 45 d ≈ 2.5 TB per replica.
  - At 500,000 flows/s: ×10.
  - Measure Sanzu's real bytes per flow first (task T9), then place days 8-45 on an HDD or S3
    volume with `TTL time_received + INTERVAL 7 DAY TO VOLUME 'cold'`.
- **Never set an S3 lifecycle policy** on a ClickHouse bucket ("could lead to broken tables", notes 06).

---

## 7. Q6: Query side

### Druid [doc]

- **Scatter-gather.**
  - The broker builds a segment timeline, prunes by time and by range-partition dimension, fans out
    to historicals and merges the results
    (https://druid.apache.org/docs/latest/querying/query-execution).
  - Many small segments raise "scheduling overhead"
    (https://druid.apache.org/docs/latest/operations/segment-optimization).
- **Caching.**
  - Per-segment cache on historicals: "Per-segment caching... stores partial query results for a
    specific segment. It is enabled by default". Whole-query cache on brokers.
  - "Real-time segments, on the other hand, continue to have results computed at query time."
  - "Druid can merge cached results from Historical segments with real-time results from the stream."
  - Source: https://druid.apache.org/docs/latest/querying/caching, verified.
  - Notes 04 read the configuration page as server-side `useCache`/`populateCache` defaulting to
    false. That contradicts "enabled by default" and is unresolved; it is minor for Sanzu.
- **Laning.**
  - `druid.query.scheduler.laning.strategy`: `none` (default), `hilo` (caps low-priority queries,
    for example `maxLowPercent` 20), or `manual` lanes. Query context sets `priority` and `lane`.
  - When threads are full, "any incoming query, including interactive queries, will be queued"
    (https://druid.apache.org/docs/latest/configuration, notes 04).
- **Lookups.**
  - "Lookups do not have history. They always use the current data." … "REGARDLESS of the time range
    over which you query." (https://druid.apache.org/docs/latest/querying/lookups, verified.)
  - The `injective` optimisation is not verified by Druid ("does not verify"), and a wrong flag gives
    wrong results.

### ClickHouse equivalents and Sanzu

| Druid | ClickHouse | Sanzu today | Assessment / change |
|---|---|---|---|
| Broker scatter-gather | Distributed table fan-out; parallel replicas, disabled by default, no projections, no FINAL (https://clickhouse.com/docs/deployment-guides/parallel-replicas) | Distributed tables on all four tables | Equivalent |
| Segment cache, auto-invalidated | Query result cache: TTL default 60 s, **not** invalidated on data change, off by default (`use_query_cache` = 0 [measured]) (https://clickhouse.com/docs/operations/query-cache). Query condition cache: on by default since 25.4 [measured], 1 bit per filter×granule, 100 MB (https://clickhouse.com/docs/operations/query-condition-cache) | Not used | **Druid better** (correct invalidation and per-segment granularity). Change: enable `use_query_cache` with `query_cache_ttl` ≤ the panel refresh in the Grafana profile, for rollup-table panels only |
| Merge cached history + live tail | Nothing automatic | — | Kentik does this per one-minute slice: one week = 10,800 one-minute subqueries, 4.726 s uncached vs 0.420 s cached, vendor 2016 (https://www.kentik.com/blog/inside-the-kentik-data-engine-part-1/). ClickHouse's whole-result cache cannot reuse 6 of 7 days. Sanzu's rollups make the uncached query cheap instead |
| Query laning / priority | Settings profiles (`max_threads`, `priority`, `max_concurrent_queries_for_user`), workload scheduling (disabled by default, memory reservation experimental; https://clickhouse.com/docs/operations/workload-scheduling) | Grafana profile: `max_execution_time` 120, `max_memory_usage` 1 GB | Equivalent with configuration. Change (recommendation 10): a "forensics" profile with low priority and capped threads for raw-table queries, so they cannot starve dashboard panels |
| Lookups (query-time) | Dictionaries (`dictGet`, `ip_trie`, `hashed`, LIFETIME refresh) | Ingest-time enrichment in Connect (`docs/enrichment.md`) | **Keep ingest-time.** Optional: a dictionary for *current* interface names, to show beside the as-of name |
| Approx knobs | Exact unless an approximate function is chosen | Dashboards exact | **ClickHouse better for accuracy** |

Benchmarks (vendor claims only; neither side is neutral):
- ClickBench, ClickHouse-authored: Druid median "1.77 s across the 29 queries it completes", fails 14
  (https://clickhouse.com/resources/engineering/fastest-olap-databases).
- Altinity 2021: ClickHouse "6 times faster than Druid" on flattened SSB with 600 M rows. Altinity
  notes the dataset is small and that Imply "did not run concurrent queries at all"
  (https://altinity.com/blog/clickhouse-nails-cost-efficiency-challenge-against-druid-rockset).
- Imply's counter-claims could not be retrieved, because Imply blog URLs redirect. **Not verified.**

---

## 8. Q7: Cardinality management in flow data

| Dimension | Druid / Imply | Kentik (public) | Akvorado (ClickHouse) | Sanzu today | Proposal |
|---|---|---|---|---|---|
| IP addresses | Drop from rolled-up datasources, or keep as sketches; "Use sketches to avoid storing high cardinality dimensions" (rollup doc). The schema-model doc shows collapsing netflow to (minute, srcIP, dstIP) when IPs are needed | Full: every record. Fast: 7-tuple aggregation, downsampled (resolution-overview) | Main table only (`ClickHouseMainOnly`) (definition.go) | Raw only, 15 d (PRD S5) | Keep. Add sketch tables (recommendation 7) and an optional prefix-keyed talkers rollup (T12) |
| Ports | Drop or bucket | Fast: "Ports > 32767 grouped to 65535" | Main only | Raw only | Optional: a 5m table with `dst_port` folded (≤1023 or a known-service list, others → 0) if port trends over 15 d are needed. Measure the ratio first |
| ASNs, countries | Keep (low cardinality) | Kept, enriched at ingest | Kept in aggregates | In all rollups | Keep |
| Interfaces | Keep IDs; names via lookups | SNMP names enriched at ingest | Name in key; description/speed/provider/boundary as `NotSortingKey` | Name, description, speed, boundary all in the ORDER BY | Make description and speed (and exporter name/site/role) non-key `SimpleAggregateFunction(anyLast, …)` columns (recommendation 6) |
| TCP flags, ToS | Drop if not needed | Not documented | Disabled by default | In all rollups | Measure; likely drop from 5m/1h, or keep only in 1m |
| Top-K + "Other" | TopN (approx) + query-time "other" | Depth 1-40 plotted, API depth 25-250 (or 350, inconsistent docs), "Other" ring (query-settings-overview, query-api) | Top-N + "Other" at query time | Grafana top-N queries | Keep exact top-N at query time. Do not pre-bucket "other" at ingest: it destroys drill-down and buys little on SummingMergeTree |
| Distinct counts | HLL/Theta sketches, approximate by default | "Unique" per time slice only (general-metrics, verified); exact vs approximate not stated | — | `uniqExact` on raw only | Sketch tables mergeable across ranges (recommendation 7) |
| Sampling, cardinality vs FPS | — | Downsamples above the licensed FPS, never below 5:1 ("a minimum 20% of the flows will be saved", flow-overview, verified) | — | No downsampling; capacity by hardware | Never downsample. Expose sampling error (recommendation 5) |

**Sampling error caps the useful precision of any rollup cell.**
- 95% error ≤ 196·√(1/c) %, where c is the number of samples in the cell. "the accuracy of
  measurements doesn't depend on the total number of frames, but simply on the number of samples"
  (https://sflow.org/packetSamplingBasics/index.htm, verified; the formula is an image read by the
  research agent).
- [estimate] c ≥ (196/e)²: ±10% needs 384 samples, ±5% needs 1,537, ±1% needs 38,416.
- At 1:1000 sampling, a 1-minute cell needs about 384,000 real packets in that minute for ±10%.
  Most cells of a 34-dimension 1-minute rollup will be far below that.
- So: **cells with few samples are noise however exact the sum.** That supports narrower rollup keys
  (recommendation 6) and showing error bars (recommendation 5). It also matches Cloudflare's ABR
  rationale: "Useful answers do not benefit from being overly exact"
  (https://blog.cloudflare.com/explaining-cloudflares-abr-analytics/).

---

## 9. Q8: Kentik (public material only)

### Architecture [doc; mostly paraphrased via fetch; vendor claims marked]

- **Custom-built engine.** "Given the lack of viable open or commercial components, the Kentik team
  proceeded to design and build the Kentik Data Engine" (2015 whitepaper,
  https://info.kentik.com/rs/869-PAD-887/images/Kentik-KDE-whitepaper-Jul2015.pdf).
- **Ingest path** (2017 slides): BGP anycast → relays sharded by source → proxies that resample if
  needed → per-device clients that convert to kFlow and enrich (BGP, GeoIP, SNMP interface names,
  tags).
- **Storage** is columnar and ZFS-compressed, split into small shards with a metadata DB
  (https://www.slideshare.net/slideshow/kentik-detect-engine-network-field-day-2017/72516794).
- **Per-customer layout.** A separate database per customer. Each table is split into time slices,
  1 minute for Full and 1 hour for Fast, with each slice on at least 2 machines
  (https://kb.kentik.com/Eb01.htm, paraphrase).
- **Query path:**
  - Queries are split by time into subqueries, cached persistently, and run in parallel; ad-hoc
    queries are rate-limited.
  - Per-interval data is computed at query time: "None of the per-interval data above was
    pre-calculated" (https://www.kentik.com/blog/inside-the-kentik-data-engine-part-2/).
- **Enrichment at ingest:** flow tags "cannot be applied retroactively"
  (https://kb.kentik.com/docs/flow-tags.md).
- **Full vs Fast** (https://kb.kentik.com/docs/resolution-overview.md, verified):
  - Full is "Every record". Fast is "Downsampled (30 fps)" with "7-tuple aggregation" and ports above
    32767 folded. "30 fps" is not defined on the page.
  - Dashboards use Full below 24 h and Fast from 24 h. Data Explorer always uses Full up to 3 h and
    always Fast above 72 h.
  - A 2022 incident forced queries onto Full while Fast was rebuilt, which "slowed query performance
    more than expected" (https://status.kentik.eu/incidents/ch873ykmd1b4).
- **Scale (vendor claims):**
  - 2015: >40 B flows/day
  - 2016: one week count over 1.76 B rows in 4.7 s, 0.42 s cached; Fast vs Full week sum 0.78 s vs
    68.6 s
  - 2017: 125 B+ flows/day, 1 M+ FPS, 75 TB+/day (25 TB+ compressed)
  - No current figures found.
- **Limits:**
  - Query API: 4 concurrent, 30/min soft, 100/min hard, 1,500/h
    (https://kb.kentik.com/docs/apis-overview.md).
  - Raw Flow Explorer: 7 days, "The maximum row count is 15000"
    (https://kb.kentik.com/docs/raw-flow-explorer.md, verified).
  - Direct SQL to KDE deprecated as of 2025-05-01 (Eb01).
- **Accuracy:**
  - Downsampling above the licensed FPS, minimum 5:1 (verified).
  - No published error bounds.
  - One 2017 measurement: a ~560 pps flow read as 547 at 1:10,000
    (https://www.kentik.com/blog/accuracy-in-low-volume-netflow-sampling/).

Sanzu's current Grafana table switch (`grafana/dashboards/top-talkers.json`: raw ≤ 1 h, then 1m, 5m,
1h by range) is the same idea as Kentik's Full/Fast auto-selection, with more tiers.

### Where Sanzu can beat Kentik

My reasoning from the facts above.

1. **Exact long-range aggregates.** Sanzu's rollups sum every record with sampling rate as a key;
   Kentik's Fast is downsampled and port-folded. Sanzu loses no ports through 15 days and no rate
   precision ever. To do: make this visible ("exact" badge plus sampling error bars).
2. **No licence-driven data loss.** Kentik downsamples above the licensed FPS; Sanzu's limit is
   hardware, with the sizing table in `docs/benchmarks/load-test-b.md`.
3. **True distinct counts over any range.** Kentik's uniques are per time slice. Sanzu sketch tables
   (recommendation 7) merge across any range with a stated ±% error.
4. **Longer forensic retention at commodity cost.** Tiered raw storage (recommendation 9) can exceed
   45 days. Measure bytes per flow first.
5. **Accuracy you can audit.** Offset provenance, reconciliation and fault-injection tests
   (recommendations 1-4) produce published duplicate and loss rates. Kentik publishes none.
6. **Open SQL access.** Kentik deprecated direct SQL in 2025. Sanzu's Grafana and ClickHouse SQL is
   open.

Where Kentik is ahead today:
- per-slice query caching, which reuses old minutes when the window moves
- multi-tenant fairness and rate limits
- BGP enrichment (Sanzu defers BMP to v2, PRD §3)
- proven 1 M+ FPS scale (2017 claim). Sanzu is validated at ~16-33 k flows/s on one host.

---

## 10. Recommendation table

| # | Technique | Druid | ClickHouse equivalent | Sanzu today (file) | Change | Accuracy impact | Perf / storage impact | Effort | How to prove |
|---|---|---|---|---|---|---|---|---|---|
| 1 | Pinned, tested insert semantics | Exactly-once by construction | `deduplicate_insert`, `async_insert`, `wait_for_async_insert`, MV dedup (26.2 defaults) | Batch path inherits 26.8 defaults (`connect/pipeline.yaml` ~L232; `clickhouse/config/server/users.d/sanzu-users.xml`) | Set explicitly in the `sanzu_ingest` profile (Docker and Helm); add fault-injection test | Prevents silent change on a ClickHouse upgrade; quantifies duplicates | None expected (same as today) | S | New `tests/insert_faults.sh`: kill replica, kill Connect, stall HTTP; assert produced = stored, rollups = raw per hour |
| 2 | Rollup reconciliation | (rollup in ingest task) | `INSERT … SELECT` comparison query, a refreshable MV or cron | `tests/rollups.sh` checks synthetic rows once | Hourly job comparing raw vs each rollup for closed hours, with a Prometheus metric and alert | Detects MV drift (#104661) | Reads 1 hour of raw per run (raw `ORDER BY` time-first) | S | Inject drift (insert into raw with MVs detached in a test stack); alert fires |
| 3 | Deterministic sharding | Offsets bind data to a publish | Sharding key = row hash | `Distributed(…, rand())` (`0001_flows.sql`, `0100`-`0102`) | `cityHash64(<flow tuple>)` before adding shard 2 | Retries dedupe across shards | Even spread kept | S | 2-shard test stack: retry the same batch twice, count = 1× |
| 4 | Offset provenance + audit | Offsets in metadata DB | Two extra columns + audit query | None | Migration 02xx adds `kafka_partition`, `kafka_offset`; daily audit | Measures dup and loss rate exactly; enables exact repair | Small (estimate; measure) | S-M | Replay a partition range more than 1 h later; audit finds exactly the replayed rows |
| 5 | Sampling error bars | — | Query-time SQL | Dashboards scale by rate (`docs/rollups.md`) | Add a ±% column: 196/√(sum(packets)) for sampled rows | Makes uncertainty visible | None | S | Generator with known traffic at 1:N; the measured error falls inside the bars in ≥95% of cells |
| 6 | Rollup ratio + key hygiene | Rollup ratio SQL; fewer dims | `sum(flow_count)/count()`; `SimpleAggregateFunction(anyLast)` attributes | 34-column ORDER BY (`0100`-`0102`) | Measure; move dependent attributes out of the key; decide `tcp_flags`/`ip_tos` | Sums unchanged; fewer answerable questions if dims are dropped | Fewer rows and cheaper merges (unknown until measured) | M | Realistic-cardinality generator or pilot day; ratio and bytes per tier, before/after |
| 7 | Distinct-count sketches | HLL/Theta aggregators | `AggregatingMergeTree` + `uniqCombined64State(14)` / `uniqThetaState` | None | New `flows_uniq_5m` (30 d) / `flows_uniq_1h` (1 y) MVs | New metric with ±0.9% RMSE (p14) [measured]; must be labelled approximate | ≤12.5 KB/state at high cardinality; 8 B/value when small | M | Compare against `uniqExact` on raw for 15 d of windows; storage from `system.parts` |
| 8 | Address lookups on raw | Bitmap index on every string dim | `bloom_filter` skip index or projection by address | None | Try both on a copy | None | Faster IP forensics, at a storage cost | M | Load test with realistic IPs; `read_rows`, latency, bytes |
| 9 | Tiered retention | Rules + tiers + deep storage | Storage policy + `TTL … TO VOLUME`; S3 disk | Single volume; raw 15 d | Cold volume for raw > 7 d; extend raw to 45 d+; codecs | None | Lower cost per retained day | M | Bytes/flow with and without codecs; query latency on cold parts |
| 10 | Laning + result cache | Laning, segment cache | Profiles/workloads, query cache | Grafana profile limits only | Forensics profile (low priority); query cache TTL ≤ refresh for rollup panels | Cache staleness ≤ TTL (documented) | Protects dashboards | S-M | Run a heavy raw query during a dashboard refresh loop; p95 panel latency before/after |
| 11 | Prefix talkers rollup | Rollup with IP dims (schema-model) | SummingMergeTree keyed by `IPv6CIDRToRange`/`toIPv4` /24 | None | `flows_prefix_1h`, 90 d | Exact sums at prefix level | Size depends on prefix cardinality | M | Pilot data: row count per hour |
| 12 | Query-time "current name" | Lookups (no history) | Dictionaries | Ingest-time only | Optional dictionary for current names beside the as-of names | Avoids rewriting history | Small | S | Rename an interface; both names render correctly |

---

## 11. Proposed task list

Accuracy-safe first. Each task has a goal, a done criterion and a measurement.

1. **T1: Pin insert settings.**
   - Goal: insert semantics are a repo decision, not a server default.
   - Done: the `sanzu_ingest` profile in `clickhouse/config/server/users.d/sanzu-users.xml` and Helm
     `chi.yaml` sets `async_insert` (decide 0 or 1 and note why), `wait_for_async_insert=1` and
     `deduplicate_insert=enable`. A test asserts the effective values via `getSetting()` as
     `sanzu_ingest`.
   - Measure: re-run load test B run B (16k flows/s) to confirm unchanged throughput.
2. **T2: Insert fault-injection test.**
   - Goal: prove at-least-once with no silent loss, and measure duplicates.
   - Done: `make test-insert-faults` runs three faults (kill the receiving ClickHouse replica
     mid-batch; `kill -9` Connect between insert and commit; stall HTTP beyond 30 s). It reports
     duplicates and missing rows per table.
   - Measure: Kafka end offsets vs `count()` in `flows_local`, and `sum(flow_count)` per rollup per
     hour.
3. **T3: Rollup reconciliation job + alert.**
   - Goal: detect raw/rollup divergence.
   - Done: an hourly job (refreshable MV or a CronJob in Helm) writes per-hour diffs to a table. A
     Prometheus alert `SanzuRollupMismatch` fires on any nonzero diff for a closed hour. A
     `tests/rollups.sh` case injects drift and sees the alert.
   - Measure: mismatch rows across T2 runs.
4. **T4: Kafka provenance columns + audit.**
   - Goal: exact duplicate and loss accounting.
   - Done: migration `02xx_provenance.sql` adds the columns to `flows_local`/`flows`; normalize fills
     them; an audit query and a dashboard panel exist.
   - Measure: compressed bytes per row added (`system.columns`); audit on T2 runs.
5. **T5: Deterministic sharding key.**
   - Goal: retries dedupe when there is more than one shard.
   - Done: a migration plan plus a 2-shard test where a retried batch is stored once.
   - Measure: rows stored vs offered across retries; shard balance (rows per shard within ±5%).
6. **T6: Sampling error in dashboards.**
   - Goal: every top-N and time series shows ±% at 95%.
   - Done: Top talkers and Traffic overview show the error column. `docs/rollups.md` documents the
     formula and that it assumes random packet sampling.
   - Measure: generator at a known 1:N; the fraction of cells whose true value is within the bar
     should be ≥ 95%.
7. **T7: Realistic-cardinality load generator.**
   - Goal: storage and rollup numbers that mean something.
   - Done: `loadtest/gen_data.py` can draw IPs, ports and AS pairs from Zipf distributions with
     configurable distinct counts instead of a 20,000-record pool.
   - Measure: distinct src/dst addresses per hour in `flows` match the configured values.
8. **T8: Rollup ratio study.**
   - Goal: choose rollup keys from data.
   - Done: a report with the ratio per tier, and per tier with each candidate dimension removed
     (`tcp_flags`, `ip_tos`, descriptions, speeds), plus bytes per tier, on T7 data and (later) one
     pilot day.
   - Measure: `sum(flow_count)/count()` after `OPTIMIZE FINAL` on a copy; `system.parts`.
9. **T9: Bytes per flow and codecs.**
   - Goal: know the storage cost per retained day.
   - Done: a table of bytes per flow for raw with default codecs vs `CODEC(Delta, ZSTD)` on time
     columns and `ZSTD` levels, on T7 data.
   - Measure: `system.columns` compressed bytes / rows.
10. **T10: Distinct-count sketch tables.**
    - Goal: distinct IPs over any range up to 1 year.
    - Done: MVs `flows_uniq_5m` (TTL 30 d) and `flows_uniq_1h` (TTL 365 d), AggregatingMergeTree with
      `uniqCombined64State(14)(src_addr)` and `(dst_addr)`, keyed by (bucket, exporter_address,
      in_if_index, out_if_index, in_if_boundary). A dashboard panel is labelled "approximate ±1%".
      A test compares against `uniqExact` on raw (|error| < 3% for n > 1,000; this threshold is from
      the measured max 2.42%).
    - Measure: storage per day; error distribution.
11. **T11: Raw address lookup acceleration.**
    - Goal: IP forensics without a full-day scan.
    - Done: an A/B of `bloom_filter(0.01)` skip index vs an address-ordered projection on T7 data,
      with read rows, latency and storage. Adopt one.
    - Measure: `query_log.read_rows`, latency p50/p95, `system.parts` bytes.
12. **T12: Prefix talkers rollup (optional).**
    - Goal: "top /24s" beyond 15 days.
    - Done: a `flows_prefix_1h` prototype with row counts per hour on T7 or pilot data; keep it only if
      the size is acceptable.
    - Measure: rows and bytes per day.
13. **T13: Tiered raw retention.**
    - Goal: raw retention ≥ 45 days at low cost.
    - Done: a storage policy with a `cold` volume in Docker and Helm; `TTL … TO VOLUME 'cold'` on
      `flows_local`; a documented sizing formula from T9.
    - Measure: query latency on cold parts vs hot parts for the Raw flow search dashboard.
14. **T14: Query laning and dashboard cache.**
    - Goal: dashboards stay fast while forensics run.
    - Done: a `forensics` profile (low priority, capped threads) and query cache for rollup panels;
      documented.
    - Measure: panel p95 latency under a concurrent heavy raw query, before and after.
15. **T15 (spike, optional): Offset-aligned dedup tokens.**
    - Goal: decide whether ClickPipes-style tokens are feasible in Redpanda Connect.
    - Done: a yes/no with a prototype, or a reason why not.
    - Measure: T2 duplicate counts with and without tokens.

---

## 12. Open questions and things I could not verify

- **Imply guidance on flow data** (which dimensions to drop, rollup ratios on NetFlow, "10x-100x"
  claims): not verified. Imply blog URLs redirect to marketing and web.archive.org was blocked.
- **Typical rollup ratio for real flow data** under Sanzu's 34-column key: unknown; needs T7/T8 or
  pilot data. The 2.3-2.5x I saw on a tiny synthetic stack is not representative.
- **Distributed + dedup behaviour** is inferred from `DistributedSink.cpp` via notes, not from docs
  or a test. Issue #76405 is unanswered. T5 must test it.
- **Async insert + Distributed + dedup interplay** (Sanzu's actual path today): not tested. Also not
  verified: whether a bad row in one async-insert batch can fail other clients' batches flushed with
  it. The row path disables async insert for this reason; the batch path does not.
- **Whether a retry back-fills an MV target** that missed a block after a crash (#104661): not
  verified. T2 and T3 will show it.
- **Redpanda Connect's ability** to form per-partition, offset-aligned batches and template a
  per-batch URL parameter (needed for T15): not verified.
- **Kentik:**
  - What "30 fps" means for the Fast dataseries is not defined publicly.
  - That "forensic" = Full and "traffic visibility" = Fast in the pricing table is an inference.
  - Whether Kentik unique counts are exact or approximate is not stated.
  - No current (2024-26) performance figures.
- **Druid:**
  - The exact release behind "latest" docs (about 39.0.0, inferred).
  - Server-side cache defaults (docs conflict).
  - Query-from-deep-storage latency (no figures published).
  - Which version introduced `auto` numeric bitmap indexes.
  - The 2014 paper's Concise size claim is internally inconsistent.
- **ClickHouse:**
  - Self-hosted S3-backed MergeTree query latency (only Cloud figures exist).
  - On-disk compressed size of sketch states (I measured serialized, uncompressed size).
  - Whether zero-copy replication was removed in 26.x.
- **The HLL lgK14 RSE discrepancy** in DataSketches docs (0.812% in the table vs 0.65% from the
  formula on HllSketches.html).
- **Bytes per flow:** the ~13 B/flow figure is derived from one Akvorado talk ("half a terabyte" for
  15 days at 30k flows/s), not published as such. Measure Sanzu's own (T9).

---

## Appendix: what I ran

All on 2026-12-08.
- Read-only queries on a running Sanzu Docker stack (ClickHouse 26.8.55.16, another agent's stack,
  read only):
  - `system.settings`, `system.merge_tree_settings`, `system.settings_changes`
  - `system.asynchronous_insert_log` (`GROUP BY database, table, status`)
  - `system.query_log` (insert settings)
  - `getSetting()` as user `sanzu_ingest`
  - `system.parts` sizes and rollup counts
- Throwaway `docker run --rm --entrypoint clickhouse clickhouse/clickhouse-server:26.8.55.16 local`
  (no server, no shared state) for:
  - sketch state sizes: `length(CAST(<fn>State(x) AS String))` for n ∈ {1 … 10^6}
  - merged-sketch error: 40 trials × 720 hourly states × 200,000 distinct `sipHash64(i, trial)`
    values
  - small-set exactness of `uniqCombined64(12)`: 200 trials at n ∈ {100, 400, 700, 1000, 2000}
  - `TTL … GROUP BY` re-rollup on a MergeTree in `clickhouse-local` with `OPTIMIZE FINAL`, including
    the failed attempts to reset a dropped key column via `SET`
- No Docker stacks started, no benchmarks run, nothing written to the repo.
