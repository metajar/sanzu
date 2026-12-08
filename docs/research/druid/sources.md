# Sources for druid-for-sanzu.md

Every source the research read, grouped by notes file. Each entry gives the URL and what it gave.
The per-topic notes, with quotes, are in `druid-notes/01..08-*.md`. Fetch method: WebFetch (a
summarised extract; quotes may be lightly altered), curl (raw text), or a local PDF extraction, as
each notes file says. Date read: 2026-12-08.

## A. Sanzu repository (at commit c8709a4)

- docs/prd-netflow-pipeline.md: goals, retention table S5, delivery model (at-least-once), non-goals.
- docs/schema.md: raw `flows` DDL contract, columns, `sanzu_ingest` profile.
- docs/rollups.md: rollup tables, sampling-rate-as-key, query rules, backfill.
- docs/enrichment.md: ingest-time enrichment processors, sampling rate from inventory, perf.
- docs/benchmarks/load-test-b.md: throughput, per-core cost, ClickHouse ~0.11 cores per 1k flows/s, B2 no-loss/no-dup count.
- CHANGELOG.md: 0.1.0 scope, sizing, known limitations.
- clickhouse/migrations/0001_flows.sql, 0100_flows_1m.sql, 0101_flows_5m.sql, 0102_flows_1h.sql: DDL (engines, keys, TTLs, `rand()` sharding).
- clickhouse/config/server/users.d/sanzu-users.xml: profiles (`distributed_foreground_insert=1`, no async/dedup settings).
- connect/pipeline.yaml: batch insert URL (no `async_insert`), row fallback (`async_insert=0`), retries, DLQ.
- loadtest/gen_data.py: 20,000-record pre-encoded pool (cardinality limitation).
- grafana/dashboards/*.json: table-by-range selection, only `uniqExact` as a distinct function.

## B. My own checks (2026-12-08)

- ClickHouse 26.8.55.16 `system.settings`, `system.merge_tree_settings`, `system.settings_changes`: dedup windows (10,000 blocks / 3,600 s), 26.2 default changes (`async_insert`, `deduplicate_insert`, MV dedup), `use_query_condition_cache` since 25.4, `low_cardinality_max_dictionary_size` 8192, `merge_with_ttl_timeout` 14400, `allow_experimental_kafka_offsets_storage_in_keeper` 0.
- `system.asynchronous_insert_log` / `system.query_log` on a running Sanzu stack: Sanzu batch inserts go through async insert.
- `system.functions`: `uniqThetaUnion/Intersect/Not`, `quantileDD`, `approx_top_k` present.
- clickhouse-local experiments: sketch state sizes, merged-sketch error (40 trials), small-set exactness, TTL GROUP BY re-rollup (see druid-for-sanzu.md appendix).
- Second-pass verification fetches (all VERIFIED unless noted): kb.kentik.com resolution-overview, general-metrics, flow-overview, raw-flow-explorer; kentik.com plans-pricing-international; druid.apache.org querying/filters, ingestion/rollup, querying/lookups, ingestion/kafka-ingestion, querying/caching (partly: "enabled by default" wording); github.com/ClickHouse/ClickHouse/issues/104661 and /76405; clickhouse.com/docs/integrations/clickpipes/kafka/best-practices; clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries; sflow.org/packetSamplingBasics/index.htm.

## Druid storage and why filter/group-by is fast (notes for Sanzu Druid vs ClickHouse report) (01-druid-storage.md)

### Sources read
Fetched OK:
- https://druid.apache.org/docs/latest/design/segments (RAW) - column layout, dictionary/list/bitmap, LZ4/Roaring/Concise, 300-700 MB, 5M rows, segment files.
- https://druid.apache.org/docs/latest/design/storage (SUMM) - segments/chunks/deep storage/dictionary.
- https://druid.apache.org/docs/latest/design/architecture (SUMM) - Historicals/Brokers; no pruning/index detail.
- https://druid.apache.org/docs/latest/operations/segment-optimization (SUMM) - 5M rows, 300-700 MB, rationale.
- https://druid.apache.org/docs/latest/ingestion/partitioning (SUMM) - time chunks, sorting, partition on filtered dim.
- https://druid.apache.org/docs/latest/ingestion/native-batch (SUMM) - partitionsSpec types, pruning, rollup.
- https://druid.apache.org/docs/latest/ingestion/ingestion-spec (RAW) - indexSpec, front coding, longEncoding, granularitySpec, projections.
- https://druid.apache.org/docs/latest/data-management/compaction (SUMM) - compaction semantics.
- https://druid.apache.org/docs/latest/data-management/automatic-compaction (SUMM) - config, MSQ limits.
- https://druid.apache.org/docs/latest/querying/nested-columns (RAW) - auto optimisation, numeric indexes only for nested.
- https://druid.apache.org/docs/latest/querying/multi-value-dimensions (SUMM)
- https://druid.apache.org/docs/latest/querying/filters (RAW) - bitmap indexes only on string/auto columns.
- https://druid.apache.org/docs/latest/querying/query-execution (SUMM) - time pruning; no bitmap detail.
- https://druid.apache.org/docs/latest/querying/groupbyquery (RAW) - memory, spill, dictionaries.
- https://druid.apache.org/docs/latest/querying/topnquery (SUMM) - approximate topN.
- https://druid.apache.org/docs/latest/querying/sql-scalar (RAW) - IPV4_MATCH etc.
- http://static.druid.io/docs/druid.pdf (RAW via pypdf) - 2014 SIGMOD paper.
- https://arxiv.org/pdf/1402.6407 (RAW via pypdf) and https://arxiv.org/abs/1402.6407 (SUMM) - Roaring paper abstract (v10, 2016, Software: Practice and Experience 46(5)).
- https://docs.imply.io/2026.04/druid/querying/enhanced-ip (SUMM) - Imply-only IP types.
- https://api.github.com/repos/apache/druid/releases/latest - latest release tag druid-39.0.0.
- WebSearch results (titles only, pages not opened): github.com/apache/druid/pull/9548, groups.google.com/g/druid-development/c/_kw2jncIlp0, github.com/apache/druid/pull/8197.

Failed / empty:
- https://dl.acm.org/doi/10.1145/2588555.2595631 : HTTP 403.
- https://druid.apache.org/docs/latest/misc/math-expr : HTTP 404 (not at that path).
- https://docs.imply.io/latest/druid/querying/enhanced-ip : empty via curl and WebFetch (JS-rendered); used the /2026.04/ URL instead.
- WebFetch on http://static.druid.io/docs/druid.pdf : ECONNRESET (curl worked).
- GitHub code search (gh search code) : HTTP 401, so Druid source files were not read.
- Not attempted: https://druid.apache.org/docs/latest/data-management/compaction raw HTML; Imply blog posts (search found none).

## Druid rollup and Kafka exactly-once: research notes (02-druid-rollup-exactly-once.md)

### Sources read

- https://druid.apache.org/docs/latest/ingestion/rollup (raw, full) rollup definitions, ratio SQL, tips, method table
- https://druid.apache.org/docs/latest/ingestion/schema-design (WF) count metric, sketches, secondary timestamps
- https://druid.apache.org/docs/latest/ingestion/schema-model (raw) netflow rollup sentence (this is the page that replaces /ingestion/data-model)
- https://druid.apache.org/docs/latest/tutorials/tutorial-rollup (WF) 9 to 5 rows, count metric
- https://druid.apache.org/docs/latest/ingestion/ingestion-spec (WF) granularitySpec fields
- https://druid.apache.org/docs/latest/ingestion/kafka-ingestion (raw+WF) exactly-once line, read_committed
- https://druid.apache.org/docs/latest/ingestion/supervisor (raw+WF) replicas, taskDuration, completionTimeout, rejection periods, reset, boundedStreamConfig
- https://druid.apache.org/docs/latest/ingestion/streaming (WF) "Each indexing service provides real-time data ingestion with exactly-once stream processing guarantee."
- https://druid.apache.org/docs/latest/ingestion/native-batch (raw) forceGuaranteedRollup, appendToExisting, dropExisting
- https://druid.apache.org/docs/latest/data-management/update (WF) overwrite semantics
- https://druid.apache.org/docs/latest/data-management/compaction (raw) compaction/ingestion conflict, rollup
- https://druid.apache.org/docs/latest/ingestion/concurrent-append-replace (raw)
- https://raw.githubusercontent.com/apache/druid/master/server/src/main/java/org/apache/druid/metadata/IndexerSQLMetadataStorageCoordinator.java (raw) CAS commit
- https://raw.githubusercontent.com/apache/druid/master/server/src/main/java/org/apache/druid/indexing/overlord/DataSourceMetadata.java (raw) matches/plus
- https://engineering.salesforce.com/delivering-high-quality-insights-interactively-using-apache-druid-at-salesforce-7a038f0fe3d1/ (WF) ratio 115, 82%, 47%
- https://docs.imply.io/polaris/rollup/ (raw) Imply aggregate table, network flow example, low-cardinality guidance
- https://web.archive.org/web/20221130194213/https://imply.io/blog/if-you-thought-you-had-perfect-rollups-before-you-might-have-been-wrong/ (raw) perfect vs best-effort, bug
- Web searches (summaries only): imply.io/?p=5032 blog snippets

### Failed or not verified

- https://druid.apache.org/docs/latest/ingestion/data-model : HTTP 404 (use schema-model).
- https://imply.io/?p=5032 (the exactly-once blog): served the Imply homepage; direct imply.io/blog/... guesses 404/redirect; Wayback had no snapshot of guessed URL. Article text NOT read; only search snippets.
- GitHub design issue/PR for the Kafka indexing service: not found. I tried PRs #3611 (is IndexTask improvements) and #3552 (histogram), both wrong; no number verified. Not verified.
- Imply netflow/network telemetry schema guides, "Imply network flow analytics", Imply rollup ratio 10x-100x: no pages found by search.
- Druid version behind "latest": not stated on pages; concurrent-append-replace introduction version not stated.
- Default values of lateMessageRejectionPeriod and the exact semantics of replica losing publish beyond source comment: not verified.

## 03 - Sketches (Apache DataSketches, Druid defaults, ClickHouse equivalents) (03-sketches.md)

### Sources read (OK)
- https://datasketches.apache.org/docs/HLL/HllSketches.html (RSE at lgK14, 16X vs Theta)
- https://datasketches.apache.org/docs/HLL/HllMaxSizeAndErrorTable.html (table)
- https://datasketches.apache.org/docs/HLL/HllSketchVsDruidHyperLogLogCollector.html
- https://datasketches.apache.org/docs/DistinctCountMeritComparisons.html, DistinctCountFeaturesMatrix.html
- https://datasketches.apache.org/docs/CPC/CpcSketches.html
- https://datasketches.apache.org/docs/Theta/ThetaSketches.html, ThetaAccuracy.html, ThetaErrorTable.html (partial rows only), ThetaSketchSetOpsAccuracy.html, ThetaSize.html
- https://datasketches.apache.org/docs/Tuple/TupleSketches.html
- https://datasketches.apache.org/docs/KLL/KLLSketch.html, KLL/KLLAccuracyAndSize.html
- https://datasketches.apache.org/docs/QuantilesAll/QuantilesOverview.html
- https://datasketches.apache.org/docs/Frequency/FrequencySketches.html, FrequentItemsOverview.html, FrequentItemsErrorTable.html
- https://datasketches.apache.org/docs/Architecture/SketchFeaturesMatrix.html, KeyFeatures.html, LargeScale.html; Background/SketchOrigins.html (no merge content); SystemIntegrations/ApacheDruidIntegration.html (stub)
- Druid: datasketches-extension, -hll, -theta, -tuple, -kll, -quantiles, querying/sql-aggregations, sql-translation, sql-query-context, topnquery, hll-old, configuration (offset 200000), tutorials/tutorial-sketches-theta
- ClickHouse: uniq, uniqcombined, uniqhll12, uniqthetasketch, uniqexact, topk, quantile, quantiletdigest, quantileddsketch, combinators, aggregatingmergetree

### Failed / not found
- 404: https://datasketches.apache.org/docs/HLL/HLL.html ; /docs/Theta/ThetaSketchFramework.html ; /docs/CPC/CPC.html ; /docs/Tuple/TupleOverview.html (not tried after restructure; new page is TupleSketches.html) ; /docs/HLL/HllErrorTable.html ; /docs/CPC/CpcPerformance.html ; /docs/Theta/ThetaHllComparison.html (docs site was restructured; I used the new equivalents above).
- Not loaded: Theta/ThetaAccuracy full error table rows beyond the 4 cited; Imply blogs (WebSearch returned none; no Imply measured numbers: not verified); ClickHouse uniqTheta set-op functions page; REQ page; "Unions with different k" page.
- WebFetch returns condensed summaries, so quotes may be fragments and the 0.0065 vs 0.812% HLL discrepancy is unresolved.

## Druid retention/tiering and query side (research notes) (04-druid-tiering-query.md)

### Sources read
- https://druid.apache.org/docs/latest/operations/rule-configuration : rules, tiers, replicants
- https://druid.apache.org/docs/latest/querying/query-deep-storage : deep-storage query
- https://druid.apache.org/docs/latest/data-management/automatic-compaction : auto-compaction spec, MSQ limits
- https://druid.apache.org/docs/latest/data-management/compaction : granularity change, dropExisting
- https://druid.apache.org/docs/latest/data-management/delete : kill, unused
- https://druid.apache.org/docs/latest/design/deep-storage ; /design/historical ; /design/coordinator ; /design/broker
- https://druid.apache.org/docs/latest/operations/mixed-workloads : tiers, laning
- https://druid.apache.org/docs/latest/operations/segment-optimization : segment size
- https://druid.apache.org/docs/latest/querying/query-execution ; /querying/caching ; /querying/groupbyquery ; /querying/query-context-reference ; /querying/sql-query-context
- https://druid.apache.org/docs/latest/configuration (3 chunks, offsets 0-269k; scheduler, caches, groupBy)
- https://druid.apache.org/docs/latest/querying/lookups ; /querying/lookups-cached-global ; /querying/joins ; /ingestion/schema-design ; /multi-stage-query/
- https://altinity.com/blog/clickhouse-nails-cost-efficiency-challenge-against-druid-rockset
- https://clickhouse.com/resources/engineering/fastest-olap-databases
- https://github.com/ClickHouse/ClickBench/tree/main/druid (listing only)

### Failed / unhelpful URLs
- https://druid.apache.org/docs/latest/querying/query-context : only a stub pointing to query-context-reference (used that instead).
- https://druid.apache.org/docs/latest/development/extensions-core/kafka-extraction-namespace (with/without trailing slash): empty content.
- https://druid.apache.org/docs/latest/operations/query-laning : 404 (laning is on mixed-workloads).
- https://benchmark.clickhouse.com/ : JS page, no Druid data visible.
- https://imply.io/blog/... (druid-nails..., apache-druid-vs-clickhouse, data-tiering overview, query-from-deep-storage) and imply.io/?p=4900, ?p=17899, ?p=17007: returned current Lumi marketing, not the original posts.
- web.archive.org: blocked by fetch tool.
- https://static.druid.io/docs/druid.pdf : ECONNRESET; googlesource druid.tex fetch errored.

## 05 - ClickHouse equivalents of Druid storage/index/rollup/sketch techniques (Sanzu, CH 26.8 LTS) (05-clickhouse-storage-aggregates.md)

### Sources read (URL - gave)
- https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes - sparse index, granules, order guidance
- https://clickhouse.com/docs/best-practices/choosing-a-primary-key - key guidance
- https://clickhouse.com/docs/optimize/skipping-indexes - index types, overhead
- https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree (and #table_engine-mergetree-ttl) - index defs, TTL
- https://clickhouse.com/docs/engines/table-engines/mergetree-family/textindexes - text index GA 26.2
- https://clickhouse.com/docs/sql-reference/statements/alter/projection ; https://clickhouse.com/docs/data-modeling/projections - projections
- https://clickhouse.com/docs/sql-reference/data-types/lowcardinality
- https://clickhouse.com/docs/data-compression/compression-in-clickhouse ; https://clickhouse.com/docs/reference/statements/create/table/codec ; https://clickhouse.com/docs/sql-reference/statements/create/table
- aggregatingmergetree, combinators, incremental-materialized-view, aggregatefunction, simpleaggregatefunction, summingmergetree pages (URLs above)
- aggregate-functions/reference: uniqcombined, uniq, uniqhll12, uniqthetasketch, uniqexact, topk, topkweighted, quantiletdigest, quantileddsketch, quantileexact, quantile
- https://clickhouse.com/docs/guides/developer/ttl
- https://clickhouse.com/docs/sql-reference/dictionaries ; .../statements/create/dictionary/layouts ; .../layouts/ip-trie ; .../lifetime
- https://clickhouse.com/docs/sql-reference/functions/ip-address-functions
- https://clickhouse.com/docs/operations/query-cache ; https://clickhouse.com/docs/operations/query-condition-cache ; https://clickhouse.com/docs/operations/workload-scheduling
- https://clickhouse.com/docs/deployment-guides/parallel-replicas
- https://clickhouse.com/docs/sql-reference/statements/update ; .../statements/delete
- https://clickhouse.com/docs/whats-new/changelog (first 200000 chars only)

### Failed / empty URLs
- 404: https://clickhouse.com/docs/sql-reference/dictionaries/layouts/ip-trie ; https://clickhouse.com/docs/sql-reference/dictionaries/layouts ; https://clickhouse.com/docs/sql-reference/dictionaries/lifetime ; https://clickhouse.com/docs/operations/settings/session-settings ; https://clickhouse.com/docs/whats-new/changelog/2026
- Page loaded but no setting entries (index only): https://clickhouse.com/docs/operations/settings/merge-tree-settings ; https://clickhouse.com/docs/reference/settings/merge-tree-settings ; https://clickhouse.com/docs/operations/settings/settings ; https://clickhouse.com/docs/reference/settings/session-settings
- Not found where expected: Column Compression Codecs section on create/table page (it links to reference/statements/create/table/codec, which worked).
- Not verified at all: ttl_only_drop_parts, materialize_ttl_after_modify details, optimize_aggregation_in_order, max_bytes_before_external_group_by, max_threads, 26.8 release notes, projection-index status, ReplicatedMergeTree-projection behaviour. Suggest checking `system.merge_tree_settings` / `system.settings` on a 26.8 instance.

## 06 - ClickHouse insert semantics, exactly-once options, storage tiering (Sanzu on ClickHouse 26.8 LTS) (06-clickhouse-ingest-tiering.md)

### Sources read (what each gave)
- https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries (.md, full) - block_id, deduplicate_insert, MV, async, windows, token, 26.2 defaults.
- https://clickhouse.com/docs/reference/settings/merge-tree-settings/replicated-deduplication-window (.md) - defaults 10000 / 3600.
- https://clickhouse.com/docs/reference/settings/merge-tree-settings/other (.md) - non_replicated_deduplication_window default 0, ttl_only_drop_parts reference.
- https://clickhouse.com/docs/reference/settings/session-settings/deduplicate-insert , /insert , /async-insert , /other , /distributed (.md) - settings text, defaults.
- https://clickhouse.com/docs/optimize/asynchronous-inserts (.md) - wait_for_async_insert, async dedup.
- https://clickhouse.com/docs/whats-new/changelog (2026 full), /2025, /2024 - 26.2 default change (#95970), unified hash 26.6/26.7, Kafka Keeper fixes, zero-copy, 26.8 LTS date.
- https://clickhouse.com/docs/engines/table-engines/special/distributed (.md) - sharding, internal_replication, background vs foreground, no dedup text.
- https://github.com/ClickHouse/ClickHouse/blob/master/src/Storages/Distributed/DistributedSink.cpp (raw) - splitBlock/selector, settings forwarded.
- https://github.com/ClickHouse/ClickHouse/issues/76405 and /104661 (GitHub API) - open question about Distributed dedup; MV crash non-atomicity.
- https://kb.altinity.com/altinity-kb-schema-design/insert_deduplication/ - old behaviour, token since 22.2.
- https://kb.altinity.com/altinity-kb-queries-and-syntax/ttl/ttl-group-by-examples/ ; https://kb.altinity.com/altinity-kb-schema-design/materialized-views/ ; (AggregatingMergeTree KB page fetched but not quoted).
- https://clickhouse.com/docs/engines/table-engines/integrations/kafka (.md) - Keeper-offset engine experimental; durability section.
- https://clickhouse.com/docs/reference/settings/beta-and-experimental-features (.md) - allow_kafka_offsets_storage_in_keeper under Experimental.
- https://github.com/ClickHouse/clickhouse-kafka-connect/blob/main/docs/DESIGN.md (raw, full) - exactly-once state machine.
- https://clickhouse.com/docs/integrations/clickpipes/kafka/best-practices (.md) - token format, window limits.
- https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree (.md) - eventual dedup, FINAL.
- https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree (.md) - volumes, move_factor, TTL.
- https://clickhouse.com/docs/guides/separation-storage-compute (.md) ; https://clickhouse.com/docs/operations/storing-data (.md) - S3 disk, cache, zero-copy warning.
- https://clickhouse.com/docs/cloud/clickhouse-private/explanation/clickhouse-filesystem-cache ; https://clickhouse.com/blog/building-a-distributed-cache-for-s3 - latency/throughput table.
- https://clickhouse.com/docs/operations/backup , /operations/backup/s3_endpoint (.md) - BACKUP syntax.
- https://clickhouse.com/docs/resources/support-center/knowledge-base/materialized-views/aggregate-multiple-time-buckets-with-one-materialized-view (.md) - single-MV multi-bucket.
- https://github.com/akvorado/akvorado (docs 50-configuration, 80-design, 13-operating, 14-scaling; testdata state 013) - flow rollups design.
- Cloudflare blogs: http-analytics-for-6m..., explaining-cloudflares-abr-analytics, how-cloudflare-analyzes-1m-dns-queries-per-second, log-analytics-using-clickhouse, clickhouse-capacity-estimation-framework.

### Failed / unverified URLs and gaps
- https://clickhouse.com/docs/operations/settings/settings and /merge-tree-settings (non-.md) pages return only an index stub via WebFetch; the .md versions are stubs too. Used the per-setting pages under /docs/reference/settings/... instead.
- https://clickhouse.com/docs/operations/settings/session-settings.md : 404.
- Several WebFetch summaries truncated quotes ("under the 125-character limit"); I replaced them with raw .md pages read via curl.
- https://clickhouse.com/docs/resources/support-center/knowledge-base/monitoring-debugging/check-insert-deduplication: WebFetch returned no Distributed content.
- https://api.github.com code search requires auth (401), so the Akvorado schema was taken from a testdata state file, not from the migrations source; may not match current main.
- Not verified: exact 24.x/25.x versions that introduced `deduplicate_blocks_in_dependent_materialized_views` / `update_insert_deduplication_token_in_dependent_materialized_views`; history of default window values; whether zero-copy replication has been removed in 26.x; whether a retry back-fills an MV target missing a block when the source block is duplicate; behaviour of `insert_deduplication_token` with multi-block inserts through Distributed; quantitative FINAL cost; AWS S3 Express blog (only search snippet); Cloudflare flow-pipeline repo contents; Cloudflare Magic Transit analytics post; Altinity KB article specifically comparing SummingMergeTree and AggregatingMergeTree (none found).

## 07 - Kentik public facts (KDE, Full/Fast, sampling, retention) (07-kentik.md)

### Sources read
- https://kb.kentik.com/docs/resolution-overview.md and https://kb.kentik.com/Ab04.htm : Full/Fast table, selection rules.
- https://kb.kentik.com/Eb01.htm : KDE overview, slices, shards, SQL deprecation.
- https://kb.kentik.com/docs/flow-overview.md , https://kb.kentik.com/docs/estimating-flow-rate.md : downsampling, FPS.
- https://www.kentik.com/blog/inside-the-kentik-data-engine-part-1/ and -part-2/ : benchmarks.
- https://www.kentik.com/blog/three-little-netflow-databases-in-a-big-bad-world/ ; https://www.kentik.com/blog/accuracy-in-low-volume-netflow-sampling/
- https://info.kentik.com/rs/869-PAD-887/images/Kentik-KDE-whitepaper-Jul2015.pdf : architecture, alternatives (extracted by local script).
- https://www.slideshare.net/slideshow/kentik-detect-engine-network-field-day-2017/72516794 : NFD16 slides.
- https://techfieldday.com/video/kentik-data-engine-with-avi-freedman/
- https://kb.kentik.com/docs/raw-flow-explorer.md , raw-flow.md, licenses.md, kde-tables.md, custom-dimensions.md, flow-tags.md, data-enrichment.md, data-explorer.md, query-settings-overview.md, general-metrics, query-api.md, Ec04.htm, apis-overview.md, kentik-proxy-agent.md, sunsetting-kproxy.md, using-kentik-firehose.md, llms.txt (index)
- https://kentik.com/product/plans-pricing-international : 120/45-day rows.
- https://status.kentik.eu/incidents/ch873ykmd1b4

### Failed / partial
- https://www.kentik.com/pdfs/KentikProductsServicesOverview.pdf : compressed fonts, text not extractable; "45/120 days" statement NOT verified from source.
- https://kb.kentik.com/docs/raw-flow.md : no retention info.
- https://kb.kentik.com/docs/metrics-dimensions.md , data-enrichment.md : index-level only.
- Not fetched (time): vimeo/techfieldday Ian Pye talk transcript, NFD12/14 videos, kb data-retention-specific page (none found; llms.txt has no "retention" match), podcasts, StackShare, Reddit/forums.

## 08 - Flow-analytics cardinality and rollup practice (08-flow-cardinality.md)

### Sources read (URL, what it gave)
- https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/80-design.md - consolidated tables
- .../81-internals.md - schema authoring notes (MainOnly)
- .../50-configuration.md - resolutions, TTLs, main-table-only, materialize, indexes, dictionaries, rate-limit
- .../13-operating.md, .../14-scaling.md, .../01-explore.md - ops/space queries, sampling caveat, top-N/Other
- https://raw.githubusercontent.com/akvorado/akvorado/main/common/schema/definition.go, clickhouse.go, orchestrator/clickhouse/migrations_helpers.go - column flags, sorting key, SummingMergeTree (facts only)
- https://vincent.bernat.ch/en/blog/2022-clickhouse-meetup-akvorado, https://vincent.bernat.ch/en/blog/2022-akvorado-flow-collector - sizing, rationale
- https://sflow.org/packetSamplingBasics/index.htm plus equation images - sampling error
- https://druid.apache.org/druid-powered, https://druid.apache.org/docs/latest/ingestion/rollup/
- https://imply.io/case-studies/netflix-delivers-real-time-observability-for-playback-quality/
- https://blog.cloudflare.com/building-network-analytics-v2/, https://blog.cloudflare.com/explaining-cloudflares-abr-analytics/
- https://raw.githubusercontent.com/netsampler/goflow2/main/compose/kcg/clickhouse/create.sh and README.md
- https://community.ipinfo.io/t/monitor-network-traffic-with-clickhouse-goflow2-and-ipinfo/6675
- https://docs.elastiflow.com/additional-resources-reference-articles/faq/storage_optimization
- https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/topk
- https://arxiv.org/html/2504.20729v1
- Search-only (not opened): Space-Saving and Count-Min paper pages.

### Failed / unusable URLs
- https://raw.githubusercontent.com/akvorado/akvorado/main/doc/05-design.md - 404 (docs path is console/data/docs/)
- https://netflixtechblog.medium.com/... and https://netflixtechblog.com/how-netflix-uses-druid-... - 403 (a curl retry was blocked by the permission classifier; not pursued)
- https://imply.io/blog/an-end-to-end-streaming-analytics-stack-for-network-telemetry-data/, .../kappa-architecture-at-ntt/, .../who-is-knocking/ - loaded but contained no article text
- https://web.archive.org/* - blocked in this environment
- https://www.sflow.org/... (www host) - TLS cert mismatch; the non-www host works
- https://mailman.nanog.org/pipermail/nanog/2023-March/221837.html - 301 to lists.nanog.org, not followed
- https://www.ntop.org/guides/ntopng/self_monitoring/clickhouse_monitor.html - 404; ntop flow_dump and ?p=9316, ?p=45002 had no bytes-per-flow text
- Not attempted/found: pmacct+ClickHouse, ElastiFlow "flow record size" page, Netflix Sonar/VPC flow log post, Verizon/Cisco Druid talks.

