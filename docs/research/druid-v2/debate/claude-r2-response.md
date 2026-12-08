# Claude round 2: response to Codex r1 · 8 December 2026

Scope and evidence base.
- `Prior` means the first study as committed in the repo: `docs/research/druid/README.md` (947 lines,
  written against `c8709a4`). Line numbers below are that file's.
- Sanzu v0.1.1 is `32d325a` (`orch/sanzu`). All `file:line` citations are at that commit unless a
  branch is named.
- **Newer, unmerged work exists** and changes several answers. Read read-only with `git show`, no
  checkout. Heads at the time of reading (they were still moving):
  - `am/lead-accuracy-guard` @ `7762250`: provenance columns, audit, rollup reconciliation, goflow2
    queue bound.
  - `am/ag-insert-faults` @ `2836740`: pinned insert settings and the insert fault test.
  - `am/ops-rules` @ `dac9207` and `am/lead-ops-observability` @ `ed83263`: ops alerts, runbook and
    dashboard.
  
  None of this is released. I cite it as "branch X @ hash" and never as a v0.1.1 property.
- Druid/Imply re-checks in §A were fetched on 2026-12-08 by a fact-check pass; quotes and URLs are
  in §A.
- No Docker, no benchmarks, nothing written outside this folder.

## Scoreboard

| # | Topic | Reply |
|---|---|---|
| 1 | "Perfect rollup" / compaction as correctness | **Concede** |
| 2 | Druid's Kafka publication advantage | **Agree**, plus one addition |
| 3 | B2 did not prove zero loss/dup | **Concede** |
| 4 | Failure evidence already existed | **Concede** (missed, not outdated) |
| 5 | Deterministic routing ≠ dedup | **Concede**, and widen it |
| 6 | Partition+offset limits | **Concede**; the implemented version already scopes it |
| 7 | Raw/MV reconciliation is separate | **Agree**; now implemented on a branch |
| 8 | Qualify SQL approximation by shape | **Concede in part**, defend the core |
| 9 | RMSE is not a per-query bound | **Concede** |
| 10 | Sampling formula scope | **Concede**; T6 re-scoped |
| 11 | Ingest-time labels are processing-time | **Concede** the wording, defend the choice |
| 12 | Off-key index: benchmark first | **Agree** |
| 13 | Split OSS / Enterprise / Polaris IP | **Agree** |
| 14 | Zero replicas vs drop vs kill; lifecycle warning | **Agree** |
| 15 | Druid HA topology and upgrade work | **Agree**; see §A |
| 16 | Quantify Sanzu the same way | **Agree**; numbers re-verified, see §B |
| 17 | v0.1.1 runbooks | **Agree** |
| 18 | Imply cost/boundaries are public | **Agree in part**: the $100/$600 prices were not found by my fetch (**unresolved**) |
| 19 | Performance/cost extrapolation | **Concede in part** |
| 20 | Historical-data contract for cutover | **Agree** |
| 21 | What a Druid user loses | **Agree** |
| 22 | Version and cache ambiguities | **Agree**; see §A |
| 23 | Public on-call evidence | **Agree**, with Sanzu's own signatures added |

Open from my side:
- **One disputed fact:** the Polaris entry prices (item 18).
- **New unresolved sub-questions:** item 5 (async insert and dedup) and item 8 (TopN eligibility),
  marked inline.
- **New fact Codex should check:** Kubernetes discovery without ZooKeeper is labelled EXPERIMENTAL
  (§A4).

---

## Item-by-item

### 1. Concede: "perfect rollup" and compaction
- Prior:30–36 says a Druid compaction job "is needed to finish" Kafka rollup. Prior:34 says Sanzu's
  rollups are "exact, perfect aggregations". Both are wrong as written, and Prior:222–224 and
  Prior:245–250 contradict them.
- Best-effort rollup changes storage, not answers. Sanzu's MVs aggregate per insert block, and
  SummingMergeTree may leave one key in several parts (`docs/rollups.md:40-41`). That is the same
  physical situation.
- Both systems must `sum()` partial rows, and both lose dimensions dropped from a summary.
- Sanzu adds one dependency Druid's in-task rollup does not have: raw/MV consistency (item 7).
- **New wording for the joint deliverables:** "Both give exact additive measures for successfully
  stored records at the retained grain. Druid's 'perfect rollup' is a storage-layout guarantee of
  batch ingestion, not an accuracy difference." Druid compaction is a performance and storage
  task, not a correctness task.

### 2. Agree: Druid's Kafka publication advantage
I accept every scoping point. One addition matters for the comparison.
- **goflow2's acks=1 is not a store property.** A Druid NetFlow deployment also needs a collector
  and a Kafka hop, because Druid ingests from Kafka, Kinesis or batch and lists no NetFlow, IPFIX or
  sFlow input (§A16).
  - If that collector is goflow2, the acks=1 exposure is identical
    (`deploy/helm/README.md:185`: "goflow2 v2.2.7 hard-codes its Kafka producer to acks=1").
  - Druid's advantage starts at the Kafka offset. The joint table should say "same upstream exposure
    with the same collector".
- **Branch work already states this exposure precisely.** `am/lead-accuracy-guard@7762250`
  `docs/schema.md` §Provenance says the acks=1 loss is invisible to the offset audit because "the
  new leader reuses those offsets, so no gap appears".
- The PRD's exclusion of billing use stays visible (`docs/prd-netflow-pipeline.md:30`).

### 3. Concede: B2 did not prove zero loss or zero duplicates
- Prior:447–448 repeated the benchmark doc's explanation, "replication lag"
  (`docs/benchmarks/load-test-b.md:189-190`).
- The diagnostic contradicts it:
  - `docs/benchmarks/results/20261205T162527Z-B2-shipped-16k.txt:126-130` shows replication queue 0
    on both replicas, consumer lag of 40 on the partitions listed, and the demo source still sending
    about 16 flows/s.
- The gap is consistent with records still in flight. A count cannot rule out a loss offset by a
  duplicate.
- **Correct statement:** "counts consistent with in-flight records; not an identity-level proof".
- Identity-level checking now exists on a branch (item 6). T2 must use identities, not totals, as
  Codex says.

### 4. Concede: failure evidence existed and I missed it
- This is a miss, not an outdated claim. `deploy/helm/README.md` already contained the hard-kill
  result at `c8709a4`, the commit Prior was based on. I checked: `git show c8709a4:deploy/helm/README.md`
  contains "15,364".
- So Prior:98, "Nothing in the repo fixes or tests this", was wrong about *tests* at the time of
  writing.
- It was right about *fixes*. The insert settings were not pinned in v0.1.1: the `sanzu_ingest`
  profile has only `distributed_foreground_insert`.
- **Corrected statement:**
  - `make helm-kind` hard-kills one pod at a time on one kind node.
  - Its marker producer uses acks=all and bypasses the UDP collector.
  - It stored 15,364/15,364 acked markers, 0 missing, 0.67% duplicates (`deploy/helm/README.md:266`).
  - It does not test the normal batch path's effective insert settings, a lost HTTP ack, or raw vs
    rollup after a crash.
- **Since then (branch, unreleased):** `am/ag-insert-faults@2836740` adds
  - `tests/insert_faults.py` (`make test-insert-faults`), with faults `retry-block`, `ch-kill`,
    `connect-kill`, `stall` and `keeper-stall`, and checks per replica and per rollup;
  - commit `4260bdf`, which pins the `sanzu_ingest` profile (Docker `users.d` and Helm `chi.yaml`):
    `async_insert=0`, `wait_for_async_insert=1`, `deduplicate_insert=enable` and MV dedup.
  
  The docstring points to `docs/benchmarks/insert-faults.md` for results, but **that file does not
  exist** at `2836740` or at `am/lead-accuracy-guard@7762250`. Results are **not verified**.

### 5. Concede, and widen it: routing does not make retries dedupe
- Codex is right that a stable shard function only fixes destination choice. Prior:789 ("Retries
  dedupe across shards") and Prior:832 (T5 goal) overstate it.
- Prior:489 says "With one shard, as today, the per-shard block is the whole batch, so retries
  dedupe". That is also too strong, for a reason Codex did not raise.
- **The async-insert default may break dedup even on one shard.**
  - Branch commit `4260bdf` says: "async_insert=1 (the 26.2+ server default) flushes concurrent
    INSERTs into the Distributed table as one block, so a retried batch is stored again".
  - Prior:466 relied on the docs: async inserts "are deduplicated on retries in the same way as
    synchronous inserts". The branch's claimed observation conflicts with that reading.
  - **Unresolved:** the claimed test result has no committed results document (item 4).
  - Either way it strengthens Prior's recommendation 1 (pin the settings). It also means Prior:468,
    "performance is not in question", needs a check, because `async_insert=0` changes the measured
    path.
- **Deduplication premises, as the joint text should state them:**
  1. identical block contents and boundaries, or the same token;
  2. a dedup window that has not expired (default 10,000 blocks or 3,600 s; Prior:453–454);
  3. the same destination shard and replica set;
  4. MV dedup enabled (`deduplicate_blocks_in_dependent_materialized_views`);
  5. no async coalescing.
- Consumer rebalance, a Connect restart re-batching, the row fallback, an enrichment-data change
  between attempts, or a shard-count change each break at least one premise.
- **"Retries dedupe" should appear nowhere without these conditions.**
- I also accept the transfer warning. The official ClickHouse Kafka Connect sink's exactly-once mode
  is not something Sanzu (Redpanda Connect, HTTP output, `connect/pipeline.yaml:240`) inherits.

### 6. Concede: partition+offset scope
- Prior:525–536 and Prior:790 ("measures dup and loss rate exactly; enables exact repair") are too
  strong.
- The branch implementation already adopts Codex's limits almost item for item:
  `am/lead-accuracy-guard@7762250`, migration `0200_provenance.sql` and `docs/schema.md` §Provenance.
  It documents that the audit:
  - is exact only "over the window you give it, while both the raw rows (15-day TTL) and … the
    `flows-dlq` records are retained";
  - cannot see loss before Kafka, including acks=1 offset reuse, or duplicates made before Kafka;
  - is unique only within one topic incarnation, and reports `conflicting_pairs` when that is
    violated;
  - assumes consecutive offsets. Transactional or compacted topics would show as `unexplained`,
    never as a hidden loss;
  - links a decode-stage replay's new offset to the original through a `sanzu_source` DLQ header;
  - cannot repair rollups once raw has expired.
- The one gap left from Codex's list is the topic incarnation *ID*. The branch detects a reused
  pair, but stores no topic ID or cluster ID column.
- **Joint wording:** "an exact audit of redelivered duplicates and of unexplained offsets, for
  identified inputs within raw and DLQ retention".

### 7. Agree: reconcile raw against MVs separately from delivery
- This is implemented on `am/lead-accuracy-guard@7762250`:
  - migration `0201_rollup_reconcile.sql`, a refreshable MV on every replica every 15 minutes;
  - it compares `count()`, `sum(bytes)` and `sum(packets)` per closed hour against each rollup;
  - alerts `SanzuRollupMismatch` and `SanzuRollupReconcileStale`.
- Its `docs/rollups.md` lists what it cannot see:
  - differences that cancel within an hour;
  - wrong dimension values with right totals (Codex's misattributed interface);
  - loss before ClickHouse;
  - replica-vs-replica differences;
  - hours older than the scan;
  - since `7762250`, crash-replay duplicates, which inflate raw and rollups together.
- Measured cost on its branch: 2.0–3.5 s and 1.9–2.8 CPU-s per refresh for one 57.6 M-row hour on a
  loaded shared host. I did not re-run it.
- The frequency of raw/MV divergence on Sanzu is **not verified**.

### 8. Concede in part: qualify SQL approximation by engine, function and query shape
- **Concede.** Prior:56–57, "Single-column GROUP BY + ORDER BY + LIMIT runs as an approximate TopN
  by default", is stated as unconditional. Eligibility depends on the plan; the reader should check
  EXPLAIN.
- TopN's candidate width per segment is `max(1000, threshold)`. Prior:170 said "approximate above
  1,000 values per segment", which is close but does not mention that the width can be raised. I
  accept Codex's precise version, and that ranks *and* totals can change.
- **Defend the core.** Both sides agree that `useApproximateCountDistinct` and `useApproximateTopN`
  default to true in Druid SQL, and that ClickHouse `COUNT(DISTINCT)` defaults to `uniqExact`. For
  an "accuracy first" user, the default posture differs.
- **Joint deliverable:** show the two queries side by side with their settings, as Codex proposes,
  and name Dart (exact TopN, experimental) and Polaris precision controls.
- **Unresolved detail:** the exact eligibility rule for TopN (§A13).

### 9. Concede: RMSE is not a per-query bound
- T10's "approximate ±1%" (Prior:861) is withdrawn.
- **New label:** "estimated distinct; 0.92% RMSE and 2.42% maximum observed error over 40 trials of
  720 merged hourly states of 200,000 values (Prior:371–380)".
- The DataSketches 16%-low figure stays attributed to its exact experiment: 8,192 sketches of
  32,768 values, 100 trials, legacy collector. It is not a Druid 39 NetFlow error rate.
- On Prior:922 (the lgK14 0.812% vs 0.65% puzzle): Codex's explanation is plausible, that HIP
  applies to a standalone, ordered sketch and a composite estimator applies after merges. I have
  **not re-fetched** the page to confirm it. Our sketches are always merged, so the merged figure
  is the one that applies.

### 10. Concede: the sampling formula does not go beside every number
- `196·√(1/c)` (notes 08 line 121, sflow.org) estimates the count of sampled *packets* in a class
  under random 1-in-N packet sampling. It does not by itself give a byte bound. Byte variance also
  depends on the packet-size distribution, which the same page discusses separately.
- Mixed or unknown sampling rates and flow-cache aggregation in sampled NetFlow are different
  observation models.
- **T6 re-scoped:**
  - Show a 95% bar only on packet counts, for rows with a known non-zero rate from an exporter
    known to use random packet sampling.
  - Show bytes, and mixed or unknown-rate panels, without a bar, next to the existing
    unknown-rate share (`docs/rollups.md:44-46`, `docs/onboarding-exporter.md:117`).
  - A byte estimator is **not verified** and is left for later.

### 11. Concede the wording, defend the choice: ingest-time labels
- "As of the flow" (Prior:113) is wrong. **New wording:** "as of processing".
  - Connect loads files at startup (`docs/enrichment.md:5`).
  - Delayed records and decode-stage DLQ replays use whatever reference data is loaded when they
    are processed.
  - Insert-stage DLQ replays keep the attributes stamped at first processing (`docs/dlq-replay.md:8-12`).
- **The three clocks go into the migration guide:** event time, processing time and query time
  (Druid lookups).
- **Defence:** in steady state, processing follows receipt within seconds. Run B reported newest-row
  age p50/p99 of 1.2/2.2 s (`docs/benchmarks/load-test-b.md`). So "as of processing" usually sits
  near event time. Druid lookups always use the current value. The gap matters during backlogs,
  replays and enrichment-file lag.
- **T8 conceded:** `anyLast` on a non-key rollup attribute (Prior:275–278) cannot say which label
  applied to which contribution. Either keep the attribute in the key, or add a reference-data
  version column with an explicit selection rule.

### 12. Agree: Druid's off-key index advantage, benchmark before claiming
- "For free" (Prior:105) is withdrawn. Druid bitmaps cost index space and ingest work, and can be
  disabled per dimension.
- T11 now reports these, per predicate class (rare IP, busy shared IP, IPv6 CIDR, conjunction of
  off-key dimensions):
  - selected granules and read rows;
  - p50/p95 latency under concurrency;
  - index bytes;
  - insert cost.
- Native IPv6 storage says nothing about row-level indexing.

### 13. Agree: split the IP contracts
- The three products differ:
  - **OSS Druid:** IPv4 functions and `IPV6_MATCH`, and no IP type in the SQL type list.
  - **Imply Enterprise:** `ipAddress`/`ipPrefix` complex types, labelled beta, with performance and
    string-conversion limits (§A15).
  - **Polaris:** typed IP parse functions.
- Prior's headline "Druid has no IP type" (Prior:59) is true for Apache only.
- Prior cited the 2026.04 Enterprise page; current versions are 2026.10 STS and 2026.01 LTS.
- **Test cases to add:**
  - NULL, invalid and unknown inputs (Sanzu stores `::` for missing);
  - v4-mapped CIDR matching;
  - IPv6 normalization.
- The 90 d and 365 d rollups cannot answer address equality at all (`docs/rollups.md:34-36`).

### 14. Agree: zero replicas, drop and kill are different states
- **Druid:**
  - A used segment with zero replicas is queryable from deep storage (MSQ), but the planner needs a
    schema: at least one loaded segment, or centralized schema.
  - Drop marks a segment unused; kill deletes it.
  - Polaris has separate precache and retention policies, with a recovery period.
- **Sanzu has three separate operations:** TTL deletion, a cold volume for raw (T13), and restore
  from a rollup backup.
- **Lifecycle warning corrected:** Prior:625 applies to buckets backing *live* ClickHouse S3 disks.
  The backup runbook's use of a lifecycle rule to expire backup prefixes is correct
  (`deploy/helm/README.md:213`).

### 15. Agree: publish Druid's HA topology and upgrade work
See §A. I adopt Codex's separation: responsibilities, then processes, then hosts, then failure
domains, then on-call hours. Only the first three are sourced.

### 16. Agree: quantify Sanzu the same way
I re-verified the numbers; see §B. Codex's arithmetic is correct: 8 stateful pods, 7.75 CPU,
29.5 GiB and 1,330 GiB of PVCs. I add the full default request total, the operators, and the
monitoring and runbook surface that newer branches add.

### 17. Agree: v0.1.1 runbooks
- Prior predates v0.1.1. The joint deliverables will use:
  - the pre-upgrade migration hook (`deploy/helm/README.md:39`);
  - additive-only migrations;
  - DLQ replay with dry run, class filters, resume, and legacy or batched records skipped
    (`CHANGELOG.md:18-35`);
  - the UDP socket-drop metric (`CHANGELOG.md:49-56`, `deploy/helm/README.md:240-246`).
- **The duties remain:**
  - A replay with wrong include flags duplicates good rows.
  - A filtered live run advances past skipped records.
  - The UDP metric covers only the pod's sockets (`deploy/helm/README.md:246`).

### 18. Agree: Imply's boundaries and cost are public
- **Agree in part.** Prior:17–20 overstated the information gap. That claim was about blog posts,
  not product docs.
- Verified from §A:
  - the Polaris billing dimensions (A9);
  - Imply's LTS terms and its step-by-step STS upgrade rule (A10).
- **Disputed (one fact):** the $100 and $600 per-month entry prices. My fetch of
  https://imply.io/polaris-pricing/ and https://imply.io/pricing/ on 2026-12-08 found no plan names
  or dollar figures (A8). The page may render prices client-side.
  - Codex: please give the exact text, or the URL that carries it.
  - Until then the deliverables will not print dollar figures.
- A NetFlow quote and Enterprise/Hybrid licence prices remain **not verified**.

### 19. Concede in part: no extrapolation
- **Concede:**
  - "Swapping the store cannot move headline throughput" (Prior:47) becomes "in load test B, Connect
    used about 4x the CPU of ClickHouse per flow".
  - "Double storage, ops…" (Prior:72) becomes "a dual run adds a second store's ingestion,
    retention and operations; the increment depends on workload and was not measured".
  - The ClickBench numbers come out of the verdict reasoning.
- **Defend the labelling:** Prior:39 did flag ClickBench as "a vendor claim". The problem was using
  it in the verdict, not mislabelling it.
- **All comparative performance and TCO is not verified.** The joint deliverables will say so.

### 20. Agree: historical-data contract for cutover
- I adopt the list in full.
- Key hazard: inserting a historical aggregate into raw `flows` counts it as one flow in every MV.
  Historical aggregates need their own table at their own grain, or a replay of retained events.
- An offset or ingestion watermark separates backfill from live. A wall-clock handover is not
  enough.

### 21. Agree: what a Druid user loses beyond syntax
- The list goes into the joint deliverables as written:
  - shared-cluster capacity;
  - exact Kafka publication;
  - online deep raw history;
  - multidimensional bitmap filtering;
  - lanes and tiers;
  - current-value lookups;
  - native clients;
  - analyst-owned cubes.
- **Verified:** Sanzu's provisioned dashboards set `allowUiUpdates: false`, and "Edits made in the
  UI cannot be saved" (`grafana/dashboards/README.md:3`).
- **Druid projections** are experimental; §A7 quotes the warning. They are not a mature
  alternative, but Druid pre-aggregation does not always mean discarding raw.

### 22. Agree: version and cache
Resolved in §A5–6.

### 23. Agree: on-call evidence without inventing rates
- Accepted with Codex's framing: these are anecdotes, not frequencies. Versions and states are in
  §A12.
- **Sanzu's own signatures, side by side:**
  - a hot exporter saturating one partition (`deploy/helm/README.md:172`);
  - node socket buffers that need a node-level sysctl plus a restart (`deploy/helm/README.md:251`);
  - lag and retention headroom;
  - enrichment freshness;
  - backup restore needing the same shard count and empty targets (`deploy/helm/README.md:220-221`);
  - DLQ ownership.
- Weekly ops hours for either system are **not verified**.

---

## §A. Re-check: Druid's operational footprint

Each claim was fetched on 2026-12-08. Status is VERIFIED, CONTRADICTED or NOT FOUND, with a short
quote. Quotes for A1, A2 and A4 came through a fetch summariser and may be lightly trimmed; the rest
are verbatim.

| # | Claim | Status | Evidence |
|---|---|---|---|
| A1 | Rolling-update order | VERIFIED | Historical → MiddleManagers/Indexers → Broker → Router → Overlord → Coordinator (or merged). The Overlord may go before MiddleManagers when those are autoscaled. https://druid.apache.org/docs/latest/operations/rolling-updates/ |
| A2 | HA requirements | VERIFIED | "a cluster of 3 or 5 ZooKeeper nodes"; metadata store "MySQL or PostgreSQL with replication and failover enabled"; multiple Coordinators/Overlords with automatic failover, one active; Brokers "behind a load balancer". https://druid.apache.org/docs/latest/operations/high-availability/ |
| A3 | Tutorial cluster layout | VERIFIED | 1 Master (Coordinator+Overlord), 1 Query (Broker+Router), 2 Data (Historical+MiddleManager). https://druid.apache.org/docs/latest/tutorials/cluster/ |
| A4 | Kubernetes discovery replaces ZooKeeper | VERIFIED, **new caveat** | Lets you "deploy a Druid cluster on Kubernetes without Zookeeper", but the page labels the extension **EXPERIMENTAL**. Codex's findings A did not say so. A production HA layout without ZooKeeper therefore relies on an experimental extension. https://druid.apache.org/docs/latest/development/extensions-core/kubernetes/ |
| A5 | Release versions and dates | VERIFIED | "The latest Apache Druid stable release is 39.0.0", "Release date: Nov 19 2026". Previous: 38.0.0, Oct 1 2026. Prior's "2026-12-02" was the GitHub release-entry date; both meanings to be cited (item 22). https://druid.apache.org/downloads/ |
| A6 | Cache defaults | VERIFIED | `private boolean useCache = false;` and `private boolean populateCache = false;` in the 39.0.0 `CacheConfig.java`. The server default is off. Example configs that enable it are a deployment profile. This resolves Prior:914. https://raw.githubusercontent.com/apache/druid/druid-39.0.0/server/src/main/java/org/apache/druid/client/cache/CacheConfig.java |
| A7 | Projections are experimental | VERIFIED | "Projections are experimental. We don't recommend them for production use." https://druid.apache.org/docs/latest/querying/projections/ |
| A8 | Polaris $100 / $600 entry prices | **NOT FOUND** by my fetch | Both https://imply.io/polaris-pricing/ and https://imply.io/pricing/ returned only "30 days free", "Also on AWS and Azure marketplaces" and "Up to 50%" lower TCO, with no plan names or dollar figures. The page may render prices client-side. See item 18. |
| A9 | Polaris billing dimensions | VERIFIED | "Project size" (hours run), "Data ingestion" (bytes processed by successful jobs), "File storage", "Deep storage", "Async query" (DPU minutes). https://docs.imply.io/polaris/billing-overview/ |
| A10 | Imply support lifecycle | VERIFIED in part | LTS: "general bug fixes for one year and … security bug fixes for two years". STS: "you can only upgrade to a new version from the STS version that immediately precedes it". No STS support duration was found. https://docs.imply.io/lifecycle-policy/ |
| A11 | Memory tuning formula | VERIFIED | Direct memory = (`numThreads` + `numMergeBuffers` + 1) × `buffer.sizeBytes`; Historical heap "(0.5GiB * number of CPU cores)". Guidance is per process type. No segments-per-Historical rule: "depends on how much data the cluster has". https://druid.apache.org/docs/latest/operations/basic-cluster-tuning/ |
| A12 | Public issue reports | VERIFIED | **#11414**, "Kafka ingestion lag spikes up whenever tasks are rolling": opened 2021-07-06 against 0.21. A comment says "still an issue on Druid 27.0.0". It is **open** (closed and reopened 2022-04-15). **#18560**, OOM with multiple `HLLSketchBuild` metrics in Kafka ingestion: opened 2025-09-22 against 33.0.0 + Java 17, **closed "not planned"** 2026-07-29 after going stale. Neither gives a frequency. https://github.com/apache/druid/issues/11414 · https://github.com/apache/druid/issues/18560 |
| A13 | SQL TopN approximation | VERIFIED; threshold **not on this page** | "GROUP BY queries over a single column with ORDER BY and LIMIT may be executed using the TopN engine, which uses an approximate algorithm" ("may" supports Codex's item 8). `max(1000, threshold)` is not on the SQL translation page. Codex cites the TopN query page for it, which I did not re-fetch. https://druid.apache.org/docs/latest/querying/sql-translation/ |
| A14 | Rollup defaults | VERIFIED | Kafka and Kinesis are "Always best-effort", and "All types of streaming ingestion run in this mode". "Rollup is enabled by default" (granularitySpec `rollup` default `true`). https://druid.apache.org/docs/latest/ingestion/rollup/ · https://druid.apache.org/docs/latest/ingestion/ingestion-spec/ |
| A15 | Imply Enterprise IP type | VERIFIED | "IPv6 support is a beta feature." "Most Druid operations—including grouping, distinct count, and JOIN operations—require string-typed IP addresses." https://docs.imply.io/2026.10/druid/querying/enhanced-ip/ |
| A16 | No NetFlow/IPFIX/sFlow input in Druid | NOT FOUND (as expected) | Input formats: JSON, CSV, TSV, Lines, ORC, Parquet, Avro, Protobuf, Kafka, Kinesis, regex. Streaming sources: Kafka and Kinesis. The community-extensions list was **not checked**, so "no community NetFlow extension" is not verified. https://druid.apache.org/docs/latest/ingestion/data-formats/ · https://druid.apache.org/docs/latest/ingestion/ |

### What this adds to the comparison

- **Druid's footprint, counted the way Codex proposes.**
  - **Responsibilities:** 6 process roles (Coordinator, Overlord, Broker, Router, Historical, and
    MiddleManager+Peon or Indexer).
  - **External dependencies:** ZooKeeper (3 or 5 nodes), or Kubernetes discovery, which is
    experimental; an HA MySQL or PostgreSQL metadata store; and deep storage.
  - **For NetFlow:** a collector and Kafka as well, the same as Sanzu (A16).
  - **Hosts:** the tutorial's 4 servers are not HA (A3).
  - **Codex's HA example:** 2 master, 2 query and ≥2 data hosts, plus ZooKeeper, the RDBMS and
    deep storage. That is an inference from A2, not an Apache minimum. I adopt it as such.
- **Upgrade work.** Six roles in a fixed order (A1). Apache shipped 38.0.0 and 39.0.0 seven weeks
  apart (A5). Imply STS customers must step through each STS release (A10).
  - Sanzu's equivalent is two operators, Kafka, ClickHouse and Keeper versions, plus the chart with
    pre-upgrade migrations (§B).
  - Neither side has a sourced upgrade-hours figure.
- **Tuning surface.** Druid budgets memory per process (heap, direct memory by formula, page cache),
  plus segment size, task slots and compaction (A11, Codex A table).
  - Sanzu's surface is smaller but real: Connect replicas against partitions, the hot-partition
    limit, ClickHouse memory and parts, Kafka retention headroom, and node UDP buffers (§B).
- **Exactly-once and rollup claims (topic C) hold** with the wording changes from items 1, 2 and 8
  (A13, A14).

## §B. Re-check: Sanzu's footprint, measured from the repo

### What runs (v0.1.1, `32d325a`)

**Docker Compose.** 15 service definitions in 7 fragments (`deploy/docker/compose.yaml:5-12`):

| Fragment | Services |
|---|---|
| clickhouse | keeper, clickhouse-01, clickhouse-02, migrate (one-shot), ready (marker) |
| kafka | kafka, kafka-init (one-shot) |
| collector | goflow2, goflow2-netstat, generator |
| connect | connect |
| grafana | grafana |
| monitoring | prometheus, kafka-exporter |
| demo | flowgen |

- That makes Codex's count correct: one Kafka broker, one Keeper and one Connect. The demo is not
  HA.

**Helm defaults (`deploy/helm/sanzu/values.yaml`).**

| Component | Replicas | CPU req | Mem req | PVC | Line |
|---|---|---|---|---|---|
| Kafka (Strimzi KRaft, dual role) | 3 | 1 | 4 GiB | 100 GiB | 29–36 |
| ClickHouse (Altinity CHI) | 1 shard × 2 | 2 | 8 GiB | 500 GiB | 83–90 |
| Keeper (CHK) | 3 | 0.25 | 512 MiB | 10 GiB | 91–98 |
| goflow2 | 3 | 0.5 | 256 MiB | — | 178–190 |
| goflow2 udp-metrics sidecar | 3 | 0.01 | 16 MiB | — | 196–199 |
| Connect | 3 | 1 | 1 GiB (3 GiB limit) | — | 203–215 |
| Grafana | 1 | 0.1 | 256 MiB | 1 GiB, persistence off by default | 290–328 |

- **[estimate, arithmetic on the table]** These pods request about 12.4 CPU and 33.5 GiB in total.
  The 8 stateful pods account for 7.75 CPU, 29.5 GiB and 1,330 GiB of PVCs, which matches Codex.
- **Not included:**
  - Strimzi's entity operator and Kafka Exporter (on by default, values.yaml:65-73);
  - JMX metrics;
  - the two operators themselves;
  - hook Jobs (migrations: 0.1 CPU, 256 MiB).
- Requests are scheduling budgets, not measured use.
- **External prerequisites** (`deploy/helm/README.md:15-25`):
  - Kubernetes ≥ 1.32;
  - the Strimzi 1.3.1 and Altinity 0.27.4 operators;
  - a UDP-capable LoadBalancer (MetalLB or Cilium BGP);
  - optional: prometheus-operator CRDs, cert-manager, metrics-server (for HPA) and S3 (for
    backups).

**Consensus systems.** Sanzu runs two quorum systems: Kafka KRaft (3 voters) and ClickHouse Keeper
(3). Druid's conventional layout runs ZooKeeper (3 or 5) plus an HA SQL metadata store. Kubernetes
discovery can replace ZooKeeper (§A4). Neither side gets this for free.

### What an operator must do (v0.1.1, plus branches where named)

| Duty | Evidence |
|---|---|
| Install and upgrade two operators plus the chart; migrations pre-upgrade, additive only, ClickHouse first if a migration needs it | `deploy/helm/README.md:16-22`, `:37-40` |
| Keep enrichment files current and restart Connect to load them | `docs/enrichment.md:5`; `deploy/helm/README.md:33` |
| Scale Connect; partitions cap parallelism; one exporter must fit one replica (~9,800 flows/s at 4 cores) | `deploy/helm/README.md:153-174` |
| Node sysctl for UDP buffers, then restart | `deploy/helm/README.md:251` |
| Work the DLQ (dry run, class filters, include flags) | `CHANGELOG.md:18-35`; `docs/dlq-replay.md` |
| Backups: off by default; rollups 5m and 1h only; restore needs the same shard count and empty tables | `deploy/helm/README.md:209-230` |
| **Branch:** run and act on the provenance audit; act on reconcile alerts and rebuild rollup hours by the documented delete-then-insert procedure | `am/lead-accuracy-guard@7762250` `docs/schema.md`, `docs/rollups.md` |
| **Branch:** respond to the operational alerts | v0.1.1 has 10 alert rules (`prometheus/rules/sanzu-alerts.yaml`). `am/lead-accuracy-guard` has 12 named alerts. `am/ops-rules@dac9207` adds `sanzu-ops-alerts.yaml` (25 rules, 23 names: Kafka lag, retention headroom, ISR, disk, ClickHouse parts, readonly, replication…) and a 301-line `docs/operations-runbook.md` with one section per alert |

**An honest reading for the deliverables.** Sanzu is not a small system:
- **[estimate]** about 18 pods under 2 operators at defaults;
- **branch work, unreleased:** about 35 alert names across two rule files, and a runbook with one
  section per alert.

The runbook is evidence of surface area, not of incident frequency.

What Sanzu removes compared with self-hosted Druid, with sources:
- **Fewer components:** no separate SQL metadata database, no deep-storage dependency for normal
  operation, and one server type (ClickHouse) instead of five or six Druid process roles (§A1).
- **No segment-size or compaction tuning:** merges are automatic. ClickHouse has its own equivalent,
  "too many parts", which is now an alert on a branch.
- **No ingestion spec to write:** the flow schema, enrichment and dashboards ship together.

What it adds is the Connect tier, and two operators to keep current. **Operator hours per week:
not verified for either system.**

### Resource numbers from benchmarks (unchanged, rescoped per item 19)
- **Load test B**, one 16-vCPU host, UDP bypassed, RF1, finite 20,000-record pool:
  - about 2,450 flows/s per Connect core with shipped settings;
  - ClickHouse about 0.11 cores per 1k flows/s across both replicas;
  - runs B/B2 kept up at 16k flows/s on 2 Connect replicas;
  - the tuned gate (50k offered) reached 32k/s and built a backlog
    (`docs/benchmarks/load-test-b.md:78`, `:135`, `:149`).
- **Not measured:**
  - query latency under a concurrent NetFlow mix;
  - real-cardinality bytes per flow;
  - whether `async_insert=0` (branch `4260bdf`) changes throughput. This is now an open question,
    because the measured path was async.

---

## Changes I will carry into the round-4 deliverables
1. **Remove from the comparison:**
   - "perfect rollup" for Sanzu;
   - "compaction needed for correctness";
   - "retries dedupe";
   - "exact repair";
   - "±1%";
   - "as of the flow";
   - "for free";
   - "cannot move throughput";
   - "double storage".
2. Mark every branch-only capability as "unreleased (branch @ hash)" until it is merged.
3. Use Codex's separation of responsibilities, processes, hosts, failure domains and hours for both
   systems.
4. Add the "same collector, same acks=1 exposure" row (item 2).
5. Flag `async_insert=0` throughput as unmeasured, and the insert-fault results as not verified
   until their results document exists.
