DISAGREE

# Sign-off: "Coming from Apache Druid" deliverables · 2026-12-08

Reviewer: independent Claude Opus consultant (round 5, replacing Codex per BRIEF.md "CHANGE").
Read: BRIEF.md, codex-r1-findings.md, codex-r1-challenges.md, codex-flag-kafka-publication.md,
claude-r2-response.md, comparison.md, migration-guide.md, recommendations.md (and final-done.md).
Repo checked read-only at v0.1.1 `32d325a`; branch claims checked with `git show` / `git ls-tree`.
External URLs were fetched live on 2026-12-08. No Docker was used, and no deliverable was edited.

**Verdict in one paragraph.** The deliverables are careful and mostly accurate. Of the 48 claims I
checked, about 35 hold as written (see the appendix). They still do not meet the public-docs bar,
for four reasons:
- One unreleased capability (runbooks) is presented as shipped (finding 1).
- The v0.1.1 double-counting description is crash-only. It omits that the Helm README itself says
  routine rebalances (scaling, rolling restarts for enrichment refresh, upgrades) re-read
  uncommitted batches, and it omits the DLQ-replay duplicate windows (findings 2–4).
- One statement about v0.1.1's insert settings is partly false (finding 3).
- Several items that "Where we still disagree" calls conceded and "reflected above" are not in the
  deliverables (finding 11).

Each of these is easy to fix. With findings 1–11 fixed I would sign AGREE.

---

## Findings (most severe first)

### 1. Unreleased runbooks presented as shipped
- **Where:** comparison.md:34–35.
- **Claim:** "collector, decoding, enrichment, schema, rollups, dashboards, alerts and runbooks ship
  together and are tested together."
- **Why it is false:** v0.1.1 has no runbook.
  - `grep -ril runbook docs deploy prometheus README.md` finds nothing outside `docs/research`.
  - The 301-line `docs/operations-runbook.md` exists only on `am/ops-rules@dac9207`. I checked it
    with `git show dac9207:docs/operations-runbook.md | wc -l`.
  - comparison.md:96 and recommendations.md:41 correctly call this unreleased, so the summary
    contradicts the table.
  - This is exactly the "unreleased branch work presented as released" the bar forbids.
- **Fix:** drop "and runbooks". Optionally add "(an operations runbook is **unreleased**, am/ops-rules @ dac9207)".

### 2. Double counting is described as crash-only, but routine rebalances also re-read
- **Where:**
  - comparison.md:48–50 ("after a consumer crash"), comparison.md:101–103 and comparison.md:88;
  - migration-guide.md:159 ("A consumer crash can store a batch twice");
  - recommendations.md:45–58 (A0 "Why").
- **Why it is overstated in Sanzu's favour:** the v0.1.1 Helm README says re-reads also happen on
  planned operations:
  - `deploy/helm/README.md:155–157`: "Adding or removing a replica rebalances the consumer group:
    partitions pause for a few seconds and uncommitted batches are re-read (duplicates, never loss)."
  - `deploy/helm/README.md:162–164`: switching to the HPA briefly scales Connect to 1 pod and
    rebalances.
  - `deploy/helm/README.md:182`: "The group rebalances and uncommitted batches are re-read."
  - Refreshing enrichment requires a Connect restart, a rolling restart on Kubernetes
    (`docs/enrichment.md:64`). Every `helm upgrade` that changes the Connect pods does the same.
  
  So a migrant should expect a possible duplicate window at every scale event, enrichment refresh
  and upgrade, not only at crashes. The guide's own Step 4 (migration-guide.md:95–99) tells the
  reader to restart Connect without mentioning this.
- **Caveat:** the size of that window on a graceful rebalance is **not measured**. The 0.67% figure
  comes from SIGKILLed consumers (`deploy/helm/README.md:266`).
- **Fix:**
  - Replace "after a consumer crash" with "after a consumer crash **or any consumer-group rebalance
    (scaling, rolling restart, upgrade)** (`deploy/helm/README.md:155–157,182`)".
  - Add one line to Step 4 and to A0's "Why" saying that the restart can re-read uncommitted
    batches.
  - Add a graceful-rebalance case to A0 test 1.

### 3. "v0.1.1 does not pin the insert settings" is partly false, and the async default is unsourced in the deliverable
- **Where:**
  - comparison.md:109–111: "v0.1.1 does not pin the insert settings: the `sanzu_ingest` profile
    sets only `distributed_foreground_insert`. On ClickHouse 26.8, batches therefore run with the
    server default `async_insert=1`."
  - recommendations.md:55, recommendations.md:117–118.
- **Why:**
  - **Partly false.** v0.1.1 does pin some insert settings, on the paths that are not the main
    batch insert:
    - the single-row fallback INSERT sets `async_insert=0` on its URL (`connect/pipeline.yaml:269–271`);
    - DLQ replay pins `async_insert=0`, `distributed_foreground_insert=1`, `insert_deduplicate=1`
      and `deduplicate_blocks_in_dependent_materialized_views=1` per request
      (`connect/dlq/replay.yaml:137`, `CHANGELOG.md:31–34`, `docs/dlq-replay.md:120–124`).
    
    Only the main batch INSERT (`connect/pipeline.yaml:243`) is unpinned.
  - **Unsourced as written.** The "async_insert=1 default" was taken from an unreleased commit
    message (`4260bdf`). I confirmed that this commit is not an ancestor of `32d325a`. A primary
    source does exist: the ClickHouse dedup guide
    (https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries) says "Version
    26.2 also changed the defaults of `async_insert` and
    `deduplicate_blocks_in_dependent_materialized_views` to enabled", subject to the
    `compatibility` setting. v0.1.1 sets no `compatibility` (grep finds none) and pins
    `clickhouse-server:26.8.55.16` (`deploy/helm/sanzu/values.yaml:11`). The claim is therefore
    probably right, but it must cite that guide, not a branch.
  - **A conflict is left out.** The same guide says async inserts "are deduplicated on retries in
    the same way as synchronous inserts". That contradicts the branch's "a retried batch is stored
    again". claude-r2-response.md:129–134 listed this conflict as unresolved, but comparison.md
    drops it.
- **Fix:**
  - Reword to: "v0.1.1 pins `async_insert=0` only on its single-row fallback and on DLQ replay; the
    main batch INSERT (`connect/pipeline.yaml:243`) uses ClickHouse 26.8's defaults, which per the
    ClickHouse dedup guide include `async_insert=1` and MV dedup on (unless `compatibility` <
    26.2)."
  - Keep the branch observation as "**not verified**, and it conflicts with the ClickHouse guide's
    statement that async inserts deduplicate on retries".

### 4. The double-counting account omits the measurement's scope and the DLQ-replay duplicate windows
- **Where:** comparison.md:88, comparison.md:118–121, migration-guide.md:159, recommendations.md:58.
- **Why:** each point below is stated in the repo or by Codex, but none reaches the deliverables.
  - **Scope of the measurement.**
    - The 0.67% figure is for marker rows in raw `flows` only. The test asserts "ClickHouse marker
      rows >= acked records" and does not check the rollups (`deploy/helm/README.md:266`).
    - The marker producer used **acks=all** and wrote straight to Kafka, bypassing UDP and goflow2
      (`deploy/helm/README.md:266`; codex-flag-kafka-publication.md "What Sanzu has already
      observed").
    - The run also killed ClickHouse and Keeper pods.
    
    A reader could take "0 missing" as an end-to-end loss figure.
  - **DLQ replay has its own duplicate windows.** A replay killed hard, or an INSERT whose reply
    timed out, re-sends records. Decode records are then "stored twice", and insert rows are
    protected only within a 1 h / 10,000-block dedup window on one shard
    (`deploy/helm/README.md:200–206`; `docs/dlq-replay.md:120–138`). A wrong
    `--include-batched` / `--include-legacy` choice duplicates already-stored rows
    (claude-r2-response.md:294, conceded under item 17).
- **Fix:**
  - In "What is measured", add: "raw table only; marker producer acks=all, bypassing goflow2/UDP;
    rollups not checked in that run".
  - In "What happens", add a bullet on the DLQ replay duplicate windows, citing
    `docs/dlq-replay.md:120–138`.

### 5. "One server type", and the Sanzu pod count
- **Where:** comparison.md:37 ("One server type stores and queries (ClickHouse), instead of six
  Druid process roles"), comparison.md:68 ("about 18 pods").
- **Why: overstated.**
  - **Keeper.** ClickHouse replication cannot run without ClickHouse Keeper, a separate 3-member
    stateful quorum (`deploy/helm/sanzu/values.yaml:91–98`). The comparison counts ZooKeeper
    against Druid, so the storage tier's like-for-like count is ClickHouse + Keeper. The same
    summary later admits "two quorum systems", which contradicts "one server type".
  - **"About 18 pods"** is unlabelled arithmetic. claude-r2-response.md:473 marked it [estimate].
    By the chart, the count is:
    - 15 application pods (3 Kafka, 2 ClickHouse, 3 Keeper, 3 goflow2 with sidecars, 3 Connect,
      1 Grafana);
    - plus Strimzi's entity operator and Kafka Exporter, both on by default
      (`templates/kafka/kafka.yaml:37,52`), which makes 17;
    - plus the 2 operator pods, which makes 19.
- **Fix:**
  - Say "two server types for storage and coordination (ClickHouse and ClickHouse Keeper)".
  - Replace "about 18 pods" with "[estimate] 15 application pods, 17 with Strimzi's entity operator
    and Kafka Exporter, plus the two operators".

### 6. Sampled values are called exact
- **Where:** comparison.md:90.
- **Claim:** "the rate is a rollup key, so scaling at query time stays exact. A rate of 0 means
  unknown and is flagged."
- **Why: overstated.** `docs/rollups.md:46` means that *aggregation does not distort the scaling
  arithmetic*. For a Druid reader in an "Accuracy defaults" row, "exact" reads as "the traffic
  figure is exact", but a scaled sampled count is an estimate (codex-r1-findings.md:64, "Exact SQL
  still estimates network traffic"). The flag also exists only in raw `flows`, for 15 days; the
  rollups do not keep `enrich_missing` (`docs/rollups.md:48`). Rate-0 traffic from a sampling
  exporter is **under-counted** by its real rate (`docs/rollups.md:57`).
- **Fix:** "Bytes and packets are stored unscaled and the rate is a rollup key, so query-time
  scaling is not distorted by aggregation; scaled values are still sampling estimates. Rate 0
  (unknown) is scaled as 1:1 and under-counts a sampling exporter; it is flagged in raw rows only,
  and the unknown-rate share is on the dashboard and has an alert (`docs/rollups.md:44–57`)."

### 7. "38.0.0 → 39.0.0 took seven weeks"
- **Where:** comparison.md:86 (Upgrade effort row).
- **Why: misleading.** Oct 1 → Nov 19 2026 is the interval between releases on the downloads page,
  which I verified. Placed in an "Upgrade effort" cell, "took seven weeks" reads as the time an
  upgrade takes. Codex warned against exactly this reading (codex-r1-findings.md:15: "neither an
  installation deadline nor a maintenance-hours estimate").
- **Fix:** "Apache released 38.0.0 (Oct 1 2026) and 39.0.0 (Nov 19 2026) seven weeks apart; this is
  release cadence, not upgrade effort."

### 8. Imply citations do not support the cells
These are verified against the live pages.
- **comparison.md:82.** The cell cites https://docs.imply.io/2026.10/install/ for "Imply Manager,
  Pivot and Clarity". The install page names Manager and Pivot but **not Clarity**. Clarity appears
  on https://docs.imply.io/lifecycle-policy/.
  - **Fix:** add the lifecycle-policy URL for Clarity.
- **comparison.md:90.** The cell says "Polaris has precision controls by engine and cube
  (https://docs.imply.io/polaris/query/)". That page says "The available options depend on your
  selected engine" and lists approximate TopN and COUNT(DISTINCT). It says nothing about cubes.
  - **Fix:** cite https://docs.imply.io/polaris/managing-data-cubes/ for the cube-level setting, as
    Codex did, or drop "and cube".
- **comparison.md:93.** The cell says "`ipAddress`/`ipPrefix`, 'a beta feature'". The page says
  "**IPv6 support** is a beta feature". The types themselves are not labelled beta, and IPv6 is off
  by default and needs `imply-utility-belt`.
  - **Fix:** "`ipAddress`/`ipPrefix` types (extension `imply-utility-belt`); 'IPv6 support is a beta
    feature'".

### 9. Druid citations that do not carry the claim
- **comparison.md:56–57.** "Druid builds a bitmap index on string dimensions by default
  (https://druid.apache.org/docs/latest/design/segments/)". The segments page describes bitmaps
  per dimension but never says "by default" or "string". The filters page says "only string
  columns and columns produced with the 'auto' ingestion spec … have bitmap indexes". The
  ingestion-spec page has `createBitmapIndex` default true.
  - **Fix:** cite those two pages.
- **comparison.md:82.** "Router (optional)" is cited to the architecture page, which does not say
  optional. The cluster tutorial says "Router, if used".
  - **Fix:** cite the tutorial.
- **comparison.md:94.** "segments can be queried from deep storage with zero replicas
  (rule-configuration)". This is true, but the deliverable omits the two conditions that matter to
  an operator, both from https://druid.apache.org/docs/latest/querying/query-deep-storage/: the
  query runs on the MSQ engine through the async SQL statements API, and "At least one segment from
  the datasource is loaded onto a Historical" (or centralized schema is enabled). This is the
  schema prerequisite Claude conceded under item 14.
  - **Fix:** add both conditions, citing query-deep-storage.
- **comparison.md:88.** The Druid cell omits "ingestion of data that has not yet been published can
  be rolled back if ingestion tasks fail"
  (https://druid.apache.org/docs/latest/design/storage/). Claude agreed with this scoping point
  under item 2. Druid's weaknesses must be stated too.
  - **Fix:** add it.

### 10. Small factual and wording errors
- **"34 dimension columns" / "34 dimensions".** Locations: comparison.md:91, migration-guide.md:79.
  `docs/rollups.md:34` lists **33** dimensions after `time_received`, so the key has 34 columns
  including the time bucket.
  - **Fix:** "keyed by the time bucket and 33 dimension columns".
- **Segment importer.** migration-guide.md:20 says "A Druid segment importer does **not exist**
  (not verified for any third-party tool either)". That asserts absence and "not verified" in one
  breath.
  - **Fix:** "Sanzu ships no Druid segment importer; a third-party one is not verified."
- **"Load test B's figures were taken on the async path (`docs/benchmarks/load-test-b.md`)".**
  Location: recommendations.md:120–121. load-test-b.md never mentions `async_insert`. This is an
  inference from `connect/pipeline.yaml:243` plus the 26.x default.
  - **Fix:** label it "[inference]" and cite the pipeline URL and the ClickHouse guide.
- **R10 query-cache quote.** recommendations.md:216–217 quotes "is not invalidated when the
  underlying data changes". The page reads "not invalidated when the data of the underlying tables
  changes".
  - **Fix:** quote exactly, or drop the quotation marks.
- **Imply column omits the collector.** comparison.md:82–83 says for Druid "For flows, also a
  collector and Kafka". The same is true for Enterprise, Hybrid and Polaris, but the Imply column
  ("Polaris: none to run") omits it.
  - **Fix:** add "for flows, still a collector and a stream source".

### 11. "Where we still disagree" says agreed items are "reflected above", but several are not
- **Where:** comparison.md:147–149.
- **Claim:** "Every other round-1 item (1–7, 9, 10, 12–17, 20–23) was conceded or agreed, and is
  reflected above."
- **Why it is false.** I searched all three deliverables:
  - **Item 23 (agreed):** none of the public on-call evidence appears: Druid issues
    [#11414](https://github.com/apache/druid/issues/11414) and
    [#18560](https://github.com/apache/druid/issues/18560), or the Druid Summit talk. Sanzu's own
    signatures are not listed beside them either: hot partition, node sysctl plus restart, backup
    restore preconditions, DLQ ownership (claude-r2-response.md:350–356). A grep for
    "11414|18560|Summit" over the deliverables finds nothing.
  - **Item 22 (agreed):** cache defaults (`useCache`/`populateCache` false in 39.0.0, enabled in
    the quickstart profile) appear nowhere.
  - **Item 14 (agreed):** the schema prerequisite for deep-storage queries is missing (finding 9).
  - **Item 17 (agreed):** the replay duties are missing: wrong include flags duplicate rows, and a
    filtered live run advances past skipped records. Also, comparison.md:96 says "Duties are listed
    in the migration guide". The migration guide has no duty list. recommendations.md:283–290 (D5)
    says that list is still **open**.
  - **Item 2 (agreed):** the Druid realtime rollback point is missing (finding 9).
- **Fix:** add a short "Operating signatures, both sides" subsection to comparison.md covering items
  22 and 23, using claude-r2-response.md §A12 and the item 23 list. Fix comparison.md:96 to "Duties:
  see recommendations D5 (list not yet published)". Apply findings 4 and 9.

### 12. "Where we still disagree" is complete for Codex's non-conceded items, with two omissions
Non-conceded items in claude-r2-response.md's scoreboard, and where they appear:

| Item | Claude's reply | In the table? |
|---|---|---|
| 8 | concede in part | yes, both sides' evidence given |
| 11 | concede in part | yes, both sides' evidence given |
| 18 | agree in part | yes, both sides' evidence given |
| 19 | concede in part | yes, both sides' evidence given |
| 4 | "Concede (missed, not outdated)", which disputes Codex's label | no |
| 5 | concede, plus a sub-question about async insert and dedup marked **unresolved** (claude-r2-response.md:51, 134) | no |

- **Item 4** is minor, but the brief says nothing should be silently dropped.
- **Item 5's sub-question** is a factual conflict between the ClickHouse guide and the branch
  commit (finding 3). It decides whether v0.1.1 retries are ever deduplicated.
- **Item 18.** I independently checked https://imply.io/polaris-pricing/, https://imply.io/pricing/
  and https://docs.imply.io/polaris/billing-plans. None shows "$100", "$600" or a "Standard" plan.
  "Starter" is a project size on billing-plans, and the only dollar figure is a US$500 trial
  credit. Claude's "no figures printed" stance is supported. Keep the item unresolved.
- **Fix:** add a row for item 4 (label dispute only) and a row for the item 5 async-dedup conflict,
  with both sources.

### 13. Branch-sourced items are labelled correctly (no change needed)
Every other branch item is marked "unreleased (branch @ hash)". I confirmed the following against
the branches:
- `0200_provenance.sql`, `0201_rollup_reconcile.sql`, `clickhouse/audit/provenance.py` and
  `tests/provenance.py` at `7762250`;
- `tests/insert_faults.py` at `2836740`, with no `docs/benchmarks/insert-faults.md` at either head,
  as the deliverables say;
- 25 `alert:` rules and a 301-line runbook at `dac9207`;
- the reconcile cost of 2.0–3.5 s and 57.6 M rows (`git show 7762250:docs/rollups.md`, line 120).

---

## Appendix: claims checked

✓ = holds as cited · ~ = holds but wording or citation needs the fix above · ✗ = false or overstated

**Druid, Apache (live fetch):**

| # | Claim | Result |
|---|---|---|
| 1 | 39.0.0, released Nov 19 2026; 38.0.0 Oct 1 | ✓ |
| 2 | No NetFlow, IPFIX or sFlow input format | ✓ (community extensions not checked) |
| 3 | `useApproximateCountDistinct` and `useApproximateTopN` default true | ✓ |
| 4 | Offsets and segment metadata in one transaction | ✓, but unpublished rollback omitted (finding 9) |
| 5 | Deep-storage query | ~ (MSQ async and schema prerequisite omitted) |
| 6 | Bitmap index "by default" | ~ (wrong page) |
| 7 | Kubernetes discovery labelled EXPERIMENTAL | ✓ |
| 8 | HA guidance: ZooKeeper 3 or 5, replicated RDBMS, multiple masters, Brokers behind a load balancer | ✓ |
| 9 | Tutorial layout 1 master / 1 query / 2 data | ✓ |
| 10 | Direct-memory formula | ✓ (Broker formula differs) |
| 11 | Rolling-update order | ✓ |
| 12 | Segment size 5 M rows, 300–700 MB | ✓ |
| 13 | SQL translation "may be executed using the TopN engine" | ✓ |
| 14 | Streaming rollup "Always best-effort"; rollup on by default | ✓ |
| 15 | Bitmaps on string and `auto` columns only (filters page) | ✓ |
| 16 | IPv4 functions and `IPV6_MATCH` | ✓ |
| 17 | Zero replicas allowed in rule configuration | ✓ |
| 18 | Query laning and service tiering | ✓ |
| 19 | Lookups quote | ✓ |
| 20 | Projections quote | ✓ |
| 21 | Export to S3 and GCS | ✓ |
| 22 | TopN candidate width `max(1000, threshold)` (`minTopNThreshold` is a per-query context key) | ✓ |
| 23 | Dart: TopN always exact, engine experimental | ✓ |

**Imply (live fetch):**

| # | Claim | Result |
|---|---|---|
| 24 | Install page names Manager, Pivot and Clarity | ~ (no Clarity) |
| 25 | Hybrid: control plane hosted by Imply, data plane in the customer's VPC with peering | ✓ |
| 26 | STS upgrade quote; LTS 1 year of fixes and 2 of security fixes | ✓ |
| 27 | Polaris billing dimensions | ✓ |
| 28 | Polaris precision controls "by engine and cube" | ~ |
| 29 | Enhanced IP is "a beta feature" | ~ (only IPv6 is beta) |
| 30 | Typed IP parse functions | ✓ |
| 31 | Precache and retention policies | ✓ |
| 32 | $100/$600 prices | absent, as Claude said |

**ClickHouse and others (live fetch):**

| # | Claim | Result |
|---|---|---|
| 33 | Dedup window 10,000 blocks / 1 h | ✓ |
| 34 | Token-window quote | ✓ (on the ClickPipes Kafka best-practices page) |
| 35 | ClickPipes `topic:partition:first-last` tokens | ✓ |
| 36 | Kafka Connect sink: opt-in exactly-once mode on KeeperMap (`exactlyOnce` default false) | ✓ |
| 37 | Issue 104661 is the MV crash window | ✓ (closed, not planned) |
| 38 | Query-cache quote | ~ |
| 39 | `COUNT(DISTINCT)` defaults to `uniqExact` | ✓ |
| 40 | sFlow 196/√c | ✓ (formula is an image; worked numbers match) |
| 41 | `async_insert` default changed in 26.2 | ✓ via the dedup guide, but the deliverable doesn't cite it |

**Repo v0.1.1:**

| # | Claim | Result |
|---|---|---|
| 42 | Helm replicas and requests (`values.yaml:29–36,83–98,178–190,196–199,203–215,326–327`); my arithmetic gives 12.38 CPU, 33.55 GiB, 1,330 GiB | ✓ |
| 43 | Compose has 15 services in 7 fragments | ✓ |
| 44 | Prerequisites (`README:15–25`) | ✓ |
| 45 | Offsets committed after ClickHouse acks (`README:182`); acks=1 (`README:185`); 15,364 / 0.67% (`README:266`); kind-only gaps (`README:268–274`) | ✓ |
| 46 | TTLs, rollup partitions, unscaled measures, `sum()` rule (`docs/rollups.md:15–21,35,40`) | ✓ |
| 47 | Sort key, IPv6 columns and `rand()` sharding (`0001_flows.sql:12,28,57,63`); `::ffff:` and `::` conventions (`docs/schema.md:21`) | ✓ |
| 48 | Remaining repo claims | see list below |

Remaining repo claims, item 48:
- "UI edits cannot be saved" (`grafana/dashboards/README.md:3`) ✓
- PRD excludes billing (`prd:30`) ✓
- 10 alert rules ✓
- enrichment processors and workflow (`enrichment.md:11–14,59–66`) ✓
- chart refuses to render without enrichment data (`README:33`) ✓
- backups (`README:209–230`) ✓
- run B 1.2/2.2 s and sizing extrapolated above 16k (`load-test-b.md:41–43,168`) ✓
- `time_received` truncated to whole seconds (`pipeline.yaml:120–127`) ✓
- `uniqExact` in dashboards ✓
- Grafana profile limits ✓
- first-study RMSE 0.92% / 2.42% (`docs/research/druid/README.md:371–380`) ✓
- "runbooks ship" ✗ (finding 1)
- "does not pin insert settings" ✗ (finding 3)
- "about 18 pods" ~ (finding 5)
- "34 dimensions" ~ (finding 10)
