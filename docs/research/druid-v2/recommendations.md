# Recommendations: making Sanzu quicker, easier and more reliable for people leaving Druid

Written 2026-12-08. This file merges the first study's tasks T1–T15
(`docs/research/druid/README.md:802-888` in the repo) with this study's findings and Codex's
challenges.

**Status values:**
- **v0.1.1**: released.
- **unreleased (branch @ hash)**: built on a branch, not merged into a release. Read with
  `git show`; may change.
- **open**: not started.

**Effort:** S is about a day, M a few days, L a week or more. These are estimates.

**Ordering:** accuracy first, then the things a Druid operator will test first.

---

## Summary table

| ID | Recommendation | Was | Status | Effort | Accuracy impact |
|---|---|---|---|---|---|
| **A0** | **Prevent double counting after a consumer crash or rebalance** | new (Codex flag) | open, queued | L | Removes the main accuracy regression against Druid |
| R1 | Pin insert settings | T1 | unreleased (am/ag-insert-faults @ 2836740, commit `4260bdf`) | S | Stops a ClickHouse default change from altering dedup |
| R2 | Insert fault-injection test, identity-based | T2 | unreleased (same branch, `tests/insert_faults.py`); results doc missing | M | Measures loss and duplicates per table |
| R3 | Raw vs rollup reconciliation and alert | T3 | unreleased (am/lead-accuracy-guard @ 7762250, migration 0201) | S | Detects raw/MV divergence |
| R4 | Kafka provenance columns and audit | T4 | unreleased (am/lead-accuracy-guard @ 7762250, migration 0200) | M | Exact redelivery count within retention |
| R5 | Deterministic sharding key before shard 2 | T5 (re-scoped) | open | S | Necessary, not sufficient, for dedup across shards |
| R6 | Sampling uncertainty, packet counts only | T6 (re-scoped) | open | S | Makes estimate error visible where the model holds |
| R7 | Distinct-count sketch tables | T10 | unreleased (migration 0211, `docs/benchmarks/distinct-sketch.md`; label `estimated; RMSE 1.0 %, max 2.9 % (40 seeds + zipf data)`) | M | New metric; approximate, labelled with measured RMSE |
| R8 | Address index on raw (benchmarked) | T11 | unreleased (bloom_filter, migration 0212, `docs/benchmarks/addr-lookup.md`; equality only, p50/p95 under concurrency not measured) | M | None; performance |
| R9 | Tiered and longer raw retention | T9 + T13 | unreleased (migration 0213: 3 days hot then `cold` disk, total still 15 days; longer raw is an operator setting; Docker and Helm; Docker stack and upgrade tests pass; Helm installed on kind, single node, including the upgrade from 0.1.1; `docs/benchmarks/tiered-retention.md`) | M | None; retention |
| R10 | Query lanes and dashboard cache | T14 | unreleased (`grafana_forensics` lane, 60 s query cache for dashboards; Docker and Helm; Docker stack tests pass; Helm installed on kind, single node, limits and cache not exercised there; `docs/benchmarks/query-lanes.md`) | S–M | Cache staleness bounded by TTL |
| R11 | Realistic-cardinality generator, rollup ratio, bytes per flow | T7, T8 | unreleased (generator; `docs/benchmarks/rollup-ratio.md`: 0.93-0.97 rollup rows per raw row at 3M zipf flows; `docs/benchmarks/storage.md`: 38.6 B per raw flow; upper bounds for independent dimensions, not forecasts) | M | None; it makes sizing claims sourceable |
| R12 | "Current name" overlay | first study, table row 12 | open | S | Druid-style current labels next to the stamped ones |
| R13 | Prefix talkers rollup | T12 | evaluated, not kept (about 21 % of raw bytes per day against a 5 % threshold, `docs/benchmarks/prefix-talkers.md`) | M | Exact sums at prefix level past 15 days |
| D1 | Publish "Coming from Apache Druid" docs | new | open (these drafts) | S | Sets honest expectations |
| D2 | Druid ↔ Sanzu parity harness | new | open | M | Makes migration acceptance testable |
| D3 | History table for exported Druid aggregates | new | open | M | Prevents historical rows being counted as single flows |
| D4 | Multi-node HA test | new (from `deploy/helm/README.md:268-274`) | open | L | Needed before claiming HA durability |
| D5 | Publish the operator duty list and runbook | new | runbook unreleased (am/ops-rules @ dac9207); duty list open | S | None directly; honest maintenance cost |

---

## A0. Prevent double counting after a crash or rebalance (top priority)

### Why
This is the one place where a Druid user loses accuracy by moving.
- **Druid** commits segments and Kafka offsets in one metadata transaction
  (https://druid.apache.org/docs/latest/design/storage/).
- **Sanzu v0.1.1** commits offsets after ClickHouse acknowledges. Uncommitted batches are re-read
  after a consumer crash **or any consumer-group rebalance** (`deploy/helm/README.md:155-164,182`).
  - Rebalances are routine: scaling Connect, switching to the HPA, the rolling restart that loads
    new enrichment files (`docs/enrichment.md:64`), and any upgrade that changes the Connect pods.
  - How big the window is on a graceful rebalance is **not measured**.
- **A re-read batch is dropped only if ClickHouse block deduplication applies.** That needs an
  identical block, within 10,000 blocks or 1 hour (ClickHouse 26.8 defaults,
  `docs/dlq-replay.md:127-130`), on the same shard, with MV dedup on.
- **Insert settings in v0.1.1.**
  - Pinned: the single-row fallback (`async_insert=0`, `connect/pipeline.yaml:269-271`) and DLQ
    replay (`connect/dlq/replay.yaml:137`).
  - Not pinned: the main batch INSERT (`connect/pipeline.yaml:243`). It uses ClickHouse 26.8's
    defaults, which per the ClickHouse dedup guide include `async_insert` and MV dedup enabled
    since 26.2
    (https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries).
  - The same guide says async inserts deduplicate on retries "in the same way as synchronous
    inserts". Unreleased commit `4260bdf` says they do not (R1). This is **unresolved**.
- **DLQ replay has its own duplicate windows.**
  - A hard-killed run or a timed-out reply re-sends records. Decode records are then stored twice;
    insert rows are protected only within the window and on one shard (`docs/dlq-replay.md:120-137`).
  - Wrong `--include-batched` / `--include-legacy` choices duplicate rows that are already stored.
- **A duplicate reaches every rollup**, so the totals agree with each other while all of them
  overcount (`codex-flag-kafka-publication.md`).
- **Measured:** 0.67% duplicate raw rows in one hard-kill run (`deploy/helm/README.md:266`).
  - Raw only; rollups were not checked.
  - The marker producer used acks=all and bypassed UDP and goflow2.
  - It is not a production rate.

### Done means
Codex's acceptance tests, adopted as written (`codex-flag-kafka-publication.md`, "What a fix must
prove"):
1. **Both ambiguous outcomes.** Interrupt the writer:
   - before the write;
   - after ClickHouse stores the batch but before the offset commit;
   - after the store, with the HTTP reply lost;
   - a **graceful** rebalance: scale Connect up and down, then do a rolling restart, under load.
     This case is added by the sign-off; Codex's flag does not list it.
   
   A replacement consumer resumes from durable state. Missing inputs are published; repeats add
   nothing.
2. **Changed replay conditions:**
   - different batch boundaries after a rebalance;
   - a replay after ClickHouse's dedup window has expired;
   - multiple shards, if multi-shard support is claimed.
   
   Document the supported recovery horizon and topology.
3. **Independent expected result.** Unique input IDs with known bytes, packets, exporter, interface
   and receipt times spanning rollup buckets.
   - After recovery: every valid ID exactly once in raw, zero missing.
   - Expected sums for each key and bucket in 1m, 5m and 1h.
   - Recovery repeated with totals unchanged.
   - DLQ outcomes accounted for separately.

### Candidate designs (none verified)
- **Offset-range insert tokens**, ClickPipes style (`topic:partition:first-last`): first study T15,
  https://clickhouse.com/docs/integrations/clickpipes/kafka/best-practices.
  - Needs per-partition, offset-aligned batches. Whether Redpanda Connect can form them is
    **not verified**.
  - ClickHouse documents the limit: "Data replayed after its token has left the window can be
    inserted again". So tokens alone fail test 2.
- **Durable per-partition progress stored with the data.** For example, record the last committed
  offset range per partition in ClickHouse or Keeper, and skip ranges already stored on restart.
  - The official ClickHouse Kafka Connect sink has an opt-in exactly-once mode of this kind
    (https://clickhouse.com/docs/integrations/kafka/clickhouse-kafka-connect-sink).
  - Sanzu uses Redpanda Connect, so nothing carries over. Porting the idea is design work.
- **What does not work alone:**
  - **ReplacingMergeTree on (partition, offset):** it dedups raw at merge time, but the MVs have
    already counted the copy.
  - **A deterministic shard key:** it fixes routing only.

### Effort and impact
- **Effort:** L, plus a design spike.
- **Accuracy impact:** high. It is the difference between "at-least-once with measured duplicates"
  and Druid-equivalent publication from Kafka onward.
- **Upstream loss remains:** goflow2 acks=1 and UDP loss are not touched by A0
  (`deploy/helm/README.md:185`).

---

## R1–R4. Accuracy guard (built on branches, not released)

### R1. Pin insert settings (T1)
- **Built:** commit `4260bdf` sets the `sanzu_ingest` profile in Docker and Helm:
  - `async_insert=0`;
  - `wait_for_async_insert=1`;
  - `deduplicate_insert=enable`;
  - `deduplicate_blocks_in_dependent_materialized_views=1`.
- **Why it matters:**
  - In v0.1.1 the main batch INSERT (`connect/pipeline.yaml:243`) pins none of these settings.
    Only the row fallback and DLQ replay pin `async_insert=0`.
  - The ClickHouse dedup guide says 26.2 enabled `async_insert` and MV dedup by default
    (https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries).
  - The commit message claims that `async_insert=1` "flushes concurrent INSERTs … as one block, so
    a retried batch is stored again". That conflicts with the same guide, which says async inserts
    are deduplicated on retries "in the same way as synchronous inserts". The commit's results
    document is not in the branch, so the claim is **not verified**.
  - Pinning removes the dependence on the server default either way.
- **Open:** re-measure throughput.
  - **[inference]** Load test B ran on the async path: the batch URL sets no `async_insert`
    (`connect/pipeline.yaml:243`), and 26.x defaults it on (guide above). `load-test-b.md` does not
    record the setting.
  - Synchronous inserts may cost more. Not measured.

### R2. Insert fault-injection test (T2)
- **Built:** `tests/insert_faults.py` (`make test-insert-faults`). Faults: `retry-block`,
  `ch-kill`, `connect-kill`, `stall`, `keeper-stall`.
- **What it checks:** by unique ID, per replica and per rollup.
- **Open:**
  - commit the results document;
  - add a lost HTTP reply and a post-window replay (A0 test 2);
  - keep counting by **identity**, not totals. B2's equal counts were consistent with in-flight
    records, not a proof (`docs/benchmarks/results/20261205T162527Z-B2-shipped-16k.txt:126-130`).

### R3. Raw vs rollup reconciliation (T3)
- **Built:**
  - a refreshable MV on every replica, every 15 minutes;
  - per closed hour, it compares `count()`, `sum(bytes)` and `sum(packets)` against each rollup;
  - alerts `SanzuRollupMismatch` and `SanzuRollupReconcileStale`.
- **Its `docs/rollups.md` states that it cannot see:**
  - differences that cancel within an hour;
  - wrong dimension values with right totals;
  - loss before ClickHouse;
  - crash-replay duplicates, which inflate raw and rollups together.
- **Measured cost on its branch:** 2.0–3.5 s per refresh for a 57.6 M-row hour on a loaded host.
- **Open:** merge and release. The frequency of divergence in production is **not verified**.

### R4. Kafka provenance and audit (T4)
- **Built:**
  - `kafka_partition` and `kafka_offset` on raw rows (migration 0200);
  - a `sanzu_source` DLQ header that links replays to their original offset;
  - `clickhouse/audit/provenance.py`;
  - dashboard panels.
- **Scope, as documented on the branch:** exact for redelivered duplicates and unexplained offsets,
  within raw and DLQ retention. Blind to:
  - loss before Kafka, including acks=1 offset reuse;
  - duplicates made before Kafka;
  - topic recreation (detected only as `conflicting_pairs`).
- **Open:**
  - store a topic or cluster incarnation ID (Codex challenge 6);
  - merge and release.
- **This is detection, not prevention (A0).**

---

## R5–R13. The first study's remaining tasks, corrected

### R5. Deterministic sharding key before adding shard 2 (T5, re-scoped)
- **Change:** replace `rand()` (`clickhouse/migrations/0001_flows.sql:63`) with a row hash.
- **Corrected claim:** this is necessary for a retried batch to reach the same shard. It is **not
  sufficient** for dedup. Dedup also needs identical block boundaries, an unexpired window, MV dedup
  and no async coalescing (Codex challenge 5).
- Do it before any multi-shard deployment.
- **Effort:** S. **Accuracy:** prerequisite for A0 on multiple shards.

### R6. Sampling uncertainty, packet counts only (T6, re-scoped)
- Show a 95% interval of `±196·√(1/c)` % (https://sflow.org/packetSamplingBasics/index.htm) only
  where all of these hold:
  - the value is a **packet count**;
  - the sampling rate is **known and non-zero**;
  - the exporter is known to use **random 1-in-N packet sampling**.
- Bytes, mixed-rate panels and unknown-rate rows get no bar; keep the unknown-rate share next to
  them (`docs/rollups.md:44-48`).
- A byte estimator is **not verified**.
- **Effort:** S. **Accuracy:** transparency only; no stored value changes.

### R7. Distinct-count sketch tables (T10)
- **Change:** AggregatingMergeTree MVs with `uniqCombined64State(14)` of src and dst addresses per
  bucket, exporter, interface and boundary, kept for 1 year.
- **Label (shipped):** "estimated; RMSE 1.0 %, max 2.9 % (40 seeds + zipf data)". Measured against `uniqExact`
  at precision 14 (`docs/benchmarks/distinct-sketch.md`): worst RMSE 0.963 % and worst maximum error
  2.896 % over single sketches and merged states (cardinalities from 1,000), a thin margin against the
  1.0 % rule. **Not "±1%"** (Codex challenge 9): 1.0 % is an RMSE, and the maximum is 2.9 %.
- This replaces the Druid HLL and Theta metrics a migrant relies on.
- **Effort:** M. **Accuracy:** a new approximate metric, labelled as such.

### R8. Address index on raw, benchmarked first (T11)
- **Change:** A/B a `bloom_filter` skip index against an address-ordered projection.
- **Measure per predicate class** (rare IP, busy shared IP, IPv6 CIDR, conjunction of off-key
  dimensions):
  - selected granules and read rows;
  - p50 and p95 latency under concurrency;
  - index bytes;
  - insert cost.
- Claim parity with Druid bitmaps only if measured.
- **Effort:** M. **Accuracy:** none.

### R9. Tiered and longer raw retention (T9 + T13)
- **Change:**
  1. Measure bytes per flow on realistic data (R11).
  2. Add a cold volume with `TTL … TO VOLUME`.
  3. Extend raw beyond 15 days.
- This answers the biggest retention gap for Druid users who query raw-grain history.
- Do not put an S3 lifecycle rule on live table storage. Lifecycle rules on *backup* prefixes are
  fine (`deploy/helm/README.md:213`).
- **Effort:** M. **Accuracy:** none. **Retention:** high value.

### R10. Query lanes and dashboard cache (T14)
- **Change:** a low-priority `forensics` profile or workload, and the query cache for rollup panels.
  - The query cache is "not invalidated when the data of the underlying tables changes"
    (https://clickhouse.com/docs/operations/query-cache), so keep its TTL at or below the dashboard
    refresh interval.
- This replaces Druid query laning.
- **Effort:** S–M.

### R11. Realistic-cardinality generator, rollup ratio, bytes per flow (T7, T8)
- **Change:** draw IPs, ports and AS pairs from Zipf distributions instead of the 20,000-record
  pool, then publish:
  - the rollup ratio per tier and per candidate dimension;
  - bytes per flow.
- Without this, every Sanzu sizing number for a Druid migrant stays unsourced.
- **Rollup keys:** for attributes in the key, either keep them in the key or add a reference-data
  version column. Do not use `anyLast` (Codex challenge 11).
- **Effort:** M.

### R12. "Current name" overlay
- **Change:** an optional ClickHouse dictionary that shows the current interface or exporter name
  beside the stamped, as-of-processing name.
- This gives Druid users the lookup behaviour they expect without rewriting history.
- **Effort:** S.

### R13. Prefix talkers rollup (T12)
- **Change:** a `flows_prefix_1h` table keyed by /24 and /48 prefixes, kept only if its size is
  acceptable on R11 data.
- It partly answers "top networks last quarter", which Druid users may have had at raw grain.
- **Effort:** M.

---

## D1–D5. For Druid émigrés specifically

### D1. Publish "Coming from Apache Druid"
- **Change:** turn `comparison.md` and `migration-guide.md` into a docs-site section once a fresh
  sign-off has reviewed them.
- **Rules for that section:**
  - Mark every unreleased item.
  - Remove each one when it ships.
  - Never print an unsourced number.
- **Effort:** S.

### D2. Parity harness
- **Change:** a script that runs a defined query set against Druid (with
  `useApproximateCountDistinct=false` and `useApproximateTopN=false`) and against Sanzu, over the
  same closed UTC windows. It reports the differences per exporter and interface (migration guide,
  step 7.4).
- **Why:** it turns migration acceptance from an opinion into a test.
- **Effort:** M.

### D3. History table for exported Druid aggregates
- **Change:** a documented, optional table at the source grain (for example
  `flows_history_5m`, with an explicit `flow_count` column), plus dashboard SQL that unions it with
  the rollups only for ranges before cutover.
- **Why:** it prevents the error of inserting aggregates into raw, where each counts as one flow.
- **Effort:** M.
- **Accuracy:** prevents silent undercounting of history.

### D4. Multi-node HA test
- **Change:** run the hard-kill test on a real multi-node cluster.
- **Covers what the Helm README lists as unchecked** (`deploy/helm/README.md:268-274`):
  - the UDP LoadBalancer path;
  - node drains;
  - whole-node loss;
  - real storage classes.
- **Why:** until then, "HA" means it was tested on one kind node only.
- **Effort:** L.

### D5. Publish the operator duty list
- **Change:** ship the operations alerts and runbook (am/ops-rules @ dac9207: 25 rules, 301-line
  runbook), plus a one-page list of recurring duties:
  - enrichment refresh;
  - DLQ review;
  - backup restore drill;
  - Kafka retention headroom;
  - operator, Kafka and ClickHouse upgrades.
- **Why:** Druid migrants are leaving because of maintenance load, so state Sanzu's own load.
  Do not claim fewer hours than Druid: **not verified**.
- **Effort:** S.
