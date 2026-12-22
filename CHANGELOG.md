# Changelog

All notable changes to Sanzu. The version in [`VERSION`](VERSION) is the single source of
truth; the Helm chart's `version` and `appVersion` equal it (`make test-release` checks).
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/). How to cut a release: [docs/release-checklist.md](docs/release-checklist.md).

## [Unreleased]

- Fixed, exactly-once mode (unreleased): a partition hand-over could store rows twice. An old owner still writing, whose Kafka stream had a hole,
  claimed at another first offset than the new owner, so their tokens differed and ClickHouse kept both (1,005 rows in one fault run).
  - Tokens are now `<topic>:<partition>:d<YYYYMMDD>:g<gen>:u<n>:s<shard>of<S>` (for the generation design), `n` the unit index of the cell
    (partition, day, shard) in generation `gen`: the committed units of the generation must be exactly 1..N and the claim is sent at N; the sink never
    reuses an index it knows was used ([the residual on deletes without a raise](docs/delivery.md#residuals)) and never takes the smallest unused one (a hole holds). A stale writer lands on a used index and Keeper drops its INSERT ([docs/delivery.md](docs/delivery.md#how-it-works)).
    The sink holds (blocked `visibility`, WARN) when an insert outcome is unknown, evidence is missing, or its own rows are counted but not
    confirmable; after its own OK, while a committed part is on no answering replica, or while its lookup is incomplete (a replica or the whole shard silent) and
    Keeper has not vouched for it, this hold has no timeout (see Known limitations): a claim is sent only once every replica of its shard has answered or Keeper vouches.
  - Schema: column `sanzu_unit` on `flows_local` and `flows`, projection `prov_units` in place of `prov_bm`; migration `0215` for clusters that
    ran the pre-release `0203`. It does not materialize the projection: run
    `ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}' MATERIALIZE PROJECTION prov_units` by hand.
  - Migration `0216` sets `replicated_deduplication_window` (250000) and `replicated_deduplication_window_seconds` (3600) explicitly on
    `flows_local`, the three rollup locals and the two distinct-address sketch locals (`flows_distinct_5m_local`, `flows_distinct_1h_local`); the
    sink refuses to start below 250000 or unless all six tables hold equal values on every replica, naming the host and table. Never change them on
    one table without the others. A stack that already ran an earlier `0216` (100000) keeps that value and the sink refuses to start: run the six
    `ALTER TABLE sanzu.<t> ON CLUSTER sanzu MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600`.
    At 250000 the window spans at least 32 min up to 130 INSERTs/s per shard and the 1 h time window binds below 69/s; the INSERT rate per shard is
    at most about 117/s measured.
  - Span guard: the sink estimates, per table and shard, how long the count window keeps a record (from Keeper's record counters) and, below 16 min,
    counts instead of re-sending (an identical retry gives up and its rollups are counted unverified; a heal counts result `window_short`): nothing is
    stored twice, rollups may be short. New gauge `sanzu_sink_dedup_window_span_seconds{shard,table}` and alert `SanzuSinkDedupWindowShort`
    (warning under 32 min, critical under 16;
    [runbook](docs/operations-runbook.md#sanzusinkdedupwindowshort)).
  - Keeper memory: it holds up to 250000 records per table and shard, six tables, about 500 B each (0.75-2.4 GB per shard at the full window, reached only
    above 69 INSERTs/s per shard for an hour; about 50 MB at the lab rate). The chart's Keeper memory limit is raised from 1Gi to 3Gi (requests unchanged): it covers the baseline up to 4 shards and the one-shard worst case; at the worst case 2 shards need 4Gi and 4 shards 6Gi, and Keeper refuses writes at 0.9 x its limit (INSERTs fail, nothing is stored twice; no Keeper-memory alert yet), see [deploy/helm/README.md](deploy/helm/README.md#memory).
  - Distinct-address sketches and the deduplication windows. `flows_local` feeds five materialized views: the three rollups and the sketches
    `flows_distinct_5m_local` and `flows_distinct_1h_local` (0211). 0211 gave the sketches the same count window as raw
    (`replicated_deduplication_window = 100000`), but the time window was the server default on all six tables, and the sink checked neither the
    sketches' settings nor their records: its start-up check read only `flows_local`'s count window, and its rollup checks covered the three
    rollups only. A table deduplicates an INSERT's block against its own records and evicts them relative to its own newest record, by its own
    cleanup thread (every 30-300 s), so near a window's edge, for up to about 5 minutes, raw and a sketch can disagree about a token. A day-spanning
    INSERT also writes two records in raw but one in the monthly `flows_distinct_1h_local`, so under a binding count window (above about 28
    INSERTs/s per shard) their count edges drift apart. A send under a token used before then reaches raw and a sketch differently. On main, three
    paths send under a used token: an identical retry (at most `identical_retry_timeout`, 10 min, after the first attempt); a rollup heal's identical
    re-send (parts younger than 10 min); and a replay of a claim whose rows were deleted (`ALTER DELETE`, `DROP`/`TRUNCATE PARTITION`, a lost part)
    under the same first-offset token, at any age inside the window. The first two reach an edge only if the count window spans less than about 15
    minutes (over about 107 INSERTs/s per shard); only the third meets the time edge at normal rates.
    - Where raw deduplicates and a sketch stores (the sketch's record gone, raw's alive), the sketch receives the rows again; when the claim then
      moves to a new token, raw and every view store them and the sketch receives them once more. `uniqCombined64` states merge idempotently for
      the same addresses, so a double push to a sketch is harmless (unlike a `SummingMergeTree` rollup, which counts it twice).
    - Where raw stores and a sketch deduplicates (raw's record gone, the sketch's alive), the sketch misses that push. That is harmless if the
      sketch still holds the rows' addresses from their first push (a `DELETE` on raw does not touch the views' tables); the sketch is low only
      when the operator also removed the sketch's rows, e.g. a day cleared everywhere and replayed.
    - 0216 sets both windows explicitly and equal on all six tables (count 250000, time 3600 s). The sink now reads the views' targets from
      `system.tables` and refuses to start unless they all hold equal values on every replica. The count-window span guard reads the
      records of all six tables. With the generation design an index the sink knows was used is never reused, so no send depends on a record at a window's edge.
  - Generations (nothing here is verified): new replicated table `sanzu.sink_generation(gen UInt32, usable_from DateTime, at, reason)`, one
    Keeper path for all shards, append-only; `gen` is the unix time of the raise, no row means 0. `sanzu_unit` is now `UInt64` = `gen<<32 | n+1` (0203
    and 0215 change the column type; the sink refuses to start on `UInt32`, so a dev stack that ran the earlier 0215 must change it). Every lookup reads the
    generation, nothing is sent before `usable_from`, and rows of older generations count as stored. An operator raises the generation after any manual change
    to raw or a rollup (delete and replay, restore, lost replica): The raise script is `clickhouse/raise_generation.sh` (`--docker` or `--helm`, `--reason`, `--wait-minutes`; refuses unless Connect and the DLQ replay are at 0), and `clickhouse/verify_rollups.sh` checks raw against all five view targets per replica, hour and exporter, read-only. If the raise is forgotten the sink holds with
    gauge reason `unit_missing` (`SanzuSinkPartitionBlocked`) instead of storing anything. 0.1.1 rows have unit 0 and are ignored. See the
    [backfill procedure](docs/operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill).
  - Hold reasons (from the sink build): `generation` (before `usable_from`, or a generation seen but not yet visible), `unit_missing` (shown after
    30 s and only once Keeper vouches; `visibility` before that), `unit_history`, `identity` and `visibility`. New heal result `old_generation` and counter
    `sanzu_sink_window_reads_total{kind}` (`units`, `units_partial`, `stats`, `edges`). Rows mode without provenance also carries `:g<gen>`, read once at
    start-up. A hole in units 1..N holds with `unit_missing` too.
  - Exactly-once sink: a row older than raw's DELETE TTL minus 2 days (never less than 60 hours) goes to the DLQ with the reason `expired`, counted by
    `sanzu_sink_expired_rows_total` (also `sanzu_sink_raw_ttl_seconds`, `sanzu_sink_row_age_limit_seconds`). Keep raw for at least 108 hours (4.5 days): with a
    shorter TTL ingest can stall, and the sink warns at start-up. 
  - `sanzu_ingest` needs `error` on `system.part_log` and `event_time` on `system.query_log` (the chart and compose grant both; a custom user
    needs them; Connect names the missing grant); in exactly-once mode Connect refuses to start without it, or without the column and
    projection.
  - New condition: raise the generation before replaying rows you deleted from raw or a rollup, as the
    [backfill procedure](docs/operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill) says.
  - Redpanda Connect 4.121.0's `kafka_franz` rebuilt the tracker of a revoked partition and committed for a partition it had lost. The Sanzu
    build patches it (pinned by version and sha256; upstream issue written, not filed). A revoke between the poll returning and the generation
    read is still missed. Bento 1.23.0's `kafka_franz` has the same bug (source reading) and is not patched.
  - **Upgrading (every upgrade to this version, also from 0.1.1):** **step 1: finish (or stop and complete) any DLQ replay** and delete its Job or container.
    Plain DLQ-replay rows (rows mode without provenance) now carry the generation in their token (`<token>:g<gen>`, read once at start-up; Connect holds
    until `usable_from`), so a replay whose INSERT by the old version had an unknown outcome gets a new token after the upgrade and a row it stored could be stored
    again; it has no Kafka position, so neither the provenance audit nor `SanzuProvenanceDuplicates` shows it, and the rollups count it twice as well.
    Step 2: scale Connect to 0 (a rolling update would mix old and new tokens and can duplicate). Then upgrade.
    A cluster that ran the pre-release exactly-once sink also applies `0215` and `0216` and materializes `prov_units` at a quiet time before it starts Connect
    ([steps](docs/delivery.md#upgrading-a-cluster-that-ran-the-pre-release-exactly-once-sink)). A fresh install needs none of this; an upgrade
    from 0.1.1 needs no manual materialize. On a cluster that ran the pre-release exactly-once sink, alert routing or silences on the `reason` label of `SanzuSinkPartitionBlocked` must be changed: the label is gone from the alert.

  - **A cluster that ran the pre-release exactly-once sink:** right after its upgrade `sanzu_sink_rollups_unchecked_total` can rise once for INSERTs of the old version that are less than 10 minutes old: their query ids do not say which rows they carried, so the sink re-sends them where needed but cannot prove that the rollups are right; compare the hours that the WARN names.
- Fixed, exactly-once mode (unreleased): a failed INSERT was sent again although another writer's rows held its unit by then. Raw dropped it, a rollup
  could take it, and its rows were counted twice there (2,323 in one fault run; raw was exact). The sink now asks raw before every retry and, if the unit
  is another writer's, looks up again instead. Two INSERTs that are on their way at the same moment can still do it, counted as `other_insert` ([docs/delivery.md](docs/delivery.md)).
- Fixed: valid records with a protobuf tag padded to 10 bytes (a non-minimal encoding the spec allows) went to `flows-dlq` with
  `hyperpb: ... variable length integer overflow`. `sanzu_protobuf_check` now re-encodes, with the official runtime, every valid
  record that has a non-minimal tag or length anywhere Connect's decoder reads, whatever `drop_large_unknown_fields` says
  (minimal tags and lengths, unknown fields left out; no output uses them). Rows are unchanged; `sanzu_raw` and DLQ payloads keep
  the original bytes. Tags of 2 to 9 bytes decoded before and still do. Replay such records with
  `make dlq-replay ARGS="--class '^decode'"` (`--dry-run` first). New counter
  `sanzu_protobuf_reencoded_total{reason="overlong_varint"|"large_field_number"}`.
- Alert `SanzuFlowNativeFallback` (warning, 10 minutes): stored flows keep taking the Bloblang path (6.9x the Connect CPU per
  stored row): reason `enum`, `metadata`, `data` or `data_file` at any rate, or `decode` beyond the malformed records sent to
  `flows-dlq`. Runbook section and a Pipeline health row "Connect hot path" (fallbacks and re-encodings by reason).
- k3s load kit: node CPU steal per run (INVALID verdict above 5 %), CPU per stored row and a replica-scaling driver (`loadtest/k8s/p3.sh`).
- Benchmarks: the k3s lab's ceiling at a 50,000 flows/s target (`docs/benchmarks/k8s-lab-ceiling.md`): 50k is not reachable on that lab. It stores 8.6k rows/s with the loader running and 14.1-14.6k rows/s from a backlog, the same with 2, 4 or 6 Connect replicas, under 17-47 % CPU steal. The limit is hypervisor CPU, driven by ClickHouse's per-part cost on 2 shards x 2 replicas (1,073-2,120 CPU-us per row at 8.6-14.6k rows/s, 3,930 at 4.5k: mostly a per-part cost; Connect 70-142). goflow2 took 50k flows/s of NetFlow/IPFIX into Kafka with 0 drops. Includes a per-part cost breakdown and ranked levers (not implemented).

Operations monitoring (Kafka lag in records and time, retention headroom, 23 operations alerts and the
"Sanzu operations" dashboard) and accuracy guards: the collector's decode queue is bounded, Connect's ClickHouse insert settings are
pinned and fault-tested, rollups are reconciled against raw flows, and every raw flow records the
Kafka record it came from. Delivery into ClickHouse is exactly-once for raw flows by default; the 0.1.x
at-least-once pipeline stays as a selectable mode ([docs/delivery.md](docs/delivery.md)).
Raw flows move to a cold disk after 3 days, and heavy searches get their own query lane; both are tested
on a Docker stack, and the Helm chart was installed on kind (single node).

### Added

- **A check over all shards for records stored more than once** (exactly-once, unreleased; migration 0220, table `sanzu.provenance_cross_shard`). The check of migration 0204 compares within one shard, so it does not see a record that is once on each of two shards. Every 15 minutes the replicas of shard 1 compare all shards over the same hours; `SanzuProvenanceDuplicates` has a second rule with `kind="cross_shard"` (critical, one alert for the cluster) and the new metric `sanzu_provenance_cross_shard_copies`. `SanzuProvenanceCheckStale` covers both checks. `sanzu_metrics` has a new grant, SELECT on `sanzu.provenance_cross_shard` (a `users.d` change, and the chart's `chi.yaml`): a cluster that manages its own users must add it. Cost with 2 shards x 2 replicas at 8,000 rows/s: one run reads about 115 million rows per comparing replica (computed; about 10 to 14 s of 2 threads, estimated from a narrow-table test, not measured on a real stack).

- **Native hot path** (`sanzu_flow`, [docs/enrichment.md](docs/enrichment.md#pipeline-forms)), the new default:
  one Go processor in the Sanzu builds of Connect and Bento decodes, normalizes and enriches each record and writes
  the row. Connect CPU per stored row: 67 CPU-µs against 464 for the Bloblang form (6.9x less), exactly-once at 8,000
  flows/s on the Docker load-test stack, same host state (docs/benchmarks/connect-profile.md); mallocs per row 145
  against 1,510. (The processor alone, in-process `BenchmarkPipeline` on the golden records: about 19 against 183 µs per
  flow on 1 core.) Rows, `enrich_missing` flags, `sanzu_enrich_*` metrics and DLQ records are the same
  byte for byte: a golden test for both forms, a differential test (fleet data, every field and enum, address
  lengths, missing, zero and max values, broken and unusual data files) and a fuzz test check it in `make test`.
  A record it does not model exactly (6 of the 2,044 golden records that fail decode, 5 with a bad address
  length) is handed to the Bloblang form unchanged; `sanzu_flow_fallback_total{reason}` counts them.
  `CONNECT_PIPELINE=bloblang` (Docker) or `connect.pipeline.mode: bloblang` (Helm) selects the Bloblang form,
  for a Bloblang processor of your own in the hot path. A broken data file no longer costs 5-300 ms of CPU per
  flow in the native form (the Bloblang form still tries to build the processor for every flow).
  Under `CONNECT_PIPELINE=native` (`connect.pipeline.mode: native`) the `sanzu_enrich_*` series of the four
  processors carry `label="flow_native"` and that resource's `path` instead of the Bloblang form's per-step
  `label`/`path` values: aggregate them by `processor` (every shipped rule and dashboard does;
  `tests/enrich_metric_labels.py` in `make test` keeps it so).
- **Exactly-once delivery into raw** ([docs/delivery.md](docs/delivery.md)), the new default
  (`connect.delivery: exactly-once`, Docker `SANZU_DELIVERY`). Connect cuts each partition into blocks with a
  gapless sequence, looks up which (partition, offset) pairs ClickHouse already holds (projection `prov_units`,
  migration 0203; about 0.007 bytes per row) and inserts only the rest, one claim (rows of one day) per INSERT with a
  deterministic `insert_deduplication_token`; an unknown outcome is retried identically, which also heals rollups
  after a failed materialized-view push. Raw holds each record once across Connect kills, lost replies, replica
  process crashes, rebalances and replays while the row is in raw (not across a power loss or host crash of a ClickHouse server: see Known limitations); rollups are exact except after an in-ClickHouse
  materialized-view write failure (then short), or that combined with a same-unit-index race (then short or over):
  counted when the sink can see it, reported by the reconciliation, and fixed by a rebuild from raw after the
  provenance audit shows raw is clean. Conditions and what is not
  covered: docs/delivery.md. The fault evidence is in docs/benchmarks/insert-faults.md#exactly-once-mode (2026-12-15: the cited runs show the rebalance join and stall, not a leave with unfinished work; `midnight-alt` and `zombie-late` with a fast second writer are not shown, `replay-late` and some `rebalance-stall` runs are weak; Kubernetes shows exact counts, not a Keeper loss in the middle of an INSERT; the note in insert-faults.md lists them, results pending); throughput
  and CPU against at-least-once in docs/benchmarks/exactly-once.md: at 8,000 flows/s both modes keep up, exactly-once uses about 40 %
  less Connect CPU and about twice the ClickHouse CPU per row (about +5 % in total); at a 50,000 flows/s target both stop at
  about 18,000 rows/s (at-least-once limited by Connect CPU, exactly-once most likely by ClickHouse: its INSERT replica was
  CPU-throttled in 98-100 % of periods in the later profile runs, docs/benchmarks/connect-profile.md). The single-block INSERT makes a 50,000-row INSERT about 28 % slower and halves its memory.
  - A stop of Connect during an INSERT of unknown outcome no longer leaves the rollups short uncounted. A graceful stop keeps
    the identical retry (`shutdown_timeout` 45 s; compose `stop_grace_period` and Helm `terminationGracePeriodSeconds` 60 s).
    After a hard stop the next owner heals: for rows stored in a part younger than `identical_retry_timeout` that it did not
    send, it recovers the original token from `system.query_log` (via `system.part_log`) and re-sends the identical INSERT
    when it can prove the exact row set; otherwise it counts `sanzu_sink_rollups_unverified_total` and
    `sanzu_sink_rollup_heals_total{result}` with a WARN. When the creating INSERT's rollup parts are all in `system.part_log`
    (`rollup_tables` option of the sink) the pushes happened and the result is `mv_ok`, nothing counted. A heal read that fails 3 times
    counts `no_log`; a block number used twice (a re-created table) counts `rowset_mismatch`. A merged part heals exactly too (migration 0205,
    `enable_block_number_column`); only parts merged before 0205, or whose rows were deleted, are counted. A part (or merge or mutation source) with no creating event in
    the logs is skipped only when Keeper's deduplication records prove it older than `identical_retry_timeout`, else counted (`no_log`); for about
    12 minutes after a ClickHouse replica crash this can count with nothing short (lost log rows): the rollup reconciliation confirms. Needs `system.part_log` and `system.query_log` enabled and column grants for
    `sanzu_ingest` (users.xml, chi.yaml); without them the heal counts (`no_log`) and never blocks ingestion (`error` on `part_log` is required: see above). Connect refuses to
    start if the deduplication window in seconds is below twice
    `identical_retry_timeout`. The sink sends the settings that exactly-once depends on with every INSERT; it refuses to start
    when the profile forbids one, or when a server has no `system.query_log` or `system.part_log`
    ([delivery.md](docs/delivery.md#conditions)).
  - Every sink INSERT is parsed as one block (`input_format_parallel_parsing=0`, `max_insert_block_size=1048576`,
    `max_insert_block_size_bytes=0`, set per query): on ClickHouse 26.8 an HTTP INSERT body over 10 MiB is parsed in chunks
    with a per-chunk deduplication id, which would let two writers' same-token INSERTs with different rows both be stored.
  - `connect/pipeline.yaml` is exactly-once; the 0.1.x pipeline is `connect/pipeline-at-least-once.yaml`. Both need the
    Sanzu Connect image.
  - New Helm values `connect.delivery`, `connect.blocks.{count,period,fetchMaxBytes}`,
    `connect.sink.{maxRows,identicalRetryTimeout,visibilityTimeout,settle,maxInFlightRows,claimConcurrency}`;
    `connect.pipeline.inputBatchCount` and `inputBatchPeriod` are removed and fail the render. Render checks: checkpoint
    limit at least `maxRows` + `blocks.count`, enough `max_in_flight`, `retentionHours` + 24 h below the 15-day raw TTL.
  - Migration 0203 raises `replicated_deduplication_window` to 100,000 on `flows_local` and the rollup tables and
    re-creates `sanzu.flows` with sharding key `kafka_partition + kafka_offset`; migration 0204 adds
    `sanzu.provenance_check` (duplicate pairs per hour, refreshable view every 15 minutes, kept 30 days); migration 0205
    sets `enable_block_number_column = 1` on `flows_local` (`_block_number` persisted per row, +0.17 % compressed size) so the sink can
    heal the rollups of a part an interrupted INSERT left short, even after the part was merged.
  - Metrics `sanzu_sink_*` and `sanzu_block_*`; alerts SanzuSinkPartitionBlocked, SanzuSinkUnverified,
    SanzuSinkRollupsUnchecked, SanzuSinkConfigError, SanzuSinkForeignOffsets, SanzuProvenanceDuplicates, SanzuProvenanceCheckStale, each with a
    runbook entry; `SanzuRollupMismatch` has a new triage (audit first).
  - docs: [schema](docs/schema.md) (what exactly-once needs, deleting raw rows with `ALTER TABLE ... DELETE`),
    [DLQ replay](docs/dlq-replay.md), [rollups](docs/rollups.md), Helm README.
- **Tiered raw retention** (migration `0213`, [docs/benchmarks/tiered-retention.md](docs/benchmarks/tiered-retention.md)):
  raw flows stay 3 days on the ClickHouse data disk, then move to a `cold` disk (storage policy
  `sanzu_tiered`); deletion stays at 15 days. Docker and the Helm chart are wired; on Helm,
  `clickhouse.coldStorage.enabled` (default `false`: a directory of the data volume) chooses a second
  volume. On Helm: installed on kind (single node;
  [results](docs/benchmarks/results/20261210T012013Z-T13-helm-kind.txt)): the upgrade from 0.1.1 lost no row in raw or
  the rollups and a fresh install with the second volume worked; several nodes or shards, a real storage driver (`fsGroup`), Helm 3, `existingSecret`, switching `coldStorage` and moves by TTL over days were not tested.
  On a Docker stack `make test-tiered-retention` passes on a fresh stack
  ([results](docs/benchmarks/results/20261209T224047Z-T13-stack-tests.txt)) and so does the upgrade from a stack without `0213`/`0214`, with
  identical raw and rollup totals and no unfinished mutation ([results](docs/benchmarks/results/20261209T224047Z-T13-upgrade.txt)). Deletion at
  day 15, a full disk and speed were not tested.
- **Query lanes** ([docs/benchmarks/query-lanes.md](docs/benchmarks/query-lanes.md)): a second ClickHouse
  user `grafana_forensics` (profile `forensics`) and Grafana data source **ClickHouse (forensics)** with
  their own time (600 s), memory (800 MB per query, 1.2 GB for all of them), thread (4) and concurrency (4) limits (Docker values), used by
  Raw flow search. Dashboards run at a higher query priority. Helm:
  `clickhouse.forensicsLimits` (default 600 s, 2 GB per query and 4 GB for all of them, 4 threads, 4 queries), `clickhouse.queryCache`
  (512 MiB per replica) and the Secret key `forensics-password`; installed on kind (single node;
  [results](docs/benchmarks/results/20261210T012013Z-T13-helm-kind.txt)): both data sources answered as their users; the limits and the
  cache were not exercised there.
- **Dashboard query cache**: queries of the `grafana` user are cached in ClickHouse for 60 s, so a
  dashboard answer can be up to 60 s old. `make test-query-cache` checks that bound on a Docker stack
  (largest observed age of a missed row 59.64 s in two consecutive passes; not run on Kubernetes).

- **Enrichers** ([docs/enrichers.md](docs/enrichers.md)): add columns from sources outside the flow,
  through a Go SDK or a small HTTP protocol (`remote`), cached inside Connect. Three ship, all off by
  default: `netbox_device`, `netbox_interface` (NetBox 4.x) and `customer` (a CSV file or URL of
  customer prefixes). New columns (migrations `0300`-`0302`, additive) and `enrich_missing` flags
  `<name>`, `<name>:unavailable`, `<name>:stale`. `sanzu-enrich` scaffolds, tests and previews an
  enricher; `make enrichers-gen` writes every file derived from it, including its Compose variables and
  a disabled Helm values block. `make test-enrichers-newcomer` checks that a new enricher passes
  `make check` with no other file edited.
- Helm values `enrichers.*`, `connect.goMemLimit`, `connect.extraCaSecrets`, `connect.enrichSnapshots`;
  Docker `make up-enrichers` (with a NetBox test double); alerts in
  `prometheus/rules/sanzu-enrichers.yaml`; `make test-enrichers-e2e`.
- **Rollup reconciliation**: every 15 minutes each ClickHouse replica compares flows, bytes and
  packets of `flows_local` with `flows_1m`, `flows_5m` and `flows_1h` per closed hour (the last 3
  closed hours, one rotating older hour, every hour again 48-49 h after it ends so late data within
  Kafka's 48 h is covered, and hours still differing within 6 days) and records the
  result in `sanzu.rollup_reconcile` (migrations 0201 and 0202, refreshable view
  `sanzu.rollup_reconcile_mv`, kept 30 days). Alerts `SanzuRollupMismatch` (the two newest checks
  show the same non-zero difference) and `SanzuRollupReconcileStale` (no check for 1 h), from the
  new `clickhouse-rollup-reconcile` scrape (Docker, and an endpoint on the Helm ClickHouse
  PodMonitor); `sanzu_metrics` may read `sanzu.rollup_reconcile`. docs/rollups.md: how to rebuild
  a rollup hour from raw without double counting. `make test-rollups` checks that a deliberate
  double count is recorded as a mismatch; promtool tests cover both alerts.
- **Provenance**: every raw flow records the `flows-raw` record it came from (`kafka_partition`,
  `kafka_offset`; migration 0200, about 1.8 bytes per row on load-test data; rows stored before it
  read as 65535 / 2^64-1). `clickhouse/audit/provenance.py` reports duplicate rows and missing
  offsets for a time window, and Pipeline health has a collapsed *Provenance* row. What the audit
  can and cannot see (nothing before Kafka, window edges, expired data): docs/schema.md.
- `flows-dlq` records carry a `sanzu_source` header (`topic:partition:offset` of the original record).
- **Insert fault injection** (`make test-insert-faults`, docs/benchmarks/insert-faults.md): kills
  and pauses Connect, ClickHouse and Keeper during inserts, then compares the
  acknowledged marker IDs with the stored IDs, and expected flows/bytes/packets with raw and each
  rollup; also replays after a lost reply, with different batch boundaries and outside the dedup
  window, checks that no offset is committed before ClickHouse acknowledges (`connect-kill-ch-down`,
  shown to fail with an early-committing pipeline), and runs the provenance audit and the
  reconciliation after each fault. Rollups are compared with raw per exporter and minute bucket.
- `make test-provenance` (stack: provenance per row, the audit finds injected duplicates and gaps,
  a row with an unknown column is held, not dead-lettered) and `make audit-provenance ARGS=...`
  (the audit on the running Docker stack). `make test` also runs `tests/provenance.py --static`.
- Grafana dashboard **Sanzu operations** (uid `sanzu-operations`). The top row shows whether the pipeline is
  keeping up: age of the oldest unconsumed record, keep-up ratio, catch-up ETA, retention headroom, data
  freshness, collector loss and firing alerts. Rows below cover Kafka lag per partition, the consumer group,
  brokers and disks, Connect, ClickHouse and the collector.
- Operations recording rules (`prometheus/rules/sanzu-ops-recording.yaml`, `sanzu-ops-retention.yaml`):
  - Kafka lag in records and in time. Time is estimated from the offset history, with a lower and an upper
    bound; the rules are generated by `prometheus/tools/gen_lag_ladder.py`.
  - Keep-up ratio, catch-up estimate, retention headroom, partition skew and stalled partitions.
  - Disk, freshness, collector-loss and Connect CPU series.
- 23 operations alerts (`prometheus/rules/sanzu-ops-alerts.yaml`): consumer backlog and data-loss risk,
  Kafka brokers, disks, ClickHouse inserts and replication, and end-to-end freshness. Each alert links to
  its own section in [docs/operations-runbook.md](docs/operations-runbook.md), which also explains how to
  read the lag estimate.
- The retention alerts need Prometheus to keep at least 42 h of history for the default 48 h retention
  (the smallest lag-ladder step above three quarters of the retention). `SanzuPrometheusHistoryTooShort`
  fires while it keeps less (for example after a new Prometheus, or when retention size cuts the history),
  or when Prometheus does not scrape its own metrics, so those alerts are never blind without notice.
- New scrape jobs (`prometheus/scrape.d/ops.yaml`):
  - `kafka-broker`: the JMX exporter on the Docker broker, with the same rules as the chart.
  - `kafka-disk`, `keeper`, and `clickhouse-ops` (newest row time, parts per partition, bytes per table).
  - A Helm PodMonitor for `clickhouse-ops`, rendered only while the operations rules or the operations
    dashboard are enabled.
  - Connect exports process and Go runtime metrics.
- New Helm values `monitoring.prometheusRules.ops.enabled` and `grafana.dashboards.operations.enabled`
  (default `true`). The operations retention rule follows `kafka.topics.flowsRaw.retentionHours`.
- Kafka lag drill, `make lag-drill` (about an hour, not in the suite; it replaces this checkout's Docker
  stack, `down -v` like `make down`). It slows and then stops Connect until Kafka deletes unread records,
  restarts it, and checks the order and recovery of the lag alerts and the age estimate against real record
  timestamps. Its assertions fail on altered recordings. Method and a recorded run are in
  [docs/benchmarks/lag-drill.md](docs/benchmarks/lag-drill.md).
- Tests:
  - promtool unit tests for the new rules and alerts.
  - `tests/ops_rules_mutation.sh`: breaks each alert in turn and requires a failing test for each
    change: an alert that never fires or always fires, each threshold moved by 10 % or by a factor of 2,
    and each hold time doubled or halved.
  - `gen_lag_ladder.py --check` and a static check of the operations dashboard run in
    `make test-monitoring-rules`; a live check of every panel runs in `make test-monitoring`.
  - Helm render checks `tests/helm/assert_ops.py` and `assert_ops_scrape.py` (with values cases
    `ops-disabled`, `ops-retention`, `ops-rules-only`, `ops-dashboard-only`) run in `make test-helm`.
- **Sampling error on dashboards** ([docs/rollups.md](docs/rollups.md#sampling-error)): Top talkers
  tables show `±% bytes (95%)` and `±% packets (95%)` next to every scaled value; Traffic overview has
  error stats next to Total traffic and Total packets, a "Sampling error by exporter" table and a
  "Sampling error per bucket" time series. Model: random packet sampling. The packets interval is
  exact in expectation for any mix of sampling rates; the bytes interval is an upper bound using the
  largest packet size (hidden dashboard variable `max_packet_bytes`, default 1522; set 9216 for jumbo
  frames). Cells with fewer than 50 sampled packets show `too few samples`. Cells whose rows have
  no known rate show `unknown rate` (not `unsampled`, which needs rate 1), and the ±% of a cell that
  also holds rate-0 rows carries `(excl. unknown rate)`. Deterministic 1-in-N sampling is covered
  when the traffic is not periodic at the sampler's period (simulated coverage 0.944-0.992). Not covered: traffic phase-locked to the
  sampler, rate-0 rows, flow sampling, exporter or UDP loss, top-N selection bias. The bytes bar is
  about 1.3 times the exact width on a typical mix and about 2.7 times on small-packet traffic.
  A seeded Monte Carlo with known truth (`tests/sampling_error.py --static`, in `make test`) measures
  packets coverage 0.940-0.957 and bytes coverage 0.941-1.000 over 25 scenarios;
  `make test-sampling-error` checks the panel SQL against the formula on `flows` and every rollup.
- **Realistic-cardinality load generator** ([loadtest/README.md](loadtest/README.md#realistic-cardinality-zipf-mode)):
  `LOADTEST_CARDINALITY=zipf` draws src/dst addresses, ports and (src_as, dst_as) pairs per flow from
  Zipf-like rank laws with configurable distinct counts and skews (`LOADTEST_SRC_ADDRS`,
  `LOADTEST_AS_PAIRS`, ...), through the same loader → Kafka → Connect → ClickHouse path.
  Populations are fixed by the seed; `loadtest/cardinality_check.py` (run by the report) compares
  `uniqExact` per field with the expected distinct count for the stored rows (±3 %). Pool mode
  (the default) is byte-identical to before. `tests/loadtest_gen.py` (in `make test`) checks the
  sampler against its exact pmf, the value mappings, seed determinism, and that the loader's Bloblang
  draws equal the Python reference.
- **Distinct addresses beyond 15 days** ([docs/rollups.md](docs/rollups.md#distinct-addresses-beyond-15-days-sketch-tables),
  [docs/benchmarks/distinct-sketch.md](docs/benchmarks/distinct-sketch.md)): `flows_distinct_5m` (30 days, see `0214` under Changed)
  and `flows_distinct_1h` (365 days, migration `0211`) keep `uniqCombined64(14)` states of the source and
  destination addresses per bucket, exporter, interface pair and boundary pair. Traffic overview shows
  "Distinct source addresses", "Distinct destination addresses" and a per-bucket series, each labelled
  `estimated; RMSE 1.0 %, max 2.9 % (40 seeds + zipf data)` (measured against `uniqExact` over 40 seeds and the shared zipf dataset, which gives the 2.9 % max; cardinalities
  1,000 to 1,000,000; exact below about 1,000 addresses per row). The margin is thin (worst RMSE
  0.963 %; the measurement is deterministic, but other or more seeds could land above 1.0 % and pick precision 17). Limits: new rows only, no backfill; with sampling the value is
  a lower bound of the hosts; a row costs up to 2 x 12.3 KB; the two views add about 48 ms CPU (+16 %,
  spread +-30 %, loaded host) per 50,000 inserted rows; not covered by the reconciliation; Connect rows/s
  with the views is not measured here. `make test-distinct-sketch`.
- **Raw flows searched by address** ([docs/rollups.md](docs/rollups.md#searching-raw-flows-by-address),
  [docs/benchmarks/addr-lookup.md](docs/benchmarks/addr-lookup.md)): bloom_filter skip indexes
  `src_addr_bf` and `dst_addr_bf` on `flows_local` (`bloom_filter(0.01)`, granularity 4, migration `0212`;
  1.39 B/row for the pair = 3.7 % of `flows_local`; INSERT CPU +0.8 % per 50,000 rows). On 102M rows over
  15 days an exact rare address used 363 ms of CPU instead of 10,816 ms; the Raw flows dashboard now adds
  an exact-address conjunct, results unchanged. **Equality only:** CIDR searches (x1.04) and busy hosts
  (x0.97) are not helped and still scan the time range. The migration's `MATERIALIZE INDEX` runs as a
  background mutation on every replica and is not waited for (watch `system.mutations`); until it
  finishes, existing parts answer as before, only slower. Wall-clock p50/p95 under concurrency was not
  measured.
- **Rollup ratio and bytes per flow measured** ([docs/rollups.md](docs/rollups.md#sizing-rows-and-disk-per-flow),
  [docs/benchmarks/rollup-ratio.md](docs/benchmarks/rollup-ratio.md),
  [docs/benchmarks/storage.md](docs/benchmarks/storage.md); scripts `loadtest/study/dataset.sh`,
  `rollup_ratio.py`, `bytes_per_flow.py`). On 3,000,000 zipf flows the rollups hold 0.93 to 0.97 rows per
  raw row (0.998 at 60,000 flows per bucket); a raw flow costs 38.6 bytes and a rollup row 16.0 / 14.5 /
  13.8 bytes (1m / 5m / 1h), so the three rollups together cost 43.3 bytes per raw flow. Worked sizing per
  replica: 0.59 TB at 1,000 flows/s, 5.7 TB at 10,000, 27.8 TB at 50,000 (the larger rates include fitted
  extrapolations). **These are upper bounds for the independent-dimension zipf generator, not forecasts:**
  a synthetic correlated model gives 0.38 to 0.77 rows per raw row at 3,000,000 flows. Measure your own
  ratio before sizing. **Per-column codecs are not adopted (no migration 0210):** four candidates save
  15.1 to 27.0 % of `flows_local` but raise the dashboard query CPU by 10 to 36 % (limit 5 %) and INSERT
  CPU by 3 to 16 % (limit 10 %); the IPv6-only `ZSTD(3)` saves 11.5 %. The sketch tables cost 10.4 to 12.2
  bytes per raw flow covered where measured (300,000 to 3,000,000 flows per bucket); extrapolated per
  replica, up to 9.6 GB/day for `flows_distinct_1h` and up to 45 GB/day for `flows_distinct_5m` at 50,000
  flows/s (upper bounds, not forecasts).
- **Prefix talkers rollup: evaluated, not kept** ([docs/benchmarks/prefix-talkers.md](docs/benchmarks/prefix-talkers.md)):
  a 1-hour rollup by /24 (/48) prefix pair would be about 21 % of `flows_local`'s bytes per day at 50,000
  flows/s (extrapolated; threshold 5 %). No table or panel was added.
- **Docs site: "Coming from Apache Druid"** (`pubhtml/druid/`): a comparison with Druid and Imply,
  a step-by-step move of a Druid NetFlow setup, and what you lose or is still missing, from the
  signed-off study in `docs/research/druid-v2/`, refreshed for the work merged since 0.1.1.

- **Grafana exposure on Kubernetes**: `grafana.service.nodePort` pins the node port (NodePort / LoadBalancer only,
  30000-32767, refused with ClusterIP) and `grafana.ingress` renders an optional `networking.k8s.io/v1` Ingress
  (Traefik-compatible, TLS block with `tls.secretName`; `GF_SERVER_ROOT_URL` derived from the host unless set).
  Production guidance in deploy/helm/README.md "Grafana access" (SSO or an auth proxy in front, no admin login over
  plain HTTP on an untrusted network).
- **Production values and checklist**: `deploy/helm/examples/production-values.yaml` (10,000 flows/s, exactly-once,
  2 shards x 2 replicas, monitoring, backups, Grafana Ingress with TLS; 50,000 flows/s as commented, extrapolated
  overrides), every size cited to a measurement; Kafka storage from ~110 bytes per `flows-raw` record measured on the
  k3s lab. deploy/helm/README.md "Production checklist"; `tests/helm/assert_production.py` checks the render.
- **Connect restarts are diagnosable**: every exit Sanzu causes logs one `sanzu_exit: reason=... code=N` ERROR line and
  writes it to `/dev/termination-log`, including the engine returning without a stop signal (an input that closed,
  which stock Connect logs only at INFO); the Helm Connect container has `terminationMessagePolicy:
  FallbackToLogsOnError` and a startupProbe (5 min) before liveness. New alert `SanzuConnectRestartLoop`
  (`changes(process_start_time_seconds{job="connect"}[15m]) > 2`, no kube-state-metrics needed) and a runbook section
  with every exit code. The fault harness reports Connect exits it did not cause. The restart loop of one earlier
  fault run was not reproduced (two warm runs of its four faults, a consumer-group delete, a Kafka broker restart:
  every Connect exit was one the harness caused); its cause is unknown
  ([insert-faults.md](docs/benchmarks/insert-faults.md)).
- **Backups proven on Kubernetes**: the backup CronJob ran against an in-cluster S3 store (SeaweedFS 4.57, lab manifest
  `deploy/helm/examples/lab/seaweedfs-s3.yaml`) on a 2 shard x 2 replica k3s cluster, and the backup was restored into a
  scratch database (own Keeper path, `allow_different_table_def=1`): restored `flows_5m` / `flows_1h` equal the source
  rollups and the raw count on every replica ([docs/benchmarks/k8s-backup.md](docs/benchmarks/k8s-backup.md)).
  deploy/helm/README.md "Backups" has the S3 setup, an on-demand backup and the tested verification recipe; the
  TRUNCATE + RESTORE procedure for live tables is documented but was not run on live tables.
- **Monitoring proven on Kubernetes**: kube-prometheus-stack 96.2.1 on a 3-node k3s cluster selects the chart's monitors
  and rules (`monitoring.labels: {release: kube-prometheus-stack}`); every Sanzu scrape job UP, every rule group
  healthy, both Prometheus dashboards populated, `SanzuSinkConfigError` and `SanzuKafkaLagTimeHigh` fired and resolved
  in controlled tests ([docs/benchmarks/k8s-monitoring.md](docs/benchmarks/k8s-monitoring.md)); install steps in
  deploy/helm/README.md "Monitoring hooks".
- **Collector producer that rides out a Kafka broker restart** ([goflow2/README.md, Producer](goflow2/README.md#producer),
  [docs/benchmarks/goflow2-producer.md](docs/benchmarks/goflow2-producer.md)): the chart and the Docker stack run a Sanzu build of
  goflow2 v2.2.7 (`images.goflow2`, default `ghcr.io/metajar/sanzu-goflow2`, `make goflow2-image`) with a patch that adds producer
  flags and moves to IBM/sarama v1.62.0. Defaults (`goflow2.producer.*`): acks=all, idempotent producer with one in-flight produce
  per broker, produce and metadata retries of 600 x 100 ms (against a refusing broker a flow was given up only after about
  3 minutes: sarama runs several ~61 s metadata refreshes in a row; measured with a mock broker), metadata refresh 1 m, a
  100,000-flow buffer. A flow the producer still gives up on is counted in `goflow2_kafka_dropped_flows_total` (new alert
  `SanzuCollectorKafkaDrops`, critical), at shutdown too: on SIGTERM goflow2 delivers what it can for at most
  `goflow2.producer.closeTimeout` (`-transport.kafka.closetimeout`, 60 s, started when shutdown begins), then counts every flow not
  delivered and logs it (`kafka producer closed`, `flows_not_delivered`, ERROR when above 0); the goflow2 pod's
  `terminationGracePeriodSeconds` is 90 (`goflow2.terminationGracePeriodSeconds`; the chart refuses a closeTimeout that is not below
  it) and the Docker collector's `stop_grace_period` 90s. Flows are lost uncounted only when the process dies before that (OOM
  kill, node loss, SIGKILL); the counter can over-count a flow that was stored but reported failed.
  Stock goflow2 (acks=1, 3 retries in about 0.3 s, failures only logged) lost 24 and 72 flows in 2 of 4 broker-delete / drain runs on
  the k3s lab; the Sanzu build, in 3 broker kills and 1 node drain on the same lab, gave goflow2's count = Kafka's offsets exactly,
  0 missing and 0 duplicated rows, drop counter 0, and two SIGTERMs under traffic lost nothing. Measured at a low rate (about 40-70
  flows/s): the throughput limit of one in-flight produce per broker is not measured; a shutdown during a broker outage is tested with
  a mock broker and the built binary only (all 42,000 flows counted, exit at a 5 s test deadline). A mock-broker
  test in the image build (30 runs per failure mode: broker restart, lost reply) checks 0 missing and consistent sequence numbers.
- **Chaos tests on Kubernetes** (`tests/k8s/chaos.sh`, [docs/benchmarks/k8s-chaos.md](docs/benchmarks/k8s-chaos.md)): node drain, Kafka
  broker delete and Keeper leader delete against a live release, each audited end to end (goflow2 count = Kafka offsets, raw rows =
  offsets per partition with none missing or twice, replicas and shards agree, rollups = raw per replica, provenance audit, DLQ,
  waiting claims, Connect restarts, replication, integrity alerts). On the 3-node k3s lab every record that reached Kafka was stored
  exactly once in every run; a Keeper leader loss recovered in 10 s. `tests/k8s/restore-drill.sh`
  ([docs/benchmarks/k8s-restore-drill.md](docs/benchmarks/k8s-restore-drill.md)) scripts the documented rollup restore (backup,
  TRUNCATE + RESTORE of `flows_5m_local` / `flows_1h_local` with Connect at 0, audit); only its read-only dry run has been run.
- **ClickHouse and Keeper anti-affinity choices**: `clickhouse.antiAffinity` / `keeper.antiAffinity` (`preferred`, the default, or
  `required`) with `topologyKey`; `production-values.yaml` uses `required` for both. deploy/helm/README.md "Production checklist" now
  covers draining a node: with node-pinned volumes and the operator's PodDisruptionBudget (maxUnavailable 1) a drain of a node that
  holds two ClickHouse pods cannot finish (seen on the lab).
- **Collector placement** (deploy/helm/README.md "Collector placement",
  [docs/benchmarks/k8s-collector-placement.md](docs/benchmarks/k8s-collector-placement.md)): `goflow2.kind: DaemonSet` (or `Deployment`,
  the default) from one shared pod template, with `goflow2.nodeSelector`, `tolerations` and `affinity`; the Service stays
  `externalTrafficPolicy: Local` so `sampler_address` is the exporter's own. On the k3s lab, deleting one DaemonSet pod lost 2 s of
  the exporter that sends to that node and nothing of the others. Exporters belong on a VIP that only nodes with a local collector
  announce (MetalLB documented, not tested): with k3s ServiceLB a node without a goflow2 pod delivers through the svclb pod with that
  pod's IP as the exporter address, and a flow already open to a node whose pod went away is lost until the pod returns.
  `hostPort` / `hostNetwork` collectors are not offered: Pod Security `baseline` forbids them and the chart's namespace is
  `restricted` (on the lab such a DaemonSet created no pods). The README has a MetalLB-beside-ServiceLB recipe (load-balancer class,
  not tested with MetalLB); on k3s v1.37.3 ServiceLB was measured to ignore a Service that carries a `loadBalancerClass`.
- **Misattributed or unknown exporters are detected**: new series `sanzu_exporter_unknown_flows{exporter, cluster_address}` in the
  `clickhouse-exporters` scrape (flows in the last 15 minutes from addresses not in `exporters.csv`; `cluster_address="1"` when the address
  is inside Helm `monitoring.clusterCIDRs`), alerts `SanzuUnknownExporter` (warning) and `SanzuExporterClusterAddress` (critical: NAT in front
  of goflow2, per-exporter data attributed to a pod address). On the k3s lab traffic sent through the ServiceLB path made
  `SanzuExporterClusterAddress` pend at the first scrape and fire about four minutes later. `sanzu_metrics` gains SELECT on
  `flows_1m(_local).flow_count`. The Docker demo's generators (dynamic addresses) fire `SanzuUnknownExporter`.
  The shipped sample `exporters.csv` holds no lab addresses: the k3s lab keeps its generator host in its own enrichment data
  (`connect.dataVolume`). Its fixture row `192.168.1.1` (`edge-1`, sampling rate 1000), older than this release, is a common
  LAN address: it is sample data only (`connect.sampleData`, the Docker demo), and a real device at that address would be
  labelled `edge-1` and kept out of `SanzuUnknownExporter` by it. Use your own `exporters.csv` for real traffic.
- **Install notes warn when `monitoring.clusterCIDRs` is empty** with ServiceMonitors on: `SanzuExporterClusterAddress` cannot
  fire then. The production example and checklist set it (REPLACE placeholder), name both Sanzu-built images
  (`images.connect`, `images.goflow2`, REPLACE_ME placeholders) and route the collector alerts.
- **Every ClickHouse system log expires, and the server logs at information on Kubernetes too**: TTLs on all 23 system logs
  ClickHouse 26.8 enables (text_log, metric_log, asynchronous_metric_log, part_log, trace_log, processors_profile_log, error_log,
  ...; before, most had none and grew forever): the query-text logs after `clickhouse.queryLogTTLDays` (15, as before), every other
  one after the new `clickhouse.systemLogTTLDays` (7); Docker the same (config.d/sanzu.xml). New `clickhouse.logger` (level
  `information`, 5 files of 100M) replaces the Altinity operator's `debug` with 10 x 1000M files, and `system.text_log` logs at
  the same level (ClickHouse's own default for it is `trace`). On the k3s lab at `debug`, text_log took about 5,700 lines/s and
  1 GiB per replica. Checked by `tests/helm/assert_clickhouse.py` (render), `tests/security_docker.sh` (every system `*_log`
  table on both replicas, text_log free of debug lines) and `tests/helm_kind.sh`.
### Changed

- **A new hold reason `layout`** (exactly-once mode, unreleased): when Connect sees another shard layout in `system.clusters` in two reads in a row it sends nothing new, is not ready, and logs an ERROR with the steps every 5 minutes. To change the layout (number of shards or weights): Connect to 0 through the values, change, upgrade again, raise the generation, start Connect; lag is no condition ([steps](docs/operations-runbook.md#changing-the-shard-layout)). **Connect also does not start** if the newest INSERTs of the current generation were sent for another number of shards, or other weights, than the cluster has now: it logs an error beginning `sink: Connect does not start: the cluster has ...` and keeps trying. The way out is the raise, in the same runbook section.
- **A short INSERT log is counted** (exactly-once mode, unreleased): `sanzu_sink_window_reads_total{kind="units_short"}` and a WARN (at most once an hour per shard) when the first INSERTs of a cell are in no server's log and at least one server's `system.query_log` does not reach back far enough. Nothing holds; raise the generation after every delete. `clickhouse.queryLogTTLDays` must be at least 5 (was 1): the chart refuses a smaller value, so raise it before the upgrade if you set 1 to 4. The new TTL renames the log once (`query_log_0`).
- **An HTTP 400 without a ClickHouse exception code** (from a proxy or load balancer) is now retried as transient; before, its rows went to `flows-dlq`. The WARN shows the first 200 characters of the answer.
- **`SanzuSinkPartitionBlocked` and its critical twin have no `reason` label any more** (exactly-once mode, unreleased): the alert follows the partition, so a hold that changes its reason stays one alert and its times count from the start of the wait; the reason is in the alert's text. **Whoever routes or silences these alerts on the `reason` label must change that.** The metric `sanzu_sink_partition_blocked_seconds{partition,reason}` keeps its label.
- **The sink's counters exist at 0 from the start** (exactly-once mode, unreleased): the first count of a process raises its alert (`SanzuSinkUnverified` and the other alerts on single events), and a count that is old when a scrape gap ends no longer raises a false alarm.
- **The `sanzu_error` of an undecodable record** (DLQ stage `decode`) is now the official protobuf runtime's
  text, the same for every such record: `unmarshalling protobuf message: 'sanzu.FlowEnvelope': proto: cannot
  parse invalid wire-format data`, in Connect and Bento. It was the text of Connect's `hyperpb` decoder, which named
  an offset and varied with the records decoded before (Bento's read `failed to unmarshal protobuf message ...`).
  Match on the stage, not the text. Valid records in encodings goflow2 does not write still decode, now
  including those with unknown fields numbered 2^22 or more (see Fixed).
- The flow pipeline moved from `connect/pipeline.yaml` into the resources `flow_native` and `flow_bloblang` of
  `connect/processors/flow.yaml`; a Bloblang processor of your own goes into `flow_bloblang` (and needs
  `CONNECT_PIPELINE=bloblang`) or, for both forms, into an enricher. Both delivery modes now run the same
  `pipeline:` steps: at-least-once also serializes each row in the pipeline (`compact`), as exactly-once did;
  stored rows are unchanged.
- **Upgrade to exactly-once: finish any DLQ replay first, then scale Connect to 0**, and again before any later upgrade that changes the Connect
  image, the pipeline or the schema, and before a mode change in either direction (`kubectl scale deploy/<release>-connect --replicas=0`,
  then `helm upgrade`; Docker `make up` recreates its one Connect). Old and new pods writing the same partitions can
  store rows twice, so there is no rolling mode switch. Rollback: `connect.delivery: at-least-once`, also with Connect
  scaled to 0. Exactly-once runs in a 1 GiB Connect memory limit (at-least-once keeps 3 GiB); the in-flight row
  budget is derived from the limit. `checkpoint_limit` defaults to 20,000.
- `sanzu_ingest` may read the cluster for the lookups (`REMOTE`, `system.clusters`, `system.replication_queue`,
  `system.zookeeper`); the Distributed `flows` table's sharding key changes (migration 0203).
- **Upgrade, tiered raw retention (`0213`):** every replica needs `config.d/storage.xml` and its own
  storage at `/var/lib/clickhouse-cold` **before** the migration runs (Docker: `make up` does both).
  **One way:** afterwards the table cannot return to the `default` storage policy, and every replica (and
  the target of a restore) needs the policy and the cold disk. Parts stored before the upgrade stay on the
  data disk until they expire.
- **Upgrade, 5-minute distinct-address sketches (`0214`):** `flows_distinct_5m` is kept 30 days instead of
  90. **After the migration, ClickHouse's TTL merges delete the 5-minute sketches older than 30 days
  (in the background, not inside the migration); they cannot be rebuilt.** The migration only
  recalculates delete times (`materialize_ttl_recalculate_only = 1`): on ClickHouse 26.8.55.16 dropping
  the parts inside the mutation left every later mutation of the table unfinished (observed). The
  hourly sketches (365 days) are unchanged. The distinct-address panels read the 5-minute table only for
  ranges that start within the last 30 days, and count every whole bucket that overlaps the range.
- **Upgrade, query lanes:** new ClickHouse user `grafana_forensics` and Grafana environment variables
  `SANZU_CLICKHOUSE_FORENSICS_USER` / `SANZU_CLICKHOUSE_FORENSICS_PASSWORD`, needed by the new data source
  `clickhouse-forensics` (Docker sets all of them; restart ClickHouse and Grafana, as `make up` does when
  the files changed). The `grafana` user's time and memory limits can no longer be lifted by setting
  them to 0.
- **Upgrade, Helm** (commands: [deploy/helm/README.md](deploy/helm/README.md#upgrading-an-existing-release);
  run from 0.1.1 on kind, [results](docs/benchmarks/results/20261210T012013Z-T13-helm-kind.txt)). In this order:
  - Add the key `forensics-password` to the ClickHouse users Secret **first** (with
    `clickhouse.auth.existingSecret`, to your own Secret).
  - Set `images.connect` to your copy of the Sanzu Connect image: 0.1.1 ran the stock image, which this
    chart refuses.
  - If you keep a modified copy of the ClickHouse users file (Docker `users.d/sanzu-users.xml`) or override the chart's
    `sanzu_metrics` grants, add SELECT on `flow_count` of `sanzu.flows_1m` and `sanzu.flows_1m_local`, or the
    `clickhouse-exporters` scrape fails. On Kubernetes set `monitoring.clusterCIDRs` to the
    cluster's pod and service ranges.
  - Set `images.goflow2` to your copy of the Sanzu goflow2 image (or pull `ghcr.io/metajar/sanzu-goflow2`): the
    chart passes producer flags the stock `netsampler/goflow2` image does not have, and refuses it.
  - System log TTLs (Helm and Docker): a system log table whose definition changes is not altered in place. At its next
    flush after the restart ClickHouse renames the existing table to `<name>_0` (`_1`, ... if that exists) and creates a new
    one with the TTL; the renamed tables keep their rows, with no TTL, until you drop them. After the upgrade, on every
    replica: `SELECT name, formatReadableSize(total_bytes) FROM system.tables WHERE database = 'system' AND match(name,
    '_log_[0-9]+$')`, then `DROP TABLE system.<name>_0 SYNC` for each once you no longer need its history. Measured on
    Docker (26.8.55.16, upgrade from the previous config): 19 tables renamed `_0` with their rows, the new ones with the TTL.
    `part_log` is among them: for about 12 minutes after the restart, a rollup heal of a part written before it finds no
    log entry and counts it (`no_log`, `SanzuSinkUnverified`) even when the rollups are right; nothing is lost or blocked.
  - Apply the new ClickHouseInstallation **before** `helm upgrade` and wait until every replica has the
    `sanzu_tiered` policy: the migrations run in a `pre-upgrade` hook against the deployed ClickHouse, and
    `0213` needs the policy there.
  - Stop Connect while migration `0303` runs, run `helm upgrade`, then restore Connect's replicas. Kafka
    keeps the flows meanwhile (48 h by default).
  - Choose `clickhouse.coldStorage.enabled` **before parts reach the cold disk** (3 days after the
    upgrade; rows older than that go there at once): switching later mounts an empty directory over the
    old one and does not copy the files.
  - `helm upgrade --reuse-values` fails to render, because it leaves out the new defaults; pass your
    values file (or `--reset-then-reuse-values`).
  - Once `0213` has run, never `helm rollback` to a chart revision without tiered raw storage:
    ClickHouse cannot load `sanzu.flows_local` without the `sanzu_tiered` storage policy.
- goflow2: the collector's per-listener decode queue is bounded (`queue_size=1500`, Helm value
  `goflow2.queueSize` with the same default) instead of goflow2 v2.2.7's 1,000,000 queued
  packets x ~9 kB, which OOM-killed the 256M container under a decode-heavy UDP flood (measured:
  kernel oom-kill at 253 MB anon). The excess is now dropped and counted in
  `goflow2_flow_dropped_packets_total` (alert `SanzuCollectorReceiveDrops`). Measured: peak
  137 MB = 51 % of the limit with both listeners flooded, no queue drops at 23,600 and 49,200
  valid flows/s; the queue is per `-listen` URL, so `count` sockets share one bound. Sizing and
  how to change it: goflow2/README.md, "Queue bound". `make test-udp-loss` now also proves the
  bound: a 30 s, 40 kpps decode-heavy flood that OOM-kills an unbounded goflow2 leaves goflow2
  running with the drops counted and the alert expression > 0 in Prometheus.
- **ClickHouse insert settings pinned** in the `sanzu_ingest` profile (Docker users.d and the Helm
  ClickHouseInstallation) instead of inherited from server defaults that ClickHouse 26.2 changed:
  `async_insert=0`, `wait_for_async_insert=1`, `deduplicate_insert=enable` (plus the older
  `insert_deduplicate=1`, `async_insert_deduplicate=1`),
  `deduplicate_blocks_in_dependent_materialized_views=1`, `distributed_foreground_insert=1`,
  `input_format_skip_unknown_fields=0`. Checked with `getSetting()` as `sanzu_ingest` by
  `tests/smoke_clickhouse.sh` and in the Helm render tests.
- A row with a field the table has no column for (Connect newer than the schema) is now held and
  retried until the migration is applied, instead of being stored without the value
  (`input_format_skip_unknown_fields=0` above; the pipeline and DLQ replay treat ClickHouse
  `Code: 117 ... Unknown field` as transient). Lag rises meanwhile; `flows-raw` retention (48 h)
  is the deadline. A column added to `flows` but not `flows_local` is still a data error and
  dead-letters, so migrations add to `flows_local` first. See docs/schema.md "Upgrading".
- Upgrade, Docker: `make up` does **not** restart running ClickHouse containers, and they keep the old
  `config.d/sanzu.xml` (a single-file bind mount keeps the file it started with when `git pull` / `git checkout` replaces
  it). After `make up`, restart both replicas, then Connect (`--env-file .env` as `make` uses it):
  `docker compose --env-file .env -f deploy/docker/compose.yaml restart clickhouse-01 clickhouse-02`, then
  `docker compose --env-file .env -f deploy/docker/compose.yaml restart connect` so it loads the new pipeline (rows stored
  before then have no provenance). Without the ClickHouse restart the system logs keep no TTL and text_log keeps logging
  at debug/trace, with nothing to say so. The restart renames the old system log tables `system.<name>_0` (see the Helm
  note above for listing and dropping them).
- With `async_insert=1` (the 26.x default) concurrent INSERTs into the Distributed table were flushed
  as one block with one hash, so a retried batch was stored again; with `async_insert=0` an identical
  resent block within the dedup window (10,000 blocks / 1 h, one shard) is dropped. A redelivery in
  different batches is not deduplicated by ClickHouse either way: the at-least-once pipeline still
  duplicates then; exactly-once mode looks the rows up first and does not.
- `make smoke` also checks the effective insert settings of `sanzu_ingest` on both replicas, and
  `tests/smoke_clickhouse.sh` removes its marker from raw and all three rollups.
- `make check` now also runs `test-enrichment-degraded` (its help said "every" stack-free check).
- Docker: the pinned, checksum-verified JMX exporter jar is downloaded once into `deploy/docker/.cache/jmx/`
  (`JMX_AGENT_URL` overrides the source). Without a verified jar, the Kafka broker starts without the agent
  and the `kafka-broker` target is down. With the agent, the broker uses about 50 MiB more memory.
- Redpanda Connect is now the Sanzu build (`sanzu-connect`, same upstream 4.121.0 plus the enrichers),
  in Docker and in the chart (`images.connect`, default `ghcr.io/metajar/sanzu-connect:<appVersion>`).
  **On upgrade:** if you override `images.connect` with the stock image the render now fails; publish
  or mirror the Sanzu image first.
- **Enricher outputs as rollup keys** ([docs/rollups.md](docs/rollups.md#enricher-keys),
  [docs/benchmarks/enricher-rollups.md](docs/benchmarks/enricher-rollups.md)): `flows_1m`, `flows_5m` and
  `flows_1h` gain seven key columns (migration `0303`, generated by `sanzu-enrich gen` from the `rollup`
  option of an `Out` field): `exporter_nb_site`, `exporter_nb_role`, `exporter_nb_tenant`,
  `in_if_nb_type`, `out_if_nb_type`, `src_customer_id`, `dst_customer_id`. Names, descriptions and tags
  stay raw-only. Each adds +0.00 % rollup rows on the 3,000,000-flow bench dataset (a property of its
  NetBox and customer data; customers sharing a prefix multiply rows). The migration was applied under
  insert (1,500 flows/s, 2,250,000 produced = stored; raw and all three rollups equal per hour).
  **Rows around the change may carry the empty value** for the new keys (before the migration and in the
  swap minute), and so may flows enriched while NetBox is unavailable; totals stay exact, no backfill. INSERT
  CPU for 50,000 rows: 2.64 s before, 2.78 s after (5 reps in sequence on a loaded host, inside the
  spread; no cost claimed or ruled out). The rebuild block in docs/rollups.md selects them, and `tests/rollups.sh` fails if its columns differ from a rollup's.
  **On upgrade: stop Connect while the migrations run** (Docker: `stop connect`, `run --rm
  clickhouse-migrate`, `start connect`; Helm: scale the Connect Deployment to 0 before `helm upgrade`, back
  after; [steps](docs/enrichers.md#outputs-as-rollup-keys)). Kafka holds the flows meanwhile. Each view's
  `MODIFY QUERY` is followed by renaming it away and back: on ClickHouse 26.8 any `ALTER` on a materialized
  view changes the deduplication identity of its pushes (UUID instead of name) until the next restart, so
  without the rename an identical re-sent INSERT was deduplicated in raw but counted twice in all three
  rollups after one replica restarted ([root cause and repro](docs/benchmarks/enricher-rollups.md#mv-dedup-after-alter)).
  `make test` refuses a migration that ALTERs an insert view without that rename
  (`tests/migrations_mv_alter.sh`); `FAULTS=retry-block-restart` in `tests/insert_faults.py` re-sends one
  token across the migration and a one-replica restart, through both replicas.

### Fixed

- **A repair of a rollup could store raw rows twice when the deduplication window was short** (exactly-once mode, unreleased). A repair sends the stored INSERT again under its token. If raw's deduplication record of that INSERT fell out of the count window (`replicated_deduplication_window`) while the re-send was still being retried, raw stored the rows again. The sink now takes the record's age into account: if the window does not hold the record until the re-send ends (checked before every attempt of the re-send, not only the first), it does not send, counts the INSERT (result `window_short`, `sanzu_sink_rollups_unverified_total`) and leaves the rollup for `clickhouse/verify_rollups.sh`. Condition: a count window that is short for the INSERT rate. Shown in the simulator (without the guard the test stored 40 rows twice, on each of two replicas), not on real servers.

- Fixed, exactly-once sink (unreleased): after a Keeper outage longer than 10 minutes the sink could acknowledge rows that ClickHouse then dropped. An INSERT that loses Keeper in its commit leaves a part on one replica only; it stays while Keeper is away and is detached once Keeper is back. The sink took any part older than 10 minutes as committed, so it confirmed the rows and the Kafka offset was committed. Raw and the rollups then agreed, both without the rows, and nothing reported it (a copy stays in `detached/`). A part's age is no longer evidence: a part counts only if it is on two replicas or listed in Keeper. While a part older than 10 minutes has neither, the claims of its cell wait (reason `visibility`) until Keeper lists it or it is gone, and then rows that are not stored are sent again. The same age rule decided which units count, and a rollup cut off by such an outage is now healed or counted instead of staying short in silence. Found in review, reproduced in the simulator (fake ClickHouse and Keeper), fixed in the same version. Measured live on 2026-12-16: two Keeper outages of 12 minutes left 15 raw parts that Keeper never accepted. None was taken for stored, and every one of the 1,349,752 offsets committed during the runs was in raw. In 9 of the 15 the sink was seen waiting for the part to be resolved; in the other 6 it sent the rows again once the part was gone, and whether it had looked before is not known. The same fault cost the old sink 32 rows.
- Fixed, exactly-once sink (unreleased): a row whose lookup hit the detail query does not find is now judged for itself, and only while the units of its cell stay the same. Before, rows could be stored twice if another row with the same partition, offset and day existed (for example after a topic was created again) and one ClickHouse answer was incomplete. Found in the simulator, fixed before any release. No figure for how often is available today.
- **Docs:** the 0.1.1 docs said to wait out the deduplication window (an hour) before replaying into a recreated topic (the pre-release docs said the
  same after deleting rows).
  ClickHouse expires deduplication records relative to each table's newest insert, not the clock: with ingest stopped nothing expires, and a
  replayed row could be dropped silently (measured on 26.8.55.16 for synchronous inserts).
- **Security: one malformed record on `flows-raw` crash-looped Connect** (SIGSEGV in the `hyperpb` protobuf
  decoder that Connect uses on amd64 and arm64, found by fuzzing; `hyperpb` also read past the end of some
  records). Anyone able to write to `flows-raw` could stop ingestion: the record is never committed, so Connect
  crashed on it again after every restart and its partition stopped. Every record is now
  checked with the official protobuf runtime first, in both pipeline forms and in Bento; one it rejects goes to
  `flows-dlq` (stage `decode`) and the partition goes on. The check costs the Bloblang form about 7-8 µs of CPU
  per flow (about 4 %); the native form runs it only on records it hands over. `make test-insert-dlq` checks it
  on the stack, in both pipeline forms and both delivery modes.
- **Valid records with an unknown field numbered 2^22 or more went to `flows-dlq`**: `hyperpb` rejects them
  (`variable length integer overflow`). Such a record (any unknown field numbered 2^18 or more) is now passed to
  the decoder without its unknown fields, which the decoder discarded anyway, and stored (`sanzu_protobuf_check`
  option `drop_large_unknown_fields`, on; `SANZU_PROTOBUF_DROP_LARGE_UNKNOWN=false` is for tests only). Such
  records already in `flows-dlq` (stage `decode`) can be replayed: `make dlq-replay ARGS="--dry-run --class
  '^decode'"` first ([docs/dlq-replay.md](docs/dlq-replay.md)).
- Exactly-once rollup heal: a part's age is now judged as of when the sink first saw it, so a heal whose query runs
  late (every ClickHouse URL down for minutes) can no longer skip a part that was younger than
  `identical_retry_timeout` when seen; and Keeper's coverage proof takes the records' reach from
  `deduplication_hashes` only, so legacy `/blocks` records can no longer vouch for it. docs/delivery.md residuals
  updated (the INSERT-rate bound, about 139 INSERTs/s per shard, remains).
- `make test-helm` checks each example values file's own documented pull secret (a wrong key in the file now fails),
  instead of setting the secret on the command line.
- Exactly-once ingestion stalled on Kubernetes (found on a 3-node k3s cluster, 2 shards x 2 replicas): the sink
  compared ClickHouse's `hostName()` (the pod, `chi-sanzu-sanzu-0-0-0`) with the `system.clusters` host name
  (the Service, `chi-sanzu-sanzu-0-0`), so every stored row looked like another shard's, every healthy
  replica looked silent and the first claim waited for ever (`reason=visibility`), holding its partition.
  Each replica now names its own `system.clusters` entry (`is_local`) and the sink translates every
  `hostName()`. A replica that cannot be placed is a configuration error (`sanzu_sink_errors_total{class="config"}`,
  Connect unready); a replica down at start-up is mapped when it first answers. The replication-queue check
  also read the wrong replicas on more than one shard (`_shard_num` numbers replicas under
  `clusterAllReplicas`). The Docker 2-shard test topology now runs with container hostnames that differ from
  `remote_servers`, so `make test-eo-2shard` covers this; Helm example: "Example: small k3s cluster" in
  [deploy/helm/README.md](deploy/helm/README.md).
- `SanzuCollectorReceiveDrops` missed drops that arrived in a series' first scrape or within one
  scrape interval (a `increase()` over a newly born counter is 0); it now also fires on a series
  born non-zero, but not on old counters seen again after a Prometheus restart. Rule tests for
  both cases.
- `SanzuEnrichmentDataStale`: a GeoIP change needs Connect recreated, not restarted (Docker keeps
  the old environment).
- Docs: the rollup backfill procedure could double count and wrote through the Distributed
  tables; it now deletes before inserting. Onboarding no longer suggests re-rolling to fix
  un-enriched rows (enrichment is fixed at ingest), and says how to roll Connect when the Helm
  chart uses `connect.dataVolume`. A missing or wrong-type `GEOIP_DB` degrades Connect (every
  flow flagged, errors counted; Bento refuses to start): connect/data/geoip/README.md claimed it
  stopped Connect from becoming ready. README.md's intro no longer says "milestone 1" and counts
  the five dashboards in folder Sanzu. deploy/helm/README.md and a values.yaml comment say
  `prometheus/rules/*.yaml`. docs/schema.md: the example row matches the shipped sample data, and
  the `sanzu_metrics` user is listed.
- docs/rollups.md, `SanzuRollupMismatch`: before rebuilding a rollup from raw, run the provenance
  audit; if raw holds duplicate rows, rebuilding would copy them into the rollups.

### Known limitations

- **Power loss or a host crash of a ClickHouse server can lose rows that ClickHouse had stored and the sink had confirmed** (2026-12-15). What fails: an acknowledged INSERT is in the operating system's memory of one ClickHouse server, not yet certainly on its disk (`fsync_after_insert`, `fsync_part_directory` and `min_compressed_bytes_to_fsync_after_fetch` are all 0 by default on 26.8.55.16, and Sanzu does not set them). The row is lost if that server loses power, or its host crashes, before the other replica has fetched the part and before the OS has written it out. A ClickHouse crash alone (the process killed) loses nothing: tested 30 times (SIGKILL, on 26.8.55.16; the power loss itself was simulated by damaging the part on disk after the kill, not a real power cut). The window until the second replica has a copy, from `system.part_log` of a one shard x two replica test stack under load and fault tests (1,717 parts per table): raw median 0.23 s, 95 % 0.74 s, 99 % within about 1.1 s; rollups and sketches median 0.33-0.41 s, 99 % 1.2-1.6 s. While the other replica is down it stays open, until the OS writes the part out. The window until the OS writes it out is about 30-35 s with the usual Linux defaults (`vm.dirty_expire_centisecs` 3000, `vm.dirty_writeback_centisecs` 500; read on the test host, not measured). The fetched copy is not synced either: if both replicas lose power at once, that 30-35 s window applies even after the fetch. A single-replica setup has it always. If the part's Kafka offsets were already committed, those rows are lost from raw. The rows at risk are not only those already acknowledged to Kafka: a block can be split over shards, and the sink confirms the rows of one shard, then writes the other shard's, and acknowledges the block at the end. If a power loss takes the only copy of confirmed rows in between, the block is still acknowledged and those rows are lost (from traced simulator runs). If the sink delivers them again, it may hold with `unit_missing` until an operator raises the generation (when `system.query_log` still shows the unit). If all servers of a shard lost power, rows delivered again can in addition be stored twice in raw or counted twice in a rollup (simulator only; [what and how to check](docs/delivery.md#residuals)). How it shows: a partition blocked with `unit_missing` if the INSERT's log entry survives, if the same Connect process is still running, or if later units of the same partition and day are stored; `SanzuRollupMismatch` for `flows_1m`, `flows_5m` and `flows_1h` if the rollups kept the rows (compare with `clickhouse/verify_rollups.sh` after a raise and rebuild those hours, the last step of the operator procedure in [docs/delivery.md](docs/delivery.md#deleting-raw-rows-and-replaying-them)); otherwise nothing shows it except comparing raw with Kafka. A raise ends the hold; it does not bring the rows back, a replay from Kafka within its 48 h retention can bring them back, usually after a generation raise (the claim may hold with `unit_missing` until then; [runbook](docs/operations-runbook.md#unit_missing-holds)). Syncing raw to disk is a documented option, off by default; its cost was not measured ([delivery.md](docs/delivery.md#option-sync-raw-to-disk-before-an-insert-is-acknowledged)).
- **When every server of one shard is down, the sink stores nothing on the other shards either** (exactly-once, this version, 0.2.0): from the moment the shard is down, Kafka's retention clock (default 48 h) runs for all records, not only for those of that shard, until a server of the shard is back or it is dropped ([steps](docs/delivery.md#residuals)).
- **After a Keeper outage of more than 10 minutes, a partition can wait** (exactly-once, this version). The claims of a cell whose part is on one replica only and not listed in Keeper wait (reason `visibility`, no timeout) until Keeper lists the part or the part is gone. The wait and the repair after it are shown in the simulator; in two live runs with Keeper away for 12 minutes, every committed offset was in raw. The reason is item 7 ("Hits are confirmed") of [How it works](docs/delivery.md#how-it-works).
- **Changing the layout needs a clean stop and a raise (exactly-once, this version).** This covers the number of shards and, in a hand-edited cluster definition, their weights. Rows that ClickHouse has stored but whose Kafka offsets were not committed at the stop are delivered again after the start. The sink finds them on the shard where they are and does not store them again (shown in the simulator, not on real servers); the same holds for a later re-read of old records. Connect goes to 0 through the values, then the layout changes, the generation is raised and Connect starts again; lag is no condition (shown in the simulator, not on real servers; every command: [steps](docs/operations-runbook.md#changing-the-shard-layout); the tokens contain the number of shards). Adding or removing replicas needs none of this. A rolling restart across the change is not supported. `sanzu.provenance_check` compares within one shard, so it does not see a row that is once on each of two shards. A second check, `sanzu.provenance_cross_shard` (migration 0220), compares all shards and raises `SanzuProvenanceDuplicates` with `kind="cross_shard"` when a record is stored on more than one shard. ([why](docs/delivery.md#residuals)).
- **Exactly-once can stall a partition with no timeout.** A claim that needs a committed part held only by a replica that is down or does not
  answer (or that cannot confirm its own INSERT) waits, rather than risk a duplicate. Before, it proceeded after `visibility_timeout` (60 min).
  **Kafka retention (48 h) is now the operator's deadline**: bring the replica back or drop it within that time, or records are lost.
  `SYSTEM DROP REPLICA` releases the hold without a restart, but loses the rows only that replica held and Kafka had committed
  ([runbook](docs/operations-runbook.md#sanzusinkpartitionblocked)).
- **At-least-once mode still double counts after a crash.** In `connect.delivery: at-least-once` (the 0.1.x
  pipeline), if Connect dies or loses ClickHouse's reply after ClickHouse stored a batch but before the offset is
  committed, the records are stored again in raw and all three rollups alike (measured with `async_insert=0`:
  2,354-52,051 duplicate rows per `connect-kill` fault in the two final runs, 0 IDs missing;
  docs/benchmarks/insert-faults.md). Exactly-once mode is the default and looks rows up before inserting.
- **A rollup can differ from raw after an in-ClickHouse write failure** (a ClickHouse crash between the raw
  commit and the materialized-view pushes, or one view failing: one failing push aborts all three). In
  at-least-once mode this showed as raw above some rollups in 7 of 20 repeated `ch-kill` runs (3 of 40 in an earlier
  series; the rate is not stable). Reconciliation reports it (`SanzuRollupMismatch`, about 30 minutes after the hour
  ends). In exactly-once mode an identical retry heals it where it completes, and after a hard stop the next owner heals it
  when it can prove the row set; otherwise the sink counts it (`sanzu_sink_rollups_unverified_total`) when it can. Rollups stay
  short only if Connect is down for more than 10 minutes after a hard stop during an unknown INSERT, or the heal cannot prove
  the row set (counted), or a DLQ replay was interrupted after ClickHouse stored the row and before the rollups got it (the replay neither heals nor
  counts: only `SanzuRollupMismatch`, for hours up to 48 to 49 hours back, and `clickhouse/verify_rollups.sh` show it; [delivery.md](docs/delivery.md#residuals)). Triage: run the provenance audit first; 0 duplicate pairs and
  nothing missing means raw is right, rebuild all three rollups from raw (docs/rollups.md; [Connect during a rebuild](docs/rollups.md#connect-during-a-rebuild-exactly-once-mode)). It can be one rollup, two
  or all three.
- The provenance audit sees nothing before Kafka (UDP loss, flows the collector's producer dropped), nor at a
  window's edges, in a partition with no stored row, or past raw retention, so a clean audit does not
  prove that nothing was lost: it reported 0 missing for a deliberate 150,000-record loss with
  nothing stored around it (docs/schema.md, Audit).
- **Connect CPU per row, 0.1.1 against the accuracy-guard build**: an earlier note here gave about 9 % more
  Connect CPU per row at 16,000 flows/s. That figure came from starved runs and is withdrawn. At 8,000 flows/s under shared load
  (1-minute load 54-66 on 16 cores), 2 valid pairs gave -2.3 % and +4.7 % Connect CPU per row; no ~9 % gap is
  visible and two pairs are too few to bound it (docs/benchmarks/load-test-b.md). The sizing figures are still 0.1.1's
  and describe the at-least-once pipeline; exactly-once is measured in docs/benchmarks/exactly-once.md (8,000 and
  50,000 flows/s pairs, one shard).
- The full exactly-once fault matrix ran on one shard x two replicas; on two shards x two replicas a subset ran
  (docs/benchmarks/insert-faults.md#exactly-once-mode). A real dedup-window expiry was emulated
  (`replicated_deduplication_window=0`), not waited for; the faults were not run on Kubernetes (the Helm upgrade from
  0.1.1 was, without faults).

## [0.1.1] - 2026-12-08

Resolves these 0.1.0 known limitations: no DLQ replay tool; migrations ran as a
`post-install,post-upgrade` hook, so a release that added a column could route rows to `flows-dlq`
until the hook finished; `kafka.topics.*.name` and `clickhouse.cluster` were not wired through; the
generator spoke NetFlow v5 only; UDP loss ahead of goflow2 was not exported (entries below).

### Added

- **DLQ replay** ([docs/dlq-replay.md](docs/dlq-replay.md)): inspect `flows-dlq` (`--dry-run`: counts
  and samples, writes and commits nothing) and re-send records once the cause is fixed, filtered by
  error class (`decode:`, `insert:<ClickHouse code>`) and time range. Rows ClickHouse rejected are
  inserted again one per INSERT; records that failed to decode go back to `flows-raw`. Runs in the
  pinned Connect image: `make dlq-replay ARGS=...` on the Docker stack, a one-off Job on Kubernetes
  (`dlqReplay.*`, rendered with `helm template --show-only templates/connect/dlq-replay.yaml`).
  Resumable: progress is the offset of its own consumer group (`sanzu-dlq-replay`), committed only
  after ClickHouse or Kafka acknowledged. Guarantee: each record is replayed once per group, except
  the last ~1 s of a run killed hard (or an INSERT that completed but whose reply timed out): those
  are sent again, insert rows then covered only by the token below and decode records stored twice.
  Rows dead-lettered from a batched input (which may already be stored) are skipped unless
  `--include-batched`; insert records written by 0.1.0 (no `sanzu_stage` header, batching unknown)
  are skipped unless `--include-legacy`. A per-row `insert_deduplication_token` (with
  `async_insert=0`, `distributed_foreground_insert=1`, `insert_deduplicate=1` and
  `deduplicate_blocks_in_dependent_materialized_views=1` pinned per request) is a best-effort net
  within ClickHouse's dedup window on a single shard only. Tested by `make test-dlq-replay` (exact
  row counts, second run a no-op, 0.1.0 and batched records, outage during a replay).
- `flows-dlq` records carry headers `sanzu_stage` (`decode` / `insert`) and `sanzu_input_batch` besides
  `sanzu_error`; a replayed record that fails again carries `sanzu_replay_run` / `sanzu_replay_of`.
- Helm render checks: `tests/helm/values/custom-names.yaml` with `tests/helm/assert_names.py`, every
  case also rendered with `--is-upgrade` (`tests/helm/assert_migrations.py`); `make helm-kind` gained
  an upgrade phase (a migration adding a column + Connect writing it: the migrate Job completes
  before any new Connect pod is created, no record reaches `flows-dlq`; skip with
  `SANZU_KIND_UPGRADE=0`) and a DLQ replay phase (the replay Job over TLS/SCRAM: dry run writes
  nothing, replay stores each rejected row exactly once, a second run replays none; skip with
  `SANZU_KIND_REPLAY=0`).
- **NetFlow v9 and IPFIX in the Docker demo**: `flowgen` (`generator/flowgen.py`, Python standard
  library, replaces `sflow-demo`) sends sFlow, NetFlow v9 and IPFIX, each with a real sampling rate
  (v9/IPFIX through a samplingInterval options record, re-sent with the templates every 10 s) and
  non-zero ifIndexes on inventory interfaces; `FORMATS` selects any of them. New sample exporters
  edge-4 (192.0.2.3, NetFlow v9, 1:100) and edge-5 (192.0.2.4, IPFIX, 1:2000) in
  `connect/data/exporters.csv` / `interfaces.csv`. Memory stays flat (about 8 MiB over a 12.8-minute run).
  `make test-flowgen` checks per exporter that rows reach `sanzu.flows` with the right address,
  flow type, sampling rate, interfaces and enrichment. Resolves the 0.1.0 limit "the generator
  speaks NetFlow v5 only" (the v5 `generator` itself is unchanged).
- **UDP loss ahead of the collector** (PRD M4): packets the kernel drops on goflow2's sockets (full
  receive buffer) are exported by a node-exporter 1.13.1 in goflow2's network namespace (Docker
  service `goflow2-netstat`; Helm sidecar `udp-metrics`, values `goflow2.udpMetrics.enabled`,
  default on, and `images.nodeExporter`; no extra privileges, pod security restricted), scraped as
  job `goflow2-udp`. Recording rules `sanzu:collector_udp_rcvbuf_drops:rate1m` and
  `sanzu:collector_udp_loss:ratio_rate5m`, alert `SanzuCollectorUdpLoss` (> 0.1% for 5 minutes), a
  Pipeline health panel, and `make test-udp-loss` (floods goflow2 and checks the metric rises).
  Resolves the 0.1.0 limit "UDP loss ahead of goflow2 is not exported".

### Changed

- **Helm: migrations before rollout.** The migrations Job is a `post-install,pre-upgrade` hook (was
  `post-install,post-upgrade`): on upgrade it finishes before Helm applies any upgraded resource,
  Connect included, so a release may add a column and write it. An upgrade now fails, with nothing
  applied, if ClickHouse is unreachable or a migration fails. Migrations must stay additive: they run
  against the deployed ClickHouse while the old Connect still writes. The migration-files ConfigMap
  is a hook too, renamed `<fullname>-clickhouse-migrations-hook`; `helm uninstall` leaves it and the
  Job behind. No values change; use `--timeout 20m` on upgrades too. See
  [deploy/helm/README.md](deploy/helm/README.md#migrations-and-upgrades).
- **Helm: names wired through.** `kafka.topics.flowsRaw.name`, `kafka.topics.flowsDlq.name`,
  `kafka.connectGroup` and `clickhouse.cluster` now reach goflow2's topic, Connect's topics and group
  (new env `KAFKA_TOPIC_RAW`, `KAFKA_TOPIC_DLQ`, `KAFKA_CONSUMER_GROUP` in `connect/pipeline.yaml`,
  defaults unchanged), KafkaTopics and ACLs, the Kafka Exporter filters, the alert rules, the
  Pipeline health dashboard, the migrations and the backup CronJob. The chart refuses topic names
  with upper case or `_`, identical raw and DLQ topics, unusual group names, and a `clickhouse.cluster`
  that is not lower-case letters, digits and `-` of at most 15 characters. Set names at install
  time; renaming them on a running release is not supported.
- **Migrations use the `{cluster}` macro** (`ON CLUSTER '{cluster}'`, `Distributed('{cluster}', ...)`).
  Applied migrations are not re-run, so existing tables are unchanged. A ClickHouse not managed by the
  chart or the Docker stack must define the `cluster` macro equal to `CLUSTER`, or `migrate.sh` stops.
- **Values:** `kafka.kafkaExporter.groupRegex` / `topicRegex` default to `""` (derived from the names;
  default names render as before). Upgrade step: with custom names, drop any old explicit value of
  these two, including one carried by `--reuse-values`. New block `dlqReplay` (disabled).
- **Helm ACLs:** the Connect KafkaUser also gets Write on the raw topic, Read on the DLQ topic and Read
  on consumer groups prefixed `dlqReplay.group`, for the replay Job. Upgrade step: `helm upgrade`
  before running the replay Job. Upgrade note: DLQ records written by 0.1.0 are skipped by the
  replay (`skipped_legacy`); if the 0.1.0 install never set `connect.pipeline.inputBatchCount` above
  1, replay them with `--include-legacy` / `dlqReplay.includeLegacy=true`.
- Docker service `sflow-demo` is now `flowgen`. It runs as root with every capability dropped except
  `NET_RAW`, to send NetFlow v9/IPFIX from the inventory source addresses (goflow2 takes the
  exporter address from the UDP source). Its sFlow env `PORT` is now `SFLOW_PORT`.
- Helm: the goflow2 pod gets a second container (`udp-metrics`, port 9100) and a PodMonitor
  `<release>-goflow2-udp` when `monitoring.serviceMonitors.enabled`. Set
  `goflow2.udpMetrics.enabled: false` to keep the 0.1.0 pod shape.

### Known limitations

- A hard UDP flood can run goflow2 out of memory: its default internal queue holds 1,000,000
  packets per listener (9000-byte buffers), more than the 256M (Docker) / 512Mi (Helm) limit
  (present in 0.1.0 too; see `goflow2/README.md`, *UDP loss*). `make test-udp-loss` sends a fixed
  datagram count so it stays below that.
- goflow2 v2.2.7 does not set `SO_RCVBUF`: its sockets get the host's `net.core.rmem_default`.

## [0.1.0] - 2026-12-05

First release, for an internal **pilot** below the measured capacity (see "Sizing" below).
Requirements: [docs/prd-netflow-pipeline.md](docs/prd-netflow-pipeline.md). Pinned versions:
[docs/versions.md](docs/versions.md).

### Added

- **Docker stack** (PRD milestone 1, `deploy/docker/`, `make up` / `make smoke`): goflow2 v2.2.7
  (NetFlow v5/v9, IPFIX, sFlow) -> Kafka `flows-raw` (24 partitions) -> Redpanda Connect 4.121.0 ->
  replicated ClickHouse 26.8 LTS (2 replicas + Keeper, distributed tables) -> Grafana 13.3, with
  demo flow sources (NetFlow v5 generator, sFlow demo agents).
- **Schema, rollups and dashboards** (milestone 2): `sanzu.flows` (43 columns, `docs/schema.md`),
  `flows_1m` / `flows_5m` / `flows_1h` rollups via materialized views (`docs/rollups.md`), idempotent
  migrations, dashboards Traffic overview, Top talkers, Exporters and interfaces, Raw flow search,
  with a per-range table choice and a "Count" filter for boundary counting (no double counting of
  a flow seen at several exporters).
- **Enrichment** (milestone 3, `docs/enrichment.md`): exporter, interface, own-prefix and GeoIP/ASN
  processors from CSV and MMDB sources compiled into `connect/data/gen/`; misses are stored and
  flagged in `enrich_missing`, never dropped; a missing or corrupt data file degrades only its
  processor. Sampling rate from inventory, export-interval resolution, exporter onboarding guide
  (`docs/onboarding-exporter.md`).
- **Error handling**: undecodable records and rows ClickHouse rejects go to Kafka `flows-dlq` with
  the error in header `sanzu_error`; transient ClickHouse errors are retried without limit; offsets
  are committed only after ClickHouse acknowledges (at-least-once).
- **Monitoring** (PRD 7.7): Prometheus with goflow2, Kafka (kafka-exporter), Connect and ClickHouse
  scrapes, recording and alert rules with promtool unit tests (lag, drops, DLQ, unknown exporters
  and sampling rates), pipeline health dashboard.
- **Helm chart** `deploy/helm/sanzu` (milestone 5): Strimzi Kafka (KRaft, TLS + SCRAM, ACLs),
  Altinity ClickHouse + Keeper (TLS, per-purpose users, NetworkPolicy, query-log TTL), goflow2
  behind a UDP LoadBalancer, Connect replicas in one consumer group, migrations hook Job, S3 backups,
  restricted pod security; no sample enrichment data unless `connect.sampleData=true`. Tested with
  lint/kubeconform (`make test-helm`) and a kind install with one pod killed per tier
  (`make helm-kind`).
- **Connect autoscaling** (Helm, `connect.autoscaling`): optional HorizontalPodAutoscaler on CPU,
  `maxReplicas` capped at the `flows-raw` partition count.
- **Load test B** (milestone 4, `make bench-loadtest`, `docs/benchmarks/load-test-b.md`) and the
  enrichment micro-benchmark (`make bench-enrichment`).
- **Release record**: this changelog, `VERSION`, `make test-release`, `make check` (every
  stack-free check), Woodpecker CI (`.woodpecker.yaml`, `ci/run.sh`): stack-free checks on every
  push, full suite on `main`, cron and manual runs.

### Decided

- **E8 benchmark gate: not met on the 16-vCPU test host; Connect is kept** (owner decision
  2026-12-05). Connect sustained about 32k flows/s on 16 vCPUs with input batching on; the Go
  consumer will not be built. Throughput scales with Connect replicas (up to the 24 partitions of
  `flows-raw`); size by the table in `docs/benchmarks/load-test-b.md#sizing`.

### Sizing

Measured on the shipped configuration (input batching off): ~2,450 flows/s per Connect core
with all four enrichment processors, ClickHouse ~0.11 cores per 1,000 flows/s. The chart defaults
(3 Connect replicas x 1 CPU request) suit ~5,000 flows/s. The shipped configuration was measured up
to 19,569 flows/s (Connect saturated) and kept up at 16,000 flows/s; for a pilot up to ~30,000 flows/s
the estimate (extrapolated, not measured) is about 5 Connect replicas x 4 CPU and 2 ClickHouse
replicas x 3 CPU. Table and scaling guide:
[docs/benchmarks/load-test-b.md](docs/benchmarks/load-test-b.md#sizing) and
[deploy/helm/README.md](deploy/helm/README.md#sizing-and-scaling).

### Known limitations

- No LICENSE file (owner decision pending); internal use only.
- The 50,000 flows/s gate (PRD E8/T6) was not met on one 16-vCPU host; it needs more Connect cores
  (see Sizing).
- Input batching ships off, so a rejected row sends only itself to `flows-dlq`; turning it on is
  faster but a rejected row then sends its whole input batch, and a DLQ replay would duplicate the
  batch's good rows. There is no DLQ replay tool yet.
- Migrations run as a `post-install,post-upgrade` hook: a release that adds a column can route rows
  to `flows-dlq` until the hook finishes.
- `kafka.topics.*.name` and `clickhouse.cluster` values are not wired through everywhere; keep the
  defaults.
- The Bento exit path (PRD E2) is checked by lint and unit tests only.
- CI (`.woodpecker.yaml`) has not yet run on the Woodpecker agent; the repo must be enabled and
  trusted there first.
