# Delivery: what Sanzu guarantees between Kafka and ClickHouse

Since 0.2.0 the default is exactly-once; releases 0.1.x (including 0.1.1) are at-least-once only. Numbers in this
page are only ones a run produced; where a test has not run yet, the page says so.

Sanzu has two delivery modes. Both run on the Sanzu build of Connect (the chart refuses the stock `redpandadata/connect` image in either mode,
because the pipelines need the `sanzu_enrichers` processor). The other exit path is the Bento adapter (`sanzu-bento`).

| Mode | Pipeline | Select with | What it means |
|---|---|---|---|
| **exactly-once** (default) | `connect/pipeline.yaml` | `connect.delivery: exactly-once` (Helm), `SANZU_DELIVERY=exactly-once` (Docker) | Raw holds each `flows-raw` record once, across Connect restarts, rebalances and lost replies. Rollups are exact except after an in-ClickHouse write failure (below). |
| **at-least-once** | `connect/pipeline-at-least-once.yaml` (the 0.1.x pipeline) | `connect.delivery: at-least-once`, `SANZU_DELIVERY=at-least-once` | A block that ClickHouse stored but Connect did not commit is stored again. The fallback and the rollback. |

## The guarantee (exactly-once mode)

**Raw is exact.** For every `flows-raw` record that Connect stores, `sanzu.flows_local` holds it once on every replica, across:

- a Connect crash or kill at any point;
- an INSERT whose reply is lost or times out;
- a ClickHouse replica crash or restart during an INSERT;
- consumer-group rebalances (scaling, rolling restart, a member lost while its writes are still in flight);
- different batch boundaries on replay;
- a replay at any later time while the row is still in raw, and a consumer-group reset.

**Rollups are exact except after an in-ClickHouse write failure.** `flows_1m`, `flows_5m` and `flows_1h` count a stored record once, with
one exception that Sanzu cannot prevent: ClickHouse writes the raw rows and then pushes them to the three rollups through materialized views,
and those two steps are not one atomic commit ([ClickHouse issue 104661](https://github.com/ClickHouse/ClickHouse/issues/104661)). If a
push fails after the raw commit (a ClickHouse crash between the two, or a failure inside one rollup's view), the rollups are **short**.
If that failure is combined with a race at the same position between two writers, they can be **short or over**, and all three can be over by the same amount and agree
with each other. One failing push aborts all three. The sink counts the cases it can see
(`sanzu_sink_rollups_unverified_total`, `sanzu_sink_claims_lost_total`), not all of them. The rollup reconciliation reports the difference
about 30 minutes after the hour ends, and **a rebuild from raw fixes it, after the provenance audit shows raw is clean** (a rebuild copies raw into the rollups, so it is right only when raw is). The triage is in [the runbook](operations-runbook.md#sanzurollupmismatch) and [rollups](rollups.md).

**A stop during an INSERT of unknown outcome is healed or counted.** A graceful stop (a rolling update) lets a sent INSERT finish: Connect's
`shutdown_timeout` is 45 s (an INSERT times out at 30 s and its identical retry follows), the output waits another `shutdown_grace` (15 s) for
INSERTs still being retried, and the container's stop grace period is 60 s (compose `stop_grace_period`, Helm `terminationGracePeriodSeconds`).
If the process is killed anyway (SIGKILL, or the grace ends) the raw part may have committed while its rollup pushes died with the query. The next owner
then finds the rows stored that it did not send. If the part is younger than `identical_retry_timeout` (10 min) it first checks whether the creating INSERT's rollup parts are in `system.part_log` (same query id in each of `flows_1m_local`, `flows_5m_local`, `flows_1h_local`, option `rollup_tables`): then the pushes happened, nothing was short and nothing happens (`result="mv_ok"`, not counted; a log that has not flushed is asked again after 8 s and a missing entry is never taken as OK). Otherwise it reads the creating INSERT back
from ClickHouse (token from `system.query_log`, row count from `system.part_log`, following merges), reads the rows of that INSERT (the rows with the original part's `_block_number`, which survives merges since migration 0205), requires them to be
the INSERT's row count and rows it holds, and re-sends the identical INSERT: raw drops it, healthy rollups drop it, the starved rollup receives it
(`sanzu_sink_rollup_heals_total{result="healed"}`). Following merges and mutations, a part with no creating event in the logs is skipped only when Keeper proves it older than
`identical_retry_timeout`: every deduplicated INSERT commits a deduplication record (the part's name, the commit time) in the same Keeper
transaction as its part, which a ClickHouse crash cannot lose; the part is old when those records reach back 12 minutes and none from the
last 12 minutes names a part sharing one of its block numbers. A part of unknown age is counted (`no_log`), never taken as old. When it cannot recover the INSERT exactly (no log entry, a token that is not the sink's,
the part was merged before migration 0205, rows that do not match, including a block number used twice, as after a re-created table) it only counts it (`sanzu_sink_rollups_unverified_total`, `sanzu_sink_rollup_heals_total{result}` with the reason, and a WARN). It never sends a
subset under the original token and never a fresh token for stored rows. Needs `system.part_log` and `system.query_log` enabled (ClickHouse
defaults; the chart and compose keep them), their columns granted to `sanzu_ingest`, `deduplicate_blocks_in_dependent_materialized_views = 1` in its profile and
`replicated_deduplication_window_seconds` of at least twice `identical_retry_timeout` (start-up checks). **Residual, rollups short:** (i) Connect stays down for longer than 10 min after a hard stop during an unknown INSERT: a part the new process first sees older than `identical_retry_timeout`, or a part with no log entry that Keeper shows older, is neither healed nor counted;
(ii) the heal cannot prove the row set (counted, see the metrics);
(iii) Keeper's deduplication records hide a young INSERT while looking complete: only when count eviction (`replicated_deduplication_window` = 100,000) reaches into the last 12
minutes, i.e. more than about 139 INSERTs/s per shard, and a heal reads between two batches of a cleanup. (A part's age is judged as of when the sink first saw it, however late the heal's query runs, and legacy `/blocks` records no longer vouch for the records' reach: only `deduplication_hashes` does.) The rollup reconciliation reports all of them, and a rebuild from raw fixes them after the provenance audit shows raw is clean.
**Counted without a shortfall:** for about 12 minutes after a ClickHouse replica crash (`identical_retry_timeout` + 2 min; the alert then
stays up to 30 minutes), a heal that meets parts committed shortly before the crash, whose log rows the crash lost, cannot prove their
pushes and counts them (`SanzuSinkUnverified`, `kind="rollups"`), even when the rollups are right. A count later than that is not explained
by the crash. Also counted: a heal whose Keeper query runs more than about `replicated_deduplication_window_seconds` -
`identical_retry_timeout` - 2 min after the sink first saw the part (8 minutes at the smallest window the sink accepts, twice
`identical_retry_timeout`; the heal's wait for every ClickHouse URL or a slow Keeper can take that long) can no longer prove any part old,
because the records it must see reach back further than the window keeps them: every part it meets with no log entry is then counted
(`no_log`), even when the rollups are right. It errs toward counting and cannot hide a short rollup. The reconciliation tells the two apart ([runbook](operations-runbook.md#rollup-heals-and-unverified-rollups-sanzu_sink_rollup_heals_total-sanzu_sink_rollups_unverified_total)).
Without the logs or grants the heal counts (`result="no_log"`) and never blocks ingestion; a heal read that fails is retried and after 3 failures counted as `no_log`.

The fault evidence is in [benchmarks/insert-faults.md](benchmarks/insert-faults.md#exactly-once-mode), and the
guarantee above is limited to what that matrix covers. Topology: the full matrix ran on one shard x two replicas, on the image with
the single-block INSERT. On two shards x two replicas (`make test-eo-2shard`), `retry-block`, `connect-kill`, `rebalance-stall` and `group-reset`
passed on that image (0 missing, 0 duplicates, rollups = raw; run on 68fe3db, rerun by the verifier on 1bb7366);
`sigterm-during-unknown-insert` ran on two shards only before that change. The heal's age rule for parts with no log entry (Keeper's
deduplication records, d278311) ran under faults on one shard x two replicas, and on two shards x two replicas without a ClickHouse
crash (verifier, 3b0a7da).

### Conditions

1. Every Connect replica runs the same pipeline version in exactly-once mode against the same schema (dead-letter decisions must agree).
   Scale Connect to 0 before any upgrade that changes the Connect image, the pipeline or the schema, and before a
   change of delivery mode in either direction. Old and new pods writing the same partitions during a rolling update can store
   rows twice.
2. Raw retention must outlast Kafka retention plus the longest consumer lag. The chart checks `retentionHours` + 24 h against the 15-day raw TTL
   (360 h). If a replayed row has already expired from raw, it is stored again and counted again in `flows_1h` (365 days). Rows with
   `time_received` = 0 land in 1970 and expire at once; replays of them always re-insert.
3. A partition waits when a stored part is on a replica that does not answer. After `visibility_timeout` (60 minutes) it proceeds and may
   store that block twice; that is counted (`sanzu_sink_unverified_blocks_total`, critical). It never waits longer, so Kafka retention is not at risk.
4. A partition that keeps failing transiently holds, with an alert, until the cause is fixed.
5. The heal needs ClickHouse `system.part_log` and `system.query_log` enabled (the defaults), and `sanzu_ingest` must have its column-level grants on them
   (`users.xml`, or `chi.yaml` in the chart). Connect refuses to start if `deduplicate_blocks_in_dependent_materialized_views` is not 1 for `sanzu_ingest`
   or the deduplication window in seconds is below twice `identical_retry_timeout`.
6. Every materialized view on `flows_local` is part of the guarantee: new targets must be replicated tables with a
   `replicated_deduplication_window` of at least 100000, and a view must not fail on data raw accepts.
7. `replicated_deduplication_window` on `flows_local` and the rollups stays at 100000 or more while Connect runs; the sink checks it only at
   start-up. Lowered at runtime (to 0 in the `keeper-stall-nodedup` fault), a first INSERT that commits after its retry was sent is stored
   next to it, and the sink cannot count it: 548 and 500 duplicate rows in two of three runs
   ([insert-faults](benchmarks/insert-faults.md#exactly-once-mode)).
8. Never `ALTER` an insert materialized view (`MODIFY QUERY`, `MODIFY COMMENT`, `SQL SECURITY`, ...) while Connect runs. On ClickHouse 26.8, an MV's deduplication id includes the view's identity, which is its name after CREATE, ATTACH or a restart but its UUID after any ALTER on the MV in that server process (from the ClickHouse 26.8.55.16 source, `InsertDeduplication.cpp`, found in wave-b's work). A block re-sent across the ALTER then counts twice in the rollups. Procedure: stop Connect (scale to 0), ALTER, then RENAME the view away and back (back to the name form), then start Connect. Sanzu's migrations do this, and `make test` rejects a migration that ALTERs an insert MV without the rename pair (`tests/migrations_mv_alter.sh`).

### Out of scope

UDP loss before the collector; goflow2 producing a record twice (two offsets); duplicates upstream of Kafka; manual INSERTs;
`ALTER ... DELETE` on raw (a later replay re-inserts the rows; see [schema](schema.md#deleting-raw-rows-gdpr-style)); the rollup rebuild procedure
(it uses `deduplicate_insert='disable'`); Keeper data loss; parts lost before replication; and a second [DLQ replay](dlq-replay.md) of `decode`
records, which are re-produced with new offsets and so stored again.

## How it works

1. **Blocks.** The Kafka input cuts each partition into blocks of consecutive records (`blocks.count`, default 1000, or `blocks.period`,
   default 5 s) and the `sanzu_block` processor stamps each block with a per-partition sequence number. The output writes a partition's blocks
   strictly in order: block *n* starts only after block *n-1* resolved.
2. **Claims.** A block is cut into claims: runs of consecutive rows of one day, at most `sink.maxRows` (50,000). One claim is one INSERT is
   one part. (Records of different days interleaved in one partition cost one INSERT per run; production traffic interleaves days only
   around midnight and collector clock skew.)
3. **Look up, then insert.** Before inserting, the sink asks ClickHouse which of the claim's (partition, offset) pairs are already stored,
   through the `prov_bm` projection (a bitmap of stored offsets per day, partition and 1024-offset bucket; [schema](schema.md)). It sends
   only the rest, with `insert_deduplication_token = <topic>:<partition>:<first offset>:<first time_received>:s<shards>`.
   Each claim is sent as **one INSERT parsed as one block**: the sink sets `input_format_parallel_parsing=0`, `max_insert_block_size=1048576`
   and `max_insert_block_size_bytes=0` on every INSERT itself. The reason: on ClickHouse 26.8 an HTTP INSERT body larger than 10 MiB
   (`min_chunk_bytes_for_parallel_parsing`) is parsed in chunks when `input_format_parallel_parsing=1` (the default) and each chunk gets its
   own deduplication id, so two writers' INSERTs with the same token but different rows could both be stored (identical re-sends were not affected).
   A settings profile or constraint that forbids changing these settings makes the INSERT fail with a config error; it does not silently
   weaken the guarantee.
4. **Retry identically.** After an error or an unknown outcome it sends the identical INSERT again (same rows, same token) until it is
   acknowledged, for at most `identicalRetryTimeout` (10 minutes, shorter than the deduplication window). A retry after a failed rollup push
   heals the rollups, because the raw part is recognised and the views push again.
5. **Verify.** After every INSERT the next lookup shows what is stored. A row leaves the work list only when it is visible in a committed part or
   was dead-lettered by this writer.
6. **Zombies need no fence.** Two writers claiming the same position: Keeper commits one, the loser's next lookup shows the winner's rows and
   it continues after them.
7. **Hits are confirmed** (only when a lookup before our own INSERT finds hits, i.e. a replay): a Detail query checks the part is committed and
   that `time_received` matches. A hit held by another identity (a recreated topic, a manual INSERT with the same offset) is counted
   (`sanzu_sink_foreign_offsets_total`) and the row is inserted ([runbook](operations-runbook.md#sanzusinkforeignoffsets)).
8. **Offsets are committed only after ClickHouse acknowledged** the block.

### Memory and shutdown

Held blocks cost memory (about 6 KB per row after enrichment, a third of that after the final `compact` step). The sink holds at most
`sink.maxInFlightRows` rows; the default `-1` derives the bound from the container's memory limit (40 % of the Go memory limit divided by 3 KB
per row), so the memory bound follows the limit you set. On Helm, exactly-once defaults to a 1 GiB Connect memory limit and at-least-once to 3 GiB (Docker: 1G for both).
The Kafka fetch is bounded by `blocks.fetchMaxBytes` (8 MiB per partition) and the un-acknowledged records per partition by
`checkpoint_limit` (20,000 by default; the chart checks that it is at least `blocks.count` and that partitions x
(ceil(`checkpoint_limit` / `blocks.count`) + 1) is at most 1024).

On SIGTERM the sink stops waiting, resolves what it can and leaves the consumer group, so a restart does not leave a ghost member holding
partitions for the session timeout. The stop time at the final defaults has not been measured on a quiet host; it is not quoted.

### Cost

ClickHouse sees one lookup per claim (about 6-7 ms of CPU each) and an INSERT per claim, at most
active partitions / `blocks.period` INSERTs per second. The extra storage for `prov_bm` is about 0.007 bytes per row. Measured against at-least-once
([benchmarks/exactly-once.md](benchmarks/exactly-once.md), one shard, with the Bloblang pipeline form): at 8,000 flows/s the same throughput, about 40 % less
Connect CPU and about twice the ClickHouse CPU per row (about +5 % across Connect, ClickHouse and Keeper); at a 50,000 flows/s target
both modes stop at about 18,000 rows/s: at-least-once limited by Connect CPU, exactly-once most likely by ClickHouse (its
INSERT replica at its CPU limit; correction in [benchmarks/exactly-once.md](benchmarks/exactly-once.md) and
[benchmarks/connect-profile.md](benchmarks/connect-profile.md)). With the native `sanzu_flow` pipeline ClickHouse limits both
modes on that bench, and ClickHouse's per-part cost dominates sizing ([benchmarks/k8s-lab-ceiling.md](benchmarks/k8s-lab-ceiling.md)).

## Metrics and alerts

| Metric | Meaning |
|---|---|
| `sanzu_sink_rows_total{result}` | rows `inserted`, `already_stored` (duplicates prevented) or sent to the `dlq` |
| `sanzu_sink_partition_blocked_seconds{partition,reason}` | a partition is waiting: `predecessor`, `visibility`, `transient`, `config` |
| `sanzu_sink_unverified_blocks_total`, `sanzu_sink_rollups_unverified_total` | the guarantee may have been broken for a block / a rollup could not be verified (critical) |
| `sanzu_sink_rollup_heals_total{result}` | stored parts whose rollup parts were all logged (`mv_ok`, nothing short), or whose rollups were re-sent (`healed`) or could not be recovered exactly (`no_log`, `foreign_token`, `not_in_claim`, `merged`, `rowset_mismatch`, `insert_failed`: also counted in `rollups_unverified`) |
| `sanzu_sink_claims_lost_total`, `sanzu_sink_foreign_offsets_total`, `sanzu_sink_settles_total` | races lost to another writer, offsets held by another identity, settle waits |
| `sanzu_sink_errors_total{class}` | `config` errors alert at once |
| `sanzu_sink_lookup_seconds`, `sanzu_sink_insert_seconds`, `sanzu_sink_insert_rows`, `sanzu_sink_detail_lookups_total` | lookup and INSERT cost |
| `sanzu_block_in_flight_rows`, `sanzu_block_budget_wait_seconds` | the memory budget |
| `sanzu_provenance_duplicate_rows`, `sanzu_provenance_check_age_seconds` | the scheduled check for duplicate (partition, offset) pairs in raw ([migration 0204](schema.md)) |

Alerts: SanzuSinkPartitionBlocked, SanzuSinkUnverified, SanzuSinkConfigError, SanzuSinkForeignOffsets, SanzuProvenanceDuplicates,
SanzuProvenanceCheckStale, SanzuRollupMismatch. Each has an entry in the [runbook](operations-runbook.md).

## Choosing a mode, and changing it

Keep exactly-once unless you have a reason. Use at-least-once if you must stay on the 0.1.x pipeline's behaviour (for example while you
validate the new pipeline), or as the rollback if exactly-once misbehaves on your data.

**Changing modes is not rolling.** Old and new pods writing the same partitions can store rows twice:

```sh
kubectl scale deploy/<release>-connect --replicas=0
helm upgrade <release> deploy/helm/sanzu --set connect.delivery=<mode> ...   # then scale back up (the chart does with replicas)
```

Docker: set `SANZU_DELIVERY` in `.env` and `make up` (it recreates the one Connect). `connect.pipeline.inputBatchCount` and `inputBatchPeriod`
are removed (`connect.blocks.*` replaces them); setting them fails the render. Migration 0203 raises the deduplication window on `flows_local`
and the rollup tables and re-creates the Distributed table with a new sharding key; it also blocks
lightweight `DELETE` on raw (see [schema](schema.md)).
