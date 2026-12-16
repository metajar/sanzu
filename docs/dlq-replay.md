# DLQ replay

Inspect `flows-dlq` and re-send its records once the cause is fixed. The tool is
`connect/dlq/` (`replay.sh` with `replay.yaml`, or `replay-at-least-once.yaml` in at-least-once mode), run in the Sanzu Connect image.

**Unreleased:** in exactly-once delivery mode (the default of the unreleased chart and Docker stack, [delivery.md](delivery.md)) replay goes through the same ClickHouse sink as the pipeline and is repeatable: [Exactly-once mode](#exactly-once-mode-unreleased). Everything below that is not under that heading describes at-least-once mode, which is what 0.1.x ships.

## What is in the DLQ

`connect/pipeline.yaml` (and `pipeline-at-least-once.yaml`) write two kinds of record:

| `sanzu_stage` | Payload | Why it is there | Replay does |
|---|---|---|---|
| `decode` | the record as read from `flows-raw` | decode or normalize failed | produces it to `flows-raw` again (same key) |
| `insert` | the JSON row (JSONEachRow, `sanzu.flows` columns) | ClickHouse rejected it with a data error | inserts it into `sanzu.flows` |

Headers: `sanzu_error`, `sanzu_stage`, `sanzu_input_batch`, `sanzu_source`
(`topic:partition:offset` of the `flows-raw` record, for the [provenance
audit](schema.md#audit)), and on records that came back after
a replay `sanzu_replay_run` (which run) and `sanzu_replay_of` (the first dead-lettering,
`topic:partition:offset`). Records written by 0.1.0 have only `sanzu_error`: they count as
`insert` if it names a ClickHouse error (`Code: N` or `(400)`), else `decode`. A 0.1.0 `insert`
record cannot say whether its input was batched, so it is skipped (`skipped_legacy`) unless
`--include-legacy`: see [Duplicates](#duplicates-the-guarantee-and-its-limits).

A record's **class** is `<stage>:<ClickHouse code>`, e.g. `insert:469` (constraint violated),
`insert:16` (no such column), `decode:`.

## Use: Docker stack

```sh
make dlq-replay ARGS="--dry-run"                      # what is there, with samples
make dlq-replay ARGS="--dry-run --class insert:469"
# fix the cause, then
make dlq-replay ARGS="--class insert:469"
```

| Option (env) | Meaning |
|---|---|
| `--dry-run` (`REPLAY_DRY_RUN=true`) | count per class and action, show samples; no writes, no consumer group |
| `--class REGEX` (`REPLAY_CLASS`) | only matching classes (`'^decode'`; in `ARGS`, write a `$` as `$$`) |
| `--from` / `--to` (`REPLAY_FROM`, `REPLAY_TO`) | by the time the record was dead-lettered: unix seconds or RFC3339 |
| `--group NAME` (`REPLAY_GROUP`) | consumer group holding the position, default `sanzu-dlq-replay` |
| `--include-batched` (`REPLAY_INCLUDE_BATCHED=true`) | see below: **may duplicate** |
| `--include-legacy` (`REPLAY_INCLUDE_LEGACY=true`) | also insert rows dead-lettered by 0.1.0; see below |
| `--samples N` (`REPLAY_SAMPLES`) | samples of a dry run, default 5 |
| `--idle S` (`REPLAY_IDLE`) | stop after S seconds with nothing left to do, default 20 |

Output: one JSON line per record (`action`, `class`, `partition`, `offset`), then a summary.

| action | Meaning |
|---|---|
| `replayed` | inserted, or produced to `flows-raw` (in a dry run: would be) |
| `redlq` | ClickHouse still rejects it: back in `flows-dlq` with the new error |
| `skipped_filter` | not selected by `--class` / `--from` / `--to` |
| `skipped_batched` | insert record from a batched input |
| `skipped_legacy` | insert record written by 0.1.0 (no `sanzu_stage`): batching unknown |
| `skipped_own_run` | this run dead-lettered it; left for the next run |
| `deferred_newer` | dead-lettered after this run started; left for the next run |

The exit status is non-zero for bad options, a Connect failure, or Kafka connection or
authorization errors. `redlq` records do not fail the run: read the summary.

A replayed `decode` record goes through the pipeline again, so its outcome shows there, not in
the replay's summary: check the rows, or look for records with your run id in `flows-dlq`.

## Use: Kubernetes (Helm)

The Job runs as Connect's Kafka user and ClickHouse user. The release must be upgraded to a
chart with this feature first (it adds the user's ACLs). Render the Job alone, with the
release's own name, namespace and values, so that Secret and cluster names match:

```sh
helm get values sanzu -n sanzu -o yaml > values.yaml
helm template sanzu deploy/helm/sanzu -n sanzu -f values.yaml \
  --set dlqReplay.enabled=true --set dlqReplay.dryRun=true --set dlqReplay.class=insert:469 \
  --show-only templates/connect/dlq-replay.yaml | kubectl apply -n sanzu -f -
kubectl logs -n sanzu -f job/sanzu-dlq-replay
kubectl delete -n sanzu job/sanzu-dlq-replay configmap/sanzu-dlq-replay
```

`dlqReplay.dryRun` defaults to **true**: set it to `false` to write. A Job cannot be changed,
so delete it before the next run. Values: `dlqReplay.{dryRun,class,from,to,group,includeBatched,includeLegacy}`
(quote an RFC3339 time). The Kafka user may read every group starting with `dlqReplay.group`
as installed, so `sanzu-dlq-replay-decode` works without an upgrade. A plain `kubectl run` is
not offered: the pod needs the user's Secrets, two CAs and the tool's files.

`make helm-kind` runs exactly this on a kind cluster (TLS, SCRAM, the ACLs): ClickHouse rejects
every 5th flow for a while, then a dry run must count them and write nothing, a replay must store
each exactly once, and a second run must replay none.

## Exactly-once mode (unreleased)

`SANZU_DELIVERY=exactly-once` (Helm `connect.delivery`, the default) makes `replay.sh` run `replay.yaml`. An `insert` record goes through the sink `sanzu_clickhouse` in its `rows` mode, the same code as the pipeline:

- the sink first looks the row up by the `flows-raw` partition and offset the row itself carries (`kafka_partition` and `kafka_offset` in its JSON: the provenance of the original record, not the DLQ topic's own partition and offset) (the `prov_units` projection, [schema.md](schema.md#exactly-once-delivery-what-it-needs-from-the-schema)) and **does not insert a row that is stored**; the rest goes with the deduplication token `sanzu-dlq:<topic>:<partition>:<offset>` of the record's first dead-lettering and is re-sent after any error until ClickHouse acknowledges it;
- the sink sends the row to its shard itself, so `REPLAY_SHARDS` is not used;
- a row ClickHouse rejects as bad data goes back to `flows-dlq` (`redlq`), as before.
- the replay does not heal rollups and does not count: if a replay is killed, or its INSERT fails, after ClickHouse stored the row in raw and before the rollups got it, the next replay finds the row stored and goes on, so the rollups stay short by that row and no sink counter shows it. `SanzuRollupMismatch` shows it for `flows_1m`, `flows_5m` and `flows_1h` only for the last 3 closed hours and each hour again up to 48 to 49 hours after it ended; `flows-dlq` keeps its records 168 hours, so a replay of older records has no alert. After a replay run `clickhouse/verify_rollups.sh` over the hours it touched (whole ended hours, not older than 6 days), and the fix is a [rebuild of that hour](rollups.md#rebuild-a-rollup-from-raw) (from reading the code, not reproduced in a test).

What follows for the guarantee:

- **A row without provenance** (no `kafka_*` in its JSON, or the 65535 sentinel; for example one stored before migration 0200) cannot be looked up: it takes the plain path with its own token (`sanzu-dlq:<topic>:<partition>:<offset>`), so a second replay of it is protected only by ClickHouse's deduplication window, as in at-least-once mode.
- **A second replay of insert records that carry provenance is a no-op while their rows are in raw** (15 days): new group, reset group, or the same run repeated after a hard kill. This does not depend on the 1-hour deduplication window or on one shard, which are the limits of the best-effort token below. After the raw TTL a repeat stores them again.
- **`sanzu_input_batch` is always 1.** An insert record is exactly the row that was rejected, never a row of a rejected batch, so `skipped_batched` does not occur and `--include-batched` has no work to do. Records written by 0.1.x can still carry a larger value, or none (`skipped_legacy`): handle them as in the at-least-once section.
- **Decode records are still produced to `flows-raw` again and get new offsets**, so the rows they make are new records to the pipeline. Replaying a decode record twice stores its flow twice. This is the one duplicate of exactly-once mode that replay can create, and it is outside the guarantee ([delivery.md](delivery.md)). The provenance audit cannot see it.
- Replay writes rows with their original `kafka_partition` and `kafka_offset`, so the audit and `SanzuProvenanceDuplicates` treat replayed rows like any others.

Rate: the sink looks the row up before it inserts, so a replay of one-row records costs a lookup and an INSERT per record. A figure measured for that path is not available at the time of writing.

## Duplicates: the guarantee and its limits

**Guarantee: each DLQ record is replayed once per consumer group, except the records of the last
moments of a run that died hard.** A record's offset is committed only after the INSERT (or the
produce) was acknowledged, and every skipped record is reported. The INSERT pins
`distributed_foreground_insert=1`, so the acknowledgement means the row is stored on its shard,
not queued. The exception: offsets are committed about once a second, so a run killed hard
(SIGKILL, OOM, node loss) after an ack but before the next commit, or an INSERT that ClickHouse
completed but whose reply timed out (30 s) and was retried, sends those records again. Insert
records then depend on the token below (best effort); **decode records are produced to
`flows-raw` again and their rows stored twice.** A clean stop (Ctrl-C, `kubectl delete job`)
shuts Connect down gracefully and commits first (an interrupted and resumed run stored no extra
rows in testing). So:

> **Do not reset or delete a group, or replay with a new one, over classes already replayed.**

Which records are safe to send at all:

- **Insert records were not stored**: the pipeline dead-letters a row only after an INSERT of
  that row alone failed. One exception: with input batching
  (`CONNECT_INPUT_BATCH_COUNT` / `connect.pipeline.inputBatchCount` > 1) a rejected row takes
  its whole input batch to the DLQ, and the good rows of that batch *were* stored. Nothing in a
  record says which is which, so all of them are `skipped_batched`. `--include-batched` inserts
  them anyway; use it only after checking the rows are missing, or accept duplicates.
- **Records written by 0.1.0** carry no `sanzu_stage` / `sanzu_input_batch`. 0.1.0 already had
  `connect.pipeline.inputBatchCount` (`CONNECT_INPUT_BATCH_COUNT`), so its `insert` records may be
  good rows of a rejected batch: they are `skipped_legacy` by default. If that install always ran
  with the shipped default (batching off, count 1), they were not stored: replay them with
  `--include-legacy` (Helm `dlqReplay.includeLegacy=true`).
- **Decode records never reached ClickHouse**, so re-producing them adds nothing twice (apart
  from the hard-kill exception above).

**Safety net (best effort, insert records only).** A run killed after an ack but before the
commit (up to about a second of work) sends those records again. Each INSERT therefore carries
`insert_deduplication_token=sanzu-dlq:<topic>:<partition>:<offset>` of the record's *first*
dead-lettering (a `redlq` copy keeps it), with `async_insert=0`, `insert_deduplicate=1` and
`deduplicate_blocks_in_dependent_materialized_views=1` (rollups) set on the request. (At-least-once mode; exactly-once mode looks the row up first.) It also
makes a re-run with a fresh or reset group a no-op, **but only**:

- **within the dedup window**: ClickHouse 26.8 defaults keep a token for **1 hour**
  (`replicated_deduplication_window_seconds`) and for at most the last 10,000 inserted blocks
  of the table (`replicated_deduplication_window`), live inserts included, so on a busy cluster
  much less than an hour;
- **on a single-shard cluster**. Before migration 0203 `sanzu.flows` places rows with `rand()` and a shard knows only
  its own tokens (0203, unreleased, shards by `kafka_partition + kafka_offset`, but this mode does not use that). With more than one shard, assume a repeat duplicates. (The tool also pins a
  token to one shard, `insert_shard_id` from `REPLAY_SHARDS`, which Helm sets from
  `clickhouse.shardsCount`. That narrows the risk but is not tested on a real multi-shard
  cluster, and changing the shard count moves the pins.)

Outside those limits a second replay **duplicates insert rows**. **Decode re-produces are never
deduplicated**: the same records sent twice are stored twice.

## Provenance of replayed rows

Raw rows name their `flows-raw` record ([schema.md](schema.md#provenance)). Replay keeps "the
same `(kafka_partition, kafka_offset)` twice = the same flow twice":

- **Insert records** are inserted as they are, so the row has the pair of its original record.
  If it was in fact stored already (`--include-batched`, `--include-legacy`, or a repeat past
  the safety net above), the audit reports it as a duplicate.
- **Decode records** are produced to `flows-raw` again, so the row gets the pair of the new
  record. The original offset stays without a row, and the audit counts it as `dead_lettered`
  while the DLQ record exists. The row keeps its old `time_received`, so it can lie far from its
  neighbours in offset order. Replaying a decode record twice gives two pairs: the audit cannot
  see that duplicate.
- Rows of insert records dead-lettered by 0.1.x have no provenance.

## After an interrupted replay (exactly-once mode)

A replay that was interrupted (Ctrl-C, a killed container or Job pod) or ended with an error may have stored a row in raw before its rollups got it (from reading the code; see the [residual](delivery.md#residuals)). Nothing counts that, so check:

1. **Run the replay again until it finishes.** The same group resumes where it stopped.
2. **Check the rollups for the affected hours** with `clickhouse/verify_rollups.sh`. The affected hours are those of the replayed flows' own `time_received`, **not** the hour of the replay; `replay.sh` prints them (UTC) on stderr when it is interrupted or fails, up to 20. Only hours that have ended can be checked, and not older than 6 days:
   - Docker: `clickhouse/verify_rollups.sh --docker [--project NAME] --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'` (`--to` exclusive)
   - Kubernetes: `clickhouse/verify_rollups.sh --helm --namespace NS --release NAME --from ... --to ...`

   Exit 0 means every hour agrees on every replica; 1 means a difference (one line per difference on stdout); 4 means no difference, but a named hour has no row at all, neither in raw nor in the five tables (nothing was compared there; check that you named the right hours); 5 means it could not check (a replica does not answer, or an hour is still changing).
3. **If it reports a shortfall, rebuild those hours from raw** as in [rollups.md](rollups.md#rebuild-a-rollup-from-raw) (with the [rule](rollups.md#when-connect-may-keep-running-exactly-once-mode) for Connect, and no replay running), and run the check again until it exits 0.

A run killed hard prints nothing, so do this after any replay you know or suspect was interrupted. An earlier run's hours are not known to the next run.

## Position of a group

A run commits each record to its group once it has been dealt with, so an interrupted run
(Ctrl-C, a deleted Job) resumes where it stopped. Consequences:

- **Skipped records are passed too** (`skipped_filter`, `skipped_batched`, `skipped_legacy`). To replay another
  class or time range later, use **another `--group`** (it reads the topic from the start), with
  a `--class` / `--from` / `--to` that excludes everything already replayed.
- A run takes only what was in the DLQ when it started. What arrives later, including its own
  `redlq` records, is not committed: the next run of the same group picks it up. A record that
  can never succeed is therefore retried once by every run.
- A dry run has no group: it scans the **whole retained topic**, not only what is after some
  group's position.
- Kafka drops the offsets of a group unused for 7 days (broker default). Such a group starts
  from the oldest record again: treat it as a new group (see the guarantee above).

## Failures during a run

A data error from ClickHouse (same list as `connect/pipeline.yaml`) sends the record back to
the DLQ. Anything else (ClickHouse down, timeouts, 5xx such as too many parts, wrong password)
is retried until it succeeds; the run does not end meanwhile, and the errors are on stderr.

**A field the table has no column for** (`Code: 117 ... Unknown field found while parsing`) is
retried too, as in the pipeline, although other `Code: 117` errors are data errors. The run waits
on that record, printing the error, and goes on once the column exists (apply the missing
migration). If no migration will add the column (a misspelt field from a custom processor), stop
the run with Ctrl-C: the record is not committed, so every run of that group that selects its
class will wait on it again. Its class is `insert:117`, which it shares with other parse errors.

## Limits

- **Speed.** Insert records go one INSERT at a time per DLQ partition (the chart's DLQ has one).
  Measured on the Docker stack: **about 8 rows/s** (554 rows in 70 s; one-row INSERT median
  108 ms server-side), so 10,000 rows take about 20 minutes. Each INSERT also makes a small part
  for ClickHouse to merge. For a very large DLQ, consider loading the rows in bulk by hand.
- Recreating the DLQ topic restarts offsets, so new records can reuse tokens still remembered:
  such a row would be silently dropped. With Connect stopped, deduplication records do not expire: ClickHouse expires them relative to each table's newest record, not the clock, so waiting does not clear them. In exactly-once mode raise the generation first (`clickhouse/raise_generation.sh`, [the runbook](operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill)): replay rows then carry the new generation in their token and are not taken for stored ones (from the token format). In at-least-once mode there is no such step: do not replay records whose tokens may still be inside the deduplication window.
- In at-least-once mode the pipeline itself is at-least-once: if it dead-lettered a row twice, replay inserts it twice.
- Dry runs read partitions 0-255; a real run supports up to 63 DLQ partitions.

## Reading records by hand

```sh
# Docker (<project> = COMPOSE_PROJECT_NAME in .env, default docker): last 5 per partition
docker run --rm --network <project>_default edenhill/kcat:1.7.1 -b kafka:9092 \
  -t flows-dlq -C -o -5 -e -q -f '%p:%o %T %h\n%s\n'

# replay position of a group
docker compose -f deploy/docker/compose.yaml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group sanzu-dlq-replay
```

On Kubernetes the dry run is the easiest way in; the broker pods' `kafka-console-consumer.sh`
needs a client config with the TLS and SCRAM settings of a user that may read the topic.
`decode` payloads are binary (length-prefixed protobuf, see `connect/pipeline.yaml`).
