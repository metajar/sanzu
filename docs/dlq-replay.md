# DLQ replay

Inspect `flows-dlq` and re-send its records once the cause is fixed. The tool is
`connect/dlq/` (`replay.sh` + `replay.yaml`), run in the pinned Connect image.

## What is in the DLQ

`connect/pipeline.yaml` writes two kinds of record:

| `sanzu_stage` | Payload | Why it is there | Replay does |
|---|---|---|---|
| `decode` | the record as read from `flows-raw` | decode or normalize failed | produces it to `flows-raw` again (same key) |
| `insert` | the JSON row (JSONEachRow, `sanzu.flows` columns) | ClickHouse rejected it with a data error | inserts it into `sanzu.flows` |

Headers: `sanzu_error`, `sanzu_stage`, `sanzu_input_batch`, and on records that came back after
a replay `sanzu_replay_run` (which run) and `sanzu_replay_of` (the first dead-lettering,
`topic:partition:offset`). Records written by 0.1.0 have only `sanzu_error`: they count as
`insert` if it names a ClickHouse error (`Code: N` or `(400)`), else `decode`, and as batch 1.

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
| `--samples N` (`REPLAY_SAMPLES`) | samples of a dry run, default 5 |
| `--idle S` (`REPLAY_IDLE`) | stop after S seconds with nothing left to do, default 20 |

Output: one JSON line per record (`action`, `class`, `partition`, `offset`), then a summary.

| action | Meaning |
|---|---|
| `replayed` | inserted, or produced to `flows-raw` (in a dry run: would be) |
| `redlq` | ClickHouse still rejects it: back in `flows-dlq` with the new error |
| `skipped_filter` | not selected by `--class` / `--from` / `--to` |
| `skipped_batched` | insert record from a batched input |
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
so delete it before the next run. Values: `dlqReplay.{dryRun,class,from,to,group,includeBatched}`
(quote an RFC3339 time). The Kafka user may read every group starting with `dlqReplay.group`
as installed, so `sanzu-dlq-replay-decode` works without an upgrade. A plain `kubectl run` is
not offered: the pod needs the user's Secrets, two CAs and the tool's files.

## Never duplicating stored rows

- **Insert records were not stored**: the pipeline dead-letters a row only after an INSERT of
  that row alone failed. One exception: with input batching
  (`CONNECT_INPUT_BATCH_COUNT` / `connect.pipeline.inputBatchCount` > 1) a rejected row takes
  its whole input batch to the DLQ, and the good rows of that batch *were* stored. Nothing in a
  record says which is which, so all of them are `skipped_batched`. `--include-batched` inserts
  them anyway; use it only after checking the rows are missing, or accept duplicates.
- **A repeated insert is a no-op**: one row per INSERT, with
  `insert_deduplication_token=sanzu-dlq:<topic>:<partition>:<offset>` of the *first*
  dead-lettering (a `redlq` copy keeps it, so original and copy share the token). This covers
  an interrupted run, and a second run over the same records, **while ClickHouse still
  remembers the token** (see limits). The rollup views are deduplicated with it.
- **Several shards**: `sanzu.flows` places rows with `rand()` and a shard knows only its own
  tokens, so the token also picks the shard (`insert_shard_id`; `REPLAY_SHARDS`, set by Helm
  from `clickhouse.shardsCount`).
- **Decode records never reached ClickHouse**, so re-producing them adds nothing twice. It is
  at-least-once, like the pipeline: a run killed between the produce and the offset commit
  (up to about a second of work) sends those again, and **a second group re-sends everything**.
  Nothing deduplicates those: replay decode records with one group only.

## Position of a group

A run commits each record to its group once it has been dealt with, so an interrupted run
(Ctrl-C, a deleted Job) resumes where it stopped. Consequences:

- **Skipped records are passed too** (`skipped_filter`, `skipped_batched`). To replay another
  class or time range later, use **another `--group`**, which reads the topic from the start.
  For insert records that is safe within the dedup window; for decode records see above.
- A run takes only what was in the DLQ when it started. What arrives later, including its own
  `redlq` records, is not committed: the next run of the same group picks it up. A record that
  can never succeed is therefore retried once by every run.
- A dry run has no group: it scans the **whole retained topic**, not only what is after some
  group's position.
- Kafka drops the offsets of a group unused for 7 days (broker default). Such a group starts
  from the oldest record again.

## Failures during a run

A data error from ClickHouse (same list as `connect/pipeline.yaml`) sends the record back to
the DLQ. Anything else (ClickHouse down, timeouts, 5xx such as too many parts, wrong password)
is retried until it succeeds; the run does not end meanwhile, and the errors are on stderr.

## Limits

- **Dedup window.** ClickHouse 26.8 defaults keep a token for **1 hour**
  (`replicated_deduplication_window_seconds`) and for at most the last 10,000 inserted blocks
  of the table (`replicated_deduplication_window`), live inserts included. On a busy cluster
  that can be much less than an hour. Beyond it, only the group's position protects you:
  do not replay insert records again with a new group (or a lapsed one) later.
- **Speed.** Insert records go one INSERT at a time per DLQ partition (the chart's DLQ has one).
  Measured on the Docker stack: **about 8 rows/s** (554 rows in 70 s; one-row INSERT median
  108 ms server-side), so 10,000 rows take about 20 minutes. Each INSERT also makes a small part
  for ClickHouse to merge. For a very large DLQ, consider loading the rows in bulk by hand.
- Recreating the DLQ topic restarts offsets, so new records can reuse tokens still remembered:
  such a row would be silently dropped. Wait out the window before replaying after that.
- The pipeline itself is at-least-once: if it dead-lettered a row twice, replay inserts it twice.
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
