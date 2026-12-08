# Insert fault injection: loss and duplicates

Measured 2026-12-08 on the Docker stack (ClickHouse 26.8.55.16, 1 shard x 2 replicas, Redpanda
Connect 4.121.0, Kafka 4.4.0), `make test-insert-faults` (`tests/insert_faults.py`).

Host: 16 CPUs, 30 GiB, shared with other test stacks while measuring. 1-minute load average during
the fault runs was between 4 and 42 (given per run below).

## Result

- **No record was lost** in any run, under either setting: raw `flows_local` and the three rollups,
  on both replicas, held every produced record, and `flows-dlq` did not grow.
- **Every rollup equalled the raw rows** of its replica (flows, bytes and packets per exporter) in
  every fault run, duplicates included.
- **With `async_insert=0`** (now pinned) a resent identical batch was dropped every time. The only
  duplicates came from killing Connect before it committed its offsets.
- **With `async_insert=1`** (the server default since 26.2, and what Sanzu 0.1.1 ran) a resent batch
  is stored again when ClickHouse flushes it together with other inserts.

At-least-once means duplicates are possible. Sanzu is not exactly-once.

## Method

Each fault produces its own 150,000 records into `flows-raw`: 12 exporter addresses of its own
(spread over 8 to 12 of the 24 partitions), one unique `src_addr` per record and known `bytes` and
`packets`. The generator traffic keeps running and is not counted. Connect is stopped while the
records are produced, so the fault hits it while it works through a backlog, once at least 15 % of
the run is stored.

| Fault | What happens |
|---|---|
| `retry-block` | No fault: 4 blocks of 5,000 rows are inserted as `sanzu_ingest` into `sanzu.flows` together, then again together, then once more through clickhouse-02. 8 of the 12 INSERTs are resends. |
| `ch-kill` | SIGKILL of clickhouse-01 (Connect's insert endpoint), restarted 8 s later. |
| `connect-kill` | `docker pause` Kafka, so no offset can be committed; Connect inserts what it has already fetched; SIGKILL Connect; unpause Kafka; read the committed offsets; restart Connect. |
| `stall` | `docker pause` clickhouse-01 for 40 s (Connect's HTTP timeout is 30 s). |
| `keeper-stall` | `docker pause` clickhouse-keeper for 40 s: clickhouse-01 has the whole request but cannot commit it before Connect gives up and sends it again. |

After each fault the test waits until the `sanzu-connect` group has committed past every record it
produced, flushes the async insert queues, waits for abandoned INSERTs to finish, runs
`SYSTEM SYNC REPLICA` on both replicas for `flows_local` and the three rollup `_local` tables, and
counts. It also reads each record's Kafka partition and offset back from the topic, so a duplicate
can be traced to its offset.

- **missing**: produced records not in the table. For raw, produced ids not stored.
- **duplicates**: for raw, rows minus distinct ids. For a rollup, `sum(flow_count)` above the
  produced count.

The test fails on anything missing, on a rollup that differs from raw, on stored values that differ
from the produced ones, on `flows-dlq` growth, and when a fault turns out not to have taken effect
(no failed or late INSERT; for `connect-kill`, no stored record with an uncommitted offset).
Duplicates caused by a fault are reported, not failed; in `retry-block` they fail.

## Results by fault and table

Each cell is **missing / duplicates**, identical on clickhouse-01 and clickhouse-02.

| Fault | `async_insert` | Run | `flows_local` | `flows_1m` | `flows_5m` | `flows_1h` |
|---|---|---|---|---|---|---|
| `retry-block` | 1 | 1 | 0 / 35,000 | 0 / 35,000 | 0 / 35,000 | 0 / 35,000 |
| `retry-block` | 1 | 2 | 0 / 35,000 | 0 / 35,000 | 0 / 35,000 | 0 / 35,000 |
| `retry-block` | 1 | 3 | 0 / 35,000 | 0 / 35,000 | 0 / 35,000 | 0 / 35,000 |
| `retry-block` | 0 | 1 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `retry-block` | 0 | 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `retry-block` | 0 | 3 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `ch-kill` | 1 | 1 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `ch-kill` | 1 | 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `ch-kill` | 1 | 3 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `ch-kill` | 0 | 1 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `ch-kill` | 0 | 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `ch-kill` | 0 | 3 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `connect-kill` | 1 | 1 | 0 / 46,600 | 0 / 46,600 | 0 / 46,600 | 0 / 46,600 |
| `connect-kill` | 1 | 2 | 0 / 63,101 | 0 / 63,101 | 0 / 63,101 | 0 / 63,101 |
| `connect-kill` | 1 | 3 | 0 / 15,235 | 0 / 15,235 | 0 / 15,235 | 0 / 15,235 |
| `connect-kill` | 0 | 1 | 0 / 43,249 | 0 / 43,249 | 0 / 43,249 | 0 / 43,249 |
| `connect-kill` | 0 | 2 | 0 / 64,701 | 0 / 64,701 | 0 / 64,701 | 0 / 64,701 |
| `connect-kill` | 0 | 3 | 0 / 18,190 | 0 / 18,190 | 0 / 18,190 | 0 / 18,190 |
| `stall` | 1 | 1 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `stall` | 1 | 2 | 0 / 1,507 | 0 / 1,507 | 0 / 1,507 | 0 / 1,507 |
| `stall` | 1 | 3 | 0 / 2,724 | 0 / 2,724 | 0 / 2,724 | 0 / 2,724 |
| `stall` | 0 | 1 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `stall` | 0 | 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `stall` | 0 | 3 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `keeper-stall` | 1 | 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `keeper-stall` | 1 | 3 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `keeper-stall` | 0 | 1 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `keeper-stall` | 0 | 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `keeper-stall` | 0 | 3 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

Per run (1-minute load average at start and end, duration of the faults; `make up` not included):

| `async_insert` | Run | Load | Seconds | `flows-dlq` growth |
|---|---|---|---|---|
| 1 | 1 | 19.3 to 22.7 | 273 | 0 |
| 1 | 2 | 18.0 to 14.6 | 325 | 0 |
| 1 | 3 | 14.2 to 23.4 | 313 | 0 |
| 0 | 1 | 14.8 to 25.2 | 337 | 0 |
| 0 | 2 | 24.8 to 42.1 | 411 | 0 |
| 0 | 3 | 4.4 to 10.5 | 282 | 0 |

`async_insert=1` run 1 predates `keeper-stall` and paused for 42 s in `stall`.

`retry-block` makes every run with `async_insert=1` fail, as it should. All runs with
`async_insert=0` passed.

`connect-kill` in detail (records of the test's own exporters):

| `async_insert` | Run | Offsets to be redelivered | of them already stored | Duplicates | Duplicates outside that set |
|---|---|---|---|---|---|
| 1 | 1 | 71,434 | 46,600 | 46,600 | 0 |
| 1 | 2 | 63,101 | 63,101 | 63,101 | 0 |
| 1 | 3 | 51,280 | 15,235 | 15,235 | 0 |
| 0 | 1 | 79,844 | 43,249 | 43,249 | 0 |
| 0 | 2 | 110,084 | 64,701 | 64,701 | 0 |
| 0 | 3 | 37,982 | 18,190 | 18,190 | 0 |

## Why there are duplicates

**1. Connect killed between the INSERT ack and the offset commit (both settings).** Connect commits
offsets every 5 s (`commit_period`, its default), after ClickHouse has acknowledged. Records stored
since the last commit are read again after a restart. In every run the duplicated ids were exactly
the records that were stored but whose offset was at or above the committed one; none were outside
that set. ClickHouse dropped none of them (`DuplicatedInsertedBlocks` did not move): deduplication
compares a hash of the whole block, and the restarted Connect does not rebuild the same batches
(inferred from that counter). The numbers are large because the test holds the commit back while
Connect keeps inserting. They show the mechanism, not a typical rate after a crash.

**2. Async inserts into the Distributed table (`async_insert=1` only).** ClickHouse queues
concurrent INSERTs and flushes them together. Into `sanzu.flows` (Distributed) the flush is written
as one block with one hash, so a resent INSERT matches only if it is flushed with exactly the same
neighbours.

- Controlled probe: A (1,000 rows) and B (700 rows) flushed together, then A sent again. Into
  `sanzu.flows`: the 1,700-row part carried 1 hash and A was stored twice, raw and rollups (2 of 2
  trials). Into `sanzu.flows_local`: the part carried 2 hashes and the resend was rejected (2 of 2).
  Sanzu's Connect writes to `sanzu.flows`.
- In a real fault (`stall`: 1,507 duplicates in `async_insert=1` run 2, 2,724 in run 3, none in
  any `async_insert=0` run). Traced in run 2:
  `system.asynchronous_insert_log` shows a 1,507-row INSERT of 1,378,904 bytes flushed alone and the
  same INSERT again 40 ms later, flushed with 2,514 and 10,000 other rows. `system.part_log` shows
  one part for each flush (1,507 and 14,021 rows) with different hashes.

**What was deduplicated.** In `keeper-stall` clickhouse-01 finished 4 INSERTs after Connect had
given up on them; Connect's resends were dropped (16 parts: 4 INSERTs x raw and 3 rollups). With
`async_insert=0`, `retry-block` dropped all 8 resends, including the 4 sent to the other replica,
and in two of the three `stall` runs ClickHouse also dropped resends (8 and 12 parts).

**What produced none.** `ch-kill` gave no duplicates and no loss in any run: the killed server had
not committed the INSERTs that were in flight (inferred from the counts). In `stall`, the requests
cut off by the pause were rejected as incomplete (`CANNOT_READ_ALL_DATA`) before anything was
stored.

## Limits of this evidence

- A handful of runs per setting. A crash at another instant can behave differently. In particular
  ClickHouse does not make an INSERT and its materialized views atomic
  ([issue 104661](https://github.com/ClickHouse/ClickHouse/issues/104661)): a kill between the two
  could leave a rollup short. These runs did not hit it; the test would fail if one did.
- ClickHouse remembers hashes for a limited window (defaults: 10,000 blocks, 3,600 s). A resend
  after that is stored again. Not tested.
- One shard. With more shards and the `rand()` sharding key a resend splits into different blocks,
  so deduplication would not hold (inferred; not tested).
- Connect's own `retries` resend the same request. A batch that exhausts them goes round Connect's
  outer `retry` output, which may batch it differently. `ch-kill` took that path with nothing
  stored, so it does not show what happens if part of it had been.
- The Kubernetes chart carries the same profile (`make test-helm` checks it) but these faults ran on
  Docker only.

Provenance columns (`kafka_partition`, `kafka_offset`, [schema](../schema.md)) were added to the raw
table by a separate change merged after most of these runs (`async_insert=0` run 3 and
`async_insert=1` run 3 had them). This test does not use them yet; it reads offsets back from Kafka.
With them it can later attribute every duplicate row to an offset directly in ClickHouse.

## The `async_insert` decision

Pinned `async_insert=0` in profile `sanzu_ingest` (Docker `users.d` and Helm `chi.yaml`): it keeps
retry deduplication, which the default loses. Connect already sends batches of up to 10,000 rows, so
the server has little left to coalesce.

Throughput, load test B at 16,000 flows/s for 120 s (`loadtest/`), alternating the setting, each run
on a fresh stack:

| Run | `async_insert` | Connect | Host load at start | Sustained rows/s | Stored of 1,920,000 when the report ended | ClickHouse CPU cores | Connect CPU cores | Parts written to `flows_local` |
|---|---|---|---|---|---|---|---|---|
| 1 | 0 | 1 x 4 CPUs | 13.47 | 5,265 | 1,920,000 | 1.15 | 2.32 | 416 |
| 2 | 1 | 1 x 4 CPUs | 26.03 | 3,698 | 1,265,276 | 1.01 | 1.89 | 501 |
| 3 | 0 | 1 x 4 CPUs | 65.76 | 2,117 | 1,218,657 | 0.88 | 1.22 | 516 |
| 4 | 1 | 1 x 4 CPUs | 61.75 | 7,056 | 1,920,000 | 0.79 | 2.97 | 314 |
| 5 | 1 | 2 x 5 CPUs | 12.23 | 12,721 | 1,920,000 | 2.20 | 6.07 | 311 |
| 6 | 0 | 2 x 5 CPUs | 14.58 | 13,825 | 1,920,000 | 1.89 | 6.55 | 317 |

None of the six runs kept up with 16,000 flows/s: Connect was the limit and the host was busy. Rates
differ more between runs of the same setting than between the settings. Runs 1-4 use the loader defaults (one Connect
replica); runs 5-6 use load test B's run B shape (2 replicas of 5 CPUs). Runs 2 and 3 had not drained
when the report ended (backlog, not loss); the other four stored every record exactly once. In runs
5-6, the most comparable pair, `async_insert=0` was not slower and used no more ClickHouse CPU
(13,825 against 12,721 rows/s; 1.89 against 2.20 cores). These numbers are indicative only: they do
not show that 16,000 flows/s is still sustained. That needs a re-run of load test B's run B on a quiet
host.

## Reproduce

```sh
make test-insert-faults                          # all five faults, about 6 minutes
FAULTS="retry-block stall" python3 tests/insert_faults.py   # a subset, on a running stack
REPORT_JSON=/tmp/faults.json python3 tests/insert_faults.py # machine-readable results

# the other setting: set <async_insert>1</async_insert> in
# clickhouse/config/server/users.d/sanzu-users.xml, then
make down && make up && python3 tests/insert_faults.py

# proof that the checks can fail (each must exit 1)
for s in lose-raw alter-raw lose-rollup extra-rollup; do
  SABOTAGE=$s FAULTS=retry-block python3 tests/insert_faults.py
done

make bench-loadtest LOADTEST_RATE=16000 LOADTEST_DURATION=120
```
