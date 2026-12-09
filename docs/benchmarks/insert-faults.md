# Insert fault injection: loss and duplicates

Measured 2026-12-08 and 2026-12-09 on the Docker stack (ClickHouse 26.8.55.16, 1 shard x 2 replicas, Redpanda
Connect 4.121.0, Kafka 4.4.0), `make test-insert-faults` (`tests/insert_faults.py`).

Host: 16 CPUs, 30 GiB, shared with other test stacks while measuring. 1-minute load average during
the fault runs is given per run below. The tables of the seven faults are from the test at commit
`96675f3`; sections that use older runs say which commit.

## What this adds

The Kubernetes hard-kill run ([deploy/helm/README.md](../../deploy/helm/README.md), 2026-12-05)
already measured 15,364 markers acknowledged with `acks=all`, 0 missing and 0.67 % duplicates after
killing pods. It did not look at the following, which this test does:

- the effective insert settings on Connect's normal batch path;
- an INSERT whose HTTP acknowledgement is lost: the server finishes it after Connect has given up
  (`keeper-stall`, and in some runs `stall`);
- each rollup against the raw table after a crash.

## Result

In these runs (Docker, one shard):

- **No acknowledged record was lost under these seven faults**: none was missing from raw
  `flows_local` on either replica, under either setting, and `flows-dlq` did not grow. Faults not
  listed under Method are not covered.
- **Offsets are committed only after ClickHouse acknowledges**, as far as `connect-kill-ch-down`
  tests it: with `buffer: memory` added to a copy of the pipeline (Connect then commits early), that
  fault lost 150,000 of 150,000 records and failed.
- **A ClickHouse SIGKILL can leave rollups out of step with raw, under the pinned setting too:**
  7 of 20 repeated `ch-kill` runs on the current test (3 of 40 on an earlier one). Raw held
  records twice that some rollups held once. The rollup reconciliation reports it; nothing prevents
  it (see "When a rollup can differ from raw"). Everywhere else with `async_insert=0`, every rollup
  equalled the raw rows of its replica (flows, bytes and packets per exporter and bucket).
- **With `async_insert=0`** (now pinned), the same block sent again within the deduplication window
  was dropped. A redelivery that Connect re-batched after being killed was **not**, nor was a resend
  with no hash kept, nor the resend in the `ch-kill` cases above.
- **With `async_insert=1`** (the server default since 26.2, and what Sanzu 0.1.1 ran) the same
  INSERT sent again was also stored again when ClickHouse flushed it together with other inserts.

Delivery is not exactly-once.

## Method

Each fault produces its own 150,000 records into `flows-raw`: 12 exporter addresses of its own
(spread over some of the 24 partitions), one unique `src_addr` per record, known `bytes` and
`packets`, and `time_received` in one of 4 minutes, 2 on each side of a 5-minute boundary. The generator traffic keeps running and is not counted. Connect is stopped while the
records are produced, so the fault hits it while it works through a backlog, once at least 15 % of
the run is stored.

| Fault | What happens |
|---|---|
| `retry-block` | No fault: 4 blocks of 5,000 rows are inserted as `sanzu_ingest` into `sanzu.flows` together, then again together, then once more through clickhouse-02. 8 of the 12 INSERTs are resends. |
| `retry-block-restart` | The rollup migration (`0303`, `ALTER ... MODIFY QUERY` on the views) is applied again, then 4 blocks, each with its own `insert_deduplication_token`, go as `sanzu_ingest` through `sanzu.flows` on both replicas and are re-sent 3 times through both after each of: nothing, a restart of clickhouse-01 only (re-sent first through clickhouse-02), a restart of clickhouse-02, the migration once more (104 INSERTs). Added after an `ALTER` on a view was found to change its pushes' deduplication identity until a restart ([enricher-rollups.md](enricher-rollups.md#mv-dedup-after-alter)). |
| `ch-kill` | SIGKILL of clickhouse-01 (Connect's insert endpoint), restarted 8 s later. |
| `connect-kill` | `docker pause` Kafka, so no offset can be committed; Connect inserts what it has already fetched; SIGKILL Connect; unpause Kafka; read the committed offsets; restart Connect. |
| `connect-kill-ch-down` | `docker pause` clickhouse-01, start Connect on the backlog, wait 12 s (over two commit periods), SIGKILL Connect while its INSERTs are unanswered (Kafka up); unpause, read the committed offsets, restart. |
| `stall` | `docker pause` clickhouse-01 for 40 s (Connect's HTTP timeout is 30 s). |
| `keeper-stall` | `docker pause` clickhouse-keeper for 40 s: clickhouse-01 has the whole request but cannot commit it before Connect gives up and sends it again. |
| `keeper-stall-nodedup` | `keeper-stall` with `replicated_deduplication_window=0` on `flows_local` and the three rollups while it runs. |

After each fault the test waits until the `sanzu-connect` group has committed past every record it
produced, flushes the async insert queues, waits for abandoned INSERTs to finish, runs
`SYSTEM SYNC REPLICA` on both replicas for `flows_local` and the three rollup `_local` tables, and
measures.

**Records are compared as sets, not totals.** A matching count can hide one record lost and another
stored twice. The acknowledged set is every produced ID, read back from Kafka with the partition and
offset Kafka gave it (produced with `acks=all`).

- **missing**: acknowledged IDs with no row.
- **duplicates**: the sum over the IDs of (rows - 1).
- Each stored row must carry its record's `bytes`, `packets`, `time_received`, `kafka_partition` and
  `kafka_offset`
  ([provenance columns](../schema.md)), so a duplicate is attributed to the exact Kafka record.
- `clickhouse/audit/provenance.py` then runs over the 4 minutes that hold the fault's records, and
  must agree: the same duplicate rows, no missing offset in the fault's partitions. The audit does
  not see offsets lost before the first or after the last stored row of a window, or a partition with
  no row in it (its documented limits): with the early commit above it reported 0 missing. Loss is
  caught here by the ID comparison.
- Rollups keep no IDs. They are compared with raw per exporter and bucket (flows, bytes, packets),
  which would not see two errors that cancel exactly within one. Their flows, bytes and packets are also set against what was produced.
- The records are stamped in an already closed hour, so the rollup reconciliation
  ([rollups](../rollups.md)) checks them: `rollup_reconcile_mv` is refreshed on both replicas after
  each fault.

The test fails on a missing or unknown ID, a row that differs from its record, a rollup that differs
from raw, a reconciliation that does not record exactly what the tables show, an audit finding,
`flows-dlq` growth, or a fault whose window it did not hit:

- `ch-kill`: no failed INSERT. That shows only that ClickHouse was down while Connect was inserting,
  not that the kill landed in the middle of an INSERT.
- `connect-kill`: no stored record with an uncommitted offset.
- `connect-kill-ch-down`: no record fetched but not stored at the kill, no open INSERT connection, or
  an INSERT already answered. A committed offset whose record is not stored also fails.
- `stall`: no failed or late INSERT.
- `keeper-stall`: no INSERT finished after Connect's 30 s timeout, or no deduplicated resend.
- `keeper-stall-nodedup`: no duplicate.

Duplicates caused by a fault are reported, not failed; in `retry-block` they fail.

One difference does not fail: after `ch-kill`, a rollup may differ from raw if the rollup holds
exactly what was produced, raw holds more, and the reconciliation records exactly that difference
(per replica and rollup: flows, bytes and packets). The test then prints `ch-kill: rollup divergence
(crash-durability), detected by reconciliation`. A rollup short of what was produced fails.

At the end, also after a failure or an interrupt, the test deletes its rows from all four tables,
resets the table settings, and verifies both: no row left, no difference in the reconciliation, table
definitions as before (`KEEP=1` keeps the rows). The deleted records stay in Kafka, so a later
provenance audit of that hour on the same stack would report their offsets as missing.

## Results by fault and table

Each cell starts with raw **missing / duplicates** by ID, identical on clickhouse-01 and
clickhouse-02. "audit" is the provenance audit's **duplicate rows / missing offsets** for the same
fault. "rollups" says whether `flows_1m`, `flows_5m` and `flows_1h` all matched raw on both replicas.

| Fault | `async_insert=0`, run 1 | `async_insert=0`, run 2 | `async_insert=1`, run 1 | `async_insert=1`, run 2 |
|---|---|---|---|---|
| `retry-block` | 0 / 0; rollups = raw | 0 / 0; rollups = raw | 0 / 35,000; rollups = raw | 0 / 35,000; rollups = raw |
| `ch-kill` | 0 / 0; audit 0 / 0; rollups = raw | 0 / 2,346; audit 2,346 / 0; rollups **differ: `flows_1h`, `flows_1m`, `flows_5m`** | 0 / 0; audit 0 / 0; rollups = raw | 0 / 0; audit 0 / 0; rollups = raw |
| `connect-kill` | 0 / 2,354; audit 2,354 / 0; rollups = raw | 0 / 52,051; audit 52,051 / 0; rollups = raw | 0 / 39,089; audit 39,089 / 0; rollups = raw | 0 / 5,121; audit 5,121 / 0; rollups = raw |
| `connect-kill-ch-down` | 0 / 1; audit 1 / 0; rollups = raw | 0 / 1; audit 1 / 0; rollups = raw | 0 / 1; audit 1 / 0; rollups = raw | 0 / 0; audit 0 / 0; rollups = raw |
| `stall` | 0 / 0; audit 0 / 0; rollups = raw | 0 / 0; audit 0 / 0; rollups = raw | 0 / 5,978; audit 5,978 / 0; rollups = raw | 0 / 10,001; audit 10,001 / 0; rollups = raw |
| `keeper-stall` | 0 / 0; audit 0 / 0; rollups = raw | 0 / 0; audit 0 / 0; rollups = raw | 0 / 11,108; audit 11,108 / 0; rollups = raw | 0 / 0; audit 0 / 0; rollups = raw |
| `keeper-stall-nodedup` | 0 / 20,709; audit 20,709 / 0; rollups = raw | 0 / 20,891; audit 20,891 / 0; rollups = raw | 0 / 21,776; audit 21,776 / 0; rollups = raw | 0 / 20,686; audit 20,686 / 0; rollups = raw |

| Run | Exit | Seconds | 1-minute load, start to end | `flows-dlq` growth |
|---|---|---|---|---|
| `async_insert=0`, run 1 | 0 | 526 | 13.0 to 29.5 | 0 |
| `async_insert=0`, run 2 | 0 | 543 | 22.0 to 7.6 | 0 |
| `async_insert=1`, run 1 | 1 | 515 | 5.2 to 9.8 | 0 |
| `async_insert=1`, run 2 | 1 | 510 | 4.7 to 10.9 | 0 |

Both runs with `async_insert=0` passed; run 2 had the tolerated `ch-kill` divergence. Runs with
`async_insert=1` fail on `retry-block`, as they should (it inserts rows by hand, without provenance,
so there is no audit for it). One further `async_insert=1` run is left out: after two faults
`connect-kill` found no stored record with an uncommitted offset and stopped the run, as it is built
to.

**Fault windows**, per run. "late" = INSERTs ClickHouse finished more than 30 s after they started;
"deduplicated" = parts dropped on clickhouse-01 / clickhouse-02; "unfinished parts" = parts still
being written when the server was killed.

| Fault: what shows the window | `async_insert=0`, run 1 | `async_insert=0`, run 2 | `async_insert=1`, run 1 | `async_insert=1`, run 2 |
|---|---|---|---|---|
| `retry-block` | deduplicated parts 16 / 16 | deduplicated parts 16 / 16 | deduplicated parts 0 / 4 | deduplicated parts 0 / 4 |
| `ch-kill` | failed batches 8; unfinished parts 0; deduplicated 0 / 0 | failed batches 8; unfinished parts 0; deduplicated 0 / 0 | failed batches 6; unfinished parts 0; deduplicated 0 / 0 | failed batches 8; unfinished parts 0; deduplicated 0 / 0 |
| `connect-kill` | stored, uncommitted 2,354; deduplicated 0 / 0 | stored, uncommitted 52,051; deduplicated 0 / 0 | stored, uncommitted 39,089; deduplicated 0 / 0 | stored, uncommitted 5,121; deduplicated 0 / 0 |
| `connect-kill-ch-down` | fetched 24,793, stored 1, INSERT connections 4, committed but not stored 0; deduplicated 0 / 0 | fetched 21,120, stored 1, INSERT connections 4, committed but not stored 0; deduplicated 0 / 0 | fetched 21,935, stored 1, INSERT connections 4, committed but not stored 0; deduplicated 0 / 0 | fetched 24,709, stored 0, INSERT connections 4, committed but not stored 0; deduplicated 0 / 0 |
| `stall` | INSERTs failed 1, late 2; deduplicated 15 / 0 | INSERTs failed 2, late 2; deduplicated 8 / 0 | INSERTs failed 2, late 0; deduplicated 0 / 0 | INSERTs failed 2, late 0; deduplicated 0 / 0 |
| `keeper-stall` | INSERTs failed 0, late 4; deduplicated 19 / 0 | INSERTs failed 0, late 4; deduplicated 19 / 0 | INSERTs failed 0, late 4; deduplicated 8 / 0 | INSERTs failed 0, late 4; deduplicated 22 / 0 |
| `keeper-stall-nodedup` | INSERTs failed 0, late 4; deduplicated 0 / 0 | INSERTs failed 0, late 4; deduplicated 0 / 0 | INSERTs failed 0, late 4; deduplicated 0 / 0 | INSERTs failed 0, late 4; deduplicated 0 / 0 |

## Double counting after a crash between "stored" and "committed"

ClickHouse has the rows, but Connect does not know or Kafka does not record it, so the records are
sent again. Report only: nothing here prevents it.

| Variant | Fault | Evidence that the window was hit | Counted twice? (`async_insert=0`) |
|---|---|---|---|
| (a) The INSERT reply is lost; Connect resends the same request | `keeper-stall` (some `stall` runs) | ClickHouse finished INSERTs more than 30 s after they started, after Connect had timed out | No: the resent block was dropped |
| (b) Connect is killed after the store; the redelivery is batched differently | `connect-kill` | Rows stored whose offsets were above the committed ones at the kill | **Yes** |
| (c) The resend arrives after the deduplication window, or with deduplication off | `keeper-stall-nodedup` | As (a) | **Yes** |

**How (c) is emulated.** `replicated_deduplication_window=0` on `flows_local` and the three rollup
tables during the fault, reset afterwards. After the window expires, ClickHouse no longer has the
block's hash; with a window of 0 it keeps none. Either way the lookup for the resent block finds
nothing (equivalence by ClickHouse's description of the setting; a real expiry after 3,600 s was not
waited for). Connect, its batches and the `sanzu_ingest` profile are unchanged, so the only
difference from (a) is the missing hash.

**Raw and the rollups inflate together.** Excess **flows / bytes / packets** over what was produced
(150,000 flows, 224,925,000 bytes, 599,994 packets per fault), in the runs with `async_insert=0` (identical on
both replicas):

| Variant (fault), run | `flows` (raw) | `flows_1m` | `flows_5m` | `flows_1h` |
|---|---|---|---|---|
| (a) `keeper-stall`, run 1 | +0 / +0 / +0 | +0 / +0 / +0 | +0 / +0 / +0 | +0 / +0 / +0 |
| (a) `keeper-stall`, run 2 | +0 / +0 / +0 | +0 / +0 / +0 | +0 / +0 / +0 | +0 / +0 / +0 |
| (b) `connect-kill`, run 1 | +2,354 / +3,540,874 / +9,418 | +2,354 / +3,540,874 / +9,418 | +2,354 / +3,540,874 / +9,418 | +2,354 / +3,540,874 / +9,418 |
| (b) `connect-kill`, run 2 | +52,051 / +78,104,304 / +208,202 | +52,051 / +78,104,304 / +208,202 | +52,051 / +78,104,304 / +208,202 | +52,051 / +78,104,304 / +208,202 |
| (c) `keeper-stall-nodedup`, run 1 | +20,709 / +31,035,341 / +82,833 | +20,709 / +31,035,341 / +82,833 | +20,709 / +31,035,341 / +82,833 | +20,709 / +31,035,341 / +82,833 |
| (c) `keeper-stall-nodedup`, run 2 | +20,891 / +31,328,561 / +83,554 | +20,891 / +31,328,561 / +83,554 | +20,891 / +31,328,561 / +83,554 | +20,891 / +31,328,561 / +83,554 |

- **The rollup reconciliation cannot catch these duplicates.** It compares rollups with raw, and both
  hold the same extra rows: after each of these faults it had counted them (`raw_flows` grew by the
  rows stored, duplicates included) and recorded no difference.
- **The provenance audit can**, for raw rows still retained: it reported exactly the duplicate rows
  the ID comparison found.
- **Preventing them is a separate follow-up task, not done here.**

The Kubernetes hard-kill run measured the same kind of thing on a kind cluster: 0.67 % duplicates
over 15,364 acknowledged markers ([deploy/helm/README.md](../../deploy/helm/README.md)). The numbers
here are much larger per fault because the test holds the window open on purpose.

`connect-kill` attributed by provenance (records of the test's own exporters):

| Run | Stored before the restart | Redelivered | Stored but not committed | Duplicated IDs | ...with the same partition and offset on every row |
|---|---|---|---|---|---|
| `async_insert=0`, run 1 | 117,048 | 35,306 | 2,354 | 2,354 | 2,354 |
| `async_insert=0`, run 2 | 138,297 | 63,754 | 52,051 | 52,051 | 52,051 |
| `async_insert=1`, run 1 | 138,404 | 50,685 | 39,089 | 39,089 | 39,089 |
| `async_insert=1`, run 2 | 132,221 | 22,900 | 5,121 | 5,121 | 5,121 |

## When a rollup can differ from raw

An INSERT and its materialized views are not crash-durable together
([issue 104661](https://github.com/ClickHouse/ClickHouse/issues/104661)).

**Measured rate, `async_insert=0`** (commit `298b415`). `ch-kill` alone, 40 runs in a row on one
stack (1-minute load 10 to 44), 150,000 records each:

| Runs | Raw `flows_local` | `flows_1m` / `flows_5m` / `flows_1h` | Missing IDs |
|---|---|---|---|
| 37 | no duplicates | equal to raw | 0 |
| 1 | 152,858 (+2,858) | 150,000 / 150,000 / 150,000 | 0 |
| 1 | 160,000 (+10,000) | 150,000 / 150,000 / 150,000 | 0 |
| 1 | 152,862 (+2,862) | 150,000 / 150,000 / 150,000 | 0 |

One more `async_insert=0` run (in the full test suite, the other 7 full runs of that time being
clean) left raw and `flows_5m` at 159,976 and `flows_1m` and `flows_1h` at 150,000. With
`async_insert=1` the same shape appeared in 1 of 2 runs at commit `6bfe4ed` (9,050).

**Again at commit `96675f3`** (records now spread over 4 minutes): `ch-kill` alone, 20 runs, no ID
missing in any. A part still being written was left on disk (proof that the kill landed in the middle
of an INSERT) in 6 of the 20; its absence does not show the opposite. 7 runs diverged, 4 of them
among those 6:

| Run | Raw | `flows_1m` | `flows_5m` | `flows_1h` | Mid-insert shown |
|---|---|---|---|---|---|
| 1 | 153,010 | 150,000 | 153,010 | 150,000 | yes |
| 3 | 153,032 | 150,000 | 150,000 | 150,000 | not shown |
| 8 | 160,505 | 150,000 | 150,000 | 150,000 | not shown |
| 12 | 154,581 | 150,000 | 154,581 | 150,000 | yes |
| 14 | 159,840 | 159,840 | 150,000 | 150,000 | yes |
| 16 | 152,184 | 150,000 | 150,000 | 150,000 | yes |
| 17 | 160,000 | 150,000 | 150,000 | 150,000 | not shown |

The second full `async_insert=0` run above diverged too (+2,346, all three rollups). So the rate was
3 of 40 at `298b415` and 7 of 20 here. The difference is **not explained** (the records' times and
the host load differ; the pipeline changes between the two commits do not touch a successful INSERT):
take it as "happens", not as a rate. In run 14 it was `flows_1m` that agreed with raw while both held
duplicates.

In every case:

- **raw was above the rollups, never below**, identical on both replicas;
- **the rollups that differed held the correct count**: the extra rows are duplicates in raw (and, in
  the mixed cases, in one rollup too);
- the provenance audit counted exactly those duplicate rows;
- ClickHouse deduplicated nothing (`DuplicatedInsertedBlocks` did not move). Why raw did not
  recognise the resend is **not established**: the killed server kept no log entry of the first
  attempt.

**Detection.** The reconciliation records it. In every case above that was one refresh forced by the
test (`SYSTEM REFRESH VIEW`); the scheduled two-check rule and its alert were not exercised on a real
crash (`tests/rollups.sh` (d) shows them with injected drift). By the schedule it checks an hour once it is closed, 10 minutes after
it ends, every 15 minutes, and counts it as mismatched at the second such check, about 30 minutes
after the **hour ends** (so up to about an hour and a half after the crash;
[rollups](../rollups.md#reconciliation-raw-against-the-rollups)). Hours further back, such as a replayed backlog, wait for
the rotation.

**Repair.** The procedure is ["Rebuild a rollup from raw"](../rollups.md#rebuild-a-rollup-from-raw),
but it **assumes raw is right, and in these cases raw was the wrong side**: rebuilding would copy the
duplicates into rollups that were correct. Run the provenance audit for the hour first. If it reports
duplicate rows there, do not rebuild until the duplicates are dealt with; no tested procedure for
removing them is given here. Note that "another rollup agrees with raw" does not prove raw right:
in the mixed cases a rollup (`flows_5m`, once `flows_1m`) agreed with raw and both were wrong.

**Prevention is a separate follow-up, not done here.**

**A failed INSERT without a crash** behaves differently. In a deterministic probe, a temporary
`CHECK` constraint on `flows_1m_local` made a 1,000-row INSERT into `sanzu.flows` fail after raw was
written (every rollup 0, all six trials); the constraint was dropped before the resend:

| Resend | Rows afterwards: raw / each rollup | Trials |
|---|---|---|
| The same block, `async_insert=0` | 1,000 / 1,000: repaired | 2 of 2 |
| The same block, `async_insert=1`, nothing else queued | 1,000 / 1,000: repaired | 2 of 2 |
| The block with one more row (batched differently), `async_insert=0` | **2,001 / 1,001: raw differs from the rollups** | 2 of 2 |

## Why there are duplicates

**1. Connect killed between the INSERT ack and the offset commit (both settings).** Connect commits
offsets every 5 s (`commit_period`, its default), after ClickHouse has acknowledged. Records stored
since the last commit are read again after a restart. Every duplicated row carries the same
partition and offset as its first copy, and in every run those offsets were exactly records stored
before the restart and not yet committed. ClickHouse dropped none of them
(`DuplicatedInsertedBlocks` did not move). Deduplication compares a hash of the whole block, and the
restarted Connect does not rebuild the same batches (inferred from that counter). The numbers are
large because the test holds the commit back while Connect keeps inserting. They show the mechanism,
not a typical rate after a crash.

**2. Async inserts into the Distributed table (`async_insert=1` only).** ClickHouse queues
concurrent INSERTs and flushes them together. Into `sanzu.flows` (Distributed) the flush is written
as one block with one hash, so a resent INSERT matches only if it is flushed with exactly the same
neighbours.

- Controlled probe: A (1,000 rows) and B (700 rows) flushed together, then A sent again. Into
  `sanzu.flows`: the 1,700-row part carried 1 hash and A was stored twice, raw and rollups (2 of 2
  trials). Into `sanzu.flows_local`: the part carried 2 hashes and the resend was rejected (2 of 2).
  Sanzu's Connect writes to `sanzu.flows`.
- In a real fault: `stall` gave 1,507 and 2,724 duplicates in two of three of the first
  `async_insert=1` runs (see "Earlier runs"), and 11,746 and 2 in two runs at commit `6bfe4ed`; no
  `async_insert=0` run had any. In the first
  of the first two `system.asynchronous_insert_log` shows a 1,507-row INSERT of 1,378,904 bytes flushed alone
  and the same INSERT again 40 ms later, flushed with 2,514 and 10,000 other rows.
  `system.part_log` shows one part for each flush (1,507 and 14,021 rows) with different hashes.

## Which resends were deduplicated

| Resend shape (`async_insert=0`) | Dropped? |
|---|---|
| The same 5,000-row block sent again by hand, to the same or the other replica (`retry-block`) | yes, all 8 per run |
| The same token re-sent across a rollup migration and a restart of one replica, to either replica (`retry-block-restart`) | yes, in raw and all three rollups since `0303` renames each view after its `MODIFY QUERY`; before that fix the rollups counted it twice |
| Connect resending the same request after its 30 s timeout while the server finished the first (`keeper-stall`, some `stall` runs) | yes (`DuplicatedInsertedBlocks`, no duplicate IDs) |
| The same, with no hash kept (`keeper-stall-nodedup`) | **no** |
| Records redelivered after Connect was killed, in new batches (`connect-kill`) | **no** |
| The batches of a Connect killed while ClickHouse was paused (`connect-kill-ch-down`), redelivered | almost nothing had been stored by the first attempt (1 row per run, stored twice) |

Deduplication holds only while all of these do: the resent block has identical contents and
boundaries; its hash is still in the window (defaults: 10,000 blocks and 3,600 s); there is one
shard.

**`ch-kill` usually gives no duplicates**; the exceptions are under "When a rollup can differ from
raw".

## Earlier runs

Six runs of five of the faults, three per setting, were made first, with a version of the test
(commit `5684966`) that counted distinct IDs per exporter and had no provenance check, audit or reconciliation. Their raw duplicates:
`connect-kill` 15,235 to 64,701 in all six; `retry-block` 35,000 in each `async_insert=1` run and 0
in each `async_insert=0` run; `stall` 0, 1,507 and 2,724 with `async_insert=1`, 0 in all three with
`async_insert=0`; none elsewhere. No distinct ID was missing and no rollup differed from raw. The
first `async_insert=1` run had no `keeper-stall`.

## Limits of this evidence

- A handful of full runs per setting. A crash at another instant can behave differently, as the
  `ch-kill` divergence shows, and its measured rate differed widely between two series.
- A real expiry of the deduplication window (10,000 blocks, 3,600 s) was emulated, not waited for.
- One shard only. With more shards and the `rand()` sharding key a resend splits into different
  blocks (inferred; not tested). A deterministic sharding key has not been shown to be enough to
  restore deduplication across shards.
- Connect's own `retries` resend the same request. A batch that exhausts them goes round Connect's
  outer `retry` output, which may batch it differently. `ch-kill` took that path with nothing
  stored, so it does not show what happens if part of it had been.
- The Kubernetes chart carries the same profile (`make test-helm` checks it) but these faults ran on
  Docker only.

## The `async_insert` decision

Pinned `async_insert=0` in profile `sanzu_ingest` (Docker `users.d` and Helm `chi.yaml`): with it, a
block sent again unchanged is dropped (conditions above), which the default does not guarantee. Connect already sends batches of up to 10,000 rows, so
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
when the report ended (backlog, not loss); the other four stored as many rows as were produced (a
count, which cannot rule out a loss offset by a duplicate). In runs
5-6, the most comparable pair, `async_insert=0` was not slower and used no more ClickHouse CPU
(13,825 against 12,721 rows/s; 1.89 against 2.20 cores). These numbers are indicative only: they do
not show that 16,000 flows/s is still sustained. That needs a re-run of load test B's run B on a quiet
host.

## Reproduce

```sh
make test-insert-faults                          # all seven faults; duration in the run table above
FAULTS="retry-block stall" python3 tests/insert_faults.py   # a subset, on a running stack
REPORT_JSON=/tmp/faults.json python3 tests/insert_faults.py # machine-readable results

# the other setting: set <async_insert>1</async_insert> in
# clickhouse/config/server/users.d/sanzu-users.xml, then
make down && make up && python3 tests/insert_faults.py

# proof that the checks can fail (each must exit 1)
for s in lose-raw alter-raw lose-rollup extra-rollup shift-rollup dup-raw; do
  SABOTAGE=$s FAULTS=retry-block python3 tests/insert_faults.py
done
for s in swap-raw wrong-offset; do   # need Kafka records; swap-raw needs RECORDS > 22000
  RECORDS=60000 SABOTAGE=$s FAULTS=ch-kill python3 tests/insert_faults.py
done

for s in lose-rollup extra-rollup; do   # not tolerated after ch-kill either
  RECORDS=60000 SABOTAGE=$s FAULTS=ch-kill python3 tests/insert_faults.py
done
RECORDS=60000 SABOTAGE=dup-raw FAULTS=ch-kill python3 tests/insert_faults.py   # must exit 0
FAULTS=keeper-stall STALL_S=10 python3 tests/insert_faults.py                  # no lost reply: exit 1

make bench-loadtest LOADTEST_RATE=16000 LOADTEST_DURATION=120
```
