# Insert fault injection: loss and duplicates

Measured 2026-12-08 and 2026-12-09 on the Docker stack (ClickHouse 26.8.55.16, 1 shard x 2 replicas, and 2 shards x 2
replicas where stated, Redpanda Connect 4.121.0, Kafka 4.4.0) with `tests/insert_faults.py`: the exactly-once
delivery mode first (`make test-eo-faults`, `make test-eo-2shard`), then the at-least-once control that measured the
original loss and duplicates (`make test-insert-faults`).

Host: 16 CPUs, 30 GiB, shared with other test stacks while measuring. 1-minute load average during
the fault runs is given per run below. The sections after "Exactly-once mode" are the at-least-once control's
original report (the seven-fault tables are from the test at commit `96675f3`; sections that use older runs say which
commit); the control was re-run on the final image and its table is under Results.

## Exactly-once mode

`SANZU_DELIVERY=exactly-once` (the Sanzu Connect pipeline with the `sanzu_block` processor and the
`sanzu_clickhouse` output: claims, dedup tokens `<topic>:<partition>:d<YYYYMMDD>:u<n>:s<number of shards>` (the unit index, [delivery.md](../delivery.md#how-it-works); the results below dated before this change used
`<topic>:<partition>:<first offset>:<first row's time>:s<number of shards>[:v<n>]` and the projection `prov_bm`; `parseClaimToken` in `enrichers/sink/heal.go` still reads that form), the
`prov_units` lookup before every INSERT, identical retry of an unknown-outcome INSERT, visibility hold,
predecessor watchdog, heal of a part whose rollup pushes may not have run; design in
`docs/delivery.md`). `make test-eo-faults` runs `tests/insert_faults.py` against it, `make test-insert-faults`
runs the same harness against the at-least-once pipeline as the control, and `make test-eo-2shard` runs four
faults on 2 shards x 2 replicas. Every result table has a `mode` column.

**Verdict, on the runs listed below** (Docker, ClickHouse 26.8.55.16, Redpanda Connect 4.121.0, Kafka 4.4.0,
Connect memory limit 1G = the shipped default, no overrides):

- **0 missing in every fault, both modes, both topologies.** No acknowledged record was lost, none was
  dead-lettered without being accounted for (`data-error-bisect`: 1 record in the DLQ, 9,999 stored).
- **Exactly-once, on the image with the single-block fix (lead d957e22): 0 duplicates in raw on any replica and
  every rollup equal to raw in every fault, except two that break a condition on purpose**:
  `replica-down-timeout` (the sink gives up its visibility hold after `CONNECT_SINK_VISIBILITY_TIMEOUT` and stores
  the held blocks again: 11,944 and 96,000 duplicate rows, counted in `unverified_blocks`; `STRICT_EO=1` failed it;
  that is how the sink behaved in these runs, it now holds, see `replica-down-timeout` below) and
  `keeper-stall-nodedup` (dedup window set to 0 while Connect runs: 548 and 500 duplicate rows in
  two of three runs, not counted; outside the guarantee). **Before that fix**, a rebalance stored one 1,000-row
  batch twice (`final17-full` `rebalance-stall`, `final19` `rebalance-leave-graceful`; finding 8). The at-least-once control, same faults, same
  data, produced up to 38,104 duplicate rows per replica (`connect-kill`) and 30,022 (`keeper-stall-nodedup`).
- **Catch-up at the shipped limit works**: 900,000 records of backlog, drained in 83 s (10.9 k rows/s, indicative
  only, host load 23-28), no OOM kill, 0 restarts, peak cgroup RSS 827 MiB of 1,024 MiB.
- **Four problems were found and fixed during this work** (see Findings): an out-of-memory
  kill at 512M, SIGTERM without leaving the group, a rollup shortfall after stopping Connect during an
  unknown-outcome INSERT, and an unbounded heal retry that stalled `group-reset` on 2 shards.
- **Not tested**: see "What was not tested".

### Images and commits

| Runs | Connect image | Branch commit | What it contains |
|---|---|---|---|
| single-shard matrix A (`final/`) | `sha256:5b889ced9ada1440d0073831879150ff9b53e46bf43555916dd78b1c106e7b02` | `608fbf9` | U2 final defaults (checkpoint 20000, input count 1000, derived in-flight budget, 1G), U1 sink before the restart fix |
| matrix B: `keeper-stall`, `keeper-unknown`, `ch-kill`, `sigterm` (graceful, kill) | `sha256:a41372b239d4ba154b38b80abd4da9890dedc39d35bf2858a277f3d8f148d54a` | `57d6703` | + U1 restart fix (graceful stop keeps the retry; heal via part_log/query_log) |
| matrix C: sigterm x4, at-least-once control, sabotage | `sha256:d4c6e53ca0251aaf28c9f4363192cbbc794749a28d6ee61e3aa4b11f962e157e` | `e4557fc` | + `_block_number` persisted (0205) |
| 2-shard `group-reset` stalls (`final10`, `final12`) | same `d4c6e53c…` | | unbounded heal retry still present |
| 2-shard, lead head (`final15`, `final16`) | `sha256:833b76130ad3c8c09a951ce1a2fe11ab07ea9e7019c810a504c72c2a72cc2c13` | `572090a` | + U1d (565b47f: `mv_ok`, age at sight, block reuse, bounded heal reads) |
| rebalance sequence x2 (`final20`) | `sha256:5722c29ecf67d4cb26c065894d00e2d69b38fbe4e08c79296f99d29f53e5ab01` | `7252055` + `ch-kill` retry | lead d957e22: every sink INSERT is one block (parallel parsing off) |
| full `make test-eo-faults` (`final22`, 00:11 start) | `sha256:3eee73929930c32e9ada824090b4864e0b0f5c19e1c67bc599382661728f6b6e` | `cd517ec` | same sources, rebuilt by `make up`; stopped at `group-reset` |
| `final17-full` (full run before the fix) | `833b7613…` | `572090a` | **before d957e22** |

### What the harness checks (changes since the control)

- **Preconditions before every fault** (printed in the log): the consumer group `sanzu-connect` is `Stable` with
  exactly one member; lag < 5,000 (the group is reset to the latest offset between faults; leftover lag started a
  catch-up that OOM-killed Connect at 512M and later hid faults); the running Connect image lists
  `sanzu_clickhouse` and `sanzu_block` (image tags are global on the Docker host: each stack uses a private
  `SANZU_VERSION`); `replicated_deduplication_window` = 250,000 (100,000 in the runs dated before 0216 raised it). Connect gets 60 s to stop.
- **Evidence of hit**: a fault that misses (its precondition does not hold, or it hits nothing: a harness timing
  miss, not evidence) is judged as usual and then re-armed with a fresh backlog, up to `FAULT_ATTEMPTS` (3)
  attempts; only a miss on the last attempt fails, and the attempts used are reported. A violation (missing,
  duplicate, uncounted short rollup) fails at once, on any attempt. The misses: `stall`/`ch-kill` hit no INSERT,
  `keeper-stall` no counted failed INSERT, `replica-down-*` no stored row above its committed offset at the kill,
  `midnight` no kill between the first and last record, `connect-kill` no stored record with an uncommitted
  offset at the kill, `rebalance-stall` no fetch by the second Connect under the stall. `lost-reply`: an INSERT in `system.processes`, replies cut,
  a deduplicated resend; `keeper-unknown`: an INSERT that ended with Code 159/319 and a resend or deduplicated
  part; `keeper-stall`: the sink counted a failed INSERT; `ch-kill`: unfinished INSERT parts or a counted failed
  INSERT; `connect-kill`: a stored record with an uncommitted offset; `replica-down-*`: a partition held with
  `reason=visibility`; `group-reset`/`replay-late`: `already_stored` at least the replayed records.
- **Connect's logs are kept by default**, in `EO_LOG_DIR` or `.ci-logs/eo-faults/<UTC yyyymmddTHHMMSSZ>/`
  (git-ignored). The directory is printed at the start, on the summary lines and in the `FAIL` block, where each
  failing fault's line names its files. Per fault and attempt (`replay-late#2` is the second), passed, missed or
  failed: `<fault>.connect.log` (the stack's Connect at the end of the attempt), `<fault>.<clone>.log` (each
  extra Connect) and `<fault>.connect.<n>.log` for a container that was about to be removed (every recreate, e.g.
  `midnight`'s two; `setup.connect.1.log` is the one found at the start of the run). Each is one `docker logs -t`,
  stdout and stderr in order.
- **Midnight datasets** `midnight` (rising `time_received`, +-2 s skew, one day crossing per partition, Connect
  killed mid-run and restarted with other block boundaries, 2 day partitions required) and `midnight-alt` (200 rows,
  the day alternating on every record = the worst case). The provenance audit's gap counts are **not judged** for
  them (the generator's offsets between the test records are dated now, outside the audited window); missing,
  duplicates and unexplained still are.
- **Dead-lettered records are accounted for**: `missing > dead_lettered` fails, not `missing`.
- **Interleaved days in one partition cost one INSERT per run, in the sink before commit d254994 (2026-12-14); history, no longer true.** Since d254994 one claim covers all rows of one partition, day and shard (`cutClaims`, `enrichers/sink/claims.go`): the burst is gone. Not measured since in this document: no run of these faults on the new code is recorded here. The old measurement: (one claim = one day run, design 3.2)
  `midnight-alt` made 93 INSERTs for 200 rows.
  With `midnight`'s +-2 s skew this was about 1,810 day runs, each 1 INSERT + 1 detail lookup, serial per partition:
  at about 7 INSERTs/s the drain after the kill takes about 250 s. So the wait for the commit is by progress, not a
  fixed time: it fails after `NO_PROGRESS_S` (120) with no committed offset of a partition still behind advancing and
  no `sanzu_sink_inserts_total` / `detail_lookups_total` increase in any Connect, or at `DRAIN_MAX_S` (900); the
  message says which and lists the partitions behind. The note records `drain_seconds`.
- **Rollup shortfalls are findings, never silent, and judged** (before, the harness rebuilt the hours before the judge and a finding never failed a run): after a fault the harness compares raw with each rollup for the
  last 6 hours at rest (Connect stopped), records the difference per hour and rollup, the differing minutes, the
  parts near them (`part_log`), every INSERT with the same `insert_deduplication_token` and the sink counters in
  `rollup-findings.jsonl` in the run's log directory (below) and as a `FINDING:` line, judges it (a rollup over raw always fails the run; a shortfall passes only for a fault allowed a counted shortfall, and only when the sink counted it), and only then rebuilds the hour from raw
  (`docs/rollups.md`: `SET deduplicate_insert = 'disable'`, `ALTER TABLE … DELETE … SETTINGS mutations_sync = 2`,
  `INSERT … SELECT … GROUP BY ALL`; a lightweight DELETE is refused on `flows_local` since migration 0203).
  The test hour is the newest **closed** hour (the 15-minute `rollup_reconcile_mv` never looks at the current
  hour) whose 5-minute windows hold no other rows: one free window at a time, since each fault's records are
  deleted after it (every window with `KEEP=1` or `SABOTAGE`). Up to 8 hours back are tried, newest first, and
  the choice is logged with the free windows of each candidate; rows other runs on the same stack left (the suite
  shares one) are skipped, never deleted. The last 3 closed hours are the ones `rollup_reconcile_mv` and
  `provenance_check_mv` check: in an older hour (or once an hour boundary during a long run pushes it out) the
  faults compare each rollup with raw directly instead, and `mv-race`, which tests the reconciliation itself,
  only accepts one of the 3. Live traffic ran
  (generator-1/2 and flowgen) in every run in the tables; it is in other hours, which is why `duplicate_rows_other_traffic`
  is reported separately.
- **Between faults** the group is reset to the latest offsets (`kafka-consumer-groups --reset-offsets --to-latest`)
  after a wait for lag < 2,000.
- **Failpoints** (`SYSTEM ENABLE FAILPOINT`, ClickHouse 26.8.55.16): the ones that apply to a **ReplicatedMergeTree**
  table are `replicated_merge_tree_commit_zk_fail_after_op` (once) and
  `replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault` (regular); enable both on clickhouse-01 and
  disable them afterwards. The `smt_*` failpoints belong to SharedMergeTree and do nothing here. An unprofiled
  INSERT then hangs about 143 s and ends with Code 319 `UNKNOWN_STATUS_OF_INSERT` with the part **committed in
  Keeper**. The sink's INSERT carries `max_execution_time = 30 s` (`enrichers/sink/ch_http.go`, `InsertTimeout`), so
  through the sink the hung INSERT ends at about 33 s with **Code 159 (TIMEOUT_EXCEEDED, HTTP 408, transient)**;
  Code 319 cannot occur through the sink at its defaults. The "once" failpoint can be consumed by another
  replicated commit, so `keeper-unknown` re-arms it (at most every 25 s) until an INSERT of the sink hangs on it.
- **toxiproxy** (`eo_lib.Toxi`) in front of ClickHouse for `lost-reply`: a latency toxic until the first INSERT is on
  the server, then `limit_data bytes=0` downstream: the INSERT commits, the reply never arrives. The proxy must be
  Connect's **only** ClickHouse URL (a second URL sends part of the INSERTs past it); the sink's lookups before an
  INSERT use the same URL.

### Faults added for exactly-once and what they prove

| Fault | What happens | What it proves |
|---|---|---|
| `lost-reply` | replies of clickhouse-01 cut after an INSERT is on the server | the identical resend is dropped by Keeper (`deduplicated_parts` > 0): 0 duplicates |
| `keeper-unknown` | Keeper failpoints: the block is in Keeper, the INSERT's outcome unknown | the sink's retry of an unknown-outcome INSERT stores nothing twice |
| `keeper-stall` | Keeper paused 40 s | the sink's 30 s timeout kills the stalled INSERT (159, no late finish) and the retry succeeds; counted failed INSERTs are the evidence |
| `mv-fail-transient` | `parts_to_throw_insert = 1` on one rollup: Code 252 | the retry (same token) succeeds; raw and rollups agree |
| `mv-fail-data` | CHECK constraint on `flows_5m_local`: Code 469 after raw committed | raw complete; all three rollups short (the failed push aborts the others); counted in `sanzu_sink_rollups_unverified_total`; reconciliation reports it; rebuild from raw heals it |
| `midnight`, `midnight-alt` | see above | claims across day partitions, replay with other block boundaries |
| `rebalance-join`, `rebalance-leave-kill`, `rebalance-leave-graceful`, `rebalance-stall` | a second Connect joins / leaves (SIGKILL, SIGTERM) / both pause | cooperative-sticky hand-over: ownership, claims lost counted, no duplicate |
| `zombie-late` | the first Connect's INSERTs are held 25 s in a proxy while Kafka gives its partitions to a second one (`rebalance_timeout` 5 s for this fault, default 45 s). Evidence: at least one of them reaches ClickHouse after an INSERT of the second Connect for the same partition has ended | a late writer cannot duplicate |
| `replica-down-wait` / `replica-down-timeout` | the winner part exists only on clickhouse-01, Connect killed and clickhouse-01 stopped | `reason=visibility` hold. `replica-down-wait`: `SanzuSinkPartitionBlocked` fires. `replica-down-timeout`: the hold outlasts `CONNECT_SINK_VISIBILITY_TIMEOUT` and still holds. Both then drain with no duplicate (below) |
| `group-reset` | offsets reset to each partition's **first test record** (`GROUP_RESET_TO=start`, not the topic start; `earliest` is the topic start) | every replayed row `already_stored`, raw and rollups unchanged |
| `replay-late` | both consumers frozen, window 0, one killed, the other replays its partitions (below) | `already_stored` >= 1, 0 duplicates |
| `data-error-bisect` | one record violates a CHECK constraint | the block bisects: 9,999 stored, 1 in the DLQ, `unexplained` 0 |
| `dlq-replay-twice` | the DLQ record is replayed twice | stored once |
| `sigterm-during-unknown-insert` | an INSERT hangs on the Keeper failpoint (armed before Connect starts); Connect is stopped (SIGTERM, or SIGKILL with `SIGTERM_FAULT_KILL=1`) while it hangs; restart; drain | raw 0 missing / 0 duplicates; rollups equal raw; heals/counts match the difference (see table) |
| `catch-up` | 900,000-record backlog, Connect started at the shipped limit | no OOM kill, 0 restarts, peak RSS, drain rate, 0 missing / 0 duplicates |
| `mv-race` | (constraint checked on every replica, below) writer A's INSERT (token T) commits raw, an MV push fails and is never healed; writer B sends T with longer content | rollups end over raw (the sink is not involved); the reconciliation reports it; rebuild heals it |
| `mv-modify-query` (retry-block after `ALTER … MODIFY QUERY` of the three MVs) | | cancelled: wave-b found the cause (an MV push's dedup id carries the view UUID after any ALTER of the MV in that process); covered by wave-b's regression test; with the ALTER alone my re-sends (all sent after it) deduplicate |

**How `replay-late` is injected.** Kafka stays up: a paused Kafka's kernel still accepts the commits Connect sends
and applies them at the unpause, so nothing is left to replay (the reason `freeze_kill_connect` freezes Connect). A
second Connect joins; the partitions of the first are read from the group (`--members --verbose`); at 30 % of a
1,500,000-record backlog (600,000 missed 3 of 3: the unit-token sink drained it before the second Connect had joined and the group was stable, so every record of the first one's partitions was already committed at the freeze) both are frozen (`docker pause`; the second is unpaused and frozen again, up to 6 times, until it has no INSERT unanswered,
`system.processes` / `query_log` by its address, else the attempt misses), 3 s passing after each freeze. Then `replicated_deduplication_window`
is set to 0 on `flows_local`, the three rollup locals and the two sketch locals, which turns deduplication off, so a block sent again would be stored again unless the
sink's lookup finds its rows. Records already held are ignored at window 0, and on 26.8 the cleanup thread then removes
them within one cleanup period: the harness waits until all six tables (`flows_local`, the three rollup locals and the two distinct-address sketch locals) hold none (under `deduplication_hashes`) before it restores the window,
after the second Connect has committed what the stopped ones left. The first Connect is then SIGKILLed. Before the second
runs again, the precondition is
checked: some stored test row on the dead one's partitions is at or above its partition's committed offset. If not,
the attempt misses (and is re-armed); if so, `already_stored` = 0 is a failure. The evidence (partitions, committed
offsets, count of such rows) is in the fault's note. A second Connect frozen with an INSERT unanswered would re-send it identically when it runs
again, and with deduplication off that would store it twice, which is the window violation itself and not what a replay does; hence the check
above. The window is put back after the fault.

**Closed finding (sink, 2026-12-12): a second consumer joining under backlog could store rows twice.** Seen in 3 of the
`replay-late` attempts, once with sink DEBUG logs (`EO_LOG_LEVEL=DEBUG`) on an attempt that missed before anything
was frozen or the window changed. The old owner of partitions 12 and 13 was still writing its buffered blocks after
the new owner had started on them. The new owner looked up stored rows, spent 9 s confirming the hits, then sent an
INSERT that still held 647 + 358 rows the old owner had inserted after that lookup: 1,005 duplicate rows.
**Root cause:** the old owner was a zombie whose Kafka stream had a hole (records the new owner stored, and the old one
never had), so the two writers' claims had different first offsets, got different first-offset tokens, and Keeper kept
both. The hole came from Redpanda Connect's `kafka_franz` rebuilding the tracker of a revoked partition.
**Fix:** tokens are now the unit index of the cell, which fences a stale writer whatever it holds
([delivery.md](../delivery.md#how-it-works)), and the Connect build is patched
([delivery.md](../delivery.md#redpanda-connect-patch)). Results with the fix:
<!-- TODO(lead): test-eo-faults results with unit tokens -->

> **What the cited runs show, fault by fault (2026-12-15, drafted; from the evidence audit of every cited run).** A fault counts as shown only where its run met live work of its own: unfinished or re-sent INSERTs, or thousands of `already_stored` rows (live traffic alone gives at most about 850). Not shown, or shown only in part:
>
> - **Leaving a group with work unfinished** (`rebalance-leave-graceful`, the leave half of `rebalance-leave-kill`): shown in no cited run. At the leave 149,452-150,000 of 150,000 records were stored (`final20`, `final22`), 98,154-100,000 of 100,000 in the first matrix (matrix A). "Rebalance" is backed by the join and the stall, not the leave. (`final19`, before the fix, found a duplicate in `rebalance-leave-graceful`, so two writers met there, at the join or the leave.) TODO(lead): results of the final runs with records left at the leave.
> - **`midnight-alt`**: no cited run proves it (matrix A: nothing replayed, 0 `already_stored`; `final22`: its 200 records are not shown replayed, 152 `already_stored` in all). TODO(lead): results of the final runs.
> - **`replay-late`**: weak in matrix A and `final25` (all records stored at the freeze, no count of uncommitted rows).
> - **`zombie-late`**: matrix A had both Connects delayed; only `final22` shows two writers meeting (`claims_lost` 2, 25,352 `already_stored`), and there too both Connects were delayed. TODO(lead): results of `zombie-late` with a fast second writer.
> - **`rebalance-stall`**: weak in matrix A and in the `68fe3db` two-shard run; hit in `final10`, `final12`, `final15`, `final20`, `final22` and the `1bb7366` rerun. **`stall`**: `final22` and `final23` missed, `final24` hit.
> - **`keeper-stall`, `keeper-stall-nodedup` and `mv-fail-*` in matrix A and B**: the failed INSERTs were mostly live traffic's, and the duplicate check looked at the test's own records only; `final22` covers `keeper-stall` (17 % unstored) and `mv-fail` (11 %, 50 %) with the test's own records.
> - **`sigterm-during-unknown-insert`, SIGKILL variant** (`final2`, `final16`): the replay is shown, the cut INSERT is not. `ch-kill` in `final17-full` did not hit.
> - **Kubernetes** ([k8s-chaos.md](k8s-chaos.md)): the counts were exact in every run; that the sink survived a Keeper loss in the middle of an INSERT is not shown.
>
> The verdicts rest on `already_stored`, not on the unstored share at the moment of the join. What the other cited faults showed (`connect-kill`, `lost-reply`, `retry-block`, `group-reset`, `replica-down-*`, the rebalance join and stall) met live work. Final runs now print a per-fault `hit:` line.

**The harness clears all deduplication records between faults, symmetrically (exactly-once).** (Drafted for the generation design: the harness then raises the generation once per fault, with `usable_from` = now and Connect stopped, instead of clearing records; the paragraph describes the current harness until that lands.) This is test hygiene, not an operator procedure
([runbook](../operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill)). Between faults, with Connect stopped, the harness sets `replicated_deduplication_window` to 0 on
`flows_local`, the three rollup locals and the two sketch locals, waits until all six tables hold no record, restores the window, and starts Connect (at window 0 the cleanup thread removes every record within one cleanup period, 46 s measured, and an INSERT at window 0 writes none; if no record is held, nothing is cleared). Empty
everywhere is the same everywhere, which is what the sink assumes. An operator must not do any of this ([runbook](../operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill)).

**The exactly-once runs may show noted `rollups_unverified` counts.** The sink's heal counts `sanzu_sink_rollups_unverified_total` (`reason=no_log`)
when it cannot prove that the source parts of a merge chain are older than its deduplication window, and counts rather than assumes. The harness
causes this itself: its cleanup after each fault (`ALTER … DELETE` with `mutations_sync = 2`) rewrites every part of the day as young, and the symmetric
clear above leaves Keeper without a covering record for about 12 minutes. This is not new (`rebalance-leave-graceful` failed on it on d70c9eb).
**What the harness requires after every fault** (drafted for the generation design): 0 duplicates. No record of the fault is stored twice (compared ID by ID on every replica, and by the provenance audit), and the whole raw table, live traffic included, has no more duplicate (partition, offset) rows than before the fault (an increase still there 30 s later fails). `keeper-stall-nodedup`, which sets the deduplication window to 0, is reported only; `mv-race` has its own judge.

The judge's rule: a fault whose counted heals are all `reason=no_log`, with no rollup finding (the rollups are compared to raw exactly, before any
rebuild), is noted, not failed. Any finding, any other reason, or `STRICT_EO=1` still fails. Every noted count is listed in the run summary
(`noted_rollups_unverified`) with its fault, count and the heal's named branch. A proof by block number that would remove most of them is a follow-up
after the release.

*History:* the harness used to clear by setting the window to 1, which left the tables holding different records (each table deduplicates only
against its own, and a deduplicated raw block still pushes its materialized views), so a block re-sent under a reused token landed in one rollup
and not another. That caused the rollup findings.

The two faults that set the window to 0 (`keeper-stall-nodedup`, `replay-late`) also wait until all six tables hold no record before they
restore it.

`midnight` now polls from Connect's start (it missed 3 of 3 before).

**`replica-down-timeout` expects a hold, not a counted duplicate.** The sink no longer proceeds after `visibility_timeout` when the part it
needs is only on the stopped replica. The fault requires the partition still to be blocked with reason `visibility`, still holding,
after three timeouts, and then a drain with no duplicate. The alert is checked in `replica-down-wait`, whose Connect Prometheus
scrapes. The `replica-down-timeout` results on this page are from the old behaviour. Results with the new one:
<!-- TODO(lead): replica-down-timeout results -->

**How `mv-race` arms its constraint.** `ADD`/`DROP CONSTRAINT` on a Replicated table runs on one replica per shard
and the others apply it from the replication log, so writer A's INSERT could land where it was not yet in force.
Both run with `SETTINGS alter_sync = 2`, and every replica's table definition is then checked (present before A,
absent before B; 60 s, else a failure naming the replica). The seconds until each replica showed it are in the note
(`constraint_present_after_s`, `constraint_absent_after_s`).
`data-error-bisect` and `dlq-replay-twice` arm and remove their constraint on `flows_local` the same way.

### Results

#### Exactly-once, 1 shard x 2 replicas, matrix A (image `5b889ced…`, each fault its own process, generator live)

Records are 100,000 per fault (900,000 for `catch-up`, 10,000 for the bisect faults, 20,000 for `retry-block`, 200 for `midnight-alt`). "extra" is rollup minus what was produced; "dups" are rows in raw beyond one per ID. "load" is the 1-minute load average at the start and end. Rates and peak RSS are indicative (host shared).

The `unverified_blocks` column counts `sanzu_sink_unverified_blocks_total` of the sink versions measured then. The current sink has no such outcome (a claim holds until it can verify) and no such metric.

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | catch-up | 1 | 900000 | 0 | 0 / 0 | +0 / +0 / +0 | 912456 | 0 | 0 | 0 | 0 | 0 | - | 295 | 295 | 0 | 0 | 827 | 28 -> 23 |
| exactly-once | connect-kill | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 109242 | 350 | 0 | 0 | 0 | 0 | - | 82 | 80 | 0 | 0 | 114 | 22 -> 29 |
| exactly-once | connect-kill-ch-down | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 111488 | 0 | 0 | 0 | 0 | 0 | - | 67 | 67 | 0 | 0 | 820 | 31 -> 21 |
| exactly-once | data-error-bisect | 1 | 9999 | 0 | 0 / 0 | +0 / +0 / +0 | 21583 | 64 | 1 | 0 | 0 | 0 | - | 63 | 79 | 0 | 0 | 257 | 19 -> 11 |
| exactly-once | dlq-replay-twice | 1 | 10000 | 0 | 0 / 0 | +0 / +0 / +0 | 16143 | 0 | 1 | 0 | 0 | 0 | - | 100 | 112 | 0 | 0 | 257 | 12 -> 10 |
| exactly-once | group-reset | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 113352 | 104408 | 0 | 0 | 0 | 0 | - | 113 | 81 | 0 | 0 | 814 | 7 -> 12 |
| exactly-once | keeper-stall-nodedup | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 105976 | 0 | 0 | 0 | 0 | 0 | - | 73 | 81 | 0 | 0 | 828 | 18 -> 9 |
| exactly-once | lost-reply | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 111608 | 40 | 0 | 0 | 0 | 0 | - | 66 | 93 | 0 | 0 | 826 | 10 -> 36 |
| exactly-once | midnight | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 116333 | 20908 | 0 | 0 | 0 | 0 | - | 1305 | 1249 | 0 | 0 | 811 | 15 -> 9 |
| exactly-once | midnight-alt | 1 | 200 | 0 | 0 / 0 | +0 / +0 / +0 | 2488 | 0 | 0 | 0 | 0 | 0 | - | 93 | 93 | 0 | 0 | 33 | 8 -> 6 |
| exactly-once | mv-fail-data | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 104304 | 0 | 0 | 0 | 0 | 19 | - | 68 | 68 | 0 | 0 | 822 | 10 -> 14 |
| exactly-once | mv-fail-transient | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 104760 | 0 | 0 | 0 | 0 | 0 | - | 73 | 107 | 0 | 0 | 826 | 4 -> 10 |
| exactly-once | rebalance-join | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 102384 | 1473 | 0 | 0 | 0 | 0 | - | 76 | 68 | 0 | 0 | 825 | 5 -> 8 |
| exactly-once | rebalance-leave-graceful | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 103120 | 501 | 0 | 0 | 0 | 0 | - | 70 | 68 | 0 | 0 | 820 | 7 -> 11 |
| exactly-once | rebalance-leave-kill | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 114728 | 17481 | 0 | 0 | 0 | 0 | - | 92 | 83 | 0 | 0 | 822 | 7 -> 6 |
| exactly-once | rebalance-stall | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 103941 | 88 | 0 | 1 | 0 | 0 | - | 63 | 61 | 0 | 0 | 821 | 11 -> 12 |
| exactly-once | replay-late | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 106176 | 1477 | 0 | 0 | 0 | 0 | - | 88 | 84 | 0 | 0 | - | 13 -> 25 |
| exactly-once | replica-down-timeout | 1 | 100000 | 0 | 11944 / 11944 | +23888 / +23888 / +23888 | 110648 | 0 | 0 | 2 | 2 | 0 | - | 84 | 86 | 0 | 0 | - | 9 -> 7 |
| exactly-once | replica-down-wait | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 109104 | 0 | 0 | 2 | 0 | 0 | - | 133 | 134 | 0 | 0 | 230 | 8 -> 9 |
| exactly-once | retry-block | 1 | 20000 | 0 | 0 / 0 | +0 / +0 / +0 | 1728 | 0 | 0 | 0 | 0 | 0 | - | 20 | 20 | 0 | 0 | 69 | 23 -> 21 |
| exactly-once | stall | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 107520 | 0 | 0 | 0 | 0 | 0 | - | 87 | 88 | 0 | 0 | 795 | 23 -> 30 |
| exactly-once | zombie-late | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 118344 | 22127 | 0 | 0 | 0 | 0 | - | 80 | 75 | 0 | 0 | 783 | 11 -> 6 |

#### Matrix B (image `a41372b2…`): `keeper-unknown`, `keeper-stall`

The two faults whose harness checks were rewritten after matrix A (hit evidence).

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | keeper-stall | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 107392 | 0 | 0 | 0 | 0 | 0 | - | 76 | 83 | 0 | 0 | 815 | 14 -> 33 |
| exactly-once | keeper-unknown | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 110384 | 0 | 0 | 0 | 0 | 0 | - | 145 | 146 | 0 | 0 | 814 | 12 -> 7 |

#### `ch-kill`, the 3 runs that hit an INSERT with 600,000 records (image `a41372b2…`, one fault per process)

Of 10 repetitions 4 hit (the 4th, `final3/02`, also kept 0 missing/0 duplicates and failed only the old evidence check); the 6 misses killed ClickHouse between two INSERTs and are not counted.

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | ch-kill | 3 | 600000 | 0 | 0 / 0 | +0 / +0 / +0 | 1826274 | 0 | 0 | 0 | 0 | 0 | - | 477 | 477 | 0 | 0 | 912 | 15 -> 17 |

#### `sigterm-during-unknown-insert`, SIGTERM variant, 1 shard (image `d4c6e53c…`)

Graceful stop during a hung INSERT. The sink keeps the retry: no heals, no counts.

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | sigterm-during-unknown-insert | 2 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 186838 | 0 | 0 | 0 | 0 | 0 | - | 118 | 120 | 0 | 0 | 88 | 10 -> 7 |

#### `sigterm-during-unknown-insert`, SIGKILL variant, 1 shard (image `d4c6e53c…`, before U1d)

The counts here are false counts (see Findings 3): every rollup still equals raw.

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | sigterm-during-unknown-insert | 2 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 286344 | 128344 | 0 | 0 | 0 | 91 | healed 10, merged 63, not_in_claim 28 | 524 | 493 | 0 | 0 | 788 | 7 -> 12 |

#### 2 shards x 2 replicas, image `d4c6e53c…` (before U1d)

`sigterm-during-unknown-insert`, one run each (SIGTERM, SIGKILL), 75,000 records.

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | sigterm-during-unknown-insert | 1 | 75000 | 0 | 0 / 0 | +0 / +0 / +0 | 75110 | 0 | 0 | 0 | 0 | 0 | - | 138 | 141 | 0 | 0 | 89 | 14 -> 11 |

#### 2 shards x 2 replicas, SIGKILL (image `d4c6e53c…`)



| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | sigterm-during-unknown-insert | 1 | 75000 | 0 | 0 / 0 | +0 / +0 / +0 | 85840 | 11942 | 0 | 0 | 0 | 15 | healed 12, merged 11, not_in_claim 4 | 168 | 164 | 0 | 0 | 367 | 12 -> 11 |

#### 2 shards x 2 replicas, lead head (image `833b7613…`, commit `572090a`, generator live)

`rebalance-stall` + `group-reset` in one process (150,000 records; the pair that stalled before the fix); `sigterm-during-unknown-insert` SIGKILL and SIGTERM (100,000); `connect-kill` twice (150,000).

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | group-reset | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 161780 | 151704 | 0 | 0 | 0 | 0 | mv_ok 629 | 305 | 244 | 0 | 0 | 807 | 12 -> 9 |
| exactly-once | rebalance-stall | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 155088 | 25676 | 0 | 0 | 0 | 0 | mv_ok 44 | 206 | 190 | 0 | 0 | 823 | 12 -> 9 |
| exactly-once | sigterm-during-unknown-insert | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 101926 | 8333 | 0 | 0 | 0 | 0 | mv_ok 30 | 200 | 192 | 0 | 0 | 419 | 15 -> 20 |

#### 2 shards, lead head: SIGTERM and connect-kill



| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | sigterm-during-unknown-insert | 1 | 100000 | 0 | 0 / 0 | +0 / +0 / +0 | 98682 | 0 | 0 | 0 | 0 | 0 | - | 163 | 164 | 0 | 0 | 95 | 17 -> 11 |

#### 2 shards, lead head: `connect-kill` (2 runs)



| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | connect-kill | 2 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 324432 | 37453 | 0 | 0 | 0 | 0 | mv_ok 993 | 502 | 456 | 0 | 0 | 468 | 10 -> 19 |

#### At-least-once control (`make test-insert-faults`, image `d4c6e53c…`, 1 shard)

Same faults, at-least-once pipeline: 0 missing everywhere, duplicates only where expected; the sink counters are 0 (no sink).

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| at-least-once | ch-kill | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 0 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | 849 | 27 -> 9 |
| at-least-once | connect-kill | 1 | 150000 | 0 | 38104 / 38104 | +76208 / +76208 / +76208 | 0 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | 427 | 27 -> 9 |
| at-least-once | connect-kill-ch-down | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 0 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | 472 | 27 -> 9 |
| at-least-once | keeper-stall | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 0 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | 730 | 27 -> 9 |
| at-least-once | keeper-stall-nodedup | 1 | 150000 | 0 | 30022 / 30022 | +60044 / +60044 / +60044 | 0 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | 773 | 27 -> 9 |
| at-least-once | retry-block | 1 | 20000 | 0 | 0 / 0 | +0 / +0 / +0 | 0 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | 62 | 27 -> 9 |
| at-least-once | stall | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 0 | 0 | 0 | 0 | 0 | 0 | - | 0 | 0 | 0 | 0 | 688 | 27 -> 9 |

#### Full `make test-eo-faults` after the parallel-parsing fix (lead d957e22; 1 shard x 2 replicas)

Image: the sequence runs (`final20`) used `sha256:5722c29ecf67d4cb26c065894d00e2d69b38fbe4e08c79296f99d29f53e5ab01`; the
full run (`final22`) rebuilt on `make up` and ran `sha256:3eee73929930c32e9ada824090b4864e0b0f5c19e1c67bc599382661728f6b6e`
(same sources: lead d957e22 plus this branch's harness commits; lead 41d27aa, which only reclassifies codes 164/452 as
config errors, was not run). Harness commit of `final22`: `cd517ec`. Generator live, host load 5.5 -> 1.8 (-> 6.1 at the
end). 24 faults ran in 5,591 s, then the run stopped on a failure at `group-reset`; `replay-late`, `data-error-bisect` and
`dlq-replay-twice` did not run in it. `make test-eo-faults` therefore did **not** pass as one run; the failing faults were
rerun alone (below). 0 missing in every row.

| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| exactly-once | catch-up | 1 | 900000 | 0 | 0 / 0 | +0 / +0 / +0 | 909816 | 0 | 0 | 0 | 0 | 0 | - | 238 | 238 | 0 | 0 | 837 | 6 -> 2 |
| exactly-once | ch-kill | 1 | 600000 | 0 | 0 / 0 | +0 / +0 / +0 | 607728 | 0 | 0 | 0 | 0 | 0 | - | 163 | 163 | 0 | 0 | 918 | 6 -> 2 |
| exactly-once | connect-kill | 1 | 600000 | 0 | 0 / 0 | +0 / +0 / +0 | 616344 | 151918 | 0 | 0 | 0 | 0 | mv_ok 193 | 210 | 175 | 0 | 0 | 823 | 6 -> 2 |
| exactly-once | connect-kill-ch-down | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 158168 | 0 | 0 | 0 | 0 | 0 | - | 88 | 88 | 0 | 0 | 819 | 6 -> 2 |
| exactly-once | keeper-stall | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 156552 | 0 | 0 | 0 | 0 | 0 | - | 85 | 90 | 0 | 0 | 823 | 6 -> 2 |
| exactly-once | keeper-stall-nodedup | 1 | 150000 | 0 | 548 / 548 | +1096 / +1096 / +1096 | 159320 | 0 | 0 | 0 | 0 | 0 | - | 94 | 102 | 0 | 0 | 841 | 6 -> 2 |
| exactly-once | keeper-unknown | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 158104 | 0 | 0 | 0 | 0 | 0 | - | 107 | 108 | 0 | 0 | 823 | 6 -> 2 |
| exactly-once | lost-reply | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 166800 | 40 | 0 | 0 | 0 | 0 | mv_ok 61 | 90 | 113 | 0 | 0 | 866 | 6 -> 2 |
| exactly-once | midnight | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 173184 | 61327 | 0 | 0 | 0 | 0 | mv_ok 101 | 2002 | 1962 | 0 | 0 | 855 | 6 -> 2 |
| exactly-once | midnight-alt | 1 | 200 | 0 | 0 / 0 | +0 / +0 / +0 | 6088 | 152 | 0 | 0 | 0 | 0 | mv_ok 4 | 123 | 119 | 0 | 0 | 35 | 6 -> 2 |
| exactly-once | mv-fail-data | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 156800 | 0 | 0 | 0 | 0 | 23 | - | 89 | 89 | 0 | 0 | 824 | 6 -> 2 |
| exactly-once | mv-fail-transient | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 152960 | 0 | 0 | 0 | 0 | 0 | - | 90 | 122 | 0 | 0 | 830 | 6 -> 2 |
| exactly-once | mv-race | 1 | 2000 | 0 | 0 / 0 | +2000 / +2000 / +2000 | 125024 | 0 | 0 | 0 | 0 | 1 | - | 1812 | 1812 | 0 | 0 | - | 6 -> 2 |
| exactly-once | rebalance-join | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 150064 | 3780 | 0 | 0 | 0 | 0 | mv_ok 57 | 69 | 64 | 0 | 0 | 844 | 6 -> 2 |
| exactly-once | rebalance-leave-graceful | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 156584 | 852 | 0 | 0 | 0 | 0 | mv_ok 1 | 86 | 83 | 0 | 0 | 847 | 6 -> 2 |
| exactly-once | rebalance-leave-kill | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 164560 | 12136 | 0 | 0 | 0 | 0 | mv_ok 7 | 103 | 101 | 0 | 0 | 839 | 6 -> 2 |
| exactly-once | rebalance-stall | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 152896 | 14020 | 0 | 0 | 0 | 0 | mv_ok 44 | 78 | 72 | 0 | 0 | 848 | 6 -> 2 |
| exactly-once | replica-down-timeout | 1 | 150000 | 0 | 96000 / 96000 | +192000 / +192000 / +192000 | 257400 | 11000 | 0 | 4 | 8 | 0 | mv_ok 16 | 108 | 112 | 0 | 0 | - | 6 -> 2 |
| exactly-once | replica-down-wait | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 151264 | 4148 | 0 | 2 | 0 | 0 | mv_ok 3 | 104 | 103 | 0 | 0 | 616 | 6 -> 2 |
| exactly-once | retry-block | 1 | 20000 | 0 | 0 / 0 | +0 / +0 / +0 | 1368 | 0 | 0 | 0 | 0 | 0 | - | 18 | 18 | 0 | 0 | 79 | 6 -> 2 |
| exactly-once | retry-block-restart | 1 | 20000 | 0 | 0 / 0 | +0 / +0 / +0 | 6656 | 0 | 0 | 0 | 0 | 0 | - | 102 | 106 | 0 | 0 | 71 | 6 -> 2 |
| exactly-once | sigterm-during-unknown-insert | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 137826 | 0 | 0 | 0 | 0 | 0 | - | 101 | 102 | 0 | 0 | 126 | 6 -> 2 |
| exactly-once | stall | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 154864 | 0 | 0 | 0 | 0 | 0 | - | 91 | 91 | 0 | 0 | 826 | 6 -> 2 |
| exactly-once | zombie-late | 1 | 150000 | 0 | 0 / 0 | +0 / +0 / +0 | 162832 | 25352 | 0 | 2 | 0 | 0 | mv_ok 11 | 96 | 90 | 0 | 0 | 858 | 6 -> 2 |

Failures of the full run (`final22`) and what the reruns showed:

| fault | failure in the full run | rerun alone |
|---|---|---|
| `stall` | "no INSERT failed or outlasted Connect's timeout": the pause of clickhouse-01 found nothing in flight there (the sink also writes to clickhouse-02) | missed again (`final23`); harness fixed to pause while an INSERT is on clickhouse-01; passes (`final24`: 1 failed INSERT, 3 deduplicated parts on clickhouse-02, 0 missing, 0 duplicates) |
| `midnight` | Connect did not commit past the produced records within 180 s | passes (`final23`, 242 s, `already_stored` 69,193, 0 duplicates) |
| `group-reset` | replay committed 150,000 of 150,000 but `already_stored` grew by 149,872 of 150,000 within 900 s | passes (`final23`, 98 s, rows identical before and after the reset, `already_stored` 150,472) |
| `keeper-stall-nodedup` | **548 duplicate rows** on both replicas (rollups +548), 0 missing | `final25`: 500 duplicate rows, 0 missing; `final26` (DEBUG, KEEP=1): 0 duplicates. Outside the guarantee (the fault sets the dedup window to 0, below); the harness now reports these duplicates in exactly-once mode and fails only on a missing row |
| `replay-late`, `data-error-bisect`, `dlq-replay-twice` | not reached | pass (`final25`, 0 missing, 0 duplicates) |

`keeper-stall-nodedup` sets `replicated_deduplication_window = 0` on purpose while Connect runs. That breaks a condition
of the exactly-once mode: [delivery.md](../delivery.md) requires a window of at least 250000, and the sink checks it only
at start-up. Exactly-once relies on ClickHouse's deduplication for every INSERT whose outcome is unknown; nothing else
guards against a first INSERT that commits after its retry was sent, because a lookup cannot see an INSERT still in
flight. So these duplicates are **outside the guarantee, not a pass of it**, and the sink cannot count them (every sink
counter was 0). They are the same (partition, offset) rows, `claims_lost` 0, no `:v<n>` token; 0 rows were missing.
The fault does not model a real window expiry either: the sink re-sends within seconds, long before 250,000 later
INSERTs could push its block out of the window. Measured: 548 and 500 duplicate rows in two of three runs after the
single-block fix, 0 in every run before it. Why it appears now is not measured; a possible reason (unmeasured) is that
single-block parsing makes each INSERT slower, so more are in flight when Keeper stalls. In exactly-once mode the
harness reports these duplicates and fails only on a missing row (`ALLOW` in `tests/insert_faults.py`).

`ch-kill` in the full run: 1 kill attempt, hit (1 unfinished insert part). The kill is now retried up to 3 times when it
lands between two INSERTs, and the attempts are reported.

Rebalance sequence (join, leave-kill, leave-graceful, stall in one process, DEBUG, KEEP=1, fresh stack, `final20`): run 1 and
run 2 both exit 0, 0 duplicates. Before the fix the same sequence duplicated in `rebalance-leave-graceful` (`final19`, below).


#### Verifier round 1 fixes (lead 68fe3db + harness 5b1958c)

- **Image and changes.** Image `sha256:56f985fb45a99c8f1cc97aead99c40a2222ed38473ba8b8100742e1aabc40f68`, built from 68fe3db. Commit 5b1958c changes only the harness. Since the full run above, three things changed:
  - The heal counts a young merge source that only a DownloadPart shows, instead of skipping it. (Replaced in round 2 by the block-number rule, below.)
  - `compose.2shard.yaml` mounts the cold storage on clickhouse-03/04.
  - `sigterm-during-unknown-insert` fails on a short rollup the sink did not count.
- **`make test-eo-2shard` (2 shards x 2 replicas): passes again.** It could not start after migration 0213 until the cold storage was mounted.
  - `retry-block`, `connect-kill`, `rebalance-stall` and `group-reset` all had 0 missing, 0 duplicates and rollups = raw.
  - `rollups_unverified` was 0 throughout, and the heals were all `mv_ok`: 362, 112 and 780.
- **`connect-kill` alone (1 x 2): 0 `rollups_unverified`.** 0 missing, 0 duplicates, 112 `mv_ok`, rollups = raw. The DownloadPart rule (since replaced) raised no count without a crash.
- **The same faults in one process, where the harness runs `ch-kill` first (two runs):**
  - `connect-kill` started 74 s after `ch-kill`'s SIGKILL of clickhouse-01 and counted `rollups_unverified` 11 and 19 (`no_log`, `not_in_claim`) with no rollup short.
  - The crash loses part_log rows that were not yet flushed, and the restarted replica fetches parts again. Heals that meet parts from those minutes cannot prove them, so they count them. That is the conservative count [delivery.md](../delivery.md) promises.
  - The harness now records how long ago ClickHouse was last killed. Within 12 minutes of a kill it accepts counted `rollups_unverified` when no rollup is short, and records it as `rollups_unverified_after_ch_crash`. `STRICT_EO=1` still fails it.
  - In the second run `ch-kill` hit on attempt 1 (2 unfinished insert parts). In the first, both kills landed between INSERTs (a miss).
- **`sigterm-during-unknown-insert` (strict check):** 0 missing, 0 duplicates, no short rollup, `rollups_unverified` 0.

#### Verifier round 2 fixes (lead d54c59b, 988daea, d278311)

- **Change (final, d278311).** For a part, merge source or mutation source with no creating event in part_log, the heal
  reads the shard's Keeper deduplication records. The part is skipped only when the records reach back
  `identical_retry_timeout` + 2 min and none from that period names a part sharing one of its block numbers. Anything else is
  counted (`no_log`). This replaces the DownloadPart rule (round 1) and the part_log block reference (d54c59b, 988daea).
- **Why not the part_log reference.** It assumed block numbers commit in order within 2 minutes. On the d54c59b fault run,
  part_log showed `20261210_270_270_0` and `20261210_111_111_0` logged more than 2 minutes after parts with blocks 294 and
  438 (stalled commits during the faults). A low block can commit late, and if its replica then crashes before the log flush,
  the reference would call it old. A re-created table restarting its numbering could also leave the reference stale.
- **Keeper's records, measured on 26.8 (ReplicatedMergeTree, `/clickhouse/tables/{shard}/default/bn`):**
  - They are under `<zookeeper_path>/deduplication_hashes` (`blocks` is empty).
  - Each record's value is the part name and its `ctime` the commit time. A repeated token adds none.
  - `sanzu_ingest` reads them (`system.replicas`, `system.zookeeper` grants).
  - Eviction order was not measured: the cleanup thread did not run within 2 minutes. The rule relies on the window
    (`replicated_deduplication_window_seconds` at least 20 min, a start-up check; count window 100,000 then; 250,000 since 0216) and on its own coverage
    check (the oldest record at least 12 minutes old).
- **Block numbering, same table, as `default` user.** `INSERT` x3 gave blocks 0-2; `ALTER TABLE ... DROP PARTITION`, then 2
  INSERTs, gave 4-5; `TRUNCATE TABLE ... SYNC`, then 2 INSERTs, gave 7-8; another DROP PARTITION and 70 s, then 1 INSERT, gave 10.
  Numbering did not restart. The rule no longer depends on this.
- **The 2x2 target** (`make test-eo-2shard`) was rerun by the verifier on 1bb7366: all four faults passed. The round-2 heal changes ran only on 1 x 2.
- **d54c59b, one process each (1 x 2):**
  - `connect-kill` alone: 0 missing, 0 duplicates, `rollups_unverified` 0, 127 `mv_ok`, rollups = raw.
  - `ch-kill` (hit on attempt 1), then `connect-kill` 83 s after the SIGKILL: 33 `no_log`, 405 `mv_ok`, rollups = raw (post-crash
    counts, accepted by the crash rule). Then `sigterm-during-unknown-insert` 0 and `replica-down-wait` (catch-up, 410 s after the crash) 0 counted.
- **988daea, one process (1 x 2), exit 2:**
  - `ch-kill` missed: 2 kill attempts both landed between INSERTs. This is a harness miss, not a sink failure.
  - `retry-block` passed.
  - `connect-kill`, 49 s after the SIGKILL: 27 `no_log`, 403 `mv_ok`, rollups = raw.
  - `sigterm-during-unknown-insert`: 0 counted.
  - `replica-down-wait`, 342 s after the SIGKILL: 5 `no_log` on merged parts the killed replica had lost the log rows of. Rollups = raw.
  - Every fault had 0 missing and 0 duplicates. The stack was under 12 minutes old, so there was no reference, and every part with no creating event counted, as designed. The skip path did not run.
- **d278311 (Keeper records), warm stack.** Three runs, 1 x 2. In each, Connect ingested for 14 minutes before the faults, so the
  records reached back past 12 minutes (845 records, oldest 14 min, at the first run's start).
  - **Run 1** (`ch-kill`, `connect-kill`, `sigterm-during-unknown-insert`, `replica-down-wait`):
    - `ch-kill` hit on attempt 1.
    - `connect-kill`, 80 s after the SIGKILL: 1 `no_log`, 90 `mv_ok`. The same fault counted 33 and 27 under the part_log reference.
    - `sigterm-during-unknown-insert`: 0 counted.
    - `replica-down-wait` failed in setup: Connect restarted 11 times in 8 minutes with no error logged, so its `/metrics`
      reset for 300 s. 0 missing, 0 duplicates, reconcile 0.
  - **Run 2** (`replica-down-wait`, `connect-kill`), with Docker events: exit 0. 0 counted. Every Connect stop was a harness kill; no OOM.
  - **Run 3** (run 1's order again, with Docker events and memory sampled every 3 s), exit 2 only because `ch-kill` missed (2 attempts between INSERTs):
    - `connect-kill`, 53 s after the SIGKILL: 0 counted, 417 `mv_ok`.
    - `sigterm-during-unknown-insert`: 0 counted.
    - `replica-down-wait`: 0 counted, 1 `mv_ok`.
    - Every Connect stop was a harness kill. No OOM. Connect's peak memory was 853 MiB of its 1 GiB limit.
  - All runs: 0 missing, 0 duplicates, rollups = raw.
  - Run 1's restart loop did not recur in runs 2 and 3. It was not an OOM kill: the host's kernel log (`journalctl -k`, which
    covers that period) has no OOM kill on Dec 10 (verifier round 3). Its cause is unknown. Static analysis (H3):
    - **Exits that leave an ERROR line.** The sink's predecessor watchdog (exit 3, default wait 5 minutes, so not a 45-second
      loop) and a panic. A failed start-up check of the output (`Check`, identity) does not exit: Connect retries `Connect()`
      with a backoff and logs "Failed to connect to output", so a stopped ClickHouse replica cannot make it exit.
    - **Exits stock Connect leaves with no ERROR line.** Exit 0 with only the INFO line "Pipeline has terminated" when the
      stream ends by itself, and the forced stop after `shutdown_timeout` (WARN plus a goroutine dump, exit 1). Docker's
      `restart: unless-stopped` restarts the container after either. Checked against the built binary: a stream that ends
      logs no ERROR line.
    - **Is exit 0 reachable here?** Not from anything the harness does. In Connect 4.121.0 the `kafka_franz` input returns
      `ErrEndOfInput` only after its own soft stop (`franz_reader_ordered.go` `Connect`, and the poll loop returns only when
      the stop context is cancelled). A non-temporal fetch error is logged at ERROR ("Kafka poll error") and the loop backs
      off and polls again. A deleted or reset consumer group is handled by franz-go as a rebalance. The sink output returns
      `ErrTypeClosed`/`ErrEndOfInput` nowhere, and a Connect error is retried. So the input-closed exit is a candidate that
      the source does not support.
    - **Group errors, lost group, auth (franz-go 1.22.2, `consumer_group.go` `manageFailWait`).** Any group-management error
      other than a cancelled context is treated as a lost group: `onLost` runs, a `ErrGroupSession` error is injected into
      the poll (Connect logs it at ERROR as "Kafka poll error"), "group manage loop errored" is logged at ERROR, and the
      loop retries with a backoff, forever. A deleted or reset group, a broker restart, and an authorization or TLS failure
      (an unreadable partition is a per-partition fetch error, also logged and retried) therefore log at ERROR and never end
      the input. The Docker stack uses no SASL, so a credential or ACL change cannot be tried there; the equivalent that
      applies, the group deleted while Connect runs, is in the repro plan below.
    - **A crash on a malformed record.** prod-perf's fuzzing found that a malformed `flows-raw` record can SIGSEGV Connect inside
      the protobuf decoder (hyperpb). That is a Go runtime fatal error: it prints `fatal error` / `unexpected fault address`
      / `SIGSEGV` and a stack to stderr only, with no structured or `sanzu_exit` line, exits 2, and repeats on the same offset
      after every restart. It is a candidate here only weakly: in run 1 the input was the goflow2 generator alone, which
      encodes valid records. Evidence that would tell: a `fatal error`/`SIGSEGV` block in the container's log (`docker logs`
      keeps the output of every run of the container), exit code 2 in `docker inspect`, and a consumer-group offset that did
      not move between restarts (`kafka-consumer-groups.sh --describe`: the same CURRENT-OFFSET on the partition whose
      LOG-END-OFFSET is ahead). A SIGKILL with no log leaves exit 137, a runtime fatal error exit 2.
    - **Not excluded:** a SIGKILL with no kernel OOM line (a docker restart policy restarts it after `docker kill` too, and
      `RestartCount` counts those; `freeze_kill_connect` is such a kill), a runtime fatal error that goes to stderr only
      (concurrent map access, stack overflow), or a harness action that stops Connect that I could not find. The harness read
      Connect's log only for "claim is waiting" and saved it at the end of each fault, so a restart-time log was not looked at;
      no saved Connect log of run 1 exists on disk.
    - **What the diagnostics now show.** Every exit Sanzu code causes logs `sanzu_exit: reason=... code=N`; a panic, an engine
      error or an unprompted exit 0 are covered; a runtime fatal error and a SIGKILL are not (exit code 137 and
      `OOMKilled` from `docker inspect` / `kubectl describe pod`). `tests/insert_faults.py` records every Connect `die` and
      `oom` event and prints the ones its own commands did not cause, with the exit code and the last 15 log lines. The
      `SanzuConnectRestartLoop` alert fires on 3 starts in 15 minutes.
    - **Reproduction attempt (H3, Dec 12, 1 x 2, exactly-once, `make up` then 15 minutes of generator traffic, then
      `FAULTS="ch-kill connect-kill sigterm-during-unknown-insert replica-down-wait"`).** Not reproduced. Two runs of the four
      faults (the first only after `make up`'s 15-minute warm-up; the second 20 minutes later on the same stack):
      - Both exited 0: 0 missing, 0 duplicates, rollups = raw, in every fault (`ch-kill` took effect on attempt 2 in both runs).
        `replica-down-wait` held its partition for visibility as designed; the `stored` column (rows found already stored
        by the restarted Connect) was 280 and 20,194 for it, 6,942 and 21,154 for `connect-kill`; `rollups_unverified`
        was 3 (`connect-kill`) in the first run and 6 (`replica-down-wait`) in the second.
      - **Connect exits seen.** The first run's `ConnectWatch` saw none because its event parser read a top-level `id` that
        `docker events` does not have (the container id is `Actor.ID`); it died silently on the first event and reported
        "0 exits" for a run that had several. Fixed, with a selftest that feeds it a real event line. The second run saw
        14 exits, all caused by the harness's own `docker kill`, `docker stop` and `compose up --force-recreate` commands;
        0 not caused by the harness, 0 OOM events, and the final Connect had `RestartCount` 0.
      - **Extra faults, during traffic.** (a) Deleting the consumer group while Connect runs is refused by Kafka
        (`GroupNotEmptyException`): Connect's start time, `/ready` and the group were unchanged after 60 s. A group can only
        be deleted while empty, i.e. with Connect stopped (what `group-reset` does). (b) `docker restart -t 30` of the Kafka
        broker: Connect logged ERROR "Kafka poll error ... unable to join group session: unable to dial ... connection refused" and "group manage loop errored" with growing backoff (8 error lines), stayed up, and was `/ready`
        with an unchanged `process_start_time_seconds` and `RestartCount` 0 two minutes later. This is what the source analysis predicts: a
        lost group or broker is logged at ERROR and retried, never an exit. The stack has no SASL, so a credential or ACL change was not tried.
      - **What the diagnostics would have shown.** Any exit the harness did not cause is printed with its exit code and
        the log block before it (the crash block for exit 2), and listed in the report JSON's `connect_exits`. A restart
        loop in production raises `SanzuConnectRestartLoop` and leaves `sanzu_exit` lines, a termination message, or exit
        code 137/`OOMKilled` / 2 with a stack, per the runbook table. The cause of run 1's restarts remains unknown.
- **`mv-fail-data`:** 0 missing, every short rollup counted (`rollups_unverified` 24 and 18), raw complete.

### Sabotage: every check fails when it should

`SABOTAGE=<variant> SANZU_DELIVERY=exactly-once FAULTS=mv-fail-transient RECORDS=20000 python3 tests/insert_faults.py`
on a fresh stack (each sabotaged run leaves its rows in its own 5-minute window). Every run exited 1, with these
failure lines (first lines of each):

- `lose-raw` (exit 1): `mv-fail-transient: 20 acknowledged IDs missing from flows_local on clickhouse-01` (+10 more)
- `alter-raw` (exit 1): `mv-fail-transient: 21 IDs with other bytes/packets/time_received than their record in flows_local on clickhouse-01` (+7 more)
- `swap-raw` (exit 1): `mv-fail-transient: 1 acknowledged IDs missing from flows_local on clickhouse-01` (+10 more)
- `wrong-offset` (exit 1): `mv-fail-transient: 24 IDs whose kafka_partition/kafka_offset is not their record's in flows_local on clickhouse-01` (+2 more)
- `lose-rollup` (exit 1): `mv-fail-transient: flows_5m on clickhouse-01 differs from flows_local on clickhouse-01 (rollup 18333 flows, raw 20000)` (+1 more)
- `extra-rollup` (exit 1): `mv-fail-transient: flows_1m on clickhouse-01 differs from flows_local on clickhouse-01 (rollup 20001 flows, raw 20000)` (+3 more)
- `shift-rollup` (exit 1): `mv-fail-transient: flows_1m on clickhouse-01 differs from flows_local on clickhouse-01 (rollup 19583 flows, raw 20000)` (+1 more)
- `dup-raw` (exit 1): `mv-fail-transient: provenance_check (0204) duplicate_rows {'clickhouse-01': 5000, 'clickhouse-02': 5000}, want only other traffic (0)` (+10 more)

`STRICT_EO=1` removes the excusals:

- `STRICT_EO=1 FAULTS=mv-fail-data` (exit 1): `mv-fail-data: sanzu_sink_rollups_unverified_total = 15`

### Findings

1. **OOM kill at the old 512M limit** (early matrix, 150k backlog): the then defaults held more in flight than
   512M. Fixed by U2's derived in-flight budget and the 1G default; the catch-up fault at the shipped 1G is the
   evidence (827 MiB peak, 0 restarts).
2. **SIGTERM without leaving the group** (U1): a graceful stop did not send LeaveGroup, so the next member waited for
   the session to expire; fixed in U1.
3. **Rollups short after stopping Connect during an unknown-outcome INSERT** (`sigterm-during-unknown-insert`,
   earlier image): the stopped sender's identical retry died with the process; the next owner's lookup found the
   rows in raw and settled them as `already_stored` without an INSERT, leaving the rollups short and uncounted
   (a 752-flow shortfall was recorded per hour and rollup in `rollup-findings.jsonl` and localized to this cause
   before it was healed). Fixed by U1 (graceful stop keeps the retry; the next owner heals via
   `part_log`/`query_log`; migration 0205 for merged parts). **After the fix**: SIGTERM 0 heals and 0 counts
   (the retry is kept); SIGKILL heals the rollups and the counts equal the rollup difference. The counts on images
   before U1d (image `d4c6e53c…`: `rollups_unverified` 22 and 69 in the two SIGKILL runs of one stack, with `not_in_claim` 14 in each) were
   **false counts** (rollups already equalled raw): the heal did not look at the part_log of the creating
   INSERT; fixed in 565b47f (`mv_ok`). On the lead head, 2 shards x 2 replicas, 100k rows: SIGKILL 30 heals, all
   `mv_ok`, 0 counted, 8,333 rows found already stored, all 12 rollups equal to raw; SIGTERM 0 heals.
4. **Stall of `group-reset` on 2 shards, found twice and fixed** (2 of 2 runs of `rebalance-stall` then
   `group-reset` on `d4c6e53c`, `final10` and `final12`): partitions stopped being consumed (`final10`, in the
   first drain of `group-reset`'s own backlog: 4 partitions whose lag grew only with live traffic; `final12`, in the replay:
   8 partitions at exactly 20,000 records of lag = the checkpoint size, for 35 minutes) while the others drained; no
   `claim is waiting`, no ERROR, no OOM; a single group member throughout. Cause (the lead, from my Connect log): the
   heal's `PartRows` got `block N holds rows of kafka partition X, expected Y`, classified it as transient and retried
   it every 10 s without limit; that held the partition's resolve, so its checkpoint was never acknowledged
   (834 `op=part_rows` WARN lines in `final12`'s `group-reset` log, 84 in `final10`'s). Fixed in 565b47f (a
   reused block number is `ErrBlockReused`: a merge leaf is skipped, any other part is counted as
   `rowset_mismatch`; every heal read gives up after 3 failures and counts `no_log`). Evidence: the same pair on the lead
   head (`final15`, 253 s, `group-reset` 148 s, 151,704 rows `already_stored`, heals `mv_ok` 44 and 629, `rollups_unverified`
   0, `op=part_rows` 0 lines, `rowset_mismatch` 0 lines, 0 missing, rollups = raw). Alone, `group-reset` passed on
   the old image in 170 s.
5. **Documented residual at the time, since removed** (the sink now holds instead): `replica-down-timeout` stored a block twice by design after the visibility
   timeout, and the sink counts the blocks (`unverified_blocks`), not their rows. Matrix A: 11,944 duplicate rows,
   `unverified_blocks` 2 (about 5,970 rows a block). Post-fix full run (`final22`): 96,000 duplicate rows,
   `unverified_blocks` 8 (12,000 rows a block on average), `claims_lost` 4. The duplicate count is the rows of the
   blocks held on the stopped replica at the timeout, so it scales with how many claims were held and how large they
   were (a claim coalesces up to 50,000 rows); the run's INFO-level log has no per-block lines, so the split of the
   96,000 rows over the 8 blocks is not known. It failed under `STRICT_EO=1`; `keeper-stall-nodedup` (outside the
   guarantee, see the post-fix section) is the only other exactly-once run with duplicates.
6. **An `ALTER … MODIFY QUERY` of a rollup MV** makes later identical re-sends of blocks sent before it count twice in
   the rollups (wave-b, ClickHouse 26.8 source: the MV push's dedup id carries the view UUID after any ALTER of the
   MV in that process). Nothing in our migrations alters an MV; wave-b ships a guard and a regression test.
7. **`ch-kill` hit rate**: with 600,000 records, 4 of 10 runs killed ClickHouse with an INSERT on the server (unfinished
   parts left behind); the other 6 killed between two INSERTs and are not counted as passes. All four hits kept
   0 missing, 0 duplicates, rollups = raw. `connect-kill` needs 150,000 records: with 75,000-132,500 it repeatedly killed
   after everything was committed ("missed its window": a harness miss, not a sink failure; the 2-shard runs with 150,000
   hit).

8. **Same dedup token, different row sets, both stored (fixed by lead d957e22).** `rebalance-stall` in the full run
   (`final17-full`) and `rebalance-leave-graceful` in the sequence run `final19` (both **before the fix**) left 1,000
   duplicate rows (same partition and offsets, on both replicas, rollups +1,000, `claims_lost` 0, no `:v<n>` token).
   Evidence of `final19` (`CAPTURE/`): partition 17, offsets 14000-14999; two INSERTs started 10 ms apart, both with the
   token `flows-raw:17:14000:1796850787:s1`, one of 1,000 rows (the join clone, block 214) and one of 11,000 rows (the
   main Connect, offsets 14000-24999, block 215); neither was deduplicated. Root cause (lead, ClickHouse 26.8.55.16):
   with `input_format_parallel_parsing=1` an HTTP INSERT body over 10 MiB (`min_chunk_bytes_for_parallel_parsing`) is
   parsed in chunks and its dedup id is derived per chunk, so a same-token INSERT under 10 MiB gets a different id and both
   are stored; identical re-sends still deduplicate. Fix: lead d957e22 sets `input_format_parallel_parsing=0`,
   `max_insert_block_size=1048576` and `max_insert_block_size_bytes=0` on every sink INSERT, with a unit test and a live test
   that fails without it. `rebalance-stall` alone x8 on the old image (`final18`) did not reproduce it: it needs an INSERT over 10 MiB racing a smaller one with the same token, which took the preceding rebalance faults in one process. After the fix the 4-fault rebalance sequence passed twice with 0 duplicates (`final20`).
   Results of `final17-full` and `final19` are before the fix and are kept only as this evidence.

### What was not tested

- Kubernetes: all runs are Docker.
- A `ch-kill` that hits the gap between the raw part and the rollup pushes of an INSERT on a replica that **then** loses
  its disk (the sink's heal covers rows of a part still on the replica).
- 3 or more shards; shard counts other than 2x2; a sharding key other than `kafka_partition`+`kafka_offset`.
- Code 319 through the sink (impossible at the 30 s INSERT timeout, see failpoints); a real Keeper outage longer
  than the 5-minute predecessor watchdog.
- Rates and peak RSS under host load 100+: the early runs were taken then and are not quoted; the numbers in the
  tables are from loads of 5-30 and are indicative.
- Real expiry of the deduplication window (3,600 s) was emulated (`replay-late` sets the window to 0), not waited for.


## What this adds (at-least-once control)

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

**In the at-least-once pipeline (the control) delivery is not exactly-once**; the exactly-once mode above is what
removes the duplicates.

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
| `keeper-stall-nodedup` | `keeper-stall` with `replicated_deduplication_window=0` on `flows_local`, the three rollups and the two sketch tables while it runs (before 0216, on `flows_local` and the three rollups). |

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
block's hash; with a window of 0 it does not deduplicate (on 26.8 the records already held are ignored, and the cleanup thread removes them within one cleanup period). Either way the resent block's
hash does not stop it (equivalence by ClickHouse's description of the setting; a real expiry after 3,600 s was not
waited for). Connect, its batches and the `sanzu_ingest` profile are unchanged, so the only
difference from (a) is that the hash no longer deduplicates.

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
first `async_insert=1` run had no `keeper-stall`. In that run `ch-kill` and `stall` recorded no evidence of meeting an INSERT (not auditable, 2026-12-15, drafted); the analysis of its `stall` below shows the double flush.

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
make test-eo-faults                              # exactly-once, every fault, on a FRESH stack (~2.5 h; one process)
make test-eo-2shard                              # 2 shards x 2 replicas: retry-block connect-kill rebalance-stall group-reset (~25 min)
FAULTS="sigterm-during-unknown-insert" SIGTERM_FAULT_KILL=1 SANZU_DELIVERY=exactly-once python3 tests/insert_faults.py  # SIGKILL variant
FAULTS=catch-up SANZU_DELIVERY=exactly-once python3 tests/insert_faults.py   # 900,000-record backlog at the shipped 1G
python3 tests/eo_tables.py report1.json report2.json   # markdown tables from REPORT_JSON files (several files of one fault = reps)
# sabotage and STRICT_EO proofs of the exactly-once checks (each must exit 1), on a fresh stack:
SABOTAGE=lose-raw SANZU_DELIVERY=exactly-once FAULTS=mv-fail-transient RECORDS=20000 python3 tests/insert_faults.py
make test-insert-faults                          # the at-least-once control: all seven faults; duration in the run table above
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
