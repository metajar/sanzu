# Delivery: what Sanzu guarantees between Kafka and ClickHouse

Since 0.2.0 the default is exactly-once; releases 0.1.x (including 0.1.1) are at-least-once only. Numbers in this
page are only ones a run produced; where a test has not run yet, the page says so.

Sanzu has two delivery modes. Both run on the Sanzu build of Connect (the chart refuses the stock `redpandadata/connect` image in either mode,
because the pipelines need the `sanzu_enrichers` processor). The other exit path is the Bento adapter (`sanzu-bento`).

| Mode | Pipeline | Select with | What it means |
|---|---|---|---|
| **exactly-once** (default) | `connect/pipeline.yaml` | `connect.delivery: exactly-once` (Helm), `SANZU_DELIVERY=exactly-once` (Docker) | Raw holds each `flows-raw` record once, across Connect restarts, rebalances and lost replies; not covered: power loss or a host crash of a ClickHouse server ([limit](#residuals)). Rollups are exact except after an in-ClickHouse write failure (below). |
| **at-least-once** | `connect/pipeline-at-least-once.yaml` (the 0.1.x pipeline) | `connect.delivery: at-least-once`, `SANZU_DELIVERY=at-least-once` | A block that ClickHouse stored but Connect did not commit is stored again. The fallback and the rollback. |

## The guarantee (exactly-once mode)

**Raw is exact, except after a power loss or host crash of a ClickHouse server** (a row ClickHouse stored and the sink confirmed can be lost before it is on disk: [the limit](#residuals)). For every `flows-raw` record that Connect stores, `sanzu.flows_local` holds it once on every replica, across:

- a Connect crash or kill at any point;
- an INSERT whose reply is lost or times out;
- a ClickHouse replica process crash or restart during an INSERT (not a power loss or host crash of the server: see [Residuals](#residuals));
- consumer-group rebalances (scaling, rolling restart, a member lost while its writes are still in flight);
- different batch boundaries on replay;
- a replay at any later time while the row is still in raw, and a consumer-group reset.

**Rollups are exact except after an in-ClickHouse write failure, or when two writers meet at one unit index.** `flows_1m`, `flows_5m` and `flows_1h` count a stored record once, with
two exceptions that Sanzu cannot prevent. Their causes are related, not the same: ClickHouse writes the raw rows and then pushes them to the tables its materialized views fill (the three rollups and the two distinct-address sketches), and these steps are not one atomic commit ([ClickHouse issue 104661](https://github.com/ClickHouse/ClickHouse/issues/104661)); and every one of those tables deduplicates for itself.

1. **A push fails after the raw commit** (a ClickHouse crash between the two, or a failure inside one rollup's view): the rollups are **short**. One failing push aborts all three rollup pushes of that INSERT.
2. **Two writers race for the same unit index of a cell with different rows**, for example while a partition changes its owner ([How it works](#how-it-works), item 6; any two writers working in one partition and day at once can meet there, not only two that start at the same offset). Raw keeps one writer's rows. Each of the **five** tables that a view fills deduplicates for itself, so each can take either writer's rows, and they can **disagree with each other**, not only be off together. The rollups can be **short or over** raw, and all three can also be over by the same amount and agree with each other. A sketch counts an address once: **short** there means it lacks addresses that raw's rows have, **over** means it holds addresses only the other writer's rows had (rows that raw did not keep); a block pushed twice changes nothing in it. **No push has to fail for this.** Shown in the simulator and on a real ClickHouse 26.8.55.16 server (2026-12-16): two INSERTs with one token and different rows (21 and 16 rows), the second sent 0 to 30 ms after the first, 400 pairs, no INSERT made to fail. In 23 of the 400 pairs a rollup differed from raw: both rollups short in 13, only one of the two short in 9 (so the rollups disagreed with each other), and one over (measured). The overlap was forced on purpose, on one server with one CPU and a loaded host: **these numbers are not a rate for production.** It needs two INSERTs that meet within some tens of milliseconds at a hand-over; how often that happens under load is not measured yet.
   **A retry no longer causes it:** before the sink sends a failed INSERT again, it asks raw whose rows hold the unit, and does not send it if they are another writer's ([How it works](#how-it-works), item 4). What remains is an attempt that is already on its way (or a first one, sent on a lookup from just before) when the other writer's INSERT commits, and a retry sent while that writer's part is on no replica that answers. `other_insert` counts these.

What is true for both: the rollup heal does not see case 2, because `mv_ok` is satisfied by any logged query with that token. The sink counts the cases it can see
(`sanzu_sink_rollups_unverified_total`, `sanzu_sink_claims_lost_total`), not all of them. For case 2 it has its own check, `other_insert`: the sink compares, for every INSERT of its own that returned OK or was given up because another writer's rows hold its unit, and for every claim, who created raw's part and who created each rollup's part, and counts a difference (`sanzu_sink_rollups_unverified_total`, reason `other_insert`, with the table and the hours). One case can be counted twice, once by each process. It stays silent only if both processes are gone before they look. `SanzuRollupMismatch` shows it about 30 minutes after the hour has closed, if the sums (flows, bytes, packets) of a rollup or the number of distinct addresses of a sketch differ from raw's (the sketch form is `kind="distinct"`; it can show a shortfall, not a double). **A rebuild of those hours from raw fixes the three rollups, after the provenance audit shows raw is clean** (a rebuild copies raw into the rollups, so it is right only when raw is); the sketches have [their own rebuild](rollups.md#rebuild-a-distinct-address-sketch-from-raw) (run in a single-server test, not on a replicated cluster). The triage is in [the runbook](operations-runbook.md#sanzurollupmismatch) and [rollups](rollups.md).

**A stop during an INSERT of unknown outcome is healed or counted.** A graceful stop (a rolling update) lets a sent INSERT finish: Connect's
`shutdown_timeout` is 45 s (an INSERT times out at 30 s and its identical retry follows), the output waits another `shutdown_grace` (15 s) for
INSERTs still being retried, and the container's stop grace period is 60 s (compose `stop_grace_period`, Helm `terminationGracePeriodSeconds`).
If the process is killed anyway (SIGKILL, or the grace ends) the raw part may have committed while its rollup pushes died with the query. The next owner
then finds the rows stored that it did not send. If the part is younger than `identical_retry_timeout` (10 min) it first checks whether the creating INSERT's rollup parts are in `system.part_log` (same query id in each of `flows_1m_local`, `flows_5m_local`, `flows_1h_local`, option `rollup_tables`; the two sketches (`flows_distinct_5m_local`, `flows_distinct_1h_local`) are required too, and the parts may come from any INSERT with the same token, not only the creating query id): then the pushes happened, nothing was short and nothing happens (`result="mv_ok"`, not counted; a log that has not flushed is asked again after 8 s and a missing entry is never taken as OK). Otherwise it reads the creating INSERT back
from ClickHouse (token from `system.query_log`, row count from `system.part_log`, following merges), reads the rows of that INSERT (the rows with the original part's `_block_number`, which survives merges since migration 0205), requires them to be
the INSERT's row count and rows it holds, and re-sends the identical INSERT: raw drops it, healthy rollups drop it, the starved rollup receives it
(`sanzu_sink_rollup_heals_total{result="healed"}`). A part of an older generation (before a raise) is never re-sent, because after a raise its records may be gone from one table and not another: when it is younger than `identical_retry_timeout` (10 min) and its materialized-view pushes are not logged as OK, it is counted (result `old_generation`, and `sanzu_sink_rollups_unverified_total` rises by one), so its rollups may be short; incomplete logs count as `no_log` instead, and parts whose pushes are logged OK are skipped. Following merges and mutations, a part with no creating event in the logs is skipped only when Keeper proves it older than
`identical_retry_timeout`: every deduplicated INSERT commits a deduplication record (the part's name, the commit time) in the same Keeper
transaction as its part, which a ClickHouse crash cannot lose; the part is old when those records reach back 12 minutes and none from the
last 12 minutes names a part sharing one of its block numbers. A part of unknown age is counted (`no_log`), never taken as old. When it cannot recover the INSERT exactly (no log entry, a token that is not the sink's,
the part was merged before migration 0205, rows that do not match, including a block number used twice, as after a re-created table) it only counts it (`sanzu_sink_rollups_unverified_total`, `sanzu_sink_rollup_heals_total{result}` with the reason, and a WARN). It never sends a
subset under the original token and never a fresh token for stored rows. Needs `system.part_log` and `system.query_log` enabled (ClickHouse
defaults; the chart and compose keep them), their columns granted to `sanzu_ingest`, `deduplicate_blocks_in_dependent_materialized_views = 1` (sent with every INSERT) and
`replicated_deduplication_window_seconds` of at least twice `identical_retry_timeout` (start-up checks). **Residual, rollups short:** (i) no process that took over asks for the claim within 10 min after a hard stop during an unknown INSERT (Connect is down, or another cause delays the hand-over): a part the new process first sees older than `identical_retry_timeout`, or a part with no log entry that Keeper shows older, is neither healed nor counted;
(ii) the heal cannot prove the row set (counted, see the metrics);
(iii) Keeper's deduplication records hide a young INSERT while looking complete: only when count eviction (`replicated_deduplication_window` = 250,000) reaches into the last 12
minutes, i.e. more than about 347 INSERTs/s per shard (the [span guard](#how-it-works) counts instead of re-sending well before that, from about 260/s), and a heal reads between two batches of a cleanup. (A part's age is judged as of when the sink first saw it, however late the heal's query runs, and legacy `/blocks` records no longer vouch for the records' reach: only `deduplication_hashes` does.) The rollup reconciliation reports all of them, and a rebuild from raw fixes them after the provenance audit shows raw is clean.
(iv) the DLQ replay (the sink's `rows` mode) does not heal and does not count: if a replay is killed, or its INSERT fails, after ClickHouse stored the row in raw and before the rollups got it, the next replay finds the row stored and goes on, so the rollups stay short by that row and no sink counter shows it. `SanzuRollupMismatch` shows it for `flows_1m`, `flows_5m` and `flows_1h`, but only for hours it still looks at: the last 3 closed hours, then each hour again up to 48 to 49 hours after it ended. `flows-dlq` keeps its records 168 hours, so a replay that reaches hours older than that has **no alert**. After every replay of old records run `clickhouse/verify_rollups.sh` over the hours it touched (whole ended hours, not older than 6 days; for older hours compare by hand, or rebuild them from raw while raw still holds them, 15 days); it finds the hour; the fix is a rebuild of that hour from raw (from reading the code, where the heal returns at once unless the mode is `claims`; not reproduced in a test).
**Counted without a shortfall:** for about 12 minutes after a ClickHouse replica crash (`identical_retry_timeout` + 2 min; the alert then
stays up to 30 minutes), a heal that meets parts committed shortly before the crash, whose log rows the crash lost, cannot prove their
pushes and counts them (`SanzuSinkUnverified`, `kind="rollups"`), even when the rollups are right. A count later than that is not explained
by the crash. Also counted: a heal whose Keeper query runs more than about `replicated_deduplication_window_seconds` -
`identical_retry_timeout` - 2 min after the sink first saw the part (8 minutes at the smallest window the sink accepts, twice
`identical_retry_timeout`; the heal's wait for every ClickHouse URL or a slow Keeper can take that long) can no longer prove any part old,
because the records it must see reach back further than the window keeps them: every part it meets with no log entry is then counted
(`no_log`), even when the rollups are right. It errs toward counting and cannot hide a short rollup. The reconciliation tells the two apart ([runbook](operations-runbook.md#rollup-heals-and-unverified-rollups-sanzu_sink_rollup_heals_total-sanzu_sink_rollups_unverified_total)).
Without the logs or grants the heal counts (`result="no_log"`) and never blocks ingestion (the [holds](#holds) and the start-up check of condition 5 are separate); a heal read that fails is retried and after 3 failures counted as `no_log`.

The sink checks that every INSERT left a part in each table of `rollup_tables` and in the two shipped sketches (`flows_distinct_5m_local`, `flows_distinct_1h_local`). In the target of a view of your own it compares the parts that exist with raw, but it does not report a missing one, because the view may filter rows; it says so once per process and table in the Connect log. If your view has no filter, name its target in `rollup_tables` to have missing parts reported too.

The fault evidence is in [benchmarks/insert-faults.md](benchmarks/insert-faults.md#exactly-once-mode), and the
guarantee above is limited to what that matrix covers. The runs described in this paragraph used the earlier first-offset tokens, which could
store rows twice ([the finding and its fix](benchmarks/insert-faults.md#exactly-once-mode)). Results with unit tokens:

> **What the cited runs show, fault by fault (2026-12-15; from the evidence audit of every cited run).** A fault counts as shown only where its run met live work of its own: unfinished or re-sent INSERTs, or thousands of `already_stored` rows (live traffic alone gives at most about 850). Not shown, or shown only in part:
>
> - **Leaving a group with work unfinished** (`rebalance-leave-graceful`, the leave half of `rebalance-leave-kill`): shown in no cited run. At the leave 149,452-150,000 of 150,000 records were stored (`final20`, `final22`), 98,154-100,000 of 100,000 in the first matrix (matrix A). "Rebalance" is backed by the join and the stall, not the leave. (`final19`, before the fix, found a duplicate in `rebalance-leave-graceful`, so two writers met there, at the join or the leave.) Not shown today: a final run with records left at the leave.
> - **`midnight-alt`**: no cited run proves it (matrix A: nothing replayed, 0 `already_stored`; `final22`: its 200 records are not shown replayed, 152 `already_stored` in all). Not shown today: a final run of `midnight-alt` that replays records.
> - **`replay-late`**: weak in matrix A and `final25` (all records stored at the freeze, no count of uncommitted rows).
> - **`zombie-late`**: matrix A had both Connects delayed; only `final22` shows two writers meeting (`claims_lost` 2, 25,352 `already_stored`), and there too both Connects were delayed. Not shown today: `zombie-late` with a fast second writer.
> - **`rebalance-stall`**: weak in matrix A and in the `68fe3db` two-shard run; hit in `final10`, `final12`, `final15`, `final20`, `final22` and the `1bb7366` rerun. **`stall`**: `final22` and `final23` missed, `final24` hit.
> - **`keeper-stall`, `keeper-stall-nodedup` and `mv-fail-*` in matrix A and B**: the failed INSERTs were mostly live traffic's, and the duplicate check looked at the test's own records only; `final22` covers `keeper-stall` (17 % unstored) and `mv-fail` (11 %, 50 %) with the test's own records.
> - **`sigterm-during-unknown-insert`, SIGKILL variant** (`final2`, `final16`): the replay is shown, the cut INSERT is not. `ch-kill` in `final17-full` did not hit.
> - **Kubernetes** ([k8s-chaos.md](benchmarks/k8s-chaos.md)): the counts were exact in every run; that the sink survived a Keeper loss in the middle of an INSERT is not shown.
>
> The verdicts rest on `already_stored`, not on the unstored share at the moment of the join. What the other cited faults showed (`connect-kill`, `lost-reply`, `retry-block`, `group-reset`, `replica-down-*`, the rebalance join and stall) met live work. Final runs now print a per-fault `hit:` line.
>
> Do not read the weak or missed rows as evidence of exactly-once for those cases.

Topology: the full matrix ran on one shard x two replicas, on the image with
the single-block INSERT. On two shards x two replicas (`make test-eo-2shard`), `retry-block`, `connect-kill`, `rebalance-stall` and `group-reset`
passed on that image (0 missing, 0 duplicates, rollups = raw; run on 68fe3db, rerun on 1bb7366), but its `rebalance-stall` was weak and the `1bb7366` rerun hit (see the note above for what the runs do not show);
`sigterm-during-unknown-insert` ran on two shards only before that change. The heal's age rule for parts with no log entry (Keeper's
deduplication records, d278311) ran under faults on one shard x two replicas, and on two shards x two replicas without a ClickHouse
crash (3b0a7da).

### Conditions

1. Every Connect replica runs the same pipeline version in exactly-once mode against the same schema (dead-letter decisions must agree).
   Scale Connect to 0 before any upgrade that changes the Connect image, the pipeline or the schema (unless its release notes say that Connect can roll, as from 0.2.0 to 0.2.1), and before a
   change of delivery mode in either direction, and before a change of the ClickHouse layout (the number of shards, and their weights if you edited the cluster definition by hand; the chart has no setting for weights): then also follow [Changing the shard layout](operations-runbook.md#changing-the-shard-layout) (Connect stays at 0 until the new layout has its tables and the generation is raised; lag is no condition). Old and new pods writing the same partitions during a rolling update can store
   rows twice.
2. Raw retention must outlast Kafka retention plus the longest consumer lag. The chart checks `retentionHours` + 24 h against the 15-day raw TTL
   (360 h). If a replayed row has already expired from raw, it is stored again and counted again in `flows_1h` (365 days). Rows with
   `time_received` = 0 land in 1970 and expire at once; replays of them always re-insert. With the generation design, a row older than max(raw's DELETE TTL - 48 h, 60 h) goes to the DLQ with the reason `expired: ...` (DLQ class `insert:`) in claims mode; rows mode, and a raw without a TTL, take every row, and an unreadable TTL rule gives a start-up warning and no limit. With the shipped TTL (0213: 360 h, 15 days) the limit is 312 h (13 days). Parts of such a day expire one by one and the holes would hold the cell for ever. **Keep raw for at least 108 hours (4.5 days)**: Kafka's 48 h retention + 12 h margin + 48 h. With a shorter TTL ingest can stall, and Connect warns at start-up (`INGEST CAN STALL: raw's DELETE TTL is too short`). Counted by `sanzu_sink_expired_rows_total`; `sanzu_sink_raw_ttl_seconds` and `sanzu_sink_row_age_limit_seconds` show what the sink read. A TTL changed with `ALTER TABLE ... MODIFY TTL` needs no restart of Connect: the limit follows with the next refresh of the topology, and a log line and the gauge show it.
3. A partition waits while the sink cannot read something it must see: a replica holding a committed part is down or does not answer, parts are
   still being fetched, or the sink's own INSERT cannot be confirmed ([Holds](#holds)). **This wait has no timeout** once the claim's INSERT has
   returned OK, or while Keeper lists a committed part of that day that no answering replica holds, or while the lookup is incomplete and Keeper has not vouched for it: the sink waits rather than risk a duplicate,
   and the partition stalls until the replica is back or dropped (dropping it loses the rows only it held, if Kafka had committed them). (for the generation design:) the same wait, with the blocked gauge set so that `SanzuSinkPartitionBlocked` fires, applies to a claim whose lookup is incomplete while Keeper has not vouched for it: the typical case is every replica of the claim's shard silent (a whole shard down), where an empty lookup does not mean nothing is stored. **Kafka retention (48 h) is now your deadline:** records Kafka deletes before
   they are read are lost. Act on [SanzuSinkPartitionBlocked](operations-runbook.md#sanzusinkpartitionblocked);
   `SanzuKafkaRetentionHeadroomLow` and `SanzuKafkaRetentionHeadroomCritical` are the second signal. With the generation design no claim
   goes on after a timeout. A DLQ replay row keeps its `time_received`: in claims mode a row older than the row-age limit (max(raw's DELETE TTL - 48 h, 60 h); 312 h with the shipped TTL) goes back to the DLQ with the reason `expired` and is counted, without a lookup, so it can be in the DLQ although raw already holds it; a younger one is stored normally under the current generation (a raise is not needed for rows that are not in raw); in rows mode every row is taken.
4. A partition that keeps failing transiently holds, with an alert, until the cause is fixed.
5. The heal and the holds need ClickHouse `system.part_log` and `system.query_log` enabled (the defaults), and `sanzu_ingest` must have its column-level grants on them
   (`users.xml`, or `chi.yaml` in the chart), including `error` on `system.part_log` and `event_time` on `system.query_log` (the chart and compose grant both; a custom user needs them). In
   exactly-once mode the sink refuses to start without those grants (it names the missing one), and without the column `sanzu_unit` and the projection `prov_units` (migration 0203 or 0215). Connect refuses to start if the deduplication window in seconds is below twice `identical_retry_timeout`.
   **The settings and the logs:**
   - The sink sends what exactly-once depends on with every INSERT, so the profile of its user does not have to set it: `deduplicate_insert=enable`, `deduplicate_blocks_in_dependent_materialized_views=1`, `distributed_foreground_insert=1`, `log_queries=1`, `log_query_settings=1`, `log_queries_min_type=QUERY_START`, `log_queries_min_query_duration_ms=0`, `log_queries_probability=1`, `async_insert=0`, `input_format_parallel_parsing=0`, `max_insert_block_size=1048576`, `max_insert_block_size_bytes=0`, `materialized_views_ignore_errors=0` (with 1, an INSERT whose push to a rollup failed returns OK and the rollup stays short). The settings are checked on the server that Connect talks to; on a server that receives forwarded INSERTs, its own profile must not lock or change them. What to do when Connect does not start: [runbook](operations-runbook.md#connect-does-not-start-settings-or-logs).
   - The profile must not forbid them (`readonly`, or a constraint at another value): Connect does not start, and the error names the setting. `log_queries_min_query_duration_ms` and `max_execution_time` must stay free altogether, because the sink's reads send other values. If a profile is changed while Connect runs, the INSERTs fail, and the start-up check sees it only at the next start.
   - `system.query_log` and `system.part_log` must exist on every server. If one is missing, Connect does not start; it waits 30 s first, because a fresh server creates them with its first flush, and tries again by itself. A log that exists but had nothing written to it for 10 minutes gives a WARN, and Connect runs.
   - `internal_replication=false` on a shard with two or more replicas gives a WARN at start that names the shards. Docker and the chart do not do this. Set it to `true`.
   `system.query_log` and `system.part_log` must flush at least every 30 s (`flush_interval_milliseconds` of 30000 or less; the Docker config, `sanzu.xml`, and the Helm chart, `chi.yaml`, both set 7500 ms explicitly on `query_log` and `part_log`; a deployment with its own ClickHouse config must set it to at most 30000): the sink treats an attempt with no log row as "not created" only once it ended more than 30 s ago, so a longer flush interval could let it read a created part as deduplicated.
6. Every materialized view on `flows_local` is part of the guarantee: new targets must be replicated tables with a
   `replicated_deduplication_window` of at least 250000 (the sink refuses to start below it), and a view must not fail on data raw accepts.
7. `replicated_deduplication_window` on `flows_local` and every table its materialized views write to stays at 250000 or more while Connect runs, and both settings
   (`replicated_deduplication_window` and `replicated_deduplication_window_seconds`) are equal on all six tables (`flows_local`, `flows_1m_local`, `flows_5m_local`,
   `flows_1h_local`, `flows_distinct_5m_local`, `flows_distinct_1h_local`), on every replica: migration 0216
   sets 250000 and 3600 explicitly, and the sink refuses to start below 250000 or unless all six tables hold equal values, naming the host and table that differ.
   **Never change these settings on one table without the others**, nor at all while Connect runs. The sink checks them only at
   start-up. Lowered at runtime (to 0 in the `keeper-stall-nodedup` fault), a first INSERT that commits after its retry was sent is stored
   next to it, and the sink cannot count it: 548 and 500 duplicate rows in two of three runs
   ([insert-faults](benchmarks/insert-faults.md#exactly-once-mode)).
   **How long the count window keeps a record.** The INSERT rate per shard is at most partitions x `claim_concurrency` / the shortest INSERT: 24 x 1 / 0.205 s,
   about 117/s measured on Docker. At 250000 records the window spans at least 32 minutes up to 130 INSERTs/s per shard and at least 16 minutes up to 260/s
   (an identical retry or a heal needs about 16: `identical_retry_timeout` 10 min + 1 min clock skew + 5 min for the rate's measurement), and the 1 h time
   window binds first below 69/s. Above that rate the sink's span guard (estimated from Keeper's record counters) counts instead of re-sending: an
   identical retry gives up (`sendGaveUp`: the claim's rows are looked up and its rollups counted unverified if they are found stored), and a heal
   counts result `window_short` (`sanzu_sink_rollups_unverified_total`). The same count applies to an INSERT that is so old when the heal can start (after a long Keeper outage) that its deduplication record may expire before the re-send ends. Rollups may be short. A repair can store rows twice only if, while a single attempt is running, a burst of other INSERTs on the same shard pushes the INSERT's record out of the count window (`replicated_deduplication_window`) (from the code, not tested). `SanzuSinkDedupWindowShort` fires at a span under
   32 minutes (critical under 16) and `sanzu_sink_dedup_window_span_seconds{shard,table}` shows it. To go higher, raise the window on all six tables to the same value
   ([runbook](operations-runbook.md#sanzusinkdedupwindowshort)), or lower the INSERT rate (larger claims). Cost: Keeper (one ensemble; every replica holds all shards) holds records = min(250000, INSERT/s per shard x 3600) x 6 tables x shards, about 500 B of RSS each
   (measured on 26.8; 211 B of node data), plus its base RSS (about 200 MiB idle) and its log caches (defaults up to 1 GiB + 500 MiB, not gated by its soft limit). At the lab rate of 4.8 INSERT/s per shard
   that is 17,280 per table and 103,680 per shard, about 52 MB per shard (1 / 2 / 4 shards: 52 / 104 / 207 MB). The full window, 1.5 M records and 750 MB per shard, is reached only above 69 INSERTs/s per shard sustained for
   an hour (2 shards 1.5 GB, 4 shards 3.0 GB). Keeper refuses requests at 0.9 x its container's memory limit: the INSERT fails, nothing is committed, nothing is stored twice, and partitions
   block (`SanzuSinkPartitionBlocked`) and lag until Keeper has room; there is no Keeper-memory alert today. The chart's 3Gi limit covers the baseline up to 4 shards and the one-shard worst case; 2 shards at the worst case need 4Gi and 4 shards 6Gi
   ([sizing and arithmetic](../deploy/helm/README.md#memory)). The Docker stack's Keeper (`mem_limit: 512m`, soft limit 460.8 MiB) holds the baseline (one shard 52 MB, the 2-shard compose 104 MB, on top of about 200 MiB of base RSS). Taking base RSS and no
   log cache, it reaches its soft limit at about 25 INSERT/s per shard on one shard and about 12.6 per shard on the 2-shard compose ((460.8 - 201) MiB / 500 B = 545,000 records over 6 tables x shards x 3600 s); the log caches (unmeasured at this size) lower that. Docker is a dev/test stack, not sized for the full window.
8. Never `ALTER` an insert materialized view (`MODIFY QUERY`, `MODIFY COMMENT`, `SQL SECURITY`, ...) while Connect runs. On ClickHouse 26.8, an MV's deduplication id includes the view's identity, which is its name after CREATE, ATTACH or a restart but its UUID after any ALTER on the MV in that server process (from the ClickHouse 26.8.55.16 source, `InsertDeduplication.cpp`). A block re-sent across the ALTER then counts twice in the rollups. Procedure: stop Connect (scale to 0), ALTER, then RENAME the view away and back (back to the name form), then start Connect. Sanzu's migrations do this, and `make test` rejects a migration that ALTERs an insert MV without the rename pair (`tests/migrations_mv_alter.sh`).
9. Do not remove raw rows of a day that Connect still writes or will replay, unless you follow
   [Deleting raw rows and replaying them](#deleting-raw-rows-and-replaying-them). This covers `ALTER TABLE ... DELETE`, `TRUNCATE`,
   `DROP PARTITION` and `DETACH PARTITION`.

### Deleting raw rows and replaying them


The realistic case: bad data reached a recent day, you delete that day's raw rows and replay them from Kafka (a backfill). The sink never reuses a unit
index it knows was used, so it does not depend on ClickHouse's deduplication records for this: every token and every row carries a **generation**, read from
`sanzu.sink_generation` on every lookup, which an operator raises after any manual change to raw or a rollup. The steps are in the [runbook](operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill): they start with the plan of `clickhouse/replay_offsets.sh`, made BEFORE anything is deleted, and end with the audit and `clickhouse/verify_rollups.sh`. Run live once with the scripts (Docker, one shard with two replicas, 24 partitions, sink 59b71d6): 150,000 of 150,000 rows on both replicas, 0 missing, 0 duplicates, rollups equal to raw. Not run on Kubernetes. If you forget the raise, the sink
usually holds (`unit_missing`) instead of storing anything; not always (see the residual "rows deleted without a raise" below). Do nothing to Keeper's records: the tables deduplicate each against their own records, so records cleared on
some and not others can leave the rollups double-counted or short.

A delete of single addresses ([schema.md](schema.md#deleting-raw-rows-gdpr-style)) normally removes only part of an INSERT's rows, so the unit
stays visible, so no unit goes missing (an INSERT whose rows all matched would remove its unit: raise the generation first, as above).

### Redpanda Connect version

Redpanda Connect v4.121.0's `kafka_franz` input could rebuild the tracker of a partition it had just lost, from a fetch it had already received,
and then commit an offset for that partition over the new owner's commit. In a fault run this left a committed offset stuck behind (permanent lag
on an idle partition). Sanzu 0.2.0 patched it; v4.124.0, which Sanzu builds from now, fixes it upstream, so the patch is gone. The regression test
stays (`enrichers/build/connect/kafkapatch/`). Residual, by the upstream source: a whole rebalance that completes between a poll returning and
the reader taking its epoch is not covered. The fix narrows the zombie window; it does not replace the unit index, since zombies remain (blocks
already in flight, a paused process, identical retries).

**Bento** v1.23.0's `kafka_franz` creates trackers the same way and has no revoked flag at all (source reading; not reproduced). It is not
patched: an open item for Bento users. The unit index protects raw against its zombies; its offset commits are not protected.

### Residuals

Besides the conditions above, exactly-once rests on these, and can fail when they do not hold:

- **Changing the layout: adding a shard, or changing shard weights** (new in 0.2.0; shown in the simulator, not on real servers). The rule covers the number of shards (`clickhouse.shardsCount`) and their weights; the chart has no setting for weights, so weights concern clusters whose definition was edited by hand. **This is only for MORE shards:** never lower the number, the rows of a removed shard are gone from all queries and nothing here moves them. Existing rows stay where they are; only new rows are spread. The procedure is in the runbook, once and in full: [Changing the shard layout](operations-runbook.md#changing-the-shard-layout) (Connect at 0, change the layout, raise the generation and check it, start Connect, then check the rollups of the hours around the stop). Lag is no condition: with Connect at 0 the producer goes on, so the stopped group always has lag. Rows that ClickHouse has stored but whose Kafka offsets were not committed at the stop are delivered again after the start. The sink finds them on the shard where they are and does not store them again (shown in the simulator, not on real servers); the same holds for a later re-read of old records. Also shown in the simulator (a shard added and weights changed, with lag and a raise): an INSERT cut off at the stop with complete rollups leaves raw and rollups exact; if its rollup push died, raw is exact and the rollups are short, counted only if Connect looks within a few minutes, so the check of the hours around the stop with `clickhouse/verify_rollups.sh` is required. 300 random cases kept raw exact. Not shown on real servers. Two layouts at the same time (a rolling restart across the change) store rows twice (in the test, the 20 rows that stayed on shard 1). Rows go to a shard by partition, offset and weights, and the tokens carry the number of shards, so writers with different layouts do not fence each other and rows can be stored twice. Adding or removing replicas needs none of this. `sanzu.provenance_check` compares within one shard, so it does not see a row that is once on each of two shards. A second check, `sanzu.provenance_cross_shard` (migration 0220), compares all shards and raises `SanzuProvenanceDuplicates` with `kind="cross_shard"` when a record is stored on more than one shard. A rolling restart across the change is not supported, and worse than the stop (by reading, not tested): the old process writes `s1of1` tokens and the new one `s1of2` for the same cell, so Keeper does not fence them against each other. The raise is needed because the tokens contain the number of shards, so INSERTs from before and after the change are not protected against each other.
- **Two writers whose INSERTs meet at the same unit index of a cell with different rows** (in flight at the same moment, or a first attempt sent on a lookup from just before the other one's commit, or a retry while the other writer's part is on no replica that answers) can leave any of the five tables that the views fill short or over, with or without a failed push, and `mv_ok` hides it from the heal (above). The sink's own `other_insert` check counts a difference it sees (`sanzu_sink_rollup_heals_total{result="other_insert"}`, which also adds 1 to `sanzu_sink_rollups_unverified_total`; nothing repairs it). It is still silent if both processes are gone before they look (about 30 s after the INSERT), or for an INSERT whose process never got an OK and whose part no claim meets again within `identical_retry_timeout`. One case can be counted twice, once by each process; the log line names the token. "Same rows" means the same partition, offset, time and exporter: enrichment columns can still differ between raw and a rollup if two processes enriched a record differently. (From the code, not tested live.)  `SanzuRollupMismatch` shows it once the hour has closed, if the sums or the number of distinct addresses differ, and the repair is a rebuild of those hours.
- **A process frozen longer than the deduplication window** between the lookup-age check (30 s) and the send of an INSERT: the record that would
  have stopped it has expired.
- **A process frozen for more than 15 minutes** between its age check and its send, after the generation was raised, can store a raw duplicate
  (`SanzuProvenanceDuplicates`).
- **A visible hold is not absolute for undocumented deletes.** What the sink can see is the units its lookup and `system.query_log` show. A delete
  it cannot see leaves a short or doubled rollup that only `SanzuRollupMismatch` reports: rows deleted from raw but not from the five view targets (any amount,
  whole units included), then a raise and a replay, are counted twice in the rollups (the documented procedure deletes from raw and all five view targets);
  the sink reads the INSERT history of every server of the cluster (an INSERT is logged where it was sent and where it was stored), so a unit is lost from the history only if no answering server logged it. The history can also be empty or short with no server lost: ClickHouse renames `system.query_log` to `query_log_0` when its definition changes (a new `clickhouse.queryLogTTLDays`, some ClickHouse upgrades), and the sink reads only `system.query_log`, so it reads an empty or short history. The sink then counts `sanzu_sink_window_reads_total{kind="units_short"}` and logs a WARN, at most once an hour per shard; nothing holds. If rows are deleted **without** raising the generation, the sink may not notice and can use their unit numbers again: raise the generation after every delete, as documented. The warning ends by itself once the new log is long enough, after 5 days at most for rows that Kafka still holds. Read in the ClickHouse source and the sink code, not tested. After such a change, or an upgrade of ClickHouse, check `SELECT count() FROM system.query_log` on every server before you delete raw rows; the chart refuses `clickhouse.queryLogTTLDays` below 5, the longest look-back (the history reaches back to the start of a day that is up to 60 hours old, minus 24 hours: 108 hours, computed from the row age limit and the look-back rule). Then a reused index can leave rollups short or, if raw still holds the unit's dedup record while the rollups do not, over; `SanzuRollupMismatch` flags both for `flows_1m`, `flows_5m` and `flows_1h`, the distinct sketches only a shortfall. **When that alert fires** (computed from the check schedule, not observed):
  drift present when an hour closes fires about 36-37 minutes after the hour ends for `flows_1m`, `flows_5m` and `flows_1h`, and about 31-32 minutes
  for the sketches; later drift in one of the last 3 closed hours within about 36 minutes; hours older than that are first looked at up to 15 hours
  later, and nothing is checked after 48-49 hours. A sketch cannot show a double.
- **Power loss or a host crash of a ClickHouse server** can lose rows that ClickHouse had stored and the sink had confirmed (2026-12-15). What fails: an acknowledged INSERT is in the operating system's memory of one ClickHouse server, not yet certainly on its disk (`fsync_after_insert`, `fsync_part_directory` and `min_compressed_bytes_to_fsync_after_fetch` are all 0 by default on 26.8.55.16, and Sanzu does not set them). The row is lost if that server loses power, or its host crashes, before the other replica has fetched the part and before the OS has written it out. A ClickHouse crash alone (the process killed) loses nothing: tested 30 times (SIGKILL, on 26.8.55.16; the power loss itself was simulated by damaging the part on disk after the kill, not a real power cut). The window until the second replica has a copy, from `system.part_log` of a one shard x two replica test stack under load and fault tests (1,717 parts per table): raw median 0.23 s, 95 % 0.74 s, 99 % within about 1.1 s; rollups and sketches median 0.33-0.41 s, 99 % 1.2-1.6 s. While the other replica is down it stays open, until the OS writes the part out. The window until the OS writes it out is about 30-35 s with the usual Linux defaults (`vm.dirty_expire_centisecs` 3000, `vm.dirty_writeback_centisecs` 500; read on the test host, not measured). The fetched copy is not synced either: if both replicas lose power at once, that 30-35 s window applies even after the fetch. A single-replica setup has it always. If the part's Kafka offsets were already committed, those rows are lost from raw. The rows at risk are not only those already acknowledged to Kafka: a block can be split over shards, and the sink confirms the rows of one shard, then writes the other shard's, and acknowledges the block at the end. If a power loss takes the only copy of confirmed rows in between, the block is still acknowledged and those rows are lost (from traced simulator runs). If the sink delivers them again, it may hold with `unit_missing` until an operator raises the generation (when `system.query_log` still shows the unit). What happens to rows delivered again after a power loss depends on what was lost (simulator only, never seen on a real server). (1) Only one server crashes and the other keeps its copies: nothing is lost and nothing is stored twice. (2) The power loss takes the only copy of rows the sink had confirmed: those rows are lost, as described above. (3) In addition all servers of the shard lost the INSERT log of those seconds, or the one that has it is silent: the block number can be used again. Rows that another process is still sending at that moment can then be stored twice in raw (`sanzu.provenance_check` sees it, `SanzuProvenanceDuplicates`), or counted twice in a rollup while raw stays exact (`clickhouse/verify_rollups.sh` sees it). In the one case traced in the simulator, the block number that was used again belonged to rows lost with the disk, and the other INSERT with the same rows was already on its way before the power loss. Condition for the doubled rows: all servers of one shard crash together and lose confirmed rows AND their INSERT log. What protects beforehand: raw parts synced to disk (an [option](#option-sync-raw-to-disk-before-an-insert-is-acknowledged) you set by hand; it does not sync the fetched copy), and servers of one shard on separate power supplies. A raise of the generation BEFORE Connect writes again also protects, but only if Connect was kept from starting; it normally is not: Connect starts by itself after a power cut (`restart: unless-stopped` on Docker, the kubelet on Kubernetes), so do not rely on it. In the normal case Connect is already running again: look at what happened with the steps of the [runbook](operations-runbook.md#after-a-crash-a-power-failure-a-restore-or-a-replica-rebuild) (missing rows, duplicates reported by the audit, rollups against raw). How it shows: a partition blocked with `unit_missing` if the INSERT's log entry survives, if the same Connect process is still running, or if later units of the same partition and day are stored; `SanzuRollupMismatch` for `flows_1m`, `flows_5m` and `flows_1h` if the rollups kept the rows (compare with `clickhouse/verify_rollups.sh` after a raise and rebuild those hours, the last step of the [operator procedure](#deleting-raw-rows-and-replaying-them)); otherwise nothing shows it except comparing raw with Kafka. A raise ends the hold; it does not bring the rows back. Kafka still has the rows for 48 h (the default), and the [procedure](operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill) gets them back with `clickhouse/replay_offsets.sh`; a replay from Kafka within its retention can bring them back, usually after a generation raise (the claim may hold with `unit_missing` until then; [runbook](operations-runbook.md#unit_missing-holds)). A rollup can also hold a row **twice**, not only miss it (found in the simulator, 1 of 100 runs of one seed, never seen on a real server). It needs three things together: the rollup lost a part and its deduplication record with the disk, a late INSERT of an old Connect arrives under the same token, and that INSERT carries other rows. Raw stays exact. `clickhouse/verify_rollups.sh` shows it, and the rebuild repairs it.
- **Keeper lost its data (or was restored from an old snapshot) while Connect runs:** until the generation is raised, a heal can send an INSERT again that no table remembers, so raw and the rollups hold the rows twice; only the provenance check shows it (shown in the simulator, not on real servers; [what to do](operations-runbook.md#sanzuclickhousereplicareadonly)).
- **Rows deleted from raw, or a partition dropped, without `clickhouse/raise_generation.sh` afterwards** (2026-12-15). Never do that; the [procedure](operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill) plans the replay offsets, deletes, raises, replays and verifies. If it happened, Kafka still has the rows for 48 h (the default), and the same procedure gets them back. The usual result is the `unit_missing` hold described above, but not always: if the deleted rows came from an INSERT that failed after raw had stored them, and Connect died before it could confirm them, the log shows only a failed INSERT. The sink then does not hold but uses the unit number again. Raw stays right; a rollup can be too high or too low for those rows. If it happened: run `clickhouse/verify_rollups.sh` for those hours and rebuild what differs ([rollups.md](rollups.md#rebuild-a-rollup-from-raw)); `SanzuRollupMismatch` also shows it after the hour has closed. Follow-up, not in 0.2.0: proof from `system.part_log`. Evidence so far: found in the simulator (how often is not known today), and the log entries were seen on a real 2-shard server; not reproduced end to end.
- **A collector clock ahead of the true time**: the sink reads the INSERT history back to 24 h before the start of each day, so units of a day sent up to 24 h before that day began are found. A collector clock more than 24 h ahead is unsupported: after a raw partition drop without a raise, rows sent that early could be stored again with their rollups short (`SanzuRollupMismatch` only). The sink counts rows whose `time_received` is more than 24 h ahead of its own clock in `sanzu_sink_future_rows_total` and logs a rate-limited WARN with the partition, offset, `time_received` and how far ahead.
- **A replica rebuilt from an empty disk** (the first part below shown in the simulator, not on a real server) shows the old generation until it has fetched the row of `sanzu.sink_generation`. If every other replica is silent at that moment, a freshly started Connect could insert under the old generation, and a row of an INSERT in flight could be stored twice (reasoned, not tested). A second case: a day that was dropped or deleted, whose generation was raised, and that is **not yet replayed**, can then be written under the old generation, because no stored part of that day is left that would make the sink wait. Raw is right after a dropped partition; a rollup can come out short if it still holds the old token's deduplication record (reasoned, not shown). That the sink does not wait was shown in a simulator test (1 shard, 2 replicas); nothing of this was run on a real server. The conditions are the same: the rebuilt server has not fetched the row yet, every other server of every shard is silent, and Connect was freshly started. The guard: `clickhouse/raise_generation.sh --check` must pass before Connect starts. After a crash, a power failure, a restore or such a rebuild, run `clickhouse/raise_generation.sh --check` (before starting Connect after a rebuild) and compare the generation with the one the last raise printed ([runbook](operations-runbook.md#after-a-crash-a-power-failure-a-restore-or-a-replica-rebuild)).
- **A slow server of another shard delays this shard** (from the code, not tested live): the lookup of every claim asks all shards, because a row may lie on another shard than its own after a change of the shard count or weights. A server of another shard that answers slowly therefore delays every claim whose lookup waits for it, not only the first claims after a start. After a start, a server that reads its `system.query_log` very slowly can also delay the first claims of this shard (hold reason `unit_history`).
- **When every server of one shard is down, the sink stores nothing on the other shards either**, until a server of that shard is back or it is dropped by [the runbook's procedure](operations-runbook.md#a-clickhouse-server-is-lost-for-good); the same holds for a dead shard with weight 0, and you take such a shard out of the cluster configuration only when it is empty (from the code, not tested live; the shard-down fault will test it). Reason: after a change of the shard count or the weights a row can lie on another shard than its own, so "not stored yet" is only known when every shard has answered. Nothing is lost: the records wait in Kafka, so Kafka's retention has to outlast the outage (48 h is the default: `kafka.topics.flowsRaw.retentionHours` in the Helm chart, `retention.ms` of `flows-raw` in `deploy/docker/kafka.yaml`; do not rely on 48 h after you changed it). `SanzuSinkPartitionBlocked` fires. **For you this means: from the moment the shard is down, Kafka's retention clock runs for all records, not only for those of that shard.** With one server of a shard down, storing goes on as long as Keeper lists no part that only the silent server holds.
- **A recreated topic** (offsets start from 0 again) or a row inserted by hand: another row already holds the partition and offset of a row of the claim. The claim waits 10 s (the settle) and looks again before it inserts its own row; the wait shows as `visibility` on the gauge. It also needs two looks at which no replica still has a raw part of that day to fetch, so on a shard that is always fetching it can take longer. A claim that has to start over (an INSERT that failed, a long wait before the send) settles again. Nothing is stored twice and nothing is lost. If the other row has the same second and an exporter of the same claim too, the sink cannot tell the two apart and takes the claim's row for stored.

### Option: sync raw to disk before an INSERT is acknowledged

The default stays: Sanzu does not sync raw, and a power cut or a host crash can lose rows that ClickHouse had acknowledged (see the power-loss limit above). You can close most of this gap for raw flows by syncing `flows_local`. **Its cost was not measured: try it under your own load first.** Each INSERT waits for about 15 file syncs and 3 directory syncs that it does not do by default (read from ClickHouse's source, not measured). Watch the consumer lag and the INSERT times: INSERTs must stay well under the sink's `insert_timeout` of 30 s.

**What it closes** (from ClickHouse's source). ClickHouse writes the new raw part to disk, with its directory, before it commits the INSERT. An acknowledged raw row is then on the disk of the server that took the INSERT, and is there again when that server comes back.

**What it leaves.**
- The five rollup tables (`flows_1m`, `flows_5m`, `flows_1h`, `flows_distinct_5m`, `flows_distinct_1h`) are not synced and can miss rows that raw has. After a power cut or a host crash, run `clickhouse/verify_rollups.sh` for the hours around it, once they have ended, and rebuild the hours that differ.
- The copy that the other server fetches is not synced. If the disk of the server that took the INSERT is lost as well, the rows can be lost.
- It is only as good as the disk: a drive or a virtual disk that reports a sync before the data is safe gives no protection.

**How to set it.** There is no switch for it in the Helm chart or in Docker Compose. Set it by hand on **every** ClickHouse server: the setting is not replicated. It is stored with the table, so it survives a restart. After you add or rebuild a server, and after an upgrade, read it back there and set it again if it is missing. Tested: the `ALTER` on every server of the Docker stack, and on, read back and off in a throwaway container. Not tested: the shell loops exactly as written, an upgrade with the setting on, a real power cut.

Docker, from the repository's root (leave out `--env-file .env` if you have no `.env`; with two shards also `clickhouse-03` and `clickhouse-04`); for Kubernetes see the [chart README](../deploy/helm/README.md#syncing-raw-to-disk):

```sh
for s in clickhouse-01 clickhouse-02; do
  docker compose --env-file .env -f deploy/docker/compose.yaml exec -T $s clickhouse-client --user default -q \
    "ALTER TABLE sanzu.flows_local MODIFY SETTING fsync_after_insert = 1, fsync_part_directory = 1"
done
```

Read it back on every server (same loop, this query; both columns must be 1):

```sql
SELECT hostName(), extract(engine_full, 'fsync_after_insert = ([0-9]+)'), extract(engine_full, 'fsync_part_directory = ([0-9]+)')
FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local'
```

An empty column means that the server's default, 0, applies. To switch it off, run the same `ALTER` with both values 0.

### Out of scope

UDP loss before the collector; goflow2 producing a record twice (two offsets); duplicates upstream of Kafka; manual INSERTs;
`ALTER ... DELETE` on raw (a later replay re-inserts the rows; see [schema](schema.md#deleting-raw-rows-gdpr-style)); the rollup rebuild procedure
(it uses `deduplicate_insert='disable'`); Keeper data loss; parts lost before replication; and a second [DLQ replay](dlq-replay.md) of `decode`
records, which are re-produced with new offsets and so stored again.

## How it works

1. **Blocks.** The Kafka input cuts each partition into blocks of consecutive records (`blocks.count`, default 1000, or `blocks.period`,
   default 5 s) and the `sanzu_block` processor stamps each block with a per-partition sequence number. The output writes a partition's blocks
   strictly in order: block *n* starts only after block *n-1* resolved.
2. **Claims.** A block is cut into claims: the rows of one partition and one day (not necessarily consecutive), at most `sink.maxRows` (50,000). One claim is one INSERT is
   one part. (Records of different days interleaved in one partition, around midnight and with collector clock skew, make one claim per day and shard, not one per run of a day: a unit token names the claim's index in its cell, not a first offset, so the rows need not be consecutive. Read in `enrichers/sink/claims.go` (`cutClaims`); the burst of INSERTs the earlier sink made there is gone. Not measured since: no INSERT count for the current code.)
3. **Look up, then insert.** Before inserting, the sink asks ClickHouse which of the claim's (partition, offset) pairs are already stored, and
   which units its cell holds, through the `prov_units` projection (a bitmap of stored offsets per day, partition, 1024-offset bucket and
   `sanzu_unit`; [schema](schema.md)). It sends only the rest, with
   `insert_deduplication_token = <topic>:<partition>:d<YYYYMMDD>:g<gen>:u<n>:s<shard>of<S>` (`g<gen>` the generation, `s<shard>of<S>` the shard and the shard count), and writes `sanzu_unit = gen<<32 | n+1` (`UInt64`) in every row (item 6).
   Each claim is sent as **one INSERT parsed as one block**: the sink sets `input_format_parallel_parsing=0`, `max_insert_block_size=1048576`
   and `max_insert_block_size_bytes=0` on every INSERT itself. The reason: on ClickHouse 26.8 an HTTP INSERT body larger than 10 MiB
   (`min_chunk_bytes_for_parallel_parsing`) is parsed in chunks when `input_format_parallel_parsing=1` (the default) and each chunk gets its
   own deduplication id, so two writers' INSERTs with the same token but different rows could both be stored (identical re-sends were not affected).
   A settings profile or constraint that forbids changing these settings makes the INSERT fail with a config error, and Connect refuses to start
   on it; it does not silently weaken the guarantee.
4. **Retry identically.** After an error or an unknown outcome it sends the identical INSERT again (same rows, same token) until it is
   acknowledged, for at most `identicalRetryTimeout` (10 minutes, shorter than the deduplication window). A retry after a failed rollup push
   heals the rollups, because the raw part is recognised and the views push again. Before every retry (never before the first send) one small
   query asks whose rows raw holds under the unit. If a committed part has other rows, the INSERT is not sent again: raw would drop it, but a
   rollup could take it. The sink looks up again, heals the stored rows' rollups and sends the rest under the next unit. No answer: it waits and
   asks again, within the same 10 minutes. Some replicas silent and the unit not on the others: it sends, because the unseen part is
   nearly always its own and only the retry fills its rollups. Raw is exact in every case, because the token decides there.
5. **Verify.** After every INSERT the next lookup shows what is stored. A row leaves the work list when it is visible in a committed part or
   was dead-lettered by this writer, or in the counted cases under [Holds](#holds).
6. **The unit index is the fence.** A *cell* is one Kafka partition, one day and one shard. The *generation* `G` is the highest `gen` any answering replica
   reports from `sanzu.sink_generation` (no row: 0). Every claim INSERT of a cell carries an index `n`: the committed units of generation `G` must be exactly
   1..N, and the claim is sent at `n = N`. A hole holds the claim; the sink never takes the smallest unused index and never steps past an index. A writer whose view is out of date (a zombie after a rebalance, a hole in its Kafka stream, an identical retry, a lagging
   replica) lands on an index that is already used, so Keeper drops its INSERT and its next lookup shows what the winner stored. Before sending, the sink also
   needs every replica of the shard to have answered, or Keeper to vouch for the lookup (no timeout), and that the cell's highest known index is not above N: it takes
   the larger of the OKs this process got in the cell and one more than the highest index of `G` that `system.query_log` shows as a finished INSERT on the shard; if N is
   below it a unit is missing and the claim holds (`unit_missing`). Nothing is sent before the generation's `usable_from`. Rows of older generations count as stored and their
   units are ignored. After an OK at `n` the sink waits for N > n and sends what is left at the new N; if two OKs in a row store none of the claim's rows it asks
   whether the INSERT created a part (deduplicated: go on; created or unknown: hold), never "treated as stored". Because an index the sink knows was used is never reused, the fence
   does not depend on how long ClickHouse remembers a token: Keeper's records matter only for races and identical retries, where they are fresh. It replaces
   the pre-release first-offset tokens.
   DLQ replay is different: a row that brings its own token keeps it, with `:g<G>` added, and a lost claim holds instead of taking `:v<n>`. Rows mode without provenance also carries `:g<gen>`, read once at start-up.
7. **Hits are confirmed.** Whenever a lookup finds hits, a Detail query checks that each is in a committed part and that `time_received`
   matches. A hit held by another identity (a recreated topic, a manual INSERT with the same offset) is counted
   (`sanzu_sink_foreign_offsets_total`) and the row is inserted ([runbook](operations-runbook.md#sanzusinkforeignoffsets)). A unit is counted
   only on the same commit evidence: its part is on two replicas or listed in Keeper. An OK alone is not evidence, and neither is the part's age: an INSERT that loses Keeper in its commit leaves a part
   on one replica that stays while Keeper is away and is detached after Keeper is back. While such a part is older than 10 minutes, the claims of its cell wait (`visibility`) until Keeper
   lists it or it is gone; then rows that are not stored are sent again (shown in the simulator). Measured live on 2026-12-16: two Keeper outages of 12 minutes left 15 raw parts that Keeper never accepted. None was taken for stored, and every one of the 1,349,752 offsets committed during the runs was in raw. In 9 of the 15 the sink was seen waiting for the part to be resolved; in the other 6 it sent the rows again once the part was gone, and whether it had looked before is not known. The same fault cost the old sink 32 rows.
   Up to and including the pre-release state before this fix, age did count, and after a Keeper outage longer than 10 minutes acknowledged rows could be lost.
8. **Offsets are committed only after ClickHouse acknowledged** the block.

**What a complete lookup shows after a crash** (2026-12-15). A replica shows every part it still has from its first answer on, and a part whose only copy was lost from disk never comes back, so for parts, "every replica answered and the rows are not there" did not become "they are there later" in these tests. This does not cover an INSERT that another Connect is still retrying: in the simulator, after a power loss of all servers of a shard, rows can be stored twice in raw or counted twice in a rollup (see the power-loss limit under [Residuals](#residuals)). Measured on ClickHouse 26.8.55.16 with throwaway servers and a separate Keeper that stayed up: SIGKILL, then the part's directory removed or its files truncated, then a restart. This is **not a real power cut**, Keeper was never harmed, the parts were small and the table settings default apart from the window. SIGKILL alone, 30 times in the middle of an INSERT: the first answer equals the settled state, nothing late. Only copy lost, 4 runs: the rows never come back; Keeper drops the part from the replica's list at once, an empty part of the same name replaces it within about 0.5 s, and after 27-28 s that empty part and raw's dedup record of the part are gone, so a resend under the same token is deduplicated while the empty part exists and stored once after it. A merged part damaged with its sources still on disk: the sources are back before the first answer. Not run: a rollup part lost while raw survives, sources older than `old_parts_lifetime`, large parts.

### Holds

The sink waits, rather than guess, when it cannot tell what is stored. A held claim shows as
`sanzu_sink_partition_blocked_seconds{reason="visibility"}` and logs a WARN.

The hold reasons on the gauge are `generation`, `unit_missing`, `unit_history`, `identity`, `layout` and `visibility`.

- **`visibility`**, an evidence gap: a replica does not answer, parts are still being fetched, a unit's part cannot be judged, Keeper lists a
  committed part that no answering replica holds, or a lookup hit or counted unit cannot yet be confirmed.
- **`generation`**: the claim waits, sending nothing, until the generation's `usable_from`, or while a generation it has seen is not yet visible on the replicas
  it reads.
- **`unit_missing`**: a unit the sink wrote is not visible in raw (deleted, or a replica lost it). Shown after 30 s and only once Keeper vouches
  for the lookup; `visibility` before that. No timeout; raise the generation as the [runbook](operations-runbook.md#unit_missing-holds) says.
- **`unit_history`**: the sink must first read from `system.query_log` which units earlier INSERTs used. After a start this takes moments, longer on a day with very many INSERTs; if it lasts, the read keeps failing (the log line names the error: `system.query_log` off, not readable by `sanzu_ingest`, or ClickHouse overloaded), or it succeeds but has taken over 5 minutes (the WARN that it takes long says how much is left, `still_to_read`).
- **`identity`**: ClickHouse stored a part for this block, but its rows cannot be found under their `kafka_partition`, `kafka_offset` and `time_received`, so the sink stopped inserting it: every further INSERT would add a copy, and those already sent may have. No timeout. Check that the records carry these three fields unchanged into `sanzu.flows` (a changed mapping or view).
- **`layout`**: Connect saw another shard layout in `system.clusters` in two reads in a row. It sends nothing new, is not ready, and logs an ERROR with the steps for a layout change every 5 minutes. INSERTs already under way finish. Up to about 70 s can pass between the change and the hold (from the code, not tested live). When the old layout is back, the hold ends by itself after two reads at least 10 s apart, if no INSERT was sent under another layout meanwhile. If the check fails, it is repeated after the topology refresh interval (at least 1 minute), so after the cause is gone the hold can last about a minute longer. If one was, or the log cannot be read, the hold stays and the ERROR says why. **Connect does not start** when the newest INSERTs of the current generation were sent for another number of shards, or other shard weights, than the cluster has now. The error begins with `sink: Connect does not start: the cluster has ...` and names the steps. **A raise makes it start.** Lag is no condition (rows stored and not committed are found on whatever shard they are). Connect keeps trying, so an error that came from a cluster definition that was wrong for a moment ends by itself. If the INSERT log or the generation cannot be read, or the newest INSERTs had another layout but a replica does not answer, Connect starts and logs a WARN ("the shard layout of earlier INSERTs is not known ... and Connect starts. The comparison is not repeated while it runs."): the check cannot protect you then. Connect refuses only when every ClickHouse replica answered. The check looks back 96 h at most, and not past the last raise. The DLQ replay is not checked (from the code, not tested live). **Limits of the check:** it is a second net, not the protection: it does not see INSERTs of about the last 7.5 s, it refuses nothing while any replica is silent, and at very high INSERT rates it can run out of its 10 s and end as a WARN (estimated, not measured). **What stays open:** If a Connect process with the old shard layout and one with the new layout run at the same time, rows can be stored twice, because their INSERTs carry different deduplication tokens. Connect refuses to start only if it finds INSERTs of the other layout in the log of the current generation, so a new process that starts before the old one's first INSERT of that generation is in the log is not stopped: scale Connect to 0 before you change the layout. (Shown in a test with the simulator's ClickHouse, not on a cluster.)
- A hole in units 1..N holds with `unit_missing` too (the sink's `missing()` path is the same), and so does the stall from a raw TTL below the minimum (the start-up warning also names `unit_missing`); the fix is to raise the generation, and to fix the TTL.
- **An unknown insert outcome**: an INSERT returned OK, its rows do not show up, and `system.part_log` cannot say whether it created a part or
  was deduplicated. No timeout.

Every hold has no timeout; `visibility_timeout` only decides when the ERROR below is logged (60 minutes by default); the hold continues after it.

A waiting claim logs the WARN `claim is waiting` from about 30 s, then every 5 minutes. At `visibility_timeout`, a claim that waits for a replica or a part also logs one ERROR (`claim holding past the visibility timeout`). Both name the silent replicas and the parts
it waits for, when known. A replica removed with `SYSTEM DROP REPLICA` stops counting once every replica Keeper still knows has answered.
The [runbook](operations-runbook.md#sanzusinkpartitionblocked) says what
to do.

A claim that takes a unit index is never ended as stored on a guess. The sink treats rows as stored without seeing them only when the server logs say its INSERT created
a part and the rows still do not appear in their cell (rows whose own `kafka_partition`, `kafka_offset` or `time_received` differ from the
claim's); that is logged as an ERROR and counted.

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

**After a Connect restart** the first claim per (day, shard) reads that day's `system.query_log` in slices (hold reason `unit_history`). The first read after a start goes back to the start of the day minus 24 h, or to the time from which the current generation may be used (`usable_from`) minus 1 minute, whichever is later. **Measured** with a synthetic log (48 h, 40.4 million rows, 117 INSERTs per second in total) on one server with a 4 GB memory limit on a heavily loaded host (load 48 to 53 on 16 CPUs): 1 shard 12.5 s; 2 shards at the same time 15 to 16 s; 4 shards 22 to 32 s; the longest single query took 3.2 s. **Scaled, not measured:** if each shard has 117 INSERTs per second and one server logs them all, 2 shards about 32 s and 4 shards 90 to 130 s. **On real stacks** the hold after a Connect restart lasted 1.0 s at most (1 and 2 shards), but with logs of only a few thousand rows; no real log of the size above was measured. The hold gauge restarts after each slice only while the slices of one read have taken less than 5 minutes in all; after that it counts on, also when every slice succeeds, until the read is finished. So `SanzuSinkPartitionBlocked` (reason `unit_history`) gives its warning about 8 minutes after such a read starts and goes critical about 21 minutes after: 5 minutes plus the rule's threshold (120 s warning, 900 s critical) plus its `for: 1m` (computed from the code and the rule in `prometheus/rules/sanzu-alerts.yaml`, not measured). Once per read the Connect log has a WARN, "sink: reading the INSERT history (system.query_log) takes long; the claims of the shard wait for it", with `reading_for`, `still_to_read` and `slice`. The same holds when a server that was silent answers again and the sink reads what it missed (up to 48 h back); such reads had no gauge before. If the claim is already held for another reason, that reason and its time stay. Only the partition whose claim does the reading shows the gauge; the other partitions of the shard wait for the same read without one. A failing slice does not restart it, so a real fault still alerts.

ClickHouse sees one lookup per claim (about 6-7 ms of CPU each) and an INSERT per claim, at most
active partitions / `blocks.period` INSERTs per second. The extra storage for the lookup projection is about 0.007 bytes per row (that figure and
the 6-7 ms were measured with its predecessor `prov_bm`, which had no `sanzu_unit` key).
Rows per INSERT before and after unit tokens (`make bench-loadtest LOADTEST_RATE=8000 LOADTEST_DURATION=180`, Docker, one shard): about 1,630 before (7,786 rows/s at 4.78 INSERTs/s, quiet host) and about 2,110 after (7,855 rows/s at 3.72 INSERTs/s, PASS), with no duplicate, unverified block or error in either run. Fewer, larger INSERTs: a claim waits for its lookup, so more rows gather behind it.
On a 17,000-unit cell (a normal lab day) the lookup's p50 is 245 ms against 178 ms on an empty cell (host loaded). A lookup at the top of a synthetic end-of-day cell (17,000 units) reads 0.69 MB in 104-181 ms, using the `prov_units` projection for
both of its halves (an earlier build of the query read 22.1 MB in 163-277 ms), and costs the sink 2.9 MB and 49,000 allocations (earlier: 17 MB,
109,000). Reading Keeper's list of parts adds about 35-70 ms with both replicas up and 110-130 ms with one down; it happens on hold
decisions, and on every lookup of a shard while one of its replicas is silent.
Measured against at-least-once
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
| `sanzu_sink_partition_blocked_seconds{partition,reason}` | a partition is waiting: `predecessor`, `visibility`, `generation`, `unit_missing`, `unit_history`, `identity`, `layout`, `transient`, `config` |
| `sanzu_sink_rollups_unverified_total` | a rollup could not be verified (critical) |
| `sanzu_sink_future_rows_total` | rows whose `time_received` is more than 24 h ahead of the sink's clock (a collector clock ahead; unsupported beyond 24 h) |
| `sanzu_sink_expired_rows_total`, `sanzu_sink_raw_ttl_seconds`, `sanzu_sink_row_age_limit_seconds` | rows sent to the DLQ as `expired`; the raw DELETE TTL the sink read; the row-age limit it applies |
| `sanzu_sink_window_reads_total{kind}` | the sink's reads of the INSERT log and Keeper's counters: `units`, `units_partial` (a replica's INSERT log could not be read), `stats`, `edges`, `units_short` (a server's `system.query_log` does not reach back as far as the sink needs, and the INSERTs of a cell are in no server's log; counted with a WARN, at most once an hour per shard; nothing holds), `layout_unread` (a start at which the shard layout of earlier INSERTs could not be compared with the cluster's; Connect started with a WARN; counted once per start attempt; no alert) (kinds from the sink build) |
| `sanzu_sink_rollup_heals_total{result}` | stored parts whose rollup parts were all logged (`mv_ok`, nothing short), or whose rollups were re-sent (`healed`) or could not be recovered exactly (`no_log`, `foreign_token`, `not_in_claim`, `merged`, `rowset_mismatch`, `insert_failed`, `old_generation`, `window_short`, `other_insert`: also counted in `rollups_unverified`) |
| `sanzu_sink_rollups_unchecked_total` | the server logs could not tell whether the rollups hold the same rows as raw: not known, not wrong. A server that is down for more than 10 minutes raises it for the INSERTs on its shard. The name is final; it has no label, and the reason is in the WARN. A token also counts as unchecked when a server of the shard restarted in the period, or when its `query_log` or `part_log` does not reach back far enough and only the logs of the other INSERT could have told. It does not rise only after those 10 minutes: the heal counts at once when a claim finds rows stored by another process and the logs cannot exclude another INSERT's rows, for example while a replica is silent or within about 1 h 20 min after a ClickHouse restart (2 x `identical_retry_timeout` + 1 h). |
| `sanzu_sink_claims_lost_total`, `sanzu_sink_foreign_offsets_total` | races lost to another writer, offsets held by another identity |
| `sanzu_sink_dedup_window_span_seconds{shard,table}` | how long the count window keeps a record at the INSERT rate measured from Keeper's counters (a fresh or quiet table reports the 1 h cap); `SanzuSinkDedupWindowShort` fires under 32 min (critical under 16; thresholds assume `identical_retry_timeout` 10m) |
| `sanzu_sink_errors_total{class}` | `config` errors alert at once |
| `sanzu_sink_lookup_seconds`, `sanzu_sink_insert_seconds`, `sanzu_sink_insert_rows`, `sanzu_sink_detail_lookups_total` | lookup and INSERT cost |
| `sanzu_block_in_flight_rows`, `sanzu_block_budget_wait_seconds` | the memory budget |
| `sanzu_provenance_duplicate_rows`, `sanzu_provenance_check_age_seconds` | the scheduled check for duplicate (partition, offset) pairs in raw ([migration 0204](schema.md)) |
| `sanzu_provenance_cross_shard_copies` | the same record stored on more than one shard (migration 0220), one number for the cluster; replicas of other shards export no series |

Alerts: SanzuSinkPartitionBlocked, SanzuSinkUnverified, SanzuSinkRollupsUnchecked, SanzuSinkConfigError, SanzuSinkForeignOffsets, SanzuSinkDedupWindowShort, SanzuProvenanceDuplicates,
SanzuProvenanceCheckStale, SanzuRollupMismatch.
Each has an entry in the [runbook](operations-runbook.md).

**Limit: counts in the last seconds before Connect ends are never read** (from the code and the rules, not tested live). Prometheus reads the counters every 15 s on Docker (`prometheus/prometheus.yaml`) and every 30 s with the chart's default (`monitoring.serviceMonitors.interval`), so what Connect counts just before it ends raises no alert. That holds for a kill and also for an orderly stop, because the sink checks its own last INSERTs while it stops (3 s at most). What remains is the WARN line with `verify_rollups` in Connect's log, and the comparison `rollup_reconcile` (`SanzuRollupMismatch`), which does not depend on Connect. So after every stop that was not planned, look for that WARN line in the log of the ended Connect, or run `clickhouse/verify_rollups.sh` for those hours. On Kubernetes the old pod's log goes with the pod unless it is collected (`kubectl logs --previous` helps only after a restart in the same pod). The same holds for [`SanzuSinkRollupsUnchecked`](operations-runbook.md#sanzusinkrollupsunchecked).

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

### What at-least-once mode gets

The sink changes (unit tokens, generations, holds) do not affect at-least-once mode: `pipeline-at-least-once.yaml` inserts through Connect's
`http_client` output, not the sink. It only gets the column `sanzu_unit` (0 in its rows) and the projection `prov_units` from the migrations,
and the [`kafka_franz` fix](#redpanda-connect-version) in the Sanzu Connect image.

### Upgrading a cluster that ran the pre-release exactly-once sink

These steps are for the upgrade to 0.2.0 or later from a version before 0.2.0; from 0.2.0 to 0.2.1 none is needed. Step 1 applies to every such upgrade, also from 0.1.1. Steps 2 to 5 are for a cluster that already ran a pre-release 0203 that built the projection
`prov_bm` (since replaced by `prov_units`). A fresh install needs none of them: 0203 creates the column and `prov_units`, 0215 does nothing, and 0216 sets the
windows. An upgrade from 0.1.1 needs no manual `MATERIALIZE` (0203 does it), but still does steps 1 and 2 (stop any DLQ replay, scale Connect to 0).

**Right after this upgrade, `sanzu_sink_rollups_unchecked_total` can rise once for INSERTs of the old version that are less than 10 minutes old: their query ids do not say which rows they carried, so the sink re-sends them where needed but cannot prove that the rollups are right; compare the hours that the WARN names.** If they match raw, nothing else is to be done; if the counter keeps rising, the upgrade is not the reason.

1. **Finish (or stop and complete) any [DLQ replay](dlq-replay.md) before you do anything else**, and delete its Job or container. Plain
   DLQ-replay rows (rows mode without provenance) now carry the generation in their token (`<token>:g<gen>`, the generation read once at start-up; Connect holds until
   `usable_from`). A replay whose INSERT by the old version had an unknown outcome gets a new token after the upgrade, so a row it stored could be stored again, and it has no Kafka
   position, so neither the provenance audit nor `SanzuProvenanceDuplicates` shows it and the rollups count it twice as well. Read in the code, not tested.
2. **Scale Connect to 0 before you upgrade**, and wait for the pods to be gone. The chart's Connect Deployment rolls, so old and new pods would
   overlap, and old first-offset tokens next to new unit tokens can store rows twice.
3. Upgrade, which applies migration 0215 (column `sanzu_unit` on `flows_local` and `flows`, projection `prov_units`, which replaces `prov_bm`) and
   0216 (both deduplication window settings, set explicitly and equal, 250000 and 3600, on `flows_local`, the three rollup locals and the two sketch locals; the sink refuses to start without it). A stack that ran the earlier 0216 (100000) keeps that value: run the six `ALTER ... MODIFY SETTING replicated_deduplication_window = 250000` of [the runbook](operations-runbook.md#sanzusinkdedupwindowshort).
4. At a quiet time, build the projection for existing parts:
   `ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}' MATERIALIZE PROJECTION prov_units`
   (a background mutation). Until it finishes, lookups that touch older parts are slower, still correct.
5. Start Connect (and start any DLQ replay again only now).

With Docker, stop the Connect container before you upgrade: a running pre-upgrade sink would keep writing first-offset tokens across the
migration.

With Helm, `helm upgrade` runs 0215 and 0216 in its pre-upgrade hook and then sets the replica count from your values again, so Connect can start before
step 4. Lookups then stay correct but can be slow (they read the columns of older parts) until the projection is built. The upgrade also adds the grants the sink needs: `error` on `system.part_log` and `event_time` on `system.query_log`. The chart and compose grant both; a custom user needs them. Connect refuses to start until ClickHouse has them, and names the grant.

