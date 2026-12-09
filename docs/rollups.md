# Rollup tables: `sanzu.flows_1m`, `flows_5m`, `flows_1h`

Pre-aggregated copies of `sanzu.flows` (PRD S5, S7, S8) for dashboards over longer time ranges. The DDL is in `clickhouse/migrations/0100_flows_1m.sql`, `0101_flows_5m.sql` and `0102_flows_1h.sql`; `tests/rollups.sh` checks them against a running stack.

## Tables

For each rollup `R` in `1m`, `5m`, `1h`:

| Object | Kind | Notes |
|---|---|---|
| `sanzu.flows_R_local` | `ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', (bytes, packets, flow_count))` | One per replica. Holds the data. |
| `sanzu.flows_R` | `Distributed(sanzu, sanzu, flows_R_local, rand())` | Queries read here. |
| `sanzu.flows_R_mv` | Materialized view `TO sanzu.flows_R_local`, `FROM sanzu.flows_local` | Aggregates each insert block. |

| Rollup | `time_received` bucket | Partition | TTL (`ttl_only_drop_parts = 1`) |
|---|---|---|---|
| `flows_1m` | `toStartOfMinute` | `toYYYYMMDD(time_received)` | 7 days |
| `flows_5m` | `toStartOfFiveMinute` | `toYYYYMMDD(time_received)` | 90 days |
| `flows_1h` | `toStartOfHour` | `toYYYYMM(time_received)` | 365 days |

`sanzu.flows` keeps raw rows for 15 days.

### How rows get there

Connect inserts into the Distributed table `sanzu.flows`. With `internal_replication`, each insert block goes to one replica's `flows_local`. The MVs live on every replica and fire on that local insert; they write the aggregated block into that replica's `flows_R_local`, and replication copies the rollup part to the other replica. Parts fetched by replication do not fire MVs, so nothing is counted twice.

**Exactly-once mode (unreleased, [delivery.md](delivery.md)).** The sink inserts into `flows_local` of the shard it computes, not into the Distributed table, and the MVs fire the same way. A block that ClickHouse deduplicates fires no MV, so a duplicate never reaches the rollups. **Raw is exact; the rollups are exact except after an in-ClickHouse MV write failure.** A failed MV push leaves the raw part committed and a rollup short; the sink re-sends the INSERT identically until it is acknowledged, which heals it (`sanzu_sink_rollups_unverified_total` counts the ones it could not). Combined with a race between two writers for the same position, the rollups can be short or over. The sink counts what it can see (`rollups_unverified`, `claims_lost`), not always. `SanzuRollupMismatch` reports it ([reconciliation](#reconciliation-raw-against-the-rollups), time to report: [benchmarks/exactly-once.md](benchmarks/exactly-once.md)) and a [rebuild from raw](#rebuild-a-rollup-from-raw) fixes it.

The MVs see new inserts only. Rows already in `flows` when the migrations ran are not rolled up (see [Backfill](#backfill)).

## Columns

The rollups have the same column names and types as `flows`, so dashboard SQL works against any of the four tables by swapping the table name.

- `time_received DateTime`: the bucket start.
- Dimensions, all part of `ORDER BY` (in this order after `time_received`): `exporter_address`, `in_if_index`, `out_if_index`, `sampling_rate`, `flow_type`, `exporter_name`, `exporter_site`, `exporter_role`, `in_if_name`, `in_if_description`, `in_if_boundary`, `out_if_name`, `out_if_description`, `out_if_boundary`, `in_if_speed`, `out_if_speed`, `src_as`, `dst_as`, `src_country`, `dst_country`, `src_net_name`, `src_net_site`, `src_net_role`, `src_net_tenant`, `dst_net_name`, `dst_net_site`, `dst_net_role`, `dst_net_tenant`, `ip_version`, `proto`, `tcp_flags`, `ip_tos`, `forwarding_status`.
- Measures, all `UInt64`: `bytes` = `sum(bytes)`, `packets` = `sum(packets)`, `flow_count` = `count()` of raw flows. Unscaled.
- Not in the rollups: `src_addr`, `dst_addr`, `src_port`, `dst_port` (PRD S5, X3: addresses and ports stay in `flows` only, 15 days), `time_flow_start`, `time_flow_end` (not the bucketing time), `enrich_missing` (a data-quality flag, kept in `flows`).

## Querying

- Always `sum()` the measures and `GROUP BY` what you need. SummingMergeTree collapses rows with equal keys only when parts merge, and merges happen in the background, so one key can be in several unmerged rows.
- Flow counts: `count()` on `flows`, `sum(flow_count)` on a rollup.
- Rates: divide by the bucket width, never less than the table resolution (60, 300 or 3600 s).

### Sampling rate

`bytes` and `packets` are stored as reported. Scaling happens only at query time, which is why `sampling_rate` is a key column: each rollup row has a single sampling rate, so scaling stays exact after aggregation.

A `sampling_rate` of 0 means neither the flow nor the exporter inventory knew the rate. When goflow2 reports 0, `enrich_exporter` fills in the exporter's `sampling_rate` from `connect/data/exporters.csv` if it has one ([docs/enrichment.md](enrichment.md#exporter-sampling-rate)), so a 0 that reaches ClickHouse is a genuine unknown. Such flows carry `sampling` in `enrich_missing` in the raw `flows` table (the rollups do not keep `enrich_missing`). The Docker generator always sends 0 from exporters that are not in the inventory, so its flows are flagged.

Rate 0 is still treated as 1 (unsampled). Every dashboard uses exactly:

```sql
sum(bytes   * if(sampling_rate = 0, 1, sampling_rate))
sum(packets * if(sampling_rate = 0, 1, sampling_rate))
```

If an exporter really samples but neither reports its rate nor has one in the inventory, its traffic is under-counted by that rate. The traffic overview dashboard shows the share of bytes with `sampling_rate = 0` ("Traffic with unknown sampling rate"), and the Prometheus alert `SanzuExporterUnknownSamplingRate` fires per exporter when that share is above 1% for 15 minutes. The share is over reported bytes, unscaled on both sides (`sumIf(bytes, sampling_rate = 0) / sum(bytes)`), so it is the share of the exporter's records' bytes that lost their rate: a 1:100 exporter with 1 record in 10 at rate 0 reads 10%. Dividing by scaled bytes would read about 0.1% and the alert would miss it. The fix is to make the exporter send its sampler option table, or to set its `sampling_rate` in `exporters.csv`. The inventory rate applies only to flows ingested after Connect restarts with it; stored rows are not rescaled.

## Reconciliation: raw against the rollups

An insert into `flows_local` and the three MV inserts it triggers are not one transaction: a crash between them can leave the raw rows stored and a rollup short, or the reverse (ClickHouse issue [104661](https://github.com/ClickHouse/ClickHouse/issues/104661), closed as not planned), and ClickHouse's [guide on insert retries](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries) warns that the views can end up out of sync with the source table. Sanzu does not prevent this; it detects it.

`sanzu.rollup_reconcile_mv` (migration `0201_rollup_reconcile.sql`, replaced by `0202_rollup_reconcile_48h.sql`) is a refreshable materialized view that runs on every replica every 15 minutes. It compares, per hour, `count()`, `sum(bytes)` and `sum(packets)` of that replica's `flows_local` with `sum(flow_count)`, `sum(bytes)` and `sum(packets)` of its `flows_1m_local`, `flows_5m_local` and `flows_1h_local`, and appends the result to that replica's `sanzu.rollup_reconcile` (a plain MergeTree, not replicated, rows kept 30 days).

### Which hours are checked

An hour is **closed** 10 minutes after it ends. Each run checks:

- the last 3 closed hours;
- one older closed hour in rotation, 3 to 47 hours before the last closed one. By the rotation arithmetic each of those hours comes up at least every 15 hours, and for the last time 33.5 to 48 hours after it ends;
- the hour 48 hours before the last closed one, so every hour is looked at again at the four runs 48 h 15 min to 49 h after it ends. By then Kafka's default 48 h retention has passed for all of its flows, so data that arrived late (after an outage) is checked too;
- up to 12 hours whose newest check differed and that are less than 6 days old (least recently checked first), so a difference is not forgotten when its hour leaves the 3-hour window, and a repaired hour clears at the next run.

An hour is **mismatched** when its two newest checks both found the **same** non-zero difference. A single check can catch an insert or a replication fetch half way (the raw part is there, the rollup part not yet, or the reverse); such a difference is gone or has changed by the next check. A lost or doubled block stays the same. With the 15-minute schedule, drift in a recent hour is mismatched at the second run after the hour closes, about 30 minutes after the hour ends. While late data keeps arriving for an hour and the difference keeps changing, it is not counted until it settles. Drift that appears late in an hour's life is found at its next visit, which can be up to about 15 hours later.

A check started by hand with `SYSTEM REFRESH VIEW` counts like a scheduled one. Two of them a few seconds apart can both catch the same passing difference (a replica still fetching a part), and the hour then reads as mismatched until a later check finds it equal. Leave time for replication between manual checks.

What it does not see:

- a difference that cancels out within one hour (the same flows, bytes and packets lost and doubled);
- wrong dimension values with right totals;
- rows that never reached `flows_local` (loss before ClickHouse is not a raw/rollup difference);
- duplicates stored through `flows_local`: a batch inserted again after a crash between "ClickHouse stored it" and "Kafka offset committed" (redelivered in different batches, or after the dedup window) fires the MVs again, so raw and all three rollups inflate together and still agree (a block doubled in raw alone, which a ClickHouse crash can also leave, is a difference and is reported: see step 3 under [When SanzuRollupMismatch fires](#when-sanzurollupmismatch-fires)). The provenance audit finds those duplicates while the raw rows are retained ([schema.md](schema.md#audit)); measured rates are in [benchmarks/insert-faults.md](benchmarks/insert-faults.md). Preventing them is a separate follow-up, not done here;
- differences between two replicas, as long as each replica is consistent with itself;
- drift that appears in an hour more than about 49 hours after it ended, unless the hour is already flagged. The 48-hour visit is fixed in the view: it does not follow Kafka's retention, which Helm makes configurable (`kafka.topics.flowsRaw.retentionHours`, default 48), so with a longer retention, late data past 49 hours is not covered. A DLQ replay can also add rows to older hours (`flows-dlq` keeps 168 h, and replayed rows keep their `time_received`: [dlq-replay.md](dlq-replay.md));
- an hour's 48-hour visit on a replica that runs no check during that hour (down, or its refresh failing);
- any hour older than 6 days. A mismatched hour that is not repaired within 6 days drops out of the count and the alert clears, although the rollups stay wrong; its rows stay in `rollup_reconcile` for 30 days.

### Reading the table

Each replica has only its own rows, so read all of them with `clusterAllReplicas`, as an admin (Docker: `default`; Kubernetes: `sanzu_admin`). The `grafana` user may read the table of the replica it is connected to, but not the other replicas (no `REMOTE` grant). `differs` is 1 when any of the three figures differs. The hours whose newest check differs:

```sql
SELECT replica, hour, `rollup`,
       argMax(raw_flows - rollup_flows, check_time)     AS flows_diff,   -- positive: rollup is short, or raw has duplicates
       argMax(raw_bytes - rollup_bytes, check_time)     AS bytes_diff,   -- negative: rollup has too much
       argMax(raw_packets - rollup_packets, check_time) AS packets_diff,
       max(check_time) AS last_check
FROM clusterAllReplicas('{cluster}', sanzu.rollup_reconcile)
WHERE hour > now() - INTERVAL 6 DAY
GROUP BY replica, hour, `rollup`
HAVING argMax(differs, check_time)
ORDER BY hour, replica, `rollup`
```

(`rollup` is also an SQL keyword: quote it with backticks, `GROUP BY rollup` on its own is a syntax error.)

`SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv` runs a check now, on the replica you are connected to only. `system.view_refreshes` shows the last run, its duration and any error.

### Metrics and alerts

Prometheus scrapes every replica (job `clickhouse-rollup-reconcile`; on Kubernetes an endpoint of the ClickHouse PodMonitor, present when `monitoring.serviceMonitors.enabled`):

| Series | Meaning |
|---|---|
| `sanzu_rollup_mismatch_hours{rollup, replica}` | mismatched hours of the last 6 days, 0 when all agree |
| `sanzu_rollup_check_age_seconds{replica}` | seconds since the newest check |

`SanzuRollupMismatch` fires when a count is above 0 for 5 minutes. `SanzuRollupReconcileStale` fires when a replica has had no check for more than an hour: until it is fixed, "no mismatch" from that replica means nothing.

### Cost

Each run reads `time_received`, `bytes` and `packets` of the raw rows in the checked hours (the rollups are far smaller). Every hour has its own `time_received` range in the query, so only those hours are read. It runs with `max_threads = 2`.

Measured on 2026-12-08 on the Docker stack (16-core host shared with other work, 1-minute load average 15-22), with one closed hour of synthetic raw rows at 16,000 flows/s (57.6 million rows, 6,000 dimension combinations per minute) and the other checked hours nearly empty: 5 forced refreshes on each of the 2 replicas took 2.0-3.5 s (`system.view_refreshes.last_success_duration_ms`), reading 58.1 million rows / 1.08 GiB uncompressed; the five on one replica used 1.9-2.8 CPU seconds and 7.6 MiB peak memory (`system.query_log`).

The 48-hour visit (migration 0202) adds one hour to every run. Measured on 2026-12-09 on the same stack and kind of data (load average 22-39), with the full hour placed 48 hours back and the views of 0201 and 0202 run alternately, 30 forced refreshes each over both replicas: 0201, which does not read that hour, took 0.05-0.15 s (median 0.08 s) and read under 300 rows; 0202 took 1.7-4.3 s (median 2.4 s) and read 58.0 million rows / 1.08 GiB, with 1.7-3.8 CPU seconds and at most 9 MiB peak memory per refresh.

Estimate, not measured: at a steady 16,000 flows/s all 5 regularly checked hours are full, so a run reads about 290 million rows and takes about 5 times as long as with one full hour (roughly 10-18 s on that host, on the order of 1-2% of one core per replica averaged over 15 minutes). While hours are differing, each run also reads up to 12 of them: up to 17 hours, about 3.4 times the steady figure.

### When SanzuRollupMismatch fires

1. List the hours with the query above. Note which replicas, which rollups and the sign of the difference.
2. Rule out the passing cases: a replica that is catching up (`system.replication_queue`), or late data still arriving (consumer lag, a DLQ replay). Wait for them to finish and check again.
3. Decide which side is wrong. **Rebuilding assumes the raw rows are right**, and it overwrites the rollup. First run the provenance audit for the hour ([schema.md](schema.md#audit)), or look at `SanzuProvenanceDuplicates`.
   - **Exactly-once mode (unreleased, [delivery.md](delivery.md)).** If raw has 0 duplicate `(partition, offset)` pairs and no rows are missing against Kafka, **raw is authoritative: rebuild all three rollups from it.** In this mode a rollup can differ from raw after a rollup push failed inside ClickHouse. One failing push aborts all three pushes of that INSERT, and when a second writer raced for the same position all three rollups can end up over raw by the same remainder and agree with each other: their agreement is no sign that raw is wrong. A rebuild from raw fixes this case (verified in the fault tests, [benchmarks/exactly-once.md](benchmarks/exactly-once.md)). If the audit does find duplicate rows in raw, treat the hour as in at-least-once mode below.
   - **At-least-once mode.** If the audit reports duplicate rows and raw is above a rollup, raw holds a block twice and that rollup is right: do not rebuild it. That happened after ClickHouse was killed mid-insert ([benchmarks/insert-faults.md](benchmarks/insert-faults.md)), sometimes with one rollup doubled along with raw and the others right, so a rollup that agrees with raw is not proof that raw is right. Removing duplicate raw rows is not documented yet; leave such an hour as it is and record it. With no duplicate rows reported:
     - One or two rollups differ from raw and another agrees with raw: rebuild the ones that differ.
     - All three rollups agree with each other and differ from raw: the raw table may be the wrong side (it lost a block, or doubled one outside the audited window). Do not rebuild until you know. Compare `flows_local` on the other replica, and check ClickHouse's logs around the hour for crashes and failed inserts.
4. Rebuild the hour (next section), then run `SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv` on every replica and check that the newest rows no longer differ. The alert clears after the next scrape.

Record what happened: a mismatch means an insert went wrong somewhere.

## Rebuild a rollup from raw

Delete the rollup rows of the time range, then insert them again from the raw rows. **Never run the `INSERT` on its own**: the rollups are SummingMergeTree tables, so rows inserted a second time are added to the first, and the range counts twice (reconciliation then shows a negative difference).

Conditions:

- The range is whole hours, `from` inclusive to `to` exclusive.
- The raw rows of the whole range still exist and are complete (raw is kept 15 days). Rebuilding an hour whose raw rows have expired deletes the only copy.
- Nothing is writing into the range while you rebuild: no consumer lag reaching back to it and no DLQ replay. A row that arrives between the delete and the insert is rolled up by the MV and again by your insert.
- Run it on one replica of each affected shard, against the `_local` tables, after `SYSTEM SYNC REPLICA sanzu.flows_local`. Replication takes the change to the other replicas. Do not use the Distributed tables: with more than one shard they would put the rebuilt rows on other shards than their raw rows.

Optionally keep a copy of what you are about to delete:

```sql
CREATE TABLE sanzu.flows_1m_before_rebuild AS sanzu.flows_1m_local ENGINE = MergeTree ORDER BY time_received;
INSERT INTO sanzu.flows_1m_before_rebuild
SELECT * FROM sanzu.flows_1m_local WHERE time_received >= '2026-12-08 12:00:00' AND time_received < '2026-12-08 13:00:00';
```

Then, with the range as query parameters (`clickhouse-client --param_from='2026-12-08 12:00:00' --param_to='2026-12-08 13:00:00' --multiquery`), for `flows_1m`. For `flows_5m` and `flows_1h` change the table name in both statements and `toStartOfMinute` to `toStartOfFiveMinute` or `toStartOfHour`. `tests/rollups.sh` runs exactly this block against all three rollups.

<!-- rebuild-sql (tests/rollups.sh runs this block) -->
```sql
SET deduplicate_insert = 'disable';

ALTER TABLE sanzu.flows_1m_local
    DELETE WHERE time_received >= {from:DateTime} AND time_received < {to:DateTime}
    SETTINGS mutations_sync = 2;

INSERT INTO sanzu.flows_1m_local
SELECT
    toStartOfMinute(time_received) AS time_received,
    sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    sum(bytes) AS bytes, sum(packets) AS packets, count() AS flow_count
FROM (SELECT * FROM sanzu.flows_local          -- filter in a subquery, so it applies to the
      WHERE time_received >= {from:DateTime}   -- raw time and not to the bucket alias
        AND time_received < {to:DateTime})
GROUP BY ALL;
```

Keep `SET deduplicate_insert = 'disable'`. ClickHouse remembers the hashes of recent inserts into a Replicated table, also after their rows are deleted. On 26.8.55.16 (2026-12-08), an `INSERT ... SELECT` with a fixed row order, repeated after a `DELETE`, was silently skipped with the default settings and left the hour empty; `insert_deduplicate = 0` did not prevent it, because `deduplicate_insert` supersedes it. (The same statement without an explicit order was not skipped in that run; do not rely on that.)

A rebuild only re-adds the raw rows as they are stored. It does **not** re-enrich: names, boundaries, countries and sampling rates were set when each flow was ingested, and a corrected inventory applies to flows ingested after Connect loads it. No procedure here changes them afterwards.

## Backfill

The MVs see new inserts only, so rows stored before they existed are not in the rollups. To add them, [rebuild](#rebuild-a-rollup-from-raw) the hours concerned, for each rollup. Because the rebuild deletes first, it cannot double count, including for rows near the cut-over that the MVs had already rolled up. Backfill copies the stored column values; it cannot fill in enrichment that was empty at ingest. The raw table holds only 15 days, so a backfill can recover at most that much history.

## Tests

`tests/rollups.sh` (after `make up`) checks, quiet on success:

1. Schema on both replicas: engine, partition key, TTL, sort key prefix and exact column list of each `_local` table; the Distributed tables; the MVs reading `flows_local`.
2. Exact per-bucket `sum(bytes)`, `sum(packets)`, `sum(flow_count)` for synthetic rows (unique `flow_type = 'TEST-...'`, mixed sampling rates including 0, spread over one minute, two 5-minute buckets and two hours), read through each Distributed table and each replica's `_local` table.
3. Generator rows reach `flows` and all three rollups within 90 s.
4. Reconciliation, on both replicas: the stored data reconciles with no difference; then rows deleted from `flows_1m`, extra bytes in `flows_5m`, a row in `flows_1h` for an hour with no raw rows, drift in an hour outside the rotation, and drift in the hour 48 hours before the last closed one are each recorded; the deployed view's hour list, evaluated for every quarter hour of a simulated week, revisits every hour 48 to 49 hours after it ends; one check alone counts nothing, two make `sanzu_rollup_mismatch_hours` non-zero in Prometheus and `SanzuRollupMismatch` pending; the rebuild block above clears it; the same `INSERT` without the `DELETE` is caught as a double count. It needs `docker compose` (to reach the second replica) and takes a few minutes, mostly waiting for scrapes.
