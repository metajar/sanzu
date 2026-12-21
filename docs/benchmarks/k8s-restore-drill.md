# Rollup disaster-recovery drill on Kubernetes (script, results, exactly-once notes)

`tests/k8s/restore-drill.sh` runs the documented rollup restore end to end on a live cluster and audits the result. The
destructive part first ran on the 0.2.0 release candidate on the k3s lab (below, 2026-12-12); the dry run of
2026-12-11 follows it.

## Usage

```
tests/k8s/restore-drill.sh                         # dry run (default): plan + read-only checks, writes nothing
tests/k8s/restore-drill.sh --yes-destroy-rollups   # the drill: TRUNCATE + RESTORE of flows_5m_local / flows_1h_local
```

Options (`--help` lists all, the cluster options are those of `tests/k8s/chaos.sh`): `--backup-timeout` (900 s),
`--margin` (300 s: a bucket counts as complete this long after its end), `--advance-wait` (60 s of watching ingestion),
`--lag-ok` (3000 records: caught up), `--ch-cluster` / `--backup-cronjob` if the names differ from the chart's.
Exit status `0` all checks passed, `1` a check failed, `2` the drill itself failed (Connect is scaled back up in every case;
the message names the command if even that failed). Results: `docs/benchmarks/results/k8s-restore-drill-<UTC>-{dry-run,drill}.{txt,json}`.

### What the drill does

Following `deploy/helm/README.md` "Backups / Real restore" and `docs/rollups.md` "Rebuild a rollup from raw" (the script reads
the rebuild SQL out of `docs/rollups.md` itself, the block tagged `rebuild-sql`, and substitutes only what that section says:
the table name and `toStartOfMinute` -> `toStartOfFiveMinute` / `toStartOfHour`; no procedure is invented):

1. Backup on demand: `kubectl create job --from=cronjob/<release>-clickhouse-backup`, wait, read the backup id from the job log.
2. Count rows per 5-minute and per hour bucket of `flows_5m`, `flows_1h` and raw, on every replica. Stop if the rollups already differ from raw.
3. Scale Connect to 0 (docs/rollups.md: "nothing is writing into the range"; Kafka keeps the traffic), then
   `TRUNCATE ... ON CLUSTER ... SYNC` and `RESTORE ... FROM S3(sanzu_backup, '<id>/')` of the two tables. `sanzu_admin`'s password goes to the
   pod through stdin, never through an argument list. Check that every bucket complete at the backup is back with the count it had.
4. Close the gap: buckets newer than the backup are missing (or partial) in the restored rollups. Rebuild whole hours, from the hour of
   the backup up to the hour of now, of `flows_5m` and `flows_1h` from raw, on one replica per shard after `SYSTEM SYNC REPLICA sanzu.flows_local`
   (the documented block: it deletes the range first, so it cannot double count).
5. Raise the generation (`clickhouse/raise_generation.sh --helm`, then `--check`), with Connect still at 0. If either fails, or anything after
   the TRUNCATE did, Connect stays at 0 and the drill says what is missing. Added after the run below: **no run has done this step yet**.
6. Scale Connect back up. It inserts nothing until 15 minutes after the raise. Wait for the backlog (lag <= `--lag-ok`), then audit.

The audit (also what the dry-run runs on the live system): rollups = raw for every complete bucket of both rollups on every replica
(cells compared are printed); after a drill also "buckets complete at the backup hold what they held before the TRUNCATE";
`clickhouse/audit/provenance.py` 0 duplicates / 0 missing / 0 unexplained; no replica read-only and empty replication queues;
no `claim is waiting` in the Connect logs of the drill and `sanzu_sink_partition_blocked_seconds` = 0; ingestion advancing
(Kafka produced, committed offsets and raw rows all grew during `--advance-wait`).

`flows_1m` has a 7-day TTL and is not in the backup, so it is not touched; raw is neither in the backup nor touched.

## Destructive drill on the 0.2.0 release candidate (k3s lab, 2026-12-12 17:24 UTC)

Release `sanzu` on chart 0.2.0, `rc-704beae` images, exactly-once, 2 shards x 2 replicas, traffic running; a dry run at 17:23
passed first. `tests/k8s/restore-drill.sh --yes-destroy-rollups`, exit 0, every check PASS
(`results/k8s-restore-drill-20261212T172422Z-drill.{txt,json}`):

- backup `20261212T172426Z` by the CronJob, on demand, in 8 s; before: rollups = raw, 1,256 cells, 0 differ;
- Connect to 0 at 17:24:38; `TRUNCATE ... SYNC` + `RESTORE` of `flows_5m_local` and `flows_1h_local` in 4 s; every bucket complete at
  the backup back (1,264 cells, 0 differ);
- gap rebuilt from raw for the hour 17:00-18:00 by the docs/rollups.md block; Connect back to 2 at 17:25:11 (stopped 33 s);
- after: rollups = raw for every complete bucket on every replica (1,260 cells, 0 differ), restored buckets hold what they held
  before the TRUNCATE (1,264 cells, 0 differ), `provenance.py` 0 duplicates / 0 missing / 0 unexplained, no read-only replica and empty
  queues, 0 `claim is waiting`, `sanzu_sink_partition_blocked_seconds` 0, ingestion advancing (Kafka +3,168, raw +3,024 in 60 s).

Not covered: raw is not in the backup and was not touched; `flows_1m` neither; one backup, minutes old, at tens of flows per second.

## Dry-run on the lab (2026-12-11 20:02 UTC, release `sanzu`, 2 shards x 2 replicas, traffic running)

`docs/benchmarks/results/k8s-restore-drill-20261211T200227Z-dry-run.txt`: exit 0, every check PASS:

- the backup CronJob `sanzu-clickhouse-backup` exists, no HPA on Connect, ClickHouse cluster `sanzu`, Connect 2 replicas;
- the `docs/rollups.md` rebuild block, run as `DESCRIBE (SELECT ...)`, yields 44 columns, equal to the columns of `flows_5m_local` and of
  `flows_1h_local` in `system.columns` order (the same check `tests/rollups.sh` makes on the Docker stack);
- rollups = raw: 156 (replica, rollup, bucket) cells compared, 0 differ;
- provenance.py: 0 duplicate rows, 0 missing, 0 unexplained, 0 reused offsets;
- replicas: none read-only, queues empty;
- ingestion in 60 s: Kafka +3,584, committed +3,488, raw rows +3,688;
- 0 waiting claims, `sanzu_sink_partition_blocked_seconds` 0.

Not exercised by this dry-run (the real drill of 2026-12-12, above, ran all of it): the backup job, the scale-down, TRUNCATE, RESTORE, the rebuild
statements, the scale-up, and the post-drill comparisons.

## What is specific to exactly-once for a live restore

**A rollup-only restore does not touch what the sink depends on.** The sink decides what is stored by asking the *raw* table
(`LocalTable`, `flows_local`, `enrichers/sink/ch_http.go:29`) and, for heals, `system.part_log`. Raw is not in the backup and a
rollup-only restore leaves it intact, so Connect's committed offsets are not ahead of raw: nothing needs to be replayed and the
consumer group is left alone. Scaling Connect to 0 first is needed for the rebuild's precondition (no writer in the range), not for the offsets.

**Claims and heals after a TRUNCATE of the rollups** (read from the sink code; the rollup tables are only seen through `part_log`):

- A claim's lookup and confirm read raw (`loop.go:121` `confirm`). TRUNCATE of `flows_5m_local` / `flows_1h_local` removes no raw row, so no
  lookup hit disappears and no claim waits because of it.
- A heal only concerns a *young* part (`heal.go:69` `healStored`; younger than `IdenticalRetryTimeout`, 10 min by default, `types.go:133`;
  `heal.go:133-135` skips older parts). It decides "the rollups were pushed" from `system.part_log` `NewPart` events of each rollup table
  (`ch_http.go:912-996`, `event_date >= today() - 1`). `part_log` is not changed by a TRUNCATE, so for an INSERT made before the TRUNCATE the heal
  would still see the pushes as logged (`MVOK`, `heal.go:123-128`) and re-send nothing, although the TRUNCATE removed those rollup rows. This is why the drill stops Connect before
  the TRUNCATE and rebuilds the range from raw afterwards (step 4): the rebuild, not a heal, makes the rollups exact for rows around the backup.
  A heal after a restart finds the same young parts as stored and `MVOK`: harmless, the rebuild already counted them.
- If a part is *gone from raw* between lookups (a dropped part, or `TRUNCATE` of `flows_local`, which this drill never does), the hit that cannot be found again
  is counted as `vanished` (`loop.go:205-212`), the claim waits `Settle` (10 s, `types.go:83`) with a warning "a row the lookup reports could not be found again",
  then treats the row as not stored, increments `sanzu_sink_foreign_offsets_total` and inserts it under its own token (`loop.go:383-417`).
  That raises `SanzuSinkForeignOffsets` (an integrity alert in `prometheus/rules/sanzu-alerts.yaml:234`), so an operator who truncates raw while Connect runs gets an alert, not a silent duplicate.
  A lookup against an *empty* raw table has no hits at all and inserts the rows plainly.

**Whole-cluster rebuild (raw lost).** Then Connect's committed offsets are *ahead* of the stored data: Kafka offsets up to the committed one are acknowledged but no longer in ClickHouse.
Connect will not re-read them by itself. With every Connect pod stopped: raise the generation (`clickhouse/raise_generation.sh`), then set the consumer
group back with `clickhouse/replay_offsets.sh --from '<first lost hour>'`: first without `--apply` to see the plan, then with it. It reaches back as far as
`flows-raw`'s retention (48 h by default). Do not reset by hand with `kafka-consumer-groups.sh --reset-offsets --to-datetime`: that also moves a partition that
lags forward, over records nobody has read. The steps are in the [runbook](../operations-runbook.md), "Deleting raw rows and replaying them". On replay the sink's
lookup finds no stored rows for those offsets, so each is inserted once, under new dedup tokens (they carry the generation). What the retention no longer holds cannot be replayed: for such an interval only the rollups from the backup exist. Two cautions,
reasoned from the documents and **not tested here**:

- Rollup double count: a replay re-inserts raw, and the materialized views push the rows into the rollups again. Rollups restored from a backup that already contain those
  intervals would then count them twice. Either replay from the offset that matches the backup's time and no earlier, or after the replay rebuild the replayed hours of both rollups
  from raw with the documented block (it deletes before it inserts).
- Run the provenance audit over the replayed window before trusting it; docs/rollups.md says a rebuild assumes raw is right.

None of this was run; it is the order of operations that follows from the code read above and from `docs/rollups.md`.
