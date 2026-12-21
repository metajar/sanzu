# Backups on the k3s lab: BACKUP to S3, restore into a scratch database

Date 2026-12-11 (UTC). Cluster: k3s 1 control plane + 2 workers, release `sanzu` (ns `sanzu`, chart 0.1.1 from this
branch), ClickHouse 26.8.55.16 as 2 shards x 2 replicas, Keeper x3, two nflow generators running throughout.
Reproduce with the commands below; the full procedure is in `deploy/helm/README.md` "Backups (PRD S10)".

## 0. Connect on the rc image (checked 2026-12-11 19:15 UTC)

lab-values.yaml pointed `images.connect` at `ghcr.io/metajar/sanzu-connect:rc-5f04c01` (H1 heal fix + H3 exit
diagnostics); the Connect pods deployed at 19:00 UTC by the backup upgrade (revision 8) run it. Both pods
`sanzu-connect-74974f78d8-{878lz,vxjqt}`: Ready, 0 restarts. `select count() from sanzu.flows`: 307,600 at 19:06,
337,216 at 19:15:18 (newest `time_received` 19:15:18), so rows keep arriving. (The check came after the backup
work, since the lead's message reached this session late.)

## 1. S3 store

SeaweedFS `chrislusf/seaweedfs:4.57` (latest tag at the time; MinIO's community images are no longer published),
one pod, ns `s3`, 20 Gi local-path PVC, manifest `deploy/helm/examples/lab/seaweedfs-s3.yaml`. S3 keys are random,
held in Secret `seaweedfs-s3` (ns `s3`) and `sanzu-backup-s3` (ns `sanzu`); neither is in the repo.
Bucket `sanzu-backup` created with the aws cli from a temporary pod `awscli` in ns `s3` (amazon/aws-cli:2.17.0). Delete such a helper pod afterwards: a bare pod with no controller makes `kubectl drain` refuse the node (it stopped the first H8 drain attempt).

lab-values.yaml (the only change for H5):

```yaml
backup:
  credentialsSecret: sanzu-backup-s3
  enabled: true
  s3Endpoint: http://seaweedfs.s3.svc:8333/sanzu-backup/sanzu/
```

`helm upgrade sanzu deploy/helm/sanzu -n sanzu -f lab-values.yaml` (revision 8). Enabling the backup adds S3 env
vars and the `sanzu_backup` named collection to the ClickHouse pods: the operator rolled all four pods, one at a
time, 18:5x-19:06 UTC (about 5 min per pod). Connect and goflow2 kept running; Kafka buffered.
An earlier upgrade (revision 7, 18:57) with the worktree chart before this change: Grafana still NodePort 32304.

## 2. Backup

```sh
kubectl -n sanzu create job --from=cronjob/sanzu-clickhouse-backup backup-manual-1
```

| | |
|---|---|
| Start (job's `dest`) | 2026-12-11T19:06:36Z |
| Duration | 7 s, Job `Complete 1/1`, log `BACKUP_CREATED` then `backup: done` |
| Landed | `sanzu/20261211T190636Z/`: 105 objects, 3,682,654 bytes (3.5 MiB): `.backup` metadata, `shards/1/replicas/1/{metadata,data}`, `shards/2/replicas/1/data` |
| Layout | one replica per shard wrote the data (each shard stored once); parts of `flows_5m_local` and `flows_1h_local` |

## 3. Restore into a scratch database

Problem confirmed: the backup keeps the tables' Keeper paths (`/clickhouse/tables/{shard}/sanzu/<table>`), which the
live replicas already hold, so `RESTORE ... AS` cannot simply create a copy. (The plan names `REPLICA_ALREADY_EXISTS`;
that was not re-run here to avoid touching the live tables' Keeper nodes.)

Supported way found and verified:

1. `CREATE DATABASE scratch_restore ON CLUSTER 'sanzu'`.
2. Create `scratch_restore.flows_5m_local` and `flows_1h_local` ON CLUSTER from `SHOW CREATE TABLE sanzu.<t>` with
   the database replaced and the Keeper path `/clickhouse/tables/{shard}/scratch_restore/<t>` (own path).
3. `RESTORE TABLE sanzu.flows_5m_local AS scratch_restore.flows_5m_local, TABLE sanzu.flows_1h_local AS
   scratch_restore.flows_1h_local ON CLUSTER 'sanzu' FROM S3(sanzu_backup, '20261211T190636Z/')
   SETTINGS allow_different_table_def=1` -> `RESTORED`.

What was needed (tried):

- Without `allow_different_table_def=1` on empty scratch tables: `CANNOT_RESTORE_TABLE` ("The table has a different
  definition ... comparing to its definition in the backup": only the Keeper path and the table UUID differ).
- `allow_non_empty_tables` is not needed when the scratch tables are empty (the first attempt, on empty tables, used
  both settings; the final run, after `TRUNCATE` of the scratch tables only, used just `allow_different_table_def=1`).

### Comparison (second restore, run after the first matched)

Window: buckets fully before the backup's start: 5-minute buckets with `time_received < 2026-12-11 19:05:00`, 1-hour
buckets with `time_received < 19:00:00` (newer buckets keep changing). Counted on every host with
`clusterAllReplicas('sanzu', ...)`. "source" = the live `sanzu.flows_5m_local` / `flows_1h_local`, "raw" =
live `sanzu.flows_local` (`count()`), queried after the restore, i.e. later than the backup.

| table | shard/replica | rows | sum(flow_count) | sum(bytes) |
|---|---|---|---|---|
| scratch_5m = source_5m = raw | 1/1, 1/2 | 42,908 | 150,976 (raw rows 150,976) | 62,529,111 |
| scratch_5m = source_5m = raw | 2/1, 2/2 | 43,439 | 150,976 (raw rows 150,976) | 77,481,933 |
| scratch_1h = source_1h = raw (< 19:00) | 1/1, 1/2 | 40,939 | 143,208 (raw rows 143,208) | 59,250,090 |
| scratch_1h = source_1h = raw (< 19:00) | 2/1, 2/2 | 41,461 | 143,208 (raw rows 143,208) | 73,593,377 |

All 24 (table x host) counts agree exactly: scratch = source rollup = raw, on both replicas of both shards, so the
restore reached the second replica of each shard through replication. No differences to explain. (Both shards hold
the same raw row count, 150,976: the single generated exporter's flows split evenly; bytes differ per shard.)

## 4. Cleanup

`DROP DATABASE scratch_restore ON CLUSTER 'sanzu' SYNC`: the database and its tables are gone on all four hosts.
The tables' Keeper nodes were removed by the SYNC drop; ClickHouse left empty parent nodes
`/clickhouse/tables/{0,1}/scratch_restore`, which I removed with `clickhouse-keeper-client rm`. Keeper then listed
only `sanzu` under both shard paths. `sanzu.flows` and the live tables were never truncated, dropped or restored;
`sanzu.flows` count kept growing with the traffic (307,600 before the backup, 316,368 at the end).

## 5. State left behind

Backup enabled (CronJob `sanzu-clickhouse-backup`, daily 02:30 UTC), SeaweedFS running in ns `s3`, bucket holds
`20261211T190636Z/`. The real restore on live tables (TRUNCATE + RESTORE) was **not run** here (the drill of 2026-12-12 ran it: [k8s-restore-drill.md](k8s-restore-drill.md)); its documented commands are
the unchanged procedure, with only the scratch variant exercised.
