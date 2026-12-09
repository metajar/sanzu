# T13: tiered raw retention

Raw flows (`sanzu.flows_local`) keep **3 days on the data disk, then move to a `cold` disk, and are
deleted after 15 days** (migration `0213_raw_tiered.sql`, storage policy `sanzu_tiered` in
`clickhouse/config/server/config.d/storage.xml`). Total raw retention is unchanged (PRD S5/X3). Rollups
and sketch tables stay on the data disk. Docker is wired; the Helm chart is not yet.

**Status: nothing here has run on a ClickHouse server.** The behaviour described under
[What the ALTERs do](#what-the-alters-do-from-source-reading) comes from reading the ClickHouse
`v26.8.55.16-lts` source (the pinned server version). `tests/tiered_retention.py` checks it on a stack
and has not been run. The sizing numbers are arithmetic on one measured number.

## The policy

| volume | disk | holds |
|---|---|---|
| `default` (hot) | `default`, the data directory | new inserts, parts younger than 3 days, every other table |
| `cold` | `cold`, `/var/lib/clickhouse-cold/` | raw parts older than 3 days |

- The hot volume has to be called `default`, not `hot`: ClickHouse changes a table's `storage_policy`
  only if the new policy has every volume of the old one, by name, with its disks.
- 3 hot days: the rollup reconciliation (0201/0202) rereads raw up to about 49 h back, and forensic
  queries are mostly about recent traffic (an assumption, not measured).
- `move_factor` is ClickHouse's default, 0.1: below 10 % free on the data disk, raw parts move to `cold`
  before their TTL. That keeps room for inserts. The data disk also holds the rollups, so it is the free
  space of the whole disk that counts.
- Partitions are days and `ttl_only_drop_parts = 1`: a part moves, or is dropped, when its **newest**
  row is old enough. Expect up to about one day more than the nominal 3 hot and 15 total.

## Sizing

Raw table only, per replica (each replica stores all of its shard's rows):

```
hot bytes   = flows/s x 86400 x 38.6 x hot days
cold bytes  = flows/s x 86400 x 38.6 x (retention days - hot days)
```

**38.6 bytes per flow is measured** ([storage.md](storage.md), "Sizing formula": enrichers on, 36.4 off,
zipf load generator, one dataset). **Everything in the table is arithmetic from it.** It is not a bound:
a real network with more distinct addresses or AS numbers costs more per flow ([storage.md](storage.md),
Limits), marks and index files (about 1-2 % plus 3.7 % for the address indexes of 0212) come on top, and
the 38.6 was measured before 0212. The "upper bound" warning in storage.md is about its rollup columns.

| flows/s | per day | hot, 3 d | cold, 15 d total (12 d) | cold, 30 d total (27 d) | cold, 90 d total (87 d) |
|---|---|---|---|---|---|
| 1,000 | 3.3 GB | 10 GB | 40 GB | 90 GB | 290 GB |
| 10,000 | 33.4 GB | 100 GB | 400 GB | 0.90 TB | 2.90 TB |
| 50,000 | 166.8 GB | 500 GB | 2.00 TB | 4.50 TB | 14.5 TB |

15 days is what ships; 30 and 90 are operator options. Hot plus cold at 15 days equals storage.md's raw
column (0.05 / 0.50 / 2.50 TB). For provisioning, add one day to the hot figure (parts move whole, see
above) and keep more than 10 % of the data disk free after the rollups and sketches of storage.md, or
`move_factor` empties the hot volume early. Merges need free space on top. Sanzu has no alert on the free
space of either disk; watch `SELECT name, free_space, total_space FROM system.disks`.

## Upgrading an existing deployment

1. Put `storage.xml` on **every replica** and give each its own storage at `/var/lib/clickhouse-cold`
   (Docker: `make up` does both, with the volumes `clickhouse-01-cold` / `clickhouse-02-cold`; `make down`
   removes them).
2. Run the migrations. `0213` starts no mutation.
3. Parts written before it **stay on the data disk until they are deleted at 15 days**. The data disk
   gets smaller over the following 12 days, not at once. Parts written afterwards move at 3 days.

**One way.** After 0213 every replica needs `storage.xml` and the cold storage for as long as the table
exists: a server whose table names a missing policy or has parts on a missing disk does not load it.
`MODIFY SETTING storage_policy = 'default'` is refused (the `default` policy has no `cold` volume). A
restore of a backup needs the policy on the target too.

### Moving existing parts

Only if the data disk needs relief before the parts age out, and the cold disk has room. One day
partition at a time, **on each replica** (`MOVE` is not replicated), which paces the I/O:

```sql
SELECT partition_id, disk_name, formatReadableSize(sum(bytes_on_disk))
FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active
GROUP BY 1, 2 ORDER BY 1;

ALTER TABLE sanzu.flows_local MOVE PARTITION ID '20261201' TO VOLUME 'cold';
```

## Changing hot days or raw retention

Set the table setting **first**. Without it, `MODIFY TTL` on this table rewrites every column of every
existing part (see below).

```sql
ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY SETTING materialize_ttl_recalculate_only = 1;

ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    MODIFY TTL time_received + INTERVAL 3 DAY TO VOLUME 'cold',
               time_received + INTERVAL 30 DAY DELETE;
```

This starts a `MATERIALIZE TTL` mutation that recalculates the recorded move and delete times of existing
parts; watch `system.mutations`. Do **not** add `materialize_ttl_after_modify = 0` here: existing parts
would keep their old delete time and vanish at 15 days although the table says 30.

- **Extending**: add cold capacity first (table above).
- **Shortening** deletes data for good, soon after the mutation.
- **More hot days**: parts already on `cold` do not move back; use `MOVE PARTITION ... TO VOLUME 'default'`.
  **Fewer**: the background mover moves them. Keep at least 3 (the reconciliation window).
- **PRD X3 coupling:** the system logs that keep query text, with the IP addresses people searched for,
  expire with raw flows. Change them to the same number of days: `query_log`, `query_thread_log` and
  `query_views_log` in `config.d/sanzu.xml`, or `clickhouse.queryLogTTLDays` on Helm. ClickHouse renames
  the old log table to `<name>_0` at restart; drop it by hand.
- Dashboards pick the raw table only for ranges that start within 15 days, so longer retention shows in
  raw SQL and the Raw flows dashboard, not in the range-picked panels.
- If the repository defaults change, `tests/retention_static.py` and `tests/security_docker.sh` expect 15.

## Cold disk on other storage

Mount a different filesystem at `/var/lib/clickhouse-cold` on each replica (in Docker, change the
`clickhouse-0N-cold` volume's definition), before it holds data. To change it later, stop the replica and
copy the whole directory with ownership preserved. Replicas must not share a directory. Object storage
would be a different ClickHouse disk type; it was not looked at. **Never put object-storage lifecycle
rules (expiry or archive transitions) on live table storage**: ClickHouse owns those files, and only its
TTL may remove them.

## What the ALTERs do (from source reading)

Source: `github.com/ClickHouse/ClickHouse`, tag `v26.8.55.16-lts`. **Not yet confirmed on a server.**

| claim | where |
|---|---|
| A policy change is refused unless the new policy has each old volume by name with its disks; the built-in policy is volume `default` = disk `default`. | `src/Disks/StoragePolicy.cpp`: `checkCompatibleWith`, constructor |
| `materialize_ttl_after_modify` defaults to 1; a `MODIFY TTL` that changes the TTL then adds a `MATERIALIZE TTL` mutation. With 0 it adds none. | `src/Core/Settings.cpp`; `src/Storages/AlterCommands.cpp`: `getMutationCommands`; `StorageReplicatedMergeTree::alter` |
| That mutation only recalculates TTL times if `materialize_ttl_recalculate_only` is set, or if `ttl_only_drop_parts` is set and the only TTL deletes rows. A move rule voids the second case, and with a delete rule every column becomes a TTL target: the parts are rewritten. | `src/Interpreters/MutationsInterpreter.cpp` (`MATERIALIZE_TTL` branch); `StorageInMemoryMetadata::hasOnlyRowsTTL` |
| With `materialize_ttl_recalculate_only = 1` the TTL expression's column is read and `ttl.txt` written. For Wide parts other column files are hardlinked; Compact (small) parts are rewritten whole. | `src/Storages/MergeTree/MutateTask.cpp`: `shouldExecuteTTL`, `rewritesAllPartColumns` |
| A part with no recorded time for a move rule is skipped by the mover, so old parts stay put; their recorded delete time still applies. | `MergeTreeDataPartTTLInfo.cpp`: `selectTTLDescriptionForTTLInfos`; `MergeTreePartsMover.cpp` |
| A merge of parts with missing TTL times calculates them, so a merged old part would get the move rule. Only parts that still merge are affected (in practice the current day's). | `src/Storages/MergeTree/MergeTask.cpp`: `checkAllTTLCalculated` |
| An insert whose move time is already past is written straight to `cold` (`perform_ttl_move_on_insert` defaults to true). Late data and DLQ replays older than 3 days land there. | `MergeTreeData::tryReserveSpacePreferringTTLRules`; `src/Disks/VolumeJBOD.cpp` |
| The server image's entrypoint creates and chowns the directories of the configured disks. | `docker/server/entrypoint.sh` |

Hence the statement form in 0213: `MODIFY TTL ... SETTINGS materialize_ttl_after_modify = 0`. The other
safe form, `materialize_ttl_recalculate_only = 1`, would give old parts a move time at once and so start
moving up to 12 days of raw to the cold disk during the upgrade (about 2 TB per replica at 50,000 flows/s).

## Tests

- `python3 tests/retention_static.py` (no stack): the TTL, the policy, the query-log coupling and the
  Compose mounts. Run on 2026-12-09: passes, and fails on seven doctored copies (materialize left on, 30-day
  delete, unknown volume, hot volume renamed, 2 hot days, a missing cold volume, a missing `storage.xml` mount).
- `tests/tiered_retention.py` (stack): **not run yet.** Policy and TTL on both replicas and no
  `MATERIALIZE TTL` mutation; rows at now-1h and now-4d land on the right disks; forced moves in both
  directions with raw = flows_1m/5m/1h = inserted totals before and after each, per replica and through
  the Distributed tables. Not covered: deletion at day 15 (only the recorded delete time is checked),
  `move_factor`, a full disk, moves under load.
- Upgrade path, also **not run yet**, on a stack of the previous revision (base commit `ffb482d`):

  ```sh
  git show ffb482d:deploy/docker/clickhouse.yaml > deploy/docker/clickhouse.yaml
  mv clickhouse/migrations/0213_raw_tiered.sql /tmp/0213.sql
  make up
  python3 tests/tiered_retention.py --upgrade-seed /tmp/t13-upgrade.json
  git checkout deploy/docker/clickhouse.yaml && mv /tmp/0213.sql clickhouse/migrations/0213_raw_tiered.sql
  make up
  python3 tests/tiered_retention.py --upgrade-verify /tmp/t13-upgrade.json
  ```

## Proposed docs text

**CHANGELOG.md**, under Unreleased:

> - **Tiered raw retention** (migration `0213`): raw flows stay 3 days on the ClickHouse data disk, then
>   move to a `cold` disk; deletion stays at 15 days. Upgrade note: every replica needs
>   `config.d/storage.xml` and its own storage at `/var/lib/clickhouse-cold` before the migration (Docker:
>   `make up` does it). Parts stored before the upgrade stay on the data disk until they expire. The change
>   cannot be reverted to the `default` storage policy. See `docs/benchmarks/tiered-retention.md`.

**docs/schema.md**, retention of `flows`:

> Raw rows are kept 15 days: 3 days on the data disk, then on the `cold` disk (storage policy
> `sanzu_tiered`). Queries read both without any change.

**docs/rollups.md**, replace "`sanzu.flows` keeps raw rows for 15 days.":

> `sanzu.flows` keeps raw rows for 15 days, the last 3 days on the data disk and the rest on the cold disk
> ([tiered retention](benchmarks/tiered-retention.md)).

and under "Disk use per flow":

> Of the raw figure, 3 days (up to 4, parts move whole) are on the data disk and the other 12 on the cold
> disk: at 10,000 flows/s about 100 GB and 400 GB per replica.

**docs/operations-runbook.md**, new section "ClickHouse disks":

> Raw flows use two disks: `default` (data directory, everything recent and all rollups) and `cold`
> (`/var/lib/clickhouse-cold`, raw older than 3 days). No alert watches either; check
> `SELECT name, free_space, total_space FROM system.disks`. Below 10 % free on `default`, ClickHouse moves
> raw parts to `cold` early. To change hot days or retention follow
> [tiered retention](benchmarks/tiered-retention.md#changing-hot-days-or-raw-retention): set
> `materialize_ttl_recalculate_only = 1` before any `MODIFY TTL`, and keep the query-log TTL equal to raw
> retention.

**Makefile:** add `python3 tests/retention_static.py` to `test`, and

```make
test-tiered-retention: up ## Start the stack, then check raw retention tiers: disks, forced moves, raw = rollups (docs/benchmarks/tiered-retention.md)
	python3 tests/tiered_retention.py
```
