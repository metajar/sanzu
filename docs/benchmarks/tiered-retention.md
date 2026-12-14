# T13: tiered raw retention

Raw flows (`sanzu.flows_local`) keep **3 days on the data disk, then move to a `cold` disk, and are
deleted after 15 days** (migration `0213_raw_tiered.sql`, storage policy `sanzu_tiered` in
`clickhouse/config/server/config.d/storage.xml`). Total raw retention is unchanged (PRD S5/X3). Rollups
and sketch tables stay on the data disk. Docker and the Helm chart are wired
([chart README](../../deploy/helm/README.md#tiered-raw-storage): `clickhouse.coldStorage`, upgrade order; installed on kind, single node: [results](results/20261210T012013Z-T13-helm-kind.txt)).

**Status (2026-12-09): run on the Docker stack** (ClickHouse 26.8.55.16): the stack tests on a fresh stack and
the upgrade from a stack without 0213/0214 pass ([Tests](#tests)). The Helm chart was installed on kind (single node,
[results](results/20261210T012013Z-T13-helm-kind.txt)): upgrade from 0.1.1 with no row lost, a fresh install with `coldStorage.enabled`, forced
moves and the deletion of both ClickHouse pods with totals unchanged. Not run: several nodes or shards, a real storage driver (`fsGroup`), Helm 3, `existingSecret`, switching `coldStorage` and moves by TTL over days,
a full data disk, `move_factor`, deletion at day 15, and anything about speed. The sizing numbers are arithmetic on one measured
number. [What the ALTERs do](#what-the-alters-do) says which claims were observed and which are source reading.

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
- Exactly-once replays: a re-read Kafka batch makes the sink look up its offsets in `flows_local` (the
  `prov_units` projection, which works on either volume). With `flows-raw` kept 48 h (the default) replayed
  rows are younger than the 3 hot days. If you keep `flows-raw` longer than 3 days, or replay older rows
  from the DLQ (kept 168 h), those lookups read parts on `cold` and catch-up is slower. Moves keep part
  names, so the rollup heal (which follows `system.part_log`) is not affected (exactly-once lead,
  2026-12-09; not measured).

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

**Every other table with a delete TTL too** (the rollups, the sketch tables): set
`materialize_ttl_recalculate_only = 1` before changing its TTL. They have `ttl_only_drop_parts = 1`, and
without the setting ClickHouse 26.8.55.16 empties expired parts inside the mutation, after which every later
mutation of that table (an `ALTER ... DELETE` of one address, say) stays unfinished
([results](results/20261209T224047Z-T13-alter-probes.txt): `p_plain` against `p_recalc`). In one try, a server restart cleared such a
stuck mutation ([SQL repro](results/20261209T225124Z-T13-ttl-mutation-repro.sql); one replica only).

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

## What the ALTERs do

Source: `github.com/ClickHouse/ClickHouse`, tag `v26.8.55.16-lts`. "Observed" is on a ClickHouse 26.8.55.16
server in Docker: [stack tests](results/20261209T224047Z-T13-stack-tests.txt), [upgrade](results/20261209T224047Z-T13-upgrade.txt),
[ALTER probes](results/20261209T224047Z-T13-alter-probes.txt) ([script](results/20261209T224047Z-T13-alter-probes.py)).

| claim | observed | where in the source |
|---|---|---|
| A policy change is refused unless the new policy has each old volume by name with its disks; the built-in policy is volume `default` = disk `default`. | Yes, going back to `default` is refused with that reason. A policy with a volume named `hot` was not tried. | `src/Disks/StoragePolicy.cpp`: `checkCompatibleWith`, constructor |
| `materialize_ttl_after_modify` defaults to 1; a `MODIFY TTL` that changes the TTL then adds a `MATERIALIZE TTL` mutation. With 0 it adds none. | Yes, both. | `src/Core/Settings.cpp`; `src/Storages/AlterCommands.cpp`: `getMutationCommands`; `StorageReplicatedMergeTree::alter` |
| With a move rule next to the delete rule, that mutation rewrites every column. | Yes (`MutationAllPartColumns`). | `src/Interpreters/MutationsInterpreter.cpp` (`MATERIALIZE_TTL` branch); `StorageInMemoryMetadata::hasOnlyRowsTTL` |
| With `materialize_ttl_recalculate_only = 1` it only recalculates the times: existing parts get the new move and delete times. For Wide parts other column files are hardlinked; Compact (small) parts are rewritten whole. | Yes for a Wide part (`MutationSomePartColumns`, new times, moved to `cold`). Hardlinks and Compact parts not checked. | `src/Storages/MergeTree/MutateTask.cpp`: `shouldExecuteTTL`, `rewritesAllPartColumns` |
| A part with no recorded time for a move rule is skipped by the mover, so old parts stay put; their recorded delete time still applies. | Yes: after the upgrade the old parts kept name and disk, with the 15-day delete time and no move time. The deletion itself was not waited for. | `MergeTreeDataPartTTLInfo.cpp`: `selectTTLDescriptionForTTLInfos`; `MergeTreePartsMover.cpp` |
| A merge of parts with missing TTL times calculates them, so a merged old part would get the move rule. Only parts that still merge are affected (in practice the current day's). | No. | `src/Storages/MergeTree/MergeTask.cpp`: `checkAllTTLCalculated` |
| An insert whose move time is already past goes to `cold` (`perform_ttl_move_on_insert` defaults to true). Late data and DLQ replays older than 3 days land there. | Yes: rows 4 days old were on `cold` on both replicas at the first look after the insert. | `MergeTreeData::tryReserveSpacePreferringTTLRules`; `src/Disks/VolumeJBOD.cpp` |
| The server image's entrypoint creates and chowns the directories of the configured disks. | Yes. | `docker/server/entrypoint.sh` |

Hence the statement form in 0213: `MODIFY TTL ... SETTINGS materialize_ttl_after_modify = 0`. The other
safe form, `materialize_ttl_recalculate_only = 1`, would give old parts a move time at once and so start
moving up to 12 days of raw to the cold disk during the upgrade (about 2 TB per replica at 50,000 flows/s).

## 5-minute sketch retention

`flows_distinct_5m` keeps **30 days** (was 90; migration `0214_distinct_5m_ttl.sql`). `flows_distinct_1h`
stays at 365.

**Why.** The sketch tables' size follows the exporter and interface population as well as the flow rate.
Per replica, from [storage.md](storage.md) "Distinct-address sketch tables", multiplied out:

| flows/s | 5m per day | kept 90 d | kept 30 d | 1h kept 365 d | basis |
|---|---|---|---|---|---|
| 1,000 | 1.1 GB | 95 GB | 32 GB | 0.33 TB | 5m bytes per flow measured at this bucket size |
| 10,000 | 9.0 GB | 0.81 TB | 0.27 TB | <= 3.3 TB | 5m measured; 1h extrapolated |
| 50,000 | <= 45 GB | <= 4.0 TB | <= 1.35 TB | <= 3.5 TB | extrapolated, upper bound |

The numbers are for the zipf generator with 260 exporters and 100,000 addresses per side; "measured" means
the bytes per flow at that bucket size, the totals are arithmetic. At 90 days the 5m sketch could be
larger than the 15 days of raw it was derived from (<= 4.0 TB against 2.50 TB at 50,000 flows/s); at 30
days it is at most about half of it. Beyond 30 days the 1h sketch answers the same question from the same flows;
what is lost is the 5-minute grain, so distinct counts for sub-hour windows more than 30 days old.

**Dashboard routing** (Traffic overview, variable `sketch_table`): the 5m table only when the range
**starts** within the last 30 days, else 1h. By age and not by length: a short window 60 days ago must
not read an emptied table. A "Last 30 days" range usually reads 1h, because `now()` is evaluated a moment
after the range was.

The three panels no longer use `$__timeFilter`: a bucket is stamped with its start, so a window shorter
than a bucket (any 15-minute window on the 1h table) would match no row and show **0 addresses**. They
take every bucket that overlaps the range instead:
`time_received >= toStartOfInterval($__fromTime, INTERVAL ${sketch_res} SECOND) AND time_received <= $__toTime`.
The value can therefore include addresses seen up to one bucket outside the range (5 minutes or an hour);
the panel descriptions say so.

**Existing parts are materialized**, the opposite of 0213. Left alone, parts written before 0214 would keep
their 90-day delete time, so the table would shrink only after 90 days. 0214 first sets
`materialize_ttl_recalculate_only = 1` (it stays on), then changes the TTL: the mutation only recalculates the
delete times, and ordinary TTL merges drop the expired parts. **Without that setting it must not be done.** The
first version of 0214 left it out; on this delete-only table ClickHouse then empties expired parts inside the
mutation (`ExecutableTaskDropTTLExpiredPartsDecorator`), and on the upgrade run every later `ALTER ... DELETE`
on the table stayed unfinished, waiting for a part name that did not exist. `tests/distinct_sketch.py
--upgrade-verify` now checks that a later mutation finishes, and `tests/dashboards_static.py` that the setting
comes first. **The upgrade deletes the 5m sketches older than 30 days; they cannot be rebuilt** (the 1h states
remain). An operator who wants to keep 90 days must change 0214 before running it; afterwards, a longer TTL
only affects what is still stored.

## Tests

- `python3 tests/retention_static.py` (no stack): the TTL, the policy, the query-log coupling and the
  Compose mounts. Run on 2026-12-09: passes, and fails on seven doctored copies (materialize left on, 30-day
  delete, unknown volume, hot volume renamed, 2 hot days, a missing cold volume, a missing `storage.xml` mount).
- `tests/tiered_retention.py` (`make test-tiered-retention`): **passes** on a fresh stack. Policy and TTL on both
  replicas and no `MATERIALIZE TTL` mutation; rows at now-1h and now-4d on the right disks; forced moves in both
  directions with raw = flows_1m/5m/1h = inserted totals before and after each, per replica and through the
  Distributed tables. Not covered: deletion at day 15 (only the recorded delete time is checked), `move_factor`,
  a full disk, moves under heavy load.
- 5m sketch retention: `tests/dashboards_static.py` (in `make test`) checks the last TTL the migrations give the
  table, the setting before it, the routing variable and the panel filter. `make test-distinct-sketch` (TTL on
  both replicas, the filter on a 1-minute window) and `make test-dashboards` **pass** on a fresh stack
  ([results](results/20261209T224047Z-T13-stack-tests.txt)).
- Upgrade path: **passes** ([results](results/20261209T224047Z-T13-upgrade.txt)). A stack of base commit `ffb482d`
  (migrations without 0213/0214) with generator traffic and seeded old rows, then the new Compose file and
  migrations. Old parts unchanged on the data disk; 45-day-old 5m sketch rows gone, 5-day-old and 1h rows kept;
  no unfinished mutation; raw and rollup totals of the generator rows identical before and after on both
  replicas (Connect stopped while comparing). The steps (the recorded run also stopped
  Connect and compared the totals):

  ```sh
  git show ffb482d:deploy/docker/clickhouse.yaml > deploy/docker/clickhouse.yaml
  mkdir /tmp/t13 && mv clickhouse/migrations/021[34]_*.sql /tmp/t13/
  make up
  python3 tests/tiered_retention.py --upgrade-seed /tmp/t13/upgrade.json
  python3 tests/distinct_sketch.py --upgrade-seed
  git checkout deploy/docker/clickhouse.yaml && mv /tmp/t13/*.sql clickhouse/migrations/
  make up
  python3 tests/tiered_retention.py --upgrade-verify /tmp/t13/upgrade.json
  python3 tests/distinct_sketch.py --upgrade-verify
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

**5-minute sketch retention** (0214):

- **CHANGELOG.md**, under Unreleased: "`flows_distinct_5m` now keeps 30 days instead of 90 (migration
  `0214`). Upgrading deletes 5-minute sketches older than 30 days; hourly sketches (365 days) are
  unchanged. The distinct-address panels read the 5-minute table for ranges starting within 30 days and
  count every whole bucket that overlaps the range." Also change "(90 days)" in the Unreleased sketch entry.
- **docs/rollups.md**: "(90 days)" to "(30 days)"; "read `flows_distinct_5m` for ranges up to 90 days" to
  "read `flows_distinct_5m` for ranges that start within the last 30 days, else `flows_distinct_1h`, over
  every whole bucket that overlaps the range"; in "Disk of the sketch tables" the 5m totals become 0.27 TB
  (10,000 flows/s) and up to 1.35 TB (50,000 flows/s) kept 30 days.
- **docs/schema.md**: `TTL` "90 days (5m)" to "30 days (5m)".
- **docs/benchmarks/distinct-sketch.md** (dashboard section and proposed text) and **pubhtml/**
  (`architecture/storage.html`, `druid/gaps.html`, `druid/migration.html`, schema reference, search
  index): the same "90 days" for the 5m sketch.
