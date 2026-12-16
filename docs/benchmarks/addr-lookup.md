# Raw address lookup (T11): bloom_filter skip index vs address projection

"Which flows involve 203.0.113.7?" over the 15 days of `sanzu.flows_local` filters on `src_addr` / `dst_addr`,
which are not in the sort key (`toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index`),
so every granule is read. This study compares two ways to answer it from raw, on 102M rows.

## Decision

**Adopt: bloom_filter skip indexes `src_addr_bf` and `dst_addr_bf`, `TYPE bloom_filter(0.01) GRANULARITY 4`
(migration `0212_addr_index.sql`).** Do not adopt the address projections.

Adoption rule (stated before measuring): adopt the one with the best CPU per lookup whose storage overhead is
<= 15 % of flows_local and whose INSERT CPU overhead is <= 10 %; if neither qualifies, adopt nothing.

| candidate (src + dst) | storage vs flows_local | INSERT CPU (50k rows) | CPU per lookup, geo-mean of 4 classes vs no index | gates |
|---|---|---|---|---|
| bloom_filter, GRANULARITY 1 | 1.70 B/row = **4.6 %** | +8.7 % | x0.198 | pass (insert is close to the limit) |
| **bloom_filter, GRANULARITY 4** | 1.39 B/row = **3.7 %** | **+0.8 %** | **x0.191** | **pass, best of the passing** |
| projection ordered by `src_addr` + one by `dst_addr` (`SELECT addr, _part_offset`) | 11.24 B/row = **30.1 %** | **+21.8 %** | x0.100 | **fails both** |
| projection by `src_addr` only | 5.62 B/row = 15.1 % | not measured | n/a | fails storage by a hair (15.06 %), and leaves dst unindexed |

* Storage % is bytes/row of the index or projection over the bytes/row of `flows_local` with realistic time
  order: 37.32 B/row (102M rows, `sanzu_study.big`; the shared dataset itself is 39.22 B/row). Against the
  other table below (random times, 70.9 B/row, which compresses the raw columns badly) the projection pair is
  15.9 % and still fails; the bloom filters are 2.4 % / 2.0 %.
* G1 and G4 are equal within the measurement noise on lookup CPU (x0.198 vs x0.191); G4 is a quarter smaller
  and its INSERT cost is lower, so the rule's tie goes to G4.
* The projection is the better *lookup* (x0.100): it also helps CIDR ranges and busy addresses, which a bloom
  filter cannot. It costs 8x the storage and 25x the INSERT CPU of the bloom filter. Its two gates are the
  reason it is not adopted; if the 15 % storage gate were relaxed to ~30 %, the projection would be the
  answer for operators who look up CIDRs a lot (see Limits).

## What the bloom filter does and does not do

| predicate class (src side, 15 days, 102M rows) | no index CPU | bloom G4 CPU | projection CPU |
|---|---|---|---|
| rare IP (8-12 rows) | 10,816 ms | **363 ms (x0.034, 30x less)** | 178 ms (x0.016) |
| busy IP (rank 1 of the zipf, 650k rows) | 4,272 ms | 4,139 ms (x0.97, no help) | 2,761 ms (x0.65) |
| IPv6 /64 CIDR (2,040 rows) | 4,569 ms | 4,763 ms (x1.04, no help) | 2,457 ms (x0.54) |
| rare IP + exporter + proto | 9,591 ms | **372 ms (x0.039, 26x less)** | 173 ms (x0.018) |

CPU ms = User + System time summed over the class's queries (3 addresses per class for rare / combined, 1 for the
others), median of 5 paired reps. Equality only: a bloom filter answers `col = value`, not a range, and a host
that talks in every granule (the busy IP) has nothing to prune. This is why the dashboard change below only
adds the exact-address conjunct; CIDR searches are unchanged (full scan of the time range, as today).

## Method

All commands run from the repo root against a scratch ClickHouse-only stack (`docker compose -f
deploy/docker/clickhouse.yaml`, two replicas, 26.8.55.16, 2 GB per replica) on a shared host. Script:
`loadtest/study/addr_lookup.py` (python3 stdlib + the ClickHouse HTTP port from `./.env`; `--help` on every
subcommand). The study runs on scratch tables in database `sanzu_study`, never on `sanzu.flows_local`.

### Dataset

`/home/henryjc/coding/sanzu-orch/data/wave-b/flows_A.native.zst` (3,000,000 rows, zipf defaults, enrichers on;
see its README) loaded into `sanzu_study.src`, then scaled to **102,000,000 rows** inside ClickHouse:

```
zstd -dc flows_A.native.zst | clickhouse-client -q "INSERT INTO sanzu_study.src FORMAT Native"
python3 loadtest/study/addr_lookup.py scale --table big  --layout clustered   # sensitivity layout
python3 loadtest/study/addr_lookup.py scale --table big2 --layout spread      # decision layout
```

34 copies, inserted one by one in 500,000-row blocks (the container memory limit rejects bigger blocks).
Every copy re-stamps `time_received` / flow start / end, remaps `src_addr` and `dst_addr` by xor-ing the low 32 bits
with a salt (8 salt classes, so the address pool grows from 99k to 789k while IPv4/IPv6 family, IPv6 /64 prefixes
and the zipf rank distribution are kept), and offsets `kafka_offset` by copy. Table layout equals `flows_local`
(same PARTITION BY / ORDER BY), 15 daily partitions, `OPTIMIZE ... FINAL`, 15 parts of ~6.8M rows.

* `spread` (the decision layout): each row gets a pseudo-random `time_received` over the 15 days. An address
  then appears throughout the retention, like a real busy host. This table compresses the raw columns badly
  (70.9 B/row).
* `clustered` (sensitivity): copy k is one 7.7-minute window in day k mod 15. 37.3 B/row, like real flows_local,
  but an address lives in only ~4 short windows, which flatters every index for busy hosts. Its results are in
  `results/20261209T125829Z-T11-bench-clustered.txt` and are **not** used for the decision (it measured the
  busy IP at x0.13 for the bloom filter: an artifact, the spread layout shows x0.97).

### Candidates, one table

Both tables carry every candidate at once; the variant is chosen per query with settings, so the data is
identical for every variant:

| variant | settings |
|---|---|
| none | `use_skip_indexes=0, optimize_use_projections=0` |
| bf_g1 | `optimize_use_projections=0, ignore_data_skipping_indices='src_bf4,dst_bf4'` |
| bf_g4 | `optimize_use_projections=0, ignore_data_skipping_indices='src_bf1,dst_bf1'` |
| proj | `use_skip_indexes=0, optimize_use_projections=1` |

all with `use_query_condition_cache=0` (the condition cache remembers matching granules and made every repeat
of a query an index lookup for every variant, including `none`; an early run showed it, and was discarded).
Indexes: `bloom_filter(0.01) GRANULARITY 1` and `4` on `src_addr`, `dst_addr`. Projections:
`PROJECTION src_proj (SELECT src_addr, _part_offset ORDER BY src_addr)` and the same for `dst_addr` (a
projection index: the sorted address plus the row offset into the part, so any column can be read without a
full row copy; a `SELECT *` projection would copy all of flows_local, ~100 % storage, and was not built).

```
python3 loadtest/study/addr_lookup.py prep  --table big2 --no-prov
python3 loadtest/study/addr_lookup.py pick  --table big2          # prints the predicates
python3 loadtest/study/addr_lookup.py bench --table big2 --reps 5
python3 loadtest/study/addr_lookup.py insert --table big --reps 15 --per-rep 10
```

### Lookup query and predicate classes

The raw-flows dashboard query: the 17 columns of its table, `WHERE <predicate> ORDER BY time_received DESC
LIMIT 1000`, no time filter (the whole 15 days). Classes: rare IP (3 addresses with 8, 8 and 12 rows of the
789k); busy IP (rank 1, 649,910 rows = 0.64 %); IPv6 /64 CIDR as `addr >= lo AND addr <= hi` (2,040 rows);
rare IP AND exporter AND proto (3 addresses, 4 rows each). Predicates are chosen deterministically by
`pick` (`results/20261209T131725Z-T11-predicates-spread.txt`).

### Measurement

Per query: `system.query_log` `UserTimeMicroseconds + SystemTimeMicroseconds`, `read_rows`, `read_bytes`,
`SelectedMarks`; `max_threads=4`. 5 reps after one discarded warm-up pass, variants alternating in a
different order each rep, `/proc/loadavg` recorded per rep (all reps ran at load average 4.0-23.7; the script
refuses to run a rep at >= 32). Raw per-rep rows: `results/20261209T131725Z-T11-bench-spread.txt`.

## Results (spread layout, 102M rows, median of 5 paired reps)

| class | variant | CPU ms (min-max) | read_rows | read_bytes | marks | load avg per rep |
|---|---|---|---|---|---|---|
| rare IP | none | 10,816 (10,004-13,478) | 306,229,376 | 8.58 GB | 37,932 | 4.0, 6.8, 11.8, 9.7, 23.5 |
| | bf_g1 | 363 (344-592) | 3,130,477 | 91.7 MB | 361 | |
| | bf_g4 | 363 (295-514) | 4,146,107 | 120 MB | 480 | |
| | proj | 178 (159-194) | 458,752 | 13.9 MB | 37,932 | |
| busy IP | none | 4,272 (3,833-6,359) | 102,167,431 | 2.87 GB | 12,644 | 4.8, 12.3, 11.4, 11.8, 23.2 |
| | bf_g1 | 4,225 (4,080-6,188) | 102,167,304 | 2.87 GB | 12,643 | |
| | bf_g4 | 4,139 (4,027-4,753) | 102,167,431 | 2.87 GB | 12,644 | |
| | proj | 2,761 (2,680-4,704) | 102,167,304 | 2.87 GB | 12,644 | |
| IPv6 /64 CIDR | none | 4,569 (4,271-5,388) | 109,451,730 | 3.24 GB | 12,644 | 5.7, 11.7, 10.2, 16.6, 20.2 |
| | bf_g1 | 4,751 (4,156-5,409) | 109,451,730 | 3.24 GB | 12,644 | |
| | bf_g4 | 4,763 (4,411-8,993) | 109,451,730 | 3.24 GB | 12,644 | |
| | proj | 2,457 (1,878-2,714) | 22,624,143 | 684 MB | 12,644 | |
| rare IP + exporter + proto | none | 9,591 (9,087-12,691) | 174,149,806 | 7.84 GB | 21,435 | 6.1, 12.5, 8.8, 18.2, 18.1 |
| | bf_g1 | 423 (317-480) | 1,763,576 | 77.8 MB | 206 | |
| | bf_g4 | 372 (311-436) | 2,347,136 | 104 MB | 275 | |
| | proj | 173 (129-195) | 278,528 | 6.7 MB | 21,435 | |

(`read_rows` / `read_bytes` / `marks` are sums over the class's 3 queries for rare / combined, 1 query otherwise.
For `proj` the marks column counts the main table's pre-filter marks; `read_rows` is what was read.)

The bloom filter reads about 1 % of the granules for a rare address: that is its false-positive rate
(`bloom_filter(0.01)`), 361 of 37,932 marks for G1.

Reading the projection rows: for the busy IP and the /64 CIDR the projection saves CPU mostly by not reading
the other columns of the scanned rows (busy IP), or by reading 5x fewer rows (CIDR). For "rare IP + exporter +
proto" it was the best here. On the clustered layout (first bench file) the same class read 22M rows with the
projection (x0.80), so there the optimizer apparently kept the primary-key path on `exporter_address` instead
(the projection is chosen by estimated marks; I did not investigate further). It is not a guarantee.

## Storage (`sizes`)

| | bytes | B/row | % of `big` (37.32 B/row) | % of `big2` (70.93 B/row) |
|---|---|---|---|---|
| src_addr_bf G1 | 86.8 MB (big2) / 62.5 MB (big) | 0.851 / 0.613 | 1.64 % | 1.20 % |
| dst_addr_bf G1 | 86.8 MB / 62.5 MB | 0.851 / 0.613 | | |
| src_addr_bf G4 | 70.7 MB / 46.4 MB | 0.693 / 0.455 | 1.22 % | 0.98 % |
| dst_addr_bf G4 | 70.7 MB / 46.4 MB | 0.693 / 0.455 | | |
| src_proj | 573 MB / 518 MB | 5.62 / 5.08 | 13.6 % | 7.9 % |
| dst_proj | 573 MB / 518 MB | 5.62 / 5.08 | | |
| prov_bm (exactly-once, for reference) | 1.19 MB (big) | 0.012 | 0.03 % | |

The first column of bytes is `big2` (the decision table), the second `big`. The % columns are per column
(the 4.6 / 3.7 / 30.1 % in the decision table are the src + dst pair over 37.32 B/row, using the `big2`
bytes/row of the index, which is the larger of the two layouts). Raw: `results/20261209T131601Z-T11-prep-spread.txt`,
`results/20261209T134724Z-T11-sizes-clustered.txt`.

## INSERT CPU (exactly-once condition 5)

`loadtest/study/addr_lookup.py insert`: 50,000 rows staged in a Memory table, `INSERT ... SELECT` into empty
MergeTree tables with `prov_bm` plus the candidate (so the delta is the candidate alone), `max_threads =
max_insert_threads = 1`, paired alternating (order flipped each rep), 15 reps, each rep the mean of 10
inserts. CPU = User + System time of the INSERT query. Load average 7.5-8.5 on every rep.

| variant | median CPU ms per 50k INSERT | duration ms | vs base | min of reps |
|---|---|---|---|---|
| base (prov_bm only) | 83.2 | 85 | - | 73.1 |
| bf_g1 | 90.5 | 91 | +8.7 % | 79.5 (+8.7 %) |
| **bf_g4** | 83.9 | 84 | **+0.8 %** | 75.5 (+3.3 %) |
| proj (src + dst) | 101.3 | 104 | **+21.8 %** | 89.6 (+22.5 %) |

Absolute: ~85-100 ms for 50,000 rows, against the sink's 30 s INSERT timeout (0.3 %). Two earlier runs with
one INSERT per rep were noisier (G4 +9.8 % and +15.1 %, G1 +17.5 % and +4.5 %, projection +43 % and +46 %):
a single 50k INSERT is ~100 ms, rep to rep spread is +-15 %. The run above averages 10 inserts per rep and is
the one reported; the projection fails the 10 % gate in all three runs, G4 passes in the one with enough
averaging, G1 is within 1.3 points of the limit. Background merges are not in these numbers (an index or
projection is also rebuilt on merge). The tables are `sanzu_study.ins_*`, not the replicated `flows_local` with
its rollup MVs: those MVs are identical for every variant, so they cancel in the delta. The Connect rows/s
before/after is the lead's single window for all of wave B.

## The exactly-once projection `prov_bm` coexists (condition 4a)

Measured with `prov_bm`, which `prov_units` has since replaced (same projection plus the `sanzu_unit` key; not measured again here).

`prov_bm` from `am/lead-exactly-once`'s `0203_exactly_once.sql` was applied by hand on the scratch stack
(never committed), then the bloom filters and projections were added next to it. The sink's offset lookup
(the query in `enrichers/sink/ch_http.go` `Lookup`) was run through `EXPLAIN indexes = 1, projections = 1`:

* on `sanzu_study.big` (102M rows, `prov_bm` + 4 bloom filters + 2 address projections): reads
  `ReadFromMergeTree (prov_bm)`, 1 of 138 granules, 64 rows, **6.3 ms CPU**
  (`results/20261209T130535Z-T11-prov-bm-explain.txt`);
* on the real replicated `sanzu.flows_local` after migration 0212 (3M rows): `ReadFromMergeTree (prov_bm)`,
  4 of 178 granules (`results/20261209T134430Z-T11-migration-0212-check.txt`).

The skip index never competes with the projection (the lookup filters `kafka_partition`, `kafka_offset` and the
day, not an address). An address query that also matched an address projection would choose between
projections by estimated marks, which is why only the skip index is adopted: one projection on the table.
Lightweight `DELETE` on flows_local already fails with `prov_bm`; skip indexes do not change that
(use `ALTER ... DELETE SETTINGS mutations_sync = 2`).

## MATERIALIZE is an operator step (condition 4b)

`ALTER TABLE ... MATERIALIZE INDEX` is a mutation of every existing part on every replica. It hardlinks the
unchanged column files and writes only the index files, so the rewrite volume is the index size (0.7 B/row
per index: 71 MB per index at 102M rows); the parts' own data is not copied.
First-time durations on the 102M-row, 15-part table (one replica, wall-clock, load average 4-23):
`src_addr_bf` G1 8.1 s, `dst_addr_bf` G1 6.5 s, G4 7.1 s and 6.5 s; the projections 22.5 s and 23.6 s
(`results/20261209T131601Z-T11-prep-spread.txt`; the earlier clustered build at load average 37-50 took
10-13 s per index and 38-50 s per projection). At 50,000 flows/s the table holds ~640x more rows (15 days =
65 G rows): expect minutes to tens of minutes per index per replica, in the background; until a part is
materialized it answers address lookups as before (slowly, correctly), and new parts get the index on INSERT.
Watch: `SELECT * FROM system.mutations WHERE database = 'sanzu' AND table = 'flows_local' AND NOT is_done`.
The migration issues the two MATERIALIZE statements without waiting for them (the migration runner returns
at once).

## Migration 0212 (applied by hand and by the runner)

```
ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
    ADD INDEX IF NOT EXISTS src_addr_bf src_addr TYPE bloom_filter(0.01) GRANULARITY 4,
    ADD INDEX IF NOT EXISTS dst_addr_bf dst_addr TYPE bloom_filter(0.01) GRANULARITY 4;
ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}' MATERIALIZE INDEX src_addr_bf;
ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}' MATERIALIZE INDEX dst_addr_bf;
```

Checked on the scratch stack with data (3M rows loaded into the real `flows_local`, `prov_bm` applied by hand
first): applied by `clickhouse-migrate`, the SQL file re-run by hand a second time, and the runner re-run
(a third application): all clean, both replicas show `src_addr_bf`, `dst_addr_bf` (granularity 4) and
`prov_bm`, every MATERIALIZE mutation `is_done` on both replicas
(`results/20261209T134430Z-T11-migration-0212-check.txt`). On a fresh stack see "Acceptance checks" below.
One observation: the first `clickhouse-migrate` run applied the DDL and then stalled on recording the
migration in `schema_migrations` (the INSERT never reached the server's query log); I killed it and re-ran,
which re-applied the (idempotent) migration and recorded it. I could not reproduce it and have no
explanation; it happened while the host was loaded.

## Dashboard (grafana/dashboards/raw-flows.json)

The old filter, `isIPAddressInRange(replaceRegexpOne(toString(src_addr), ...), ...)`, applies a function to the
stringified column, so no index or key can use it. For every address filter the table panel now also carries

```
AND (trimBoth(${src:sqlstring}) = '' OR position(trimBoth(${src:sqlstring}), '/') > 0
     OR src_addr = toIPv6OrDefault(trimBoth(${src:sqlstring})))
```

(same for `dst`). Grafana substitutes the textbox as a literal, so ClickHouse folds the constant parts and the
filter becomes `src_addr = <const>` for an exact address (EXPLAIN on `big2`: `src_addr_bf` 128 of 12,644
granules) and `true` for an empty box or a CIDR (CIDR behaviour unchanged). The new clause is implied by the
old one for an exact address, so results do not change; an IPv4 text is mapped to `::ffff:a.b.c.d`, how raw
stores it. `tests/dashboards_static.py` checks both conjuncts are present and that `0212_addr_index.sql` adds
the two indexes. Variable descriptions tell the user that exact addresses are fast and CIDRs scan.

## Limits

* **Equality only.** A CIDR search (the dashboard accepts one) and a very busy host still scan the whole
  time range: 4.6 s of CPU per lookup at 102M rows, about 640x that at 50,000 flows/s over 15 days. The
  dashboard's default window is 15 minutes; users who search a CIDR over 15 days should narrow it. The
  projection is the answer to CIDRs (x0.54 here) at 30 % storage and +22 % INSERT CPU; not adopted.
* **False positives scale with the table.** `bloom_filter(0.01)` reads ~1 % of the granules for a rare
  address whatever the table size: 1 % of 102M rows today, 1 % of 65 G rows at 50,000 flows/s. A 0.001 filter
  costs about 1.5x the bytes; not measured.
* Addresses are remapped copies of one 3M-row dataset: the zipf shape and the families are real, but the
  pool of 789k addresses and the 4x repetition of every address (the rarest address has 4 rows) are not.
  Real rare hosts have 1-3 rows; the index result for them is the same (one granule plus the false-positive floor).
* The projection and bloom variants live in one table and are switched per query; real production would have
  one of them. Their sizes and INSERT costs were measured on separate tables as described above.
* **Wall-clock p50/p95 under concurrency: not measured.** The host is shared, and wave-b had no quiet window with
  the 102M-row table loaded, so no wall-clock latency claim is made. To measure it, rebuild the table
  (about 15 minutes: `addr_lookup.py scale --table big2 --layout spread`, then `prep --table big2 --no-prov`) and run
  `python3 loadtest/study/addr_lookup.py conc --table big2 --clients 8 --queries 200` on a quiet host.
  Every decision above rests on CPU time, which does not need a quiet window.

## Acceptance checks

* Fresh stack (`docker compose -f deploy/docker/clickhouse.yaml down -v`, then `up -d --wait`): `clickhouse-migrate`
  applied 0001..0302 including `0212_addr_index.sql`; then the SQL file was run by hand twice more
  (`clickhouse-client --multiquery < clickhouse/migrations/0212_addr_index.sql`) without error; on both replicas
  `src_addr_bf` and `dst_addr_bf` (granularity 4) exist and all 6 MATERIALIZE mutations are done; re-running
  the runner reports `0 applied, 12 already applied`.
* `make check`: ok (6 targets).
* `python3 tests/dashboards_static.py`: ok; fails on the pre-change `raw-flows.json` (both address conjuncts reported).

## Proposed docs/rollups.md text

> **Searching raw flows by address.** `flows_local` has bloom_filter skip indexes on `src_addr` and `dst_addr`
> (`GRANULARITY 4`, 1 % false-positive rate, migration 0212, about 0.7 bytes per row per column). An exact
> address in the Raw flows dashboard reads ~1 % of the granules instead of all of them: a lookup over 15 days of
> 102M rows used 0.36 s of CPU instead of 10.8 s. The index does not help CIDR ranges or addresses that appear
> in nearly every granule (a busy host); those scan the selected time range, so narrow it. After the migration
> the indexes are built for existing parts by a background mutation (`SELECT * FROM system.mutations WHERE
> NOT is_done`); until it finishes, old parts answer as before, only slower.

## Proposed docs/schema.md text

> `sanzu.flows_local` skip indexes (0212): `src_addr_bf`, `dst_addr_bf` — `bloom_filter(0.01)`, granularity 4,
> on `src_addr` / `dst_addr`. They coexist with projection `prov_bm` (0203): the sink's offset lookup still
> reads `prov_bm`.

(`prov_bm` has since been replaced by `prov_units`; [schema.md](../schema.md) has the current text.)
