# Distinct-address sketch tables (T10)

`sanzu.flows_distinct_5m` / `flows_distinct_1h` (migration `0211_distinct_sketch.sql`) keep one
`uniqCombined64(P)` state per (time bucket, exporter, in/out interface, in/out boundary) for `src_addr` and
`dst_addr`. "How many distinct source / destination addresses in the last 30 days" merges states
(`uniqCombined64Merge(P)`) instead of scanning raw flows (raw keeps 15 days). The rollups carry no addresses,
so this is the only long-range source for the question. Values are estimates; the dashboard never shows one
without its measured error.

## Decision

Precision: P = 14

Error string: `estimated; RMSE 1.0 %, max 2.9 % (40 seeds + zipf data)`

Pick rule (stated before measuring): the smallest P in {12, 14, 17} whose RMSE is <= 1.0 % in every measured
configuration with cardinality >= 1000; if none, P = 17.

| P | worst RMSE, cardinality >= 1000 | worst max abs error | passes |
|---|---|---|---|
| 12 | 2.763 % (single sketch, 1e4) | 5.248 % | no |
| **14** | **0.963 %** (zipf-style exporter-hour, pool 2e6) | **2.896 %** (shared dataset, src, exporter-hour) | **yes** |
| 17 | 0.276 % | 0.757 % | yes (larger) |

P = 14 passes with a thin margin (0.963 vs 1.0): 40 seeds put about +-11 % of relative uncertainty on an RMSE,
so other or more seeds could land above 1.0 (the script is deterministic: cityHash64 of fixed seeds, so a re-run
reproduces 0.963). The displayed string rounds up (RMSE 0.963 -> 1.0, max 2.896 -> 2.9). The 2.896 % maximum
comes from the shared zipf dataset (248 exporter-hours, no seeds); the worst maximum over the 40-seed
configurations is 2.582 %, hence "(40 seeds + zipf data)".
The shared zipf dataset (below) gives RMSE 0.600 % at P = 14, so it does not change the pick. If a later
measurement with other or more seeds puts any P = 14 configuration above 1.0 %, the rule picks P = 17 (change the precision in the
migration, the panels and this doc together).

## Method

All error numbers are counts (not load-sensitive). Script: `loadtest/study/sketch_error.py` (python3 stdlib +
ClickHouse HTTP, port from `./.env`; ClickHouse 26.8). Addresses are IPv6 values built inside ClickHouse from
`cityHash64(seed, i)`; truth is `uniqExact` over the same rows; error = (estimate - truth) / truth, 40 seeds.

```
python3 loadtest/study/sketch_error.py synthetic --seeds 40        # single sketches + merged states
python3 loadtest/study/sketch_error.py zipf-sim  --seeds 40        # power-law exporter-hours (stand-in, see Limits)
python3 loadtest/study/sketch_error.py dataset                     # per exporter-hour on the shared zipf dataset
python3 loadtest/study/sketch_error.py state-bytes                 # bytes per sketch row on disk
python3 loadtest/study/sketch_error.py insert-cost --reps 9        # INSERT CPU with / without the sketch MVs
```

Merge patterns: `day` = 288 x 5m states (each 2000 draws from a pool of 1e5 addresses) merged into one day;
`month` = 720 x 1h states (5000 draws from a pool of 1e6) merged into 30 days. Raw results:
`results/20261209T120828Z-T10-synthetic-error.txt`, `...-T10-zipf-sim.txt`, `...-T10-state-bytes.txt`,
`...-T10-insert-cost.txt`, `...-T10-dataset.txt`, `...-T10-dataset-sketch-table.txt`.

## Error vs uniqExact (RMSE % / max |error| %, 40 seeds)

| configuration | mean cardinality | P=12 | P=14 | P=17 |
|---|---|---|---|---|
| single sketch | 100 | 0.000 / 0.000 | 0.000 / 0.000 | 0.000 / 0.000 |
| single sketch | 1,000 | 1.192 / 2.400 | 0.563 / 1.600 | 0.000 / 0.000 |
| single sketch | 10,000 | 2.763 / 5.140 | 0.575 / 1.330 | 0.175 / 0.430 |
| single sketch | 100,000 | 1.591 / 3.781 | 0.747 / 1.892 | 0.235 / 0.555 |
| single sketch | 1,000,000 | 2.159 / 5.210 | 0.841 / 2.582 | 0.276 / 0.755 |
| day: 288 x 5m states merged | 99,673 | 1.606 / 3.639 | 0.741 / 1.863 | 0.233 / 0.524 |
| month: 720 x 1h states merged | 972,617 | 2.110 / 5.128 | 0.790 / 2.350 | 0.263 / 0.757 |
| power-law exporter-hour, pool 2e5 (zipf-sim) | 107,111 | 1.570 / 5.248 | 0.747 / 1.544 | 0.212 / 0.465 |
| power-law exporter-hour, pool 2e6 (zipf-sim) | 200,819 | 1.774 / 3.910 | 0.963 / 2.537 | 0.210 / 0.639 |
| shared zipf dataset, exporter-hour, src_addr (248 exporter-hours with >= 1000 distinct) | 4,312 | 1.281 / 4.097 | 0.600 / 2.896 | 0.107 / 0.644 |
| shared zipf dataset, exporter-hour, dst_addr (246) | 4,340 | 1.361 / 5.126 | 0.600 / 1.888 | 0.089 / 0.468 |

Merging states does not add error beyond the sketch's own (day and month rows are in line with single
sketches of the same size). Small sets are stored exactly (see the bytes table: up to about 100-1,000 addresses per state)
and are counted exactly.

## State bytes per sketch row on disk (compressed / data of one row)

| addresses in the row | P=12 | P=14 | P=17 |
|---|---|---|---|
| 10 | 87 B | 87 B | 87 B |
| 100 | 809 B | 809 B | 809 B |
| 1,000 | 1.6 KB | 3.4 KB | 8.0 KB |
| 10,000 | 3.1 KB | 9.3 KB | 30.0 KB |
| 100,000 and more | 3.1 KB | 12.3 KB | 81-98 KB |

A row holds two states (`src_addrs`, `dst_addrs`), so a row with large cardinalities costs about 2 x 12.3 KB at
P = 14 and 2 x 98 KB at P = 17 (8x). Rows are per (bucket, exporter, interface pair, boundary pair): sketch bytes
follow the number of such keys, not the flow rate. The sketch tables have fewer keys than the rollups (no
sampling rate, AS, country, protocol, ... in the key), but the number of rows is not measured here against a
real key population; U1's T8 table (`docs/benchmarks/rollup-ratio.md`) gives the key counts.

## INSERT cost of the two MVs

50,000 rows inserted into `sanzu.flows_local` on one replica (4 interfaces x 50 exporters, 40,000 distinct sources,
9,000 distinct destinations, hour 2 days ago), paired alternating, 9 reps per arm; "without" detaches the two
sketch MVs on that replica (the three rollup MVs stay). CPU = UserTime + SystemTime of the INSERT from
`system.query_log`. Host load average (1 min) 28-30 per rep (shared host; the columns are in the raw file).

| arm | median CPU for 50,000 rows | median duration |
|---|---|---|
| with sketch MVs | 340 ms | 437-681 ms range |
| without | 292 ms | 267-570 ms range |

The sketch MVs add about 48 ms CPU per 50,000 rows (+16 %, but rep-to-rep spread is +-30 %, so read it as
"tens of ms"). The absolute value is far inside the sink's 30 s INSERT timeout. An earlier run at load 48-150
gave the same order (+19 %, +32 %) and is not kept. Connect rows/s before/after is measured by the lead in
one window for all of wave-b.

## Edge rows and exactly-once conditions

- Target tables are `ReplicatedAggregatingMergeTree` with `replicated_deduplication_window = 250000` (0211 set 100000; 0216 raises it to 250000, equal to raw's and the rollups', and sets `replicated_deduplication_window_seconds = 3600` explicitly on all six tables), `ON CLUSTER`,
  `_local` + Distributed pair, TTL 90 d (5m) / 365 d (1h), like the rollups.
  *(2026-12-09: migration `0214` shortens the 5m TTL to 30 d; [tiered-retention.md](tiered-retention.md#5-minute-sketch-retention).)*
- The MVs only call `toStartOfFiveMinutes` / `toStartOfHour` and `uniqCombined64State` over a non-nullable
  `IPv6`: nothing can throw on a row raw accepts. `tests/distinct_sketch.py` inserts edge rows (`::`,
  IPv4-mapped, zero interface indexes, empty boundary strings, zero ports, zero bytes, sampling rate 0) and
  checks they land in the sketch.
- Sketch tables are not counts and are **not covered by reconciliation** (`sanzu.rollup_reconcile` reads only
  `flows_{1m,5m,1h}`; the test asserts no reconcile object mentions `flows_distinct`).
- New rows only: no backfill (states cannot be rebuilt from the rollups).

## Dashboard

Traffic overview: "Distinct source addresses", "Distinct destination addresses" (stats) and "Distinct source /
destination addresses per bucket" (time series), reading `sanzu.${sketch_table}` (5m up to 90 days of range,
else 1h). Title, panel description and legend carry the error string above;
`tests/dashboards_static.py` requires them to equal the `Error string:` line of this document and the merge
precision to equal `Precision: P =` above. The description also says what a sampled-flow address count means:
addresses are those of stored flow records, so with sampling the value is a lower bound of the number of hosts.

*2026-12-09: with `0214` the panels read the 5m table only when the range **starts** within the last 30 days, and filter whole buckets instead of `$__timeFilter` ([tiered-retention.md](tiered-retention.md#5-minute-sketch-retention); passes on a Docker stack, [results](results/20261209T224047Z-T13-stack-tests.txt)).*

## Limits

- The shared dataset (`data/wave-b/flows_A.native.zst`, 3,000,000 rows, 260 exporters, one hour: 11:48-11:55)
  was loaded into `sanzu.flows_local` (through a scratch table in small blocks, the container's 1.8 GiB
  memory limit rejects one big block through the rollup MVs), which also filled the sketch tables;
  merging `flows_distinct_1h_local` per exporter gives the same 0.600 % / 2.896 % as the raw `uniqExact`
  comparison (`results/*-T10-dataset-sketch-table.txt`), so the MV path adds no error. It holds one hour, so
  per-exporter-hour cardinalities are small (mean 4,300); the larger cardinalities come from the synthetic
  and `zipf-sim` rows (40 exporter-hours of 300,000 flows with a power-law rank distribution over 2e5 / 2e6
  addresses, generated in ClickHouse, not the T7 address sequence).
- Errors are for random-like address hashes. `uniqCombined64` hashes the 16-byte value, so address structure
  (sequential /24s) does not matter; no structure-specific bias was found in the synthetic sets, which are random.
- 40 seeds give a coarse RMSE (about +-11 %).
- INSERT CPU numbers are from a loaded shared host.

## Proposed docs/rollups.md text

> ### Distinct source / destination addresses (sketch tables)
>
> *(Proposed text as of 0211; since `0214` the 5m table is kept 30 days.)*
> `flows_distinct_5m` (90 days) and `flows_distinct_1h` (365 days) hold `uniqCombined64(14)` states of `src_addr`
> and `dst_addr` per bucket, exporter, interface pair and boundary pair, filled by materialized views on
> `flows_local` from migration 0211 on (no backfill). `uniqCombined64Merge(14)` over any set of rows estimates
> the distinct addresses: measured against `uniqExact` over 40 seeds and the shared zipf dataset the RMSE is at most
> 1.0 % and the maximum error 2.9 % (from the zipf dataset; cardinalities from 1,000 to 1,000,000, single sketches and 288 x 5 min / 720 x 1 h merged states;
> below about 1,000 addresses per row the count is exact). The Traffic overview panels show it labelled
> "estimated; RMSE 1.0 %, max 2.9 % (40 seeds + zipf data)". With sampling, distinct addresses are of stored flow records
> only (a lower bound of the hosts). A row costs up to 2 x 12 KB at precision 14. The sketch tables are not counts
> and are not covered by the rollup reconciliation. The two materialized views add about 48 ms CPU (+16 %) per
> 50,000 inserted rows on top of the rollups.
