# Prefix talkers rollup (T12): prototype size study

Candidate: a 1-hour rollup `sanzu.flows_prefix_1h` keyed by (hour, exporter, in/out boundary, sampling rate,
src prefix, dst prefix), the prefix a /24 for IPv4 (IPv4-mapped IPv6) and a /48 for native IPv6, summing
`bytes`, `packets`, `flow_count`; SummingMergeTree, 365 days. It would answer "which networks talk to which
networks over the past year" with raw kept for 15 days.

## Decision

**Not kept. No migration 0213, no Top talkers panel.** On-disk bytes per day at 50,000 flows/s with the zipf
defaults would be **21.0 % of flows_local** per day; the threshold stated before measuring was **<= 5 %**
("so a year of it costs <= ~1.2x the 15 days of raw"). A year of this rollup would be **5.1x** the 15 days of raw.

| | value |
|---|---|
| flows_local bytes per flow (shared dataset, 3M rows, `OPTIMIZE FINAL`) | 39.22 B |
| flows/day at 50,000/s | 4.32e9; flows_local 169.4 GB/day |
| rollup rows per raw row at N = 1.8e8 flows/hour (extrapolated, see below) | 0.690 |
| rollup bytes per row on disk (3M-row hour, measured) | 11.91 B |
| rollup bytes/day | 35.5 GB = **20.96 %** of flows_local/day (threshold 5 %) |
| a year (365 d) of rollup | 12.96 TB = 5.10x the 15 days of raw (2.54 TB) |
| break-even rollup bytes per row for 5 % | 2.84 B (the `bytes` column alone is 2.73 B/row, `packets` 2.64 B/row) |

**Operating point: 50,000 flows/s, i.e. N = 180,000,000 flows per hourly bucket (extrapolated from the measured N = 3M).** Main driver: the number of rows, not their width. The reason is not the byte width of a row but their number: with 50,000 flows/s a prefix-pair key is still
almost unique per flow. Of 3,000,000 flows, 2,516,650 distinct (exporter, boundaries, sampling rate, src /24|/48,
dst /24|/48) keys exist; 78.4 % of keys were seen exactly once. A rollup that keeps 0.69 rows per raw row
does not aggregate.

## Method

Rollup rows per raw row are a function of N = flows per bucket = rate x bucket length, because the generator
draws flows i.i.d. (check below); this is the method of `docs/benchmarks/rollup-ratio.md` (U1, branch
`am/wb-u1-ratio-storage`: `uniqExact(key)` over random chunks of N raw rows, fitted and extrapolated). Script:
`loadtest/study/prefix_rollup.py` (python3 stdlib + the ClickHouse HTTP port from `./.env`; `--help`).

```
python3 loadtest/study/prefix_rollup.py prep                  # random-order scratch copy of the shared dataset
python3 loadtest/study/prefix_rollup.py ratio                 # rows per raw row vs N, fit, hold-out, extrapolation
python3 loadtest/study/prefix_rollup.py bytes --one-hour      # real SummingMergeTree table, OPTIMIZE FINAL, bytes/row
python3 loadtest/study/prefix_rollup.py verdict --rows-per-raw 0.6901 --rollup-bytes-per-row 11.91 --raw-bytes-per-row 39.22
```

Data: `/home/henryjc/coding/sanzu-orch/data/wave-b/flows_A.native.zst`, 3,000,000 rows, zipf defaults (100k
src/dst addresses, 20k AS pairs, skew 1.0), enrichers on. The prefix expression is total (no throwing case, so
an MV built on it cannot fail on rows raw accepts, exactly-once condition 2):
`IPv6CIDRToRange(addr, if(addr BETWEEN ::ffff:0.0.0.0 AND ::ffff:255.255.255.255, 120, 48)).1`; the family is
read from the address, not from `ip_version`.

### Rows per raw row vs N (measured: mean of up to 5 disjoint random chunks)

| N flows per hour bucket | chunks | rollup rows | rows per raw row | spread between chunks |
|---|---|---|---|---|
| 1,000 | 5 | 999.4 | 0.9994 | 0.10 % |
| 10,000 | 5 | 9,951 | 0.9951 | 0.10 % |
| 100,000 | 5 | 96,738 | 0.9674 | 0.07 % |
| 300,000 | 5 | 281,452 | 0.9382 | 0.06 % |
| 1,000,000 | 3 | 893,051 | 0.8931 | 0.01 % |
| 3,000,000 (all) | 1 | 2,516,650 | 0.8389 | - |

i.i.d. check: two disjoint halves of 1.5M rows give 1,311,279 and 1,312,012 keys (0.06 % apart).

### Extrapolation (EXTRAPOLATED beyond N = 3M)

Model: power law `groups(N) = exp(0.550) * N^0.9515`, fitted on the last 3 measured points (residuals -0.29 %,
+0.61 %, -0.32 %). Hold-out (predict each larger point from the 3 below it): +2.7 %, +3.5 %, +2.7 %, i.e. the
power law **over**-predicts growth slightly (the true curve flattens), so the figures below are somewhat
high. The result does not depend on it: the keys are 78 % singletons at N = 3M, so the pair space is far from
saturated and the true ratio stays near the 0.8 measured, not near the 0.05-0.2 the threshold would need.

| flows/s | N = flows/hour | rollup rows/hour | rows per raw row |
|---|---|---|---|
| 1,000 | 3.6M | 3.0M | 0.834 (extrap., barely beyond the data) |
| 10,000 | 36M | 26.9M | 0.746 (extrap.) |
| **50,000** | **180M** | **124.2M** | **0.690 (extrap.)** |
| 200,000 | 720M | 464.6M | 0.645 (extrap.) |

To pass 5 % at 11.9 B/row the rollup would need <= 0.16 rows per raw row at 50,000 flows/s, 4.2x fewer than
extrapolated, with the measured curve at 0.84 and falling slowly.

### Bytes per rollup row (measured)

All 3M source rows stamped into one hour, grouped by the rollup key (2,516,650 rows), `OPTIMIZE FINAL`:
29,960,812 bytes compressed = **11.91 B per rollup row** (86.0 B uncompressed), 9.99 B per raw row covered.

| column | B/row |
|---|---|
| dst_prefix | 3.86 |
| bytes | 2.73 |
| packets | 2.64 |
| src_prefix | 2.16 |
| flow_count | 0.38 |
| exporter_address, sampling_rate, time_received, boundaries | 0.15 together |

A rollup of 1.8e8 flows in an hour is sorted more densely than this 3M-flow hour, so its bytes per row may
be lower; even at 6 B/row the ratio would be 10.6 %, twice the threshold.

Raw outputs: `results/20261209T124236Z-T12-prefix-ratio.txt`, `...-T12-prefix-bytes.txt`,
`...-T12-prefix-verdict.txt`.

## Re-measuring

`loadtest/study/prefix_rollup.py` reproduces every number (`prep`, `ratio`, `bytes --one-hour`, `verdict`, commands
above) on any raw copy: `prep --source <table>` for another dataset, `verdict --rate <flows/s>` for another rate.

## Limits

* The extrapolation from 3M to 180M flows per bucket is 60x beyond the data; see the hold-out and the
  singleton argument above. A measurement at the real N needs a generated hour at 50,000 flows/s (180M rows);
  not run on this shared host.
* The zipf generator draws source and destination independently from 100k addresses; real traffic is more
  structured (a few services talk to many clients), which would give fewer distinct prefix pairs. The decision
  is made for the stated generator defaults, as specified. If a real network's prefix pairs per hour are
  known, `prefix_rollup.py ratio` run on a copy of its flows gives the real curve.
* Only /24 and /48 were measured. Coarser prefixes (/16) were not.
* Reconciliation (exactly-once condition 6): nothing was added, so nothing to reconcile. Had the table been kept
  it would have been "not covered by reconciliation" or added to the reconcile.

## Proposed docs/rollups.md text

> **Prefix talkers (evaluated, not kept).** A 1-hour rollup by source /24 (/48 for IPv6) and destination
> prefix would not aggregate: at the zipf defaults it keeps 0.84 rows per flow at 3M flows per hour and an
> estimated 0.69 at 50,000 flows/s, 11.9 bytes per row, i.e. about 21 % of the raw table's bytes per day for a
> year of history (5x the 15 days of raw). Prefix-level questions beyond 15 days are not answerable from the
> rollups; use the AS and country columns of the 1h rollup, or export raw. See `docs/benchmarks/prefix-talkers.md`.
