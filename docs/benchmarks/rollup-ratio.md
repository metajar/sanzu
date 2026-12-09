# T8: how many rollup rows per raw row?

Study of `flows_1m`, `flows_5m` and `flows_1h` (migrations 0100-0102) at realistic cardinalities
(the zipf generator, [loadtest/README.md](../../loadtest/README.md#realistic-cardinality-zipf-mode)),
and of which key columns drive the row count. Everything here is a count (rows, distinct keys), not a
timing, so the numbers do not depend on host load. Scripts: `loadtest/study/dataset.sh`,
`loadtest/study/rollup_ratio.py`. Related: [storage.md](storage.md) (bytes per flow, T9).

> **Read this first: these numbers are an upper bound for this generator, not a forecast for real
> traffic.** The zipf generator draws every dimension (exporter, interfaces, AS pair, countries, own
> prefix, ...) **independently** per flow, which is the worst case for a rollup: the key space is
> close to the product of the domains. Real traffic is strongly correlated (an interface pair sees a
> limited set of AS pairs, a prefix sits in one country), so real rollups repeat keys far more. A
> synthetic bounded-correlation model below (each interface sees at most K AS pairs; labelled
> synthetic, not measured traffic) gives 0.38 rows per raw row at K = 10 and 0.77 at K = 100 for the
> same 3 million flows, against 0.96 independent. Measure real flows (`rollup_ratio.py --source`) before
> sizing.

## Findings

1. **At zipf cardinalities the rollups barely aggregate.** One rollup bucket holding N flows has about
   0.93-0.97 rows per raw row at N = 3 million flows (the largest N measured) and 0.998 at N = 60,000
   (1 minute at 1,000 flows/s). Rows per raw row fall slowly with N; the fitted extrapolation (upper
   bound, marked) gives 0.82-0.92 for one hour at 200,000 flows/s. A rollup row costs about as many bytes
   as a raw row (see storage.md), so with these keys the three rollups together are larger than the raw
   table they summarise (43 bytes against 39 bytes per raw flow).
2. **Which columns drive the rows** (N = 3M, run A): the AS pair (`src_as`, `dst_as`) -52 to -60 % when
   removed; the interface indexes with their attributes -19 to -36 %; the two countries -4 to -10 %; the
   own-prefix attributes (`*_net_*`) -2 to -5 %; the header fields (proto, tcp_flags, ToS, ...) -0.2 to
   -0.3 %. Everything else (exporter name/site/role, interface names/descriptions/speeds, `sampling_rate`,
   `flow_type`) is a function of columns that stay in the key and changes nothing alone. Dropping all
   geography at once (AS pair, countries, `*_net_*`) leaves 0.006 rows per raw row: the rollups would be
   ~160x smaller.
3. **Enricher outputs are free as key columns.** Every output of netbox_device, netbox_interface and
   customer on the bench fleet (`exporter_nb_*`, `in/out_if_nb_*`, `src/dst_customer_*`) adds **+0.00 %**
   rows at N = 100k, 1M and 3M, because each is a function of `exporter_address`, `in/out_if_index` or
   the own prefix. (Table below; this holds when the NetBox data really is per device/interface, as in the
   fleet; a customer map finer than the own prefix would add rows.)
4. **Per-flow columns are what a rollup must not carry:** `src_port` +4.4 %, `dst_port` +4.3 %,
   `src_addr` +4.2 %, a /24 (v4) or /48 (v6) source prefix +3.9 % at N = 3M (run A; +2.6 to +6.9 % over
   the four runs), and the gap widens with N because the key space saturates and these columns keep
   splitting groups: at 50,000 flows/s `src_port` adds +4.4 % in a 1-minute bucket (N = 3M, measured),
   +6.8 % in 5 minutes and +11 % in an hour (extrapolated). With correlated keys the same columns cost
   far more (synthetic K = 10: +159 % at N = 3M), see the model section: whether a port or address in a
   rollup is affordable depends entirely on how well the rest of the key already collapses.
5. **Column-removal ranking at N = 3M, run A** (rows removed when dropped from the key; groups of columns
   that are functions of each other are removed together): AS pair -60.4 %; interface indexes with their
   attributes -26.4 %; countries -6.2 %; own-prefix attributes (src+dst) -3.3 %; `tcp_flags`, `ip_tos`,
   `forwarding_status`, `proto`, `ip_version` together -0.2 % (in this generator `ip_tos` and
   `forwarding_status` are constant and `tcp_flags` takes 2 values, so they cost nothing; real traffic
   varies more in them: the correlated model shows -2 to -4 % for the header fields). Single-column rows are
   in the per-dimension table.
6. **The distinct-count settings matter less than the key structure**: 2,000 AS pairs instead of 20,000
   moves 1h/5m/1m at N = 3M from 0.957 to 0.934; 200,000 pairs to 0.971; 1M addresses (reaching the key
   only through country and `*_net_*`) to 0.971.
7. **The model is checked against the tables.** A re-stamped insert of 999,394 raw rows into the real MVs,
   after `OPTIMIZE ... FINAL`, produces exactly the predicted number of rows in all three rollups (1m
   994,995; 5m and 1h 980,633; differences 0).

## Method

Flows are drawn independently, so the number of rollup rows a bucket produces depends only on N, the
number of flows in the bucket (= flows/s x bucket seconds), not on the time they arrive in. For a rollup
tier with key K (the GROUP BY of 0100-0102 without the time bucket: 33 columns, checked against the live
`flows_1h_local` sorting key), `groups(N) = uniqExact(K)` over a chunk of N raw rows in random order, and
`rows per raw row = groups(N) / N`.

- Random order: the study copies the raw rows into `sanzu_study.<label>_src`, `ORDER BY cityHash64(all
  columns)`; chunks are `LIMIT N OFFSET i*N` of that table, so they are disjoint. N in {1e3, 1e4, 1e5,
  3e5, 1e6, 3e6, all}; the mean of up to 5 chunks (fewer when the data is short) is reported, with the
  min..max over chunks. `uniqExact` runs on `cityHash64(key tuple)`; 64-bit collisions at 3M groups are
  expected ~1e-6 groups.
- **The iid assumption is tested** by comparing the first and the second half of the data in time and
  two random halves, at every N that fits (table below): the four values differ by at most 0.1 %.
  (Time halves would differ if the generator drifted; it does not.)
- Beyond the largest measured N, `groups(N)` is a power law `a * N^b` fitted by least squares in log-log
  to the last three measured points, capped at `groups <= N`. Between measured points the curve is
  interpolated in log-log. Values past the data are marked `(extrap.)`. The model's residuals and a
  hold-out test (predict each of the last three measured points from the three below it) are shown.
  The curve flattens as keys saturate, so a power law fitted to the last points over-predicts: **an
  extrapolated rows-per-raw-row is an upper bound**, how loose is unknown without larger data.
- Per-dimension: `uniqExact` over the key with one column (or a group of columns that are functions of
  each other) removed, and over the key plus one candidate column, on the same N rows.
- Cross-check: `--crosscheck` inserts N re-stamped raw rows (random time within one 5-minute window,
  60 days ahead) into `sanzu.flows_local`, so the three MVs fire, runs `OPTIMIZE ... FINAL` on the
  rollups, compares row counts with `uniqExact((bucket, key))` of the raw rows, and drops the partitions.

## Environment

One shared 16-vCPU / 31 GB host (load average 8 to 200 during the runs; irrelevant for counts), docker
compose stack of this worktree (slot 46), ClickHouse 26.8.55.16, two replicas, 1 shard, ClickHouse
containers memory-limited to 1.8 GB. Study queries run on `clickhouse-01` over HTTP. Raw outputs:

- `docs/benchmarks/results/20261209T143643Z-T8-flowsA-v2.txt`
- `docs/benchmarks/results/20261209T125930Z-T8-as2000.txt`
- `docs/benchmarks/results/20261209T123908Z-T8-as200000.txt`
- `docs/benchmarks/results/20261209T130316Z-T8-addrs1m.txt`
- `docs/benchmarks/results/20261209T131344Z-T8-crosscheck.txt`
- `docs/benchmarks/results/20261209T144043Z-T8-synthetic-correlated-k10.txt`
- `docs/benchmarks/results/20261209T144440Z-T8-synthetic-correlated-k100.txt`

## Data

All runs: `LOADTEST_KEEP=1 LOADTEST_CARDINALITY=zipf make bench-loadtest` (skew 1.0, 100,000 src/dst
addresses, 20,000 src ports, 500 dst ports unless stated), then `loadtest/study/dataset.sh --export`
of `sanzu.flows_local` of `clickhouse-01` (Native, zstd) to
`/home/henryjc/coding/sanzu-orch/data/wave-b-u1/<name>.native.zst`.

| Run | Command settings | Rows used | Enrichers |
|---|---|---|---|
| **A** (= shared dataset `data/wave-b/flows_A.native.zst`, `enr_defaults`) | `LOADTEST_ENRICHERS=1 LOADTEST_RATE=20000 LOADTEST_DURATION=150`, zipf defaults (20,000 AS pairs) | 3,000,000 (260 exporters; `time_received` 2026-12-09 11:48:18 to 11:55:59 UTC, stretched by host overload: irrelevant to the iid study) | netbox_device, netbox_interface, customer on |
| as2000 | `LOADTEST_RATE=15000 LOADTEST_DURATION=200 LOADTEST_AS_PAIRS=2000` | 3,000,000 | off |
| as200000 | `... LOADTEST_AS_PAIRS=200000` | 2,841,554 (the dump also held 1,000,000 stray future-dated rows from an early cross-check test, removed with `--where "time_received < now() + INTERVAL 1 DAY"`) | off |
| addrs1m | `... LOADTEST_SRC_ADDRS=1000000 LOADTEST_DST_ADDRS=1000000` | 3,000,000 (458,000 distinct addresses seen per side) | off |

Re-run (stack with ClickHouse only is enough: `docker compose up -d --wait clickhouse-ready`):

```sh
loadtest/study/dataset.sh --into sanzu_study.enr_raw /home/henryjc/coding/sanzu-orch/data/wave-b/flows_A.native.zst
python3 loadtest/study/rollup_ratio.py --source sanzu_study.enr_raw --label enr           # prepare + ratio + dims
python3 loadtest/study/rollup_ratio.py --source sanzu_study.enr_raw --label enr --ratio --crosscheck   # needs the rollup MVs
```

(`--crosscheck` writes to `sanzu.flows_local`: run it on an idle stack, never while a load test is ingesting.)

## Results

### Run A: groups(N) and rows per raw row

### groups(N) for the full rollup key (33 columns), 3,000,000 rows

| N rows | chunks | groups (mean) | rows per raw row | min..max ratio over chunks | keys seen once (f1/N, first chunk) | local growth exponent f1/groups |
|---|---|---|---|---|---|---|
| 1,000 | 5 | 1,000 | 1.0000 | 1.0000..1.0000 | 1.0000 | 1.0000 |
| 10,000 | 5 | 9,998 | 0.9998 | 0.9997..0.9999 | 0.9994 | 0.9997 |
| 100,000 | 5 | 99,771 | 0.9977 | 0.9975..0.9978 | 0.9956 | 0.9978 |
| 300,000 | 5 | 298,039 | 0.9935 | 0.9932..0.9937 | 0.9875 | 0.9939 |
| 1,000,000 | 3 | 981,206 | 0.9812 | 0.9811..0.9813 | 0.9661 | 0.9845 |
| 3,000,000 | 1 | 2,872,493 | 0.9575 | 0.9575..0.9575 | 0.9293 | 0.9706 |

Keys seen once (f1/N) is the Good-Turing probability that the next flow opens a new key, and
f1/groups is the local slope d ln(groups) / d ln(N): it is still 0.95-0.98 at N = 3M in every run (the
key space is far from saturated), where the fitted exponents below are 0.975-0.989.

### iid check, run A

### iid check: two disjoint halves of the data (rows per raw row, full key)

| N rows | first half in time | second half in time | random half A | random half B | max rel. spread |
|---|---|---|---|---|---|
| 1,000 | 1.0000 | 1.0000 |  1.0000 | 1.0000 | 0.0 % |
| 10,000 | 0.9999 | 0.9997 |  0.9996 | 0.9999 | 0.0 % |
| 100,000 | 0.9977 | 0.9977 |  0.9977 | 0.9977 | 0.0 % |
| 300,000 | 0.9935 | 0.9934 |  0.9934 | 0.9936 | 0.0 % |
| 1,000,000 | 0.9811 | 0.9813 |  0.9811 | 0.9814 | 0.0 % |

### Fit and extrapolation, run A

### Model: power law groups(N) = exp(0.196) * N^0.9841 fitted on the last 3 measured points

Residuals of the fit (measured/fitted - 1): N=3e5 -0.22 %, N=1e6 +0.46 %, N=3e6 -0.24 %.

Hold-out (predict a measured point from the 3 below it): N=3e5 measured 298039 predicted 299246 (+0.4 %); N=1e6 measured 981206 predicted 992346 (+1.1 %); N=3e6 measured 2872493 predicted 2923553 (+1.8 %). The slope flattens with N (saturation), so extrapolation over-predicts rows: values marked EXTRAPOLATED are upper bounds.

A second extrapolation with the measured local slope at 3M (f1/groups = 0.971) instead of the fitted
exponent 0.984 gives lower values: 1h at 50,000 flows/s 0.849 (fit: 0.899), 1h at 200,000 flows/s 0.814
(0.880), 5m at 50,000 flows/s 0.914 (0.936). If the slope keeps falling beyond 3M, as it did up to 3M, the truth is
below the lower figure; read the extrapolated cells as "somewhere between 0.8 and the marked value".

### Run A: rollup rows per raw row at realistic rates

### Rollup rows per raw row (N = rate x bucket seconds)

| flows/s | 1m: N | 1m rows/raw row | 5m: N | 5m rows/raw row | 1h: N | 1h rows/raw row |
|---|---|---|---|---|---|---|
| 1,000 | 6e4 | 0.9982 | 3e5 | 0.9935 | 4e6 | 0.9570 (extrap.) |
| 10,000 | 6e5 | 0.9864 | 3e6 | 0.9575 | 4e7 | 0.9226 (extrap.) |
| 50,000 | 3e6 | 0.9575 | 2e7 | 0.9355 (extrap.) | 2e8 | 0.8992 (extrap.) |
| 200,000 | 1e7 | 0.9388 (extrap.) | 6e7 | 0.9151 (extrap.) | 7e8 | 0.8796 (extrap.) |

Rollup rows per second per rollup, run A (rows/raw row x flows/s; each row is stored on both replicas):

| flows/s | 1m rows/s | 5m rows/s | 1h rows/s |
|---|---|---|---|
| 1,000 | 998 | 993 | 957 |
| 10,000 | 9864 | 9575 | 9226 |
| 50,000 | 47875 | 46775 | 44961 |
| 200,000 | 187767 | 183017 | 175916 |

### The other runs: groups(N)

**as2000** (3,000,000 rows)

| N rows | chunks | groups (mean) | rows per raw row | min..max ratio over chunks | keys seen once (f1/N, first chunk) | local growth exponent f1/groups |
|---|---|---|---|---|---|---|
| 1,000 | 5 | 1,000 | 1.0000 | 1.0000..1.0000 | 1.0000 | 1.0000 |
| 10,000 | 5 | 9,997 | 0.9997 | 0.9996..0.9998 | 0.9996 | 0.9998 |
| 100,000 | 5 | 99,609 | 0.9961 | 0.9958..0.9963 | 0.9920 | 0.9960 |
| 300,000 | 5 | 296,741 | 0.9891 | 0.9889..0.9897 | 0.9791 | 0.9899 |
| 1,000,000 | 3 | 969,673 | 0.9697 | 0.9693..0.9699 | 0.9453 | 0.9753 |
| 3,000,000 | 1 | 2,802,577 | 0.9342 | 0.9342..0.9342 | 0.8931 | 0.9560 |

**as200000** (2,841,554 rows)

| N rows | chunks | groups (mean) | rows per raw row | min..max ratio over chunks | keys seen once (f1/N, first chunk) | local growth exponent f1/groups |
|---|---|---|---|---|---|---|
| 1,000 | 5 | 1,000 | 1.0000 | 1.0000..1.0000 | 1.0000 | 1.0000 |
| 10,000 | 5 | 9,998 | 0.9998 | 0.9995..0.9999 | 0.9996 | 0.9998 |
| 100,000 | 5 | 99,849 | 0.9985 | 0.9984..0.9987 | 0.9969 | 0.9984 |
| 300,000 | 5 | 298,707 | 0.9957 | 0.9955..0.9959 | 0.9914 | 0.9958 |
| 1,000,000 | 2 | 987,232 | 0.9872 | 0.9872..0.9872 | 0.9764 | 0.9891 |
| 2,841,554 | 1 | 2,759,950 | 0.9713 | 0.9713..0.9713 | 0.9511 | 0.9792 |

**addrs1m** (3,000,000 rows)

| N rows | chunks | groups (mean) | rows per raw row | min..max ratio over chunks | keys seen once (f1/N, first chunk) | local growth exponent f1/groups |
|---|---|---|---|---|---|---|
| 1,000 | 5 | 1,000 | 1.0000 | 1.0000..1.0000 | 1.0000 | 1.0000 |
| 10,000 | 5 | 9,998 | 0.9998 | 0.9997..1.0000 | 0.9994 | 0.9997 |
| 100,000 | 5 | 99,853 | 0.9985 | 0.9982..0.9987 | 0.9973 | 0.9986 |
| 300,000 | 5 | 298,797 | 0.9960 | 0.9959..0.9961 | 0.9920 | 0.9961 |
| 1,000,000 | 3 | 987,889 | 0.9879 | 0.9878..0.9880 | 0.9775 | 0.9895 |
| 3,000,000 | 1 | 2,912,788 | 0.9709 | 0.9709..0.9709 | 0.9498 | 0.9782 |

### The other runs: rows per raw row at realistic rates

2,000 AS pairs:

| flows/s | 1m: N | 1m rows/raw row | 5m: N | 5m rows/raw row | 1h: N | 1h rows/raw row |
|---|---|---|---|---|---|---|
| 1,000 | 6e4 | 0.9969 | 3e5 | 0.9891 | 4e6 | 0.9332 (extrap.) |
| 10,000 | 6e5 | 0.9779 | 3e6 | 0.9342 | 4e7 | 0.8817 (extrap.) |
| 50,000 | 3e6 | 0.9342 | 2e7 | 0.9009 (extrap.) | 2e8 | 0.8473 (extrap.) |
| 200,000 | 1e7 | 0.9059 (extrap.) | 6e7 | 0.8706 (extrap.) | 7e8 | 0.8188 (extrap.) |

200,000 AS pairs:

| flows/s | 1m: N | 1m rows/raw row | 5m: N | 5m rows/raw row | 1h: N | 1h rows/raw row |
|---|---|---|---|---|---|---|
| 1,000 | 6e4 | 0.9988 | 3e5 | 0.9957 | 4e6 | 0.9704 (extrap.) |
| 10,000 | 6e5 | 0.9908 | 3e6 | 0.9724 (extrap.) | 4e7 | 0.9463 (extrap.) |
| 50,000 | 3e6 | 0.9724 (extrap.) | 2e7 | 0.9554 (extrap.) | 2e8 | 0.9298 (extrap.) |
| 200,000 | 1e7 | 0.9577 (extrap.) | 6e7 | 0.9410 (extrap.) | 7e8 | 0.9158 (extrap.) |

1,000,000 addresses:

| flows/s | 1m: N | 1m rows/raw row | 5m: N | 5m rows/raw row | 1h: N | 1h rows/raw row |
|---|---|---|---|---|---|---|
| 1,000 | 6e4 | 0.9988 | 3e5 | 0.9960 | 4e6 | 0.9707 (extrap.) |
| 10,000 | 6e5 | 0.9913 | 3e6 | 0.9709 | 4e7 | 0.9464 (extrap.) |
| 50,000 | 3e6 | 0.9709 | 2e7 | 0.9556 (extrap.) | 2e8 | 0.9298 (extrap.) |
| 200,000 | 1e7 | 0.9580 (extrap.) | 6e7 | 0.9411 (extrap.) | 7e8 | 0.9158 (extrap.) |

### Cross-check against the real rollup tables

**Cross-check: N = 999,394 rows re-stamped uniformly into one 5-minute window (future date)**

| tier | uniqExact(bucket, key) of the raw rows | rows in flows_<tier>_local after OPTIMIZE FINAL | equal |
|---|---|---|---|
| 1m | 994995 | 994995 | yes |
| 5m | 980633 | 980633 | yes |
| 1h | 980633 | 980633 | yes |

Model check: predicted 5m/1h rows 980664 (interpolated) vs measured 980633; 1m rows 5 x groups(N/5) = 992103 vs 994995.

(The future-dated partition was dropped from flows_local and the three rollups afterwards.)

The model check uses run A's curve interpolated at N: 980,664 predicted against 980,633 measured for the
5m/1h count (0.003 %); the 1m figure uses 5 x groups(N/5) = 992,103 against 994,995 (-0.3 %; the five
1-minute buckets hold slightly different numbers of rows, which the single-N figure ignores). The real
loaded dataset agrees too: run A loaded through the MVs and merged holds 2,872,493 rows in `flows_1h_local`,
exactly `groups(3M)` from the table above.

### Per-dimension, run A (first N rows of the random order)

Rows per raw row with a key column, or a group of columns, removed. A column that is a function of
other key columns shows no change alone, so the groups are the informative rows.

Columns that are functions of other key columns (interface attributes of the interface index, own-prefix attributes of the prefix, AS pairs of each other in the generator) show no change when removed alone; the group rows below remove them together.

| column | distinct values (all rows) | N=1e5 | N=1e6 | N=3e6 | change at N=3e6 |
|---|---|---|---|---|---|
| (full key) | | 0.9978 | 0.9813 | 0.9575 | |
| -{AS pair (src_as+dst_as)} | | 0.8486 | 0.5562 | 0.3795 | -60.37 % |
| -{countries (src+dst)} | | 0.9944 | 0.9533 | 0.8980 | -6.22 % |
| -{AS pair + countries} | | 0.6303 | 0.2055 | 0.1115 | -88.35 % |
| -{own-prefix attrs src (net_name/site/role/tenant)} | | 0.9968 | 0.9729 | 0.9405 | -1.78 % |
| -{own-prefix attrs src+dst} | | 0.9959 | 0.9659 | 0.9260 | -3.28 % |
| -{all geo/AS/prefix (AS pair, countries, net_*)} | | 0.1820 | 0.0183 | 0.0061 | -99.36 % |
| -{interface attrs (names, descriptions, boundary, speed)} | | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -{interface indexes + attrs} | | 0.9146 | 0.7864 | 0.7046 | -26.42 % |
| -{exporter attrs (name/site/role)} | | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -{header fields (proto, tcp_flags, tos, fwd status, ip_version, flow_type, sampling_rate)} | | 0.9976 | 0.9800 | 0.9553 | -0.22 % |
| -src_country | 20 | 0.9965 | 0.9702 | 0.9337 | -2.48 % |
| -dst_country | 20 | 0.9966 | 0.9714 | 0.9364 | -2.20 % |
| -in_if_index | 1294 | 0.9977 | 0.9803 | 0.9558 | -0.18 % |
| -out_if_index | 1331 | 0.9976 | 0.9804 | 0.9559 | -0.17 % |
| -exporter_address | 260 | 0.9978 | 0.9811 | 0.9571 | -0.04 % |
| -sampling_rate | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -flow_type | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -exporter_name | 241 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -exporter_site | 31 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -exporter_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_boundary | 3 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_boundary | 3 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_as | 20000 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_as | 20000 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_site | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_tenant | 6 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_site | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_tenant | 6 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -ip_version | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -proto | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -tcp_flags | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -ip_tos | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -forwarding_status | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |

### Per-dimension, run A: candidate columns added to the key

Every enricher output column present in run A (enrichers on) is listed. "change" is relative to the full
key at the largest N.

`+x` multiplies the 1h/5m/1m row count by the shown factor for the same N. Enricher output columns are listed when present in the source (run with LOADTEST_ENRICHERS=1).

| column | distinct values (all rows) | N=1e5 | N=1e6 | N=3e6 | change at N=3e6 |
|---|---|---|---|---|---|
| +src_customer_id | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +src_customer_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +dst_customer_id | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +dst_customer_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_name | 241 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_site | 31 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_tenant | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_platform | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_type | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_type | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +src_prefix_24_48 |  | 0.9999 | 0.9984 | 0.9952 | +3.94 % |
| +dst_prefix_24_48 |  | 1.0000 | 0.9989 | 0.9969 | +4.11 % |
| +src_addr | 98624 | 0.9999 | 0.9993 | 0.9979 | +4.22 % |
| +dst_addr | 98563 | 1.0000 | 0.9993 | 0.9982 | +4.25 % |
| +dst_port | 500 | 1.0000 | 0.9995 | 0.9984 | +4.27 % |
| +src_port | 20000 | 1.0000 | 0.9998 | 0.9993 | +4.37 % |

### Candidate columns at the N of each tier (10,000 and 50,000 flows/s)

Rows added by the column = groups(key + column) / groups(key) - 1 at N = flows/s x bucket seconds, from a power-law curve per column fitted to the measured N (measured up to N = 3,000,000). `(extrap.)` = beyond the data, an estimate.

| added column | 1m @ 10k/s (N=6e5) | 5m @ 10k/s (N=3e6) | 1h @ 10k/s (N=4e7) | 1m @ 50k/s (N=3e6) | 5m @ 50k/s (N=2e7) | 1h @ 50k/s (N=2e8) |
|---|---|---|---|---|---|---|
| +src_port | +1.4 % | +4.4 % | +8.3 % (extrap.) | +4.4 % | +6.8 % (extrap.) | +11.0 % (extrap.) |
| +dst_port | +1.3 % | +4.3 % | +8.1 % (extrap.) | +4.3 % | +6.6 % (extrap.) | +10.8 % (extrap.) |
| +src_addr | +1.3 % | +4.2 % | +8.0 % (extrap.) | +4.2 % | +6.5 % (extrap.) | +10.6 % (extrap.) |
| +dst_addr | +1.3 % | +4.2 % | +8.0 % (extrap.) | +4.2 % | +6.6 % (extrap.) | +10.7 % (extrap.) |
| +src_prefix_24_48 | +1.3 % | +3.9 % | +7.4 % (extrap.) | +3.9 % | +6.1 % (extrap.) | +9.9 % (extrap.) |
| +dst_prefix_24_48 | +1.3 % | +4.1 % | +7.7 % (extrap.) | +4.1 % | +6.4 % (extrap.) | +10.3 % (extrap.) |

### Per-dimension across the four runs (N = all rows of each run)

| column group removed from the key | A: rows/raw row at N=all (change vs full key) | as2000: rows/raw row at N=all (change vs full key) | as200000: rows/raw row at N=all (change vs full key) | addrs1m: rows/raw row at N=all (change vs full key) |
|---|---|---|---|---|
| -{AS pair (src_as+dst_as)} | 0.3795 (-60.37 %) | 0.3794 (-59.39 %) | 0.3882 (-60.03 %) | 0.4692 (-51.67 %) |
| -{countries (src+dst)} | 0.8980 (-6.22 %) | 0.8443 (-9.62 %) | 0.9301 (-4.24 %) | 0.9196 (-5.29 %) |
| -{AS pair + countries} | 0.1115 (-88.35 %) | 0.1116 (-88.05 %) | 0.1150 (-88.16 %) | 0.1846 (-80.98 %) |
| -{own-prefix attrs src (net_name/site/role/tenant)} | 0.9405 (-1.78 %) | 0.9089 (-2.70 %) | 0.9595 (-1.22 %) | 0.9494 (-2.22 %) |
| -{own-prefix attrs src+dst} | 0.9260 (-3.28 %) | 0.8874 (-5.01 %) | 0.9493 (-2.27 %) | 0.9269 (-4.54 %) |
| -{all geo/AS/prefix (AS pair, countries, net_*)} | 0.0061 (-99.36 %) | 0.0061 (-99.35 %) | 0.0064 (-99.34 %) | 0.0061 (-99.37 %) |
| -{interface attrs (names, descriptions, boundary, speed)} | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| -{interface indexes + attrs} | 0.7046 (-26.42 %) | 0.5959 (-36.21 %) | 0.7843 (-19.26 %) | 0.7504 (-22.71 %) |
| -{exporter attrs (name/site/role)} | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| -{header fields (proto, tcp_flags, tos, fwd status, ip_version, flow_type, sampling_rate)} | 0.9553 (-0.22 %) | 0.9311 (-0.33 %) | 0.9698 (-0.15 %) | 0.9693 (-0.17 %) |

| column added to the key | A: rows/raw row at N=all (change vs full key) | as2000: rows/raw row at N=all (change vs full key) | as200000: rows/raw row at N=all (change vs full key) | addrs1m: rows/raw row at N=all (change vs full key) |
|---|---|---|---|---|
| +src_customer_id | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +src_customer_name | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +dst_customer_id | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +dst_customer_name | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +exporter_nb_name | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +exporter_nb_site | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +exporter_nb_role | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +exporter_nb_tenant | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +exporter_nb_platform | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +in_if_nb_name | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +in_if_nb_description | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +in_if_nb_speed | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +in_if_nb_type | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +out_if_nb_name | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +out_if_nb_description | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +out_if_nb_speed | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +out_if_nb_type | 0.9575 (+0.00 %) | 0.9342 (+0.00 %) | 0.9713 (+0.00 %) | 0.9709 (+0.00 %) |
| +src_prefix_24_48 | +6.1 % (extrap.) (+9.9 % (extrap.)) | 0.9920 (+6.19 %) | 0.9969 (+2.64 %) | 0.9963 (+2.61 %) |
| +dst_prefix_24_48 | +6.4 % (extrap.) (+10.3 % (extrap.)) | 0.9947 (+6.48 %) | 0.9981 (+2.76 %) | 0.9977 (+2.75 %) |
| +src_addr | +6.5 % (extrap.) (+10.6 % (extrap.)) | 0.9965 (+6.67 %) | 0.9987 (+2.82 %) | 0.9989 (+2.88 %) |
| +dst_addr | +6.6 % (extrap.) (+10.7 % (extrap.)) | 0.9970 (+6.72 %) | 0.9989 (+2.84 %) | 0.9990 (+2.89 %) |
| +dst_port | +6.6 % (extrap.) (+10.8 % (extrap.)) | 0.9972 (+6.74 %) | 0.9990 (+2.85 %) | 0.9990 (+2.89 %) |
| +src_port | +6.8 % (extrap.) (+11.0 % (extrap.)) | 0.9989 (+6.93 %) | 0.9996 (+2.91 %) | 0.9996 (+2.95 %) |

(The enricher columns exist only in run A; they are all empty in the others and therefore add nothing there.)

### Per-tier N for 10,000 and 50,000 flows/s: what a candidate column adds, run A

Address and port columns grow with N, so the cost depends on the tier and the rate. Per candidate a power
law is fitted to its own measured `groups(N)` (measured to N = 3M); cells beyond are marked.

Rows added by the column = groups(key + column) / groups(key) - 1 at N = flows/s x bucket seconds, from a power-law curve per column fitted to the measured N (measured up to N = 3,000,000). `(extrap.)` = beyond the data, an estimate.

| added column | 1m @ 10k/s (N=6e5) | 5m @ 10k/s (N=3e6) | 1h @ 10k/s (N=4e7) | 1m @ 50k/s (N=3e6) | 5m @ 50k/s (N=2e7) | 1h @ 50k/s (N=2e8) |
|---|---|---|---|---|---|---|
| +src_port | +1.4 % | +4.4 % | +8.3 % (extrap.) | +4.4 % | +6.8 % (extrap.) | +11.0 % (extrap.) |
| +dst_port | +1.3 % | +4.3 % | +8.1 % (extrap.) | +4.3 % | +6.6 % (extrap.) | +10.8 % (extrap.) |
| +src_addr | +1.3 % | +4.2 % | +8.0 % (extrap.) | +4.2 % | +6.5 % (extrap.) | +10.6 % (extrap.) |
| +dst_addr | +1.3 % | +4.2 % | +8.0 % (extrap.) | +4.2 % | +6.6 % (extrap.) | +10.7 % (extrap.) |
| +src_prefix_24_48 | +1.3 % | +3.9 % | +7.4 % (extrap.) | +3.9 % | +6.1 % (extrap.) | +9.9 % (extrap.) |
| +dst_prefix_24_48 | +1.3 % | +4.1 % | +7.7 % (extrap.) | +4.1 % | +6.4 % (extrap.) | +10.3 % (extrap.) |

## Synthetic bounded-correlation model (not measured traffic)

To see how much of the ratio is the generator's independence, `rollup_ratio.py --correlate K` rebuilds
the scratch table with the AS pair and both countries replaced by functions of `(exporter_address,
in_if_index, original pair id mod K)`: each (exporter, ingress interface) sees at most K distinct AS
pairs, and the countries follow the pair. Everything else (prefixes, interfaces, header fields) is
unchanged, so the model only bounds the AS/country part of the independence; the own-prefix attributes
are still independent of interface and AS. It is a model, not data from a network.

```sh
python3 loadtest/study/rollup_ratio.py --source sanzu_study.enr_raw --label corr10 --correlate 10
```

**K = 10** groups(N):

| N rows | chunks | groups (mean) | rows per raw row | min..max ratio over chunks | keys seen once (f1/N, first chunk) | local growth exponent f1/groups |
|---|---|---|---|---|---|---|
| 1,000 | 5 | 999 | 0.9992 | 0.9980..1.0000 | 1.0000 | 1.0000 |
| 10,000 | 5 | 9,934 | 0.9934 | 0.9930..0.9938 | 0.9861 | 0.9931 |
| 100,000 | 5 | 93,962 | 0.9396 | 0.9384..0.9410 | 0.8812 | 0.9391 |
| 300,000 | 5 | 251,732 | 0.8391 | 0.8388..0.8396 | 0.7062 | 0.8419 |
| 1,000,000 | 3 | 619,310 | 0.6193 | 0.6191..0.6195 | 0.3968 | 0.6408 |
| 3,000,000 | 1 | 1,137,575 | 0.3792 | 0.3792..0.3792 | 0.1866 | 0.4920 |

Rows per raw row (N = rate x bucket seconds; extrapolated cells marked):

| flows/s | 1m: N | 1m rows/raw row | 5m: N | 5m rows/raw row | 1h: N | 1h rows/raw row |
|---|---|---|---|---|---|---|
| 1,000 | 6e4 | 0.9513 | 3e5 | 0.8391 | 4e6 | 0.3703 (extrap.) |
| 10,000 | 6e5 | 0.7045 | 3e6 | 0.3792 | 4e7 | 0.1679 (extrap.) |
| 50,000 | 3e6 | 0.3792 | 2e7 | 0.2268 (extrap.) | 2e8 | 0.0966 (extrap.) |
| 200,000 | 1e7 | 0.2449 (extrap.) | 6e7 | 0.1409 (extrap.) | 7e8 | 0.0600 (extrap.) |

Column groups removed (N = 3M):

| column group removed | | N=1e5 | N=1e6 | N=all | change at N=all |
|---|---|---|---|---|---|
| (full key) | | 0.9384 | 0.6193 | 0.3792 | |
| -{AS pair (src_as+dst_as)} | | 0.9374 | 0.6159 | 0.3766 | -0.69 % |
| -{countries (src+dst)} | | 0.9384 | 0.6193 | 0.3792 | +0.00 % |
| -{AS pair + countries} | | 0.6317 | 0.2053 | 0.1115 | -70.59 % |
| -{own-prefix attrs src (net_name/site/role/tenant)} | | 0.8716 | 0.4025 | 0.1943 | -48.77 % |
| -{own-prefix attrs src+dst} | | 0.7448 | 0.1809 | 0.0610 | -83.90 % |
| -{all geo/AS/prefix (AS pair, countries, net_*)} | | 0.1821 | 0.0183 | 0.0061 | -98.39 % |
| -{interface attrs (names, descriptions, boundary, speed)} | | 0.9384 | 0.6193 | 0.3792 | +0.00 % |
| -{interface indexes + attrs} | | 0.7736 | 0.4173 | 0.2523 | -33.46 % |
| -{exporter attrs (name/site/role)} | | 0.9384 | 0.6193 | 0.3792 | +0.00 % |
| -{header fields (proto, tcp_flags, tos, fwd status, ip_version, flow_type, sampling_rate)} | | 0.9300 | 0.5977 | 0.3657 | -3.55 % |

Candidate columns at the tier N (10k and 50k flows/s):

Rows added by the column = groups(key + column) / groups(key) - 1 at N = flows/s x bucket seconds, from a power-law curve per column fitted to the measured N (measured up to N = 3,000,000). `(extrap.)` = beyond the data, an estimate.

| added column | 1m @ 10k/s (N=6e5) | 5m @ 10k/s (N=3e6) | 1h @ 10k/s (N=4e7) | 1m @ 50k/s (N=3e6) | 5m @ 50k/s (N=2e7) | 1h @ 50k/s (N=2e8) |
|---|---|---|---|---|---|---|
| +src_port | +41.3 % | +159.1 % | +475.7 % (extrap.) | +159.1 % | +328.8 % (extrap.) | +889.4 % (extrap.) |
| +dst_port | +40.4 % | +152.5 % | +448.5 % (extrap.) | +152.5 % | +312.1 % (extrap.) | +827.8 % (extrap.) |
| +src_addr | +40.8 % | +155.7 % | +461.8 % (extrap.) | +155.7 % | +320.3 % (extrap.) | +857.8 % (extrap.) |
| +dst_addr | +40.9 % | +156.1 % | +463.5 % (extrap.) | +156.1 % | +321.3 % (extrap.) | +861.8 % (extrap.) |
| +src_prefix_24_48 | +39.8 % | +148.6 % | +432.9 % (extrap.) | +148.6 % | +302.4 % (extrap.) | +793.0 % (extrap.) |
| +dst_prefix_24_48 | +40.3 % | +151.7 % | +445.6 % (extrap.) | +151.7 % | +310.3 % (extrap.) | +821.3 % (extrap.) |

**K = 100** groups(N):

| N rows | chunks | groups (mean) | rows per raw row | min..max ratio over chunks | keys seen once (f1/N, first chunk) | local growth exponent f1/groups |
|---|---|---|---|---|---|---|
| 1,000 | 5 | 1,000 | 0.9998 | 0.9990..1.0000 | 1.0000 | 1.0000 |
| 10,000 | 5 | 9,985 | 0.9985 | 0.9983..0.9988 | 0.9977 | 0.9989 |
| 100,000 | 5 | 98,696 | 0.9870 | 0.9865..0.9874 | 0.9746 | 0.9873 |
| 300,000 | 5 | 288,976 | 0.9633 | 0.9628..0.9636 | 0.9302 | 0.9655 |
| 1,000,000 | 3 | 896,735 | 0.8967 | 0.8963..0.8973 | 0.8148 | 0.9088 |
| 3,000,000 | 1 | 2,322,758 | 0.7743 | 0.7743..0.7743 | 0.6319 | 0.8162 |

| flows/s | 1m: N | 1m rows/raw row | 5m: N | 5m rows/raw row | 1h: N | 1h rows/raw row |
|---|---|---|---|---|---|---|
| 1,000 | 6e4 | 0.9895 | 3e5 | 0.9633 | 4e6 | 0.7724 (extrap.) |
| 10,000 | 6e5 | 0.9244 | 3e6 | 0.7743 | 4e7 | 0.6217 (extrap.) |
| 50,000 | 3e6 | 0.7743 | 2e7 | 0.6752 (extrap.) | 2e8 | 0.5342 (extrap.) |
| 200,000 | 1e7 | 0.6895 (extrap.) | 6e7 | 0.5925 (extrap.) | 7e8 | 0.4687 (extrap.) |

| column group removed | | N=1e5 | N=1e6 | N=all | change at N=all |
|---|---|---|---|---|---|
| (full key) | | 0.9870 | 0.8966 | 0.7743 | |
| -{AS pair (src_as+dst_as)} | | 0.9856 | 0.8856 | 0.7530 | -2.74 % |
| -{countries (src+dst)} | | 0.9870 | 0.8966 | 0.7743 | +0.00 % |
| -{AS pair + countries} | | 0.6312 | 0.2054 | 0.1115 | -85.60 % |
| -{own-prefix attrs src (net_name/site/role/tenant)} | | 0.9719 | 0.8062 | 0.6242 | -19.38 % |
| -{own-prefix attrs src+dst} | | 0.9399 | 0.6626 | 0.4225 | -45.43 % |
| -{all geo/AS/prefix (AS pair, countries, net_*)} | | 0.1820 | 0.0183 | 0.0061 | -99.21 % |
| -{interface attrs (names, descriptions, boundary, speed)} | | 0.9870 | 0.8966 | 0.7743 | +0.00 % |
| -{interface indexes + attrs} | | 0.9340 | 0.7280 | 0.5725 | -26.06 % |
| -{exporter attrs (name/site/role)} | | 0.9870 | 0.8966 | 0.7743 | +0.00 % |
| -{header fields (proto, tcp_flags, tos, fwd status, ip_version, flow_type, sampling_rate)} | | 0.9850 | 0.8859 | 0.7577 | -2.14 % |

Rows added by the column = groups(key + column) / groups(key) - 1 at N = flows/s x bucket seconds, from a power-law curve per column fitted to the measured N (measured up to N = 3,000,000). `(extrap.)` = beyond the data, an estimate.

| added column | 1m @ 10k/s (N=6e5) | 5m @ 10k/s (N=3e6) | 1h @ 10k/s (N=4e7) | 1m @ 50k/s (N=3e6) | 5m @ 50k/s (N=2e7) | 1h @ 50k/s (N=2e8) |
|---|---|---|---|---|---|---|
| +src_port | +8.1 % | +28.7 % | +59.7 % (extrap.) | +28.7 % | +47.3 % (extrap.) | +85.5 % (extrap.) |
| +dst_port | +7.9 % | +27.9 % | +58.0 % (extrap.) | +27.9 % | +46.0 % (extrap.) | +82.9 % (extrap.) |
| +src_addr | +8.0 % | +28.3 % | +58.8 % (extrap.) | +28.3 % | +46.6 % (extrap.) | +84.1 % (extrap.) |
| +dst_addr | +8.0 % | +28.3 % | +59.0 % (extrap.) | +28.3 % | +46.7 % (extrap.) | +84.3 % (extrap.) |
| +src_prefix_24_48 | +7.8 % | +27.5 % | +57.0 % (extrap.) | +27.5 % | +45.2 % (extrap.) | +81.3 % (extrap.) |
| +dst_prefix_24_48 | +7.9 % | +27.8 % | +57.9 % (extrap.) | +27.8 % | +45.8 % (extrap.) | +82.6 % (extrap.) |

Reading it: with at most 10 AS pairs per interface the 1h rollup at 10,000 flows/s would hold ~0.17 rows per
raw row (extrapolated), the AS pair stops being the main driver (-0.7 % when removed, since the pair
is now a function of the interface and a hash class of the flow), the own-prefix attributes become
the largest (-84 %), and a port or address in the key would multiply the rows several times over
(+159 % at N = 3M, +475 % for an hour at 10,000 flows/s, extrapolated). The conclusions "AS pair is the
costly column" and "ports/addresses are cheap to add" are properties of the independent generator;
under correlation they reverse. This is why the T-ENR rule (only functions of existing key columns or a
tiny domain) and a prefix-talkers rollup both need numbers from a real network.

## Limits

- The generator draws exporter, interfaces, AS pair, countries and prefixes **independently**, so the key
  space is close to the product of their domains. Real traffic is correlated (an interface carries a
  handful of AS paths; a prefix has a country), which makes real keys repeat more. These ratios are
  therefore pessimistic for aggregation; measure on a customer's real flows before sizing from them
  (`rollup_ratio.py --source <table>` works on any table with the flows columns).
- Extrapolation beyond 3M rows per bucket is a fitted power law and an upper bound; all rows per raw
  row at 50k and 200k flows/s for 5m/1h are of that kind (marked). Measure larger N by loading more
  data (`dataset.sh`, re-stamped inserts) before relying on them.
- The studies count keys; they do not model merge timing: rows only collapse when parts merge, and the
  rollup tables hold up to a few percent more rows before merges (run A loaded in 50,000-row blocks held
  2,976,822 / 2,941,792 / 2,936,970 rows in 1m/5m/1h before `OPTIMIZE`, 2,975,579 / 2,927,059 / 2,872,493
  after).
- One seed per run (the generator's `--seed 42`); chunk-to-chunk spread is under 0.1 % at N <= 1M.

## Proposed docs/rollups.md text

> ### How much the rollups shrink the data
>
> A rollup row exists per distinct combination of its key columns in each time bucket, so the number of
> rows per raw row depends on how many flows fall into one bucket and on how many distinct values the
> key columns take together. Measured with the zipf load generator (docs/benchmarks/rollup-ratio.md,
> 3 million flows per run), one bucket of 3 million flows produces 0.93 to 0.97 rollup rows per raw
> row, and 0.998 at 60,000 flows per bucket: with the shipped key (it carries the AS pair, both
> countries, the interface indexes and the own-prefix attributes) the rollups cut row counts by a few
> percent, not by orders of magnitude, on high-cardinality traffic with uncorrelated dimensions. They
> still make long-range dashboards fast, because they drop the address and port columns and the 15-day
> limit, but plan their disk space as a copy of the raw table per tier, not as a small fraction of it
> ([storage.md](benchmarks/storage.md) gives bytes per flow and the sizing formula).
>
> Adding a column to the key multiplies the rows by the factor in the per-dimension table of the study:
> a column that is a function of the current key (all NetBox and customer enricher outputs of the bench
> fleet) costs +0.00 %, a per-flow column (port, address, /24 prefix) +4 % at 3 million flows per bucket
> and more as buckets grow. Removing the AS pair from a rollup would shrink it by half or more.
