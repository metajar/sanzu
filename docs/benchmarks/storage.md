# T9: bytes per flow on disk and codec choices

How much disk a flow costs in `sanzu.flows_local` and in the three rollups, per column, and whether
per-column codecs would cut it without slowing the queries or the inserts. Script:
`loadtest/study/bytes_per_flow.py`. Related: [rollup-ratio.md](rollup-ratio.md) (T8, rows per raw row).

## Decision

**Codecs: not adopted. No migration `0210` is shipped.** The rule, fixed before measuring: adopt only if
the total size of `flows_local` drops by at least 15 % **and** the CPU time of the dashboard query set
(Raw flows and Top talkers panels pointed at raw, at least 3 paired alternating reps) is not worse by
more than 5 % **and** the CPU time of an INSERT is not worse by more than 10 %.

Codec choices that reach 15 % (the IPv6 columns need ZSTD for most of it) exist: IPv6 `ZSTD(3)` plus
`Delta, ZSTD(1)` on the three timestamps saves 15.8 %; adding ZSTD on the LowCardinality columns saves
23.3 %; the best per class combined saves 27.0 %; the cheapest set that just reaches the line (IPv6
`ZSTD(3)`, counters `ZSTD(3)`, ports/AS/interface columns `ZSTD(1)`, small enums `ZSTD(1)`) saves 15.1 %.
But every one of these four candidates raises the CPU time of the query set by 10 to 36 % (median of 9
paired reps, 3 query-set runs per side per rep, host load average 11 to 21), against a limit of 5 %, and
the INSERT CPU by 3 to 16 %. The decompression of ZSTD columns costs more than LZ4's, and
`time_received`, the counters and the AS columns are read by nearly every panel. The one change that does
not cost query CPU, `ZSTD(3)` on the three IPv6 columns alone (read only by the Raw flows panel), saves
11.5 %, below the threshold, with INSERT CPU +9 % (median +8.7 %) close to its limit.
The disk saving is real; the dashboards pay for it with CPU. If disk is the constraint of a deployment,
the codecs below are the starting point; this repository keeps the defaults.

## Method

- **Bytes per flow** = `sum(data_compressed_bytes) / rows` over the active parts of a table after
  `OPTIMIZE TABLE ... FINAL`, per column from `system.parts_columns` (`column_data_compressed_bytes`,
  `column_data_uncompressed_bytes`), per rollup row and per raw row covered (rollup bytes / raw rows).
- **Data**: the shared dataset `/home/henryjc/coding/sanzu-orch/data/wave-b/flows_A.native.zst` (3,000,000
  zipf rows, defaults, with the netbox and customer enrichers on, so the enricher columns are included;
  [rollup-ratio.md](rollup-ratio.md) has the exact command), loaded into `sanzu.flows_local` with
  `loadtest/study/dataset.sh` so the MVs fill the three rollups. The data of one replica is measured.
- **Codec candidates** per column class on copies `sanzu_study.flows_codec_<variant>` of `flows_local`
  (same columns, same `ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index,
  out_if_index)`, same partitioning, plain `MergeTree`, same 3,000,000 rows, `OPTIMIZE FINAL`). The
  `kafka_partition`/`kafka_offset` columns keep their codecs and are never changed (the exactly-once
  projection reads them). Classes: timestamps (`Delta`/`DoubleDelta` + `ZSTD(1)`), counters `bytes`/`packets`
  (`T64`+`ZSTD(1)`/`ZSTD(3)`, `ZSTD(3)`), IPv6 addresses (`ZSTD(3)`, `ZSTD(1)`), ports/AS/interface/speed
  columns (`T64`+`ZSTD(1)`, `ZSTD(1)`), small enums (`ZSTD(1)`), LowCardinality columns (`ZSTD(1)`).
  A "combo" applies the smallest variant of each class that beats the baseline.
- **CPU**: paired alternating A/B (A = baseline copy, B = candidate copy; the order flips every rep),
  9 reps, each rep running the 5-query set 3 times per side and one `INSERT INTO <empty copy> SELECT * FROM
  <baseline copy>` per side (both read the same baseline copy, so the difference is the cost of writing
  the candidate's codecs). CPU = `UserTimeMicroseconds + SystemTimeMicroseconds` of the queries in
  `system.query_log` (matched by a per-run unique `log_comment`), `read_rows` and `read_bytes` recorded,
  `/proc/loadavg` before and after every rep. No wall-clock figure is claimed: the host was shared and
  loaded (the load average is in the tables).
  The query set is the dashboards' SQL with the Grafana macros replaced by a fixed window over the data
  (exporter = all, boundary = edge, direction = dst, top 10): Raw flows (newest 1,000), Top talkers by AS,
  by country, by own prefix (with packets and flows) and the top-10 AS time series (the heaviest panel,
  with its inner top-10 subquery). Not measured: the background merges' CPU (the INSERT figure is the query's
  own CPU, merges of the new parts are extra and also pay the codec).
- One noise caveat: CPU time on a loaded host varies by tens of percent from rep to rep (see min/max);
  the medians and the sums are consistent in sign across candidates, but a ratio near 1.0 would not be
  resolved by this host. All candidates are far outside the 5 % limit.

## Environment

One shared 16-vCPU / 31 GB host (load average 8 to 200 during the study); stack of this worktree (slot
46) with ClickHouse 26.8.55.16 (2 replicas, containers limited to 1.8 GB each); measured on
`clickhouse-01`. Commands (stack with ClickHouse only: `docker compose up -d --wait clickhouse-ready`):

```sh
loadtest/study/dataset.sh /home/henryjc/coding/sanzu-orch/data/wave-b/flows_A.native.zst   # raw + rollups via the MVs
python3 loadtest/study/bytes_per_flow.py --optimize --sizes            # table and per-column bytes
python3 loadtest/study/bytes_per_flow.py --codecs                      # one copy per codec variant + the combo
python3 loadtest/study/bytes_per_flow.py --combos "lean_ip3_times=ipv6_zstd3+times_delta_zstd;ip3_only=ipv6_zstd3"
python3 loadtest/study/bytes_per_flow.py --cpu --reps 9 --b flows_codec_lean_ip3_times   # A/B vs flows_codec_base
```

Raw outputs:

- `docs/benchmarks/results/20261209T131525Z-T9-sizes.txt`
- `docs/benchmarks/results/20261209T132019Z-T9-codecs.txt`
- `docs/benchmarks/results/20261209T132342Z-T9-combos.txt`
- `docs/benchmarks/results/20261209T134323Z-T9-cpu-ab-combo.txt`
- `docs/benchmarks/results/20261209T134637Z-T9-cpu-ab-lean_ip3_times.txt`
- `docs/benchmarks/results/20261209T134942Z-T9-cpu-ab-mid_ip3_times_lc.txt`
- `docs/benchmarks/results/20261209T135639Z-T9-cpu-ab-ip3_only.txt`
- `docs/benchmarks/results/20261209T140634Z-T9-combos2.txt`
- `docs/benchmarks/results/20261209T140644Z-T9-cpu-ab-ip3_cnt_ports_small.txt`
- `docs/benchmarks/results/20261209T141343Z-T9-sizes-addrs1m-noenrichers.txt`
- `docs/benchmarks/results/20261209T145109Z-T9-sketch-sizes.txt`

## Results

### Bytes per flow, run A (zipf defaults, enrichers on)

| table | rows | compressed bytes | bytes / row | compression ratio | bytes per raw row covered |
|---|---|---|---|---|---|
| flows_local | 3,000,000 | 115,672,290 | 38.6 | 6.50 | 38.6 |
| flows_1m_local | 2,975,579 | 47,682,796 | 16.0 | 6.74 | 15.89 |
| flows_5m_local | 2,927,059 | 42,514,438 | 14.5 | 7.44 | 14.17 |
| flows_1h_local | 2,872,493 | 39,770,465 | 13.8 | 7.80 | 13.26 |

A raw flow costs 38.6 bytes (compression ratio 6.5); one rollup row 16.0 / 14.5 / 13.8 bytes in the
1m / 5m / 1h tier. The rollups have about one row per raw row at these cardinalities
([rollup-ratio.md](rollup-ratio.md)), so **the three rollups together cost 43.3 bytes per raw flow, more
than the 38.6 of the raw table, with this generator.** That is an upper bound, not a forecast: the zipf
generator draws AS pair, interfaces, countries and prefixes independently per flow, close to the worst case
for a rollup. Real traffic repeats keys far more; in rollup-ratio.md's synthetic correlated model the rollup
rows per raw row drop from 0.96 to 0.38-0.77 at 3M flows per bucket.

### Where the raw bytes go (top 22 of 65 columns)

| column | type | compressed bytes / row | compression ratio | share of table |
|---|---|---|---|---|
| dst_addr | IPv6 | 6.18 | 2.59 | 16.0 % |
| src_addr | IPv6 | 6.18 | 2.59 | 16.0 % |
| dst_as | UInt32 | 3.38 | 1.18 | 8.8 % |
| src_as | UInt32 | 3.38 | 1.18 | 8.8 % |
| src_port | UInt16 | 2.00 | 1.00 | 5.2 % |
| time_received | DateTime | 1.91 | 2.09 | 5.0 % |
| dst_port | UInt16 | 1.91 | 1.05 | 4.9 % |
| kafka_offset | UInt64 | 1.81 | 4.41 | 4.7 % |
| bytes | UInt64 | 0.74 | 10.79 | 1.9 % |
| packets | UInt64 | 0.71 | 11.20 | 1.9 % |
| dst_country | LowCardinality(String) | 0.69 | 1.46 | 1.8 % |
| src_country | LowCardinality(String) | 0.66 | 1.52 | 1.7 % |
| src_customer_name | LowCardinality(String) | 0.58 | 1.72 | 1.5 % |
| src_net_site | LowCardinality(String) | 0.58 | 1.72 | 1.5 % |
| src_net_name | LowCardinality(String) | 0.58 | 1.72 | 1.5 % |
| src_customer_id | LowCardinality(String) | 0.58 | 1.72 | 1.5 % |
| dst_customer_name | LowCardinality(String) | 0.56 | 1.79 | 1.5 % |
| dst_net_site | LowCardinality(String) | 0.56 | 1.79 | 1.5 % |
| dst_net_name | LowCardinality(String) | 0.56 | 1.79 | 1.5 % |
| dst_customer_id | LowCardinality(String) | 0.56 | 1.79 | 1.5 % |

Two IPv6 addresses are 32 % of the table, the AS pair 18 %, the ports 10 %, `time_received` and
`kafka_offset` 5 % each. The LowCardinality columns that vary per flow (countries, own-prefix
attributes, customer names) cost 0.5-0.7 bytes each at a compression ratio of only 1.5-1.9. Interface and exporter attributes cost almost nothing (compression 12 to 230 x): they follow the
sorting key. The enricher columns of this dataset (netbox_* and customer) are about 3.4 bytes per flow
(sum of their rows in the per-column table).

### Bytes per flow, enrichers off (the addrs1m run: zipf, 1,000,000 src/dst addresses, enrichers off)

Loaded the same way (`dataset.sh` of `data/wave-b-u1/addrs1m.native.zst` into a truncated stack), same
3,000,000 rows. The larger address population costs more per raw flow, so this is not only the effect of
the enrichers.

| table | rows | compressed bytes | bytes / row | compression ratio | bytes per raw row covered |
|---|---|---|---|---|---|
| flows_local | 3,000,000 | 109,210,037 | 36.4 | 5.26 | 36.4 |
| flows_1m_local | 2,975,802 | 45,576,643 | 15.3 | 7.05 | 15.19 |
| flows_5m_local | 2,933,780 | 41,801,802 | 14.2 | 7.58 | 13.93 |
| flows_1h_local | 2,912,788 | 40,387,628 | 13.9 | 7.79 | 13.46 |

Raw 36.4 bytes (compression 5.3), rollups 15.2 / 13.9 / 13.5 bytes per row, 42.6 bytes per raw flow for
the three rollups: the same picture (rollups cost more than the raw table).

Rollup, top columns (`flows_1m_local`; the others are similar): the AS pair is 38 % of a rollup row.

| column | type | compressed bytes / row | compression ratio | share of table |
|---|---|---|---|---|
| dst_as | UInt32 | 3.07 | 1.30 | 19.2 % |
| src_as | UInt32 | 2.97 | 1.35 | 18.5 % |
| bytes | UInt64 | 1.03 | 7.73 | 6.5 % |
| packets | UInt64 | 0.95 | 8.42 | 5.9 % |
| dst_country | LowCardinality(String) | 0.69 | 1.44 | 4.3 % |
| src_country | LowCardinality(String) | 0.66 | 1.51 | 4.1 % |
| src_net_site | LowCardinality(String) | 0.59 | 1.71 | 3.7 % |
| src_net_name | LowCardinality(String) | 0.59 | 1.71 | 3.7 % |
| dst_net_site | LowCardinality(String) | 0.57 | 1.77 | 3.5 % |
| dst_net_name | LowCardinality(String) | 0.57 | 1.77 | 3.5 % |
| src_net_tenant | LowCardinality(String) | 0.55 | 1.83 | 3.4 % |
| dst_net_tenant | LowCardinality(String) | 0.54 | 1.87 | 3.4 % |

### Codec variants (copies of `flows_local`, same rows)

| variant | columns changed (bytes/row) | total compressed bytes | bytes / row | total vs base |
|---|---|---|---|---|
| base (as migrated) | - | 116,078,783 | 38.7 | 0.0 % |
| times_delta_zstd | 3 cols: 2.4 -> 0.8 B/row | 111,022,193 | 37.0 | -4.4 % |
| times_dd_zstd | 3 cols: 2.4 -> 0.8 B/row | 111,046,328 | 37.0 | -4.3 % |
| counters_t64_zstd1 | 2 cols: 1.5 -> 1.1 B/row | 115,055,119 | 38.4 | -0.9 % |
| counters_t64_zstd3 | 2 cols: 1.5 -> 1.0 B/row | 114,802,353 | 38.3 | -1.1 % |
| counters_zstd3 | 2 cols: 1.5 -> 0.5 B/row | 113,291,475 | 37.8 | -2.4 % |
| ipv6_zstd3 | 3 cols: 12.4 -> 8.0 B/row | 102,774,223 | 34.3 | -11.5 % |
| ports_as_t64_zstd1 | 9 cols: 10.7 -> 10.8 B/row | 116,449,797 | 38.8 | +0.3 % |
| ports_as_zstd1 | 9 cols: 10.7 -> 10.4 B/row | 115,164,827 | 38.4 | -0.8 % |
| small_zstd1 | 5 cols: 0.3 -> 0.1 B/row | 115,535,277 | 38.5 | -0.5 % |
| lc_zstd1 | 20 cols: 6.1 -> 3.2 B/row | 107,367,173 | 35.8 | -7.5 % |
| combo (best per class) | 42 cols | 84,761,253 | 28.3 | -27.0 % |

The combo is, per column:

```
  bytes CODEC(ZSTD(3));
  dst_addr CODEC(ZSTD(3));
  dst_as CODEC(ZSTD(1));
  dst_country CODEC(ZSTD(1));
  dst_net_name CODEC(ZSTD(1));
  dst_net_role CODEC(ZSTD(1));
  dst_net_site CODEC(ZSTD(1));
  dst_net_tenant CODEC(ZSTD(1));
  dst_port CODEC(ZSTD(1));
  exporter_address CODEC(ZSTD(3));
  exporter_name CODEC(ZSTD(1));
  exporter_role CODEC(ZSTD(1));
  exporter_site CODEC(ZSTD(1));
  flow_type CODEC(ZSTD(1));
  forwarding_status CODEC(ZSTD(1));
  in_if_boundary CODEC(ZSTD(1));
  in_if_description CODEC(ZSTD(1));
  in_if_index CODEC(ZSTD(1));
  in_if_name CODEC(ZSTD(1));
  in_if_speed CODEC(ZSTD(1));
  ip_tos CODEC(ZSTD(1));
  ip_version CODEC(ZSTD(1));
  out_if_boundary CODEC(ZSTD(1));
  out_if_description CODEC(ZSTD(1));
  out_if_index CODEC(ZSTD(1));
  out_if_name CODEC(ZSTD(1));
  out_if_speed CODEC(ZSTD(1));
  packets CODEC(ZSTD(3));
  proto CODEC(ZSTD(1));
  sampling_rate CODEC(ZSTD(1));
  src_addr CODEC(ZSTD(3));
  src_as CODEC(ZSTD(1));
  src_country CODEC(ZSTD(1));
  src_net_name CODEC(ZSTD(1));
  src_net_role CODEC(ZSTD(1));
  src_net_site CODEC(ZSTD(1));
  src_net_tenant CODEC(ZSTD(1));
  src_port CODEC(ZSTD(1));
  tcp_flags CODEC(ZSTD(1));
  time_flow_end CODEC(Delta, ZSTD(1));
  time_flow_start CODEC(Delta, ZSTD(1));
  time_received CODEC(Delta, ZSTD(1))
```

Savings add up by class: IPv6 `ZSTD(3)` -11.5 % (12.4 to 8.0 bytes per flow for three columns), LowCardinality
`ZSTD(1)` -7.5 %, timestamps -4.4 % (`Delta` and `DoubleDelta` equal), counters -0.9 to -2.4 %
(`ZSTD(3)` alone beats `T64`), ports/AS/interfaces -0.8 % with `ZSTD(1)` and +0.3 % with `T64+ZSTD(1)`
(the ports and AS values are near-random per flow, `T64` does not help), small enums -0.5 %.
Narrower candidates:

| candidate | variants | total compressed bytes | bytes / row | total vs base |
|---|---|---|---|---|
| lean_ip3_times | ipv6_zstd3 + times_delta_zstd | 97,717,633 | 32.6 | -15.8 % |
| lean_ip1_times | ipv6_zstd1 + times_delta_zstd | 98,802,822 | 32.9 | -14.9 % |
| mid_ip3_times_lc | ipv6_zstd3 + times_delta_zstd + lc_zstd1 | 89,006,023 | 29.7 | -23.3 % |
| ip1_only | ipv6_zstd1 | 103,859,412 | 34.6 | -10.5 % |
| ip3_only | ipv6_zstd3 | 102,774,223 | 34.3 | -11.5 % |
| ip3_cnt_ports_small | ipv6_zstd3 + counters_zstd3 + ports_as_zstd1 + small_zstd1 | 98,529,453 | 32.8 | -15.1 % |

### CPU A/B (paired alternating, 9 reps) against the baseline copy

Thresholds: query-set CPU B/A <= 1.05 and INSERT CPU B/A <= 1.10 together with >= 15 % smaller.

**B = ip3_only**

### CPU A/B: A = flows_codec_base, B = flows_codec_ip3_only (9 paired alternating reps; CPU = user + system microseconds)

| rep | order | load1 before | load1 after | A query-set CPU ms | B query-set CPU ms | B/A | A INSERT CPU ms | B INSERT CPU ms | B/A |
|---|---|---|---|---|---|---|---|---|---|
| 1 | A,B | 17.80 | 15.99 | 2433 | 2315 | 0.952 | 4203 | 5051 | 1.202 |
| 2 | B,A | 15.99 | 13.22 | 2508 | 3701 | 1.476 | 4892 | 5938 | 1.214 |
| 3 | A,B | 13.22 | 11.50 | 2486 | 2216 | 0.891 | 4048 | 4166 | 1.029 |
| 4 | B,A | 11.50 | 13.60 | 2437 | 2488 | 1.021 | 4371 | 4409 | 1.009 |
| 5 | A,B | 13.60 | 13.40 | 3225 | 3023 | 0.937 | 4571 | 4658 | 1.019 |
| 6 | B,A | 13.40 | 11.40 | 2330 | 2470 | 1.060 | 4396 | 4780 | 1.087 |
| 7 | A,B | 11.40 | 9.87 | 2552 | 2485 | 0.974 | 4353 | 4898 | 1.125 |
| 8 | B,A | 9.87 | 19.47 | 3127 | 2785 | 0.891 | 6587 | 6078 | 0.923 |
| 9 | A,B | 19.47 | 23.54 | 3877 | 3448 | 0.889 | 6191 | 7513 | 1.214 |

Each rep runs the 5-query set 3 times per side. Query-set CPU B/A: sum over reps 0.998, median of reps 0.952 (min 0.889, max 1.476). INSERT CPU B/A: sum 1.089, median 1.087 (min 0.923, max 1.214). read_rows A 17000576 / B 17000576, read_bytes (uncompressed) A 404431752 / B 404431752 per query-set run.

Per query, CPU summed over all reps (B/A): raw_flows 1598 -> 1799 ms (1.13); top_as 4776 -> 4907 ms (1.03); top_country 3901 -> 3859 ms (0.99); top_prefix 4567 -> 4879 ms (1.07); top_as_series 10135 -> 9488 ms (0.94).

Thresholds: query set <= 1.05, INSERT <= 1.10.

**B = ip3_cnt_ports_small**

### CPU A/B: A = flows_codec_base, B = flows_codec_ip3_cnt_ports_small (9 paired alternating reps; CPU = user + system microseconds)

| rep | order | load1 before | load1 after | A query-set CPU ms | B query-set CPU ms | B/A | A INSERT CPU ms | B INSERT CPU ms | B/A |
|---|---|---|---|---|---|---|---|---|---|
| 1 | A,B | 24.53 | 26.22 | 3227 | 3207 | 0.994 | 5894 | 5197 | 0.882 |
| 2 | B,A | 26.22 | 23.22 | 3490 | 4199 | 1.203 | 5427 | 5612 | 1.034 |
| 3 | A,B | 23.22 | 21.48 | 3632 | 3510 | 0.966 | 5608 | 7182 | 1.281 |
| 4 | B,A | 21.48 | 22.22 | 2542 | 2877 | 1.132 | 6026 | 5602 | 0.930 |
| 5 | A,B | 22.22 | 24.98 | 4076 | 4170 | 1.023 | 7631 | 7551 | 0.990 |
| 6 | B,A | 24.98 | 24.67 | 3370 | 4658 | 1.382 | 7136 | 7750 | 1.086 |
| 7 | A,B | 24.67 | 32.73 | 3775 | 4169 | 1.104 | 6066 | 6073 | 1.001 |
| 8 | B,A | 32.73 | 32.44 | 3009 | 3156 | 1.049 | 5457 | 6146 | 1.126 |
| 9 | A,B | 32.44 | 29.54 | 2601 | 3239 | 1.245 | 4917 | 6964 | 1.416 |

Each rep runs the 5-query set 3 times per side. Query-set CPU B/A: sum over reps 1.116, median of reps 1.104 (min 0.966, max 1.382). INSERT CPU B/A: sum 1.072, median 1.034 (min 0.882, max 1.416). read_rows A 17000576 / B 17000576, read_bytes (uncompressed) A 404431752 / B 404431752 per query-set run.

Per query, CPU summed over all reps (B/A): raw_flows 2120 -> 2101 ms (0.99); top_as 6109 -> 6828 ms (1.12); top_country 4456 -> 4593 ms (1.03); top_prefix 5265 -> 6222 ms (1.18); top_as_series 11774 -> 13440 ms (1.14).

Thresholds: query set <= 1.05, INSERT <= 1.10.

**B = lean_ip3_times**

### CPU A/B: A = flows_codec_base, B = flows_codec_lean_ip3_times (9 paired alternating reps; CPU = user + system microseconds)

| rep | order | load1 before | load1 after | A query-set CPU ms | B query-set CPU ms | B/A | A INSERT CPU ms | B INSERT CPU ms | B/A |
|---|---|---|---|---|---|---|---|---|---|
| 1 | A,B | 8.10 | 7.67 | 2822 | 4290 | 1.520 | 4620 | 5422 | 1.174 |
| 2 | B,A | 7.67 | 7.87 | 2413 | 2989 | 1.239 | 4228 | 5045 | 1.193 |
| 3 | A,B | 7.87 | 7.05 | 2334 | 2616 | 1.121 | 3911 | 4382 | 1.120 |
| 4 | B,A | 7.05 | 6.26 | 2313 | 2683 | 1.160 | 3994 | 4434 | 1.110 |
| 5 | A,B | 6.26 | 5.85 | 2285 | 2681 | 1.173 | 4041 | 4324 | 1.070 |
| 6 | B,A | 5.85 | 6.01 | 2245 | 2639 | 1.176 | 4103 | 4380 | 1.068 |
| 7 | A,B | 6.01 | 5.39 | 2348 | 2523 | 1.075 | 4112 | 4315 | 1.049 |
| 8 | B,A | 5.39 | 6.24 | 2843 | 2880 | 1.013 | 4195 | 4443 | 1.059 |
| 9 | A,B | 6.24 | 5.89 | 2499 | 2865 | 1.146 | 4404 | 4544 | 1.032 |

Each rep runs the 5-query set 3 times per side. Query-set CPU B/A: sum over reps 1.184, median of reps 1.160 (min 1.013, max 1.520). INSERT CPU B/A: sum 1.098, median 1.070 (min 1.032, max 1.193). read_rows A 17000576 / B 17000576, read_bytes (uncompressed) A 404431752 / B 404431752 per query-set run.

Per query, CPU summed over all reps (B/A): raw_flows 1600 -> 2140 ms (1.34); top_as 4463 -> 5343 ms (1.20); top_country 3216 -> 4086 ms (1.27); top_prefix 4233 -> 4745 ms (1.12); top_as_series 8590 -> 9852 ms (1.15).

Thresholds: query set <= 1.05, INSERT <= 1.10.

**B = mid_ip3_times_lc**

### CPU A/B: A = flows_codec_base, B = flows_codec_mid_ip3_times_lc (9 paired alternating reps; CPU = user + system microseconds)

| rep | order | load1 before | load1 after | A query-set CPU ms | B query-set CPU ms | B/A | A INSERT CPU ms | B INSERT CPU ms | B/A |
|---|---|---|---|---|---|---|---|---|---|
| 1 | A,B | 5.89 | 6.58 | 2472 | 2738 | 1.107 | 4092 | 4748 | 1.160 |
| 2 | B,A | 6.58 | 6.87 | 2737 | 3143 | 1.148 | 4595 | 4835 | 1.052 |
| 3 | A,B | 6.87 | 6.72 | 2674 | 3015 | 1.127 | 4866 | 4732 | 0.972 |
| 4 | B,A | 6.72 | 6.73 | 2472 | 2806 | 1.135 | 4489 | 4602 | 1.025 |
| 5 | A,B | 6.73 | 6.39 | 3045 | 2750 | 0.903 | 4129 | 4931 | 1.194 |
| 6 | B,A | 6.39 | 6.61 | 2462 | 2733 | 1.110 | 4266 | 4615 | 1.082 |
| 7 | A,B | 6.61 | 7.22 | 2461 | 2713 | 1.102 | 4486 | 4564 | 1.017 |
| 8 | B,A | 7.22 | 6.87 | 2656 | 2917 | 1.098 | 4121 | 4567 | 1.108 |
| 9 | A,B | 6.87 | 6.84 | 2580 | 2809 | 1.089 | 4165 | 5089 | 1.222 |

Each rep runs the 5-query set 3 times per side. Query-set CPU B/A: sum over reps 1.088, median of reps 1.107 (min 0.903, max 1.148). INSERT CPU B/A: sum 1.089, median 1.082 (min 0.972, max 1.222). read_rows A 17000576 / B 17000576, read_bytes (uncompressed) A 404431752 / B 404431752 per query-set run.

Per query, CPU summed over all reps (B/A): raw_flows 1744 -> 2223 ms (1.27); top_as 4870 -> 4905 ms (1.01); top_country 3535 -> 4144 ms (1.17); top_prefix 4206 -> 4693 ms (1.12); top_as_series 9205 -> 9658 ms (1.05).

Thresholds: query set <= 1.05, INSERT <= 1.10.

**B = combo**

### CPU A/B: A = flows_codec_base, B = flows_codec_combo (9 paired alternating reps; CPU = user + system microseconds)

| rep | order | load1 before | load1 after | A query-set CPU ms | B query-set CPU ms | B/A | A INSERT CPU ms | B INSERT CPU ms | B/A |
|---|---|---|---|---|---|---|---|---|---|
| 1 | A,B | 4.82 | 4.49 | 2249 | 3389 | 1.507 | 4546 | 5220 | 1.148 |
| 2 | B,A | 4.49 | 4.73 | 2253 | 3069 | 1.362 | 4005 | 4901 | 1.224 |
| 3 | A,B | 4.73 | 5.72 | 2273 | 3211 | 1.413 | 3838 | 4722 | 1.230 |
| 4 | B,A | 5.72 | 5.83 | 2254 | 3114 | 1.382 | 4144 | 4869 | 1.175 |
| 5 | A,B | 5.83 | 5.48 | 2316 | 2839 | 1.226 | 4124 | 5046 | 1.224 |
| 6 | B,A | 5.48 | 7.65 | 3422 | 3012 | 0.880 | 4042 | 4685 | 1.159 |
| 7 | A,B | 7.65 | 7.69 | 2191 | 3520 | 1.607 | 4035 | 4687 | 1.162 |
| 8 | B,A | 7.69 | 7.60 | 2374 | 3111 | 1.310 | 4285 | 4651 | 1.086 |
| 9 | A,B | 7.60 | 8.46 | 2703 | 3353 | 1.240 | 4838 | 5324 | 1.100 |

Each rep runs the 5-query set 3 times per side. Query-set CPU B/A: sum over reps 1.299, median of reps 1.362 (min 0.880, max 1.607). INSERT CPU B/A: sum 1.165, median 1.162 (min 1.086, max 1.230). read_rows A 17000576 / B 17000576, read_bytes (uncompressed) A 404431752 / B 404431752 per query-set run.

Per query, CPU summed over all reps (B/A): raw_flows 1470 -> 2356 ms (1.60); top_as 4355 -> 5565 ms (1.28); top_country 3295 -> 4193 ms (1.27); top_prefix 4336 -> 5357 ms (1.24); top_as_series 8579 -> 11148 ms (1.30).

Thresholds: query set <= 1.05, INSERT <= 1.10.

The per-query rows show the cost is spread over all panels, including panels that read no address (Top
talkers by country: `time_received`, `dst_country`, `bytes`, `sampling_rate`, boundaries), because the
timestamp, the LowCardinality and the counter columns are all read by every panel.

### Verdict against the threshold

| Candidate | Size vs base | Query-set CPU (median of reps) | INSERT CPU (median) | Adopt |
|---|---|---|---|---|
| ip3_only (IPv6 `ZSTD(3)`) | -11.5 % (below 15 %) | 0.95 (sum 1.00) | 1.09 (sum 1.09) | no: size |
| ip3_cnt_ports_small (IPv6, counters, ports/AS, enums) | -15.1 % | 1.10 (sum 1.12) | 1.03 (sum 1.07) | no: query CPU |
| lean_ip3_times (IPv6 `ZSTD(3)` + timestamps `Delta, ZSTD(1)`) | -15.8 % | 1.16 (sum 1.18) | 1.07 (sum 1.10) | no: query CPU |
| mid_ip3_times_lc (+ LowCardinality `ZSTD(1)`) | -23.3 % | 1.11 (sum 1.09) | 1.08 (sum 1.09) | no: query CPU |
| combo (best per class) | -27.0 % | 1.36 (sum 1.30) | 1.16 (sum 1.17) | no: query and INSERT CPU |

Medians over 9 reps (the sum over reps in brackets); the limits are 1.05 and 1.10. Every candidate that
reaches 15 % fails the query-set CPU limit. Not adopted.

## Sizing formula

> **Upper bound for this generator, not a forecast for a real network.** The rollup terms below come from the
> zipf generator, whose dimensions are independent per flow (see [rollup-ratio.md](rollup-ratio.md)); real
> traffic repeats rollup keys far more, so the rollup columns (and the totals, which they dominate) overstate
> what a real network of the same flow rate needs. Measure a deployment's own ratio with `bytes_per_flow.py --sizes`.

For each table T (raw, 1m, 5m, 1h):

```
bytes per day on one replica = flows/s x 86400 x bytes per raw flow(T)
bytes per raw flow(raw)  = 38.6                       (this study, enrichers on; 36.4 with enrichers off)
bytes per raw flow(tier) = rollup rows per raw row(tier, N) x bytes per rollup row(tier)
                           rows per raw row: rollup-ratio.md, N = flows/s x bucket seconds
                           bytes per rollup row: 16.0 (1m), 14.5 (5m), 13.8 (1h)
disk per replica = sum over T of  bytes per day(T) x retention days(T)     retention: raw 15, 1m 7, 5m 90, 1h 365
cluster disk = disk per replica x replicas in each shard x shards...  (each replica of a shard stores all of the shard's rows)
```

Worked numbers with run A's keys (rows per raw row from the T8 table: `(extrap.)` values are fitted upper
bounds), per replica, before any compaction slack:

| flows/s | raw 15 d | 1m 7 d | 5m 90 d | 1h 365 d | total |
|---|---|---|---|---|---|
| 1,000 | 3.3 GB/d, 0.05 TB | 1.4 GB/d, 0.01 TB | 1.2 GB/d, 0.11 TB | 1.1 GB/d, 0.42 TB | **0.59 TB** |
| 10,000 | 33.4 GB/d, 0.50 TB | 13.6 GB/d, 0.10 TB | 12.0 GB/d, 1.08 TB | 11.0 GB/d, 4.02 TB | **5.7 TB** |
| 50,000 | 166.8 GB/d, 2.50 TB | 66.2 GB/d, 0.46 TB | 58.6 GB/d, 5.27 TB | 53.6 GB/d, 19.57 TB | **27.8 TB** |

At these cardinalities the **1h rollup kept for a year is the largest table by far (about 8x the raw
table kept for 15 days)**. The measurement behind it is pessimistic: the generator's dimensions are
independent, real traffic repeats keys more ([rollup-ratio.md](rollup-ratio.md#limits)). Size from a
customer's own data when possible: after `OPTIMIZE ... FINAL`, bytes per raw flow of a rollup is
`sum(data_compressed_bytes) / count of raw rows of the same hours`, which `bytes_per_flow.py --sizes`
prints for the tables of a running stack.

## Distinct-address sketch tables (T10, migration 0211)

`flows_distinct_5m_local` / `flows_distinct_1h_local` hold two `uniqCombined64(14)` states per row, one row
per (bucket, exporter, in/out interface, in/out boundary). Their row count follows the **key population**
(exporter x interface pairs seen in the bucket), not the flow rate, and the bytes per row follow the number
of distinct addresses in the row until the state saturates at about 12.3 KB per state
([distinct-sketch.md](distinct-sketch.md)). So both have to be measured against N, as in T8.

Method (`bytes_per_flow.py --sketch`, idle stack with migrations through 0211): N rows of run A are
re-stamped uniformly into one 300 s window (one 5m bucket and one 1h bucket of N flows) or one 3600 s
window (12 5m buckets of N/12, one 1h bucket), 60 days ahead so the MVs fire; `OPTIMIZE ... FINAL`; rows and
`bytes_on_disk` of the partition; then the partitions are dropped.

| tier | window | raw rows | buckets | sketch rows | rows per raw row | bytes on disk | bytes / sketch row | bytes per raw row | flows per bucket |
|---|---|---|---|---|---|---|---|---|---|
| 5m | 300 s window | 9,825 | 1 | 7,018 | 0.7143 | 180,561 | 26 | 18.38 | 9825 |
| 1h | 300 s window | 9,825 | 1 | 7,018 | 0.7143 | 180,561 | 26 | 18.38 | 9825 |
| 5m | 300 s window | 99,741 | 1 | 16,216 | 0.1626 | 1,343,834 | 83 | 13.47 | 99741 |
| 1h | 300 s window | 99,741 | 1 | 16,216 | 0.1626 | 1,343,834 | 83 | 13.47 | 99741 |
| 5m | 300 s window | 300,081 | 1 | 16,341 | 0.0545 | 3,660,670 | 224 | 12.20 | 300081 |
| 1h | 300 s window | 300,081 | 1 | 16,341 | 0.0545 | 3,660,670 | 224 | 12.20 | 300081 |
| 5m | 300 s window | 999,394 | 1 | 16,341 | 0.0164 | 11,212,179 | 686 | 11.22 | 999394 |
| 1h | 300 s window | 999,394 | 1 | 16,341 | 0.0164 | 11,212,179 | 686 | 11.22 | 999394 |
| 5m | 300 s window | 3,000,000 | 1 | 16,341 | 0.0054 | 31,194,389 | 1909 | 10.40 | 3000000 |
| 1h | 300 s window | 3,000,000 | 1 | 16,341 | 0.0054 | 31,194,389 | 1909 | 10.40 | 3000000 |
| 5m | 3600 s window | 3,000,000 | 12 | 196,092 | 0.0654 | 36,969,990 | 189 | 12.32 | 250000 |
| 1h | 3600 s window | 3,000,000 | 1 | 16,341 | 0.0054 | 31,194,389 | 1909 | 10.40 | 3000000 |

Reading it: the key population is **16,341 rows per bucket** (260 exporters, their interface pairs, from N =
300,000 up it no longer grows), and the bytes per raw flow covered fall slowly with N, 13.5 to 10.4 bytes
between N = 100k and 3M, because each row holds more flows' addresses but small sets are stored exactly
(about 5 bytes per distinct address) and only large ones collapse to the fixed-size sketch. Extrapolated
(marked) with: rows per bucket 16,341 (saturated), bytes per row = min(10.4 bytes x flows per row, 24.6 KB
= 2 states x 12.3 KB at P = 14):

*Note 2026-12-09: migration `0214` keeps the 5m **sketch** 30 days, not 90, so its totals below are about three times what is now stored (0.27 TB at 10,000 flows/s, <= 1.35 TB at 50,000; arithmetic, [tiered-retention.md](tiered-retention.md#5-minute-sketch-retention)). The measured values stand; the `flows_5m` rollup is still kept 90 days.*

| tier (retention) | flows/s | N per bucket | flows per sketch row | bytes per raw flow | bytes/day per replica | retained |
|---|---|---|---|---|---|---|
| 5m (90 d) | 1,000 | 3.0e5 | 18 | 12.2 (measured) | 1.1 GB | 95 GB |
| 5m (90 d) | 10,000 | 3.0e6 | 184 | 10.4 (measured) | 9.0 GB | 0.81 TB |
| 5m (90 d) | 50,000 | 1.5e7 | 918 | <= 10.4 (extrap., upper bound) | <= 45 GB | <= 4.0 TB |
| 1h (365 d) | 1,000 | 3.6e6 | 220 | ~10.4 (just beyond data) | 0.9 GB | 0.33 TB |
| 1h (365 d) | 10,000 | 3.6e7 | 2,203 | <= 10.4 (extrap., upper bound) | <= 9.0 GB | <= 3.3 TB |
| 1h (365 d) | 50,000 | 1.8e8 | 11,013 | <= 2.2 (extrap.: sketch cap) | <= 9.6 GB | <= 3.5 TB |

Per-day bytes cap at buckets per day x 16,341 rows x 24.6 KB: 116 GB/day for 5m, 9.6 GB/day for 1h, whatever
the rate. So the sketches add, per replica: about 0.8 TB (5m, 90 d) and up to 3.3 TB (1h, 365 d) at 10,000
flows/s, against 1.1 TB and 4.0 TB for the 5m and 1h rollups at the same rate; at 50,000 flows/s the 1h
sketch (3.5 TB) is small next to the 1h rollup (19.6 TB). The 1h sketch costs about the same disk at 10k and
50k flows/s; the 5m sketch grows with the rate until its rows saturate. The key population is a property
of the fleet (260 exporters here): more exporters or interfaces mean proportionally more rows. The address
population (100,000 per side, zipf) also affects the bytes per row: measure on real data.

## Limits

- One dataset (3M rows, one hour of buckets), one seed; per-column bytes change with cardinality (a
  bigger AS or address population costs more) and with the share of IPv4 (70 % here, stored as IPv6).
- ClickHouse's own overhead (marks, primary index, checksums) is inside `data_compressed_bytes` only for
  data files; the `.mrk`/index files are a further ~1-2 % and are not counted here.
- CPU ratios come from a shared host at load 11-21: signs and rough size are reliable, the third digit
  is not. A quiet window would be needed for wall-clock latency numbers; none are claimed.
- Codecs affect new parts only (`MODIFY COLUMN` does not rewrite old parts without `MATERIALIZE`).
- The A/B reads uncompressed data from a hot cache; with a cold cache the smaller files could win some
  wall-clock back. That was not measured.

## Proposed docs/rollups.md (and docs/schema.md) text

> ### Disk use per flow
>
> Measured on the zipf load generator ([docs/benchmarks/storage.md](benchmarks/storage.md)): a raw flow
> costs about 39 bytes in `flows` (compressed 6.5x; 36 with the enrichers off), and with the shipped
> rollup keys a rollup row costs 16 (1m), 14.5 (5m) and 14 (1h) bytes while holding about as many rows
> as the raw table, so the three rollups together take more disk than the raw table. Size a deployment
> with: bytes per day = flows per second x 86400 x bytes per flow, per table, times its retention (raw 15
> days, 1m 7, 5m 90, 1h 365), per replica. The default column codecs are kept: ZSTD on the IPv6 and
> timestamp columns would save up to 16-27 % of disk at the cost of 10 to 36 % more CPU in the dashboard
> queries and 3 to 16 % more in inserts, over the 5 % and 10 % limits the project set.
