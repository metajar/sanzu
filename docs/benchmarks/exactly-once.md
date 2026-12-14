# Exactly-once delivery: cost and capacity

**Unreleased.** This page holds the method and the measurements for the exactly-once mode ([delivery.md](../delivery.md)).
Measured 2026-12-10 in a quiet window on a shared 16-core host (no other Sanzu stack up; the 1-minute load at the start of every
counted run was 1.76-4.42), ClickHouse 26.8.55.16, one image for both arms: `sanzu-connect:u4-ab-1016728`
(`sha256:506d047a20287e232e18c1245e1b0b4f1facdcbc1abaf359e28eb5ef0e9744f1`, commit `1016728`).

The measurements on this page were taken before the unit-index tokens, with first-offset tokens and the projection `prov_bm`
([delivery.md](../delivery.md#how-it-works)). Lookup cost and INSERT counts were not measured again here.

## What will be measured

Paired, alternating runs on one stack slot. Both arms run the same commit and image (`loadtest/window.sh`); only `SANZU_DELIVERY`
differs: arm `alo` = at-least-once, arm `eo` = exactly-once (the default). Both arms run at the same Connect CPU limit (2 replicas x 5 CPUs) and the same memory limit
(`CONNECT_MEMORY_LIMIT` / `LOADTEST_CONNECT_MEM`, 1G), so only the delivery mode differs.

| # | Measurement | How | Gate or output |
|---|---|---|---|
| 1 | CPU per 1M rows at 8,000 flows/s: Connect, ClickHouse (both replicas), Keeper | 5 paired reps, order alternating, cgroup `cpu.stat` per container | per-arm median and range, paired differences |
| 2 | Lookup and Detail CPU against INSERT CPU | `system.query_log` split by user `sanzu_ingest` and query kind | **lookup + Detail CPU <= 10 % of INSERT CPU** |
| 3 | Max sustained flows/s at a 50,000 flows/s target | 3 paired reps, quiet window (`loadtest/window.sh`) | rows/s stored, drain time |
| 4 | Variants of arm B: `blocks.period` 2 s and 10 s; one hot exporter; 30 minutes of ClickHouse down then catch-up (drain rate, peak parts, Connect RSS); one replica black-holed for 2 minutes; Keeper znodes and memory with the 100,000 window | 1-2 runs each, against the paired arm-B median | rows/s, parts, RSS |
| 5 | Connect peak RSS (`memory.peak`) in both arms | cgroup | MiB |

Also recorded per run: `sanzu_sink_rows_total{result="already_stored"}` (must be 0 in a clean run), Detail lookups per second, lookup and
INSERT latency histograms, `query_log` rows per hour, 1-minute host load, the other stacks that were up, and the image tag and ID of each arm.

## Method and validity rules

- Harness: `loadtest/ab.sh <reps> tagA=dirA tagB=dirB` (paired, alternating; each arm builds a private image tag
  `sanzu-connect:u4-<arm>-<sha>` and the report records the image ID), `loadtest/report.py` (exact cgroup CPU and `memory.peak`, Connect metrics deltas, query_log split, host
  load), `loadtest/ab_summary.py` (medians, ranges, paired differences) and `loadtest/window.sh` (the 50,000 flows/s window).
- A run is **valid** only if the report says PASS, the backlog drained, no duplicate was found and (for Connect containers) the image tag is
  the one the arm built. A run starved by host load is invalid, saved as `*-INVALID-<k>` and redone (capped). Invalid attempts are
  listed with their load in an appendix; they are not averaged in.
- Results files: [results/](results/) (`<stamp>-<series>-<arm>-rep<N>.{txt,json}`).

## Results

### 8,000 flows/s, 3 paired reps (items 1, 2, 5)

All 6 runs valid (PASS, drained, 0 loss, 0 duplicates). Median [min..max] per arm; the paired difference is eo - alo per rep.

| | at-least-once | exactly-once | paired difference |
|---|---|---|---|
| sustained rows/s | 7,988 [7,981..7,998] | 7,989 [7,981..7,993] | -0.2 % .. +0.1 % |
| Connect CPU-s per 1M rows | 483.6 [479.9..483.8] | 286.1 [286.0..286.7] | -40.4 % .. -40.9 % |
| ClickHouse CPU-s per 1M rows (both replicas) | 226.4 [224.3..234.4] | 446.5 [444.4..454.8] | +90.5 % .. +102.8 % |
| Keeper CPU-s per 1M rows | 18.3 [17.7..18.4] | 30.8 [30.1..31.5] | +67.8 % .. +71.5 % |
| Connect + ClickHouse + Keeper CPU-s per 1M rows | 728 | 763 | about +5 % |
| time to queryable p50 / p99 (s) | 0.9 / 1.8 | 1.3 / 1.5 | |
| Connect peak memory (MiB, `memory.peak`) | 293 [293..295] | 363 [341..365] | +16 % .. +25 % |
| `sanzu_ingest` INSERT CPU-s in the steady window | 96.5 [96.2..97.4] | 118.4 [116.4..119.6] | |

Exactly-once moves work from Connect to ClickHouse: it builds fewer, larger INSERTs in Connect (4.8 INSERTs/s, one claim per
partition and day) and ClickHouse spends more CPU per row. Of ClickHouse's extra CPU, about 21 CPU-s per run is in the INSERT
queries themselves (`query_log`); the rest is outside the queries (background merges and replication, Keeper traffic) and was not
broken down further. Throughput at 8,000 flows/s is the same in both modes.

Item 2 (lookup + Detail CPU against INSERT CPU) is **not measured**: the report's `query_log` split attributed 0.0 CPU-s to lookups
and Detail queries in every exactly-once run (0.13-0.14 CPU-s as "other") over about 1,104 claims a run, far below the 6-7 ms a
lookup measured earlier, so the split did not recognise the sink's lookup queries. The gate is not claimed.

### 50,000 flows/s target (item 3)

Every run in both arms failed the validity rule (sustained >= 0.98 x target): neither mode reaches 50,000 flows/s with 2 Connect
replicas x 5 CPUs. The runs are listed here because both arms hit the same ceiling; they are not a pass of item 3.

| arm | runs (all marked INVALID) | sustained rows/s | Connect cores | ClickHouse cores |
|---|---|---|---|---|
| at-least-once | 2 (the window's deadline stopped the third) | 17,964 and 17,233 | 7.75-7.90 | 2.77-2.97 |
| exactly-once | 4 | 17,928, 18,299, 18,070, 18,043 | 7.79-8.09 | 4.84-5.28 |

**Corrected 2026-12-12 (task prod-perf, [connect-profile.md](connect-profile.md)):** these runs do NOT show that both arms
are limited by Connect CPU.
- **At-least-once was Connect-bound.**
- **Exactly-once was most likely ClickHouse-bound.** All its INSERTs go to clickhouse-01 (3 CPU). In the later profile runs
  with the same Bloblang pipeline, container limits and 50,000 flows/s target, clickhouse-01 was CPU-throttled in 98-100 % of
  the cgroup periods in exactly-once. In at-least-once it was throttled in 8-9 % (28-30 of 331). The runs above did not
  record throttling, but their ClickHouse cores (4.84-5.28 of 6) match clickhouse-01 at its limit plus a busy second replica.
- **With the native `sanzu_flow` pipeline, both arms are ClickHouse-bound on this bench.** Connect used 1.5 cores at
  17.9k rows/s in exactly-once and 4.3 cores at 31.3k rows/s in at-least-once.
- **On the 2-shard k3s lab,** ClickHouse cost 1,073-3,930 CPU-us per stored row under heavy CPU steal
  ([k8s-lab-ceiling.md](k8s-lab-ceiling.md)).

What the runs do show is unchanged: at the ceiling both arms spent about 7.9 Connect cores on about 18,000 rows/s (about 440
CPU-s per 1M rows, Bloblang pipeline), so the 40 % Connect saving seen at 8,000 flows/s does not appear there. The reports'
"loss" is the backlog left when the run ended (not drained), not lost rows.

### Single-block INSERT: cost of `input_format_parallel_parsing = 0`

Every exactly-once INSERT is parsed as one block (`input_format_parallel_parsing = 0`, `max_insert_block_size = 1048576`,
`max_insert_block_size_bytes = 0`; [delivery.md](../delivery.md)), because on ClickHouse 26.8 a body over 10 MiB parsed in parallel
gets a per-chunk deduplication id. Measured directly on one ClickHouse replica of the Docker stack (2026-12-10; another project's test
suite was running on the host, so only the ratios within this run are meaningful): one 50,000-row claim (the sink's largest, `max_rows`),
69 MB of JSONEachRow (1,384 bytes a row, rows taken from the generator), into a MergeTree copy of `flows_local` without views,
5 alternating reps:

| | ClickHouse defaults (parallel parsing on) | the sink's settings (one block) |
|---|---|---|
| query duration, median [range] | 334 ms [309..379] | 429 ms [403..655] |
| query memory peak (`memory_usage`) | 90.3 MiB | 49.5 MiB |
| user CPU (`UserTimeMicroseconds`) | about 516 ms | about 376 ms |

On this server `max_insert_block_size_bytes` already defaults to 0, so the difference comes from parallel parsing. One block makes the
largest INSERT about 95 ms (28 %) slower, and uses less memory and CPU. The rollup views add the same work in both cases (not measured
here). The 8,000 flows/s runs above already use the single-block setting.

### Not measured

Item 4 (variants of the exactly-once arm: `blocks.period` 2 s and 10 s, one hot exporter, 30 minutes of ClickHouse down then
catch-up, a black-holed replica, Keeper znodes with the 100,000 window) and a 2-shard throughput comparison. The fault tests'
catch-up (900,000 records drained in 83 s at the shipped 1 GiB limit, host load 23-28) is in
[insert-faults.md](insert-faults.md#exactly-once-mode).

## Indicative numbers from the development team (superseded)

Taken earlier on a loaded host (1-minute load 35-50) by the sink's author: at-least-once stored 12,000-15,000 rows/s and exactly-once
about 8,000 rows/s at a 1 GiB Connect limit. The quiet-window runs above supersede them: at 8,000 flows/s both modes keep up, and at a
50,000 flows/s target both stop at about 18,000 rows/s (at-least-once limited by Connect, exactly-once most likely by ClickHouse:
see the correction above).
