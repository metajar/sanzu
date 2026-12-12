# Connect and ClickHouse CPU profiles (task prod-perf, unit PP1)

**Unreleased.** Where Connect and ClickHouse spend their CPU, per delivery mode, at 8,000 flows/s and at a saturating 50,000 flows/s
target. Harness: `loadtest/profile.sh` (+ `loadtest/profile.override.yaml`); raw data and the full generated analysis (top-30 flat and
cumulative lists, heap and allocation tops, per-run stage tables, per-run ClickHouse tables) in
[results/profile-20261212T051344Z/](results/profile-20261212T051344Z/) (`analysis.md`, one directory per run with the `.pb.gz`
profiles of both replicas; open them with `go tool pprof`, symbols are inside the profiles).

## Read this first: the host is slower than in exactly-once.md

The absolute numbers here are about **45 % higher for Connect and 50-70 % higher for ClickHouse** than the quiet-window numbers of [exactly-once.md](exactly-once.md), and the 50,000 flows/s runs stored 10,000 rows/s, not 18,000. A control run **without any profiling**
(`loadtest/run.sh`, exactly-once, 8,000 flows/s, 150 s, same image, same limits, [report](results/profile-20261212T051344Z/control-eo-8000-run.sh-report.txt))
gave Connect 426 CPU-s per 1M rows (exactly-once.md: 286) and ClickHouse 628 (446), and failed its own 0.98 x target
(7,737 rows/s stored; ClickHouse at 5.8 of its 6 cores). The profiled runs agree with the control (Connect 418, ClickHouse 680), so pprof and
the metric scrapes are not the cause. No other process was found (the host was 98 % idle when checked after the runs). The machine is a KVM guest (16 vCPUs, i9-13900H), so a slower or
shared physical host is the likely cause; it was not measured. Consequences for reading this page:

- Shares and ratios inside one run (stage table, GC share, ClickHouse split) are the result. Absolute CPU-us per row are for **this host state**, not comparable
  with exactly-once.md. The code is the same on both sides of every comparison between the four runs (same image, built from this worktree, commit `1ce00ee`).
- Host 1-minute load while the runs were counted was 13-43 on 16 vCPUs (with only this stack up; 4.5 at the start of the script). exactly-once.md's quiet-window
  rule (load <= 4 at the start) was met at the start only. Treat the 50,000 flows/s runs as indicative: Connect, ClickHouse, Kafka and the loader together want more than the 16 vCPUs.
- No run is invalid in the harness sense (all four ran 90 s warm-up + 30 s window with both replicas profiled, all 8 CPU profiles non-empty; `already_stored` was 0 in both exactly-once runs), but none reached its target rate (table below), so none is a "max sustained" figure.

## Method

Per (mode, rate): fresh stack (`down -v`), image `sanzu-connect:pp1-<sha>` built from the worktree, 2 Connect replicas x 5 CPUs, 1G memory, ClickHouse 2 x 3 CPUs,
Kafka 2, loader 1 (`loadtest/compose.override.yaml`), bench fleet data, pool mode, `http.debug_endpoints=true`. Loader started; 90 s after its first record:
CPU profile of **both** replicas at the same time for 30 s, `/metrics` and cgroup counters before and after, then heap (after a GC), allocs and goroutine
profiles, and ClickHouse `system.query_log`, `query_views_log`, `part_log` of both replicas over the same window. A `window` is therefore 33-35 s.
CPU per row = cgroup CPU of the Connect containers over the window / rows added to `sanzu.flows` in the window. GOGC and GOMEMLIMIT are the values the
runtime reports (`go_gc_gogc_percent`, `go_gc_gomemlimit_bytes`).

| | eo-8000 | eo-50000 | alo-8000 | alo-50000 |
|---|---:|---:|---:|---:|
| rows stored/s in the window (target) | 7,724 (8,000) | 10,004 (50,000) | 7,972 (8,000) | 10,638 (50,000) |
| Kafka lag start -> end of window | 87,769 -> 108,037 | 2.62M -> 4.15M | 44,907 -> 48,027 | 2.98M -> 4.05M |
| host load 1 min, start -> end of window | 20.1 -> 19.1 | 35.9 -> 43.2 | 13.1 -> 17.1 | 16.7 -> 19.1 |
| Connect cores (both replicas, of 10) | 3.23 | 6.51 | 5.52 | 7.05 |
| **Connect CPU-us per stored row** | **418** | **651** | **692** | **663** |
| mallocs per row / bytes allocated per row | 1,478 / 71 KB | 1,470 / 71 KB | 1,521 / 66 KB | 1,521 / 66 KB |
| GOGC / GOMEMLIMIT / GOMAXPROCS (each replica) | 100 / 819 MiB / 5 | same | same | same |
| GC cycles per second per replica | 1.5-1.8 | 1.7 | 2.7-3.0 | 1.8 |
| heap in use at window end (r1 / r2) | 258 / 525 MiB | 708 / 749 MiB | 183 / 268 MiB | 421 / 452 MiB |
| next GC target at window end (r1 / r2) | 356 / 582 MiB | 700 / 702 MiB | 175 / 302 MiB | 422 / 406 MiB |
| RSS (r1 / r2), container limit 1,024 MiB | 413 / 606 MiB | 819 / 835 MiB | 263 / 366 MiB | 536 / 588 MiB |
| goroutines (r1 / r2) | 1,304 / 1,359 | 1,335 / 1,315 | 10,903 / 19,995 | 14,500 / 17,437 |
| CPU throttling (periods throttled / periods) | 0 / 649 | 0 / 699 | 0 / 658 | 4 / 666 |

GOMEMLIMIT is 819 MiB (80 % of the 1G limit, set by the sink's `init`), GOGC the default 100, GOMAXPROCS 5 (the CPU limit). Connect was not CPU-throttled by the cgroup in any run.

## CPU by stage (CPU-us per stored row; share of the profile in brackets)

How each row is attributed: **by stack** = the CPU sample's stack contains a frame of that component (nearest to the leaf wins; GC frames win over everything).
Bloblang processors share one interpreter, so the stack cannot tell `normalize` from `enrich_geoip`: the interpreter bucket is split among the processors
**by latency ratio** (each processor's `processor_latency_ns` sum over the window; marked below). `compact` and the protobuf decoder have their own frames and are by stack.
The profile accounts for 85-91 % of the cgroup CPU (profile 100 Hz sampling, both replicas profiled at once).

| stage | how | eo-8000 | eo-50000 | alo-8000 | alo-50000 |
|---|---|---:|---:|---:|---:|
| GC (mark, sweep, assist, scavenge) | stack | 84.5 (22.1 %) | 168.1 (30.5 %) | 138.9 (22.3 %) | 118.0 (19.7 %) |
| pipeline framework (batching, ack, transactions, timing) | stack | 51.5 (13.5 %) | 77.2 (14.0 %) | 108.7 (17.5 %) | 116.5 (19.4 %) |
| prometheus metrics (summary quantiles of timing metrics) | stack | 44.5 (11.7 %) | 48.9 (8.9 %) | 58.3 (9.4 %) | 62.2 (10.4 %) |
| compact: JSON serialize | stack | 34.1 (8.9 %) | 49.8 (9.0 %) | 37.9 (6.1 %) | 40.7 (6.8 %) |
| enrich_geoip (interpreter share) | latency ratio | 26.4 (6.9 %) | 46.2 (8.4 %) | 48.6 (7.8 %) | 45.7 (7.6 %) |
| enrich_prefix | latency ratio | 24.9 (6.5 %) | 44.6 (8.1 %) | 38.0 (6.1 %) | 37.5 (6.3 %) |
| enrich_interface | latency ratio | 24.7 (6.5 %) | 36.1 (6.6 %) | 37.3 (6.0 %) | 35.3 (5.9 %) |
| enrich_exporter | latency ratio | 16.3 (4.3 %) | 22.9 (4.1 %) | 33.5 (5.4 %) | 35.3 (5.9 %) |
| bloblang normalize | latency ratio | 22.9 (6.0 %) | 8.1 (1.5 %) | 47.2 (7.6 %) | 43.9 (7.3 %) |
| decode_prepare + dlq_restore | latency ratio | 2.8 (0.7 %) | 1.4 (0.3 %) | 8.2 (1.3 %) | 7.7 (1.3 %) |
| enrich_plugins (interpreter share) + sanzu engine (Go) | ratio / stack | 3.3 (0.9 %) | 8.2 (1.5 %) | 5.6 (0.9 %) | 5.6 (0.9 %) |
| enrich_geoip: mmdb lookup | stack | 1.8 (0.5 %) | 2.9 (0.5 %) | 3.8 (0.6 %) | 3.9 (0.7 %) |
| protobuf decode | stack | 5.4 (1.4 %) | 7.2 (1.3 %) | 17.6 (2.8 %) | 17.2 (2.9 %) |
| kafka input (franz-go) | stack | 7.3 (1.9 %) | 2.5 (0.4 %) | 21.1 (3.4 %) | 16.7 (2.8 %) |
| sanzu_block | stack | 0.0 | 0.0 | - | - |
| sink: JSON field scan (toRow, intField) | stack | 8.0 (2.1 %) | 8.5 (1.5 %) | - | - |
| sink: HTTP body (INSERT) | stack | 8.5 (2.2 %) | 4.2 (0.8 %) | 2.7 (0.4 %) | 0.9 (0.2 %) |
| sink: lookups | stack | 1.5 (0.4 %) | 1.6 (0.3 %) | - | - |
| sink: other (claims, scheduling) | stack | 8.1 (2.1 %) | 10.0 (1.8 %) | - | - |
| runtime scheduler (non-GC) + unattributed | stack | 5.3 (1.4 %) | 3.4 (0.6 %) | 14.7 (2.4 %) | 12.4 (2.0 %) |
| **profile total** | | **382** | **552** | **622** | **600** |
| Connect cgroup CPU per stored row | | 418 | 651 | 692 | 663 |

Observations:

- The pipeline's own processors (normalize, the four enrichers, compact, decode) are about 40 % of Connect CPU in every run; GC about 20-30 %.
  What is **outside** the processors: the Kafka input is 0.4-3.4 %, `sanzu_block` and the whole sink (field scan, HTTP body, lookups, claims) 4-7 % in exactly-once,
  GC 20-30 %, the framework (batch/ack/transaction plumbing) 14-19 %, and the **Prometheus timing metrics** 9-12 %.
- **Timing metrics cost 9-12 % of Connect CPU**: `prometheus.(*summary).flushColdBuf` + `Observe` (beorn7/perks quantile streams, `sort.partition`) alone are 9.6 %
  of the samples in eo-8000. They record `processor_latency_ns`, `input_latency_ns`, `output_latency_ns` per processor and batch. This is a candidate for removal or for a
  cheaper metric (it is also the source of the latency-ratio split, so removing it needs another way to attribute).
- Memory allocation: 1,470-1,520 allocations and 66-71 KB allocated per row in every run (the Go allocation rate is what GC works against). Samples with `runtime.mallocgc` in the stack: 15 % (eo-8000), 28 % (eo-50000).
- exactly-once saves 40 % of Connect CPU at 8,000 flows/s (418 vs 692, as in exactly-once.md); the saving is spread over the interpreter stages, the framework, Kafka input and protobuf decode (probably the block input batching of 1,000 records against none in at-least-once; not isolated), GC share is the same (22 %). At 50,000 flows/s it is gone (651 vs 663).
- The latency-ratio rows are an approximation: at saturation a processor's latency includes waiting for GC and for CPU, so the split moves between processors
  (`normalize` 22.9 -> 8.1 in exactly-once while `enrich_*` rise). Read the sum of the bloblang rows (eo-8000 121, eo-50000 167) rather than single rows at 50,000.

## Why saturation costs 651 CPU-us per row against 418 at 8,000 flows/s (exactly-once, same host state)

The profile total rises by 170 us per row (382 -> 552). Evidence by component:

1. **GC: +84 us per row (49 % of the increase).** GC share 22.1 % -> 30.5 %. At 8,000 flows/s the heap in use is 258-525 MiB with a next-GC target of 356-582 MiB; at saturation it is
   708 and 749 MiB with the next-GC target at 700 and 702 MiB, against GOMEMLIMIT 819 MiB and RSS 819-835 MiB in the 1,024 MiB container: the live heap (rows held by
   `sanzu_block` waiting for their turn and the INSERT, up to `max_in_flight_rows` = 40 % of 819 MiB / 3 KB, plus the raw unacknowledged records of a 2-4 million record backlog) fills the limit, and the
   collector runs against it. Allocations per row are unchanged (1,478 vs 1,470), cycles per second are about the same (1.7), but each cycle scans 2-3 times more live heap
   (cumulative `runtime.scanObjectsSmall` 10.4 % -> 13.9 % of the samples; flat `tryDeferToSpanScan` 5.3 % -> 8.5 %), and the GC pause total doubles (0.11 -> 0.47 s). At-least-once holds fewer rows (heap 421-452 MiB, not at the limit) and shows no such jump (GC 118 vs 139 us per row).
2. **Non-GC stages cost 25-75 % more per row at saturation with the same allocations and the same code:** compact +46 %, framework +50 %, enrich_geoip +75 %, protobuf +33 %, sum of the bloblang
   rows +38 %. GC cannot explain that, since GC samples are counted separately. What is consistent with it is **CPU contention**: the 16 vCPUs of the host are
   shared by Connect (6.5 cores), ClickHouse (5.1), Kafka and the loader, host load 36-43, so the same instructions take more CPU time (cache and memory contention, CPU steal in the guest). This is an inference from the load and
   the unchanged work per row, not a measurement; a profile with the host otherwise empty and a pinned-core variant would separate it. In the 8,000 flows/s run (load 13-20) the stages are cheaper.
3. Not the cause: CPU throttling (0 throttled periods), Kafka input (0.4 % of samples), the sink (24 vs 26 us, the same), `sanzu_block` itself (0).

So of the 233 us per row cgroup difference, about half is GC at the memory limit and most of the remainder is a higher cost per instruction under host saturation.
Candidate fixes this suggests (to be tested in PP3, not claimed here): fewer allocations per row (71 KB, 1,470 mallocs), a larger heap budget before GC works hard (the container limit, `max_in_flight_rows`, GOGC),
dropping the timing summaries, cheaper `compact`.

## ClickHouse CPU (both replicas, same windows)

Exactly-once uses about 5.1-5.3 of the 6 ClickHouse cores in this host state, even at 8,000 flows/s; at-least-once 3.1-3.5. ClickHouse, not Connect, may be the next ceiling in exactly-once.
Method: `system.query_log` ProfileEvents (UserTime + SystemTime) for the sink's INSERTs and lookups, `query_views_log` per materialized view (their CPU is inside the INSERT), `system.part_log`
for merges (CPU and duration) and fetches (no CPU recorded for `DownloadPart`), cgroup CPU of the two ClickHouse containers for the total; "the rest" is the difference.

| | eo-8000 | eo-50000 | alo-8000 | alo-50000 |
|---|---:|---:|---:|---:|
| INSERTs by the sink (includes the five view pushes) | 35.1 s (139 us/row) | 36.7 s (105 us/row) | 23.8 s (91 us/row) | 22.9 s (65 us/row) |
| &nbsp;&nbsp;of which `flows_1m_mv`+`flows_5m_mv`+`flows_1h_mv` | 19.5 s | 17.8 s | 13.2 s | 10.1 s |
| &nbsp;&nbsp;of which `flows_distinct_5m_mv`+`flows_distinct_1h_mv` | 4.1 s | 4.1 s | 2.3 s | 2.0 s |
| merges of `flows_local` (raw) | 9.2 s (37 us/row) | 21.9 s (63 us/row) | 12.9 s (50 us/row) | 17.9 s (51 us/row) |
| merges of the rollup tables (1m, 5m, 1h, distinct) | 32.5 s (129 us/row) | 21.2 s (61 us/row) | 32.5 s (125 us/row) | 37.7 s (108 us/row) |
| merges of system log tables | 3.1 s (12 us/row) | 5.0 s (14 us/row) | 3.2 s (12 us/row) | 1.8 s (5 us/row) |
| sink lookups / Detail selects | 0.6 s (2 us/row) | 4.8 s (14 us/row) | 0.0 s (0 us/row) | 0.0 s (0 us/row) |
| other queries (monitoring, harness) | 0.4 s (2 us/row) | 0.4 s (1 us/row) | 0.3 s (1 us/row) | 0.2 s (1 us/row) |
| the rest (cgroup minus attributed; includes replication fetches, whose CPU part_log does not record) | 90.2 s (358 us/row) | 88.6 s (254 us/row) | 28.2 s (108 us/row) | 33.3 s (95 us/row) |
| **ClickHouse cgroup CPU, both replicas** | 171.2 s (680 us/row) | 178.5 s (511 us/row) | 100.8 s (388 us/row) | 114.0 s (325 us/row) |
| Keeper cgroup CPU | 10.9 s (43 us/row) | 11.0 s (31 us/row) | 9.2 s (35 us/row) | 9.6 s (27 us/row) |
| rows stored in the window | 251933 | 349357 | 259796 | 350532 |
| ClickHouse cores (cgroup CPU / window) | 5.25 | 5.11 | 3.09 | 3.46 |

Per-table merge lines, per-view tables and the sample statements of each run are in `analysis.md`.

- INSERT CPU (including the five rollup view pushes) is 20-24 % of ClickHouse CPU in every run (the five view pushes are 53-67 % of the INSERT CPU); the sink's lookups are 0.3-2.7 %. Against the gate of exactly-once.md item 2 (lookup + Detail CPU <= 10 % of INSERT CPU): 0.6 s against 35.1 s (1.6 %) at 8,000 flows/s, but **4.8 s against 36.7 s (13 %) at 50,000 flows/s**, above the gate (that run has a 2-4 million record backlog and a growing lag). First direct measurement of item 2; one run each.
- Merges are 26-50 % of ClickHouse CPU (rollup tables 125-129 us/row at 8,000 flows/s, raw `flows_local` 37-63): the same in both modes at 8,000 flows/s.
- **The difference between the modes is "the rest": 88-90 CPU-s (about 2.7 cores) in exactly-once against 28-33 CPU-s (0.9 core) in at-least-once.** It is not queries, views or merges, and it is not
  decomposed: candidates are replicated-table work around deduplicated INSERTs (Keeper round trips, `DownloadPart` fetches and their decompression: 465-958 fetches per window, wall 24-105 s, CPU not recorded by `part_log`), background pools and the system log tables. Needs `query_thread_log`/`trace_log` or per-thread CPU to split.
- Keeper itself: 9-11 CPU-s per window (about 0.3 core), 27-43 us per row, in both modes.

## Native sanzu_flow vs Bloblang (same host state)

Second measurement, after merging `am/lead-prod-perf` (commit `51d8445`: the native `sanzu_flow` processor, `CONNECT_PIPELINE=native|bloblang`, default native). Same
harness, same method and warm-up, image `sanzu-connect:pp1-dd88778`, in [results/profile-native-20261212T053620Z/](results/profile-native-20261212T053620Z/)
(`CONNECT_PIPELINE` reaches Connect through `loadtest/compose.override.yaml`; the directory name carries the pipeline). Cell (a) is the control on this
image and this host state: the Bloblang pipeline at exactly-once 8,000 flows/s, 464 CPU-us per row (the first measurement on the old image: 418; host load
22-26 against 13-20, so the host state is about 11 % slower than during the first runs). The 4 cells ran back to back (14 minutes).

| | (a) eo-8000 bloblang | (b) eo-8000 native | (c) eo-50000 native | (d) alo-50000 native |
|---|---:|---:|---:|---:|
| rows stored/s in the window (target) | 8,123 (8,000) | 8,142 (8,000) | 17,939 (50,000) | 31,333 (50,000) |
| Kafka lag start -> end | 92,173 -> 92,109 | 103,249 -> 86,648 | 2.75M -> 3.62M | 1.51M -> 1.99M |
| host load 1 min, start -> end | 22.5 -> 25.7 | 24.8 -> 26.5 | 7.8 -> 8.5 | 18.6 -> 22.1 |
| Connect cores (both replicas, of 10) | 3.77 | **0.54** | **1.51** | **4.33** |
| **Connect CPU-us per stored row** | **464** | **67** | **84** | **138** |
| mallocs per row / bytes allocated per row | 1,510 / 74 KB | 145 / 14.4 KB | 140 / 14.5 KB | 201 / 9.1 KB |
| GC cycles per second per replica | 1.4 / 1.2 | 0.37 / 0.34 | 0.89 / 0.89 | 0.69 / 0.81 |
| heap in use at window end (r1 / r2) | 388 / 595 MiB | 274 / 335 MiB | 748 / 698 MiB | 491 / 558 MiB |
| next GC target at window end (r1 / r2) | 440 / 722 MiB | 319 / 468 MiB | 736 / 732 MiB | 553 / 572 MiB |
| RSS (r1 / r2), limit 1,024 MiB | 488 / 708 MiB | 372 / 499 MiB | 851 / 830 MiB | 840 / 823 MiB |
| GC share of the Connect profile | 21.1 % | 26.1 % | **56.0 %** | 36.7 % |
| `sanzu_flow_fallback_total` over the window (both replicas) | 0 (not used) | **0** | **0** | **0** |
| goroutines (r1 / r2) | 1,292 / 1,361 | 1,290 / 1,354 | 1,559 / 1,556 | 37,890 / 63,342 |
| ClickHouse cores, both replicas (of 6) | 5.45 | 4.99 | 4.92 | 5.09 |
| **clickhouse-01 cores (limit 3), periods CPU-throttled** | 3.07, 337 / 339 | 3.02, 324 / 324 | 3.05, 330 / 330 | 2.96, 327 / 331 |

`sanzu_flow_fallback_total` stayed 0 on both replicas in all three native cells (the counter did not exist as a series: no record went to the Bloblang fallback). GOGC 100,
GOMEMLIMIT 819 MiB, GOMAXPROCS 5 in every cell. No Connect CPU throttling in any cell.

**Result.** The native processor cuts Connect CPU per row by **86 %** at 8,000 flows/s (464 -> 67), allocations by 90 % (1,510 -> 145 mallocs, 74 -> 14 KB per row)
and the Connect cores from 3.8 to 0.5. At 50,000 flows/s exactly-once uses 84 CPU-us per row (old pipeline at the same target in the first measurement: 651) and stored
**17.9k rows/s (was 10.0k)**, at-least-once 31.3k rows/s (was 10.6k) at 138 CPU-us per row (was 663). Connect used 1.5 of 10 cores (exactly-once) and 4.3 (at-least-once).
(Throughput comparison with the first measurement is across host states; the factor is far larger than the 11 % host difference.)

### Stage table, native vs Bloblang (CPU-us per stored row, stage groups)

Same attribution as above (stack frames; the Bloblang cell's `normalize`, exporter and interface rows are a latency-ratio split of the interpreter bucket, so they are one row here).
The native processor's own functions are separated by stack: decode, normalize + lookups + JSON build, geoip, prefix.

| stage (CPU-us per stored row) | eo-8000-bloblang | eo-8000-native | eo-50000-native | alo-50000-native |
|---|---:|---:|---:|---:|
| GC (mark, sweep, assist) | 85.7 | 14.8 | 41.9 | 45.6 |
| pipeline framework + prometheus timing metrics | 101.1 | 1.6 | 2.0 | 36.7 |
| kafka input | 7.4 | 7.4 | 1.8 | 12.3 |
| protobuf decode (Bloblang path: protobuf processor; native: hand-written decoder) | 18.9 | 0.3 | 0.4 | 0.8 |
| normalize + exporter + interface + interpreter overhead (Bloblang: by latency ratio; native: build row) | 67.7 | 2.5 | 3.4 | 9.7 |
| enrich_geoip (interpreter share, mmdb, native lookup) | 28.3 | 1.4 | 1.6 | 3.1 |
| enrich_prefix | 25.3 | 0.4 | 0.4 | 0.7 |
| enrich_plugins + Sanzu engine | 3.7 | 0.0 | 0.0 | 0.0 |
| compact: JSON serialize | 36.3 | 1.5 | 2.1 | 4.6 |
| sink (field scan, HTTP body, lookups, claims) | 26.2 | 23.4 | 19.3 | 0.7 |
| native sanzu_flow plumbing, runtime scheduler, unattributed, sanzu_block | 5.2 | 3.2 | 1.8 | 10.0 |
| **profile total** | 405.8 | 56.5 | 74.7 | 124.2 |
| Connect cgroup CPU per stored row | 463.8 | 66.9 | 84.1 | 138.1 |

What is left of Connect CPU in the native cells:

- **GC is the largest stage in the exactly-once native runs: 26 % at 8,000 flows/s (15 us per row) and 56 % at 50,000 flows/s (42 us per row).** At 50,000 flows/s the heap in use is
  748 / 698 MiB with next-GC targets of 736 / 732 MiB, RSS 851 / 830 MiB of 1,024: the rows held for in-flight blocks (the sink's `max_in_flight_rows` budget plus the raw backlog) again fill the memory limit
  (GOMEMLIMIT 819 MiB), although each row now allocates only 14 KB. At-least-once holds less: GC 37 % at 31k rows/s, heap 491-558 MiB.
- **The sink is now 23 us per row (41 % of the exactly-once 8,000 flows/s profile) and 19 us at 50,000 flows/s:** JSON field scan (`toRow`, `intField`) 7 us, HTTP body 8 us (8k) / 4 us (50k), claims and scheduling 7-8 us, lookups 1 us. At-least-once has no such stage (0.7).
- The pipeline's processor work (decode, normalize, three lookups, plugins, compact) is **6-8 us per row together** in exactly-once, against 180 in the Bloblang cell.
- At-least-once at 31k rows/s: framework + timing metrics 37 us (27 %), Kafka input 12 us (the input path that exactly-once batches per 1,000), GC 46 us; goroutine count 38-63k (one per in-flight message).
- In the native runs the Prometheus timing summaries are gone from the profile (0.1 us per row in eo-8000; 4.7 in alo-50000), because the processors that carried them (decode, normalize, 5 enrichers, compact) are one.

### ClickHouse CPU, same cells

| ClickHouse CPU over the window | eo-8000-bloblang | eo-8000-native | eo-50000-native | alo-50000-native |
|---|---:|---:|---:|---:|
| INSERTs by the sink (incl. the five view pushes) | 37.1 s (138 us/row) | 36.5 s (139 us/row) | 40.5 s (69 us/row) | 67.8 s (65 us/row) |
| merges of `flows_local` | 14.2 s (53 us/row) | 11.2 s (43 us/row) | 17.2 s (30 us/row) | 36.2 s (35 us/row) |
| merges of rollup tables | 29.1 s (108 us/row) | 23.8 s (91 us/row) | 17.4 s (30 us/row) | 29.5 s (28 us/row) |
| merges of system log tables | 3.4 s (13 us/row) | 3.7 s (14 us/row) | 2.7 s (5 us/row) | 2.1 s (2 us/row) |
| sink lookups / Detail selects | 0.5 s (2 us/row) | 0.1 s (0 us/row) | 2.3 s (4 us/row) | 0.0 s (0 us/row) |
| other queries | 0.2 s (1 us/row) | 0.6 s (2 us/row) | 0.3 s (1 us/row) | 0.6 s (1 us/row) |
| the rest (replication, background, server) | 96.5 s (357 us/row) | 84.4 s (322 us/row) | 79.4 s (136 us/row) | 33.8 s (32 us/row) |
| **ClickHouse cgroup CPU, both replicas** | 181.1 s (671 us/row) | 160.3 s (612 us/row) | 159.9 s (274 us/row) | 170.0 s (162 us/row) |
| Keeper | 11.7 s (43 us/row) | 10.0 s (38 us/row) | 8.8 s (15 us/row) | 10.9 s (10 us/row) |
| rows stored in the window | 269921 | 261746 | 583532 | 1047173 |
| ClickHouse cores, both replicas (of 6) | 5.45 | 4.99 | 4.92 | 5.09 |
| clickhouse-01 cores (limit 3), periods throttled | 3.07, 337/339 | 3.02, 324/324 | 3.05, 330/330 | 2.96, 327/331 |
| clickhouse-02 cores (limit 3), periods throttled | 2.03, 25/339 | 1.65, 10/324 | 1.60, 19/330 | 1.80, 6/331 |

**ClickHouse is now the ceiling at 50,000 flows/s, in both modes, and in this bench it is clickhouse-01's CPU limit.** All INSERTs go to clickhouse-01; its 3-CPU container limit (`LOADTEST_CH_CPUS=3`) was **CPU-throttled in 98-100 % of
the 100 ms periods in every cell**, including (a) and (b) at 8,000 flows/s with 0.5-3.8 Connect cores. The replica clickhouse-02 (fetching the parts) runs at 1.6-2.0 cores and is not throttled. Both
ClickHouse containers together are at 4.9-5.5 of the 6 cores. Connect has headroom (1.5 of 10 cores in exactly-once, 4.3 in at-least-once); the stored rate (17.9k exactly-once, 31.3k at-least-once) is what one 3-core clickhouse-01 can take
in each mode. So the first measurement's "limited by Connect" for exactly-once was ClickHouse-bound already (in the earlier runs clickhouse-01 was throttled 346/348 periods in eo-50000 and 326/326 in eo-8000; at-least-once was
not throttled there: 28-30 of 331, Connect-bound).
This is a limit of the bench's container sizing, not a statement about production ClickHouse sizing: raising `LOADTEST_CH_CPUS` and measuring again is the next step to find where Connect limits (it would be near
70k-120k flows/s with 10 cores at 84-138 us per row, extrapolated, not measured).

Exactly-once spends 2.5-3 ClickHouse cores in "the rest" (79-97 CPU-s per 33 s window), **independent of the row rate** (84 s at 8.1k rows/s, 79 s at 17.9k), and at-least-once 34 s. A cost that does not scale with rows is per part or per
INSERT (parts replicated, Keeper), not per row.

### Decomposing the exactly-once "rest" (system.trace_log, bench-local)

One extra cell, exactly-once native 50,000 flows/s ([results/profile-chtrace-20261212T055031Z/](results/profile-chtrace-20261212T055031Z/), run with `PROFILE_CH_TRACE=1 PROFILE_CH_PROFILER_NS=10000000`):
`profile.override.yaml` mounts an inline extra `config.d` file (nothing shipped is edited) that sets `global_profiler_cpu_time_period_ns` to 10 ms for every server thread, and
`system.trace_log` (CPU samples) is grouped by `thread_name` and leaf symbol. (That run stored 19.8k rows/s, 20 % above the cell (c) value, with host load 29-34 against 8: more host load did not reduce throughput there, so the cell-to-cell differences of 10-20 % are noise-level.)
The trace log holds only 730 (clickhouse-01) and 1,040 (clickhouse-02) CPU samples for 50-100 CPU-s per replica, so the sampling is sparse (the timer misses most of the work); read the shares as proportions, not as CPU-s.

| thread (share of samples) | clickhouse-01 (receives the INSERTs) | clickhouse-02 (fetches the parts) |
|---|---:|---:|
| `IntersrvHandler` (serving parts to the other replica) | 30.8 % | 0.6 % |
| `Fetch` (fetching parts from the other replica) | 1.7 % | 45.0 % |
| `ZooKeeperRecv` + `ZooKeeperSend` (Keeper client I/O) | 16.0 % | 17.5 % |
| `BgSchPool` (background schedule pool: replication queue, cleanup) | 13.8 % | 8.3 % |
| `AsyncMetrics` | 12.7 % | 7.4 % |
| `ThreadPool` (unnamed) | 9.4 % | 12.1 % |
| `HTTPHandler` (the INSERT/SELECT connections) | 5.2 % | 0 |
| `MergeMutate` | 1.5 % | 3.2 % |

Reading: replication of parts (`IntersrvHandler` on the sender plus `Fetch` on the receiver, 32 % and 46 % of the sampled CPU) and Keeper client traffic (16-18 %) dominate the "rest"; with the six tables each INSERT feeds (raw + five rollups) every
INSERT creates 6 parts that the second replica fetches. `AsyncMetrics` at 7-13 % (leaf `__send`) is a server-internal thread, not examined further. Leaf symbols are
mostly `__send`, `__madvise`, `recv`, `__open`, `__xstat64`, `readlink`: syscalls of replication and file handling, not compute. Not established: the exact CPU-s per thread group (sampling too sparse), and whether a different
replication setting (for example fewer, larger parts: `blocks.period`, `max_rows`) lowers it; that is a ClickHouse/sink tuning measurement, not done here.

## Input batch count 1,000 (Docker default) vs 10,000 (Helm chart), native, 50,000 flows/s

Question: the chart's `connect.batchCount` is 10,000, Docker's `CONNECT_INPUT_BATCH_COUNT` 1,000; ClickHouse's exactly-once "rest" is a per-part cost, so does the bench overstate the cluster's ClickHouse cost per row?
Three cells in [results/profile-batch-20261212T060112Z/](results/profile-batch-20261212T060112Z/), same method, native pipeline, `CONNECT_SINK_MAX_ROWS` 50,000 and the 5 s period unchanged;
`CONNECT_INPUT_BATCH_COUNT` confirmed in the container environment (`env-r1.txt` of each cell). Host load 8-20 (the cells differ), one sample each.

| | eo, batch 1,000 | eo, batch 10,000 | alo, batch 10,000 (alo default: 1) |
|---|---:|---:|---:|
| rows stored/s in the window | 20,839 | 21,529 | 36,922 |
| sink INSERTs per second (query_log, both replicas) | 3.57 | 3.17 | 3.66 |
| parts created per second (part_log NewPart, both replicas, all 6 tables) | 24.3 | 22.0 | 24.7 |
| clickhouse-01 cores (limit 3), throttled periods | 3.04, 325 / 325 | 3.09, 335 / 335 | 2.96, 326 / 326 |
| clickhouse-02 cores (limit 3), throttled periods | 1.49, 11 / 326 | 1.64, 13 / 334 | 1.48, 4 / 326 |
| ClickHouse "rest" CPU-s in the window (cgroup minus queries and merges) | 79.8 | 82.0 | 36.6 |
| INSERT CPU-s / merge CPU-s | 39.9 / 33.7 | 41.3 / 35.7 | 68.9 / 49.6 |
| Keeper CPU-s | 8.9 | 9.1 | 9.2 |
| **Connect CPU-us per stored row** (cores of 10) | **77** (1.61) | **113** (2.44) | **33** (1.22; default batch: 138) |
| GC share of the Connect profile (CPU-us per row) | 52.5 % (24) | 64.4 % (44) | 50.4 % (18) |
| heap in use r1 / r2 (next GC target ~730 MiB) | 630 / 653 MiB | 698 / 759 MiB | 696 / 621 MiB |
| RSS r1 / r2 (limit 1,024 MiB) | 812 / 814 MiB | 811 / 850 MiB | 821 / 811 MiB |
| mallocs / bytes per row | 139 / 14.1 KB | 138 / 18.6 KB | 86 / 8.3 KB |
| Kafka lag slope (Prometheus, two points 15 s resolution; indicative) | +24.7k/s | +37.4k/s | +10.7k/s |
| `sanzu_flow_fallback_total` over the window | 0 | 0 | 0 |

- **Noise:** the rerun of the batch-1,000 cell stored 20.8k rows/s; the same cell in the previous section stored 17.9k (and the trace cell 19.8k): **cell-to-cell noise on the stored rate is about 10-15 %**, so 20.8k vs 21.5k is no difference.
- **The batch count does not change ClickHouse's cost at the sink's output.** INSERTs per second (3.6 vs 3.2) and parts per second (24 vs 22: about 6.8 parts per INSERT, one per table) fall by 9-12 %, rows per INSERT
  rise from about 5,800 to 6,800; "the rest", INSERT, merge and Keeper CPU are the same within noise (80 vs 82 CPU-s), and clickhouse-01 is throttled in every period either way.
  The INSERT rate appears to be set by the sink's blocks (one claim per Kafka partition and day, 24 partitions; inferred from the unchanged rate, not isolated), not by the input batch (the INSERTs here carry about 6-7k rows, far below `max_rows` 50,000). So the Docker bench does **not** overstate the cluster's
  ClickHouse cost per row because of the batch count; cutting the per-part cost would need fewer, larger INSERTs (for example a longer block period), which this measurement does not test.
- **A larger input batch costs Connect memory and GC in exactly-once:** Connect CPU 77 -> 113 us per row (+47 %, beyond the noise), GC 24 -> 44 us per row and 52 -> 64 % of samples, bytes allocated per row 14.1 -> 18.6 KB, heap 630-653 -> 698-759 MiB with RSS 850 MiB of 1,024:
  bigger blocks hold more rows at the memory limit. At 10,000 the limit is nearer than at 1,000 even at 21k rows/s.
- **At-least-once benefits a lot from input batching:** with 10,000 (the chart's value) Connect needs 33 us per row against 138 with its default of 1 (-76 %; framework, Kafka input and GC all shrink), 1.2 cores, and stores 36.9k rows/s against 31.3k, with ClickHouse again the limit (clickhouse-01 326 / 326 throttled periods).
  GC is 50 % of that profile at 18 us per row, heap 621-696 MiB of the 819 MiB limit.
- The first-section result stands: the 50,000 flows/s ceiling in the bench is clickhouse-01's 3 CPUs in both modes.

## Not done / limits

- One run per cell, no repetition: the four profiles are one sample each of a loaded, slower-than-before host. Differences below about 10 % between cells are not established.
- The stage rules (`RULES` in `loadtest/profile.sh`) were written from package names before seeing real profiles; the "other (unattributed)" row stays below 0.5 % of samples, but a frame can sit in a wrong
  bucket (for example Bloblang's message copy-on-write is counted as interpreter).
- The 50,000 flows/s runs of the first measurement do not show a sustained ceiling (10,000 rows/s stored). In exactly-once clickhouse-01 was already at its 3-CPU limit there (see the native section, which corrects the "Connect limits" reading of exactly-once.md for exactly-once); at-least-once was Connect-bound.
