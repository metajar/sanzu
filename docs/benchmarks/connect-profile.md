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

## Not done / limits

- One run per cell, no repetition: the four profiles are one sample each of a loaded, slower-than-before host. Differences below about 10 % between cells are not established.
- The stage rules (`RULES` in `loadtest/profile.sh`) were written from package names before seeing real profiles; the "other (unattributed)" row stays below 0.5 % of samples, but a frame can sit in a wrong
  bucket (for example Bloblang's message copy-on-write is counted as interpreter).
- The 50,000 flows/s runs do not show a sustained ceiling (10,000 rows/s stored; backlog grows by 30,000-45,000 rows/s). Whether Connect (6.5-7 of 10 cores, no throttling) or ClickHouse (5.1 of 6 cores in exactly-once) limits is not separated here;
  at-least-once at 50,000 flows/s has ClickHouse at 3.5 cores and Connect at 7.1, so there Connect or the host.
