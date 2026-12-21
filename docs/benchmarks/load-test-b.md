# Load test B: Connect go/no-go (PRD M4: E8, T5, T6, K5)

Date: 2026-12-05. Harness: `make bench-loadtest` ([loadtest/README.md](../../loadtest/README.md)).

> **Scope.** Every figure on this page is for the at-least-once pipeline (0.1.x, now `connect/pipeline-at-least-once.yaml`). The exactly-once pipeline (the default since 0.2.0) was measured separately; method, results and open items: [exactly-once.md](exactly-once.md).

## Verdict and decision

**Measured: NO-GO on this machine.** After tuning, Connect sustained **32,000-33,000 flows/s** into
ClickHouse on one 16-vCPU host with all four enrichment processors on (gate run: 32,018 rows/s over
the steady window of a 10-minute run at 50,000 flows/s offered, input batching on). The 50,000
flows/s gate (E8, T6) was not met. The limit is CPU, not a Connect ceiling: throughput per Connect
core stayed flat with 1, 2 and 3 replicas in one consumer group (E7), and the host was saturated.

**Decision (owner, 2026-12-05): keep Connect, scale by replicas.** The Go consumer (E8 fallback)
will not be built. Capacity comes from more Connect replicas and cores, sized from the shipped
configuration's measured per-core rate ([Sizing](#sizing)); `flows-raw`'s 24 partitions cap
consumer parallelism at 24 replicas.

**The shipped configuration (input batching off) costs about 33 % more CPU per flow** than with
input batching on: **~2,450 flows/s per Connect core (~410 us/flow)** against ~3,000-3,500
(300-330 us/flow). Measured 2026-12-05 with the chart/Docker defaults ([runs A-C](#shipped-configuration-2026-12-05)):
19,569 rows/s on 2 replicas using 8.0 cores at 50k offered; 16,000 flows/s sustained with lag
bounded, flows queryable within ~2 s and no loss or duplicates; input batching alone brings it back to 3,260 per core.
Size by these numbers, not by the gate run's.

The per-flow cost is about 2.5x the stack-free micro-benchmark (`make bench-enrichment`, ~160 us/flow
on 4 fixture records with the output dropped). The [CPU profile](#cpu-profile-shipped-configuration)
shows where it goes: the processors' Bloblang mappings (~59 % with their allocations), Go GC (~19 %),
per-batch metrics and tracing paid per flow when batches are single flows (~11 %), and row JSON
encoding (~5 %); Kafka consumption and the HTTP insert are only a few percent.
ClickHouse needs about 0.11 cores per 1,000 flows/s across both replicas of a shard (mostly the
three rollup materialized views and their merges); Kafka well under 1 core at these rates.

## Sizing

From the shipped configuration (input batching off, output batch 10,000, `threads: -1`; run A):
**~2,450 flows/s per Connect core** with all four processors on, and ClickHouse **~0.11 cores per
1,000 flows/s** for a 2-replica shard (servers + Keeper; gate run 0.11, run A 0.10, run B 0.14). The
table plans Connect at 70 % CPU at the peak rate (headroom for backlog catch-up after an outage or a
rebalance, and for a busier mix) and ClickHouse at 0.11 + 30 % (= run B's 0.14). The shipped
configuration was measured on one host up to **19,569 rows/s** (run A, Connect saturated) and kept up
at **16,000 flows/s** (runs B and B2). The per-core rate behind every row is measured; the rows above
16,000 flows/s apply it to rates the shipped configuration never ran at, so they are marked
**(extrapolated)**: a linear extrapolation, not a measurement.

| Peak flows/s | Connect cores | Connect replicas x CPU request | ClickHouse cores (whole cluster) | `flows-raw` partitions |
|---|---|---|---|---|
| 5,000 | 3 | 3 x 1 (chart default) | 2 replicas x 1 | 24 |
| 10,000 | 6 | 3 x 2 | 2 x 1 | 24 |
| 20,000 (extrapolated) | 12 | 3 x 4 | 2 x 2 | 24 |
| 30,000 (extrapolated) | 18 | 5 x 4 | 2 x 3 | 24 |
| 50,000 (E8 gate; extrapolated) | 30 | 8 x 4 | 2 x 4 | 24 |
| 100,000 (extrapolated) | 60 | 15 x 4 | 2 shards x 2 x 4 | 24 |
| 200,000 (extrapolated) | 120 | 24 x 5 (partition cap) | 2 shards x 2 x 8, or 4 shards | 24 is the cap: go to 48 first |
| 500,000 (rollout target; extrapolated) | 295 | 74 x 4 | ~70 (e.g. 5 shards x 2 x 8) | >= 96 |

- **Connect replicas**: about 4 cores each (the measured layout: two 5-CPU replicas used 4.0 each),
  memory request 1-2 Gi, limit 3 Gi. Keep at least 3 for HA (chart default). The chart's default
  3 x 1 CPU request is enough for ~5,000 flows/s.
- **Partitions cap parallelism**: one partition is read by one replica, so at most 24 replicas do
  work with 24 partitions. Beyond ~150k flows/s raise `kafka.topics.flowsRaw.partitions` (Kafka can
  add partitions; it remaps keys to partitions once, which the pipeline does not mind: nothing
  depends on per-exporter ordering) and only then add replicas.
- **One exporter fits one replica**: flows are keyed by exporter, so the busiest exporter's rate must
  stay below one replica's capacity (~9,800 flows/s at 4 cores). The test fleet's top exporter was
  15 % of all flows. If one exporter gets bigger, change the Kafka key (see [Partition skew](#partition-skew-k5)).
- **Input batching on** (`connect.pipeline.inputBatchCount: 2000`, `inputBatchPeriod: 200ms`) saves
  about a quarter of Connect cores (run C: 3,260 instead of 2,440 flows/s per core), at the cost of DLQ precision (a rejected row sends its whole input
  batch to `flows-dlq`). Divide the Connect column by ~1.3 if you turn it on.
- **Kafka**: under 0.5 core on the single Docker broker (RF 1) at 20-32k flows/s; with RF 3 on
  Strimzi expect about three times the disk and network writes. Not measured on Kubernetes.
- **How to scale**: set `connect.replicas` (and `connect.resources.requests.cpu`), or enable
  `connect.autoscaling` (an HPA on CPU, `maxReplicas` <= the partition count). Watch
  `kafka_consumergroup_lag` (alert `SanzuKafkaConsumerLagHigh`): lag that grows while Connect CPU is at its
  request means add replicas; lag that grows while Connect is idle means ClickHouse or one hot
  partition. Scaling on lag itself needs an external-metrics adapter (KEDA or prometheus-adapter);
  the chart does not ship one.

## Method

Load test B (T5) skips the UDP collector: a loader container (Redpanda Connect 4.121.0, `loadtest/`)
writes goflow2 `-format bin` records (`<varint length><flowpb.FlowMessage>`, the bytes goflow2 v2.2.7
writes) straight into Kafka `flows-raw` at a fixed rate, keyed by exporter address so one exporter
always lands on one of the 24 partitions, as with goflow2. Records come from a pre-encoded pool of
20,000 flows with `time_received_ns` spliced to "now" per 10 ms tick (the loader costs ~0.6 core at
50k flows/s). The rest is the normal Docker stack (`deploy/docker/compose.yaml`) plus
`loadtest/compose.override.yaml`: NetFlow generator off, CPU limits per tier, Connect replicas in
one consumer group (`sanzu-connect`, E7), and bench enrichment data mounted over `/connect/data/gen`.

All four enrichment processors are on (T6), with data that mostly hits:

| Fleet | |
|---|---|
| Exporters | 240 known (70 % IPv4, 30 % IPv6) + 20 unknown; 90 % of flows from known ones, Zipf s = 1 (top exporter 14.8 %, top 10 43.5 % of flows) |
| Interfaces | 8,277 (20-50 per exporter); 93 % of ifindexes known, 4 % zero, 3 % unknown |
| Own prefixes | 50 (v4 + v6); 45 % own -> public, 45 % public -> own, 5 % own -> own, 5 % private unmatched |
| GeoIP | the repo's synthetic DB; public addresses are in it |
| Miss ratios seen | exporter ~10.5 %, interface ~16 %, prefix ~5 %, geoip 0 % (all by design) |

What the report measures (`loadtest/report.py`, sampled every 10 s): rows/s stored in `sanzu.flows`
over the steady window (after 20 % warm-up), consumer lag (kafka-exporter via Prometheus), produced
(Kafka end offsets) vs stored, time-to-queryable (now minus the newest stored `time_received`, 1 s
resolution), drain time after the loader stops, `docker stats` CPU per tier, records per partition
(K5) and enrichment miss ratios.

## Hardware

One VM: 16 vCPUs (Intel Core i9-13900H host, hybrid P/E cores, 1 thread per vCPU), 30 GB RAM, QEMU
virtual disk, Linux 7.0, Docker 29.10.1. Everything runs on this one host: Kafka, both ClickHouse
replicas + Keeper, the Connect replicas, the loader, Prometheus and Grafana. During the gate run no
other Compose stack (other than two idle unrelated containers, `salt` and a Woodpecker CI agent, both
~0 % CPU) and no kind cluster ran.

## Results: gate run (input batching on)

Gate run: 50,000 flows/s offered for 600 s, `loadtest/results/20261205T044216Z/` (not committed;
`results/` is gitignored). Command:

```sh
make bench-loadtest LOADTEST_RATE=50000 LOADTEST_DURATION=600 LOADTEST_CONNECT_REPLICAS=3 \
  LOADTEST_CONNECT_CPUS=4.5 CONNECT_THREADS=5 CONNECT_BATCH_COUNT=50000 \
  CONNECT_INPUT_BATCH_COUNT=2000 CONNECT_INPUT_BATCH_PERIOD=200ms \
  LOADTEST_CH_CPUS=3 LOADTEST_KAFKA_CPUS=2 LOADTEST_LOADER_CPUS=1 LOADTEST_DRAIN_MAX_S=120
```

Resources per tier (Docker limits) and what was used (`docker stats`, average / max cores):

| Tier | Limit | Used avg | Used max |
|---|---|---|---|
| Connect | 3 replicas x 4.5 CPU, 3 GB each, 5 pipeline threads each | 10.57 | 12.43 |
| ClickHouse | 2 replicas x 3 CPU, 2 GB each; Keeper 512 MB (no CPU limit) | 3.54 | 4.77 |
| Kafka | 1 broker, 2 CPU, 1.5 GB | 0.35 | 1.80 |
| Loader | 1 CPU, 512 MB | 0.60 | 0.73 |
| Other (Prometheus, Grafana, exporters) | as in the stack | 0.08 | 0.29 |

| Measure | Result |
|---|---|
| Produced | 30,000,000 flows, 48,475 flows/s over the loader's run (the loader kept up) |
| Sustained into ClickHouse | **32,018 rows/s** (steady window 140-630 s) |
| Consumer lag | grew steadily ~17k flows/s, max 9.87 M records at the loader stop |
| Stored vs produced | 23,958,474 stored when the 120 s drain limit ran out; produced - stored = 6.04 M and the last lag sample was 6.20 M. Stored + lag ≈ produced: they differ only by rows already stored whose offsets were not yet committed. The report's "loss 20 %" is that backlog, not loss. The gate run did not drain, so it cannot show duplicates. The verifier's drained 180 s run with the same settings did: 9,000,000 produced and 9,000,000 stored exactly: as many rows as records, which a loss cancelled by a duplicate would also give, so not proof of zero of either (records were not compared by ID; [insert-faults.md](insert-faults.md) does that) (33,636 rows/s sustained, drained in 238 s). DLQ 0. |
| Time to queryable | while producing, newest stored flow was p50 9.2 s, p99 11.7 s, max 12.4 s old; it grows once a backlog builds, since Kafka holds what Connect has not reached yet |
| Drain | not reached within 120 s (backlog of ~10 M at ~32k/s needs ~5 min) |
| Enrichment misses | exporter 11.1 %, interface 16.4 %, prefix 5.1 %, geoip 0 % (as designed) |

Best result per configuration: run 5 (2 x 5 CPU Connect) 33,025 rows/s; gate (3 x 4.5 CPU) 32,018
rows/s. Two replicas at 5 CPU each were already CPU-bound (9.4 of 10 cores), and the third replica
only competed for the same saturated host.

## Shipped configuration (2026-12-05)

The configuration that ships in Docker and Helm: input batching off (`CONNECT_INPUT_BATCH_COUNT=1`),
ClickHouse batch 10,000, `threads: -1`, max in flight 4, checkpoint limit 20,000. Same host, fleet and
quiet machine as above (no other Sanzu stack; `salt` and the Woodpecker agent idle), Connect
2 replicas x 5 CPU / 3 GB, ClickHouse 2 x 3 CPU, Kafka 2 CPU, loader 1 CPU. Commands:

```sh
# run A: capacity at 50k offered
make bench-loadtest LOADTEST_RATE=50000 LOADTEST_DURATION=300 LOADTEST_CONNECT_REPLICAS=2 \
  LOADTEST_CONNECT_CPUS=5 LOADTEST_CH_CPUS=3 LOADTEST_KAFKA_CPUS=2 LOADTEST_LOADER_CPUS=1 LOADTEST_DRAIN_MAX_S=60
# run B: a rate it sustains (same, LOADTEST_RATE=16000 LOADTEST_DURATION=240 LOADTEST_DRAIN_MAX_S=300),
#        with Connect's debug endpoints on (`run --set http.debug_endpoints=true`) for the CPU profile
# run C: as A with only input batching on (CONNECT_INPUT_BATCH_COUNT=2000 CONNECT_INPUT_BATCH_PERIOD=200ms)
```

| Run | Offered | Sustained into ClickHouse | Connect cores (avg / max) | flows/s per Connect core | ClickHouse cores | Lag | Time to queryable p50 / p99 |
|---|---|---|---|---|---|---|---|
| A (shipped) | 49,269 flows/s x 300 s | **19,569 rows/s** | 8.01 / 8.50 of 10 | **2,443** | 1.99 | grew ~30k/s, 9.0 M max | 16.6 / 18.6 s (backlog) |
| B (shipped) | 16,009 flows/s x 240 s | **15,994 rows/s** (kept up) | 6.58 / 7.68 | 2,431 | 2.21 | bounded: avg 23k, max 72k | **1.2 / 2.2 s** |
| B2 (= B, 600 s drain) | 16,027 flows/s x 240 s | **15,875 rows/s** (kept up) | 6.57 / 7.40 | 2,416 | 2.09 | bounded: avg 11k, max 54k | 1.7 / 2.7 s |
| C (input batching only) | 49,066 flows/s x 240 s | **29,735 rows/s** | 9.12 / 9.75 of 10 | **3,260** | 3.25 | grew ~19k/s, 4.7 M max | 10.1 / 14.1 s (backlog) |

Reports (text, with the 10 s timeline) are committed in [results/](results/):
`20261205T154627Z-A-shipped-50k.txt`, `20261205T155412Z-B-shipped-16k.txt`,
`20261205T160529Z-C-inputbatch-50k.txt`, `20261205T162527Z-B2-shipped-16k.txt`. Runs A-B2 ran
with the sFlow demo source on (~16 flows/s, < 0.1 % of the offered rate; see B2 below).

- **Per-core rate**: A and B agree at ~2,440 flows/s per Connect core (~410 us/flow) whether Connect
  is saturated or not, against 3,000-3,500 in the tuned gate run (input batch 2,000, output batch
  50,000). In A each replica used ~4.0 of its 5 CPUs and did not go higher: plan ~4 cores and
  ~9,800 flows/s per replica.
- **Input batching is the whole gap**: turning on only input batching (run C, output batch still
  10,000) gave 3,260 flows/s per core (~307 us/flow), the same as the tuned gate run; the bigger
  output batch adds little. So the shipped default costs **~33 % more CPU per flow**, and turning
  batching on saves about a quarter of the Connect cores (with the DLQ trade-off in
  [Tuning](#tuning-what-was-tried), item 2).
- **B kept up** at 16k flows/s on 2 replicas (82 % of A's capacity): rows/s matched the offered rate,
  lag stayed under 72k records (a few seconds), newest flow queryable within ~2 s. DLQ 0 in both runs;
  enrichment miss ratios as designed (exporter 10-13 %, interface 15-18 %, prefix 5 %, geoip 0 %).
- **Counts consistent with no loss and no duplicates (run B2)**; a count comparison cannot rule out a loss cancelled by a duplicate, and records were not compared by ID (that is [insert-faults.md](insert-faults.md)). In B the report never saw the drain finish: after the loader
  stopped, lag fell to a few dozen records but the stored count kept rising ~16 rows/s for the whole
  drain window. The cause is the harness, not Connect: the sFlow demo source (`sflow-demo`, added to
  the stack after the gate run) was not scaled to 0 by `loadtest/compose.override.yaml`, so it kept
  sending ~16 flows/s through goflow2 into `flows-raw` and lag never reached 0. B2 repeated B with a
  600 s drain window and then counted directly: Kafka `flows-raw` end offsets 3,854,032, ClickHouse
  `flows_local` 3,853,920 on clickhouse-01 and 3,853,936 on clickhouse-02 a moment later (replication
  queues empty), consumer lag 80 at that moment (counts appended to the committed B2 report),
  i.e. stored = produced minus the 80-96 records still in flight (5-6 s of the demo trickle), and
  stored never exceeded produced. B2 itself: 16,027 flows/s offered,
  15,875 rows/s sustained, lag avg 10.6k / max 54k, time to queryable p50 1.7 s / p99 2.7 s, Connect
  6.57 cores, ClickHouse 2.09. The overlay now scales `sflow-demo` to 0 too, and
  `tests/loadtest_static.sh` (in `make test`) fails if any flow source other than the loader runs
  under it.

## Re-run after accuracy-guard (2026-12-09)

Run B repeated on the branch that adds the provenance columns (written by Connect's `normalize`), the
pinned `sanzu_ingest` insert settings (`async_insert=0`) and the ops-observability work, same knobs as
run B (`LOADTEST_RATE=16000 LOADTEST_DURATION=240`, 2 Connect x 5 CPUs, ClickHouse 3 CPUs,
`LOADTEST_DRAIN_MAX_S=300`). Reports: [run 1](results/20261209T025110Z-B-accuracy-guard-16k.txt),
[run 2](results/20261209T025709Z-B-accuracy-guard-16k.txt).

| | B2 (0.1.1, 2026-12-05) | Run 1 | Run 2 |
|---|---|---|---|
| Verdict | PASS | **FAIL** | PASS (by 12 rows/s) |
| Sustained rows/s (gate 15,680) | 15,875 | 14,844 | 15,692 |
| Consumer lag avg / max | 10.6k / 54k | 171k / 298k | 310k / 404k |
| Time to queryable p50 / p99 | 1.7 s / 2.7 s | 1.8 s / 2.0 s | 3.7 s / 11.7 s |
| Connect cores avg | 6.57 | 6.68 | 6.91 |
| Host 1-minute load, start to end | n/a | 3.0 to 10.8 | 8.3 to 13.2 (another stack running) |
| Stored vs produced after drain | not drained | 3,840,000 = 3,840,000 | 3,840,000 = 3,840,000 |

At 16,000 flows/s Connect kept up only marginally in both runs: lag grew for the whole run, where B2 held it near 10k. Run 1 stored fewer rows per second with about the same Connect CPU, which read as roughly 9 % more Connect CPU per row. **That figure is not confirmed and is withdrawn** (the paired measurement is in [the next section](#011-against-8d7550d-paired-runs-under-shared-load-2026-12-09)). Those two runs were starved by host load (the second shared the host with another stack), and an independent micro-benchmark (pinned Connect 4.121.0 binary, the full `pipeline:` section with Kafka metadata set, 200k fixture records, 1 thread, 6 alternating pairs, user+sys CPU) measured the provenance fields at about +1.7 % (57.25 s without, 58.20 s with; paired differences -1.4 to +3.9 s, within noise). Equal stored and produced counts are consistent with no loss and no duplicates, not proof of either (see above).

## 0.1.1 against 8d7550d: paired runs under shared load (2026-12-09)

Question: does the accuracy-guard pipeline (8d7550d: provenance columns, pinned insert settings, process and Go runtime metrics) cost more Connect CPU per row than 0.1.1? Method: `loadtest/ab.sh` with `AB_SERIES=gap-8k`, one stack slot, one run at a time, 8,000 flows/s for 300 s, 2 Connect x 5 CPUs, ClickHouse 3 CPUs, `LOADTEST_DRAIN_MAX_S=300`; both arms use the stock `redpandadata/connect:4.121.0` image, pinned by tag and never built from a worktree (the running image id is recorded only in the later runs, `sha256:e5b8dd2d...`). Back-to-back pairs, the order reversed every other rep. CPU is the cgroup user+sys of the Connect containers over the steady window (from 20 % of the run to the loader stop) divided by the rows stored in that window. A run counts only if it passes the gate (sustained >= 98 % of the target, lag drained, no loss): a starved run is kept as `*-INVALID-<k>` and redone, at most twice.

**At 8,000 flows/s under shared load (1-minute load average 10-28 in the valid runs, 54-66 and more later, on 16 cores; 3-4 other Sanzu stacks up), 2 valid pairs were obtained:**

| | 0.1.1 rep 1 | 8d7550d rep 1 | 0.1.1 rep 2 | 8d7550d rep 2 |
|---|---|---|---|---|
| Host load start / end | 12.4 / 27.9 | 24.1 / 16.5 | 26.4 / 19.9 | 11.0 / 28.4 |
| Connect CPU-s per 1M rows | 507.5 | 495.8 | 481.6 | 504.4 |
| ClickHouse CPU-s per 1M rows (both replicas) | 233.9 | 223.9 | 206.2 | 232.6 |
| Keeper CPU-s per 1M rows | 16.4 | 16.6 | 15.6 | 17.3 |
| Sustained rows/s | 7,888 | 7,974 | 7,989 | 7,861 |
| Time to queryable p50 / p99 | 1.6 / 1.7 s | 1.2 / 2.2 s | 1.6 / 1.7 s | 1.8 / 3.9 s |
| Lag avg | 32.4k | 17.6k | 20.2k | 57.3k |
| Stored vs produced | 2,400,000 = 2,400,000 | same | same | same |

Paired differences, 8d7550d minus 0.1.1: **Connect CPU per row -2.3 % (rep 1) and +4.7 % (rep 2)**; ClickHouse CPU per row -4.3 % and +12.8 %. Medians of the two runs per arm: Connect 494.6 (0.1.1) and 500.1 (8d7550d) CPU-s per 1M rows. The differences straddle zero: **no ~9 % gap is visible, and two pairs are too few to bound the difference.** The sizing figures, measured on 0.1.1, are not changed by this. Result files: `results/*-gap-8k-*` (`.txt` report, `.json` with the per-sample timeline, memory peaks and the query_log split).

The measurement is limited by the host. The series was meant to have 5 pairs; rep 3 of either arm never produced a valid run (3 attempts each), the host load having climbed to 54-66 and above, and the series was stopped there. The 16,000 flows/s runs of the same day (`results/*-gap-16k-*`, one run per arm, host load 13.6-35.6) were starved and are not used: sustained 13,149 and 10,579 rows/s against a gate of 15,680; they gave 456.9 (0.1.1) and 473.2 (8d7550d) Connect CPU-s per 1M rows. What the starved runs do show is that Connect CPU per row **rises with host load**: the invalid 8k attempts (appendix) read 517-592, against 481-508 in the valid ones. A difference of the size once read as a gap is within what host load alone moves.

**Appendix: invalid attempts (kept, not used above).**

| File (`results/`) | Host load start / end | Sustained rows/s | Lag avg | Connect CPU-s per 1M rows | Why invalid |
|---|---|---|---|---|---|
| `20261209T072404Z-gap-16k-v011-rep1` | 13.6 / 21.4 | 13,149 | 417k | 456.9 | 16k, below gate (series later dropped for 8k) |
| `20261209T073158Z-gap-16k-ag-rep1` | 18.7 / 35.6 | 10,579 | 861k | 473.2 | 16k, below gate, backlog not drained (loss 5.3 % is that backlog) |
| `20261209T075232Z-gap-8k-ag-rep1-INVALID-0` | 23.0 / 32.8 | 6,214 | 310k | 525.8 | below gate |
| `20261209T081858Z-gap-8k-v011-rep3-INVALID-0` | 13.9 / 35.6 | 6,886 | 94k | 517.5 | below gate |
| `20261209T082632Z-gap-8k-v011-rep3-INVALID-1` | 38.6 / 87.1 | 4,046 | 529k | 545.0 | below gate |
| `20261209T083800Z-gap-8k-v011-rep3-INVALID-2` | 54.1 / 27.7 | 5,561 | 407k | 524.8 | below gate |
| `20261209T084702Z-gap-8k-ag-rep3-INVALID-0` | 29.8 / 42.9 | 4,293 | 474k | 557.8 | below gate |
| `20261209T085701Z-gap-8k-ag-rep3-INVALID-1` | 57.5 / 54.4 | 4,025 | 496k | 591.9 | below gate |
| `20261209T090729Z-gap-8k-ag-rep3-INVALID-2` | 43.3 / 98.8 | 4,447 | 585k | 567.0 | below gate, backlog not drained within 300 s |

## CPU profile (shipped configuration)

One 30 s pprof CPU profile of one Connect replica (`/debug/pprof/profile?seconds=30`, committed as
[results/20261205T155412Z-B-connect-cpu.pprof](results/20261205T155412Z-B-connect-cpu.pprof); read it with
`go tool pprof -top -cum <file>`) during run B
(~8,000 flows/s through that replica, 3.0 cores busy). Shares of all CPU samples (cumulative,
overlapping where noted); input for later tuning, nothing was changed:

| Where | Share | Notes |
|---|---|---|
| Processors (decode, normalize, 4 enrichments, incl. their allocations) | 59 % | of which Bloblang mapping execution ~34 %, `switch`/`try` wrappers around it, protobuf decode 2.3 %, MaxMind lookups 4.3 % |
| Go GC background marking | 19 % | plus ~10 % in `mallocgc` inside the rows above: many small allocations per flow |
| Prometheus summaries (per-batch latency metrics) | ~9 % | `summary.Observe` 2 % + quantile stream flushes 7 %: with input batching off every flow is a batch, so each processor's latency summary is updated per flow |
| Row JSON encoding + lines archive for the insert | ~5-6 % | `encodeJSON` 5.7 %, `archive` 4.9 % (overlapping) |
| Tracing spans | ~2 % | `tracing.WithChildSpans` |
| Kafka consume (franz-go) | ~1-2 % | |
| HTTP insert to ClickHouse | < 0.5 % | below the profile's node cut-off |

What it suggests (not tried): input batching or cheaper per-batch overhead (metrics summaries and
tracing are paid per batch, so ~11 % per flow when batches are single flows); switching Connect's
Prometheus timing metrics to histograms (`metrics.prometheus.use_histogram_timing`) or dropping
per-processor latency metrics; fewer allocations in the Bloblang mappings (GC is a fifth of the
CPU; `GOMEMLIMIT` would at least make it less eager). Kafka and HTTP are not where the time goes.

## Tuning: what was tried

All runs 50,000 flows/s target unless noted, same fleet.

| Run | Connect | Other settings | Stored rows/s | Connect CPU | ClickHouse CPU | Note |
|---|---|---|---|---|---|---|
| 1 | 1 x 8 CPU, 8 threads, 512M->1G | baseline pipeline, old loader (4 CPU) | 9,221 | 4.3 | 2.3 | loader only reached 39k/s; Connect not CPU-bound |
| 2 | same | + input batching 1000 / 50 ms | 11,412 | 4.6 | 3.6 | Connect at its 1 GB memory limit: GC thrash |
| 4 | 1 x 8 CPU, memory 3G | as run 2 | ~20,000 | 6.0 | 4.8 | ClickHouse busy with async Distributed inserts and many small parts |
| 5 | 2 x 5 CPU, 5 threads, 3G | output batch 50,000, input batch 2000 / 200 ms, `distributed_foreground_insert=1`, cheap loader (1 CPU) | 33,025 | 9.4 (CPU-bound) | 2.3 | first run where Connect is the only bottleneck |
| gate | 3 x 4.5 CPU, 5 threads, 3G | as run 5 | 32,018 | 10.6 | 3.5 | 10 min |

Changes kept in the repo (Bento-compatible, offsets still committed only after ClickHouse acks):

1. **Cheaper decode + normalize** (`connect/pipeline.yaml`): protobuf `decode` operator (structured
   output, no JSON serialise/parse), no `branch` (the original bytes go to metadata and are restored
   for the DLQ by `dlq_restore`), no regex or lambda in the IP formatting. Full pipeline on 4 CPUs
   (`make bench-enrichment`, fixtures): ~19.4k -> ~24.7k flows/s. Bento has no `decode` operator, so
   Bento runs with `SANZU_PROTOBUF_OPERATOR=to_json`; normalize accepts both forms and
   `tests/smoke_connect.sh` lints and unit-tests Bento that way, and Connect both ways.
2. **Input batching** (`kafka_franz` `batching`, per partition, `CONNECT_INPUT_BATCH_COUNT` /
   `_PERIOD`): without it every flow is its own batch and each processor's per-batch overhead is paid
   per flow. The gate ran with 2000 / 200 ms. It ships **off** (count 1): with it on, a row
   ClickHouse rejects sends its whole input batch to `flows-dlq` (`make test-insert-dlq` saw 5 DLQ
   records for 2 bad rows); the good rows are also stored, so nothing is lost, but replaying the DLQ
   would duplicate them. Its throughput share, isolated on 2026-12-05 (run C), is ~33 % more
   flows per core. Turn it on for throughput once that DLQ behaviour is acceptable or the
   per-row path is made exact.
3. **Bigger ClickHouse batches** are a knob (`CONNECT_BATCH_COUNT`, default still 10,000; the gate
   used 50,000): fewer parts, fewer merges.
4. **`distributed_foreground_insert=1`** in Docker (follow-up 3, user `sanzu_ingest`, same as Helm):
   ClickHouse no longer writes every insert to local spool files and resends it.
5. Connect memory: 1 GB is too small at this rate. In-flight flows are structured rows of a few KB;
   use 2-3 GB per replica (the Helm default is now `requests.memory: 1Gi`, `limits.memory: 3Gi`).

Every knob is an env var with the previous default, mirrored in Docker (`deploy/docker/connect.yaml`)
and Helm (`connect.output.*`, `connect.pipeline.*`).

## Partition skew (K5)

Records per `flows-raw` partition in the gate run (30 M records, 24 partitions, mean 1.25 M):
min 141,110 (partition 21), max 5,095,353 (partition 22), **max/mean 4.08**. The busiest partition
carried 17 % of all flows, about 8,500 flows/s at 50k: it holds the top exporter (14.8 % of flows by
the Zipf mix) plus a few small ones. All 24 partitions received data.

- With keying by exporter, the hottest partition is bounded below by the biggest exporter's share,
  whatever the partition count: more partitions do not split one exporter. 24 partitions are enough
  for spreading 240 exporters (and for up to 24 Connect replicas), so **keep 24** (K2).
- Recovery from a backlog is bounded by the hottest partition: in the verifier's 180 s run the last
  ~1.5 M records drained at only ~10-13k rows/s with Connect mostly idle, because the 17 % partition
  drains on one consumer.
- The hot partition did not limit this run: Connect was CPU-bound across all its partitions, and one
  replica handled the 8.5k flows/s partition alongside its others. A single partition is processed
  by one replica, so the limit to watch is one exporter's rate against one replica's capacity
  (shipped configuration: ~2,450 flows/s per core, so a 4-core replica handles ~9,800 flows/s;
  with input batching on, ~3,100-3,500 per core and ~13-15k flows/s per 4-core replica).
- If one exporter ever exceeds what one replica can process, key by exporter + another field (or no
  key). Nothing in the pipeline needs per-exporter ordering: rows carry their own timestamps.
- goflow2 v2.2.7 itself keys by an opaque 4-byte value derived from the sampler address, so in
  production the exporter-to-partition mapping differs from the loader's (address text), but the
  one-exporter-one-partition property and therefore the skew are the same.

## History: the Go consumer fallback (not built)

PRD E8 planned a small Go consumer if Connect missed the gate. Before the owner decided, this report
specified what it would have to beat: the same job (consume, decode, normalize, four enrichment
processors, insert) under ~220 us CPU per flow to fit 50k flows/s on this host, with the same
guarantees (offsets committed after the ClickHouse ack, both DLQ paths, misses flagged not dropped,
one consumer group, the same row contract, data files and `sanzu_enrich_*` metrics). On 2026-12-05
the owner chose to keep Connect and buy cores instead, so that spec is retired; it remains in git
history (commit 776c94c).

## Tuning input (not done)

Cheaper Connect options not tried yet, each worth measuring with `make bench-loadtest` against the
per-core rate above: make the per-row insert DLQ exact so input batching can ship on (~25 % of
Connect cores, run C); `GOMEMLIMIT` at about 80 % of the memory limit (GC thrash limited run 2); replace the
enrichment cores' internal `try:` with a plain processor list (~8 % for four guards measured in the
micro-benchmark); insert with a binary format (`sql_insert` with the ClickHouse driver) instead of
JSON lines; a `cached` GeoIP lookup keyed by address; faster cores (this VM's vCPUs sit on a hybrid
P/E-core laptop CPU). See the [CPU profile](#cpu-profile-shipped-configuration) for where the time goes.
