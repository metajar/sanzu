# Load test B: Connect go/no-go (PRD M4: E8, T5, T6, K5)

Date: 2026-12-05. Harness: `make bench-loadtest` ([loadtest/README.md](../../loadtest/README.md)).

## Verdict

**NO-GO on this machine.** After tuning, Connect sustained **32,000-33,000 flows/s** into ClickHouse
with all four enrichment processors on (gate run: 32,018 rows/s over the steady window of a 10-minute
run at 50,000 flows/s offered). The 50,000 flows/s gate (E8, T6) was not met.

What limits it is CPU, not a Connect ceiling: Connect costs about **300-330 us of CPU per flow**
end to end (Kafka consume, decode, normalize, four enrichment processors, JSON rows, HTTP insert),
i.e. about 3,000-3,500 flows/s per core, and throughput per Connect core stayed in that range
with 1, 2 and 3 replicas in one consumer group (runs 4, 5, gate: 3.3k, 3.5k, 3.0k flows/s per core
used), so it scales with replicas (E7) as long as there are cores to give them. That per-flow cost
is about twice the stack-free micro-benchmark (`make bench-enrichment`, ~160 us/flow on 4 fixture
records with the output dropped): the difference is Kafka consumption, JSON serialisation of the
43-column rows, the HTTP insert, GC with many in-flight rows, and a more varied mix.
At 50k flows/s that is about 15-17 Connect cores, plus about 5-6 cores for ClickHouse (mostly the
three rollup materialized views and their merges) and 1 for Kafka: more than this 16-vCPU host has. During the gate run the host
was saturated (Connect 10.6 + ClickHouse 3.5 + loader 0.6 + Kafka 0.4 + others = ~15.5 of 16 vCPUs),
which is why a third replica (run "gate") gave no more than two (run 5).

Per the task rule, the Go consumer was **not** built. Whether to buy Connect cores (about 16 at 50k
flows/s, so about 160 at the 500k flows/s rollout target) or write the Go consumer is the owner's
decision; the numbers it needs are below.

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

## Results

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
| Stored vs produced | 23,958,474 stored when the 120 s drain limit ran out; produced - stored = 6.04 M and the last lag sample was 6.20 M. Stored + lag ≈ produced: they differ only by rows already stored whose offsets were not yet committed. The report's "loss 20 %" is that backlog, not loss. The gate run did not drain, so it cannot show duplicates. The verifier's drained 180 s run with the same settings did: 9,000,000 produced and 9,000,000 stored exactly, so no loss and no duplicates (33,636 rows/s sustained, drained in 238 s). DLQ 0. |
| Time to queryable | while producing, newest stored flow was p50 9.2 s, p99 11.7 s, max 12.4 s old; it grows once a backlog builds, since Kafka holds what Connect has not reached yet |
| Drain | not reached within 120 s (backlog of ~10 M at ~32k/s needs ~5 min) |
| Enrichment misses | exporter 11.1 %, interface 16.4 %, prefix 5.1 %, geoip 0 % (as designed) |

Best result per configuration: run 5 (2 x 5 CPU Connect) 33,025 rows/s; gate (3 x 4.5 CPU) 32,018
rows/s. Two replicas at 5 CPU each were already CPU-bound (9.4 of 10 cores), and the third replica
only competed for the same saturated host.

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
   would duplicate them. Its throughput share was not isolated (run 2 changed it alone while memory
   was the limit). Turn it on for throughput once that DLQ behaviour is acceptable or the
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
  (~3,100-3,500 flows/s per core; a replica with 4-5 cores handles ~15k flows/s).
- If one exporter ever exceeds what one replica can process, key by exporter + another field (or no
  key). Nothing in the pipeline needs per-exporter ordering: rows carry their own timestamps.
- goflow2 v2.2.7 itself keys by an opaque 4-byte value derived from the sampler address, so in
  production the exporter-to-partition mapping differs from the loader's (address text), but the
  one-exporter-one-partition property and therefore the skew are the same.

## What a Go consumer would need to beat

The Go consumer (E8 fallback) would replace only Connect. ClickHouse, Kafka and the schema stay.

- **Target to beat:** Connect needs ~300-330 us CPU per flow for the full job (consume, decode,
  normalize, exporter/interface/GeoIP/prefix enrichment, insert). On this host the Go consumer must
  do the same job at 50,000 flows/s within the ~11 cores left after ClickHouse, Kafka and the
  loader, i.e. **under ~220 us/flow**; to be worth the custom code it should be several times
  cheaper (a hand-written decoder with map lookups and a native or RowBinary insert would be
  expected to need a few tens of us per flow, but that is an estimate, not a measurement).
- **Same guarantees:** offsets committed only after ClickHouse acknowledges (E4); undecodable
  records and rows ClickHouse rejects go to `flows-dlq` with the error (E5, follow-up 1);
  enrichment misses flagged in `enrich_missing`, never dropped (E6); horizontal scaling in one
  consumer group (E7); the same `sanzu.flows` row contract and the four processors' data files
  (`connect/data/gen`) and metrics (`sanzu_enrich_*`), or the monitoring and dashboards break.
- **Same test:** `make bench-loadtest` measures it unchanged if it consumes `flows-raw` as group
  `sanzu-connect`.

Cheaper Connect options not tried in the time box (each could narrow the gap, none closes a 1.6x
gap alone): replace the enrichment cores' internal `try:` with a plain processor list (the guard
change measured ~8 % for four guards); insert with a binary format instead of JSON lines; give
GeoIP lookups a `cached` processor keyed by address; run on a host with more or faster cores (the
VM's vCPUs sit on a hybrid P/E-core laptop CPU).
