# Load test B (PRD T5): Kafka -> Connect -> ClickHouse

Injects goflow2 records straight into Kafka `flows-raw` at a fixed rate, so the
numbers measure Connect and ClickHouse (plus Kafka) without the UDP collector.

```sh
make bench-loadtest                                         # 50000 flows/s for 600 s
make bench-loadtest LOADTEST_RATE=5000 LOADTEST_DURATION=60 # quick check (~3 min with stack start)
make bench-loadtest LOADTEST_CONNECT_REPLICAS=2 CONNECT_THREADS=4 LOADTEST_KEEP=1
```

One stack at a time: run it on a machine (or worktree slot, `.env`) with no other
Sanzu stack. The run always starts from a fresh stack (`down -v` first) and tears it
down with volumes at the end unless `LOADTEST_KEEP=1`. Exit status 1 when the
sustained rate is below 98 % of the target or more than 0.1 % of flows are lost;
the full report is printed either way.

## What it does (`loadtest/run.sh`)

1. `loadtest/gen_data.py`: builds the bench fleet into `loadtest/data/` (gitignored):
   CSVs in `src/`, compiled with the repo's `connect/data/tools/build_*.py` into
   `gen/` (GeoIP: the synthetic test DB copied from `connect/data/gen`), the loader
   config `loader.yaml` with its record pool, and `fleet.json`.
2. `loadtest/check_record.sh`: the encoder matches the goflow2 fixtures
   (`connect/tests/fixtures/*.bin`: same varint prefix, same encoded fields), and
   loader records decode with the pipeline's trick, carry the current
   `time_received_ns` and are keyed by their exporter address.
3. `docker compose -f deploy/docker/compose.yaml -f loadtest/compose.override.yaml up -d --wait`.
   The override mounts `loadtest/data/gen` over `/connect/data/gen`, scales
   `generator` and `flowgen` to 0 (checked by `tests/loadtest_static.sh`), sets CPU limits and Connect replicas, and passes the
   `CONNECT_*` tuning variables to Connect. `deploy/docker/*` is not changed.
4. `loadtest/report.py`: starts the `loader` service (profile `loadtest`), samples
   every 10 s until it exits, waits for consumer lag 0 (max 5 min), writes
   `loadtest/results/<UTC timestamp>/report.{txt,json}` and prints the text.

## Fleet and traffic

- 240 known exporters (70 % IPv4 `10.200.x.y`, 30 % IPv6 `fd00:ffff::x:y`), 20-50
  interfaces each (8277 in all: names, descriptions, speeds, boundaries), 50 own
  prefixes (`10.n/16`, `10.n.m/24`, `100.64.m/24`, `fd10:n:1::/48`), 20 unknown exporters.
- Exporter: 90 % known, Zipf (s = 1) across the 240 (top exporter ~15 % of all
  flows, top 10 ~44 %); 10 % unknown (flagged `exporter`, by design).
- Ifindex, each side: 93 % a known index of the exporter, 4 % 0 (not looked up), 3 % unknown.
- 70 % IPv4, 30 % IPv6. 45 % own -> public, 45 % public -> own, 5 % own -> own,
  5 % private-unmatched (`172.31/16`, `fd99::/16`) -> public (flagged `prefix`).
  Public v4 is any public /8 and public v6 is `2a00:1450::/32`; both are in the
  synthetic GeoIP DB, so `geoip` should miss ~0 %.
- Expected miss ratios: exporter ~10 %, interface ~15 %, prefix ~5 %, geoip ~0 %.
- Record: `<varint length><flowpb.FlowMessage>`. `gen_data.py` pre-encodes a pool of
  `LOADTEST_POOL` (20000) records with the mix above (stdlib encoder
  `loadtest/flowpb.py`, field numbers read from `connect/proto/flow.proto`), with
  `time_received_ns` written first as a 9-byte varint placeholder. Per flow the loader
  picks a random pool record and splices in the current time in ns (one 9-byte
  varint per 10 ms tick), so the length prefix stays valid and every record is fresh.
  `time_flow_start_ns`/`time_flow_end_ns` stay fixed (a 2023 placeholder; nothing in
  the pipeline keys on them). Kafka key = exporter address text, `murmur2_hash`
  partitioner, so one exporter always lands on one partition, as with goflow2.
  (goflow2 v2.2.7 itself writes an opaque 4-byte key derived from `sampler_address`,
  not the text; only the one-exporter-one-partition property matters here.)
- Rate: a `generate` input ticks every 10 ms with `LOADTEST_RATE / 100` flows per
  tick, split by `unarchive` and filled in the pipeline threads. If the loader is
  CPU-bound, ticks are skipped and the *produced* rate drops below the target: the
  report shows both. Measured (output `drop`, no Kafka): ~125k flows/s on 1 CPU,
  ~190k on 2. Parsing the pool takes ~7 s at start-up (20000 records; ~3 s at
  5000); the report measures production from the loader's first sent record.

## Knobs (make variables or environment)

| Variable | Default | Effect |
|---|---|---|
| `LOADTEST_RATE` | 50000 | Target flows/s produced |
| `LOADTEST_DURATION` | 600 | Seconds of production |
| `LOADTEST_CONNECT_REPLICAS` | 1 | Connect containers, one consumer group (`sanzu-connect`) |
| `LOADTEST_CONNECT_CPUS` | 4 | CPU limit per Connect container |
| `LOADTEST_CONNECT_MEM` | 3G | Memory limit per Connect container (1G made Go GC thrash at 50k flows/s) |
| `LOADTEST_CH_CPUS` | 3 | CPU limit of clickhouse-01 and clickhouse-02 each |
| `LOADTEST_KAFKA_CPUS` | 2 | CPU limit of the Kafka broker |
| `LOADTEST_LOADER_CPUS` | 1 | CPU limit of the loader; also its pipeline threads (`LOADTEST_LOADER_THREADS` overrides) |
| `LOADTEST_POOL` | 20000 | Pre-encoded records the loader picks from (more = more variety, slower start-up) |
| `CONNECT_THREADS`, `CONNECT_BATCH_COUNT`, `CONNECT_MAX_IN_FLIGHT`, `CONNECT_CHECKPOINT_LIMIT`, `CONNECT_INPUT_BATCH_COUNT`, `CONNECT_INPUT_BATCH_PERIOD` | empty (pipeline default) | Passed through to Connect (`connect/pipeline.yaml`) |
| `LOADTEST_ENRICHERS` | 0 | 1 turns on netbox_device, netbox_interface and customer, with the bench fleet in a NetBox test double (`enrichers.override.yaml`; [results](../docs/benchmarks/enrichers.md)) |
| `LOADTEST_KEEP` | 0 | 1 leaves the stack running after the report |
| `LOADTEST_SAMPLE_S`, `LOADTEST_DRAIN_MAX_S` | 10, 300 | Sample period; max wait for lag 0 after the loader stops |

With more than one Connect replica, Prometheus scrapes `connect:4195`, which
resolves to one replica at a time: Connect metrics are then partial. The report's
own numbers come from ClickHouse, Kafka offsets and `docker stats`, not from Connect metrics.

## Report fields

| Field | Meaning |
|---|---|
| produced | Records appended to `flows-raw` during the run (Kafka end offsets after minus before), and that over the production time (loader's first sent record to its exit; start-up excluded) |
| stored | Rows in `sanzu.flows` with `time_received` >= run start (the generator is off, so all are loader rows) |
| loss, duplicates | `max(0, produced - stored) / produced`; `stored - produced` when at-least-once redelivery duplicated rows. Duplicates are `n/a (not drained)` when the backlog did not drain within `LOADTEST_DRAIN_MAX_S`, since unconsumed records would hide them, and loss is then backlog, not loss |
| sustained | Rows/s into ClickHouse between the end of warm-up (20 % of the run, >= 10 s) and the loader stop: slope of the stored count |
| consumer lag | `kafka_consumergroup_lag` of `sanzu-connect` from Prometheus (kafka-exporter, 15 s scrape), max and mean of the samples |
| time-to-queryable | `now - max(time_received)` of stored rows each sample while producing (p50/p99/max). `time_received` has 1 s resolution, so values under ~1 s mean "current" |
| drain | Seconds from the loader stop until the last row was queryable (sample resolution: 5 s) |
| cpu cores | `docker stats` CPU % / 100 summed per tier (loader, kafka = broker, connect, clickhouse = servers + keeper, other), avg and max over the steady samples |
| partitions | Records per `flows-raw` partition in the run: non-empty count, min/max/mean and max/mean (K5 skew; the Zipf exporter mix makes this > 1 on purpose) |
| enrich miss ratio | Share of stored rows whose `enrich_missing` contains each processor |
| dlq | Records appended to `flows-dlq` during the run |
| timeline | Every sample: t, phase, rows, lag, time-to-queryable, CPU of loader/kafka/connect/clickhouse |

`report.json` holds all of the above plus the per-partition counts and the raw samples.
