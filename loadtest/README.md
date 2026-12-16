# Load test B (PRD T5): Kafka -> Connect -> ClickHouse

Injects goflow2 records straight into Kafka `flows-raw` at a fixed rate, so the
numbers measure Connect and ClickHouse (plus Kafka) without the UDP collector.
Two generator modes (`LOADTEST_CARDINALITY`, see "Realistic cardinality (zipf
mode)" below): `pool` (default) replays a 20,000-record pool; `zipf` draws
addresses, ports and AS pairs per flow with configurable distinct counts and
skew, for storage/rollup numbers that mean something.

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

## Realistic cardinality (zipf mode)

`LOADTEST_CARDINALITY=zipf` (or `--cardinality zipf`) switches the loader from
replaying a 20,000-record pool — at most 20,000 distinct addresses, ports and AS
values, so storage and rollup numbers from it mean little (docs/research/druid
§11 item 7) — to drawing src/dst addresses, ports and AS pairs **per flow** from
Zipf-like rank laws with configurable distinct counts and skew:

```sh
make bench-loadtest LOADTEST_CARDINALITY=zipf                       # defaults below, 50000/s
make bench-loadtest LOADTEST_CARDINALITY=zipf LOADTEST_RATE=5000 LOADTEST_DURATION=180
# e.g. 1M src addresses, stronger address skew, 100k AS pairs:
LOADTEST_CARDINALITY=zipf LOADTEST_SRC_ADDRS=1000000 LOADTEST_SRC_ADDR_SKEW=1.3 \
  LOADTEST_AS_PAIRS=100000 make bench-loadtest
```

Pool mode (the default) is byte-identical to what it was before zipf mode existed:
`tests/loadtest_gen.py` pins the sha256 of its `gen_data.py --rate 50000 --duration
600` output (`loadtest/data/loader.yaml`, `fleet.json`).

**Rank law (one definition, in Python and in the loader's Bloblang).** With u
uniform in [0,1), population N, skew s:

    s != 1:  r = floor((1 + u*((N+1)**(1-s) - 1))**(1/(1-s)))
    s == 1:  r = floor((N+1)**u)                  (s = 0 is uniform)

Its exact pmf is P(r=k) = F(k+1) - F(k), F(x) = (x**(1-s) - 1)/((N+1)**(1-s) - 1)
(F(x) = ln x / ln(N+1) for s = 1): a discretised bounded Pareto, ~= C*k**-s.
"Zipf-like" rather than Zipf: the law is bounded (no rank exceeds N) and the pmf
is exact, so expected distinct counts are computable in closed form (below).
`tests/loadtest_gen.py` verifies the sampler against this pmf (chi-square,
p > 0.001) and that the Bloblang draw equals the Python reference, record for
record, by running the generated mapping in the pinned Connect image.

**Parameters** (CLI flag on `gen_data.py` / `LOADTEST_*` env; all recorded in
`fleet.json` under `zipf.params`):

| Flag | Env | Default | Meaning |
|---|---|---|---|
| `--src-addrs`, `--dst-addrs` | `LOADTEST_SRC_ADDRS`, `LOADTEST_DST_ADDRS` | 100000 | distinct src/dst addresses (split by family: round(0.7N) IPv4, rest IPv6) |
| `--src-addr-skew`, `--dst-addr-skew` | `LOADTEST_SRC_ADDR_SKEW`, `LOADTEST_DST_ADDR_SKEW` | 1.0 | address skew s (0 = uniform) |
| `--src-ports`, `--dst-ports` | `LOADTEST_SRC_PORTS`, `LOADTEST_DST_PORTS` | 20000, 500 | distinct src/dst ports |
| `--port-skew` | `LOADTEST_PORT_SKEW` | 1.0 | port skew (both directions) |
| `--as-pairs` | `LOADTEST_AS_PAIRS` | 20000 | distinct (src_as, dst_as) pairs |
| `--as-skew` | `LOADTEST_AS_SKEW` | 1.0 | AS pair skew |
| `--seed` | - | 42 | seed of everything below |

**How populations are built.** The flow's family stays the template's (70 % IPv4 /
30 % IPv6); each address field has its population N split by family
(round(0.7N) v4, rest v6), and the rank is drawn *within* the family. The class
(own / public / private) is decided per rank by a deterministic hash of
(seed, field, family, rank) with the marginal shares of the pool-mode mix: src
own 0.50 / pub 0.45 / priv 0.05, dst own 0.50 / pub 0.50. Unlike pool mode, src
and dst classes are now **independent**: own -> own is ~25 % of flows (was 5 %).
The address is a bijection of the rank into that class's space, so distinct
ranks never collide:

- own v4: `10.(j>>16).<bijection of the low 16 bits>` — inside the 20 `10.n/16`
  own prefixes (the two `100.64.m/24` are below the population cap and unused);
- pub v4: a public /8 chosen by the hash, plus a 24-bit host bijection;
- priv v4: `172.(16 + j>>16).<16-bit bijection>` inside `172.16/12` (matched by no
  own prefix; a deliberate prefix miss, as in pool mode);
- own v6: `fd10:(j%8):1::` + a 40-bit host bijection (inside `fd10:n:1::/48`);
- pub v6: `2a00:1450::` + a 40-bit host bijection; priv v6: `fd99::` + 40 bits.

Gen errors out if a space is smaller than its population: per-family IPv4 counts
cannot exceed 2^20 (the private `172.16/12` space, so `--src-addrs` caps at
~1.49M), IPv6 at 2^30, `--src-ports` at 64512, `--dst-ports` at 64518,
`--as-pairs` at 94967295. src_port rank j maps to `1024 + bijection(j)` within
1024-65535. dst_port ranks 1..8 map to 443, 80, 53, 8080, 22, 123, 3306, 25;
rank 9+ maps bijectively into the other ports of 1024-65535 (the two common
ports in that range, 3306 and 8080, are skipped so rank -> port stays injective).
AS pairs: src_as = 4200000000 + (rank * m1) mod 94967295, dst_as with a second
coprime m2 — both in the 32-bit private range, both non-zero (the GeoIP
processor keeps a non-zero AS, N7, so the stored src_as/dst_as are exactly these),
and pairs, src_as values and dst_as values are all distinct.

**Record assembly.** The generated `loader.yaml` keeps a template pool (today's
other fields and mix: exporter, ifindex, family, bytes, packets, proto, flags,
times) WITHOUT the drawn fields; per flow the pipeline draws the ranks, maps
them to values and appends the drawn fields at FIXED widths — addresses 4/16
bytes by family, ports as 3-byte and AS as 5-byte padded (non-minimal) varints —
so each template's length prefix already counts the 34 (v4) / 58 (v6) appended
bytes and stays valid when the current-time varint is spliced in:
`record = a + varint(now ns) + b + <drawn fields>`. That a non-minimal varint and
appended fields decode correctly through the real Connect pipeline (protobuf
to_json of `sanzu.FlowEnvelope`) is proven by `tests/loadtest_gen.py`.

**Determinism.** Populations are fully determined by `--seed` (rank -> value,
never by draw order): the same seed always builds the same address/port/AS
populations and the same generated files; a different seed changes them. The
live uniforms are drawn in the **single-threaded** `generate` input by five
seeded `random_int` nodes (seeds `--seed+1..+5`, one per field, each advancing
per flow), then passed to the pipeline, so two pipeline threads can never repeat
the same random sequence (a fixed-seed `random_int` in a per-thread processor
would). The family-specific rank transform runs in the pipeline, where the
family of the picked template is known; it is a pure function of the uniform,
so it is deterministic whichever thread runs it. Only the template pick stays
time-seeded, as in pool mode (it cannot repeat a *sequence*, just a template).
Because the picked template's family (v4 or v6) decides which rank law and
population a uniform goes through, the per-run sequence of addresses is not
reproducible; the populations, the expected distinct counts and the port and AS
sequences are.

**Expected distinct counts.** Since rank -> value is injective, the expected
distinct count is the expected number of distinct ranks:

    E[distinct] = sum_k 1 - (1 - p_k)**M

with p_k the pmf above, M the flow count, and the per-family pmf weighted by the
template pool's family share for addresses. `gen_data.py` computes it per hour
(M = rate x 3600) and per run (M = rate x min(duration, 3600)) into `fleet.json`
(`zipf.e_distinct`) and prints it. After a zipf run, `loadtest/cardinality_check.py`
queries ClickHouse `uniqExact` of src_addr, dst_addr, src_port, dst_port and
(src_as, dst_as) over the run's rows and compares each with E[distinct] for the
STORED row count; ±3 % passes. `report.py` runs it for zipf runs, prints the
cardinality line (measured vs expected) and fails the run if any field is off.

**Loader rate in zipf mode.** The per-flow rank/value math costs more than a
pool replay. Measured on one host with output `drop` and no Kafka (the pool-mode
numbers above for comparison): ~19-20k flows/s on 1 loader CPU, ~32k on 2, ~65k
on 3, ~86k on 4 (pool mode: ~125k / ~190k). At the default 50,000 flows/s a zipf
run needs `LOADTEST_LOADER_CPUS=3` or more; the report's `produced` vs target
shows it when it does not keep up. 1 CPU sustains the ~20k flows/s the
generate-side drawing design needs (uniforms drawn single-threaded, ranks mapped
in the pipeline threads).

**How waves B and C use it.** Run with the distinct counts and skews under study
(e.g. an hour at 5k-50k flows/s), read `uniqExact` per hour and per run from
`flows`, and let storage and rollup-ratio numbers reflect the configured
cardinality: `loadtest/cardinality_check.py` proves the generator delivered the
configured populations (±3 %), so bytes-per-row, rollup ratio and sketch-error
measurements are attributable to the cardinality, not to a 20k-record pool.

## Knobs (make variables or environment)

| Variable | Default | Effect |
|---|---|---|
| `LOADTEST_CARDINALITY` | pool | `zipf`: per-flow Zipf-like draws of addresses/ports/AS pairs ("Realistic cardinality" above) |
| `LOADTEST_RATE` | 50000 | Target flows/s produced |
| `LOADTEST_DURATION` | 600 | Seconds of production |
| `LOADTEST_SRC_ADDRS`, `LOADTEST_DST_ADDRS`, `LOADTEST_SRC_ADDR_SKEW`, `LOADTEST_DST_ADDR_SKEW`, `LOADTEST_SRC_PORTS`, `LOADTEST_DST_PORTS`, `LOADTEST_PORT_SKEW`, `LOADTEST_AS_PAIRS`, `LOADTEST_AS_SKEW` | 100000, 100000, 1.0, 1.0, 20000, 500, 1.0, 20000, 1.0 | zipf mode: distinct counts and skews ("Realistic cardinality" above) |
| `LOADTEST_CONNECT_REPLICAS` | 1 | Connect containers, one consumer group (`sanzu-connect`) |
| `LOADTEST_CONNECT_CPUS` | 4 | CPU limit per Connect container |
| `LOADTEST_CONNECT_MEM` | 3G | Memory limit per Connect container (1G made Go GC thrash at 50k flows/s) |
| `LOADTEST_CH_CPUS` | 3 | CPU limit of clickhouse-01 and clickhouse-02 each |
| `LOADTEST_KAFKA_CPUS` | 2 | CPU limit of the Kafka broker |
| `LOADTEST_LOADER_CPUS` | 1 | CPU limit of the loader; also its pipeline threads (`LOADTEST_LOADER_THREADS` overrides) |
| `LOADTEST_POOL` | 20000 | Pre-encoded records the loader picks from (more = more variety, slower start-up) |
| `CONNECT_THREADS`, `CONNECT_BATCH_COUNT`, `CONNECT_MAX_IN_FLIGHT`, `CONNECT_CHECKPOINT_LIMIT`, `CONNECT_INPUT_BATCH_COUNT`, `CONNECT_INPUT_BATCH_PERIOD` | empty (pipeline default) | Passed through to Connect (`connect/pipeline.yaml`) |
| `LOADTEST_ENRICHERS` | 0 | 1 turns on netbox_device, netbox_interface and customer, with the bench fleet in a NetBox test double (`enrichers.override.yaml`; [results](../docs/benchmarks/enrichers.md)) |
| `LOADTEST_FSYNC` | 0 | Durability of INSERTs on `flows_local` and its five view targets, set on every replica after the start and read back (`fsync.py`): 1 = `fsync_after_insert` + `fsync_part_directory`; 2 = also `min_compressed_bytes_to_fsync_after_fetch=1`; 3 = the two of 1 on `flows_local` only; 4 = the three of 2 on `flows_local` only. The report has the values, the sink's INSERT latency and the syncs per INSERT and per part |
| `LOADTEST_KEEP` | 0 | 1 leaves the stack running after the report |
| `LOADTEST_SAMPLE_S`, `LOADTEST_DRAIN_MAX_S` | 10, 300 | Sample period; max wait for lag 0 after the loader stops |
| `LOADTEST_WARMUP_S` | 20 % of the run, at least 10 | Seconds after the first record that are left out of the measured window |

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
| consumer lag | Start, end and growth (lines `window`): committed and log end offsets from Kafka itself at two points, after the warm-up and before the loader stops; beside it the growth of produced minus stored rows, which is finer because commits move in jumps. Max, mean and the timeline: `kafka_consumergroup_lag` from Prometheus (15 s scrape) |
| what was the limit | Lines `window`: per container the cores used of its limit, the share of throttled periods and of time waiting for the disk (cgroup v2), and how busy the disk was |
| Keeper | Lines `keeper`: reads and writes per second and per INSERT, memory, raw parts listed (`loadtest/keeper.py`) |
| time-to-queryable | `now - max(time_received)` of stored rows each sample while producing (p50/p99/max). `time_received` has 1 s resolution, so values under ~1 s mean "current" |
| drain | Seconds from the loader stop until the last row was queryable (sample resolution: 5 s) |
| cpu cores | `docker stats` CPU % / 100 summed per tier (loader, kafka = broker, connect, clickhouse = servers + keeper, other), avg and max over the steady samples |
| partitions | Records per `flows-raw` partition in the run: non-empty count, min/max/mean and max/mean (K5 skew; the Zipf exporter mix makes this > 1 on purpose) |
| enrich miss ratio | Share of stored rows whose `enrich_missing` contains each processor |
| cardinality | zipf runs only: `uniqExact` of src/dst addresses, ports and AS pairs vs their `E[distinct]` for the stored row count (±3 %; `loadtest/cardinality_check.py`) |
| dlq | Records appended to `flows-dlq` during the run |
| timeline | Every sample: t, phase, rows, lag, time-to-queryable, CPU of loader/kafka/connect/clickhouse |

`report.json` holds all of the above plus the per-partition counts and the raw samples.
