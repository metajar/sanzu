# Enricher cost and capacity

Date: 2026-12-08. One 16-core host shared with other work; the load average is given with every
number. Code: `38dd2ab`. How enrichers work: [../enrichers.md](../enrichers.md).

## Summary

- With `netbox_device`, `netbox_interface` and `customer` on, the stored pipeline ran at **2,441
  flows/s per Connect core**, against **2,486** with them off (medians of 3; today's figure is
  [2,450](load-test-b.md)). The 2 % gap is far inside the run-to-run spread on this host, so the load
  test shows no measurable cost and cannot price one enricher.
- Measured on CPU time alone, the three together cost about **9 µs per flow**, about 2 % of the
  ~410 µs a flow costs end to end.
- Source load does not depend on the flow rate ([cache proof](#cache-proof)).

Size Connect as before ([Sizing](load-test-b.md#sizing)); add memory for the tables
([deploy/helm/README.md](../../deploy/helm/README.md#memory)).

## Load test: off and on

`loadtest/run.sh` with the shipped configuration ([loadtest/README.md](../../loadtest/README.md)):
20,000 flows/s offered for 90 s to one Connect replica limited to 4 CPUs, so it stays behind.
`LOADTEST_ENRICHERS=1` turns the three on, with the bench fleet (240 exporters, 8,277 interfaces) in
the NetBox test double and one customer per own prefix. Interfaces are matched by name (the default).
Per core = rows/s into ClickHouse over the steady window / average Connect cores. Runs alternated.

| Run | Enrichers | Rows/s | Connect cores | Flows/s per core | µs/flow | Load before → after |
|---|---|---|---|---|---|---|
| 1 | off | 4,760 | 2.50 | 1,904 | 525 | 15 → 39 |
| 2 | on | 7,958 | 3.12 | 2,551 | 392 | 39 → 30 |
| 3 | off | 8,055 | 3.24 | 2,486 | 402 | 30 → 18 |
| 4 | on | 4,948 | 2.50 | 1,979 | 505 | 18 → 29 |
| 5 | off | 8,778 | 3.31 | 2,652 | 377 | 29 → 17 |
| 6 | on | 6,175 | 2.53 | 2,441 | 410 | 17 → 36 |

No run had a dead-lettered record or an `:unavailable` flag. About 12.5 % of flows were flagged
`netbox_device`: the bench's unknown exporters. Every other lookup hit. Connect got less than its 4
CPUs in several runs, which is the other work on the host. Run these again on an idle machine before
quoting a difference.

## CPU per enricher

Connect alone, with a pipeline of only `unarchive` and `enrich_plugins`, 2 million rows, 4 threads;
CPU time from the container's cgroup divided by rows. Rows and hit rates follow
`tests/enrichment_bench.sh` (about 85 % known exporters), the NetBox double holds the demo data.
Median of 5 interleaved repetitions, load 11-18.

| Pipeline | CPU µs/flow | Over "all off" |
|---|---|---|
| no enrichers processor | 28.3 | |
| processor present, all off (the default) | 29.8 | |
| `netbox_device` | 30.1 | +0.3 |
| `netbox_interface` | 31.4 | +1.6 |
| `customer` | 31.5 | +1.7 |
| all three | 38.7 | +8.9 (paired per repetition: 6.5 to 15.5) |

Single repetitions differ by 2-3 µs, so read the one-enricher rows as "under 2 µs". With the
default (all off) the processor's cost is not distinguishable from zero.

All three together cost more than the three alone added up. The extra cost is paid once per flow:
the flow row is a Go map, and adding a 57th key doubles its table (a rehash and about 4.9 KB of
garbage per flow). The row has 45 keys since Kafka provenance (`kafka_partition`, `kafka_offset`);
the CPU figures above were measured before, on 43. The three shipped enrichers together add 19
columns, so they cross that line either way; any 12 added columns do now (14 before). With the
columns already present, the runtime costs 0.4 / 0.9 / 0.5 µs per flow (device / interface /
customer) and 2.2 µs for all three (`go test -run '^$' -bench . -cpu 4 ./perf/` in `enrichers/`; a
second run at load 14 gave 0.4 / 1.1 / 0.6 and 1.6 µs). Again on 45-key rows, load 9: 0.3 / 0.9 /
0.6 and 1.5 µs, and the allocation per flow jumping from 2,392 to 7,288 bytes at the 12th added
column.

## Hit path against a literal map

`tests/enrichers_gate.sh` (best of 5): the SDK against a Bloblang literal map writing the same
columns, the way the built-in processors work. The gate fails above SDK = map + 3 µs.

| When | SDK | Literal map | Load |
|---|---|---|---|
| processor built | +1.14 µs/flow | +6.02 µs/flow | 10-15 |
| this report | +1.23 µs/flow | +7.29 µs/flow | 10 |

The SDK's own benchmark (`enrichers/sdk/bench_test.go`; two lookups per flow, 6 outputs, 50,000
keys) gave 1.2-1.6 µs/flow.

## Cache proof

`go test -run TestCacheProof -v ./netbox/` in `enrichers/`: one simulated hour, the same keys at
100 and at 1,000,000 flows per minute, counting requests that reach NetBox.

| Mode | Flows in the hour | Lookups | NetBox requests |
|---|---|---|---|
| listed | 6,000 | none | 49 (6 syncs after the first load) |
| listed | 60,000,000 | none | 49 |
| `mode: lookup` | 6,000 | 200 (80 for 16 known keys, 120 for 2 unknown) | 480 |
| `mode: lookup` | 60,000,000 | 200 | 480 |

Listing 100,000 interfaces from the double: 2 s, 104 requests, 252-277 heap bytes per entry
(load 10-18; a real NetBox will be much slower to answer).

## Lookup-only sources: a bug found and fixed

A lookup-only enricher on demo traffic with a healthy API, 180 s windows. Expired "not found"
answers were refetched instead of served, and the flows waiting behind the refetch were flagged.

| | Flows | `:unavailable`, by `reason` | Source requests | Load |
|---|---|---|---|---|
| before | 15,696 | `allowance` 226 (1.44 %), `budget` 0, `breaker` 0 | 6 | 13-23 |
| after | 15,072 | 0 | 8 | 16-22 |
