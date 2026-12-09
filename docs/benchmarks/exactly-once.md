# Exactly-once delivery: cost and capacity

**Unreleased. No quiet-host measurements yet.** This page holds the method and the open measurements for the exactly-once mode
([delivery.md](../delivery.md)). Its tables are filled in only from runs that passed the validity rules below. The host these
tests run on is shared and was heavily loaded (1-minute load 13-186 on 16 cores) while this was prepared, so no timing, CPU or
throughput figure taken there is quoted here.

## What will be measured

Paired, alternating runs on one stack slot, arm A = `164325c` (at-least-once, the last commit before the exactly-once work), arm B =
`am/lead-exactly-once` (exactly-once, the default). Both arms run at the same Connect CPU limit (2 replicas x 5 CPUs) and the same memory limit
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

None yet. The host-load history that stopped the earlier attempts is in
[load-test-b.md](load-test-b.md#011-against-8d7550d-paired-runs-under-shared-load-2026-12-09), which shows the same effect on the older 0.1.1 comparison: CPU per row rose with host load.

## Indicative numbers from the development team (not measurements of this page)

Taken on a loaded host (1-minute load 35-50) by the sink's author; quote only as indicative: at-least-once stored 12,000-15,000 rows/s and
exactly-once about 8,000 rows/s at a 1 GiB Connect limit; the pipeline is CPU-bound in both modes (Bloblang about 46 %, garbage
collection about 15 %, the sink 3.6 % of CPU). The quiet-window A/B is meant to quantify the difference.
