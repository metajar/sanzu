# k3s lab: throughput ceiling at a 50,000 flows/s target (task prod-perf, P3 + P4)

**Unreleased. Lab ceiling under heavy CPU steal, not a capacity figure.** 2026-12-12, 12:36-13:50 UTC, the 3-VM k3s lab
(k8s-cp-1 4 vCPU, k8s-worker-1 and k8s-worker-2 16 vCPU each, k3s v1.37.3), release `sanzu`, chart of this branch
(H11 chart + the native `sanzu_flow` pipeline), `lab-values.yaml` + `loadtest/k8s/values-bench.yaml`, Connect image
`ghcr.io/metajar/sanzu-connect:rc-3971fba` (exactly-once, native pipeline), bench enrichment data image
`bench-data-rc-3971fba`. ClickHouse 2 shards x 2 replicas, Keeper 3, Kafka 3 brokers (`flows-raw` 24 partitions, RF 3).
Raw per-cell files: [results/k8s-lab-20261212/](results/k8s-lab-20261212/) (`summary.txt`/`.json`, `steal.tsv`, `cpu.tsv`,
`samples.tsv`, `chparts.tsv`: ClickHouse INSERTs, parts, merges, fetches, Keeper operations per replica over the window).

## Verdict

**50k not reachable on this lab; the limit is hypervisor CPU, driven by ClickHouse per-part cost on 2x2.**

- With the loader running, the lab stored **8.6k rows/s** (50k offered; 37.4k/s produced). Consuming a backlog with nothing
  else running, it stored **14.1-14.6k rows/s**, the same with 2, 4 or 6 Connect replicas.
  So P3 does not demonstrate that Connect scales with replicas: every cell is INVALID (steal) and the result is flat
  because ClickHouse limits it. It only shows that Connect is not the limit here.
- ClickHouse used **15.7-24.8 cores** (all 4 replicas) for that, **1,073-2,120 CPU-us per stored row** at 8.6-14.6k rows/s (3,930 at 4.5k rows/s in the smoke: the cost is mostly per part, so per row it is highest at low rates) (Docker 1 shard x 2
  replicas: ~612 at 8k flows/s, `connect-profile.md`). Connect used **1.0-1.6 cores** (70-142 us per row).
- Every loaded cell ran with **17-47 % CPU steal** on the nodes (1 % when idle, with this workstation quiet): the k3s VMs
  together want more physical CPU than the hypervisor gives them, and ClickHouse is most of that demand. Under the
  orchestrator's rule (steal > 5 % = INVALID) no loaded cell is valid; they are reported as the ceiling **under that steal**.
- The collector is not the first limit: goflow2 (patched producer: idempotent, acks=all, `maxopenrequests=1`) took
  **50,046 flows/s of NetFlow v9/IPFIX and produced 50,131/s** into `flows-raw` with 0 drops on every counter, on 1.35 cores.

## Cells

Steal = per-node mean over the measurement window (cp-1 / worker-1 / worker-2), from `/proc/stat` via `kubectl exec`.

| cell | Connect | offered / produced | stored rows/s | Connect cores (us/row) | ClickHouse cores (us/row) | Keeper | Kafka | steal % | verdict |
|---|---|---|---|---|---|---|---|---|---|
| A smoke 5k, 120 s | 2 x 5 CPU | 5k / 4.55k | 4,491 | 1.18 (262) | 17.65 (3,930) | 0.97 | 2.81 | 21 / 37 / 40 | INVALID (steal) |
| A ceiling 50k, 60 s warm-up + 180 s | 2 x 5 CPU | 50k / 37.4k | **8,570** | 1.22 (142) | 18.17 (2,120) | 0.87 | 2.66 | 31 / 42 / 43 | INVALID (steal); lag +29k/s |
| P3, 2 replicas, backlog drain 191 s | 2 x 2 CPU | backlog | **14,617** | 1.02 (70) | 15.68 (1,073) | 1.04 | - | 17 / 25 / 27 | INVALID (steal) |
| P3, 4 replicas, backlog drain 231 s | 4 x 2 CPU | backlog | **14,109** | 1.64 (116) | 24.79 (1,757) | 0.93 | 1.82 | 36 / 45 / 47 | INVALID (steal) |
| P3, 6 replicas, backlog drain 195 s | 6 x 2 CPU | backlog | **14,509** | 1.24 (85) | 20.46 (1,410) | 1.19 | 1.26 | 32 / 35 / 35 | INVALID (steal) |
| B UDP 50k via goflow2, 180 s (Connect at 0) | 0 | 50,046 sent / 50,131 produced | - | - | 0.77 (idle) | 0.13 | 0.61 | not recorded | collector PASS, Connect FAIL by design |

Excluded (kept in the results directory, marked EXCLUDED): P3 4 and 6 replicas, first attempt (the backlog ran out:
4,759 rows/s and idle), and a repeat of 2 replicas (the backlog ran out after ~2 min of the window). P3 cells consume a
backlog the loader wrote while Connect was at 0 (the loader then reached ~50k/s produced), so they measure the most the
pipeline consumes; the loader's own CPU (3.3 cores) and Kafka writes are why the ceiling cell with the loader running
stored less (8.6k vs 14.6k).

B detail: 25 sender pods x 2,000 flows/s, 28 records per datagram, NetFlow v9 and IPFIX mixed, to the goflow2 ClusterIP
Service (ClientIP affinity: 28.0k/s and 22.0k/s on the two pods). goflow2 decoded 50,043/s (99.99 % of sent); dropped
packets 0, Kafka drops 0, decoder errors 0, kernel RcvbufErrors 0, producer buffer peak 27 flows; one "template error"
warning at start (data before its template). B ran without the steal sampler (the UDP measure has none) while ClickHouse
was idle.

## ClickHouse per-part cost

From `system.query_log`, `system.part_log`, `system.aggregated_zookeeper_log`, `system.text_log` on all 4 replicas over each
window (`chparts.tsv`), against the pods' CPU (kubectl top):

| | ceiling 50k | P3 2 | P3 4 | P3 6 |
|---|---:|---:|---:|---:|
| stored rows/s | 8,570 | 14,617 | 14,109 | 14,509 |
| initial INSERTs/s (cluster) x rows per INSERT | 2.76 x 3,117 | 2.62 x 5,851 | 2.52 x 5,679 | 2.74 x 5,661 |
| new parts/s (cluster: raw + 5 rollups) / per shard per replica | 16.6 / 4.1 | 15.6 / 3.9 | 15.1 / 3.8 | 16.1 / 4.0 |
| parts fetched by the other replica /s (wall s/s) | 16.8 (14.1) | 15.6 (5.7) | 15.4 (15.9) | 16.3 (7.5) |
| Keeper operations/s (per part created or fetched) | 8,472 (254) | 9,888 (317) | 4,325 (142) | 9,496 (293) |
| of which Get /s | 7,502 | 8,931 | 3,613 | 8,581 |
| ClickHouse CPU logged: INSERTs / merges raw / merges rollups / merges system logs / SELECTs (cores) | 1.9 / 1.3 / 1.4 / 1.4 / 0.3 | 1.4 / 1.3 / 1.7 / 1.5 / 0.2 | 3.1 / 1.7 / 1.4 / 1.4 / 1.8 | 2.1 / 1.8 / 2.2 / 1.3 / 0.3 |
| ClickHouse CPU logged in total / pods' CPU / **not attributed** (cores) | 6.3 / 18.2 / **11.9** | 6.2 / 15.7 / **9.5** | 9.4 / 24.8 / **15.4** | 7.7 / 20.5 / **12.8** |
| text_log lines/s (`logger.level` debug) | 5,916 | 5,529 | 5,618 | 5,925 |

- Every INSERT goes through the `Distributed` table to both shards; each shard writes a part to `flows_local` and to the
  five rollup tables, and the other replica of each shard fetches every one of them: ~16 parts created and ~16 fetched per
  second for ~14k rows/s, i.e. **one part per ~900 rows**.
- Two thirds of ClickHouse's CPU is not in any query, merge or fetch record: replication (fetch, interserver), the Keeper
  client, background schedule, logging. The trace on Docker (`connect-profile.md`: interserver handler, Fetch, Keeper
  send/recv, mostly syscalls) points the same way; this layout has twice the shards.
- Keeper: almost all Gets read `/clickhouse/tables/<shard>/sanzu/flows_local/replicas/<replica>/parts` (~230-240k per
  replica in 30 min, ~520/s each). The source (ClickHouse's own part checks, or the exactly-once sink's visibility checks
  through ClickHouse) is not identified yet.
- Disk: the flow data is small (`flows_local` ~9 B/row on disk). The system log tables took 1.5 GB per replica
  (`text_log` alone 685 MB at 12:45), Kafka ~130 B per record per broker (no compression, 48 h retention).

## Levers, ranked (not implemented; each is an estimate to test)

| # | lever | why / estimate | how to test |
|---|---|---|---|
| 1 | **Fewer, larger INSERTs**: a longer block period (`CONNECT_INPUT_BATCH_PERIOD` 5 s now; blocks are period-cut, `connect-profile.md`) and `CONNECT_SINK_MAX_ROWS` | The cost is per part, not per row (on Docker the 'rest' is the same at 8k and 18k rows/s). 5-10x rows per part should cut the not-attributed and merge CPU by roughly half or more, i.e. ClickHouse 1,000-2,000 -> ~400-800 us/row (estimate). Costs: later visibility, more rows held in Connect (GC at the 1 GiB limit in exactly-once: PP1 batch run), exactly-once claim timing | Docker bench at a fixed 15k/s: period 5/15/30 s, measure ClickHouse CPU/row, parts/s, Keeper ops, Connect heap; then `test-eo-faults` for the chosen value; then one lab cell |
| 2 | **Find and cut the Keeper Gets** on `flows_local/replicas/*/parts` (~250-320 per part) | ~9k Keeper requests/s and the client-side CPU for them; if they come from per-claim visibility checks, checking once per block instead of polling would remove most (estimate: 1-3 cores on this lab, plus Keeper) | `system.zookeeper_log` (full path, query_id/thread) for one window; Docker A/B with the sink's visibility polling interval |
| 3 | **System log volume**: `logger.level` debug -> information, shorter TTL / fewer of `text_log`, `trace_log`, `processors_profile_log`, `query_metric_log`, `metric_log` | System-log merges 1.3-1.5 cores (8-10 % of ClickHouse), ~5.5k log lines/s, 1.5 GB per replica in hours; estimate -1.5-3 cores and most of the disk growth | Docker A/B with a config.d override; lab values change by prod-hardening |
| 4 | **Fewer parts per INSERT**: write per shard to `flows_local` (shard-aware sink) instead of through `Distributed`, or fewer partitions per block | Each INSERT makes 2 shards x 6 tables of parts; shard-local blocks halve the parts per row at the same INSERT size | Design change in the sink (exactly-once claims are per partition and day); Docker 2x2 bench first |
| 5 | **Merge settings** (background pool, `merge_selecting_sleep_ms`, parts to merge at once) and **rollup count** (five targets per INSERT) | Rollup merges 1.4-2.2 cores; fewer or coarser rollups or lazier merges cut it; estimate -1-2 cores, product decision for the rollups | Docker A/B per setting; rollup count is a product question |
| 6 | **`async_insert`** | ClickHouse would batch small INSERTs into bigger parts by itself, but its deduplication differs from the block tokens exactly-once relies on: high correctness risk | Only after 1-4, with the full exactly-once fault matrix |

Sizing consequence (extrapolation, not measured): at this lab's 1,073-2,120 CPU-us per row (the cells at 8.6-14.6k rows/s),
50k rows/s on 2x2 would need ~54-106 cores of this hypervisor's CPU for ClickHouse alone; Connect would need ~3.5-7 cores
(70-142 us/row). The ClickHouse figure is probably an upper bound: the cost is mostly per part, and per row it fell from
3,930 (4.5k rows/s) to 1,073-2,120 as the rate and the rows per INSERT grew, so a linear scale-up overstates it.

## Method and conditions

- Kafka-direct load (A, P3): `loadtest/k8s/prepare.sh` + `run.sh` (PP4a), `measure.sh` with steal sampling and CPU per row
  (PP5). P3 cells: `helm upgrade -f lab-values.yaml -f values-bench.yaml --set connect.replicas=N` with 2 CPU / 1 GiB per
  replica, 45 s warm-up, 180 s `measure.sh --no-wait-loadgen` on the backlog.
- UDP (B): `loadtest/k8s/udp/` (PP4b), 25 pods x 2,000 flows/s.
- `lab-values.yaml` was changed by another task at 12:45 (a data volume ConfigMap that collided with the bench image
  volume; upgrade rev 21 failed, live unchanged) and restored byte-for-byte to its rev-19 content at 12:56; all cells ran
  on that content.
- Disk: a watchdog checked every Kafka and ClickHouse volume every 20 s (stop below 20 % free). No cell went below 20 %;
  during the final backlog drain (13:47, after the last cell) worker-1's root disk (Kafka broker 1 and two ClickHouse
  replicas) reached 17-18 % free ([disk-watchdog.log](results/k8s-lab-20261212/disk-watchdog.log)): Kafka holds the
  bench records for 48 h.
- Handback 13:50: release on `lab-values.yaml` alone (chart of prod-hardening's de90e5d, values parse equal to the file,
  manifest equal to rev 19 except one alert description), Connect `rc-5f04c01` 2/2, all pods Ready, no loader or sender
  Jobs, lag drained, Grafana NodePort 32304, the lab generators running.
