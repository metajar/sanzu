# Chaos on Kubernetes (k3s lab): exactly-once under a node drain, a Kafka broker loss and a Keeper loss

This page has two parts: how to run the chaos script (repeatable, the same on any Sanzu cluster) and the
results of its runs on the k3s lab. The results part is at the end.

## Running it

```
tests/k8s/chaos.sh drain              # one experiment
tests/k8s/chaos.sh drain kafka-broker keeper    # several, in this order
tests/k8s/chaos.sh all                # drain, kafka-broker, keeper
tests/k8s/chaos.sh audit              # no fault: quiesce, count, audit (what every experiment ends with; ~4 min)
tests/k8s/chaos.sh --help             # all options
```

Exit status: `0` every check of every experiment passed, `1` a check failed, `2` the run itself failed (cluster
unreachable, a timeout; the drained node is uncordoned and the generators are resumed in every case).

What it needs: `kubectl` pointing at the cluster (`--context` or the current one), `docker` on the host that runs
the traffic generators (they are paused with `docker pause` so the counts are taken on a still pipeline;
`--gen` names the containers, default `sanzu-k3s-gen-1,sanzu-k3s-gen-2`), python 3 (standard library only),
and, for the alert record, kube-prometheus-stack's Prometheus in namespace `monitoring` (reached through the
API server's service proxy, so no port-forward and no credentials). ClickHouse is queried with
`clickhouse-client` inside the pods; `clickhouse/audit/provenance.py` runs through a temporary port-forward with
the generated admin password read from the release's Secret. It never touches the Helm release and never deletes a PVC.

Results land in `docs/benchmarks/results/k8s-chaos-<UTC time>-<experiment>.txt` (the whole report),
`.json` (every number of the start and end counts), and per-pod Connect and goflow2 logs
(`k8s-chaos-<time>-<experiment>-connect-<pod>.log`, `...-goflow2-<pod>.log`, streamed with `kubectl logs -f`, so a pod
that was evicted keeps its log).

Options worth knowing: `--warm` / `--post` traffic seconds before the fault and after recovery (90 / 120),
`--stable` seconds Kafka's offsets must stand still to count as drained (45), `--node` / `--broker` / `--keeper`
to choose the victim (defaults: the worker running the most Sanzu pods; the leader of the busiest `flows-raw`
partition; the Keeper leader), `--drain-timeout` / `--drain-hold` (300 / 240), `--goflow-slack` (0),
`--tolerate-waits` (0), `--results DIR`. The Kubernetes selectors and names have the Sanzu chart's defaults
as defaults (`--connect-selector`, `--ch-selector`, `--kafka-exporter-selector`, ...).

## What one experiment does

1. **Preflight**: every node Ready and schedulable, every Sanzu pod Ready, the ClickHouse grid complete, no replica read-only.
2. **Start counts** on a still pipeline: generators paused until Kafka's end offsets have not moved for `--stable`
   seconds, the consumer group's lag is 0 and every replica has an empty replication queue. Then, per partition of
   `flows-raw`, Kafka's end offset (from the Strimzi kafka-exporter pod, read live, not from Prometheus) and the
   committed offset; per ClickHouse replica the raw row count and the sums of `flow_count` of `flows_1m/5m/1h`;
   per goflow2 pod the `goflow2_flow_process_nf_flowset_total` counter (the "sent" figure of k8s-lab-done.md).
3. **Fault** after `--warm` seconds of traffic, then **recovery wait** (every pod Ready, no read-only replica),
   then `--post` more seconds of traffic. While it runs a sampler reads every goflow2 pod once a second (a pod that is
   replaced keeps its last value; a replacement pod starts at 0), the pod list every 3 s (every transition is recorded)
   and Prometheus' alerts every 10 s; every Connect pod's log is streamed to a file.
4. **Drain**: generators paused again; wait until Kafka's offsets stand still, lag is 0 and replicas converged.
5. **Audit** (exact; if a check fails the audit repeats every 20 s for up to `--audit-retry` seconds so a slow
   convergence is told from a loss; the report says how many attempts it took):

| check | what must hold |
|---|---|
| goflow2 sent = Kafka offsets | sum over goflow2 pods of (counter at the end - counter at the start) equals the growth of `flows-raw`'s end offsets, over all partitions. A goflow2 pod that went away leaves a lower bound (its last scrape); `--goflow-slack` bounds the difference then. |
| raw rows = Kafka offsets | per partition, over both shards (`sanzu.flows`, Distributed): rows = distinct `kafka_offset` = end offset - start offset, the offsets are exactly start..end-1 (0 missing, 0 duplicate, contiguous) |
| replicas and shards | the two replicas of a shard hold the same number of rows, none twice, and the shards add up to the Kafka count |
| rollups = raw | per shard and replica: the growth of `sum(flow_count)` of `flows_1m`, `flows_5m` and `flows_1h` (the `_local` tables) equals the growth of the raw rows; the absolute difference is printed too |
| `provenance.py` | `clickhouse/audit/provenance.py` over the experiment's window with the group's committed offsets: 0 duplicate rows, 0 missing, 0 unexplained, 0 reused offsets |
| DLQ | `flows-dlq` did not grow |
| waiting claims | no `claim is waiting` line in any Connect log of the experiment (`--tolerate-waits`), and `sanzu_sink_partition_blocked_seconds` is 0 at the end |
| Connect restarts | no Connect container restarted in place; the report lists every Connect pod incarnation with the last termination (reason, exit code, message: the H3 diagnostics) and every pod that was replaced |
| replication | no replica read-only, every replication queue empty |
| alerts | every alert seen pending or firing (with first/last time and labels) is listed; an integrity alert (provenance duplicates, rollup mismatch, sink unverified/foreign offsets/config error, DLQ, Connect restart loop, rejected inserts, offline/under-min-ISR partitions) firing fails the run. Lab alerts (Watchdog, `SanzuPrometheusHistoryTooShort`, `SanzuExporterUnknownSamplingRate`) are left out. |

The generators are resumed at the end of every experiment, always.

## The faults

- **drain**: `kubectl drain <node> --ignore-daemonsets --delete-emptydir-data --timeout=300s` on the worker
  running the most Sanzu pods. The script records the PDBs, what moved and how long, holds the node cordoned for
  `--drain-hold` seconds (stopping `kubectl drain` if a PDB or a pinned pod blocks it), then `kubectl uncordon`.
- **kafka-broker**: `kubectl delete pod` (default grace period) on the broker leading the busiest `flows-raw` partition.
- **keeper**: `kubectl delete pod` on the ClickHouse Keeper that is leader (`echo srvr | nc localhost 2181`).

The lab traffic generators (`nflow-generator`, started with `docker run --rm`) are **a lab convenience, not part of Sanzu**: if one
has exited the script starts it again (`--gen-run`, `--gen-target`) and says so in the report. See "Generators that vanished" below.

## Results on the 0.2.0 release candidate (k3s lab, 2026-12-12, UTC)

Same lab, after upgrading release `sanzu` to chart 0.2.0 with `ghcr.io/metajar/sanzu-connect:rc-704beae` and
`ghcr.io/metajar/sanzu-goflow2:rc-704beae` by docs/upgrade-0.2.0.md (exactly-once, native pipeline, Connect 2, goflow2 2,
ClickHouse 2 shards x 2 replicas). `tests/k8s/chaos.sh drain kafka-broker`, exit 0, every check PASS in both runs ([console log](results/k8s-chaos-20261212T170530Z-console.log), with the exit code its wrapper printed).

| run (results file `k8s-chaos-<id>`) | fault | all pods Ready after | Kafka records | raw rows per replica x shards | goflow2 vs Kafka |
|---|---|---|---|---|---|
| `20261212T170530Z-drain` | drain `k8s-worker-1` (7 Sanzu pods), stopped after the 240 s hold (the single ClickHouse PDB, maxUnavailable 1, let `chi-sanzu-sanzu-1-1-0` go first; it stayed Pending on its node-pinned `local-path` volume, so `0-0-0` could not be evicted until it was back), uncordon | 288 s | 22,976 | 11,488 x 2 | Kafka 32 above goflow2's last scrapes (unscraped final 3 s of the evicted pod); that pod logged `flows_not_delivered=0 flows_dropped_since_start=0` |
| `20261212T171552Z-kafka-broker` | delete `sanzu-kafka-dual-1` (leader of the busiest partition) | 37 s | 12,192 | 6,096 x 2 | 12,192 = 12,192 |

Both runs: `provenance.py` 0 duplicates / 0 missing / 0 unexplained, rollups `flows_1m/5m/1h` = raw per shard and replica, DLQ +0,
0 `claim is waiting`, `sanzu_sink_partition_blocked_seconds` 0, no Connect restart, no integrity alert; `goflow2_kafka_dropped_flows_total`
0 on every goflow2 pod over the runs and no `goflow2_flow_dropped_packets_total` series (Prometheus, re-read on 2026-12-13:
[query](results/k8s-metallb-20261212T1742Z/requery-20261213.txt)). The lab's nflow generators exited when the drain evicted the
goflow2 pod (ICMP refused) and were started again during the fault. After the drain no goflow2 pod ran on `k8s-worker-1`, where the
generators send: ServiceLB then forwarded with SNAT and `SanzuExporterClusterAddress` fired (as designed; see
k8s-collector-placement.md) until a goflow2 pod was placed there again after the runs.

## Results (k3s lab, 2026-12-11, UTC)

Cluster: k3s v1.37.3, 1 control plane + 2 workers; release `sanzu` (chart 0.1.1), Connect image
`ghcr.io/metajar/sanzu-connect:rc-5f04c01` (H1 + H3), exactly-once, Connect 2, ClickHouse 2 shards x 2 replicas, Keeper 3, Kafka 3 (`flows-raw`
24 partitions, replication 3, `min.insync.replicas` 2), kube-prometheus-stack. Two nflow generators, about 45 flows/s together (10,240 flows in the
238 s of the first broker run). The generators' single exporter hashes to one partition (10), so one Connect pod and one goflow2 pod carry all
the traffic (the other goflow2 pod counted 0). The k8s-lab-done.md counting is kept: goflow2 sent = Kafka offsets = raw = rollups, per shard and replica.

**Short answer.** Kafka -> ClickHouse was exact in every run: 0 missing, 0 duplicates, every partition's offsets contiguous, replicas of a shard
equal, `flows_1m/5m/1h` = raw on all four replicas, `provenance.py` 0/0, no waiting claim, no Connect restart, DLQ unchanged, no integrity alert.
The one thing that was not exact is **before Kafka**: goflow2 lost flows while its Kafka broker went away (below).

**What these runs do not show for the sink** (2026-12-15; from the evidence audit of the kept pod logs). The script checks counts and has no evidence of an INSERT meeting a fault. "Exact in every run" holds for the counts. The `keeper` run is weak for the sink: Connect's logs hold one line each and no error, so no INSERT is shown to have met the Keeper loss, and it does not show that the sink survived one in the middle of an INSERT. The `drain` runs show a rolling loss of pods (a Connect pod got SIGTERM and was replaced), but not a rebalance during INSERTs: no count of replayed or uncommitted records was kept.

| run (results file `k8s-chaos-<id>`) | fault | all pods Ready after | Kafka records | raw rows per replica x shards | goflow2 vs Kafka |
|---|---|---|---|---|---|
| `20261211T193228Z-kafka-broker` | delete `sanzu-kafka-dual-0` (leader of partition 10, graceful) | 28 s | 10,216 (374,472 -> 384,688) | 5,108 x 2 = 10,216 | goflow2 10,240: **24 flows lost before Kafka** |
| `20261211T194024Z-keeper` | delete the Keeper leader `chk-sanzu-keeper-keeper-0-1-0` | 10 s | 10,968 (384,816 -> 395,784) | 5,484 x 2 | 10,968 = 10,968 |
| `20261211T194608Z-drain` | drain `k8s-worker-2` (8 Sanzu pods), held 240 s | 344 s (see note) | 23,240 (396,392 -> 419,632) | 11,620 x 2 | goflow2 23,312: **72 flows lost before Kafka** |
| `20261211T195600Z-kafka-broker` (re-run, final script) | same as the first | 41 s | 12,016 (420,640 -> 432,656) | 6,008 x 2 | 12,016 = 12,016 |
| `20261211T201714Z-drain` (final recovery check) | drain `k8s-worker-2` again (8 pods, held 240 s) | 353 s | 5,864 (451,576 -> 457,440) | 2,932 x 2 | Kafka 32 above goflow2: unscraped final seconds of an evicted goflow2 pod (below) |

Every run: `provenance.py` `duplicate_rows=0 missing=0 unexplained=0 reused_offsets=0 conflicting_pairs=0`; per replica rollup growth = raw growth for each of
`flows_1m`, `flows_5m`, `flows_1h`, and the absolute difference raw - rollup was 0 on all four replicas at the end; 0 `claim is waiting`;
`sanzu_sink_partition_blocked_seconds` 0; `restarted containers: none`; `flows-dlq` end offsets +0. Full numbers: the `.json`/`.txt` files.

### Collector loss: goflow2 counts flows it could not produce (important)

goflow2 v2.2.7 leaves its producer at sarama's defaults: 3 retries 100 ms apart (about 0.3 s), 3 leader lookups 250 ms apart, and a failed leader lookup drops the message at once (source citations in goflow2/README.md, unit H9). While a Kafka broker that leads the busy partition goes away, the producer gives up and the batch is dropped, although goflow2's
own counter (`goflow2_flow_process_nf_flowset_total`) already counted it. Sanzu cannot see these flows (they never reach Kafka); Kafka -> ClickHouse stayed exact.

- **Graceful broker delete, run 1** (`...193228Z-kafka-broker`): `sanzu-kafka-dual-0` deleted 19:34:54. The only goflow2 error, pod `sanzu-goflow2-685884c4b7-hxb85`, 19:35:03.924Z:
  `level=ERROR msg="transport error" error="kafka transport kafka: Failed to produce message to topic flows-raw: dial tcp 10.42.2.47:9093: connect: connection refused"`.
  goflow2 counted 10,240 flows, Kafka got 10,216: **24 flows lost** (about 0.5 s of traffic at about 45 flows/s). That pod carried all the traffic (the other counted 0), so the loss is its.
- **Drain of worker-2, run 1** (`...194608Z-drain`): `sanzu-kafka-dual-0` evicted by the drain at 19:49:03. One error, same pod `hxb85`, 19:49:05.287Z:
  `... Failed to produce message to topic flows-raw: dial tcp 10.42.2.47:9093: i/o timeout`. goflow2 counted 23,312, Kafka 23,240: **72 flows lost** (about 1.6 s).
- **Re-run of the broker delete** (`...195600Z-kafka-broker`): the same fault, **0 lost** (12,016 = 12,016), no produce error. So the loss is intermittent: it depends on whether a produce is in flight while the leader goes away.
- Alerts: `SanzuCollectorKafkaShortfall` went **pending** (20 s in run 1, 19:35:24-19:35:44; the whole drain window in the drain run) and **never fired** in any run. The loss is
  under what that alert's `for:` (15 min) is built to catch; the only trace is the goflow2 log line and the counter gap, which `chaos.sh` reports as `COLLECTOR LOSS`.
  Production note: a Kafka broker restart (rolling upgrade, node drain) can drop the flows being produced at that second. The script's rule: goflow2 above Kafka passes only when produce errors were logged, and the check is named "COLLECTOR LOSS (before Kafka)" in the report.

Because the broker experiment's first run was judged by the first version of the script (which failed any difference), its `.txt` ends `SUMMARY: kafka-broker=FAIL` on that one line; every other check passed.
The re-run and the drain runs were judged by the final rule.

### Run notes

- **Drain** (`...194608Z-drain`, worker-2: `chi-sanzu-sanzu-1-0-0`, `chk-...-0-0-0`, Connect, goflow2, Grafana, `sanzu-kafka-dual-0`, entity operator, kafka-exporter). The very first attempt (19:31:22) was **refused by `kubectl drain`** because of the bare pod `s3/awscli`
  (no controller, left from the backup unit): `cannot delete Pods that declare no controller (use --force to override): s3/awscli`; nothing was evicted, the node was uncordoned, the run aborted. The pod was removed by the lead and the script
  now checks for pods without a controller before it cordons (`--force-drain` exists, off by default). The accepted run: `kubectl drain` evicted 16 pods (10 in namespace `sanzu`, two of them the pods of finished Jobs; 4 of monitoring, the Strimzi operator, SeaweedFS) and returned rc 0 after 38 s. The pods with a local-path volume (`chi-sanzu-sanzu-1-0-0`, `chk-sanzu-keeper-keeper-0-0-0`, `sanzu-kafka-dual-0`)
  stayed Pending while the node was cordoned: their PVs are pinned to it (`kubectl get pv`), so they come back only after the **uncordon at 19:52:31** (240 s of cordon). Connect, goflow2, Grafana, the kafka-exporter and the entity operator were rescheduled in seconds (Connect on `k8s-cp-1`).
  During the cordon the cluster ran with ClickHouse shard 1 on one replica, Keeper 2 of 3, Kafka 2 of 3 brokers (`min.insync.replicas` 2): ingestion continued, Connect restarted nothing in place (the evicted Connect pod was replaced by a new pod; its log ends with the H3 line `sanzu_exit: reason="stopped by terminated" code=0` at 19:49:06, a clean SIGTERM stop, and no other `sanzu_exit` line: no Sanzu-caused exit anywhere in the runs. The same line appears for every evicted Connect pod of the other drain runs), and `SanzuKafkaUnderReplicated`/`SanzuKafkaConsumerFallingBehind` were **pending** only.
  Time to full health: the first run's script printed "256 s" because it did not yet wait for pods that had not been recreated; the pod events show `sanzu-kafka-dual-0` Ready at 19:54:14, **344 s** after the drain began (102 s after the uncordon: Strimzi recreates the pod, it replays its log). The script now waits for every StatefulSet/Strimzi pod by name; the last drain run measured 353 s.
- **Drain blocked by a PDB** (aborted run, `k8s-chaos-20261211T200431Z-drain-aborted.txt`, node `k8s-worker-1` with `chi-sanzu-sanzu-0-0-0`, `chi-sanzu-sanzu-1-1-0`, Keeper 0-1, Kafka 1, Connect, goflow2): `kubectl drain` evicted `chi-sanzu-sanzu-0-0-0` and then
  retried `chi-sanzu-sanzu-1-1-0` every 5 s with `Cannot evict pod as it would violate the pod's disruption budget` (the CHI PDB `maxUnavailable: 1` is held by the first, pinned-Pending pod) until the script's hold ended and uncordoned at 20:11:31. So a drain of a worker that holds
  two ClickHouse pods **cannot finish** on this storage class; it needs `local-path` volumes that follow the pod (network storage), or the pods moved one node at a time. The run then failed when the generators had vanished (below); recovery 345 s.
- **Keeper**: leader deleted, all pods Ready after 10 s; `SanzuClickHouseReplicaReadonly` **pending** 19:43:01-19:43:21 (replicas read-only while Keeper re-elected) and never fired; inserts resumed with no error.
- **Final drain run** (`...201714Z-drain`, worker-2): drain rc 0 in 32 s, 240 s cordon, all Ready 353 s after the start. The generators vanished during it (below) so it carried only 5,864 flows. goflow2 vs Kafka: Kafka 32 above goflow2. goflow2 pod `qhr9m` was evicted at 20:19:48 and gone at 20:20:23; its metrics endpoint could not be scraped from the eviction (last good scrape 20:19:48.163), while it still handled
  the 32 flows now in Kafka. This is not a loss: the Kafka side is the larger one and raw = Kafka exactly (5,864 = 5,864, `provenance.py` 0/0). The script at that time failed the line; the final script reports it as "within the unscraped window of a pod that went away" (bound = `--goflow-max-rate` 100 flows/s x the unscraped seconds). Every other check passed.

### Generators that vanished (lab artifact, with a production note)

Both `sanzu-k3s-gen-N` containers were gone (not stopped: `--rm` removes a container that exits) after the drains that left no goflow2 pod on `k8s-worker-1` (the node whose IP, 192.168.1.115, they send to): the worker-1 drain (generators missing when the run ended, about 20:15) and the last worker-2 drain. In the first worker-2 drain a goflow2 pod stayed on worker-1 and they survived.
Tested: `nflow-generator -t 127.0.0.1 -p 59999` (closed port) **exits 2 s after start** with `level=fatal msg="Error connecting to the target collector: write udp ...: write: connection refused"`. So a refused UDP write (ICMP port unreachable) kills the generator. The Service `sanzu-goflow2` is `LoadBalancer` with `externalTrafficPolicy: Local`, so a node without a goflow2 endpoint does not forward and can answer with that ICMP.
What is **not** shown: which hop sent the refusal and when (no packet capture; the generators ran for 4 minutes with no goflow2 pod on worker-1 before the drain, delivered through the ServiceLB pod, which made the exporter appear as `10.42.1.6` instead of `192.168.1.219` in ClickHouse for that period).
Consequences: (1) lab: the script restarts a missing generator (`docker run -d --rm`, same image digest as the lab notes) and says so; the generators were running again at the end of every run. (2) **Production**: an exporter that sends NetFlow/sFlow to a *node IP* loses every flow while that node has no goflow2 endpoint
(a real router does not exit, it keeps sending into the void, with no alert on the router side). Send exporters to an address that only routes to nodes that have a goflow2 endpoint (a LoadBalancer address announced by MetalLB/ServiceLB for the Service, not a fixed node IP), or keep a goflow2 pod pinned to each node an exporter targets. `SanzuExporterSilent` was pending in the last run (the lab exporter went quiet), which is the
alert that would show it after its `for:`.

### Alerts seen

Never **firing** in any run: no Sanzu alert. Pending only: `SanzuCollectorKafkaShortfall`, `SanzuKafkaConsumerFallingBehind`, `SanzuKafkaUnderReplicated` (broker, drain), `SanzuClickHouseReplicaReadonly` (keeper), `SanzuTargetDown` (about 20 s while a pod was replaced), `SanzuKafkaConsumerGroupEmpty` and `SanzuExporterSilent` (last drain run). The lab-wide ones
(Watchdog, `SanzuPrometheusHistoryTooShort`, `SanzuExporterUnknownSamplingRate`, kube-prometheus-stack's control-plane alerts on k3s, disk-fill predictions) are listed in each `.json` and are not experiment effects.

### Reproduce

`tests/k8s/chaos.sh all` (about 30 minutes; exit 0 only if every check of the three experiments passes). `tests/k8s/chaos.sh audit` is the four-minute no-fault version. The run leaves the cluster healthy and the generators running (restarted if needed). A first run on a new cluster: check `--node`, `--broker`, `--keeper` and the selectors with `--help`.
