# goflow2 producer that rides out a Kafka broker restart: k3s lab results

Date: 2026-12-11/12. Cluster: the k3s lab (3 nodes, Kubernetes v1.37.3+k3s1, Strimzi Kafka 4.3.2, 3 brokers, `flows-raw` 24 partitions,
TLS + SCRAM-SHA-512), release `sanzu` rev 10, `lab-values.yaml` with `images.goflow2: ghcr.io/metajar/sanzu-goflow2:rc-2bcace8`.
Code: [goflow2/README.md, Producer](../../goflow2/README.md#producer): goflow2 v2.2.7 + IBM/sarama v1.62.0, acks=all, idempotent,
`maxopenrequests=1`, 600 x 100 ms produce and metadata retries (not a 60 s bound, see [goflow2/README.md](../../goflow2/README.md#producer)), 100,000-flow buffer.
Traffic: the two nflow generators of the lab, about 40-70 flows/s in total, all of it landing on one of the two goflow2 pods
(ClientIP affinity). **This is a low rate**: it shows correctness, not throughput.

Control: the stock image (netsampler/goflow2:v2.2.7) on the same cluster, H8's runs in [k8s-chaos.md](k8s-chaos.md):

| run (stock image) | flows lost before Kafka |
|---|---|
| `20261211T193228Z-kafka-broker` (graceful pod delete) | 24 |
| `20261211T195600Z-kafka-broker` (same experiment again) | 0 |
| `20261211T194608Z-drain` | 72 |
| `20261211T201714Z-drain` | 0 (goflow2 pod itself went away; Kafka held 32 more than the last scrape) |

So the stock image loses flows in some runs, not all (2 of 4). That limits what 4 clean runs can show; see the end.

## Results (Sanzu image, `tests/k8s/chaos.sh`)

Each run: generators paused until Kafka offsets are still, START COUNTS, traffic resumes, fault, recovery, drain, END COUNTS, audit.
"goflow2 sent = Kafka offsets" is an exact equality of goflow2's flow counter (all pods) and the growth of Kafka's end offsets over the
run, so **a producer duplicate (a new offset) would make Kafka exceed goflow2 and fail the check, as a loss would make it fall short.**

| run (UTC) | fault | goflow2 sent | Kafka | Kafka - goflow2 | raw rows: missing / duplicates | provenance audit |
|---|---|---|---|---|---|---|
| `20261211T232928Z-kafka-broker` | delete `sanzu-kafka-dual-2` (leader of partition 20) | 12,736 | 12,736 | 0 | 0 / 0 | 0 missing, 0 duplicates |
| `20261211T233525Z-kafka-broker` | same | 12,416 | 12,416 | 0 | 0 / 0 | 0 / 0 |
| `20261211T234129Z-kafka-broker` | same | 11,768 | 11,768 | 0 | 0 / 0 | 0 / 0 |
| `20261211T234744Z-drain` | drain `k8s-worker-1` (8 Sanzu pods, one Kafka broker, a ClickHouse and a Keeper pod), held, uncordon | 31,424 | 31,424 | 0 | 0 / 0 | 0 / 0 |

Every run: rollups = raw per shard and replica, no read-only replica, DLQ unchanged, no waiting claims, no Connect restart, no
integrity alert. Result files: `results/k8s-chaos-20261211T232928Z-kafka-broker.txt` (and `.json`) and the three after it; goflow2 logs next to them.
In the drain run `SanzuCollectorKafkaShortfall` was pending from 23:49:22 (before the 23:50:12 fault) to 23:55:36 and never fired.

**Drop counter.** `goflow2_kafka_dropped_flows_total` stayed 0 on every pod for the whole time (a 2 s sampler on both pods,
1,918 samples, 0 scrape errors, `results/h9/samples.jsonl`), and no goflow2 log has a `transport error` / `Failed to produce` line;
the alert `SanzuCollectorKafkaDrops` did not fire. `goflow2_flow_dropped_packets_total` (UDP queue) also stayed 0.

**Buffer.** `goflow2_kafka_buffered_messages` peaked at 1,789 flows (limit 100,000) while the broker was away: the in-memory buffer
did hold flows while the leader moved, then emptied.

## Shutdown (SIGTERM) under traffic

`results/h9/sigterm.py`: baseline at rest (generators paused, 50 s), 20 s of normal traffic, generators paused, 0.4 s later the pod's counter is
read, ~0.5 s later `kubectl delete pod` (kubelet sends SIGTERM; the pod that carries the traffic), then Kafka's end offsets are read after the exporter refreshes.
The pod holds up to one flush interval (`flushfreq` 1 s) of flows when the signal arrives.

| # | goflow2 counted in the window | Kafka gained | difference | drop counter 0.4 s before the signal | pod log at exit |
|---|---|---|---|---|---|
| 1 | 1,312 | 1,312 | 0 | 0 | `transporter closed`, `closed HTTP server` |
| 2 | 752 | 752 | 0 | 0 | `transporter closed`, `closed HTTP server` |

The exiting pod's own counter cannot be read after it is gone, so "the drop counter did not move" rests on the pod's value just before the signal, on equal counts, and on the absence of any error line in its log.

(A first attempt used `kill -TERM 1` through `kubectl exec`; it was refused, "Permission denied", so no signal was sent and it is not counted.)
No flow went missing and the log has no error line: the shutdown flushes the buffer (two runs). The over-count in the mock test (`message received by producer in
process of shutting down`) needs a retry still pending at the signal, i.e. a signal during a broker outage; that case was not run here.

These two runs used an earlier build, whose `Close` did not count the flows it gave up on at shutdown and had no deadline. The current build counts every flow
the producer gave up on, and `-transport.kafka.closetimeout` (60 s, below the 90 s grace period, which it must stay under) ends the wait after SIGTERM: what is not
delivered by then is counted and logged (`flows_not_delivered`, `close_deadline_expired=true`). It was checked with a mock broker (unit tests, and the built binary
with a 5 s deadline: 42,000 of 42,000 flows counted, exit after 5.1 s), not on the cluster. Without the deadline, `Close` took over 4 min with one queued flow and the
broker down. The bounds: flows are lost uncounted only if the process dies before `Close` returns for a reason other than the grace period (OOM kill, node loss,
`kill -9`); and the counter can over-count (a flow stored but reported as failed or still unacknowledged).

## Latency and throughput

Not measured. The producer exports no produce-latency metric, and the lab rate (about 40-70 flows/s) does not load `maxopenrequests=1`: one unacknowledged
produce per broker with acks=all. The mock test and these runs say nothing about the rate at which that limit binds; measure it before relying on it at
tens of thousands of flows/s per collector. The measured part: while a broker was away the buffer reached 1,789 flows and drained.

## What this does and does not show

- **Not shown for the sink (2026-12-15, drafted):** no Connect log was kept for these four runs, so they are cited for the collector (goflow2 and Kafka counts), not as evidence about the sink's INSERTs.
- In 3 broker kills and 1 drain on the new image, goflow2's count equals Kafka's offsets exactly, no flow is missing from the raw table, and none is stored twice
  (the exact-equality check above is what would catch a producer duplicate). On the stock image, 2 of the 4 H8 runs lost flows (24 and 72).
- The stock image lost nothing in 2 of its 4 runs, so 4 clean runs here do not prove the loss is gone; they are consistent with it and the mock test (30 runs per failure mode,
  with a failure injected while a request is in flight) is the larger sample. A real-Kafka lost-reply case (a reply dropped between a live broker and the producer) was not run.
- Not proven: behaviour at high rates, a signal during a broker outage, an outage long enough for flows to be given up (measured only with a mock broker: 3 min 3 s for one flow, not the nominal 60 s; the flows are then counted in the drop counter),
  and a broker lost beyond its replication.
