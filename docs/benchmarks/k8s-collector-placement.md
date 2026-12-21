# goflow2 placement on k3s: collectors on every ingress node

Lab: k3s v1.37.3, `k8s-cp-1` (192.168.1.24), `k8s-worker-1` (192.168.1.115), `k8s-worker-2` (192.168.1.180); release `sanzu`
(chart from this branch, goflow2 image `ghcr.io/metajar/sanzu-goflow2:rc-2bcace8`), k3s ServiceLB (klipper-lb), **not
MetalLB**. Run 2026-12-12 00:10-00:22 UTC, helm revisions 10 -> 14 (13 = second DaemonSet round, 14 = back to the
Deployment of `lab-values.yaml`). MetalLB L2 was tested later the same day: [MetalLB L2 on the k3s lab](#metallb-l2-on-the-k3s-lab).

## The problem (from the H8 chaos run, [k8s-chaos.md](k8s-chaos.md), "Generators that vanished")

The goflow2 Service is `LoadBalancer` with `externalTrafficPolicy: Local`. A node with no goflow2 pod has no local
endpoint. Two things were seen on this lab: nflow-generator (which exits when a UDP write is refused) went away after drains
that left no goflow2 pod on its target node, and for ~4 minutes traffic to such a node was delivered through the svclb pod
with the exporter recorded as `10.42.1.6` (a pod IP). This unit adds `goflow2.kind: DaemonSet` and measures what happens.

## The change

`goflow2.kind: DaemonSet` (`templates/collector/daemonset.yaml`): one goflow2 per node selected by `goflow2.nodeSelector` /
`tolerations`; same pod template as the Deployment (`templates/collector/_pod.tpl`, one helper for both kinds); rolling update
`maxUnavailable: 1`; no PDB; `goflow2.replicas` refused. The Service keeps `externalTrafficPolicy: Local`
(reasons: [deploy/helm/README.md, "Collector placement"](../../deploy/helm/README.md#collector-placement)).

## Conditions: which address goflow2 sees on k3s ServiceLB (H11)

Read-only checks by the lead on the lab, 2026-12-12 ~00:40 UTC (`kubectl`, no node access), release in the Deployment state of `lab-values.yaml`.

Observed:
- `kubectl -n sanzu get svc sanzu-goflow2`: `LoadBalancer`, `externalTrafficPolicy: Local`, `sessionAffinity: ClientIP`,
  `status.loadBalancer.ingress` = `[192.168.1.115 (ipMode VIP), 192.168.1.24 (ipMode VIP)]`. ServiceLB lists **only the nodes that run a goflow2
  pod** (worker-1, cp-1), not worker-2.
- The svclb pods (klipper-lb, not hostNetwork) hold hostPort 2055/6343 on **every** node. Inside them (nft): PREROUTING `udp dport 2055 DNAT` to
  `<node IP>:31440` (the NodePort) and POSTROUTING `ip daddr <node IP> MASQUERADE`. The nat counters count new flows only: worker-1 26,
  worker-2 1+1, cp-1 1+3.

Condition derived from that (an inference consistent with H8, H10 and the 12-11 observation router = 192.168.1.219 with the Deployment; **not captured at packet level**):
- Traffic to a node IP that is in the ingress list (= the node has a **ready** local goflow2 pod) is taken by kube-proxy (ipMode VIP) before it reaches
  the svclb hostPort and DNATed to the local pod, **source kept**: `sampler_address` is the exporter.
- Traffic to a node IP **not** in the list falls through to the svclb hostPort, is DNATed to the NodePort and masqueraded: goflow2 sees the svclb pod IP as
  source, which for NetFlow is `sampler_address` (sFlow's agent address inside the datagram is unaffected).
- It is **not** about Deployment vs DaemonSet, nor about eTP Cluster: it is "the target node has no ready goflow2 pod".
- Hypothesis for the black-holed established flows (Result 2): the flow's conntrack entry (DNAT to the removed pod) outlives the pod; a new flow misses
  kube-proxy's rule (node gone from the ingress list) and takes the svclb path. Conntrack needs node access, which these runs did not have: **not tested**.

## Method

- Nodes labelled `sanzu.io/ingress=true` (worker-1, worker-2); `helm upgrade sanzu deploy/helm/sanzu -n sanzu -f lab-values.yaml
  --set goflow2.kind=DaemonSet --set goflow2.replicas=null --set-string goflow2.nodeSelector.sanzu\.io/ingress=true`
  (lab-values has `goflow2.replicas: 2`, which the chart refuses with a DaemonSet). cp-1 therefore has **no** goflow2 pod.
- One exporter per node IP: [`k8s-collector-placement/sender.py`](k8s-collector-placement/sender.py) sends one sFlow packet
  (8 samples) per second to each of worker-1, worker-2 and cp-1 on port 6343, from this host, with a distinct **agent
  address inside the datagram** (192.0.2.11 / .12 / .13): sFlow's `sampler_address` is the agent address, so the three
  exporters are told apart in ClickHouse although all packets leave from the same host address 192.168.1.219 (nflow-generator
  cannot be told apart this way: it has one source address, and NetFlow's exporter is the UDP source). It does not exit on a refused
  write: sockets are connected, so an ICMP port-unreachable shows up as `ConnectionRefusedError` and is counted
  (`sent`, `refused` per exporter, cumulative, one JSON line per second). **This replaces nflow-generator for the loss
  numbers**; nflow-generator was used only for the sampler_address test below, and the two lab generators
  `sanzu-k3s-gen-1/2` (to worker-1, NetFlow v5) kept running alongside.
- Loss per exporter = samples sent (8 per packet that was sent without error) minus rows in `sanzu.flows` for that
  `exporter_address` in the same wall-clock window (`time_received`; edge error up to one packet = 8 rows).

## Result 1: deleting one goflow2 pod of the DaemonSet (run 1, `run1-sender.log`)

Window 00:12:52 - 00:14:09 (78 packets per exporter). `kubectl delete pod` of worker-2's goflow2 pod at 00:13:22.5; the DaemonSet
recreated it, Ready 00:13:23.

| exporter (target) | packets sent | samples sent | rows stored | lost |
|---|---|---|---|---|
| 192.0.2.11 (worker-1) | 78 | 624 | 624 | **0** |
| 192.0.2.12 (worker-2, pod deleted) | 78 | 624 | 608 | **16** (2 packets, 00:13:23 and :24) |
| 192.0.2.13 (cp-1, no goflow2 pod) | 78 | 624 | 616 | 8 (1 packet, 00:13:23) |

So the loss of a pod restart is limited to the seconds the pod is away (2 s here) and falls on the exporter that sends to that
node. The cp-1 exporter lost one packet in the same second: its traffic is carried by the svclb pod to a goflow2 pod elsewhere
(below), apparently the one that was deleted (Service `sessionAffinity: ClientIP`; not verified). The first rollout to the
DaemonSet (00:12:21-23) lost a packet for each exporter, 1 refusal each.

## Result 2: node IP with no goflow2 pod on k3s ServiceLB (settles step "ServiceLB")

- The svclb pods are klipper-lb (`rancher/klipper-lb:v0.4.18`, **nft** mode, container logs): they DNAT `<node-ip>:2055/6343` to
  `<node-ip>:<NodePort>` (31440 / 30915, `DEST_IPS` = the node's `status.hostIPs`) with SNAT, and kube-proxy takes it from there.
  `kubectl -n kube-system get pods -l svccontroller.k3s.cattle.io/svcname=sanzu-goflow2`: one per node (cp-1 10.42.0.10, worker-1 10.42.1.6, worker-2 10.42.2.5).
- **Delivered, not refused, with the svclb pod's IP as the exporter.** nflow-generator (NetFlow v5) aimed at cp-1's IP (no
  goflow2 pod there), 00:14:58-00:15:42 (44 s): 1,224 rows stored with `exporter_address` **10.42.0.10** (cp-1's svclb pod), while
  the lab generators to worker-1 stored 192.168.1.219. The generator did not exit. The same for a node that had a pod and lost it:
  worker-2 unlabelled (DaemonSet pod removed), generator aimed at 192.168.1.180 for 60 s: 1,656 rows, `exporter_address`
  **10.42.2.5** (worker-2's svclb pod), generator still running afterwards. (And in the Deployment state before the run, the
  rows from H9's run with `10.42.1.6` are the same effect.)
  **So on ServiceLB the per-exporter sampler_address is wrong (a pod IP) whenever the target node has no goflow2 pod; per-exporter
  sampling rates keyed by exporter address then do not match.**
- **Established UDP flows are black-holed** (run 2, `run2-sender-a.log` / `-b.log`): sender A (sockets open before the change)
  started with worker-2 labelled; worker-2 unlabelled at 00:20:03 (its pod gone within seconds); sender B (new sockets, agents
  192.0.2.21-23) started at 00:20:19; worker-2 labelled again at 00:21:09 (pod back within seconds). Counted over
  00:19:39-00:21:25 (edge error up to 8 rows; a negative "lost" is that edge):

  | exporter | samples sent | rows stored | lost |
  |---|---|---|---|
  | A -> worker-2 (flow open before its pod went away) | 840 | 304 | **536 = 67 packets, 00:20:03 until the pod was back** |
  | A -> worker-1 | 848 | 856 | 0 |
  | A -> cp-1 (no pod, never had one) | 840 | 840 | 0 |
  | B -> worker-2 (new flow, started while worker-2 had no pod) | 528 | 536 | **0** |
  | B -> worker-1 / cp-1 | 528 / 528 | 536 / 536 | 0 |

  The established flow lost every packet for the whole time its node had no pod, while a new flow to the same node IP was
  delivered, as was the flow to cp-1 that never had a local pod. This looks like a conntrack entry pointing at the removed
  pod; **not captured (no conntrack or packet dump here), so the mechanism is a hypothesis.** A refusal was seen only as the single
  `ConnectionRefusedError` per exporter at pod changes (the sender counted 1 on three of its sockets), never as a lasting
  state, so what made the H8 generators exit is still not established.
- **Consequence for the README checklist**: with k3s ServiceLB a node IP is not a safe exporter target in any case (wrong
  address or black-holed flow), so the checklist says: exporters on a VIP from MetalLB (or another LB that announces only
  from nodes with a local endpoint), and a DaemonSet on the nodes the VIP can land on. MetalLB was not part of this run; see
  [MetalLB L2 on the k3s lab](#metallb-l2-on-the-k3s-lab) (tested with a Deployment, not a DaemonSet).

## Result 3: hostPort DaemonSet (H11): refused by Pod Security, option removed from the chart

**Attempt 2026-12-12 01:23:05 UTC (helm revision 18): the pods were never created.** `helm upgrade ... --set goflow2.kind=DaemonSet
--set goflow2.hostPort=true --set goflow2.service.type=ClusterIP` with nodes worker-1/-2 labelled `sanzu.io/ingress=true`: the DaemonSet
rendered (container ports `hostPort` 2055/6343, Service ClusterIP, svclb gone) but `kubectl -n sanzu describe ds sanzu-goflow2` shows
`FailedCreate ... violates PodSecurity "restricted:latest": hostPort (container "goflow2" uses hostPorts 2055, 6343)`; namespace `sanzu` is
labelled `pod-security.kubernetes.io/enforce=restricted` (`kubectl get ns sanzu --show-labels`). DESIRED 2, CURRENT 0. The old Deployment pods had
already been replaced, so goflow2 ingest was down about one minute until the lab-values Deployment was restored (revision 19, 01:24:20, pods Running).
By the Pod Security Standards (kubernetes.io docs, "Pod Security Standards", HostPorts row) `baseline` forbids hostPort as well as `restricted`;
that is documentation, **not tested here**. So: **a hostPort goflow2 needs a namespace with `enforce=privileged`** (or an exemption), which is a
conscious relaxation of the chart's `restricted` posture for every pod in the namespace. No packet measurements for hostPort were taken. Lead decision (2026-12-12): the `goflow2.hostPort` option was removed from the chart; the namespace was not relabelled. Side effect: the nflow-generator containers `sanzu-k3s-gen-1/2` exited during the minute without a collector (refused writes) and were restarted at 01:27 UTC.

## Part D proof: a wrong sampler_address is detected (Deployment state, 2026-12-12)

Release at helm revision 17 (this branch's chart with `lab-values.yaml` only, `monitoring.clusterCIDRs` 10.42.0.0/16, 10.43.0.0/16): Deployment, goflow2 pods on worker-1
and worker-2, so **cp-1 (192.168.1.24) has none**.
- Query check: the Helm exporters query (CIDRs filled in) and the Docker form (`CAST([], 'Array(String)')`) both run with `clickhouse-client` on
  `chi-sanzu-sanzu-0-0-0` (as the default user: they return the `sanzu_exporter_unknown_flows` series); the scrape job `clickhouse-exporters`, run as `sanzu_metrics` with the new
  `flow_count` column grant, is `up` = 1 and returns the series in the lab Prometheus (checked 01:14 UTC).
- Proof: `nflow-generator -t 192.168.1.24 -p 2055` (docker container on this host) started 01:14:14. At the 01:15:44 query:
  `sanzu_exporter_unknown_flows{exporter="10.42.0.10",cluster_address="1"}` = 1832 (10.42.0.10 is cp-1's svclb pod, as in Result 2). Alert `SanzuExporterClusterAddress`
  (`for: 5m`): pending at the first poll, 01:15:49; firing at the poll of 01:19:50 (the previous poll, 01:19:20, still said pending). Generator removed 01:22:57.
- `SanzuUnknownExporter` for 192.168.1.219 (the lab generators' address): pending during the proof. It is expected: the lab Connect rolled with the rebuilt inventory (which has a row for
  192.168.1.219) at ~01:13, but the 15-minute window still held rows stored before; after that the series stops. Final state of this alert: see the end state.
  (That row has since moved out of the shipped sample `exporters.csv` into the lab's own enrichment data, a `connect.dataVolume` ConfigMap:
  the lab still knows the address, a demo install no longer does.)
- **Not tested:** `SanzuUnknownExporter` firing in the lab (the proof window was shorter than its 15 m + 15 m window); the fixed-IP Docker demo; Docker stack checks.

## nflow-generator

It exited on its own on the `lab-values` Deployment <-> DaemonSet switches: `sanzu-k3s-gen-1` was gone after revision 13
and both after revision 12 (not seen when it happened; the refusals at pod changes above are the likely cause). They were
restarted after each round and are running (`sanzu-k3s-gen-1/2` against 192.168.1.115:2055).

## End state

Release `sanzu` revision 14: `lab-values.yaml` only (Deployment, 2 goflow2 pods, `images.goflow2` rc-2bcace8), node labels removed,
PDB `sanzu-goflow2` back, Grafana NodePort 32304, all pods Ready.

## MetalLB L2 on the k3s lab

Run 2026-12-12, about 17:45-18:20 UTC, k3s v1.37.3 (3 nodes), release `sanzu` (chart 0.2.0), goflow2 as a `Deployment` with
2 replicas behind one VIP (192.168.1.240). MetalLB 0.16.2 (chart 0.16.2), **layer 2 mode only**. Raw evidence, scripts and
values: [results/k8s-metallb-20261212T1742Z](results/k8s-metallb-20261212T1742Z/).

### Setup

- MetalLB chart values: `loadBalancerClass: metallb.io/metallb` (k3s ServiceLB keeps every other LoadBalancer Service) and
  `frrk8s.enabled: false` (L2 does not need frr-k8s).
- MetalLB in its own namespace, `metallb-system`, labelled Pod Security `privileged`; namespace `sanzu` stays `restricted`.
- An `IPAddressPool` and an `L2Advertisement`.
- Sanzu values: `goflow2.service.loadBalancerClass: metallb.io/metallb` and the annotation
  `metallb.io/loadBalancerIPs: 192.168.1.240`. The chart keeps `externalTrafficPolicy: Local`.

### Procedure

1. **Switch the existing release.** `spec.loadBalancerClass` cannot be added to an existing Service ("may not change once
   set"), so: `kubectl -n sanzu delete svc sanzu-goflow2`, then `helm upgrade` with the new values. Helm recreates the
   Service. Ingest pauses meanwhile: 12 s from the delete until the VIP was assigned.
2. **Point the senders at the VIP.**
3. **Fail over.** Find the announcing node (the VIP's MAC on the sender host, cross-checked with MetalLB's
   `ServiceL2Status`), delete the goflow2 pod on it, poll the VIP's MAC every 0.2 s
   ([failover.sh](results/k8s-metallb-20261212T1742Z/failover.sh)).
4. **Count the loss** (runs 4-6) with a router-like sender ([probe.py](results/k8s-metallb-20261212T1742Z/probe.py)): one
   fixed UDP source port, 20 packets/s of 8 NetFlow v5 records, each packet numbered, so the stored rows show which packets
   were lost. 4,001 packets per run.

The scripts are lab-specific: addresses and container names are hard-coded.

### Results: deleting the goflow2 pod behind the announcing node

| run | VIP on the other node | VIP back on the replacement pod's node | probe packets lost | gap | gap starts after the delete |
|---|---|---|---|---|---|
| 1 (no probe) | +0.61 s | +1.26 s | - | - | - |
| 3 (no probe; generators blackholed 4.5 min) | +0.43 s | +1.29 s | - | - | - |
| 4 | +0.59 s | +2.33 s | 9 of 4,001 (72 flows) | 0.45 s | +0.13 s |
| 5 | +0.55 s | +2.49 s | 6 of 4,001 (48 flows) | 0.30 s | +0.15 s |
| 6 | +0.57 s | +1.25 s | 7 + 1 of 4,001 (64 flows) | 0.35 s, plus 1 packet at the move back | +0.08 s |

- 0 duplicates and no misattribution in the probe rows.
- **Why there is a gap.** goflow2 closes its UDP socket at once on SIGTERM, before MetalLB moves the VIP.
- **Why the VIP moves twice.** The replacement pod was scheduled on the same node and was Ready in about 1 s; MetalLB then
  moved the VIP back. That second move lost nothing in runs 4 and 5 and one packet in run 6.

### Other results

| check | result |
|---|---|
| Stored exporter address | the generator host's own address for all 173,488 flows stored 17:45:08-18:15:00, through 6 pod deletions ([query](results/k8s-metallb-20261212T1742Z/requery-20261213.txt)) |
| `SanzuExporterClusterAddress`, `SanzuUnknownExporter` | never fired ([Prometheus query](results/k8s-metallb-20261212T1742Z/requery-20261213.txt)) |
| Delete the pod **not** behind the VIP (run 2) | no loss: 7,768 flows sent, 7,768 stored ([run 2](results/k8s-metallb-20261212T1742Z/failover-2-acct.txt); the sent count is from the generators' counters at the time, console-only; the stored count was re-queried) |
| Exactly-once audit afterwards | all PASS ([audit](results/k8s-chaos-20261212T181519Z-audit.txt)) |

**One observation, seen once in 5 failovers and not confirmed on the node (run 3).** The test generators (nflow-generator)
exited on an ICMP port unreachable and were restarted at once, with a new source port, during the ~1 s re-election. Nothing
from them was stored until they had stopped sending for 45 s. This is consistent with a stale UDP conntrack entry. A sender
that keeps one source port was never blackholed. `SanzuExporterSilent` shows such an exporter.

**Not tested:** MetalLB BGP, Cilium (L2 or BGP), a DaemonSet collector behind MetalLB, a node failure (only pod deletes),
throughput through the VIP.
