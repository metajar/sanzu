# goflow2 placement on k3s: collectors on every ingress node

Lab: k3s v1.37.3, `k8s-cp-1` (192.168.1.24), `k8s-worker-1` (192.168.1.115), `k8s-worker-2` (192.168.1.180); release `sanzu`
(chart from this branch, goflow2 image `ghcr.io/metajar/sanzu-goflow2:rc-2bcace8`), k3s ServiceLB (klipper-lb), **not
MetalLB**. Run 2026-12-12 00:10-00:22 UTC, helm revisions 10 -> 14 (13 = second DaemonSet round, 14 = back to the
Deployment of `lab-values.yaml`).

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
- **Established UDP flows are black-holed** (run 2, `run2-sender-a.log` / `-b.log`): sender A started with worker-2 labelled,
  then worker-2 unlabelled at 00:19:3x (pod gone within seconds), then a second sender B (new sockets, new agent addresses
  192.0.2.21-23) started 16 s later; worker-2 relabelled 50 s after B started.

  | exporter | sent samples | stored | lost |
  |---|---|---|---|
  | A -> worker-2 (flow open before the pod went away) | 880 | 280 | **600 (75 packets, until the pod came back)** |
  | A -> worker-1 | 888 | 812 (one refusal included) | 76, around the rollout |
  | A -> cp-1 | 880 | 800 | 80 |
  | B -> worker-2 (new flow, no pod on the node) | 568 | 504 | 64 (8 of them the first packet; the rest in the relabel window) |
  | B -> worker-1 / cp-1 | 568 / 568 | 500 / 500 | 68 |

  (Rows stored are counted to the end of the run, edge error up to 8; B's loss beyond the first packet matches the second the relabel took,
  the figures are rough on purpose.) The established flow lost every packet while its node had no pod, although a new flow to
  the same node IP was delivered. This looks like a conntrack entry pointing at the removed pod; **not captured (no conntrack
  or packet dump here), so the mechanism is a hypothesis.** The "refused" outcome of the H8 run was seen once per exporter at
  rollouts (1 `ConnectionRefusedError` each) but never as a lasting state, so what made the H8 generators exit is still not
  established beyond the single refusals at pod changes.
- **Consequence for the README checklist**: with k3s ServiceLB a node IP is not a safe exporter target in any case (wrong
  address or black-holed flow), so the checklist says: exporters on a VIP from MetalLB (or another LB that announces only
  from nodes with a local endpoint), and a DaemonSet on the nodes the VIP can land on. MetalLB itself was **not** tested.

## nflow-generator

It exited on its own on the `lab-values` Deployment <-> DaemonSet switches: `sanzu-k3s-gen-1` was gone after revision 13
and both after revision 12 (not seen when it happened; the refusals at pod changes above are the likely cause). They were
restarted after each round and are running (`sanzu-k3s-gen-1/2` against 192.168.1.115:2055).

## End state

Release `sanzu` revision 14: `lab-values.yaml` only (Deployment, 2 goflow2 pods, `images.goflow2` rc-2bcace8), node labels removed,
PDB `sanzu-goflow2` back, Grafana NodePort 32304, all pods Ready.
