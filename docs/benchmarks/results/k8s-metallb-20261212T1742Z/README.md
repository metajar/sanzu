# MetalLB L2 in front of goflow2 on the k3s lab (2026-12-12, UTC): raw evidence

## Setup
- **Cluster:** k3s v1.37.3+k3s1, 3 nodes: k8s-cp-1 192.168.1.24, k8s-worker-1 .115, k8s-worker-2 .180.
- **Release:** `sanzu`, chart 0.2.0 (Helm rev 30), images rc-704beae, goflow2 `kind: Deployment`, 2 replicas.
- **MetalLB 0.16.2.** Helm chart `metallb` 0.16.2, sha256 `96667a810bdf9b9d1e6d320af16a4e66c63ba56301bc21005e645cd7a1c298a4`, in namespace `metallb-system`, which is labelled `pod-security.kubernetes.io/enforce=privileged` (namespace `sanzu` stays `restricted`).
  - Images:
    - `quay.io/metallb/controller:v0.16.2@sha256:34a6f107f29c4fc6e9d084a7f3bdb781aae7b5ee2b534195a2775ab68c09c503`
    - `quay.io/metallb/speaker:v0.16.2@sha256:01666518b091a6651d68891c802db84b2219495d7e0e41c2e61c46f9976be231`
  - `metallb-values.yaml`:
    - `loadBalancerClass: metallb.io/metallb`, so MetalLB handles only Services of that class and leaves traefik on k3s ServiceLB;
    - `frrk8s.enabled: false`, because the chart enables the frr-k8s backend by default and L2 does not need it.
  - `metallb-pool.yaml`: IPAddressPool `sanzu-lab` 192.168.1.240-192.168.1.241 plus an L2Advertisement.
- **Sanzu values added** (lab-values.yaml):
  ```yaml
  goflow2:
    service:
      loadBalancerClass: metallb.io/metallb
      annotations:
        metallb.io/loadBalancerIPs: 192.168.1.240
  ```
  The chart keeps `externalTrafficPolicy: Local` and `sessionAffinity: ClientIP`. Once the class is set, k3s ServiceLB deleted its `svclb-sanzu-goflow2` DaemonSet. It also logs a Warning event "There are no available nodes for LoadBalancer" on each Service update; this is harmless.

## Switching an existing release (switch.log)
- **The class can't be patched in.** `spec.loadBalancerClass` cannot be added to an existing LoadBalancer Service: the server dry run fails with `spec.loadBalancerClass: Invalid value: "metallb.io/metallb": may not change once set`.
- **Procedure used:** `kubectl -n sanzu delete svc sanzu-goflow2`, then `helm upgrade` with the new values. Helm recreates the Service.
  - VIP 192.168.1.240 was assigned 12 s after the delete, and announced from k8s-worker-2, the node with a ready goflow2 pod.
  - The rendered diff against rev 29 showed only that Service changing, so nothing else was rolled.
- **Generators** (generator-restarts.log):
  - New containers `sanzu-k3s-gen-vip-1/2`: same image (`sha256:e8a187f9…`) and args as `sanzu-k3s-gen-1/2`, with `-t 192.168.1.240 -p 2055`.
  - Started 17:45:18. The old two were stopped at 17:46:05, once the stored rate showed the new ones getting through.

## (a) sampler_address, (b) alerts, (d) misattribution
- **Attribution:** every flow stored from 17:45:08 to 18:15:00 carries `exporter_address` ::ffff:192.168.1.219, the generator host's own LAN address, named `lab-gen-host` (173,488 flows). None came from a pod or service CIDR, including through 6 pod deletions.
  - Query and result: requery-20261213.txt (re-run read-only on 2026-12-13 with that fixed window). On 2026-12-12 the same query with an open end, run at 18:14:52, gave 172,704 flows; that run's output was console-only.
  - The probe flows (src_as 64999) of runs 4-6 all carry .219.
- **Alerts** (Prometheus, `max_over_time` over 17:45:08-18:15:00; requery-20261213.txt): `sanzu_exporter_unknown_flows{cluster_address="1"}` had no series. `SanzuExporterClusterAddress` and `SanzuUnknownExporter` never fired (.219 is a known exporter).
  - `SanzuCollectorKafkaShortfall` went pending during the pod deletions and cleared (never firing).
- **Delivery:** `goflow2_kafka_dropped_flows_total` stayed 0 on every goflow2 pod of the window (8 pods, highest scraped value 0), and `goflow2_flow_dropped_packets_total` has no series (requery-20261213.txt). A drop in a deleted pod's last seconds after its final scrape would not show there; run 3's deleted pod logged `flows_not_delivered=0` on close.
- **Audit:** `tests/k8s/chaos.sh --gen sanzu-k3s-gen-vip-1,sanzu-k3s-gen-vip-2 --gen-target 192.168.1.240 audit` at 18:15-18:20: all PASS (../k8s-chaos-20261212T181519Z-audit.*).

## (c) Failover: delete the goflow2 pod on the announcing node
- **Script:** failover.sh finds the announcing node from the VIP's MAC on the generator host, cross-checked with MetalLB's ServiceL2Status. It deletes that node's goflow2 pod, polls the VIP MAC every 0.2 s, and logs the Service events.
- **Probe** (probe.py, runs 4-6): router-like, with one fixed UDP source port (40555), unconnected so ICMP errors never stop it. It sends 20 packets/s x 8 NetFlow v5 records, each record tagged src_as 64999 with its packet sequence number in src_port.
  - The stored rows say exactly which packets were lost (probe-N-sent.log vs probe-N-stored.tsv).
  - Each received packet has exactly 8 rows (0 duplicates).
  - probe-N-stored.tsv is queried for the run's own send window (its first to last send time + 3 s). The first commit's tsvs came from a fixed 6-minute window that also held the previous run's packets (and, for run 4, a 101-packet smoke test of the probe at 18:01:48, seqs 0-100), so some sequence numbers showed 16 rows. They were re-queried on 2026-12-13 (requery.sh): every packet 8 rows, and the same packets missing as before.

| run | VIP on the other node | VIP back on the node of the replacement pod | probe packets lost | gap | gap starts after the delete |
|---|---|---|---|---|---|
| 1 (no probe) | +0.61 s | +1.26 s | - | - | - |
| 3 (no probe) | +0.43 s | +1.29 s | - (generators blackholed afterwards; see below) | - | - |
| 4 | +0.59 s | +2.33 s | 9 of 4,001 (72 flows) | 0.45 s | +0.13 s |
| 5 | +0.55 s | +2.49 s | 6 of 4,001 (48 flows) | 0.30 s | +0.15 s |
| 6 | +0.57 s | +1.25 s | 7 + 1 of 4,001 (64 flows) | 0.35 s, plus 1 packet at the move back | +0.08 s |

### Why there is a gap, and why the VIP moves twice
- **The gap.** goflow2 closes its UDP socket and its Kafka producer at once on SIGTERM. Run 3's deleted pod logged `kafka producer closed flows_not_delivered=0 ... close_deadline_expired=false` 0.07 s after the delete; it does not use the 90 s grace period for receiving. Until MetalLB moves the VIP (~0.55 s), packets reach a node whose local pod no longer listens; they are dropped or refused.
- **The double move.** The replacement pod was scheduled on the same node and was Ready in about 1 s. With `externalTrafficPolicy: Local`, MetalLB then re-elects among nodes with a ready endpoint, and the VIP went back. The move back lost nothing in runs 4-5 and one packet in run 6.

### Runs 2 and 3 (nflow-generator, exact counts from the generators' network namespaces)
- **Sources.** failover-2-acct.txt and failover-3-acct.txt are failover-acct.sh's console output, copied from the session log (they were not saved to files at the time).
  - The sent counts and ICMP counts come from the generators' network-namespace counters at the time. They cannot be re-read: **console-only**.
  - The stored counts (7,768 and 1,744) and the stall were re-queried read-only on 2026-12-13 and match: requery-20261213.txt.
- **Run 2.** Through a script bug it deleted the pod on the non-announcing node (k8s-worker-1); the VIP did not move.
  - Sent 7,768 flows, stored 7,768: no loss when the pod that is not behind the VIP goes away.
- **Run 3.** True failover. Both nflow-generators received ICMP port unreachable about 0.8-1.1 s after the delete and exited (nflow-generator exits on the first refusal). The watcher restarted them at once.
  - **After that restart, nothing from them was stored for about 4.5 min:** no generator flow in any 15 s bucket from 17:56:00 to 18:00:00 (requery-20261213.txt). By 17:58:16 they had received 14 and 23 ICMP destination unreachable messages (console-only). The new goflow2 pod behind the VIP (zwd9s on k8s-worker-2) was scraped throughout and has no `goflow2_flow_traffic_packets_total` series for 17:56:00-17:59:40, so it received no packets (requery-20261213.txt).
  - Stopping both at 17:59:40 for 45 s and starting them again at 18:00:26 (generator-restarts.log) restored ingest immediately (the 18:00:15 bucket onwards).
  - This is consistent with a stale UDP conntrack entry on k8s-worker-2: their new source tuple was first seen during the ~1 s re-election, when the only local endpoint was the terminating pod. Continuous sending kept the entry from timing out (30 s for unreplied UDP).
  - It was not confirmed on the node: SSH and node shells were not used on this lab.
  - **Not seen again:** in runs 4-6 the probe (fixed tuple, already established) was never blackholed, and neither were the generators restarted in runs 4 and 6.
- **What a production operator should take from this:**
  - an exporter that keeps one source port loses ~0.3-0.45 s on a pod failover;
  - a sender that starts a new flow tuple in the second the VIP is being re-elected can be stuck until it pauses for 30 s;
  - SanzuExporterSilent shows such an exporter.

## Files
switch.log; failover-1.log + failover-1-stored-per-second.tsv; failover-2-nonannouncing.log + failover-2-acct.txt; failover-3.log + failover-3-deleted-goflow2-pod.log + failover-3-acct.txt; failover-4..6.log; probe-4..6-{sent.log,stored.tsv,.out}; generator-restarts.log; requery-20261213.txt (read-only re-query of the attribution, alert, drop-counter, run 2/3 and probe figures, and of R4's goflow2 drop counters); the scripts (probe.py, failover.sh, probe-run.sh, failover-acct.sh, requery.sh: lab-specific, with addresses and container names hard-coded).

**Console-only** (seen on the console on 2026-12-12, not reproducible now): the generators' sent and ICMP counts in runs 2 and 3.
