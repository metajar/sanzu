# goflow2 placement on k3s: collectors on every ingress node

Status: chart and render tests done; **the k3s proof has not been run yet** (waiting for the cluster). Sections marked
PENDING are filled in from the run.

## The problem (from the H8 chaos run, [k8s-chaos.md](k8s-chaos.md), "Generators that vanished")

The goflow2 Service is `LoadBalancer` with `externalTrafficPolicy: Local`. A node that has no goflow2 pod has no local
endpoint, so a NetFlow packet sent to that node's IP is answered with ICMP port unreachable. The router's exporter
sees nothing wrong (UDP), and nflow-generator **exits 2 s after** a refused write. In production this is a silent
accuracy bug: an exporter aimed at a node IP loses every flow while that node has no goflow2 pod (for example while
its pod is rescheduled during a drain).

## The change

`goflow2.kind: DaemonSet` (chart, `templates/collector/daemonset.yaml`): one goflow2 per node selected by
`goflow2.nodeSelector` / `tolerations`; same pod template as the Deployment (`templates/collector/_pod.tpl`); rolling
update `maxUnavailable: 1`; no PDB; `goflow2.replicas` refused. The Service keeps `externalTrafficPolicy: Local`
(reasons: deploy/helm/README.md, "Collector placement").

## Proof procedure (PENDING)

1. Label the ingress nodes: `kubectl label node <each> sanzu.io/ingress=true`.
2. `helm upgrade sanzu <worktree>/deploy/helm/sanzu -n sanzu -f lab-values.yaml --set`-free: add to lab-values.yaml
   `goflow2: {kind: DaemonSet, nodeSelector: {sanzu.io/ingress: "true"}}` and `replicas` unset.
3. One generator per node IP (each a distinct exporter address), all sending to `<node-ip>:2055`.
4. Delete one goflow2 pod; record, per exporter (`sampler_address` in ClickHouse): flows stored vs the generator's
   sent count vs Kafka offsets. Expected: loss limited to that node's exporter for the pod's restart time.
5. nflow-generator exits on a refused UDP write: state here whether the generators were restarted
   (`tests/k8s/chaos.py` does) or `generator/flowgen.py` was used.
6. Restore the release to a Deployment with lab-values.yaml.

## Results (PENDING)
