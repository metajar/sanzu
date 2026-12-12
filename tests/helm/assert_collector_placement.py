"""goflow2 placement (H10): goflow2.kind Deployment (default) | DaemonSet.

- default: Deployment with replicas 3, PDB, topology spread, no DaemonSet, no nodeSelector/tolerations/affinity
- goflow2-daemonset: DaemonSet (RollingUpdate maxUnavailable 1), no Deployment, no PDB, no replicas,
  nodeSelector + tolerations from the values, no topology spread (one pod per node already)
- both kinds carry the SAME containers, volumes, security context and checksum annotation (one shared
  pod-template helper): compared field by field, so a producer flag cannot drift between the kinds
- the Service keeps externalTrafficPolicy: Local in both (exporter source address kept)
"""
import lib
from lib import dig

t = lib.Checks()
NAME = "sanzu-goflow2"
for case in ("default", "goflow2-daemonset"):
    if not t.ok(case in t.cases(), f"values case {case} was rendered"):
        t.done()
dflt, dset = t.load("default"), t.load("goflow2-daemonset")

dep = t.one(dflt, "Deployment", NAME)
t.eq(dep["spec"]["replicas"], 3, "default: goflow2 Deployment replicas")
t.ok(t.all(dflt, "PodDisruptionBudget", NAME), "default: goflow2 PDB")
t.eq(t.all(dflt, "DaemonSet", NAME), [], "default: no goflow2 DaemonSet")
dpod = dep["spec"]["template"]["spec"]
# above the producer's shutdown deadline (closetimeout); the Kubernetes default of 30 s is not
t.eq(dpod.get("terminationGracePeriodSeconds"), 90, "default: terminationGracePeriodSeconds")
args = next(c for c in dpod["containers"] if c["name"] == "goflow2")["args"]
t.ok("-transport.kafka.closetimeout=60s" in args, "default: closetimeout 60s, below the grace period")
t.ok(dpod.get("topologySpreadConstraints"), "default: topology spread")
for k in ("nodeSelector", "tolerations", "affinity"):
    t.ok(k not in dpod, f"default: no {k}")

ds = t.one(dset, "DaemonSet", NAME)
t.eq(t.all(dset, "Deployment", NAME), [], "daemonset: no goflow2 Deployment")
t.eq(t.all(dset, "PodDisruptionBudget", NAME), [], "daemonset: no goflow2 PDB")
t.ok("replicas" not in ds["spec"], "daemonset: no replicas")
t.eq(dig(ds, "spec", "updateStrategy"), {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 1}},
     "daemonset: rolling update one node at a time")
t.eq(dig(ds, "spec", "selector"), dep["spec"]["selector"], "daemonset: same pod selector as the Deployment")
spod = ds["spec"]["template"]["spec"]
t.eq(spod.get("nodeSelector"), {"sanzu.io/ingress": "true"}, "daemonset: nodeSelector")
t.eq(spod.get("tolerations"), [{"key": "sanzu-ingress", "operator": "Exists", "effect": "NoSchedule"}],
     "daemonset: tolerations")
t.ok("topologySpreadConstraints" not in spod, "daemonset: no topology spread")
for k in ("containers", "volumes", "securityContext", "automountServiceAccountToken", "imagePullSecrets",
          "terminationGracePeriodSeconds"):
    t.eq(spod.get(k), dpod.get(k), f"daemonset: pod spec {k} identical to the Deployment's")
t.eq(dig(ds, "spec", "template", "metadata"), dig(dep, "spec", "template", "metadata"),
     "daemonset: pod labels and annotations identical to the Deployment's")

for name, docs in (("default", dflt), ("daemonset", dset)):
    svc = t.one(docs, "Service", NAME)
    t.eq(dig(svc, "spec", "externalTrafficPolicy"), "Local", f"{name}: Service externalTrafficPolicy Local")
    t.eq(dig(svc, "spec", "selector"), dep["spec"]["selector"]["matchLabels"], f"{name}: Service selects the pods")
# H11: no hostPort / hostNetwork in any collector pod. Pod Security baseline and restricted forbid them and the
# chart's namespace is restricted: a hostPort goflow2 was admitted to NO pod on the lab (docs/benchmarks/k8s-collector-placement.md)
for name, wl in (("default", dep), ("daemonset", ds)):
    pod = wl["spec"]["template"]["spec"]
    t.ok(not pod.get("hostNetwork"), f"{name}: collector pod has no hostNetwork")
    for c in pod["containers"]:
        t.ok(all("hostPort" not in p for p in c.get("ports", [])), f"{name}: collector container {c['name']} has no hostPort")
# MetalLB recipe: class + pinned VIP rendered on the Service, externalTrafficPolicy Local kept
if t.ok("goflow2-metallb" in t.cases(), "values case goflow2-metallb was rendered"):
    ms = t.one(t.load("goflow2-metallb"), "Service", NAME)
    t.eq(dig(ms, "spec", "type"), "LoadBalancer", "metallb: Service type")
    t.eq(dig(ms, "spec", "loadBalancerClass"), "metallb", "metallb: loadBalancerClass")
    t.eq(dig(ms, "metadata", "annotations", "metallb.io/loadBalancerIPs"), "192.0.2.10", "metallb: VIP annotation")
    t.eq(dig(ms, "spec", "externalTrafficPolicy"), "Local", "metallb: externalTrafficPolicy Local kept")
t.done()
