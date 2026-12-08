"""Pod Security Standard "restricted" on every pod the chart renders, in every values case.

Pods checked: Deployments, StatefulSets, DaemonSets, Jobs, CronJobs, the podTemplates of the
Altinity ClickHouseInstallation / ClickHouseKeeperInstallation, and the pod/container templates
of the Strimzi Kafka (entity operator, Kafka exporter) and KafkaNodePool (brokers) CRs.

Rules (https://kubernetes.io/docs/concepts/security/pod-security-standards/#restricted):
no hostNetwork/hostPID/hostIPC/hostPath, not privileged, allowPrivilegeEscalation false,
capabilities drop ALL (add only NET_BIND_SERVICE), runAsNonRoot true and runAsUser != 0,
seccompProfile RuntimeDefault or Localhost (pod or container level).
Chart policy on top: automountServiceAccountToken false on our own workloads (none call the
Kubernetes API), readOnlyRootFilesystem on goflow2 and its udp-metrics sidecar, Connect, Grafana and clickhouse-client pods.
"""
import lib
from lib import dig

t = lib.Checks()

WORKLOADS = ("Deployment", "StatefulSet", "DaemonSet", "Job")
READ_ONLY = {"goflow2", "udp-metrics", "connect", "grafana", "migrate", "wait-for-cluster", "backup"}
SECCOMP_OK = ("RuntimeDefault", "Localhost")


def pods(docs):
    """Yield (label, pod spec, is_own_workload) for every pod spec in the render."""
    for d in docs:
        kind, name = d.get("kind"), dig(d, "metadata", "name")
        if kind in WORKLOADS:
            yield f"{kind}/{name}", dig(d, "spec", "template", "spec") or {}, True
        elif kind == "CronJob":
            yield f"{kind}/{name}", dig(d, "spec", "jobTemplate", "spec", "template", "spec") or {}, True
        elif kind in ("ClickHouseInstallation", "ClickHouseKeeperInstallation"):
            for pt in dig(d, "spec", "templates", "podTemplates", default=[]):
                yield f"{kind}/{name} podTemplate {pt.get('name')}", pt.get("spec") or {}, False
        elif kind == "KafkaNodePool":
            tpl = dig(d, "spec", "template", default={})
            yield f"{kind}/{name}", strimzi_pod(tpl, {"kafka": "kafkaContainer"}), False
        elif kind == "Kafka":
            eo = dig(d, "spec", "entityOperator", "template")
            if dig(d, "spec", "entityOperator") is not None:
                yield f"{kind}/{name} entityOperator", strimzi_pod(eo or {}, {
                    "topic-operator": "topicOperatorContainer",
                    "user-operator": "userOperatorContainer"}), False
            if dig(d, "spec", "kafkaExporter") is not None:
                ke = dig(d, "spec", "kafkaExporter", "template", default={})
                yield f"{kind}/{name} kafkaExporter", strimzi_pod(ke, {"kafka-exporter": "container"}), False


def strimzi_pod(tpl, containers):
    """Strimzi CR template -> pod-spec-shaped dict (template.pod + template.<container>)."""
    pod = dict(tpl.get("pod") or {})
    pod["containers"] = [{"name": n, "securityContext": dig(tpl, key, "securityContext", default={})}
                         for n, key in containers.items()]
    return pod


def check(label, spec, own):
    psc = spec.get("securityContext") or {}
    for f in ("hostNetwork", "hostPID", "hostIPC"):
        t.ok(not spec.get(f), f"{label}: {f} set")
    for v in spec.get("volumes") or []:
        t.ok("hostPath" not in v, f"{label}: hostPath volume {v.get('name')}")
    if own:
        t.eq(spec.get("automountServiceAccountToken"), False, f"{label}: automountServiceAccountToken")
    cs = (spec.get("initContainers") or []) + (spec.get("containers") or [])
    t.ok(cs, f"{label}: no containers")
    for c in cs:
        csc = c.get("securityContext") or {}
        cl = f"{label} container {c.get('name')}"
        eff = lambda k: csc[k] if k in csc else psc.get(k)
        t.ok(not csc.get("privileged"), f"{cl}: privileged")
        t.eq(csc.get("allowPrivilegeEscalation"), False, f"{cl}: allowPrivilegeEscalation")
        caps = csc.get("capabilities") or {}
        t.ok("ALL" in (caps.get("drop") or []), f"{cl}: capabilities.drop lacks ALL (got {caps.get('drop')})")
        extra = set(caps.get("add") or []) - {"NET_BIND_SERVICE"}
        t.ok(not extra, f"{cl}: capabilities.add {sorted(extra)}")
        t.eq(eff("runAsNonRoot"), True, f"{cl}: runAsNonRoot")
        t.ok(eff("runAsUser") != 0, f"{cl}: runAsUser 0")
        t.ok((eff("seccompProfile") or {}).get("type") in SECCOMP_OK,
             f"{cl}: seccompProfile {eff('seccompProfile')!r}, want RuntimeDefault or Localhost")
        if c.get("name") in READ_ONLY:
            t.eq(csc.get("readOnlyRootFilesystem"), True, f"{cl}: readOnlyRootFilesystem")


for case in t.cases():
    docs = t.load(case)
    seen = set()
    for label, spec, own in pods(docs):
        check(f"[{case}] {label}", spec, own)
        seen.update(c.get("name") for c in spec.get("containers") or [])
    # Guard against the walker silently missing the main workloads.
    for must in ("goflow2", "connect", "kafka"):
        t.ok(must in seen, f"[{case}] no pod with container {must!r} found")
t.done()
