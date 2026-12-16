"""deploy/helm/examples/production-values.yaml, rendered by tests/helm/run.sh step 2b (with the file's own
documented pull secret active: render dir examples/example-production-values.json), checked as a
production install:

- every container (init containers too) of every Deployment/Job/CronJob and of the ClickHouse and Keeper pod
  templates and the Kafka node pool has requests (cpu, memory) and a memory limit. A CPU limit is
  deliberately not required: the chart sets none (it would throttle Connect below its request).
  Not covered, because the chart sets nothing there and does not add a value for it: the Strimzi
  entity operator and Kafka Exporter containers (the operator's defaults apply).
- no image is untagged or :latest
- PodDisruptionBudgets for goflow2 and Connect (the ClickHouse, Keeper and Kafka PDBs come from the operators)
- ServiceMonitors / PodMonitors and PrometheusRules rendered, all carrying monitoring.labels
- backup CronJob rendered
- Grafana: Ingress with TLS, ClusterIP Service without a nodePort, hosted at the Ingress host
- replicas: goflow2 / Connect >= 2, ClickHouse >= 2 replicas per shard and >= 2 shards, Keeper 3, Kafka 3, topics RF 3
- exactly-once delivery, Connect replicas <= flows-raw partitions
- Kafka retention + one segment + 24 h below the sink's age limit of 312 h (the chart refuses otherwise: re-checked on the render)
- Connect enrichment data is a dataVolume, not the sample data
"""
import os

import lib
from lib import dig

t = lib.Checks()
CASE = "examples/example-production-values"
path = os.path.join(t.dir, CASE + ".json")
if not t.ok(os.path.exists(path), f"{CASE}.json not rendered (deploy/helm/examples/production-values.yaml)"):
    t.done()
docs = t.load(CASE)

POD_KINDS = {"Deployment": ("spec", "template", "spec"), "Job": ("spec", "template", "spec"),
             "CronJob": ("spec", "jobTemplate", "spec", "template", "spec")}


def pod_specs():
    for d in docs:
        k, name = d.get("kind"), f'{d.get("kind")}/{dig(d, "metadata", "name")}'
        if k in POD_KINDS:
            yield name, dig(d, *POD_KINDS[k], default={})
        elif k in ("ClickHouseInstallation", "ClickHouseKeeperInstallation"):
            for pt in dig(d, "spec", "templates", "podTemplates", default=[]):
                yield f'{name} {pt.get("name")}', pt.get("spec", {})


def check_resources(label, c):
    r = c.get("resources") or {}
    t.ok(dig(r, "requests", "cpu"), f"{label}: no cpu request")
    t.ok(dig(r, "requests", "memory"), f"{label}: no memory request")
    t.ok(dig(r, "limits", "memory"), f"{label}: no memory limit")


n = 0
for name, ps in pod_specs():
    for c in (ps.get("containers") or []) + (ps.get("initContainers") or []):
        n += 1
        check_resources(f'{name} container {c.get("name")}', c)
        img = c.get("image", "")
        tag = img.rsplit(":", 1)[1] if ":" in img.rsplit("/", 1)[-1] else ""
        t.ok(tag and tag != "latest", f'{name} container {c.get("name")}: image {img!r} is not pinned to a tag')
t.ok(n >= 8, f"only {n} containers found: the render lost components")
for pool in t.all(docs, "KafkaNodePool"):
    check_resources(f'KafkaNodePool/{dig(pool, "metadata", "name")}', pool.get("spec", {}))

# PDBs for the Deployments the chart renders them for
pdb_for = {dig(p, "spec", "selector", "matchLabels", "app.kubernetes.io/component"): p for p in t.all(docs, "PodDisruptionBudget")}
for comp in ("goflow2", "connect"):
    pdb = pdb_for.get(comp)
    if t.ok(pdb, f"no PodDisruptionBudget for {comp}"):
        t.ok(dig(pdb, "spec", "maxUnavailable") == 1 or dig(pdb, "spec", "minAvailable"), f"{comp} PDB allows no limit")

# monitoring
sms = t.all(docs, "ServiceMonitor") + t.all(docs, "PodMonitor")
rules = t.all(docs, "PrometheusRule")
t.ok(sms, "no ServiceMonitor / PodMonitor rendered (monitoring.serviceMonitors.enabled)")
t.ok(rules, "no PrometheusRule rendered (monitoring.prometheusRules.enabled)")
t.ok(len(t.all(docs, "ServiceMonitor")) >= 2, "ServiceMonitors for goflow2 and Connect expected")
for d in sms + rules:
    t.eq(dig(d, "metadata", "labels", "release"), "kube-prometheus-stack",
         f'{d["kind"]}/{dig(d, "metadata", "name")}: monitoring.labels')
alerts = {r.get("alert") for d in rules for g in dig(d, "spec", "groups", default=[]) for r in g.get("rules", []) if r.get("alert")}
t.ok(len(alerts) >= 10, f"only {len(alerts)} alerts rendered")

# backup
cj = t.all(docs, "CronJob")
t.ok(any("backup" in dig(c, "metadata", "name", default="") for c in cj), "no backup CronJob rendered")

# Grafana
ing = t.one(docs, "Ingress")
t.ok(dig(ing, "spec", "tls", 0, "secretName"), "Grafana Ingress has no TLS secret")
host = dig(ing, "spec", "rules", 0, "host")
t.ok(host, "Grafana Ingress has no host")
t.eq(dig(ing, "spec", "tls", 0, "hosts"), [host], "Ingress TLS host = rule host")
gsvc = t.one(docs, "Service", "sanzu-grafana")
t.eq(dig(gsvc, "spec", "type"), "ClusterIP", "Grafana Service type (no NodePort in production)")
t.ok(not any(p.get("nodePort") for p in dig(gsvc, "spec", "ports", default=[])), "Grafana Service pins a nodePort")
gdep = t.one(docs, "Deployment", "sanzu-grafana")
genv = {e["name"]: e.get("value") for c in dig(gdep, "spec", "template", "spec", "containers", default=[]) for e in c.get("env", [])}
t.eq(genv.get("GF_SERVER_ROOT_URL"), f"https://{host}/", "GF_SERVER_ROOT_URL")

# replicas
dep = lambda n: t.one(docs, "Deployment", n)
for comp in ("sanzu-goflow2", "sanzu-connect"):
    t.ok((dig(dep(comp), "spec", "replicas") or 0) >= 2, f"{comp}: fewer than 2 replicas")
chi = t.one(docs, "ClickHouseInstallation")
lay = dig(chi, "spec", "configuration", "clusters", 0, "layout", default={})
t.ok(lay.get("replicasCount", 0) >= 2, "ClickHouse: fewer than 2 replicas per shard")
t.ok(lay.get("shardsCount", 0) >= 2, "ClickHouse: fewer than 2 shards (the sizing assumes 2)")
chk = t.one(docs, "ClickHouseKeeperInstallation")
t.eq(dig(chk, "spec", "configuration", "clusters", 0, "layout", "replicasCount"), 3, "Keeper replicas")
pool = t.one(docs, "KafkaNodePool")
t.ok(dig(pool, "spec", "replicas", default=0) >= 3, "Kafka: fewer than 3 nodes")
for tp in t.all(docs, "KafkaTopic"):
    t.ok(dig(tp, "spec", "replicas", default=0) >= 3, f'KafkaTopic {tp["spec"].get("topicName")}: replication factor < 3')
    t.ok(dig(tp, "spec", "config", "min.insync.replicas", default=0) >= 2, f'KafkaTopic {tp["spec"].get("topicName")}: min.insync.replicas < 2')

# exactly-once, partitions, retention
connect = dep("sanzu-connect")
cc = dig(connect, "spec", "template", "spec", "containers", 0, default={})
t.ok("/connect/pipeline.yaml" in (cc.get("args") or []), "Connect does not run the exactly-once pipeline (/connect/pipeline.yaml)")
cenv = {e["name"] for e in cc.get("env", [])}
t.ok("CONNECT_SINK_MAX_ROWS" in cenv, "Connect has no sink settings (exactly-once)")
raw = next((tp for tp in t.all(docs, "KafkaTopic") if dig(tp, "spec", "topicName") == "flows-raw"), None)
if t.ok(raw, "no flows-raw KafkaTopic"):
    t.ok(dig(connect, "spec", "replicas") <= dig(raw, "spec", "partitions"), "Connect replicas exceed flows-raw partitions")
    ret_h = dig(raw, "spec", "config", "retention.ms", default=0) / 3600000
    t.ok(ret_h > 0 and ret_h + 6 + 24 < 15 * 24 - 48, f"flows-raw retention {ret_h} h + a segment of 6 h + 24 h must stay below the sink's age limit (312 h)")
vols = dig(connect, "spec", "template", "spec", "volumes", default=[])
data = [v for v in vols if v.get("name") == "data"]
t.ok(data and "persistentVolumeClaim" in data[0], "Connect enrichment data is not a dataVolume (sample data must not run in production)")
cms = [d for d in t.all(docs, "ConfigMap") if "sample" in dig(d, "metadata", "name", default="")]
t.ok(not cms, "sample enrichment data ConfigMap rendered")

t.done()
