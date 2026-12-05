"""Monitoring hooks contract (PRD M1, M2) on the rendered chart.

default: no monitoring.coreos.com objects (the CRDs may be absent).
ha: ServiceMonitors for goflow2 (port metrics) and Connect (port http) selecting the
sanzu.io/metrics Services; PodMonitors for ClickHouse (:9363), Kafka brokers and the Kafka
Exporter (tcp-prometheus); PrometheusRule <fullname>-extra; all carry monitoring.labels.
Rule files: copies the chart (following the files/ symlinks) to a temp dir, adds
files/prometheus/rules/test.yml, renders it and checks the PrometheusRule (and kubeconform).
"""
import json
import os
import shutil
import subprocess
import tempfile

import lib
from lib import dig

t = lib.Checks()
GROUP = "monitoring.coreos.com/v1"
RELEASE = {"release": "kube-prometheus-stack"}

t.eq([d["kind"] for d in t.load("default") if d.get("apiVersion") == GROUP], [], "[default] no monitoring objects")

docs = t.load("ha")
mon = [d for d in docs if d.get("apiVersion") == GROUP]
for d in mon:
    labels = dig(d, "metadata", "labels", default={})
    t.ok(RELEASE.items() <= labels.items(), f"[ha] {d['kind']} {d['metadata']['name']} has monitoring.labels")
    t.eq(labels.get("app.kubernetes.io/instance"), "sanzu", f"[ha] {d['metadata']['name']} instance label")

for comp, port in (("goflow2", "metrics"), ("connect", "http")):
    sm = t.one(docs, "ServiceMonitor", f"sanzu-{comp}")
    t.eq(dig(sm, "spec", "selector", "matchLabels"),
         {"sanzu.io/metrics": "true", "app.kubernetes.io/instance": "sanzu", "app.kubernetes.io/component": comp},
         f"[ha] ServiceMonitor {comp} selector")
    t.eq(dig(sm, "spec", "endpoints", 0, "port"), port, f"[ha] ServiceMonitor {comp} port")
    t.eq(dig(sm, "spec", "endpoints", 0, "path"), "/metrics", f"[ha] ServiceMonitor {comp} path")
    t.eq(dig(sm, "spec", "namespaceSelector", "matchNames"), ["sanzu"], f"[ha] ServiceMonitor {comp} namespace")

ch = t.one(docs, "PodMonitor", "sanzu-clickhouse")
t.eq(dig(ch, "spec", "selector", "matchLabels"), {"clickhouse.altinity.com/chi": "sanzu"}, "[ha] ClickHouse PodMonitor selector")
ep = dig(ch, "spec", "podMetricsEndpoints", 0, default={})
t.eq(ep.get("path"), "/metrics", "[ha] ClickHouse metrics path")
t.eq(ep.get("port"), "metrics", "[ha] ClickHouse scraped on the declared metrics port")
chi = t.one(docs, "ClickHouseInstallation", "sanzu")
cports = {p["name"]: p["containerPort"] for p in dig(chi, "spec", "templates", "podTemplates", 0, "spec", "containers", 0, "ports", default=[])}
t.eq(cports.get("metrics"), 9363, "[ha] CHI declares metrics port 9363")
kp = t.one(docs, "PodMonitor", "sanzu-keeper")
t.eq(dig(kp, "spec", "selector", "matchLabels"), {"clickhouse-keeper.altinity.com/chk": "sanzu-keeper"}, "[ha] Keeper PodMonitor selector")
t.eq(dig(kp, "spec", "podMetricsEndpoints", 0, "port"), "metrics", "[ha] Keeper metrics port")

kb = t.one(docs, "PodMonitor", "sanzu-kafka")
t.eq(dig(kb, "spec", "selector", "matchLabels"),
     {"strimzi.io/cluster": "sanzu-kafka", "strimzi.io/kind": "Kafka", "strimzi.io/component-type": "kafka"},
     "[ha] Kafka broker PodMonitor selector")
t.eq(dig(kb, "spec", "podMetricsEndpoints", 0, "port"), "tcp-prometheus", "[ha] Kafka broker port")
ke = t.one(docs, "PodMonitor", "sanzu-kafka-exporter")
t.eq(dig(ke, "spec", "selector", "matchLabels"),
     {"strimzi.io/cluster": "sanzu-kafka", "strimzi.io/name": "sanzu-kafka-kafka-exporter"},
     "[ha] Kafka Exporter PodMonitor selector")
t.eq(dig(ke, "spec", "podMetricsEndpoints", 0, "port"), "tcp-prometheus", "[ha] Kafka Exporter port")

rules = t.all(docs, "PrometheusRule")
t.eq([r["metadata"]["name"] for r in rules], ["sanzu-extra"], "[ha] only the extra PrometheusRule (no rule files yet)")
t.eq(dig(t.one(docs, "PrometheusRule", "sanzu-extra"), "spec", "groups", 0, "rules", 0, "alert"),
     "SanzuTestAlert", "[ha] extraGroups rendered")

# monitoring-kafka-off: Kafka JMX metrics + exporter off -> no Kafka PodMonitors; rules off
mk = t.load("monitoring-kafka-off")
got = sorted((d["kind"], d["metadata"]["name"]) for d in mk if d.get("apiVersion") == GROUP)
t.eq(got, [("PodMonitor", "sanzu-clickhouse"), ("PodMonitor", "sanzu-keeper"), ("ServiceMonitor", "sanzu-connect"), ("ServiceMonitor", "sanzu-goflow2")],
     "[monitoring-kafka-off] monitoring objects")
t.eq(dig(t.one(mk, "ServiceMonitor", "sanzu-goflow2"), "spec", "endpoints", 0, "interval"), "15s",
     "[monitoring-kafka-off] interval from values")

# ---- rule files: files/prometheus/rules/*.yml -> one PrometheusRule each (temp chart copy)
FIXTURE = """# fixture rule file (standard Prometheus format)
groups:
  - name: sanzu-fixture
    rules:
      - alert: SanzuFixtureDown
        expr: up{job="sanzu"} == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "{{ $labels.instance }} is down"
"""
tmp = tempfile.mkdtemp(prefix="sanzu-rules-")
try:
    chart = os.path.join(tmp, "sanzu")
    shutil.copytree(os.path.join(lib.ROOT, "deploy/helm/sanzu"), chart, symlinks=False)  # = cp -rL
    rules_dir = os.path.join(chart, "files/prometheus/rules")
    os.makedirs(rules_dir)
    with open(os.path.join(rules_dir, "test.yml"), "w") as f:
        f.write(FIXTURE)
    with open(os.path.join(rules_dir, "notes.txt"), "w") as f:
        f.write("not a rule file\n")
    out = os.path.join(tmp, "out.yaml")
    r = subprocess.run(["helm", "template", "sanzu", chart, "--namespace", "sanzu",
                        "-f", os.path.join(lib.ROOT, "tests/helm/values/ha.yaml")],
                       capture_output=True, text=True)
    if t.ok(r.returncode == 0, f"[rule-file] helm template failed: {r.stderr[-2000:]}"):
        with open(out, "w") as f:
            f.write(r.stdout)
        cache = os.environ.get("HELM_SCHEMA_CACHE", os.path.join(lib.ROOT, "tests/helm/.cache"))
        kc = subprocess.run(["kubeconform", "-strict", "-summary=false", "-kubernetes-version", "1.35.0",
                             "-cache", os.path.join(cache, "kubeconform"), "-schema-location", "default",
                             "-schema-location", cache + "/crds/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json",
                             out], capture_output=True, text=True)
        t.ok(kc.returncode == 0, f"[rule-file] kubeconform: {kc.stdout}{kc.stderr}")
        js = subprocess.run([os.path.join(lib.ROOT, "tests/helm/yaml2json.sh"), out, out + ".json"],
                            capture_output=True, text=True)
        if t.ok(js.returncode == 0, f"[rule-file] yaml2json: {js.stderr}"):
            with open(out + ".json") as f:
                rdocs = json.load(f)["docs"]
            names = sorted(d["metadata"]["name"] for d in rdocs if d.get("kind") == "PrometheusRule")
            t.eq(names, ["sanzu-extra", "sanzu-test"], "[rule-file] PrometheusRules")
            pr = t.one(rdocs, "PrometheusRule", "sanzu-test")
            t.ok(RELEASE.items() <= dig(pr, "metadata", "labels", default={}).items(), "[rule-file] labels")
            rule = dig(pr, "spec", "groups", 0, "rules", 0, default={})
            t.eq(dig(pr, "spec", "groups", 0, "name"), "sanzu-fixture", "[rule-file] group name")
            t.eq(rule.get("alert"), "SanzuFixtureDown", "[rule-file] alert")
            t.eq(rule.get("expr"), 'up{job="sanzu"} == 0', "[rule-file] expr")
            t.eq(dig(rule, "annotations", "summary"), "{{ $labels.instance }} is down",
                 "[rule-file] annotation kept verbatim (not templated by Helm)")
finally:
    shutil.rmtree(tmp, ignore_errors=True)

t.done()
