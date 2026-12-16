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

udp = t.one(docs, "PodMonitor", "sanzu-goflow2-udp")
t.eq(dig(udp, "spec", "selector", "matchLabels"),
     dig(t.one(docs, "Deployment", "sanzu-goflow2"), "spec", "selector", "matchLabels"),
     "[ha] goflow2-udp PodMonitor selects the goflow2 pods")
t.eq(dig(udp, "spec", "namespaceSelector", "matchNames"), ["sanzu"], "[ha] goflow2-udp namespace")
t.eq(dig(udp, "spec", "podMetricsEndpoints", 0, "port"), "udp-metrics", "[ha] goflow2-udp port")
t.eq(dig(udp, "spec", "podMetricsEndpoints", 0, "path"), "/metrics", "[ha] goflow2-udp path")
off = t.load("udp-metrics-off")
t.ok(t.all(off, "ServiceMonitor", "sanzu-goflow2"), "[udp-metrics-off] monitoring is on")
t.eq(t.all(off, "PodMonitor", "sanzu-goflow2-udp"), [], "[udp-metrics-off] no goflow2-udp PodMonitor")

# The repo's rule files (prometheus/rules/*.yaml, via the files/prometheus symlink): one
# PrometheusRule each, groups identical to the file (parsed with the pinned helm, no PyYAML).
def yaml_file(path):
    out = os.path.join(tempfile.mkdtemp(prefix="sanzu-y2j-"), "o.json")
    subprocess.run([os.path.join(lib.ROOT, "tests/helm/yaml2json.sh"), path, out], check=True)
    with open(out) as f:
        d = json.load(f)["docs"]
    shutil.rmtree(os.path.dirname(out), ignore_errors=True)
    return d[0] if d else {}

rules_src = os.path.join(lib.ROOT, "prometheus/rules")
repo_rules = sorted(f for f in os.listdir(rules_src) if f.endswith((".yml", ".yaml"))) if os.path.isdir(rules_src) else []
t.ok(repo_rules, "[ha] repo has prometheus/rules/*.yaml")
want_names = sorted(["sanzu-extra"] + ["sanzu-" + f.rsplit(".", 1)[0].lower() for f in repo_rules])
rules = t.all(docs, "PrometheusRule")
t.eq(sorted(r["metadata"]["name"] for r in rules), want_names, "[ha] one PrometheusRule per repo rule file + extra")
for f in repo_rules:
    pr = t.one(docs, "PrometheusRule", "sanzu-" + f.rsplit(".", 1)[0].lower())
    t.eq(dig(pr, "spec", "groups"), yaml_file(os.path.join(rules_src, f)).get("groups"),
         f"[ha] PrometheusRule from {f} has the file's groups")

# Job labels follow the Docker scrape config, so rule selectors like job="connect" match.
prom = yaml_file(os.path.join(lib.ROOT, "prometheus/prometheus.yaml"))
docker_jobs = {j["job_name"]: j for j in prom.get("scrape_configs", [])}
def jobs_of(obj, key):
    return [dig(ep, "relabelings", 0, "replacement") for ep in dig(obj, "spec", key, default=[])]
for kind, name, key, want in (("ServiceMonitor", "sanzu-goflow2", "endpoints", ["goflow2"]),
                              ("ServiceMonitor", "sanzu-connect", "endpoints", ["connect"]),
                              ("PodMonitor", "sanzu-clickhouse", "podMetricsEndpoints", ["clickhouse", "clickhouse-tables", "clickhouse-exporters", "clickhouse-rollup-reconcile", "clickhouse-provenance"]),
                              ("PodMonitor", "sanzu-goflow2-udp", "podMetricsEndpoints", ["goflow2-udp"]),
                              ("PodMonitor", "sanzu-kafka-exporter", "podMetricsEndpoints", ["kafka"])):
    t.eq(jobs_of(t.one(docs, kind, name), key), want, f"[ha] {name} job labels")
    for j in want:
        t.ok(j in docker_jobs, f"[ha] job {j} exists in prometheus/prometheus.yaml")
tables = dig(t.one(docs, "PodMonitor", "sanzu-clickhouse"), "spec", "podMetricsEndpoints", 1, default={})
t.eq(tables.get("params"), dig(docker_jobs, "clickhouse-tables", "params"), "[ha] clickhouse-tables query = Docker's")
t.eq((tables.get("port"), tables.get("scheme")), ("https", "https"), "[ha] clickhouse-tables over HTTPS")
t.eq(dig(tables, "basicAuth", "password", "key"), "metrics-password", "[ha] clickhouse-tables as sanzu_metrics, not the Grafana reader")
t.eq(dig(t.one(docs, "Secret", "sanzu-clickhouse-metrics-user"), "stringData", "username"), "sanzu_metrics",
     "[ha] clickhouse-tables username sanzu_metrics")
t.eq(dig(docker_jobs, "clickhouse-tables", "basic_auth", "username"), "sanzu_metrics", "Docker clickhouse-tables as sanzu_metrics")
exporters = dig(t.one(docs, "PodMonitor", "sanzu-clickhouse"), "spec", "podMetricsEndpoints", 2, default={})
t.eq(exporters.get("params"), dig(docker_jobs, "clickhouse-exporters", "params"), "[ha] clickhouse-exporters query = Docker's")
t.eq((exporters.get("port"), exporters.get("scheme")), ("https", "https"), "[ha] clickhouse-exporters over HTTPS")
t.eq((dig(exporters, "basicAuth", "username", "name"), dig(exporters, "basicAuth", "username", "key")),
     ("sanzu-clickhouse-metrics-user", "username"), "[ha] clickhouse-exporters username from the sanzu_metrics Secret")
t.eq(dig(exporters, "basicAuth", "password", "key"), "metrics-password", "[ha] clickhouse-exporters as sanzu_metrics, not the Grafana reader")
t.eq(dig(exporters, "relabelings", 1, "regex"), "0;0", "[ha] clickhouse-exporters scrapes one pod (shard 0, replica 0)")
t.eq(dig(docker_jobs, "clickhouse-exporters", "basic_auth", "username"), "sanzu_metrics",
     "Docker clickhouse-exporters as sanzu_metrics, not the passwordless default user")
recon = dig(t.one(docs, "PodMonitor", "sanzu-clickhouse"), "spec", "podMetricsEndpoints", 3, default={})
t.eq(recon.get("params"), dig(docker_jobs, "clickhouse-rollup-reconcile", "params"), "[ha] clickhouse-rollup-reconcile query = Docker's")
t.ok("sanzu.rollup_reconcile" in str(recon.get("params")), "[ha] clickhouse-rollup-reconcile reads sanzu.rollup_reconcile")
t.eq((recon.get("port"), recon.get("scheme")), ("https", "https"), "[ha] clickhouse-rollup-reconcile over HTTPS")
t.eq((dig(recon, "basicAuth", "username", "name"), dig(recon, "basicAuth", "password", "key")),
     ("sanzu-clickhouse-metrics-user", "metrics-password"), "[ha] clickhouse-rollup-reconcile as sanzu_metrics")
t.eq([r.get("action") for r in recon.get("relabelings", [])], ["replace"],
     "[ha] clickhouse-rollup-reconcile scrapes every replica (the result table is not replicated)")
t.eq(sorted(str(tg) for sc in dig(docker_jobs, "clickhouse-rollup-reconcile", "static_configs", default=[]) for tg in sc["targets"]),
     ["clickhouse-01:8123", "clickhouse-02:8123"], "Docker clickhouse-rollup-reconcile scrapes both replicas")
prov = dig(t.one(docs, "PodMonitor", "sanzu-clickhouse"), "spec", "podMetricsEndpoints", 4, default={})
t.eq(prov.get("params"), dig(docker_jobs, "clickhouse-provenance", "params"), "[ha] clickhouse-provenance query = Docker's")
t.ok("sanzu.provenance_check" in str(prov.get("params")), "[ha] clickhouse-provenance reads sanzu.provenance_check")
t.ok("sanzu.provenance_cross_shard" in str(prov.get("params")), "[ha] clickhouse-provenance reads sanzu.provenance_cross_shard")
t.eq((prov.get("port"), prov.get("scheme")), ("https", "https"), "[ha] clickhouse-provenance over HTTPS")
t.eq((dig(prov, "basicAuth", "username", "name"), dig(prov, "basicAuth", "password", "key")),
     ("sanzu-clickhouse-metrics-user", "metrics-password"), "[ha] clickhouse-provenance as sanzu_metrics")
t.eq([r.get("action") for r in prov.get("relabelings", [])], ["replace"],
     "[ha] clickhouse-provenance scrapes every replica (the result table is not replicated)")
t.eq(sorted(str(tg) for sc in dig(docker_jobs, "clickhouse-provenance", "static_configs", default=[]) for tg in sc["targets"]),
     ["clickhouse-01:8123", "clickhouse-02:8123"], "Docker clickhouse-provenance scrapes both replicas")
# Every Docker job that queries ClickHouse over HTTP authenticates (no passwordless default user).
for name, job in docker_jobs.items():
    if any(str(tg).endswith(":8123") for sc in job.get("static_configs", []) for tg in sc.get("targets", [])):
        t.eq(dig(job, "basic_auth", "username"), "sanzu_metrics", f"Docker {name}: ClickHouse scrape as sanzu_metrics")
genv = {e["name"]: e.get("value") for e in dig(t.one(docs, "Deployment", "sanzu-grafana"), "spec", "template", "spec", "containers", 0, "env", default=[])}
t.ok(genv.get("SANZU_PROMETHEUS_URL", "").startswith("http"), "[ha] Grafana SANZU_PROMETHEUS_URL set")
t.eq(dig(t.one(docs, "PrometheusRule", "sanzu-extra"), "spec", "groups", 0, "rules", 0, "alert"),
     "SanzuTestAlert", "[ha] extraGroups rendered")

# monitoring-kafka-off: Kafka JMX metrics + exporter off -> no Kafka PodMonitors; rules off
mk = t.load("monitoring-kafka-off")
got = sorted((d["kind"], d["metadata"]["name"]) for d in mk if d.get("apiVersion") == GROUP)
t.eq(got, [("PodMonitor", "sanzu-clickhouse"), ("PodMonitor", "sanzu-clickhouse-ops"), ("PodMonitor", "sanzu-goflow2-udp"), ("PodMonitor", "sanzu-keeper"), ("ServiceMonitor", "sanzu-connect"), ("ServiceMonitor", "sanzu-goflow2")],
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
    os.makedirs(rules_dir, exist_ok=True)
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
            t.ok("sanzu-test" in names, "[rule-file] fixture PrometheusRule rendered")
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

# monitoring.clusterCIDRs (H11 part D): the Helm exporters query is Docker's with the empty CIDR list
# filled in, and nothing else changed
EMPTY = "CAST([], 'Array(String)')"
dq = dig(docker_jobs, "clickhouse-exporters", "params", "query", 0, default="")
t.ok(EMPTY in dq and "sanzu_exporter_unknown_flows" in dq, "Docker exporters query has sanzu_exporter_unknown_flows and the empty CIDR literal")
cq = dig(t.one(t.load("monitoring-cluster-cidrs"), "PodMonitor", "sanzu-clickhouse"), "spec", "podMetricsEndpoints", 2, "params", "query", 0, default="")
t.eq(cq, dq.replace(EMPTY, "['10.42.0.0/16','10.43.0.0/16']"), "[cidrs] exporters query = Docker's with the cluster CIDRs filled in")
t.ok(EMPTY not in cq, "[cidrs] no empty CIDR literal left")

t.done()
