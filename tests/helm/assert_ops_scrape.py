"""Operations scrape jobs: the chart's monitors and the Docker/Kubernetes parity they rely on.

ha: PodMonitor sanzu-clickhouse-ops runs the Docker job's system.parts query (read from
prometheus/scrape.d/ops.yaml) on the ClickHouse pods over HTTPS as sanzu_metrics, with job
clickhouse-ops; the broker and Keeper monitors use the Docker job names kafka-broker and keeper.
default: no PodMonitor (serviceMonitors off). ops-disabled (monitors on, ops rules and dashboard
off): no clickhouse-ops PodMonitor; ops-rules-only and ops-dashboard-only: it stays.
The Docker broker's JMX rules (deploy/docker/kafka-jmx.yaml) equal the chart's Strimzi rules, so
both give the same kafka_* metric names. Keeper exports its metrics on both.
"""
import json
import os
import shutil
import subprocess
import tempfile

import lib
from lib import dig

t = lib.Checks()


def yaml_text(text):
    """Parse one YAML document with the pinned helm (no PyYAML)."""
    d = tempfile.mkdtemp(prefix="sanzu-y2j-")
    try:
        src, out = os.path.join(d, "i.yaml"), os.path.join(d, "o.json")
        with open(src, "w") as f:
            f.write(text)
        subprocess.run([os.path.join(lib.ROOT, "tests/helm/yaml2json.sh"), src, out], check=True)
        with open(out) as f:
            docs = json.load(f)["docs"]
        return docs[0] if docs else {}
    finally:
        shutil.rmtree(d, ignore_errors=True)


jobs = {j["job_name"]: j for j in
        yaml_text(lib.repo_file("prometheus/scrape.d/ops.yaml").decode()).get("scrape_configs", [])}
t.eq(sorted(jobs), ["clickhouse-ops", "kafka-broker", "kafka-disk", "keeper"], "jobs in scrape.d/ops.yaml")
t.eq(dig(jobs, "clickhouse-ops", "basic_auth", "username"), "sanzu_metrics", "Docker clickhouse-ops user")

docs = t.load("ha")
pm = t.one(docs, "PodMonitor", "sanzu-clickhouse-ops")
t.eq(dig(pm, "metadata", "labels", "release"), "kube-prometheus-stack", "[ha] monitoring.labels")
t.eq(dig(pm, "spec", "selector", "matchLabels"), {"clickhouse.altinity.com/chi": "sanzu"}, "[ha] selector")
t.eq(dig(pm, "spec", "namespaceSelector", "matchNames"), ["sanzu"], "[ha] namespace")
ep = dig(pm, "spec", "podMetricsEndpoints", 0, default={})
t.eq((ep.get("port"), ep.get("scheme"), ep.get("path")), ("https", "https", "/"), "[ha] HTTPS endpoint")
t.eq(ep.get("params"), dig(jobs, "clickhouse-ops", "params"), "[ha] query = the Docker job's")
t.eq(dig(ep, "basicAuth", "username", "name"), "sanzu-clickhouse-metrics-user", "[ha] sanzu_metrics user")
t.eq(dig(ep, "basicAuth", "password", "key"), "metrics-password", "[ha] sanzu_metrics password")
t.eq(dig(ep, "tlsConfig", "ca", "secret", "key"), "ca.crt", "[ha] CA verified")
t.eq(dig(ep, "relabelings", 0, "replacement"), "clickhouse-ops", "[ha] job label")
for name, job in (("sanzu-kafka", "kafka-broker"), ("sanzu-keeper", "keeper")):
    got = dig(t.one(docs, "PodMonitor", name), "spec", "podMetricsEndpoints", 0, "relabelings", 0, "replacement")
    t.eq(got, job, f"[ha] {name} job label equals the Docker job")
t.eq(t.all(t.load("default"), "PodMonitor", "sanzu-clickhouse-ops"), [], "[default] no PodMonitor")
# Monitors on: the PodMonitor follows the ops toggles (rules OR dashboard), so with both off the
# system.parts query does not run on the ClickHouse pods. Each toggle alone keeps it.
t.eq(t.all(t.load("ops-disabled"), "PodMonitor", "sanzu-clickhouse-ops"), [],
     "[ops-disabled] no clickhouse-ops PodMonitor with the ops rules and dashboard off")
t.ok(t.all(t.load("ops-disabled"), "PodMonitor", "sanzu-clickhouse"),
     "[ops-disabled] the other ClickHouse PodMonitor stays")
for case in ("ops-rules-only", "ops-dashboard-only"):
    t.eq(len(t.all(t.load(case), "PodMonitor", "sanzu-clickhouse-ops")), 1, f"[{case}] clickhouse-ops PodMonitor kept")

# Same JMX rules on Docker and Kubernetes.
cms = [c for c in t.all(docs, "ConfigMap")
       if any("kafka.server<type=" in v for v in (c.get("data") or {}).values())]
if t.eq(len(cms), 1, "[ha] one Kafka JMX rules ConfigMap"):
    chart_rules = yaml_text(next(iter(cms[0]["data"].values())))
    docker_rules = yaml_text(lib.repo_file("deploy/docker/kafka-jmx.yaml").decode())
    t.ok(chart_rules.get("rules"), "chart JMX rules parsed")
    for key in sorted(set(chart_rules) | set(docker_rules)):
        t.ok(chart_rules.get(key) == docker_rules.get(key),
             f"JMX rules differ between deploy/docker/kafka-jmx.yaml and the chart in {key!r}")

# Keeper metrics: the dashboard reads ClickHouseMetrics_Keeper* from job keeper.
docker_keeper = lib.repo_file("clickhouse/config/keeper/keeper_config.xml").decode()
t.ok("<prometheus>" in docker_keeper and "<metrics>true</metrics>" in docker_keeper,
     "Docker Keeper exports metrics")
chk = t.one(docs, "ClickHouseKeeperInstallation")
t.eq(str(dig(chk, "spec", "configuration", "settings", "prometheus/metrics")).lower(), "true",
     "[ha] Kubernetes Keeper exports metrics")

t.done()
