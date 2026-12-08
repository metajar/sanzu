#!/usr/bin/env python3
"""Checks of grafana/dashboards/operations.json ("Sanzu operations", uid sanzu-operations).

Default (offline, no stack): the shared dashboard rules for a Prometheus dashboard ("id": null,
uid, title, tags include sanzu, default range now-1h, no __inputs, every datasource object exactly
{"type": "prometheus", "uid": "prometheus"}; the built-in annotation keeps Grafana's own); unique
panel ids, gridPos without overlap, unique refIds; every query panel has a description with
"Normal:" and "Alert:"; every sanzu:* recording rule and
every Sanzu* alert it names is defined in prometheus/rules/; the REQUIRED panels exist and query
their series; the stat thresholds equal the alert thresholds; the links to Pipeline health and the
runbook; Kubernetes-only series are labelled "Kubernetes only"; "sanzu-connect" appears only as the
consumer group (the Helm chart rewrites that literal to kafka.connectGroup).

--live (stack running; never starts or stops it): every panel expression, with $__rate_interval
set to 1m and $__range to 1h, is run through the Prometheus HTTP API and must return at least one
series, except the expressions listed in OPTIONAL with the reason each may be empty. Retries for up
to WAIT seconds (default 120). VERBOSE=1 prints the optional expressions that returned nothing.

Quiet on success; prints problems and exits 1 otherwise. Env: ENV_FILE (./.env), WAIT, VERBOSE,
DASHBOARD (another file to check, for testing this script).
"""
import glob
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASH = os.environ.get("DASHBOARD") or os.path.join(ROOT, "grafana", "dashboards", "operations.json")
RULES = glob.glob(os.path.join(ROOT, "prometheus", "rules", "*.yaml"))
DS = {"type": "prometheus", "uid": "prometheus"}
BUILTIN_ANNOTATION_DS = {"type": "grafana", "uid": "-- Grafana --"}
UID = "sanzu-operations"
TITLE = "Sanzu operations"
NO_QUERY = {"row", "text"}
LINKS = {"/d/sanzu-pipeline-health",
         "https://github.com/metajar/sanzu/blob/main/docs/operations-runbook.md"}
KUBERNETES_SERIES = re.compile(r"\b(kube_|kubelet_|container_)\w+")
TOP_ROW = "Is the pipeline keeping up?"

# panel title -> series (metric or recording rule names) its queries must use
REQUIRED = {
    "Oldest unconsumed record age": ["sanzu:kafka_lag_seconds:max", "sanzu:kafka_lag_seconds_upper:max"],
    "Keep-up ratio": ["sanzu:kafka_keepup:ratio_rate5m"],
    "Catch-up ETA": ["sanzu:kafka_catchup_seconds:estimate"],
    "Data freshness (age of newest row)": ["sanzu:pipeline_freshness_seconds"],
    "Retention headroom (time left)": ["sanzu:kafka_retention_headroom_seconds"],
    "Retention used": ["sanzu:kafka_retention_used:ratio"],
    "Collector loss (budget 0.1%)": ["sanzu:collector_loss:ratio_rate5m"],
    "Records deleted unread": ["sanzu:kafka_deleted_unread:messages"],
    "Firing Sanzu alerts": ["ALERTS"],
    "Alerts firing now": ["ALERTS"],
    "Produced vs consumed (all partitions)": ["sanzu:kafka_produce_rate:sum_rate5m", "sanzu:kafka_consume_rate:sum_rate5m"],
    "Lag growth and total lag": ["sanzu:kafka_lag_growth:rate5m", "sanzu:kafka_lag_messages:sum"],
    "Lag per partition (records)": ["sanzu:kafka_lag_messages:partition"],
    "Lag age per partition": ["sanzu:kafka_lag_seconds:partition", "sanzu:kafka_lag_seconds_upper:max"],
    "Produce rate per partition": ["sanzu:kafka_produce_rate:rate5m"],
    "Consume rate per partition": ["sanzu:kafka_consume_rate:rate5m"],
    "Partition skew (hottest / mean)": ["sanzu:kafka_partition_skew:ratio_rate5m"],
    "Stalled partitions": ["sanzu:kafka_partitions_stalled:count"],
    "Records deleted unread per partition": ["sanzu:kafka_deleted_unread:messages"],
    "Members, Connect replicas and partitions": ["kafka_consumergroup_members", "up", "kafka_topic_partitions"],
    "Rebalances (member count changes, 5 m)": ["kafka_consumergroup_members"],
    "Connect autoscaler replicas": ["kube_horizontalpodautoscaler_status_current_replicas",
                                    "kube_horizontalpodautoscaler_status_desired_replicas",
                                    "kube_horizontalpodautoscaler_spec_max_replicas"],
    "Under-replicated partitions": ["kafka_server_replicamanager_underreplicatedpartitions"],
    "Under min-ISR partitions": ["kafka_server_replicamanager_underminisrpartitioncount"],
    "Offline partitions": ["kafka_controller_kafkacontroller_offlinepartitionscount"],
    "ISR shrinks and expands": ["kafka_server_replicamanager_isrshrinkspersec_total",
                                "kafka_server_replicamanager_isrexpandspersec_total"],
    "Request latency (p50 and p99, worst broker)": ["kafka_network_requestmetrics_total_time_ms"],
    "Log size per partition": ["kafka_log_log_size"],
    "Kafka disk free": ["sanzu:kafka_disk_free:ratio"],
    "Kafka disk: predicted time until full": ["sanzu:kafka_disk_full_in_seconds:predict6h"],
    "CPU cores used per replica": ["sanzu:connect_cpu_cores:rate5m"],
    "CPU vs limit per pod": ["container_cpu_usage_seconds_total", "kube_pod_container_resource_limits"],
    "Memory per replica": ["process_resident_memory_bytes"],
    "Processing latency (Connect)": ["input_latency_ns", "output_latency_ns"],
    "Output errors, rejections and DLQ": ["output_error", "sanzu:dlq_flows:rate1m"],
    "Insert queries and failures": ["ClickHouseProfileEvents_InsertQuery", "ClickHouseProfileEvents_FailedInsertQuery"],
    "Rows inserted": ["ClickHouseProfileEvents_InsertedRows"],
    "Insert latency (server average)": ["ClickHouseProfileEvents_InsertQueryTimeMicroseconds"],
    "Delayed and rejected inserts": ["ClickHouseProfileEvents_DelayedInserts", "ClickHouseProfileEvents_RejectedInserts"],
    "Max active parts in one partition": ["sanzu_clickhouse_max_parts_per_partition"],
    "Merges": ["ClickHouseMetrics_Merge"],
    "Replication queue and delay": ["ClickHouseAsyncMetrics_ReplicasMaxQueueSize", "ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay"],
    "Read-only replicated tables": ["ClickHouseMetrics_ReadonlyReplica"],
    "Keeper": ["up", "ClickHouseMetrics_KeeperOutstandingRequests"],
    "ClickHouse disk free": ["sanzu:clickhouse_disk_free:ratio"],
    "ClickHouse disk: predicted time until full": ["sanzu:clickhouse_disk_full_in_seconds:predict6h"],
    "Table size on disk": ["sanzu_clickhouse_table_bytes"],
    "Decoded vs appended to Kafka": ["sanzu:collector_flows:rate1m", "sanzu:kafka_in_flows:rate1m"],
    "Shortfall into Kafka": ["sanzu:collector_kafka_shortfall:ratio_rate5m"],
    "goflow2 queue drops": ["goflow2_flow_dropped_packets_total"],
    "Kernel UDP drops": ["sanzu:collector_udp_rcvbuf_drops:rate1m"],
    "Collector loss ratio": ["sanzu:collector_loss:ratio_rate5m"],
}
# stat title -> threshold values (colour steps above the base) that mirror the alert thresholds
THRESHOLDS = {
    "Oldest unconsumed record age": [300],
    "Data freshness (age of newest row)": [300],
    "Retention used": [0.5, 0.75],
    "Collector loss (budget 0.1%)": [0.001],
    "Records deleted unread": [1],
}
# --live: expression substring -> why it may legitimately return nothing on a healthy Docker stack.
# Everything else, including every other sanzu:* rule, must return data.
OPTIONAL = {
    "kube_horizontalpodautoscaler_": "Kubernetes only (kube-state-metrics)",
    "kube_pod_container_resource_limits": "Kubernetes only (kube-state-metrics)",
    "container_cpu_usage_seconds_total": "Kubernetes only (cAdvisor)",
    'ALERTS{alertstate="firing", alertname=~"Sanzu.*"}': "no alert fires on a healthy stack "
        "(the count panel has 'or vector(0)' and must still return data)",
    "sanzu:kafka_disk_full_in_seconds:predict6h": "absent while the volume is not shrinking",
    "sanzu:clickhouse_disk_full_in_seconds:predict6h": "absent while the volume is not shrinking",
    "output_error{": "the counter appears only after an output's first error",
}


def env(name, default):
    path = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
    val = ""
    try:
        with open(path) as f:
            for line in f:
                if line.startswith(name + "="):
                    val = line.split("=", 1)[1].strip()
    except OSError:
        pass
    return val or default


def walk_panels(panels):
    for p in panels or []:
        yield p
        yield from walk_panels(p.get("panels"))


def walk_datasources(node, path="$"):
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "datasource":
                yield f"{path}.{k}", v
            yield from walk_datasources(v, f"{path}.{k}")
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from walk_datasources(v, f"{path}[{i}]")


def targets(d):
    for p in walk_panels(d.get("panels")):
        for t in p.get("targets") or []:
            yield p, t


def uses(expr, series):
    """True if the PromQL expression names exactly this series (not a longer name)."""
    return re.search(rf"(?<![\w:]){re.escape(series)}(?![\w:])", expr) is not None


def defined(kind):
    names = set()
    for f in RULES:
        with open(f) as fh:
            names |= set(re.findall(rf"^\s*-\s*{kind}:\s*(\S+)", fh.read(), re.M))
    return names


def check_shared(d):
    errs = []
    if "__inputs" in d:
        errs.append("must not use __inputs")
    if d.get("id", "missing") is not None:
        errs.append('"id" must be null')
    if d.get("uid") != UID:
        errs.append(f"uid {d.get('uid')!r}, expected {UID!r}")
    if d.get("title") != TITLE:
        errs.append(f"title {d.get('title')!r}, expected {TITLE!r}")
    if "sanzu" not in (d.get("tags") or []):
        errs.append("tags must include 'sanzu'")
    if (d.get("time") or {}).get("from") != "now-1h":
        errs.append("default time range must start now-1h")
    for a in (d.get("annotations") or {}).get("list") or []:
        if a.get("builtIn") == 1 and a.get("datasource") != BUILTIN_ANNOTATION_DS:
            errs.append("built-in annotation datasource must be Grafana's own")
    rest = {k: v for k, v in d.items() if k != "annotations"}
    for path, v in walk_datasources(rest):
        if v != DS:
            errs.append(f"{path} must be {json.dumps(DS)}, got {json.dumps(v)}")
    got = {l.get("url") for l in d.get("links") or []}
    for url in sorted(LINKS - got):
        errs.append(f"missing dashboard link to {url}")
    for m in re.finditer(r"sanzu-connect", json.dumps(d)):
        before = json.dumps(d)[max(0, m.start() - 40):m.start()]
        if not re.search(r'(consumergroup=\\"|[Gg]roup )$', before):
            errs.append(f"'sanzu-connect' used other than as the consumer group (after {before!r})")
    return errs


def check_panels(d):
    errs = []
    rules, alerts = defined("record"), defined("alert")
    ids, titles, cells, n = set(), set(), {}, 0
    for p in walk_panels(d.get("panels")):
        title = p.get("title")
        if p.get("id") in ids:
            errs.append(f"panel {title!r}: duplicate id {p.get('id')}")
        ids.add(p.get("id"))
        if title in titles:
            errs.append(f"panel {title!r}: duplicate title")
        titles.add(title)
        g = p.get("gridPos")
        if not g:
            errs.append(f"panel {title!r}: no gridPos")
            continue
        if g["x"] + g["w"] > 24:
            errs.append(f"panel {title!r}: wider than the grid")
        for x in range(g["x"], g["x"] + g["w"]):
            for y in range(g["y"], g["y"] + g["h"]):
                if cells.setdefault((x, y), title) != title:
                    errs.append(f"panel {title!r}: overlaps {cells[(x, y)]!r}")
        if p.get("type") in NO_QUERY:
            continue
        desc = p.get("description") or ""
        if "Normal:" not in desc or "Alert:" not in desc:
            errs.append(f"panel {title!r}: description must say 'Normal:' and 'Alert:'")
        for a in re.findall(r"\bSanzu[A-Z]\w+", desc):
            if a not in alerts:
                errs.append(f"panel {title!r}: alert {a} is not defined in prometheus/rules/")
        ts = p.get("targets") or []
        if not ts:
            errs.append(f"panel {title!r}: no targets")
        refs = [t.get("refId") for t in ts]
        if len(set(refs)) != len(refs) or None in refs:
            errs.append(f"panel {title!r}: refIds must be set and unique")
        for t in ts:
            n += 1
            expr = t.get("expr") or ""
            if not expr.strip():
                errs.append(f"panel {title!r} target {t.get('refId')}: empty expr")
            for r in re.findall(r"\bsanzu:[a-z0-9_:]+", expr):
                if r not in rules:
                    errs.append(f"panel {title!r}: recording rule {r} is not defined in prometheus/rules/")
            if KUBERNETES_SERIES.search(expr) and "Kubernetes only" not in desc:
                errs.append(f"panel {title!r}: queries Kubernetes series but does not say 'Kubernetes only'")
    if n == 0:
        errs.append("no panel queries")
    return errs


def check_required(d):
    errs = []
    panels = {p.get("title"): p for p in walk_panels(d.get("panels"))}
    for title, series in REQUIRED.items():
        p = panels.get(title)
        if p is None:
            errs.append(f"required panel {title!r} is missing")
            continue
        exprs = " ; ".join(t.get("expr") or "" for t in p.get("targets") or [])
        for s in series:
            if not uses(exprs, s):
                errs.append(f"panel {title!r} must query {s}")
    for title, want in THRESHOLDS.items():
        steps = (((panels.get(title) or {}).get("fieldConfig") or {}).get("defaults") or {}).get("thresholds") or {}
        got = [s.get("value") for s in steps.get("steps") or [] if s.get("value") is not None]
        if got != want:
            errs.append(f"panel {title!r}: thresholds {got}, expected {want}")
    # The top row answers the first question: it must be first and hold the headline stats.
    tops = [p for p in d.get("panels") or [] if p.get("type") == "row"]
    if not tops or tops[0].get("title") != TOP_ROW or tops[0].get("gridPos", {}).get("y") != 0:
        errs.append(f"the first row must be {TOP_ROW!r}")
    elif len(tops) > 1:
        end = tops[1]["gridPos"]["y"]
        for title in list(THRESHOLDS) + ["Keep-up ratio", "Catch-up ETA", "Firing Sanzu alerts"]:
            if title in panels and panels[title]["gridPos"]["y"] >= end:
                errs.append(f"panel {title!r} must be in the top row")
    return errs


def static(d):
    return check_shared(d) + check_panels(d) + check_required(d)


def live(d, empty_optional):
    prom = f"http://localhost:{env('PROMETHEUS_PORT', '9090')}"
    errs = []
    empty_optional.clear()
    for p, t in targets(d):
        expr = t["expr"].replace("$__rate_interval", "1m").replace("$__range", "1h")
        url = f"{prom}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
        where = f"panel {p['title']!r} {t['refId']}"
        try:
            with urllib.request.urlopen(url, timeout=30) as r:
                body = json.load(r)
        except urllib.error.HTTPError as e:
            errs.append(f"{where}: HTTP {e.code}: {e.read()[:200]!r}")
            continue
        if body.get("status") != "success":
            errs.append(f"{where}: {body}")
        elif not body["data"]["result"]:
            why = next((w for s, w in OPTIONAL.items() if s in expr and "vector(0)" not in expr), None)
            if why:
                empty_optional.append(f"{where}: empty, allowed: {why}")
            else:
                errs.append(f"{where}: no data for {expr}")
    return errs


def main(argv):
    try:
        with open(DASH) as f:
            d = json.load(f)
    except (OSError, ValueError) as e:
        print(f"operations_dashboard: FAIL: {DASH}: {e}")
        return 1
    # Unlike monitoring_dashboard.py, --live runs even when static checks fail and reports both.
    errs = static(d)
    if "--live" in argv:
        deadline = time.time() + int(os.environ.get("WAIT", "120"))
        empty = []
        while True:
            try:
                found = live(d, empty)
            except (urllib.error.URLError, OSError, ValueError) as e:
                found = [f"cannot reach Prometheus: {e}; is the stack up (make up)?"]
            if not found or time.time() > deadline:
                break
            time.sleep(5)
        errs += found
        if os.environ.get("VERBOSE"):
            for line in empty:
                print(f"operations_dashboard: {line}")
    for e in dict.fromkeys(errs):  # one line per distinct problem
        print(f"operations_dashboard: FAIL: {e}")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
