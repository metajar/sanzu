#!/usr/bin/env python3
"""Live check of Prometheus monitoring (PRD 7.7 M1) against a RUNNING stack.

Does not start or stop anything: run `make up` (or `make smoke`) first; `make test-monitoring`
runs this, then tests/monitoring_dashboard.py --live and tests/operations_dashboard.py --live.
  1. every expected scrape target (goflow2, its UDP counter sidecar, kafka, connect, both ClickHouse replicas' server
     metrics, table-row and per-exporter queries, prometheus; and the operations jobs: broker
     JMX, the Kafka data volume, Keeper, the system.parts queries) is present and `up`;
  2. one named series per tier has data: goflow2 received flows, Kafka lag of the Connect
     consumer group, Connect input and output counts,
     goflow2's kernel UDP counters and the UDP loss recording rules, ClickHouse inserted rows (both replicas),
     per-exporter last-flow age; broker JMX families, Kafka disk size and free space, Keeper,
     Connect process metrics, and the three clickhouse-ops gauges with a recent newest row;
  3. the recording and alert rules are loaded without errors;
  4. Grafana's Prometheus datasource (uid prometheus) is healthy and the Pipeline health
     dashboard (uid sanzu-pipeline-health) is provisioned.
Retries for up to WAIT seconds (default 120). Quiet on success; prints problems and exits 1.
Env: ENV_FILE (./.env), WAIT (120).
"""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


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


PROM = f"http://localhost:{env('PROMETHEUS_PORT', '9090')}"
GRAFANA = f"http://localhost:{env('GRAFANA_PORT', '3000')}"
AUTH = "Basic " + base64.b64encode(b"admin:admin").decode()
WAIT = int(os.environ.get("WAIT", "120"))

# job -> instances that must be up
TARGETS = {
    "prometheus": {"localhost:9090"},
    "goflow2": {"goflow2:8080"},
    "goflow2-udp": {"goflow2:9100"},
    "kafka": {"kafka-exporter:9308"},
    "connect": {"connect:4195"},
    "clickhouse": {"clickhouse-01:9363", "clickhouse-02:9363"},
    "clickhouse-tables": {"clickhouse-01:8123", "clickhouse-02:8123"},
    "clickhouse-exporters": {"clickhouse-01:8123"},  # one target: the query reads Distributed tables
    "kafka-broker": {"kafka:9404"},
    "kafka-disk": {"kafka-disk:9100"},
    "keeper": {"clickhouse-keeper:9363"},
    "clickhouse-ops": {"clickhouse-01:8123", "clickhouse-02:8123"},
}
# tier -> (query, minimum number of series, any value allowed (True) or > 0 required (False)).
# kafka-exporter reports lag -1 for partitions with no committed offset yet.
SERIES = [
    ("goflow2 received flows",
     'goflow2_flow_process_nf_flowset_total{job="goflow2", type="DataFlowSet"}', 1, False),
    ("goflow2 kernel UDP datagrams read",
     'node_netstat_Udp_InDatagrams{job="goflow2-udp"}', 1, False),
    ("goflow2 kernel UDP receive-buffer drops (0 unless overloaded)",
     'node_netstat_Udp_RcvbufErrors{job="goflow2-udp"}', 1, True),
    ("UDP drop rate recording rule", "sanzu:collector_udp_rcvbuf_drops:rate1m", 1, True),
    ("UDP loss ratio recording rule", "sanzu:collector_udp_loss:ratio_rate5m", 1, True),
    ("Kafka lag for the Connect group",
     'kafka_consumergroup_lag{job="kafka", consumergroup="sanzu-connect", topic="flows-raw"}', 24, True),
    ("Kafka flows-raw offsets",
     'kafka_topic_partition_current_offset{job="kafka", topic="flows-raw"}', 24, True),
    ("Connect input count",
     'input_received{job="connect", label="flows_raw"}', 1, False),
    ("Connect output count (flows to ClickHouse)",
     # at-least-once mode counts a processor's input, exactly-once mode the sink's rows
     'processor_received{job="connect", path="root.output.switch.cases.1.output.retry.output.fallback.0.batching.processors.0"}'
     ' or sanzu_sink_rows_total{job="connect", result="inserted"}', 1, False),
    ("Connect output count (batches sent)",
     'output_sent{job="connect", label="clickhouse"}', 1, False),
    ("ClickHouse inserted rows",
     'ClickHouseProfileEvents_InsertedRows{job="clickhouse"}', 2, False),
    ("ClickHouse sanzu.flows_local rows",
     'sanzu_clickhouse_table_rows{job="clickhouse-tables", table="flows_local"}', 2, False),
    # one per exporter: a minimum (2 generator replicas + the demo agents; 4 or more), so adding
    # demo exporters keeps passing. The age may be 0 right after a minute starts
    ("Per-exporter last-flow age (flows_1m/flows_1h)",
     'sanzu_exporter_last_flow_age_seconds{job="clickhouse-exporters"}', 4, True),
    ("Per-exporter unknown sampling share (flows_1m)",
     'sanzu_exporter_unknown_sampling_ratio{job="clickhouse-exporters"}', 4, True),
    ("Broker under-replicated partitions",
     'kafka_server_replicamanager_underreplicatedpartitions{job="kafka-broker"}', 1, True),
    ("Broker under-min-ISR partitions",
     'kafka_server_replicamanager_underminisrpartitioncount{job="kafka-broker"}', 1, True),
    ("Controller offline partitions",
     'kafka_controller_kafkacontroller_offlinepartitionscount{job="kafka-broker"}', 1, True),
    ("Broker ISR shrinks",
     'kafka_server_replicamanager_isrshrinkspersec_total{job="kafka-broker"}', 1, True),
    ("Broker Produce latency p99",
     'kafka_network_requestmetrics_total_time_ms{job="kafka-broker", request="Produce", quantile="0.99"}', 1, True),
    ("Broker log size of flows-raw", 'kafka_log_log_size{job="kafka-broker", topic="flows-raw"}', 24, True),
    ("Kafka data volume size", 'node_filesystem_size_bytes{job="kafka-disk", mountpoint="/kafka-data"}', 1, False),
    ("Kafka data volume free", 'node_filesystem_avail_bytes{job="kafka-disk", mountpoint="/kafka-data"}', 1, True),
    ("Keeper leader flag", 'ClickHouseAsyncMetrics_KeeperIsLeader{job="keeper"}', 1, False),
    ("Keeper outstanding requests", 'ClickHouseMetrics_KeeperOutstandingRequests{job="keeper"}', 1, True),
    ("Connect process CPU", 'process_cpu_seconds_total{job="connect"}', 1, False),
    ("Connect process memory", 'process_resident_memory_bytes{job="connect"}', 1, False),
    ("Connect Go runtime", 'go_goroutines{job="connect"}', 1, False),
    # newest row within 2 minutes of now on both replicas (flowgen and the generators keep sending)
    ("Newest flows_local row is recent",
     'time() - sanzu_clickhouse_newest_row_seconds{job="clickhouse-ops", table="flows_local"} < 120', 2, True),
    ("Parts per partition", 'sanzu_clickhouse_max_parts_per_partition{job="clickhouse-ops", table="flows_local"}', 2, False),
    ("Table bytes", 'sanzu_clickhouse_table_bytes{job="clickhouse-ops", table="flows_local"}', 2, False),
]


def get(url, auth=False):
    req = urllib.request.Request(url)
    if auth:
        req.add_header("Authorization", AUTH)
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)


def query(expr):
    return get(f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": expr}))["data"]["result"]


def check():
    errs = []
    targets = get(f"{PROM}/api/v1/targets?state=active")["data"]["activeTargets"]
    seen = {}
    for t in targets:
        seen.setdefault(t["labels"]["job"], {})[t["labels"]["instance"]] = (t["health"], t.get("lastError", ""))
    for job, insts in TARGETS.items():
        for inst in sorted(insts):
            h = seen.get(job, {}).get(inst)
            if h is None:
                errs.append(f"target {job}/{inst} missing")
            elif h[0] != "up":
                errs.append(f"target {job}/{inst} is {h[0]}: {h[1]}")

    for tier, expr, n, allow_zero in SERIES:
        res = query(expr)
        good = [r for r in res if allow_zero or float(r["value"][1]) > 0]
        if len(good) < n:
            errs.append(f"{tier}: {expr} has {len(good)} series with data, want >= {n}")

    groups = get(f"{PROM}/api/v1/rules")["data"]["groups"]
    names = {g["name"] for g in groups}
    for want in ("sanzu-pipeline", "sanzu-flow-rates", "sanzu-udp-loss"):
        if want not in names:
            errs.append(f"rule group {want} not loaded")
    for g in groups:
        for r in g["rules"]:
            if r.get("health") not in ("ok", "unknown"):
                errs.append(f"rule {r['name']}: health {r.get('health')}: {r.get('lastError')}")

    try:
        h = get(f"{GRAFANA}/api/datasources/uid/prometheus/health", auth=True)
        if h.get("status") != "OK":
            errs.append(f"Grafana Prometheus datasource: {h}")
    except urllib.error.HTTPError as e:
        errs.append(f"Grafana Prometheus datasource health: HTTP {e.code}")
    try:
        get(f"{GRAFANA}/api/dashboards/uid/sanzu-pipeline-health", auth=True)
    except urllib.error.HTTPError as e:
        errs.append(f"Grafana dashboard sanzu-pipeline-health: HTTP {e.code}")
    return errs


def main():
    deadline = time.time() + WAIT
    while True:
        try:
            errs = check()
        except (urllib.error.URLError, OSError, ValueError, KeyError) as e:
            errs = [f"cannot reach Prometheus/Grafana ({PROM}, {GRAFANA}): {e}; is the stack up (make up)?"]
        if not errs or time.time() > deadline:
            break
        time.sleep(5)
    for e in errs:
        print(f"monitoring: FAIL: {e}")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
