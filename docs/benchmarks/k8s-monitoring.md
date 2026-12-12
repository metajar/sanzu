# Monitoring on Kubernetes (k3s lab), 2026-12-11

Cluster: k3s v1.37.3, 1 control plane (4 CPU / 8 GB) + 2 workers (16 / 16). Sanzu release `sanzu` (ns `sanzu`, chart 0.1.1, exactly-once, Connect 2 replicas, image `ghcr.io/metajar/sanzu-connect:k8s-lab-f008dec`, ClickHouse 2 shards x 2 replicas, Keeper 3, Kafka 3). Two nflow generators send about 50 flows/s. All times UTC.

## Install

- `prometheus-community/kube-prometheus-stack` 96.2.1 (app v0.95.2), release `kube-prometheus-stack`, ns `monitoring`, Grafana off, retention 2d, 10Gi local-path PVC (values and the selector choice: [deploy/helm/README.md](../../deploy/helm/README.md#installing-kube-prometheus-stack-for-it)). Installed 17:51.
- `lab-values.yaml`: `monitoring.labels {release: kube-prometheus-stack}`, `serviceMonitors.enabled`, `prometheusRules.enabled`, `grafana.prometheusUrl http://kube-prometheus-stack-prometheus.monitoring.svc:9090`. `helm upgrade sanzu deploy/helm/sanzu -f lab-values.yaml` at 17:52, no pod restarts except the migrate job.
- The chart rendered 2 ServiceMonitors, 6 PodMonitors, 6 PrometheusRules. The stack's Prometheus picked them up after about 2 minutes (config Secret sync plus reload); until then `/api/v1/targets` had none of them. This is the stack's reload latency, not a chart fault.

## Targets (17:56 first complete scrape, rechecked 18:55)

All 34 targets of 12 jobs UP, 0 DOWN, no `lastError`:

| job | targets | | job | targets |
|---|---|---|---|---|
| goflow2 | 2 | | clickhouse-tables | 4 |
| goflow2-udp | 2 | | clickhouse-exporters | 1 (shard 0, replica 0 by design) |
| connect | 2 | | clickhouse-rollup-reconcile | 4 |
| kafka (Kafka Exporter) | 1 | | clickhouse-provenance | 4 |
| kafka-broker | 3 | | clickhouse-ops | 4 |
| clickhouse | 4 | | keeper | 3 |

## Rules

`/api/v1/rules`: all 16 Sanzu groups (97 rules) `health: ok`, no `lastError`, at 17:58 and 18:55.

## Dashboards

Every Prometheus expression of **Pipeline health** (21 panels) and **Sanzu operations** (53 panels) was run against the stack's Prometheus (`$__rate_interval` = 5m) while traffic ran. Empty at 18:55, each root-caused:

| panel | why empty | fault? |
|---|---|---|
| Blocked partitions | `sanzu_sink_partition_blocked_seconds > 0`: no partition blocked (it had data during the grant test below) | no |
| Alerts firing now | no Sanzu alert firing (had rows while alerts fired) | no |
| Connect autoscaler replicas (3 series) | `connect.autoscaling.enabled` is false: no HorizontalPodAutoscaler exists (`kubectl get hpa` empty) | no |
| CPU vs limit per pod (limit series) | `connect.resources.limits.cpu` unset in the lab values (only memory is limited), so kube-state-metrics has no CPU limit series | no |
| Kafka / ClickHouse disk: predicted time until full | the rules need 1 h of history and a shrinking filesystem; empty until 18:52 (Prometheus started 17:51), then Kafka 36 / 73 / 164 h and ClickHouse 36 / 73 / 74 / 159 h | no |

Not checked through Grafana: the two ClickHouse-datasource panels ("Duplicate rows by Kafka offset", "Kafka offsets without a stored row") and the Grafana UI itself, because reading the Grafana admin secret was denied in this session. What was shown instead: the Grafana pod reaches `http://kube-prometheus-stack-prometheus.monitoring.svc:9090` (the provisioned datasource URL, from `grafana.prometheusUrl`) and gets `up` results. The underlying metrics, `sanzu_provenance_duplicate_rows` = 0 on all 4 replicas, `sanzu_rollup_mismatch_hours` = 0.

## Controlled alert tests

Alert timeline from `/api/v1/alerts`, sampled every 15 s.

**SanzuSinkConfigError (and SanzuSinkPartitionBlocked).** Attempt 1 (Connect `CLICKHOUSE_USER=sanzu_metrics`) was not a valid trigger: Connect fails at connect time (code 516) before the sink counts anything, so no `class=config` series; reverted by `rollout undo`, Connect stayed 2/2 Ready. Attempt 2, the real one: patched the CHI user grant `sanzu_ingest` `GRANT INSERT, SELECT ON sanzu.*` to `GRANT SELECT ON sanzu.*` (live, no ClickHouse restart, in effect within 40 s).

| time | event |
|---|---|
| 18:04:14 | grant revoked |
| 18:04:56 | first `class=config ... code 497` in the Connect log |
| 18:05:15 | SanzuSinkConfigError active (no `for:`), firing in Prometheus by 18:05:26 |
| 18:07:15 / 18:08:15 | SanzuSinkPartitionBlocked (reason config, >120 s) pending / firing |
| 18:08:48 | grant restored (patch back; see below) |
| 18:10:11 | last `class=config` line |
| 18:10:42 | SanzuSinkPartitionBlocked gone |
| 18:15:13 | SanzuSinkConfigError last seen firing; gone by 18:15:17 (its `increase(...[5m])` window) |

`helm upgrade` with the unchanged chart did NOT undo the grant change: helm computes its patch from the old and new manifest, which are identical, and leaves live drift alone. The grant was restored by patching the CHI back. Nothing was lost: Kafka held the backlog and the sink drained it after the restore. Along the way SanzuKafkaLagTimeHigh and SanzuDataStale went pending at 18:10:27 and cleared by 18:15.

**Lag alert SanzuKafkaLagTimeHigh** (`sanzu:kafka_lag_seconds:max > 300`, `for: 5m`, so at least 10 min of outage). `kubectl scale deploy/sanzu-connect --replicas=0` at 18:15:21, `--replicas=2` at 18:26:03:

| time | event |
|---|---|
| 18:15:58 / 18:20:59 | SanzuKafkaConsumerGroupEmpty pending / firing |
| 18:20:52 | lag over 300 s: SanzuKafkaLagTimeHigh and SanzuDataStale pending |
| 18:25:29 | SanzuKafkaPartitionStalled pending |
| 18:25:59 | SanzuKafkaLagTimeHigh and SanzuDataStale firing (lag 607 s) |
| 18:26:29 | SanzuKafkaConsumerFallingBehind firing |
| 18:26:03 | Connect scaled to 2 |
| 18:26:44 -> 18:26:59 | last seen firing -> gone: all of these resolved within one evaluation of the restart (a 10 min backlog of about 30k flows drained in under a minute; lag 14 s, 329 records at 18:27) |

## Other Sanzu alerts seen, with causes

- SanzuPrometheusHistoryTooShort: firing from 17:54 (10 min `for`). A new Prometheus has less than the 42 h of history the retention alerts need. By design; documented in the README.
- SanzuExporterUnknownSamplingRate (exporter 192.168.1.219, this host): the nflow-generator sends NetFlow v5 without a sampling rate and the exporter inventory has none, so 100% of bytes are unscaled. Correct alert on the test traffic, not a chart or rule fault.
- SanzuCollectorKafkaShortfall: pending 17:56 to 18:11 at about 5% then 0.3%, never fired. The first rate windows after a Prometheus start mix partial scrape windows of the goflow2 and Kafka counters; it settled.

## Result

No chart or rule change was needed on Kubernetes (the render tests, `tests/helm/run.sh`, pass unchanged). The README now documents the install, the selector choice and the empty-by-design panels.

## Dashboards through Grafana (lead check, 2026-12-11 ~19:05 UTC)

The panel checks above ran against Prometheus. The lead then ran the repository's live dashboard checks against the cluster,
through port-forwards to the Sanzu Grafana Service and the stack's Prometheus (`ENV_FILE` with `GRAFANA_PORT` /
`PROMETHEUS_PORT`; `tests/monitoring_dashboard.py` with the release's generated admin credentials in place of its Docker
`admin:admin`):

- `tests/monitoring_dashboard.py --live` (Pipeline health): exit 0. Every Prometheus panel returned data, and the ClickHouse
  panels returned values when queried through Grafana's `/api/ds/query`, so the provisioned ClickHouse datasource works in
  the cluster.
- `tests/operations_dashboard.py --live` (Sanzu operations): exit 0. The only empty expressions were the ones the script
  allows: *Connect autoscaler replicas* A/B/C (no HorizontalPodAutoscaler) and the limit series of *CPU vs limit per pod*
  (no CPU limit set).
