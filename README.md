<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/sanzu-logo-dark.svg">
    <img alt="Sanzu" src="docs/assets/sanzu-logo-light.svg" width="440">
  </picture>
</p>

# Sanzu

*Named for the Sanzu River (三途の川), the river of three crossings: every flow crosses it on its way from the network to the dashboards.*

Sanzu is a self-hosted NetFlow/IPFIX/sFlow pipeline. **goflow2** collects flows and publishes them to **Kafka**. **Redpanda Connect** decodes, normalizes and enriches them and writes them to a replicated **ClickHouse** cluster, which **Grafana** queries. Requirements and design are in the PRD: [docs/prd-netflow-pipeline.md](docs/prd-netflow-pipeline.md). This repo currently holds PRD milestones 1-3 and 5 - the full Docker stack with demo flow sources and monitoring, the schema with rollups and dashboards, the enrichment processors, and the Helm chart - plus the milestone 4 load-test harness and its measured verdict ([docs/benchmarks/load-test-b.md](docs/benchmarks/load-test-b.md)). The production pilot (milestone 6) and rollout are not part of it.

## Quick start

Needs Docker with Compose 2.20 or later (`docker compose`), `make`, `curl`. `make test` also needs `python3` and Go; `make smoke` needs a `.env` file in the repository root, which can be empty (`touch .env`).

```sh
make up      # start the stack and wait until every service is healthy
make smoke   # make up, then check flows reach ClickHouse within 60 s (stack keeps running)
make test    # checks that need no stack (Connect lint + config unit tests, enrichment checks, dashboard static check, flowgen encoders)
make ps      # list containers;  make logs [SERVICE=connect]
make down    # stop and delete containers, networks and volumes
```

After `make up`, open Grafana (`http://localhost:3000`, admin/admin; port per `GRAFANA_PORT`), folder **Sanzu**. Two demo sources run in the stack (`generator/README.md`):

- `flowgen`: sFlow, NetFlow v9 and IPFIX exporters that stand in for the sample exporters edge-2 to edge-5 of `connect/data/exporters.csv` (sFlow edge-2/edge-3, NetFlow v9 edge-4, IPFIX edge-5), on interfaces from `interfaces.csv` (one external, one internal), each sending its own sampling rate. This is the traffic Traffic overview and Top talkers show with their default **Count** ("Entering at the edge"). `FORMATS` selects the formats; `make test-flowgen` checks each one end to end.
- `generator`: NetFlow v5 records with ifIndex 0 and sampling rate 0 from container addresses that are not in the inventory. It appears on Exporters and interfaces and Raw flow search, but on Traffic overview and Top talkers only with **Count = Every record**, and it makes `SanzuExporterUnknownSamplingRate` and `SanzuUnknownExporter` fire after 15 minutes (correctly: its rate and its address are unknown).

Host ports and the Compose project name come from `./.env` when present. If you run stacks from several git worktrees, `.aitools/bin/setup-worktree` writes a `.env` per worktree so they don't collide. Without `.env`, the defaults below apply.

| Variable | Default | Service |
|---|---|---|
| `CLICKHOUSE_HTTP_PORT` | 8123 | clickhouse-01 HTTP |
| `CLICKHOUSE_NATIVE_PORT` | 9000 | clickhouse-01 native |
| `KAFKA_PORT` | 9092 | Kafka external listener (`localhost:$KAFKA_PORT`) |
| `CONNECT_HTTP_PORT` | 4195 | Connect HTTP API and metrics |
| `GOFLOW2_METRICS_PORT` | 8080 | goflow2 metrics |
| `NETFLOW_PORT` | 2055/udp | goflow2 NetFlow v5/v9 + IPFIX |
| `SFLOW_PORT` | 6343/udp | goflow2 sFlow |
| `GRAFANA_PORT` | 3000 | Grafana (admin/admin; loopback only, see below) |
| `PROMETHEUS_PORT` | 9090 | Prometheus |

Every published port binds to `127.0.0.1` only: the Docker stack uses fixed demo logins (ClickHouse `default` with no password and full admin, Grafana `admin/admin`, PRD X2) and Docker-published ports bypass host firewalls (ufw, firewalld). Two variables override the bind address:

| Variable | Default | Ports |
|---|---|---|
| `FLOW_BIND_ADDR` | 127.0.0.1 | the goflow2 UDP ingest ports only (`NETFLOW_PORT`, `SFLOW_PORT`) |
| `BIND_ADDR` | 127.0.0.1 | every other port (ClickHouse, Grafana, Kafka, Connect, Prometheus, goflow2 metrics) |

To send flows from a real exporter on this host, point it at `localhost:$NETFLOW_PORT` (UDP, NetFlow v5/v9 or IPFIX) or `localhost:$SFLOW_PORT` (sFlow). For an exporter elsewhere on the LAN, set `FLOW_BIND_ADDR` to this host's address (or `0.0.0.0`) and leave `BIND_ADDR` alone. Setting `BIND_ADDR` to a non-loopback address hands ClickHouse admin and Grafana admin to anyone who can reach this host: do it only on an isolated network.

ClickHouse users in the Docker stack (`clickhouse/config/server/users.d/sanzu-users.xml`): `default` (admin, no password: migrations), `sanzu_ingest` (Connect), `grafana`/`grafana` (read-only, `SELECT` on `sanzu`, per-query time and memory caps that cannot be raised), `grafana_forensics`/`grafana_forensics` (the same grants with its own limits, for Raw flow search), `sanzu_metrics`/`sanzu_metrics` (Prometheus' SQL scrapes: `system.parts`, plus `SELECT` on the result tables of the reconciliation and provenance checks and on only the `flows_1m`/`flows_1h` columns the exporters query reads; cannot read raw flows). The query-text logs (`system.query_log`, `query_thread_log`, `query_views_log`) keep 15 days, like raw flows. `make test-security` checks all of this on a running stack.

## Docker stack

```
generator x2 --udp 2055--> goflow2 --protobuf--> Kafka flows-raw --> Connect --HTTP JSONEachRow--> sanzu.flows (Distributed)
                                                        (24 parts)        |                          |-> clickhouse-01 flows_local
                                                                          +--errors--> flows-dlq     |-> clickhouse-02 flows_local
                                                                                                     ClickHouse Keeper
                                                                                    Grafana --native 9000--> clickhouse-01
```

| Service | Image (see [docs/versions.md](docs/versions.md)) | In-network endpoint | Notes |
|---|---|---|---|
| `clickhouse-keeper` | clickhouse-keeper 26.8 LTS | `clickhouse-keeper:9181` | Single node (Kubernetes uses 3). |
| `clickhouse-01`, `clickhouse-02` | clickhouse-server 26.8 LTS | `:8123` HTTP, `:9000` native, `:9363/metrics` | Cluster `sanzu`, 1 shard x 2 replicas. |
| `clickhouse-migrate` | clickhouse-server | n/a | One-shot: applies `clickhouse/migrations/`. |
| `clickhouse-ready` | clickhouse-server | n/a | Idles once migrations succeeded, so `up --wait` waits for them. |
| `kafka` | apache/kafka 4.4.0 (KRaft) | `kafka:9092`, `:9404/metrics` | `9404` is the JMX exporter, present only when its jar is available ([below](#broker-jmx-exporter)). |
| `kafka-jmx-agent` | apache/kafka | n/a | One-shot: caches the JMX exporter jar on the host; always exits 0. |
| `kafka-disk` | node-exporter 1.13.1 | `kafka-disk:9100/metrics` (not published) | Size and free space of the filesystem under the Kafka data volume. |
| `kafka-init` | apache/kafka | n/a | One-shot: creates `flows-raw` (24 partitions, 48 h) and `flows-dlq`. |
| `goflow2` | Sanzu build of goflow2 v2.2.7 ([goflow2/README.md](goflow2/README.md#producer)) | `goflow2:2055/udp`, `:6343/udp`, `:8080/metrics` | Writes binary FlowMessage keyed by exporter. |
| `goflow2-netstat` | node-exporter 1.13.1 | `goflow2:9100/metrics` (not published) | Kernel UDP counters of goflow2's network namespace (UDP loss ahead of goflow2). |
| `generator` (x2) | nflow-generator | n/a | NetFlow v5 mock exporters, about 40 flows/s total. |
| `flowgen` | python 3.13 (`generator/flowgen.py`) | n/a | Demo exporters edge-2 to edge-5: sFlow, NetFlow v9, IPFIX with sampling rates and inventory interfaces. |
| `connect` | Sanzu build of Redpanda Connect 4.124.0 | `connect:4195` (`/ready`, `/metrics`) | Consumer group `sanzu-connect`. |
| `grafana` | Grafana 13.3.2 + ClickHouse plugin 4.25.0 | `grafana:3000` | Datasources uid `clickhouse` (read-only user `grafana`), `clickhouse-forensics` (read-only user `grafana_forensics`) and `prometheus`. |
| `prometheus` | Prometheus 3.16.0 | `prometheus:9090` | Scrapes every tier; rules from `prometheus/rules/`. |
| `kafka-exporter` | kafka-exporter 1.11.0 | `kafka-exporter:9308/metrics` | Kafka brokers, topic offsets, consumer-group lag (Kafka has no native Prometheus endpoint). |

Both Sanzu builds are built locally by the Docker stack; on Kubernetes the chart takes them from `images.connect` (`ghcr.io/metajar/sanzu-connect`) and `images.goflow2` (`ghcr.io/metajar/sanzu-goflow2`). Upgrading from 0.2.0: [deploy/helm/README.md](deploy/helm/README.md#upgrading-an-existing-release); from 0.1.1, Docker or Helm: [docs/upgrade-0.2.0.md](docs/upgrade-0.2.0.md).

The `flows` columns are listed in [docs/schema.md](docs/schema.md). Enrichment (processors, data, metrics, GeoIP options) is described in [docs/enrichment.md](docs/enrichment.md). [Enrichers](docs/enrichers.md) add columns from NetBox, a customer table or your own source (off by default; `make up-enrichers` shows them).

To add a router or other flow exporter (router settings, inventory, health checks), follow [docs/onboarding-exporter.md](docs/onboarding-exporter.md).

## Rollups and dashboards

Materialized views fill three rollup tables from every insert into `flows`: `flows_1m` (kept 7 days), `flows_5m` (90 days) and `flows_1h` (365 days). They have the same columns as `flows`, without addresses and ports, plus a `flow_count` measure. Details: [docs/rollups.md](docs/rollups.md).

Grafana provisions the dashboards in folder **Sanzu**. Four show traffic: Traffic overview, Top talkers, Exporters and interfaces, and Raw flow search. Two show the pipeline itself: Sanzu operations and Pipeline health ([Monitoring](#monitoring)). Dashboards 1-3 pick `flows` or a rollup from the selected time range, through a hidden `table` variable. Traffic overview and Top talkers count each packet once, where it enters the network on an `external` interface (variable **Count**). In the Docker demo that is the `flowgen` traffic; to include the NetFlow v5 generator too, set Count to **Every record**. Raw search reads `flows` only, so it covers the last 15 days. Conventions: [grafana/dashboards/README.md](grafana/dashboards/README.md).

```sh
make test-rollups     # make up, then tests/rollups.sh (schema, exact sums, live rows)
make test-dashboards  # make up, then tests/dashboards.py (provisioning, table rule, every panel query)
make test-insert-dlq  # make up, then tests/insert_dlq.sh (rows ClickHouse rejects -> flows-dlq, rest stored)
make test-dlq-replay  # make up, then tests/dlq_replay.sh (replay flows-dlq: exact counts, re-runs add nothing)
make test-flowgen     # make up, then tests/flowgen_e2e.py (sFlow, NetFlow v9, IPFIX rows per exporter: address, rate, interfaces, enrichment)
```

## Monitoring

Prometheus (`deploy/docker/monitoring.yaml`, config `prometheus/prometheus.yaml` and `prometheus/scrape.d/ops.yaml`) scrapes every tier every 15 s:

| Job | Targets | Key series |
|---|---|---|
| `goflow2` | `goflow2:8080` | `goflow2_flow_process_nf_flowset_total` (v5 records), `goflow2_flow_process_nf_flowset_records_total` (v9/IPFIX), `goflow2_flow_process_sf_samples_total` (sFlow), `goflow2_flow_dropped_packets_total`, `goflow2_flow_decoder_error_total` |
| `goflow2-udp` | `goflow2:9100` (node-exporter in goflow2's network namespace) | `node_netstat_Udp{,6}_RcvbufErrors` (kernel receive-buffer drops), `..._InDatagrams`, `..._InErrors`, `..._NoPorts`, `node_udp_queues` |
| `kafka` | `kafka-exporter:9308` | `kafka_brokers`, `kafka_topic_partition_current_offset`, `kafka_consumergroup_lag` (-1 = no committed offset yet) |
| `connect` | `connect:4195` | `input_received`, `sanzu_sink_*` (exactly-once mode), `processor_received` (at-least-once mode: flows into the ClickHouse batch), `output_sent` / `output_error` per output label, `output_latency_ns`, `kafka_lag`, enrichment `sanzu_enrich_*{processor}` |
| `clickhouse` | `clickhouse-0{1,2}:9363` | `ClickHouseProfileEvents_InsertedRows`, `..._InsertQuery`, `..._InsertQueryTimeMicroseconds`, `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` |
| `clickhouse-tables` | `clickhouse-0{1,2}:8123` | `sanzu_clickhouse_table_rows{table}`: active rows per `sanzu` table, from a read-only SQL query in ClickHouse's Prometheus output format |
| `clickhouse-exporters` (every 60 s) | `clickhouse-01:8123` (one target: the query reads the Distributed rollups) | `sanzu_exporter_last_flow_age_seconds{exporter, exporter_name}`, `sanzu_exporter_unknown_sampling_ratio{exporter, exporter_name}`: per-exporter last flow and unknown-sampling share, and `sanzu_exporter_unknown_flows{exporter, cluster_address}`: flows from addresses that are not in the inventory, from a read-only SQL query on `flows_1m` / `flows_1h`, as `sanzu_metrics` |
| `clickhouse-rollup-reconcile` (every 60 s) | `clickhouse-0{1,2}:8123` (each replica: the check runs per replica) | `sanzu_rollup_mismatch_hours{rollup, replica}`: closed hours whose two newest reconciliation checks found the same raw/rollup difference; `sanzu_rollup_check_age_seconds{replica}`: age of the newest check, of the two views the one further behind. Read from `sanzu.rollup_reconcile` and `sanzu.distinct_reconcile` as `sanzu_metrics` ([docs/rollups.md, Reconciliation](docs/rollups.md#reconciliation-raw-against-the-rollups)) |
| `clickhouse-provenance` (every 60 s) | `clickhouse-0{1,2}:8123` | `sanzu_provenance_duplicate_rows{replica}`, `sanzu_provenance_cross_shard_copies{replica}`, `sanzu_provenance_check_age_seconds{replica}`: raw rows stored more than once for one Kafka record, within a shard and across shards ([docs/delivery.md](docs/delivery.md#metrics-and-alerts)) |
| `kafka-broker` | `kafka:9404` (JMX exporter) | under-replicated, under-min-ISR and offline partitions, ISR shrinks and expands, request latency, log size per partition |
| `kafka-disk` | `kafka-disk:9100` | `node_filesystem_avail_bytes`, `node_filesystem_size_bytes` of the filesystem under the Kafka data volume. That is the whole filesystem, shared with whatever else Docker keeps there |
| `keeper` | `clickhouse-keeper:9363` | `ClickHouseMetrics_Keeper*`, `ClickHouseProfileEvents_Keeper*` |
| `clickhouse-ops` | `clickhouse-0{1,2}:8123` | `sanzu_clickhouse_newest_row_seconds`, `sanzu_clickhouse_max_parts_per_partition`, `sanzu_clickhouse_table_bytes`: from a read-only query on `system.parts`, as `sanzu_metrics` |

Connect also exports its process CPU, memory and Go runtime metrics (`connect/pipeline.yaml`, `metrics`).

`prometheus/rules/sanzu-recording.yaml` turns these into one flows/s series per tier (`sanzu:collector_flows:rate1m`, `sanzu:kafka_in_flows:rate1m`, `sanzu:connect_in_flows:rate1m`, `sanzu:connect_out_flows:rate1m`, `sanzu:clickhouse_inserted_flows:rate1m`), plus `sanzu:dlq_flows:rate1m` and `sanzu:kafka_consumer_lag:sum`. UDP loss ahead of goflow2 is recorded as `sanzu:collector_udp_rcvbuf_drops:rate1m` and `sanzu:collector_udp_loss:ratio_rate5m`. Connect out reads `sanzu_sink_rows_total` in exactly-once mode. In at-least-once mode `output_sent` counts archived batches, not flows, so it reads the batch processor's input by its path in `connect/pipeline-at-least-once.yaml`; update the rule if the output layout changes.

There are three sets of alerts, and their thresholds are starting points. The [operations alerts](#operations-dashboard-and-alerts) cover lag, data loss risk and capacity. The alerts of the optional [enrichers](docs/enrichers.md) are in `prometheus/rules/sanzu-enrichers.yaml`. The basic ones are in `prometheus/rules/sanzu-alerts.yaml`:

| Alert | Fires when |
|---|---|
| `SanzuTargetDown` | a scrape target is down for 2 m |
| `SanzuKafkaConsumerLagHigh` | group `sanzu-connect` lags > 100000 records on `flows-raw` for 10 m |
| `SanzuCollectorReceiveDrops` | goflow2 dropped any received packet in the last 5 m |
| `SanzuCollectorKafkaDrops` | goflow2's Kafka producer gave up on flows after its retries (`goflow2_kafka_dropped_flows_total` rose in the last 5 m): those flows are lost (critical) |
| `SanzuCollectorUdpLoss` | the kernel drops > 0.1% of the datagrams arriving for goflow2 (full socket receive buffer) for 5 m |
| `SanzuCollectorDecodeErrors` | goflow2 decode errors keep rising for 10 m |
| `SanzuDLQRateNonZero` | Connect writes to `flows-dlq` (decode failures, or rows ClickHouse rejected as bad data) |
| `SanzuConnectOutputErrors` | a Connect output reports errors for 5 m |
| `SanzuConnectRestartLoop` | a Connect process started more than twice in 15 m ([runbook](docs/operations-runbook.md#sanzuconnectrestartloop)) |
| `SanzuFlowNativeFallback` | the native hot path hands flows that are stored to the Bloblang path (6.9x the Connect CPU per stored row, exactly-once at 8,000 flows/s) for 10 m: reason `enum`, `metadata`, `data` or `data_file` at any rate, or `decode` beyond the malformed records sent to `flows-dlq` ([runbook](docs/operations-runbook.md#sanzuflownativefallback)) |
| `SanzuEnrichmentDataStale` | `sanzu_enrich_data_age_seconds` > 35 days for `geoip` (missed monthly DB refresh) or > 90 days for `exporter`, `interface`, `prefix` (inventory not rebuilt), for 15 m |
| `SanzuExporterSilent` | an exporter seen in the last 7 days has had no flows in `flows_1m` for > 10 min, for 5 m |
| `SanzuExporterUnknownSamplingRate` | > 1% of an exporter's reported bytes (unscaled) in the last 15 min have `sampling_rate` 0 (not reported and not in `exporters.csv`), for 15 m. Fires in the Docker demo for the two NetFlow generator exporters: they send rate 0 and are not in the inventory. |
| `SanzuUnknownExporter` | an exporter address that is not in `exporters.csv` (and not inside `monitoring.clusterCIDRs`) sent flows in the last 15 min, for 15 m (warning). Fires in the Docker demo for the NetFlow generators (dynamic container addresses). |
| `SanzuExporterClusterAddress` | flows recorded with an exporter address inside `monitoring.clusterCIDRs` (a pod or service address: NAT in front of goflow2, so per-exporter data is misattributed), for 5 m (critical). Helm only; needs `monitoring.clusterCIDRs`. |
| `SanzuRollupMismatch` | on a replica, a closed hour of `flows_1m`, `flows_5m` or `flows_1h` differs from the raw flows in flows, bytes or packets, or one of the distinct-address sketches in its number of addresses, the same in the two newest checks, for 5 m. Repair: [docs/rollups.md](docs/rollups.md#rebuild-a-rollup-from-raw) |
| `SanzuRollupReconcileStale` | a replica has written no reconciliation check for over 1 h, for 5 m |
| `SanzuSinkPartitionBlocked` | **exactly-once mode.** The sink holds one `flows-raw` partition back for > 2 m (critical after 15 m); the `reason` label says why. `visibility` can hold with no timeout (act within Kafka's 48 h): WARN `claim is waiting` from about 30 s, ERROR `claim holding past the visibility timeout` at 60 m ([runbook](docs/operations-runbook.md#sanzusinkpartitionblocked)) |
| `SanzuSinkUnverified` | **exactly-once mode.** The sink could not confirm the rollups of an INSERT in the last 30 m |
| `SanzuSinkRollupsUnchecked` | **exactly-once mode.** In the last 30 m the server logs could not tell whether the rollups of an INSERT hold the same rows as raw: not known, not wrong ([runbook](docs/operations-runbook.md#sanzusinkrollupsunchecked)) |
| `SanzuSinkConfigError` | **exactly-once mode.** The ClickHouse sink got a configuration-class error (grant, table, credentials) |
| `SanzuSinkForeignOffsets` | **exactly-once mode.** In the last 15 m the sink found a block's `flows-raw` partition and offset already held by another row in `sanzu.flows` ([runbook](docs/operations-runbook.md#sanzusinkforeignoffsets)) |
| `SanzuSinkDedupWindowShort` | **exactly-once mode.** The deduplication count window of a table spans under 32 min (critical: 16) at the INSERT rate the sink measured; below 16 min it counts instead of re-sending ([runbook](docs/operations-runbook.md#sanzusinkdedupwindowshort)) |
| `SanzuProvenanceDuplicates` | A replica's raw table holds a row beyond the first for one `flows-raw` record in the closed hours of the last 3 days, or a record is stored on more than one shard (`kind="cross_shard"`), for 5 m |
| `SanzuProvenanceCheckStale` | A replica has recorded no provenance duplicate check for over 1 h (the older of the two checks counts) |

The two exporter alerts read the `sanzu_exporter_*` gauges of the `clickhouse-exporters` job (`prometheus/prometheus.yaml`). Each scrape reads the last 75 minutes of `flows_1m` and 7 days of `flows_1h`, not the whole 7-day `flows_1m`. On Kubernetes the chart scrapes the same query from one ClickHouse pod (`deploy/helm/sanzu/templates/monitoring/podmonitors.yaml`). The rule files are plain Prometheus rule files (no templating), so the Helm chart loads them as they are. There is no Alertmanager in the Docker stack: alerts show in Prometheus (`/alerts`).

### Operations dashboard and alerts

Grafana dashboard **Sanzu operations** (`grafana/dashboards/operations.json`, uid `sanzu-operations`) is the one to open first. Its top row answers "is the pipeline keeping up, and is anything being lost?": age of the oldest unconsumed record (estimate and upper bound), keep-up ratio (records consumed / produced), catch-up time, age of the newest stored row, time left before unread records reach Kafka's retention and the share of it already used, collector loss, records already deleted unread, and the alerts firing now. The rows below break that down into Kafka lag per partition, the consumer group, brokers, Connect, ClickHouse and the collector. Every panel's description says what is normal and what to do. It reads the `sanzu:*` series of `prometheus/rules/sanzu-ops-recording.yaml`.

**How lag time is estimated.** No exporter here reports record timestamps, so the age of the oldest unread record is read from Prometheus' own history of each partition's log end offset: the rules look back in steps (30 s, 1 m, 2 m, 5 m and so on up to 168 h) for when the log end passed the committed offset, which gives a lower and an upper bound, and the estimate interpolates between them. Steps are coarse for old backlogs (6 h apart around a day and a half). It needs history: on a new or emptied Prometheus there is no upper bound and the age can be **understated**. An age of 60 s or less counts as caught up, and ages above 168 h read as 168 h. All limits: [docs/operations-runbook.md](docs/operations-runbook.md#how-to-read-lag).

The operations alerts are in `prometheus/rules/sanzu-ops-alerts.yaml`. Each carries a `runbook_url` into [docs/operations-runbook.md](docs/operations-runbook.md), which says what it means, what to check and what to do.

| Area | Alerts (critical in **bold**) |
|---|---|
| Connect keeping up | `SanzuKafkaConsumerFallingBehind`, `SanzuKafkaLagTimeHigh` (oldest unread record over 5 m old), `SanzuKafkaPartitionStalled`, `SanzuKafkaPartitionUnconsumed`, **`SanzuKafkaConsumerGroupEmpty`**, `SanzuKafkaRebalanceStorm`, `SanzuConnectScaleCeiling` |
| Distance to loss | `SanzuKafkaRetentionHeadroomLow` (over 50% of retention used), **`SanzuKafkaRetentionHeadroomCritical`** (over 75%), **`SanzuKafkaFlowsDeletedUnread`**, `SanzuPrometheusHistoryTooShort` (Prometheus keeps less history than the two retention alerts need: 42 h for 48 h retention) |
| Kafka | `SanzuKafkaUnderReplicated`, **`SanzuKafkaUnderMinIsr`**, **`SanzuKafkaOfflinePartitions`**, `SanzuKafkaDiskFillingUp` |
| ClickHouse | `SanzuClickHouseTooManyParts`, `SanzuClickHouseInsertsDelayed`, **`SanzuClickHouseInsertsRejected`**, **`SanzuClickHouseReplicaReadonly`**, `SanzuClickHouseReplicationLag`, `SanzuClickHouseDiskFillingUp` |
| End to end | `SanzuDataStale` (newest stored row over 5 m old while the collector decodes, or no rows at all), `SanzuCollectorKafkaShortfall` |

The retention the lag is compared with is a constant, 48 h, in `prometheus/rules/sanzu-ops-retention.yaml`; it is not read from Kafka. If you change the topic's retention, change it there too (the Helm chart does this from `kafka.topics.flowsRaw.retentionHours`).

`make lag-drill` (about an hour; it first removes this checkout's Docker stack and its data, like `make down`) starts its own stack, provokes a backlog until Kafka deletes unread records, and checks what these alerts and the age estimate show: [docs/benchmarks/lag-drill.md](docs/benchmarks/lag-drill.md).

### Broker JMX exporter

The `kafka-broker` job comes from the Prometheus JMX exporter 1.7.0, a Java agent inside the broker. On the first `make up`, `kafka-jmx-agent` downloads the jar from GitHub into `deploy/docker/.cache/jmx/` and checks its pinned sha256 ([docs/versions.md](docs/versions.md)); later starts reuse that copy. Monitoring must not stop the data path, so if there is no jar with that checksum, or the agent cannot start, **Kafka starts without it**: `SanzuTargetDown` fires for `kafka-broker`, the broker panels that need JMX stay empty and `SanzuKafkaUnderMinIsr` cannot fire. Lag, offsets, under-replicated partitions and a second signal for `SanzuKafkaOfflinePartitions` come from `kafka-exporter` and are not affected. A jar with another checksum is never loaded. Without access to GitHub, set `JMX_AGENT_URL` to a mirror of the same file, or save it as `deploy/docker/.cache/jmx/jmx_prometheus_javaagent.jar`, then recreate Kafka.

### Pipeline health dashboard

Grafana dashboard **Pipeline health** (`grafana/dashboards/pipeline-health.json`, uid `sanzu-pipeline-health`, datasource uid `prometheus`) shows flows/s per tier, consumer lag, collector drops and decode errors, DLQ rate and output errors, insert latency, and enrichment misses, miss ratio and data age per processor.

```sh
make test-monitoring        # stack must be running (make up): targets up, one series per tier, panels of both health dashboards
make test-monitoring-rules  # no stack: promtool config check, rule unit tests (prometheus/tests/), checks of both health
                            # dashboards, and tests/ops_rules_mutation.sh (broken ops alerts must fail their tests)
make test-udp-loss          # make up, then flood goflow2 (fixed datagram count) and check the kernel drop metric rises
```

**UDP loss ahead of the collector (PRD M4).** `goflow2_flow_dropped_packets_total` counts packets goflow2 dropped from its own decode queue, which is bounded so a flood drops and counts instead of OOM-killing the collector ([goflow2/README.md, Queue bound](goflow2/README.md#queue-bound)). Datagrams the kernel drops because a goflow2 socket buffer is full are counted by `goflow2-netstat`, a node-exporter in goflow2's network namespace (on Kubernetes a sidecar in the goflow2 pod, `goflow2.udpMetrics`), and shown on the Pipeline health dashboard; `make test-udp-loss` floods the stack to check it. Loss on the network, on the host interface or in Docker's published-port path is still not counted. What to do when `SanzuCollectorUdpLoss` fires: [goflow2/README.md](goflow2/README.md#udp-loss).

## Load test B (benchmark gate)

`make bench-loadtest` injects goflow2 protobuf straight into `flows-raw` at a set rate (default
50,000 flows/s for 10 min) with all enrichment processors on, and reports rows/s into ClickHouse,
consumer lag, produced vs stored, time-to-queryable, CPU per tier and partition skew. It is not part
of the suite. Knobs: [loadtest/README.md](loadtest/README.md). Results and the Connect go/no-go (E8):
[docs/benchmarks/load-test-b.md](docs/benchmarks/load-test-b.md).

## Kubernetes

`deploy/helm/sanzu` deploys the same pipeline on Kubernetes (PRD D2, milestone 5). Prerequisites are the Strimzi and Altinity operators. Kafka runs with TLS + SCRAM (3 KRaft nodes, RF 3) and ClickHouse with TLS (shards x 2 replicas, Keeper x 3). goflow2 sits behind a UDP LoadBalancer, Connect runs as a Deployment, migrations run as a hook Job and backups as a CronJob. Optional ServiceMonitors/PrometheusRules are available. The chart reads `clickhouse/`, `connect/`, `goflow2/` and `grafana/` through symlinks, so it never copies them. Install, security, HA and restore: [deploy/helm/README.md](deploy/helm/README.md).

```sh
make test-helm   # chart lint + render + kubeconform with operator CRDs + contract checks (no cluster; in the suite)
make helm-kind   # full install on a throwaway kind cluster with single-pod kills (slow; not in the suite)
```

## Repo layout

| Path | Contents |
|---|---|
| `deploy/docker/` | `compose.yaml` (include list only) and one fragment per component |
| `clickhouse/config/` | Server config (cluster, Keeper, metrics), per-replica macros, users, Keeper config |
| `clickhouse/migrate.sh`, `clickhouse/migrations/` | Migration runner and numbered SQL migrations |
| `connect/` | `pipeline.yaml` (exactly-once delivery, the default) and `pipeline-at-least-once.yaml` (the 0.1.x pipeline), `dlq/` (replay, one config per mode), enrichment processor resources `processors/`, vendored proto, config unit tests |
| `connect/data/` | Enrichment data sources (CSV), builders and compiled `gen/` data ([docs/enrichment.md](docs/enrichment.md)) |
| `goflow2/`, `generator/` | Collector mapping and notes; generator notes |
| `grafana/` | Provisioning (datasources) and `dashboards/` |
| `prometheus/` | `prometheus.yaml` (scrape config), `scrape.d/` (operations scrape jobs), `rules/` (recording and alert rules), `tests/` (promtool rule tests) |
| `tests/` | `smoke.sh` (full stack), per-component smoke tests, `rollups.sh`, `dashboards.py`, `dashboards_static.py`, `monitoring*.py`/`.sh`, `operations_dashboard.py` (Sanzu operations dashboard, offline and `--live`), `ops_rules_mutation.sh` |
| `deploy/helm/` | Helm chart `sanzu` (Kubernetes) and its README |
| `docs/` | PRD, schema, pinned versions, operations runbook, benchmarks |

## Extending

- **Compose fragment:** add `deploy/docker/<name>.yaml` with its own services and volumes. Use no `container_name`, publish host ports only as `${VAR:-default}`, and set memory limits and a healthcheck. Then add one line to the `include:` list in `deploy/docker/compose.yaml`. To wait for the schema, depend on `clickhouse-migrate` with `condition: service_completed_successfully`.
- **ClickHouse migration:** add `clickhouse/migrations/NNNN_<name>.sql` with the next number. Use `IF NOT EXISTS` and `ON CLUSTER '{cluster}'` on every DDL, and keep changes additive (PRD S9). The runner applies new files on the next `make up` and records them in `sanzu.schema_migrations`; it never re-runs a recorded file. Document new columns in `docs/schema.md`.
- **Connect processor:** processors are resources in `connect/processors/*.yaml` that `pipeline.yaml` calls by name. A processor receives the row (all `flows` columns) and may only overwrite its own columns and append its name to `enrich_missing`. Add a unit test under `connect/tests/` and run `make test`.

## License

Sanzu is licensed under the [Apache License, Version 2.0](LICENSE). The software it is built from (goflow2, Kafka, Redpanda Connect, ClickHouse, Grafana and others) keeps its own licences; the two published images carry the texts in `/licenses` ([docs/versions.md](docs/versions.md#licence-texts-in-the-published-images)).

## Known limits

- The NetFlow v5 `generator` sends `sampling_rate` 0 and interface indexes 0, and the occasional record has 0 bytes or packets. `flowgen` covers sFlow, NetFlow v9 and IPFIX with real rates and interfaces, but with one fixed template each; real exporters' template variety is still untested (PRD T2). `flowgen` runs as root with only `CAP_NET_RAW`, to send v9/IPFIX from the inventory source addresses (see `generator/README.md`).
- The enrichment processors (exporter, interface, GeoIP, prefix) are real, but they ship with sample data. The default GeoIP DB is **synthetic test data**: switch to DB-IP Lite or MaxMind as described in [docs/enrichment.md](docs/enrichment.md).
- Docker credentials are plaintext defaults, for local testing only (PRD X2): ClickHouse `default` has no password, `grafana`/`grafana` is read-only, and the Grafana login is admin/admin. Kafka and ClickHouse run without TLS.
- Single Kafka broker and single Keeper node, with no replication of Kafka data.
- Grafana installs the ClickHouse plugin on first start, so it needs internet access then. The broker's JMX exporter jar is also downloaded on first start; without it the stack still starts ([Broker JMX exporter](#broker-jmx-exporter)).
- Lag age and retention headroom are estimates from Prometheus' history, not record timestamps ([Operations dashboard and alerts](#operations-dashboard-and-alerts)). `SanzuKafkaFlowsDeletedUnread` can miss a loss, so a quiet alert is not proof that nothing was deleted unread. The retention alerts need Prometheus to keep at least 42 h of history for 48 h retention ([runbook](docs/operations-runbook.md#how-to-read-lag)); `SanzuPrometheusHistoryTooShort` fires while it keeps less, for example for 42 h after a new Prometheus.
- No Alertmanager in Docker: alerts are visible in Prometheus only. UDP loss is measured only at goflow2's sockets, not on the network or host (see Monitoring).
- The goflow2 producer (acks=all, idempotent) can still lose flows: for example when Kafka is unreachable for longer than its retry budget (counted in `goflow2_kafka_dropped_flows_total`, alert `SanzuCollectorKafkaDrops`), or if the process is killed before it delivered its buffer (not counted). It was tested on the k3s lab at about 40-70 flows/s; its throughput limit (one in-flight produce per broker) has not been measured ([goflow2-producer.md](docs/benchmarks/goflow2-producer.md)). 0.1.1 ran stock goflow2 (acks=1).
