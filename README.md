# Sanzu

Sanzu is a self-hosted NetFlow/IPFIX/sFlow pipeline. **goflow2** collects flows and publishes them to **Kafka**. **Redpanda Connect** decodes, normalizes and enriches them and writes them to a replicated **ClickHouse** cluster, which **Grafana** queries. Requirements and design are in the PRD: [docs/prd-netflow-pipeline.md](docs/prd-netflow-pipeline.md). This repo currently holds milestone 1: the full Docker stack with a flow generator.

## Quick start

Needs Docker with Compose v2 (`docker compose`), `make`, `curl`.

```sh
make up      # start the stack and wait until every service is healthy
make smoke   # make up, then check flows reach ClickHouse within 60 s (stack keeps running)
make test    # checks that need no stack (Connect lint + config unit tests, dashboard static check)
make ps      # list containers;  make logs [SERVICE=connect]
make down    # stop and delete containers, networks and volumes
```

Host ports and the Compose project name come from `./.env` when present. In the agent fleet, `<HUB>/.aitools/bin/setup-worktree` writes a `.env` per worktree so parallel stacks don't collide. Without `.env`, the defaults below apply.

| Variable | Default | Service |
|---|---|---|
| `CLICKHOUSE_HTTP_PORT` | 8123 | clickhouse-01 HTTP |
| `CLICKHOUSE_NATIVE_PORT` | 9000 | clickhouse-01 native |
| `KAFKA_PORT` | 9092 | Kafka external listener (`localhost:$KAFKA_PORT`) |
| `CONNECT_HTTP_PORT` | 4195 | Connect HTTP API and metrics |
| `GOFLOW2_METRICS_PORT` | 8080 | goflow2 metrics |
| `NETFLOW_PORT` | 2055/udp | goflow2 NetFlow v5/v9 + IPFIX |
| `SFLOW_PORT` | 6343/udp | goflow2 sFlow |
| `GRAFANA_PORT` | 3000 | Grafana (admin/admin) |

To send flows from a real exporter, point it at `localhost:$NETFLOW_PORT` (UDP, NetFlow v5/v9 or IPFIX) or `localhost:$SFLOW_PORT` (sFlow).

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
| `kafka` | apache/kafka 4.4.0 (KRaft) | `kafka:9092` | |
| `kafka-init` | apache/kafka | n/a | One-shot: creates `flows-raw` (24 partitions, 48 h) and `flows-dlq`. |
| `goflow2` | goflow2 v2.2.7 | `goflow2:2055/udp`, `:6343/udp`, `:8080/metrics` | Writes binary FlowMessage keyed by exporter. |
| `generator` (x2) | nflow-generator | n/a | NetFlow v5 mock exporters, about 40 flows/s total. |
| `connect` | Redpanda Connect 4.121.0 | `connect:4195` (`/ready`, `/metrics`) | Consumer group `sanzu-connect`. |
| `grafana` | Grafana 13.3.2 + ClickHouse plugin 4.25.0 | `grafana:3000` | Datasource uid `clickhouse`, read-only user `grafana`. |

The `flows` columns are listed in [docs/schema.md](docs/schema.md).

## Rollups and dashboards

Materialized views fill three rollup tables from every insert into `flows`: `flows_1m` (kept 7 days), `flows_5m` (90 days) and `flows_1h` (365 days). They have the same columns as `flows`, without addresses and ports, plus a `flow_count` measure. Details: [docs/rollups.md](docs/rollups.md).

Grafana provisions four dashboards in folder **Sanzu**: Traffic overview, Top talkers, Exporters and interfaces, and Raw flow search. Dashboards 1-3 pick `flows` or a rollup from the selected time range, through a hidden `table` variable. Raw search reads `flows` only, so it covers the last 15 days. Conventions: [grafana/dashboards/README.md](grafana/dashboards/README.md).

```sh
make test-rollups     # make up, then tests/rollups.sh (schema, exact sums, live rows)
make test-dashboards  # make up, then tests/dashboards.py (provisioning, table rule, every panel query)
```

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
| `connect/` | `pipeline.yaml`, enrichment processor resources `processors/`, vendored proto, config unit tests |
| `goflow2/`, `generator/` | Collector mapping and notes; generator notes |
| `grafana/` | Provisioning (datasources) and `dashboards/` |
| `tests/` | `smoke.sh` (full stack), per-component smoke tests, `rollups.sh`, `dashboards.py`, `dashboards_static.py` |
| `deploy/helm/` | Helm chart `sanzu` (Kubernetes) and its README |
| `docs/` | PRD, schema, pinned versions |

## Extending

- **Compose fragment:** add `deploy/docker/<name>.yaml` with its own services and volumes. Use no `container_name`, publish host ports only as `${VAR:-default}`, and set memory limits and a healthcheck. Then add one line to the `include:` list in `deploy/docker/compose.yaml`. To wait for the schema, depend on `clickhouse-migrate` with `condition: service_completed_successfully`.
- **ClickHouse migration:** add `clickhouse/migrations/NNNN_<name>.sql` with the next number. Use `IF NOT EXISTS` and `ON CLUSTER sanzu` on every DDL, and keep changes additive (PRD S9). The runner applies new files on the next `make up` and records them in `sanzu.schema_migrations`; it never re-runs a recorded file. Document new columns in `docs/schema.md`.
- **Connect processor:** processors are resources in `connect/processors/*.yaml` that `pipeline.yaml` calls by name. A processor receives the row (all `flows` columns) and may only overwrite its own columns and append its name to `enrich_missing`. Add a unit test under `connect/tests/` and run `make test`.

## Known limits

- The generator speaks NetFlow v5 only. It sends `sampling_rate` 0 and interface indexes 0, and the occasional record has 0 bytes or packets. The IPFIX generator was tried and dropped (see `generator/README.md`).
- The enrichment processors are no-op stubs in milestone 1: exporter, interface, GeoIP and prefix columns stay empty.
- Docker credentials are plaintext defaults, for local testing only (PRD X2): ClickHouse `default` has no password, `grafana`/`grafana` is read-only, and the Grafana login is admin/admin. Kafka and ClickHouse run without TLS.
- Single Kafka broker and single Keeper node, with no replication of Kafka data.
- Grafana installs the ClickHouse plugin on first start, so it needs internet access then.
- Prometheus monitoring comes in a later milestone. On Kubernetes, goflow2 v2.2.7 produces to Kafka with acks=1 (hard-coded), so a broker crash can drop a few ms of unacknowledged records (see deploy/helm/README.md).
