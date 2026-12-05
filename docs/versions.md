# Pinned versions

Every image and plugin the repo uses, pinned exactly. Update a version here and where it is used in the same change. Versions were picked in the docker-stack research on 2026-12-04 unless noted otherwise.

## Runtime stack (`deploy/docker/`)

| Component | Pin | Used in | Reason / source |
|---|---|---|---|
| ClickHouse server | `clickhouse/clickhouse-server:26.8.55.16` | `clickhouse.yaml` (`clickhouse-01`, `clickhouse-02`, `clickhouse-migrate`, `clickhouse-ready`) | Latest patch of the 26.8 LTS line on 2026-12-04 (`version_describe` reports `v26.8.55.16-lts`). |
| ClickHouse Keeper | `clickhouse/clickhouse-keeper:26.8.55.16` | `clickhouse.yaml` (`clickhouse-keeper`) | Same version as the server. |
| Kafka | `apache/kafka:4.4.0` | `kafka.yaml` (`kafka`, `kafka-init`) | Official Apache image, KRaft single broker. |
| goflow2 | `netsampler/goflow2:v2.2.7` | `collector.yaml` (`goflow2`) | Latest release (BSD-3-Clause). Do not use `latest`/`v2`, which are not release builds. See `goflow2/README.md`. |
| goflow2 `flow.proto` | v2.2.7, commit 74af41be | `connect/proto/flow.proto` | Vendored unchanged; must match the goflow2 image. See `connect/proto/README.md`. |
| Flow generator | `networkstatic/nflow-generator@sha256:e8a187f9f68abc8bf45b26d2091a9dc3baa63feea5048d8608e1f42c2f6146fd` | `collector.yaml` (`generator`) | NetFlow v5, Apache-2.0. The only published tag is `latest` (2024-05-07), so it is pinned by digest. The IPFIX generator was dropped (see `generator/README.md`). |
| Redpanda Connect | `redpandadata/connect:4.121.0` | `connect.yaml` (`connect`), `tests/smoke_connect.sh`, `connect/tests/fixtures/gen.sh` | ETL runtime. Only Apache-2.0 components are used. |
| Grafana | `grafana/grafana:13.3.2` | `grafana.yaml` (`grafana`) | Current Grafana release. |
| Prometheus | `prom/prometheus:v3.16.0` | `monitoring.yaml` (`prometheus`), `tests/monitoring_rules.sh` (`promtool`) | Latest stable release on 2026-12-05 (v3.17.0 was still a release candidate). Picked in the monitoring task. |
| Kafka exporter | `danielqsj/kafka-exporter:v1.11.0` | `monitoring.yaml` (`kafka-exporter`) | Kafka brokers expose only JMX; this gives broker, offset and consumer-group lag metrics. v1.12.0 was one week old on 2026-12-05, so the previous release is pinned. Runs with `--kafka.version=3.9.0` against Kafka 4.4 (checked live). Picked in the monitoring task. |
| ClickHouse datasource plugin | `grafana-clickhouse-datasource@4.25.0` | `grafana.yaml` (`GF_PLUGINS_PREINSTALL_SYNC`) | Official ClickHouse plugin, installed when Grafana starts (needs network access on first start). |

## Test-only images

| Image | Pin | Used in | Reason |
|---|---|---|---|
| Bento | `ghcr.io/warpstreamlabs/bento:1.23.0` | `tests/smoke_connect.sh` | Proves the Connect config also lints and passes its unit tests under the MIT-licensed Bento fork (fallback runtime). |
| kcat | `edenhill/kcat:1.7.1` | `tests/smoke_collector.sh` | Reads `flows-raw` with keys to check the collector's output. |
| Python | `python:3.13-alpine` | `tests/smoke_collector.sh` | Decodes FlowMessage records with the stdlib. **Not exact:** this tag floats across 3.13.x patch releases; pin a patch tag or digest if that matters. |
| busybox | `busybox` (not pulled) | `tests/smoke_connect.sh` | Stand-in service in a `docker compose config` check only; never pulled or run. |
