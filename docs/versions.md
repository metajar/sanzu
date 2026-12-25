# Pinned versions

Every image and plugin the repo uses, pinned exactly. Update a version here and where it is used in the same change. Versions were picked on 2026-12-04 unless noted otherwise.

## Runtime stack (`deploy/docker/`)

| Component | Pin | Used in | Reason / source |
|---|---|---|---|
| ClickHouse server | `clickhouse/clickhouse-server:26.8.55.16` | `clickhouse.yaml` (`clickhouse-01`, `clickhouse-02`, `clickhouse-migrate`, `clickhouse-ready`) | Latest patch of the 26.8 LTS line on 2026-12-04 (`version_describe` reports `v26.8.55.16-lts`). |
| ClickHouse Keeper | `clickhouse/clickhouse-keeper:26.8.55.16` | `clickhouse.yaml` (`clickhouse-keeper`) | Same version as the server. |
| Kafka | `apache/kafka:4.4.0` | `kafka.yaml` (`kafka`, `kafka-init`) | Official Apache image, KRaft single broker. |
| goflow2 | `ghcr.io/metajar/sanzu-goflow2` (Sanzu build of `netsampler/goflow2` v2.2.7, commit `74af41be`) | `collector.yaml` (`goflow2`), `deploy/helm/sanzu/values.yaml` `images.goflow2` | Latest release (BSD-3-Clause) plus one patch to the Kafka producer (acks, retries, buffer, drop counter), built from `goflow2/build/` (`make goflow2-image`). Base images pinned by digest. No newer upstream tag exists; do not use `latest`/`v2`, which are not release builds. See `goflow2/README.md`. |
| goflow2 `flow.proto` | v2.2.7, commit 74af41be | `connect/proto/flow.proto` | Vendored unchanged; must match the goflow2 image. See `connect/proto/README.md`. |
| Flow generator | `networkstatic/nflow-generator@sha256:e8a187f9f68abc8bf45b26d2091a9dc3baa63feea5048d8608e1f42c2f6146fd` | `collector.yaml` (`generator`) | NetFlow v5, Apache-2.0. The only published tag is `latest` (2024-05-07), so it is pinned by digest. The Java IPFIX generator was dropped (it leaked memory; see `generator/README.md`). |
| Demo exporters (`flowgen`) | `python:3.13.18-alpine3.24` (same pin as the test image below) | `demo.yaml` (`flowgen`) | `generator/flowgen.py`, standard library only, no third-party encoder: sFlow v5, NetFlow v9 and IPFIX (hand-written, templates and sampling options re-sent every 10 s). Added in 0.1.1. |
| Prometheus JMX exporter (javaagent) | `jmx_prometheus_javaagent-1.7.0.jar`, sha256 `0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9` | `kafka.yaml` (`kafka-jmx-agent` caches it in `deploy/docker/.cache/jmx/`, `kafka` loads it) | Broker JMX metrics (job `kafka-broker`) with the rules of the chart's Strimzi ConfigMap (`kafka-jmx.yaml`). From the project's GitHub release (published 2026-10-06; Maven Central's newest `jmx_prometheus_javaagent` was 1.0.1 on 2026-12-08); the checksum equals the release's `.sha256` file. Apache-2.0. The fetch runs on the Kafka image, only when the cached copy is missing or wrong; `JMX_AGENT_URL` points it at a mirror. Monitoring never stops the data path: with no jar of this sha256 (or an agent that cannot start) the broker starts without it, `up{job="kafka-broker"}` is 0 and `SanzuTargetDown` fires; an unverified jar is never loaded. |
| node-exporter | `prom/node-exporter:v1.13.1` | `collector.yaml` (`goflow2-netstat`), `kafka.yaml` (`kafka-disk`), `deploy/helm/sanzu/values.yaml` `images.nodeExporter` | Kernel UDP counters of goflow2's network namespace (PRD M4, added in 0.1.1). Latest release on 2026-12-08 (published 2026-11-19). Index digest `sha256:7296504d4ada44b7d7ab4431e27e9f9900d8488f8d55842f4b12ae2704e16dfe`. Apache-2.0. |
| Redpanda Connect (Sanzu build) | `sanzu-connect:<VERSION>`, built from `github.com/redpanda-data/connect/v4` v4.124.0 (benthos v4.86.0) by `enrichers/build/Dockerfile` with `golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34` on `busybox:1.38.0-glibc@sha256:99813cb178ace2cd9c6c53ee3bddef5d2f5708aa438335111d7a9e3c5e1aaebe` | `connect.yaml` (`connect`), `tests/smoke_connect.sh`, `tests/enrichment_*.sh`, `tests/enrichers_*.sh` | ETL runtime with the Sanzu enrichers. Only the Apache-2.0 component packages the configs use are linked. No Redpanda Community License code is linked: the one file that Connect's Apache-2.0 Kafka package imports (`internal/serviceaccount`) is replaced by our own, so Redpanda Cloud service accounts do not work in this build. The build fails if such a file is linked (`enrichers/build/license-check.sh`). The stock image links every enterprise component. Go 1.27.4 is what Connect 4.124.0 requires. |
| Redpanda Connect (stock) | `redpandadata/connect:4.121.0` | `connect/tests/fixtures/gen.sh`, `tests/helm/kind/producer.yaml`, test helper containers, `loadtest/` | For tools, tests and the load generator only; the pipeline does not run it, so it stays at 4.121.0. Only Apache-2.0 components are used. |
| NetBox test double | built by `deploy/docker/netbox-double.Dockerfile` from `enrichers/netbox/netboxtest`, with the same pinned `golang` and `busybox` images as the Sanzu build | `enrichers-demo.yaml` (`netbox-double`; `make up-enrichers`, `make test-enrichers-e2e`, `loadtest/`) | Demo and tests only. Not NetBox. |
| Grafana | `grafana/grafana:13.3.2` | `grafana.yaml` (`grafana`) | Current Grafana release. |
| Prometheus | `prom/prometheus:v3.16.0` | `monitoring.yaml` (`prometheus`), `tests/monitoring_rules.sh` (`promtool`) | Latest stable release on 2026-12-05 (v3.17.0 was still a release candidate). |
| Kafka exporter | `danielqsj/kafka-exporter:v1.11.0` | `monitoring.yaml` (`kafka-exporter`) | Kafka brokers expose only JMX; this gives broker, offset and consumer-group lag metrics. v1.12.0 was one week old on 2026-12-05, so the previous release is pinned. Runs with `--kafka.version=3.9.0` against Kafka 4.4 (checked live). |
| ClickHouse datasource plugin | `grafana-clickhouse-datasource@4.25.0` | `grafana.yaml` (`GF_PLUGINS_PREINSTALL_SYNC`) | Official ClickHouse plugin, installed when Grafana starts (needs network access on first start). |

## Licence texts in the published images

`sanzu-connect` and `sanzu-goflow2` carry `/licenses`: the licence and notice files of every Go module linked into the program and of Go, `INDEX.tsv` (module, version, licences, files, source) and `README.txt` (upstream version, changed files, base image and its packages, and where the sources are). The image build collects them (`enrichers/licences/`), from the sources it compiles, and fails if the index differs from the binary, if the image's licences label differs from the index, on a module without a licence file or with a text the tool does not know, and on a licence other than Apache-2.0, BSD, MIT or ISC. `tests/licences_image.sh` (in `make test-enrichers`) checks the finished images.

**An exception is a licensing decision, not a build fix.** It goes into `enrichers/licences/connect.json` or `goflow2.json` as one module and one licence with its reason (`composite`, for a file that holds terms the tool does not know, also with the file's sha256: read the file first). An exception that no longer applies fails the build. A `licenses/` directory in a module's root must be named there under `extra`. After a change of dependencies the licences label may need the new value the failing build prints (`IMAGE_LICENSES` in the two Dockerfiles). A new release changes `ARG SANZU_RELEASE` in both (`make test-release` checks).

## Kubernetes (`deploy/helm/`)

The chart reuses the runtime images above (ClickHouse, Keeper, goflow2 and its node-exporter sidecar, Grafana and its plugin) from `deploy/helm/sanzu/values.yaml` `images:`. Connect is the Sanzu build, `images.connect: ghcr.io/metajar/sanzu-connect` tagged with the chart's `appVersion` (see [deploy/helm/README.md](../deploy/helm/README.md#connect-image); the stock image is refused at render time). Kubernetes adds:

| Component | Pin | Used in | Reason / source |
|---|---|---|---|
| Strimzi operator + CRDs | `1.3.1` (API `kafka.strimzi.io/v1`) | prerequisite; `tests/helm/schemas.sh`, `tests/helm_kind.sh` | Latest release on 2026-12-05. Needs Kubernetes >= 1.32. |
| Kafka on Kubernetes | `4.3.2` | `values.yaml` `kafka.version` | Newest Kafka that Strimzi 1.3.1 supports. **Differs from Docker (apache/kafka 4.4.0) on purpose**; the clients (goflow2's sarama at protocol 2.8.0, Connect's franz-go) work with both. Move to 4.4.x when Strimzi supports it. |
| Altinity clickhouse-operator + CRDs | `0.27.4` | prerequisite; `tests/helm/schemas.sh`, `tests/helm_kind.sh` | Latest release on 2026-12-05. CHI + CHK (Keeper); passwords via `valueFrom.secretKeyRef`. |
| prometheus-operator CRDs | `v0.95.2` | `tests/helm/schemas.sh` (schemas only), `tests/helm_kind.sh` | ServiceMonitor, PodMonitor, PrometheusRule. Not needed unless `monitoring.*` is enabled. |
| cert-manager CRDs | `v1.21.3` | `tests/helm/schemas.sh` (schemas only) | `Certificate` when `clickhouse.tls.certManager.issuerRef` is set. Optional. |

## Kubernetes test tooling (`tests/helm/tools.sh`)

Downloaded on demand, sha256-checked, into `$SANZU_TOOLS_DIR` (default `~/.cache/sanzu/tools`). Nothing is installed system-wide.

| Tool | Pin | Use |
|---|---|---|
| helm | `v4.3.2` | lint/template (`make test-helm`), install (`make helm-kind`). The chart is `apiVersion: v2` and also works with Helm 3. |
| kubeconform | `v0.8.0` | strict schema validation against Kubernetes 1.35.0 + the CRDs above |
| kubectl | `v1.37.3` | `make helm-kind` |
| kind | `v0.33.0`, node `kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0` | `make helm-kind` |

`make helm-kind` also reuses the generator and Connect images above. The acks=all marker producer runs on `redpandadata/connect:4.121.0`, because kcat 1.7.1's bundled librdkafka fails SCRAM authentication against Kafka 4.3.

## Test-only images

| Image | Pin | Used in | Reason |
|---|---|---|---|
| Bento | `ghcr.io/warpstreamlabs/bento:1.23.0` | `tests/enrichment_mmdb.sh` | Checks that GeoIP lookups in a `.mmdb` file give the same results under the MIT-licensed Bento fork (fallback runtime). |
| Bento (Sanzu build) | `github.com/warpstreamlabs/bento` v1.23.0, built by `enrichers/build/Dockerfile` (target `bento`) | `tests/smoke_connect.sh`, `tests/enrichment_check.sh`, `tests/enrichment_degraded.sh` | The fallback runtime with the same enrichers (PRD E2). The Connect config also lints and passes its unit tests on it. |
| kcat | `edenhill/kcat:1.7.1` | `tests/smoke_collector.sh`, the DLQ, provenance and fault tests, `clickhouse/audit/provenance.py` | Reads `flows-raw` with keys to check the collector's output; reads and writes test records and offsets. |
| Python | `python:3.13.18-alpine3.24` | `tests/smoke_collector.sh`, `tests/udp_loss.sh` (flood senders), other tests, `loadtest/` | Decodes FlowMessage records with the stdlib. Exact patch tag (image built 2026-11-05, index digest `sha256:9ef1a599f863…`). |
| busybox | `busybox` (not pulled) | `tests/smoke_connect.sh` | Stand-in service in a `docker compose config` check only; never pulled or run. |
| SeaweedFS | `chrislusf/seaweedfs:4.55@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9` | `tests/helm/kind/s3.yaml` | In-cluster S3 for the backup check in `make helm-kind`. MinIO's images are no longer published on Docker Hub or quay.io. |
