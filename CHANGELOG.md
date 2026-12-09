# Changelog

All notable changes to Sanzu. The version in [`VERSION`](VERSION) is the single source of
truth; the Helm chart's `version` and `appVersion` equal it (`make test-release` checks).
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/). How to cut a release: [docs/release-checklist.md](docs/release-checklist.md).

## [Unreleased]

### Added

- **Enrichers** ([docs/enrichers.md](docs/enrichers.md)): add columns from sources outside the flow,
  through a Go SDK or a small HTTP protocol (`remote`), cached inside Connect. Three ship, all off by
  default: `netbox_device`, `netbox_interface` (NetBox 4.x) and `customer` (a CSV file or URL of
  customer prefixes). New columns (migrations `0300`-`0302`, additive) and `enrich_missing` flags
  `<name>`, `<name>:unavailable`, `<name>:stale`. `sanzu-enrich` scaffolds, tests and previews an
  enricher.
- Helm values `enrichers.*`, `connect.goMemLimit`, `connect.extraCaSecrets`, `connect.enrichSnapshots`;
  Docker `make up-enrichers` (with a NetBox test double); alerts in
  `prometheus/rules/sanzu-enrichers.yaml`; `make test-enrichers-e2e`.

### Changed

- Redpanda Connect is now the Sanzu build (`sanzu-connect`, same upstream 4.121.0 plus the enrichers),
  in Docker and in the chart (`images.connect`, default `ghcr.io/metajar/sanzu-connect:<appVersion>`).
  **On upgrade:** if you override `images.connect` with the stock image the render now fails; publish
  or mirror the Sanzu image first.

## [0.1.1] - 2026-12-08

Resolves these 0.1.0 known limitations: no DLQ replay tool; migrations ran as a
`post-install,post-upgrade` hook, so a release that added a column could route rows to `flows-dlq`
until the hook finished; `kafka.topics.*.name` and `clickhouse.cluster` were not wired through; the
generator spoke NetFlow v5 only; UDP loss ahead of goflow2 was not exported (entries below).

### Added

- **DLQ replay** ([docs/dlq-replay.md](docs/dlq-replay.md)): inspect `flows-dlq` (`--dry-run`: counts
  and samples, writes and commits nothing) and re-send records once the cause is fixed, filtered by
  error class (`decode:`, `insert:<ClickHouse code>`) and time range. Rows ClickHouse rejected are
  inserted again one per INSERT; records that failed to decode go back to `flows-raw`. Runs in the
  pinned Connect image: `make dlq-replay ARGS=...` on the Docker stack, a one-off Job on Kubernetes
  (`dlqReplay.*`, rendered with `helm template --show-only templates/connect/dlq-replay.yaml`).
  Resumable: progress is the offset of its own consumer group (`sanzu-dlq-replay`), committed only
  after ClickHouse or Kafka acknowledged. Guarantee: each record is replayed once per group, except
  the last ~1 s of a run killed hard (or an INSERT that completed but whose reply timed out): those
  are sent again, insert rows then covered only by the token below and decode records stored twice.
  Rows dead-lettered from a batched input (which may already be stored) are skipped unless
  `--include-batched`; insert records written by 0.1.0 (no `sanzu_stage` header, batching unknown)
  are skipped unless `--include-legacy`. A per-row `insert_deduplication_token` (with
  `async_insert=0`, `distributed_foreground_insert=1`, `insert_deduplicate=1` and
  `deduplicate_blocks_in_dependent_materialized_views=1` pinned per request) is a best-effort net
  within ClickHouse's dedup window on a single shard only. Tested by `make test-dlq-replay` (exact
  row counts, second run a no-op, 0.1.0 and batched records, outage during a replay).
- `flows-dlq` records carry headers `sanzu_stage` (`decode` / `insert`) and `sanzu_input_batch` besides
  `sanzu_error`; a replayed record that fails again carries `sanzu_replay_run` / `sanzu_replay_of`.
- Helm render checks: `tests/helm/values/custom-names.yaml` with `tests/helm/assert_names.py`, every
  case also rendered with `--is-upgrade` (`tests/helm/assert_migrations.py`); `make helm-kind` gained
  an upgrade phase (a migration adding a column + Connect writing it: the migrate Job completes
  before any new Connect pod is created, no record reaches `flows-dlq`; skip with
  `SANZU_KIND_UPGRADE=0`) and a DLQ replay phase (the replay Job over TLS/SCRAM: dry run writes
  nothing, replay stores each rejected row exactly once, a second run replays none; skip with
  `SANZU_KIND_REPLAY=0`).
- **NetFlow v9 and IPFIX in the Docker demo**: `flowgen` (`generator/flowgen.py`, Python standard
  library, replaces `sflow-demo`) sends sFlow, NetFlow v9 and IPFIX, each with a real sampling rate
  (v9/IPFIX through a samplingInterval options record, re-sent with the templates every 10 s) and
  non-zero ifIndexes on inventory interfaces; `FORMATS` selects any of them. New sample exporters
  edge-4 (192.0.2.3, NetFlow v9, 1:100) and edge-5 (192.0.2.4, IPFIX, 1:2000) in
  `connect/data/exporters.csv` / `interfaces.csv`. Memory stays flat (about 8 MiB over a 12.8-minute run).
  `make test-flowgen` checks per exporter that rows reach `sanzu.flows` with the right address,
  flow type, sampling rate, interfaces and enrichment. Resolves the 0.1.0 limit "the generator
  speaks NetFlow v5 only" (the v5 `generator` itself is unchanged).
- **UDP loss ahead of the collector** (PRD M4): packets the kernel drops on goflow2's sockets (full
  receive buffer) are exported by a node-exporter 1.13.1 in goflow2's network namespace (Docker
  service `goflow2-netstat`; Helm sidecar `udp-metrics`, values `goflow2.udpMetrics.enabled`,
  default on, and `images.nodeExporter`; no extra privileges, pod security restricted), scraped as
  job `goflow2-udp`. Recording rules `sanzu:collector_udp_rcvbuf_drops:rate1m` and
  `sanzu:collector_udp_loss:ratio_rate5m`, alert `SanzuCollectorUdpLoss` (> 0.1% for 5 minutes), a
  Pipeline health panel, and `make test-udp-loss` (floods goflow2 and checks the metric rises).
  Resolves the 0.1.0 limit "UDP loss ahead of goflow2 is not exported".

### Changed

- **Helm: migrations before rollout.** The migrations Job is a `post-install,pre-upgrade` hook (was
  `post-install,post-upgrade`): on upgrade it finishes before Helm applies any upgraded resource,
  Connect included, so a release may add a column and write it. An upgrade now fails, with nothing
  applied, if ClickHouse is unreachable or a migration fails. Migrations must stay additive: they run
  against the deployed ClickHouse while the old Connect still writes. The migration-files ConfigMap
  is a hook too, renamed `<fullname>-clickhouse-migrations-hook`; `helm uninstall` leaves it and the
  Job behind. No values change; use `--timeout 20m` on upgrades too. See
  [deploy/helm/README.md](deploy/helm/README.md#migrations-and-upgrades).
- **Helm: names wired through.** `kafka.topics.flowsRaw.name`, `kafka.topics.flowsDlq.name`,
  `kafka.connectGroup` and `clickhouse.cluster` now reach goflow2's topic, Connect's topics and group
  (new env `KAFKA_TOPIC_RAW`, `KAFKA_TOPIC_DLQ`, `KAFKA_CONSUMER_GROUP` in `connect/pipeline.yaml`,
  defaults unchanged), KafkaTopics and ACLs, the Kafka Exporter filters, the alert rules, the
  Pipeline health dashboard, the migrations and the backup CronJob. The chart refuses topic names
  with upper case or `_`, identical raw and DLQ topics, unusual group names, and a `clickhouse.cluster`
  that is not lower-case letters, digits and `-` of at most 15 characters. Set names at install
  time; renaming them on a running release is not supported.
- **Migrations use the `{cluster}` macro** (`ON CLUSTER '{cluster}'`, `Distributed('{cluster}', ...)`).
  Applied migrations are not re-run, so existing tables are unchanged. A ClickHouse not managed by the
  chart or the Docker stack must define the `cluster` macro equal to `CLUSTER`, or `migrate.sh` stops.
- **Values:** `kafka.kafkaExporter.groupRegex` / `topicRegex` default to `""` (derived from the names;
  default names render as before). Upgrade step: with custom names, drop any old explicit value of
  these two, including one carried by `--reuse-values`. New block `dlqReplay` (disabled).
- **Helm ACLs:** the Connect KafkaUser also gets Write on the raw topic, Read on the DLQ topic and Read
  on consumer groups prefixed `dlqReplay.group`, for the replay Job. Upgrade step: `helm upgrade`
  before running the replay Job. Upgrade note: DLQ records written by 0.1.0 are skipped by the
  replay (`skipped_legacy`); if the 0.1.0 install never set `connect.pipeline.inputBatchCount` above
  1, replay them with `--include-legacy` / `dlqReplay.includeLegacy=true`.
- Docker service `sflow-demo` is now `flowgen`. It runs as root with every capability dropped except
  `NET_RAW`, to send NetFlow v9/IPFIX from the inventory source addresses (goflow2 takes the
  exporter address from the UDP source). Its sFlow env `PORT` is now `SFLOW_PORT`.
- Helm: the goflow2 pod gets a second container (`udp-metrics`, port 9100) and a PodMonitor
  `<release>-goflow2-udp` when `monitoring.serviceMonitors.enabled`. Set
  `goflow2.udpMetrics.enabled: false` to keep the 0.1.0 pod shape.

### Known limitations

- A hard UDP flood can run goflow2 out of memory: its default internal queue holds 1,000,000
  packets per listener (9000-byte buffers), more than the 256M (Docker) / 512Mi (Helm) limit
  (present in 0.1.0 too; see `goflow2/README.md`, *UDP loss*). `make test-udp-loss` sends a fixed
  datagram count so it stays below that.
- goflow2 v2.2.7 does not set `SO_RCVBUF`: its sockets get the host's `net.core.rmem_default`.

## [0.1.0] - 2026-12-05

First release, for an internal **pilot** below the measured capacity (see "Sizing" below).
Requirements: [docs/prd-netflow-pipeline.md](docs/prd-netflow-pipeline.md). Pinned versions:
[docs/versions.md](docs/versions.md).

### Added

- **Docker stack** (PRD milestone 1, `deploy/docker/`, `make up` / `make smoke`): goflow2 v2.2.7
  (NetFlow v5/v9, IPFIX, sFlow) -> Kafka `flows-raw` (24 partitions) -> Redpanda Connect 4.121.0 ->
  replicated ClickHouse 26.8 LTS (2 replicas + Keeper, distributed tables) -> Grafana 13.3, with
  demo flow sources (NetFlow v5 generator, sFlow demo agents).
- **Schema, rollups and dashboards** (milestone 2): `sanzu.flows` (43 columns, `docs/schema.md`),
  `flows_1m` / `flows_5m` / `flows_1h` rollups via materialized views (`docs/rollups.md`), idempotent
  migrations, dashboards Traffic overview, Top talkers, Exporters and interfaces, Raw flow search,
  with a per-range table choice and a "Count" filter for boundary counting (no double counting of
  a flow seen at several exporters).
- **Enrichment** (milestone 3, `docs/enrichment.md`): exporter, interface, own-prefix and GeoIP/ASN
  processors from CSV and MMDB sources compiled into `connect/data/gen/`; misses are stored and
  flagged in `enrich_missing`, never dropped; a missing or corrupt data file degrades only its
  processor. Sampling rate from inventory, export-interval resolution, exporter onboarding guide
  (`docs/onboarding-exporter.md`).
- **Error handling**: undecodable records and rows ClickHouse rejects go to Kafka `flows-dlq` with
  the error in header `sanzu_error`; transient ClickHouse errors are retried without limit; offsets
  are committed only after ClickHouse acknowledges (at-least-once).
- **Monitoring** (PRD 7.7): Prometheus with goflow2, Kafka (kafka-exporter), Connect and ClickHouse
  scrapes, recording and alert rules with promtool unit tests (lag, drops, DLQ, unknown exporters
  and sampling rates), pipeline health dashboard.
- **Helm chart** `deploy/helm/sanzu` (milestone 5): Strimzi Kafka (KRaft, TLS + SCRAM, ACLs),
  Altinity ClickHouse + Keeper (TLS, per-purpose users, NetworkPolicy, query-log TTL), goflow2
  behind a UDP LoadBalancer, Connect replicas in one consumer group, migrations hook Job, S3 backups,
  restricted pod security; no sample enrichment data unless `connect.sampleData=true`. Tested with
  lint/kubeconform (`make test-helm`) and a kind install with one pod killed per tier
  (`make helm-kind`).
- **Connect autoscaling** (Helm, `connect.autoscaling`): optional HorizontalPodAutoscaler on CPU,
  `maxReplicas` capped at the `flows-raw` partition count.
- **Load test B** (milestone 4, `make bench-loadtest`, `docs/benchmarks/load-test-b.md`) and the
  enrichment micro-benchmark (`make bench-enrichment`).
- **Release record**: this changelog, `VERSION`, `make test-release`, `make check` (every
  stack-free check), Woodpecker CI (`.woodpecker.yaml`, `ci/run.sh`): stack-free checks on every
  push, full suite on `main`, cron and manual runs.

### Decided

- **E8 benchmark gate: not met on the 16-vCPU test host; Connect is kept** (owner decision
  2026-12-05). Connect sustained about 32k flows/s on 16 vCPUs with input batching on; the Go
  consumer will not be built. Throughput scales with Connect replicas (up to the 24 partitions of
  `flows-raw`); size by the table in `docs/benchmarks/load-test-b.md#sizing`.

### Sizing

Measured on the shipped configuration (input batching off): ~2,450 flows/s per Connect core
with all four enrichment processors, ClickHouse ~0.11 cores per 1,000 flows/s. The chart defaults
(3 Connect replicas x 1 CPU request) suit ~5,000 flows/s. The shipped configuration was measured up
to 19,569 flows/s (Connect saturated) and kept up at 16,000 flows/s; for a pilot up to ~30,000 flows/s
the estimate (extrapolated, not measured) is about 5 Connect replicas x 4 CPU and 2 ClickHouse
replicas x 3 CPU. Table and scaling guide:
[docs/benchmarks/load-test-b.md](docs/benchmarks/load-test-b.md#sizing) and
[deploy/helm/README.md](deploy/helm/README.md#sizing-and-scaling).

### Known limitations

- No LICENSE file (owner decision pending); internal use only.
- The 50,000 flows/s gate (PRD E8/T6) was not met on one 16-vCPU host; it needs more Connect cores
  (see Sizing).
- Input batching ships off, so a rejected row sends only itself to `flows-dlq`; turning it on is
  faster but a rejected row then sends its whole input batch, and a DLQ replay would duplicate the
  batch's good rows. There is no DLQ replay tool yet.
- Migrations run as a `post-install,post-upgrade` hook: a release that adds a column can route rows
  to `flows-dlq` until the hook finishes.
- `kafka.topics.*.name` and `clickhouse.cluster` values are not wired through everywhere; keep the
  defaults.
- The Bento exit path (PRD E2) is checked by lint and unit tests only.
- CI (`.woodpecker.yaml`) has not yet run on the Woodpecker agent; the repo must be enabled and
  trusted there first.
