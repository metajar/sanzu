# Changelog

All notable changes to Sanzu. The version in [`VERSION`](VERSION) is the single source of
truth; the Helm chart's `version` and `appVersion` equal it (`make test-release` checks).
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/). How to cut a release: [docs/release-checklist.md](docs/release-checklist.md).

## [Unreleased]

### Fixed

- `make smoke` failed on a fresh clone, because it wanted a `.env` file. It uses the default ports now.
- The text of `SanzuKafkaUnderMinIsr` said that goflow2 writes with acks=1. It uses acks=all: it retries, then drops and counts the flows.
- Documentation: every page was checked against 0.2.1. The upgrade from 0.2.0 needs `--force-conflicts` with Helm 4 if the release came from 0.1.1,
  and it restarts every pod.

## [0.2.1] - 2026-12-25

Redpanda Connect 4.124.0 instead of 4.121.0. No migration, no new or changed setting, no change to the stored rows. goflow2 is unchanged; its image
gets the new tag. From 0.2.0, upgrade with `helm upgrade` or `make up`
([commands](deploy/helm/README.md#upgrading-an-existing-release)); Connect does not have to be stopped first. All pods restart, one at a time per
component. A release that came from 0.1.1 needs `helm upgrade --force-conflicts` with Helm 4. From 0.1.1, follow
[docs/upgrade-0.2.0.md](docs/upgrade-0.2.0.md) first.

### Changed

- The Sanzu Connect image is built from Redpanda Connect 4.124.0 (was 4.121.0). It has its own fix for offsets committed over the new owner of a
  partition, so our patch of the Kafka input is gone. It also fixes a data race and the commit order of batches in that input.

## [0.2.0] - 2026-12-24

Each Kafka record is now stored once in raw flows, the new native pipeline needs about a seventh of the CPU of the old one, old raw flows
move to a second disk, and there are alerts for lag, loss and wrong rollups. The upgrade needs a window with Connect stopped; Kafka keeps the flows
meanwhile (48 h by default). Two changes are one-way. Upgrading from 0.1.1: follow [docs/upgrade-0.2.0.md](docs/upgrade-0.2.0.md).

### Before you upgrade

- **Migration `0213` sets the retention of raw flows to 15 days, also if you had changed it.** To keep your own value, run the two statements in
  [Before you start](docs/upgrade-0.2.0.md#before-you-start) right after the upgrade. Otherwise ClickHouse deletes what is older than 15 days.
- Finish any DLQ replay and delete its Job or container.
- Stop Connect before the upgrade; old and new Connect writing the same partitions can store rows twice
  ([step 7](docs/upgrade-0.2.0.md#7-stop-connect)). The same holds for every later change of the delivery mode.
- Helm: set `images.connect` and `images.goflow2` to the two Sanzu images; the stock images no longer render.
- Helm: add the key `forensics-password` to the ClickHouse users Secret, and set `monitoring.clusterCIDRs`.
- Helm: delete `connect.pipeline.inputBatchCount` and `inputBatchPeriod` from your values; keep `clickhouse.queryLogTTLDays` at 5 or more.
- Helm: pass your values file. `helm upgrade --reuse-values` fails, because it leaves out the new defaults.
- Helm: apply the new ClickHouseInstallation before `helm upgrade`
  ([step 6](docs/upgrade-0.2.0.md#6-apply-the-new-clickhouseinstallation-before-helm-upgrade)).
- Helm: choose `clickhouse.coldStorage.enabled` now; a later switch does not copy the files on the cold disk.
- Docker: Compose 2.17 or later. Restart both ClickHouse containers after `make up`, then Connect.
- Own ClickHouse users, profiles or log configuration: `sanzu_ingest` and `sanzu_metrics` need new grants, the profile must not forbid the
  settings that Connect sends, and `system.query_log` and `system.part_log` must exist. Otherwise Connect does not start and names
  what is missing ([conditions](docs/delivery.md#conditions)).
- More than one shard: use the `migrate.sh` of 0.2.0, never the one of 0.1.1 with the new migration files.

### Behaviour changes

- **One way:** after `0213` never go back to a chart revision or Docker files without tiered storage: ClickHouse cannot load
  `sanzu.flows_local` without the storage policy `sanzu_tiered`.
- **One way:** `0214` keeps the 5-minute distinct-address sketches 30 days instead of 90; ClickHouse deletes the older ones.
- Delivery is exactly-once by default. Connect's memory limit on Helm is 1 GiB in this mode (3 GiB at-least-once); on Docker 1 GB, up from 512 MB.
- A partition waits instead of risking a duplicate, without a timeout. Kafka's retention is then your deadline (Known limitations).
- A row older than the raw retention minus 2 days goes to the DLQ with the reason `expired`. The chart refuses a longer Kafka retention.
- A row with a field that the table lacks is held until the migration is applied; before, it was stored without the value.
- After you delete raw or rollup rows by hand, rebuild a rollup, restore a backup, lose a replica's data or change the number of shards, run
  `clickhouse/raise_generation.sh` with Connect stopped ([runbook](docs/operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill)).
- goflow2 queues at most 1,500 packets per listener and counts what it drops (`goflow2.queueSize`); before, it grew until it was killed.
- goflow2 waits for a Kafka broker to come back (`acks=all`, up to about 3 minutes) and takes up to 90 s to stop.
- Dashboard answers can be 60 s old (query cache). Setting the `grafana` user's limits to 0 no longer lifts them.
- All ClickHouse system logs expire: query logs after 15 days, the others after 7. The server logs at `information`. The old log
  tables stay as `system.<name>_0` until you drop them.
- Keeper's memory limit in the chart is 3 GiB, up from 1 GiB; more than 4 shards or very high INSERT rates need more
  ([memory](deploy/helm/README.md#memory)).
- `sanzu_error` of an undecodable record has another text: match on the stage `decode`. The `label` and `path` labels of
  `sanzu_enrich_*` are different: aggregate by `processor`.
- A Bloblang processor of your own goes into `flow_bloblang` and needs `connect.pipeline.mode: bloblang` (Docker `CONNECT_PIPELINE`).
- `flows-raw` starts a new Kafka segment every 6 hours, so 48 h of retention means at most about 54 h.

### Added

Delivery and accuracy

- **Exactly-once delivery into raw flows** ([docs/delivery.md](docs/delivery.md)). Connect numbers its INSERTs per Kafka partition, day and
  shard, looks up which records ClickHouse already holds, and sends only the rest. Raw holds each record once across Connect crashes,
  lost replies, rebalances and replays. `connect.delivery: at-least-once` (Docker `SANZU_DELIVERY`) keeps the 0.1.x behaviour.
- **Provenance:** every raw flow records the Kafka partition and offset it came from. `clickhouse/audit/provenance.py` reports duplicate and
  missing records; ClickHouse checks for duplicates every 15 minutes, within a shard and across shards.
- **Rollup reconciliation:** every 15 minutes each replica compares the rollups and the distinct-address sketches with raw flows
  ([docs/rollups.md](docs/rollups.md)). `clickhouse/verify_rollups.sh` checks a range by hand.
- Scripts for recovery: `raise_generation.sh`, `replay_offsets.sh` (read deleted hours from Kafka again) and `rebuild_tables.sh` (the tables of
  a replaced server), all in `clickhouse/` ([runbook](docs/operations-runbook.md)).
- `flows-dlq` records carry the header `sanzu_source` (topic, partition and offset of the original record).

Pipeline and collector

- **Native pipeline**, the new default: one Go processor decodes, normalizes and enriches each record. 67 against 464 CPU-µs per stored
  row ([measurement](docs/benchmarks/connect-profile.md)), same rows. Records it cannot model take the Bloblang form.
- **Enrichers** ([docs/enrichers.md](docs/enrichers.md)): columns from NetBox 4.x (`netbox_device`, `netbox_interface`), from a customer prefix list
  (`customer`), or from your own source. All off by default. Seven of the columns are also keys of the rollups.
- **goflow2 rides out a Kafka broker restart** ([goflow2/README.md](goflow2/README.md#producer)) and counts every flow it gives up on.
- The goflow2 collector can run as a DaemonSet (`goflow2.kind`); MetalLB in layer 2 mode is tested
  ([placement](docs/benchmarks/k8s-collector-placement.md)).
- Every exit of Connect that Sanzu causes logs one line `sanzu_exit: reason=... code=N`.

Storage and queries

- **Tiered raw storage** ([measurement](docs/benchmarks/tiered-retention.md)): raw flows move to a `cold` disk after 3 days and are deleted after 15.
- **Query lanes:** Raw flow search uses its own ClickHouse user and data source with its own limits (`clickhouse.forensicsLimits`), so it cannot
  starve the dashboards.
- **Search by address:** skip indexes make an exact address about 30 times cheaper in CPU ([measurement](docs/benchmarks/addr-lookup.md)).
  CIDR searches and busy hosts are not helped.
- **Distinct addresses beyond 15 days:** estimates per 5 minutes (30 days) and per hour (365 days), error at most about 3 %
  ([docs/rollups.md](docs/rollups.md#distinct-addresses-beyond-15-days-sketch-tables)).

Dashboards and alerts

- **Dashboard "Sanzu operations"** and 23 operations alerts for Kafka lag in records and time, data-loss risk, brokers, disks, ClickHouse and
  freshness, each with a section in the [runbook](docs/operations-runbook.md). Prometheus needs at least 42 h of history for them.
- Alerts for delivery: `SanzuSinkPartitionBlocked`, `SanzuSinkUnverified`, `SanzuSinkRollupsUnchecked`, `SanzuSinkConfigError`,
  `SanzuSinkForeignOffsets`, `SanzuSinkDedupWindowShort`, `SanzuProvenanceDuplicates`, `SanzuProvenanceCheckStale`, `SanzuRollupMismatch`,
  `SanzuRollupReconcileStale`.
- Alerts for collector and Connect: `SanzuCollectorKafkaDrops`, `SanzuUnknownExporter`, `SanzuExporterClusterAddress` (exporter hidden behind NAT),
  `SanzuConnectRestartLoop`, `SanzuFlowNativeFallback`.
- **Sampling error:** dashboards show the 95 % error next to scaled values ([docs/rollups.md](docs/rollups.md#sampling-error)).

Kubernetes and images

- Example values for production (`deploy/helm/examples/production-values.yaml`) with a checklist, Grafana Ingress and node port, anti-affinity
  settings for ClickHouse and Keeper ([Helm README](deploy/helm/README.md)).
- Backup, restore, monitoring and loss of a node, a broker and a Keeper were tested on a 3-node k3s cluster
  ([backup](docs/benchmarks/k8s-backup.md), [restore](docs/benchmarks/k8s-restore-drill.md), [monitoring](docs/benchmarks/k8s-monitoring.md),
  [faults](docs/benchmarks/k8s-chaos.md)).
- Sanzu is licensed under the [Apache License 2.0](LICENSE). The software it is built from keeps its own licences.
- The `sanzu-connect` and `sanzu-goflow2` images carry `/licenses`: the licence texts of everything linked, an index with the sources, and a README.
  Redpanda Connect's service accounts are not part of the build.
- Site: a guide for people [coming from Apache Druid](pubhtml/druid/index.html).

### Fixed

- **Security: one malformed record on `flows-raw` crash-looped Connect** and stopped its partition, also after every restart. Anyone able to write
  to the topic could stop ingestion. Every record is now checked first; a bad one goes to `flows-dlq` (stage `decode`).
- Valid records with a protobuf tag padded to 10 bytes, or with an unknown field numbered 2^22 or more, went to `flows-dlq`. They are stored now.
  Replay old ones after the upgrade: `make dlq-replay ARGS="--dry-run --class '^decode'"` first ([docs/dlq-replay.md](docs/dlq-replay.md)).
- A retried batch could be stored twice, because ClickHouse 26 turned on `async_insert` by default. The insert settings are now fixed by Sanzu.
- goflow2 was killed for memory under a UDP flood, and lost flows without a count when a Kafka broker restarted.
- Docker: Grafana was killed at its 256 MB limit during `make up`. The limit is 512 MB.
- `SanzuCollectorReceiveDrops` missed drops in the first scrape of a series.
- The documented backfill of a rollup could count rows twice. It deletes first now, and asks for the provenance audit before a rebuild.
- The docs said to wait an hour before replaying into a recreated topic. Waiting does not help: ClickHouse expires its deduplication records by
  newer inserts, not by the clock. Raise the generation instead.
- A changed GeoIP file needs Connect recreated, not restarted; the alert's hint says so.

### Removed

- Helm values `connect.pipeline.inputBatchCount` and `connect.pipeline.inputBatchPeriod`; `connect.blocks.*` replaces them. Setting either fails
  the render.

### Migrations

The upgrade applies them.

| Migration | What it does |
|---|---|
| `0200`, `0204`, `0220` | Kafka partition and offset per raw flow; duplicate checks within and across shards |
| `0201`, `0202`, `0218`, `0219` | reconciliation of rollups and sketches with raw |
| `0203`, `0205`, `0215`, `0216`, `0217` | exactly-once: sharding key, block numbers, INSERT numbers, equal deduplication windows, generations |
| `0211`, `0214` | distinct-address sketches and their retention |
| `0212` | skip indexes for addresses, built in the background |
| `0213` | tiered raw storage |
| `0300` to `0303` | columns of the enrichers, and seven of them as rollup keys (Connect must be stopped) |

### Helm values changed since 0.1.1

| Value | 0.1.1 | 0.2.0 |
|---|---|---|
| `images.connect` | `redpandadata/connect:4.121.0` | `ghcr.io/metajar/sanzu-connect`, tag = chart version |
| `images.goflow2` | `netsampler/goflow2:v2.2.7` | `ghcr.io/metajar/sanzu-goflow2`, tag = chart version |
| `connect.resources.limits.memory` | `3Gi` | unset: 1Gi exactly-once, 3Gi at-least-once |
| `connect.pipeline.checkpointLimit` | `20000` | unset: 20000 |
| `clickhouse.keeper` memory limit | `1Gi` | `3Gi` |
| `clickhouse.queryLogTTLDays` | at least 1 | at least 5 |
| `goflow2.replicas` | `3` | unset: 3 for a Deployment |

New, with defaults: `clickhouse.coldStorage.*`, `clickhouse.antiAffinity`, `clickhouse.forensicsLimits.*`, `clickhouse.queryCache.*`,
`clickhouse.systemLogTTLDays`, `clickhouse.logger.*`, `goflow2.kind`, `goflow2.producer.*`, `goflow2.queueSize`, `connect.delivery`, `connect.blocks.*`,
`connect.sink.*`, `connect.pipeline.mode`, `enrichers.*`, `grafana.ingress.*`, `monitoring.clusterCIDRs` and others
([values.yaml](deploy/helm/sanzu/values.yaml)).

### Known limitations

- **Power loss or a host crash of a ClickHouse server can lose rows that Connect had already confirmed**, until the second replica has a copy
  (99 % within about 1.1 s in our tests) or the disk has them (about 30 s). A crash of ClickHouse alone loses nothing. Syncing raw flows to disk is an
  option, off by default; its cost was not measured ([details](docs/delivery.md#residuals),
  [option](docs/delivery.md#option-sync-raw-to-disk-before-an-insert-is-acknowledged)).
- **When every server of one shard is down, nothing is stored on the other shards either**, until one is back or the shard is dropped.
- **A partition can wait without a timeout**, when the only replica that holds a committed part does not answer, or after a Keeper outage of more than 10
  minutes. Bring the replica back or drop it within Kafka's retention, or records are lost ([runbook](docs/operations-runbook.md#sanzusinkpartitionblocked)).
- **Changing the number of shards needs Connect stopped and a raise** ([steps](docs/operations-runbook.md#changing-the-shard-layout)). Replicas can be added at any time.
- **A rollup can differ from raw** after a write fails inside ClickHouse, or when two Connect instances write one partition at once, for example in a
  rebalance. Connect repairs it or counts it where it can; `SanzuRollupMismatch` reports it about 30
  minutes after the hour. Run the provenance audit, then rebuild the hour from raw: Connect stopped, and the generation raised before it
  starts again ([docs/rollups.md](docs/rollups.md#rebuild-a-rollup-from-raw)).
- An interrupted DLQ replay can leave a rollup short by a row, and is not counted ([check](docs/dlq-replay.md)).
- **At-least-once mode still stores rows twice after a crash of Connect**, in raw and rollups alike.
- The provenance audit does not see what never reached Kafka, nor the edges of its time window.
- MetalLB in layer 2 mode: deleting the collector pod behind the address loses 0.3 to 0.45 s of flows.
- Not tested: Helm 3, GitOps tools, MetalLB with BGP, Cilium, and the insert-fault matrix on Kubernetes (it runs on Docker).

For contributors: the measurements are in [docs/benchmarks](docs/benchmarks), the fault tests in
[insert-faults.md](docs/benchmarks/insert-faults.md), and `make check` runs every test that needs no stack.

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
