# Sanzu on Kubernetes (Helm)

Chart: [`deploy/helm/sanzu`](sanzu). It deploys the same pipeline as the Docker stack, with high availability, TLS and authentication (PRD 7.1-7.9, milestone 5):

```
exporters --UDP--> LoadBalancer (eTP Local, ClientIP) --> goflow2 x3 --TLS+SCRAM--> Kafka (Strimzi, KRaft, 3 dual-role nodes)
                                                                                     flows-raw 24p RF3 minISR2, flows-dlq
Connect x3 (consumer group sanzu-connect) --TLS+SCRAM--> Kafka;  --HTTPS 8443--> ClickHouse (Altinity CHI: shards x 2 replicas)
                                                                                     Keeper x3 (CHK)
Grafana --native TLS 9440, read-only user--> ClickHouse          migrations: hook Job;  backups: CronJob -> S3
```

## Prerequisites

- Kubernetes >= 1.32 (Strimzi 1.3.1 requirement). Tested with kind and Kubernetes 1.35 (`make helm-kind`).
- Operators, installed once per cluster (pinned in [docs/versions.md](../../docs/versions.md)):
  ```sh
  helm install strimzi https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.3.1/strimzi-kafka-operator-helm-3-chart-1.3.1.tgz \
    -n strimzi --create-namespace --set watchAnyNamespace=true
  helm install clickhouse-operator https://github.com/Altinity/clickhouse-operator/releases/download/release-0.27.4/altinity-clickhouse-operator-0.27.4.tgz \
    -n kube-system
  ```
  If the Altinity operator runs in another namespace, set `clickhouse.networkPolicy.operatorNamespace`.
- A UDP-capable LoadBalancer for the collectors: MetalLB, or Cilium in BGP mode (PRD C4).
- Optional: prometheus-operator CRDs (for `monitoring.*`) and cert-manager (for `clickhouse.tls.certManager`).

## Install

```sh
helm install sanzu deploy/helm/sanzu -n sanzu --create-namespace -f my-values.yaml --timeout 20m
```

`my-values.yaml` must choose the enrichment data, or the chart refuses to render ("connect: no enrichment data"): see [Enrichment data](#enrichment-data). For a throwaway demo, `--set connect.sampleData=true` is enough.

Use `--timeout 20m` on install and upgrade. Do not upgrade with `--reuse-values`: it leaves out the defaults of new values and the chart fails to render; pass your values file (or `--reset-then-reuse-values`). Schema migrations run in a Helm hook Job, which applies only new migration files.

### Migrations and upgrades

- **Upgrade**: the Job is a `pre-upgrade` hook. It finishes before Helm applies any upgraded resource, so new Connect pods never meet an old schema (0.1.0 ran it post-upgrade, and rows written to a column that did not exist yet went to `flows-dlq`). Migrations therefore run against the ClickHouse that is already deployed (old version and config) while the old Connect is still writing: they must be additive and backward compatible. A release that needs a newer ClickHouse for its migration has to upgrade ClickHouse first.
- **First install**: the Job is a `post-install` hook, because ClickHouse does not exist before. It waits until every replica lists all `shardsCount` x `replicasCount` hosts. Connect may start before the tables exist; its inserts then fail with UNKNOWN_DATABASE (81) or UNKNOWN_TABLE (60), which are retried, not sent to `flows-dlq`.
- **Changing the number of shards, or their weights (exactly-once, 0.2.0):** 
  **Only for MORE shards: never lower `clickhouse.shardsCount`** (the rows of a removed shard are gone from all queries, and nothing here moves them; existing rows stay where they are). The steps, with every command, are in the runbook: [Changing the shard layout](../../docs/operations-runbook.md#changing-the-shard-layout). In short: stop Connect (autoscaling off, the default: `connect.replicas: 0` in the values; autoscaling on: leave it on and run `kubectl -n <ns> scale deploy/<release>-connect --replicas=0`, then check after every upgrade that the replica number is still 0; do not switch autoscaling during the procedure), `helm upgrade` with the new `clickhouse.shardsCount`, `helm upgrade` again (the migration Job runs before a new shard exists, so only the second run gives it its records), raise the generation and check it (`clickhouse/raise_generation.sh`), start Connect again (the normal `connect.replicas` and `helm upgrade`; with autoscaling on, `kubectl scale ... --replicas=<minReplicas>`), then check the rollups of the hours around the stop. Lag is no condition (shown in the simulator, not on real servers). Rows go to a shard by partition, offset and weights, and the tokens carry the number of shards, so writers with different layouts do not fence each other and rows can be stored twice. Adding or removing replicas needs none of this. A rolling restart across the change is not supported ([why](../../docs/delivery.md#residuals)). `sanzu.provenance_check` compares within one shard, so it does not see a row that is once on each of two shards. A second check, `sanzu.provenance_cross_shard` (migration 0220), compares all shards and raises `SanzuProvenanceDuplicates` with `kind="cross_shard"` when a record is stored on more than one shard.
- **Adding shards or replicas**: on upgrade the Job only waits for the hosts already in the cluster. The new ones are created after it, and the Altinity operator copies the schema to them.
- **Failed upgrade**: if ClickHouse is unreachable or a migration fails, the upgrade fails and no resource is changed (migrations already applied stay applied). Read `kubectl -n sanzu logs job/sanzu-clickhouse-migrate --all-containers`, fix the cause, run `helm upgrade` again. The Job gives up after `migrations.activeDeadlineSeconds` (1200).
- **Failed first install**: before retrying with `helm upgrade`, wait until `kubectl -n sanzu get chi` shows `Completed`: the upgrade does not wait for replicas the cluster does not list yet.
- **Rollback**: `helm rollback` runs no migrations; the schema stays at the newer version. Never roll back to a chart revision without [tiered raw storage](#tiered-raw-storage) once migration `0213` has run: ClickHouse cannot load `sanzu.flows_local` without the storage policy.
- **Upgrading from a chart without tiered raw storage** needs manual steps before `helm upgrade`: see [Upgrading an existing release](#upgrading-an-existing-release).
- **Uninstall**: hook resources stay. Remove them with `kubectl -n sanzu delete job/sanzu-clickhouse-migrate configmap/sanzu-clickhouse-migrations-hook`.
- **GitOps** (tools that render with `helm template`): `.Release.IsUpgrade` is never set there, so the Job always uses the install wait (full shard x replica count), which can hold a scale-out until the new replicas exist. Untested.

### Names

`kafka.topics.flowsRaw.name`, `kafka.topics.flowsDlq.name`, `kafka.connectGroup` and `clickhouse.cluster` reach every reference: the collector's topic, Connect's topics and group, KafkaTopics and ACLs, the Kafka Exporter filters (`kafka.kafkaExporter.groupRegex` / `topicRegex`, derived from the names when empty), the alert rules and the dashboards, the migrations (`ON CLUSTER '{cluster}'`, `Distributed('{cluster}', ...)`) and the backup CronJob. Topic names use lower-case letters, digits, `-` and `.`; the cluster name uses lower-case letters, digits and `-` (at most 15, as it is part of the ClickHouse pod names); the chart refuses other names (`tests/helm/values-fail/`).

Set them at install time. Do not rename them on a running release: a renamed topic is a new, empty topic (unconsumed records stay in the old one), a renamed consumer group has no committed offsets, and renaming the ClickHouse cluster of an existing install is not supported. A ClickHouse not managed by the chart or the Docker stack must define the `cluster` macro (equal to `clickhouse.cluster`), or `migrate.sh` stops.

Install from the repo checkout, or from a package made there with `helm package deploy/helm/sanzu`.

## One source of truth

The chart contains no copies of repo files. `deploy/helm/sanzu/files/` holds only symlinks into the repo:

| Symlink | Repo dir | Becomes |
|---|---|---|
| `files/clickhouse` | `clickhouse/` | migrations ConfigMap (`migrations/*.sql`, `migrate.sh`) for the hook Job; `config/server/config.d/storage.xml` in the ClickHouseInstallation |
| `files/connect` | `connect/` | Connect ConfigMap mounted at `/connect` (`pipeline.yaml`, `processors/*.yaml`, `proto/*.proto`, `data/gen/**` as binary, only with `connect.sampleData`) |
| `files/goflow2` | `goflow2/` | `mapping.yaml` |
| `files/grafana` | `grafana/` | provisioning tree, one ConfigMap per dashboard |
| `files/prometheus` | `prometheus/` | one PrometheusRule per `rules/*.yaml`; the `clickhouse-tables` scrape query from `prometheus.yaml` |

Helm follows symlinks when it loads a chart, and `helm package` stores their contents, so a packaged chart is self-contained. `.helmignore` leaves out what pods don't read: tests, data sources and builders, and the Docker ClickHouse config except `config.d/storage.xml`, which the ClickHouseInstallation renders as it is. Pods see the same paths as the Docker bind mounts. A ConfigMap key cannot contain `/`, so `a/b.yaml` is stored as key `a__b.yaml` and the volume's `items` map it back. Every pod template has a checksum of its files, so changing the pipeline, a processor or its data rolls Connect. That restart is how enrichment data refreshes (see `docs/enrichment.md`). `make test-helm` fails if `files/` contains anything other than symlinks into the repo, and checks that each mounted file is byte-identical to the repo file.

What lands with no chart change: new migrations, processor files and generated data under `connect/data/gen/`, new dashboards in `grafana/dashboards/`, and alert rule files in `prometheus/rules/*.yaml` or `*.yml` (Prometheus rule-file format; each becomes a PrometheusRule when `monitoring.prometheusRules.enabled`).

## Enrichment data

The repo's `connect/data/gen/` is **sample** data: a synthetic GeoIP DB (made-up countries and AS numbers for real public addresses) and made-up exporter, interface and prefix names (`192.168.1.1` = `edge-1`, `10.0.0.0/16` = `dc1-servers`). Enriched values are stored in `sanzu.flows` and in the `flows_1h` rollup, which is kept 365 days, so wrong ones cannot be fixed later. The chart therefore makes you choose; with neither value set, `helm install` fails:

- `connect.dataVolume` (production): any volume source, mounted at `/connect/data` in place of the ConfigMap copy (a PVC, an image volume, a configMap or a secret). It must hold `gen/`, built from **your** `exporters.csv`, `interfaces.csv` and `prefixes.csv` with `connect/data/build` (or `connect/data/tools/build_*.py --out DIR`), and a real GeoIP DB built with `connect/data/tools/geoip_compile.py` (see [docs/enrichment.md](../../docs/enrichment.md#geoip-data)). Files missing from `gen/` degrade that processor (flows flagged). For a configMap or secret, map each key to `gen/<file>` with `items`:
  ```yaml
  connect:
    dataVolume:
      configMap:
        name: sanzu-enrichment     # kubectl create configmap sanzu-enrichment --from-file=my-gen/
        items:
          - {key: exporters.blobl, path: gen/exporters.blobl}
          - {key: exporters_meta.blobl, path: gen/exporters_meta.blobl}
          # ... every file of gen/: interfaces*, prefixes*, geoip.mmdb, *.epoch
    env:
      - {name: GEOIP_DB_EPOCH, value: "1764892800"}   # printed by geoip_compile.py
  ```
  ConfigMaps and Secrets hold at most 1 MiB; use a PVC or image volume for a large GeoIP DB and point `GEOIP_DB` (in `connect.env`) at it.
- `connect.sampleData: true` (demos, tests): packages the repo's sample `gen/` into the Connect ConfigMap and prints a WARNING in the install notes. Ignored when `connect.dataVolume` is set.

The chart refuses to render when the Connect ConfigMap files exceed 900 KiB. Connect runs with `--chilled`, so a missing or broken data file degrades one processor instead of stopping Connect.

## Connect image

Connect runs the Sanzu build of Redpanda Connect 4.121.0 (`enrichers/build/`: Apache-2.0 components plus the enrichers), `images.connect`, default `ghcr.io/metajar/sanzu-connect` with the chart's `appVersion` as tag. That image is not published yet: build it with `make connect-image`, push it to your registry and point `images.connect` at it:

```sh
make connect-image
docker tag sanzu-connect:$(cat VERSION) registry.example.com/sanzu-connect:$(cat VERSION)
docker push registry.example.com/sanzu-connect:$(cat VERSION)
helm upgrade --install sanzu deploy/helm/sanzu --set images.connect=registry.example.com/sanzu-connect ...
```

The stock `redpandadata/connect` image is refused at render time: it does not know the `sanzu_enrichers` processor and would not start with this chart's `/connect` tree. The DLQ replay Job uses the same image.

## Delivery mode and the Connect settings (unreleased)

**Unreleased.** Both modes run on the Sanzu build of Connect (`images.connect`); the chart refuses the stock `redpandadata/connect` image in either, and the other exit path is the tested Bento adapter (`sanzu-bento`), not the stock image. `connect.delivery` picks the pipeline ([docs/delivery.md](../../docs/delivery.md)):

| `connect.delivery` | Pipeline | Guarantee |
|---|---|---|
| `exactly-once` (default) | `connect/pipeline.yaml` | Raw holds each `flows-raw` record once across Connect restarts, rebalances and lost replies (not across a power loss or host crash of a ClickHouse server: [delivery.md](../../docs/delivery.md#residuals)); rollups are exact except after an in-ClickHouse write failure (reconciled). |
| `at-least-once` | `connect/pipeline-at-least-once.yaml` (the 0.1.x pipeline) | A block ClickHouse stored but Connect did not commit is stored again. The fallback and the rollback. |

Settings of exactly-once mode (ignored in at-least-once):

| Value | Default | Meaning |
|---|---|---|
| `connect.blocks.count` | 1000 | The Kafka input cuts each partition into blocks of consecutive records, after this many records... |
| `connect.blocks.period` | 5s | ...or this time. INSERT/s is at most active partitions / period: a short period costs ClickHouse parts and Keeper load, a long one adds up to that much latency before a row is queryable |
| `connect.sink.maxRows` | 50000 | rows per INSERT (one INSERT is rows of one day) |
| `connect.sink.identicalRetryTimeout` | 10m | how long a block that may have reached ClickHouse is re-sent identically before the sink looks it up again and sends what is missing under the index that lookup gives. Giving up is counted (`sanzu_sink_rollups_unverified_total`) |
| `connect.sink.visibilityTimeout` | 60m | how long a block waits for something it cannot see (a replica is down) before the sink logs an ERROR naming it. The hold has no timeout and continues after the ERROR; act within Kafka's 48 h retention ([runbook](../../docs/operations-runbook.md#sanzusinkpartitionblocked)) |
| `connect.sink.settle` | 10s | quiet time before an OK with no visible rows is read as a token whose rows are gone and the block is sent under the next unit index |
| `connect.blocks.fetchMaxBytes` | 8MiB | largest Kafka fetch per partition; bounds the records read ahead of the output |
| `connect.sink.maxInFlightRows` | -1 | rows held in memory by blocks waiting for their turn or for ClickHouse. -1 = derived: 40 % of the Go memory limit / 3 KB per held row (so the memory bound follows the container limit); 0 = no bound; else that many rows |
| `connect.sink.claimConcurrency` | 1 | blocks of a partition prepared in parallel (experimental; 1 = off) |
| `connect.pipeline.checkpointLimit` | unset = 20000 | un-acked records per partition (exactly-once: at least `sink.maxRows` + `blocks.count`) |
| `connect.pipeline.mode` | native | form of the hot path (env `CONNECT_PIPELINE`): `native` (the `sanzu_flow` processor: Connect CPU per stored row 67 against 464 CPU-µs for `bloblang`, 6.9x less, exactly-once at 8,000 flows/s on the Docker load-test stack, [connect-profile.md](../../docs/benchmarks/connect-profile.md)) or `bloblang` (the Bloblang mappings, needed only for a Bloblang processor of your own in the hot path). Same rows, metrics and DLQ records ([docs/enrichment.md](../../docs/enrichment.md#pipeline-forms)); a switch is a normal rolling update |

The Connect pod's `terminationGracePeriodSeconds` is 60 s, above Connect's `shutdown_timeout` of 45 s, so a rolling update lets an INSERT of unknown outcome finish its identical retry; do not lower it. After a hard kill the next owner heals the rollups of such an INSERT (`sanzu_sink_rollup_heals_total`) when `system.part_log` and `system.query_log` are enabled and granted to `sanzu_ingest` (the chart's `chi.yaml` does both); otherwise it counts them. Start-up fails if the deduplication window in seconds is below twice `connect.sink.identicalRetryTimeout`, if the profile of `sanzu_ingest` forbids a setting that every INSERT carries, or if a server has no `system.query_log` or `system.part_log`. A merged part heals exactly through `_block_number` (migration 0205); parts merged before it, or with deleted rows, are counted.

`connect.pipeline.inputBatchCount` and `inputBatchPeriod` are **removed** (`connect.blocks.*` replaces them): setting either fails the render. The defaults above were set for the design and may change before release; read `values.yaml` for the current ones.

The render fails when:

- `connect.pipeline.checkpointLimit` is below `connect.sink.maxRows + connect.blocks.count` (a full INSERT could not be held);
- `kafka partitions x (ceil(checkpointLimit / blocks.count) + 1)` exceeds 1024, the number of blocks the output holds at once (24 partitions with the defaults: 24 x (6 + 1) = 168);
- `kafka.topics.flowsRaw.retentionHours` + 24 h is not below the 15-day raw TTL (360 h): a record still in Kafka after its raw row has expired would be stored again. With the generation design, the raw TTL also has a minimum of 108 hours (4.5 days: Kafka's 48 h retention + 12 h margin + 48 h): below it, expiring parts can leave holes that hold a cell and ingest can stall; Connect warns at start-up. The shipped TTL is 360 h.

**Before any upgrade that changes the Connect image, the pipeline or the schema, and before a change of delivery mode in either direction: first finish any [DLQ replay](#replaying-the-dead-letter-topic) (delete its Job; a replay row whose INSERT had an unknown outcome gets a new token after the upgrade and can be stored twice), then scale Connect to 0, then `helm upgrade`, then scale up** (`kubectl -n <ns> scale deploy/<release>-connect --replicas=0`; NOTES.txt prints it). **Do not switch the mode with a rolling update:** old and new pods would write the same partitions and can store rows twice. **Changing the layout (`clickhouse.shardsCount`, or shard weights in a hand-edited cluster definition) needs more than scale-to-0:** see [Migrations and upgrades](#migrations-and-upgrades) (Connect to 0 through the values, change, upgrade again, raise, start; lag is no condition; the tokens contain the number of shards); a rolling restart across the change is not supported (old and new pods write different tokens for the same cell, so Keeper does not fence them; by reading, not tested; [why](../../docs/delivery.md#residuals)). The rollback is `connect.delivery=at-least-once` with the same scale-to-0 first. Migrations 0203, 0204, 0205, 0215 and 0216 run in the pre-upgrade hook before the rollout, as the others do (a cluster that ran the pre-release exactly-once sink, with the projection `prov_bm`, since replaced by `prov_units`, has [extra steps](../../docs/delivery.md#upgrading-a-cluster-that-ran-the-pre-release-exactly-once-sink)); the chart's ClickHouse settings and the `sanzu_ingest` grants the sink needs are in the same release.

## Enrichers

All off by default ([docs/enrichers.md](../../docs/enrichers.md)). One block per enricher of `enrichers/manifest.json`:

```yaml
enrichers:
  netbox_device:
    enabled: true
    config: {url: https://netbox.example.com}
    secretRef: {token: {name: netbox-token, key: token}}   # kubectl create secret generic netbox-token --from-literal=token=...
  netbox_interface:
    enabled: true
    config: {url: https://netbox.example.com, ifindex_field: snmp_index}
    secretRef: {token: {name: netbox-token, key: token}}
    settings: {sync_interval: 15m}
```

- `config` and `settings` are written into the enricher's `connect/enrichers/<name>.yaml` in the ConfigMap; the pods roll when they change. Unknown names and keys, a missing required value and a secret given as a value fail the render.
- Tokens come only from existing Secrets (`secretRef.<field>: {name, key}`), as environment variables. A Secret you rotate is picked up at the next pod restart.
- `customer` without `config.source` reads the repository's **sample** `customers.csv` (packaged with `connect.sampleData`), or `/connect/data/customers.csv` of your `connect.dataVolume`.
- The ClickHouse columns come from the migrations the chart already runs.
- **Snapshots** (warm start after a restart) go to `/var/lib/sanzu-enrich`: an `emptyDir` (`connect.enrichSnapshots.sizeLimit`), which survives a container restart but not a new pod. With `connect.enrichSnapshots.volume` (a volume source, e.g. a ReadWriteMany PVC) a new pod warm-starts too.
- **Egress**: every Connect pod calls each source. The chart has no egress NetworkPolicy; if your cluster denies egress by default, allow Connect (`app.kubernetes.io/component: connect`) to reach NetBox (its HTTP or HTTPS port) and any customer CSV URL. 
- **TLS**: public CAs are trusted. For a source with a private CA put its PEM in a Secret and add it: `connect.extraCaSecrets: [{name: netbox-ca, key: ca.crt}]`.

### Memory

Every Connect replica holds the whole table of each listed enricher. Add to the Connect memory limit:

**150 MiB per 100,000 entries** (all enrichers together; for NetBox, devices + interfaces)

so `connect.resources.limits.memory` = 3Gi at-least-once (the pipeline's own need at high rates; exactly-once holds rows serialized and bounds them: 1Gi) + 150 MiB x entries / 100,000, rounded up. 100k interfaces fit in the default 3Gi's headroom only at moderate rates: with 300k set 4Gi. `GOMEMLIMIT` follows at 80 % of the limit in exactly-once (the sink's own derivation) and 90 % in at-least-once (`connect.goMemLimit` overrides). Raise the request too.

Where it comes from, measured on the Docker stack with the NetBox test double (peak cgroup memory of the Connect container over several re-syncs, which hold the old and the new table and the pages being decoded; about 100 flows/s; no `GOMEMLIMIT`; load average 15-21 on 16 cores):

| Interfaces | Peak | Over enrichers off (54 MiB) | Per entry |
|---|---|---|---|
| 100,000 (2,000 devices) | 170 MiB | 116 MiB | 1.2 KiB |
| 300,000 | 446 MiB | 392 MiB | 1.3 KiB |
| 600,000 | 705 MiB | 651 MiB | 1.1 KiB |

**Keeper (exactly-once mode).** One Keeper ensemble serves every shard, and every Keeper replica holds all of them. The deduplication records it keeps:

records = min(250000, INSERT/s per shard x 3600) x 6 tables x shards, about 500 B of RSS each (measured on ClickHouse 26.8; 211 B of that is node data),

plus Keeper's base RSS (about 200 MiB idle: `VmRSS` 205,916 kB of an empty `clickhouse-keeper:26.8.55.16`, measured) and its log caches. The caches are not gated by the soft limit below. Their 26.8 defaults, read with the `conf` four-letter command on a throwaway container of that image: `latest_logs_cache_size_threshold` = 1,073,741,824 B (1 GiB) and `commit_logs_cache_size_threshold` = 524,288,000 B (500 MiB), with entry-count thresholds of 200,000 and 100,000 (`latest_logs_cache_entry_count_threshold`, `commit_logs_cache_entry_count_threshold`); together up to about 1.49 GiB. Whether they fill that far was not measured: about 1.6 KB per record was seen while the first 100,000 records were written, so the sum below is an upper bound.

Required limit = (records x 500 B + base + log caches) / 0.9, because Keeper 26.8 refuses requests at `max_memory_usage_soft_limit` = 0.9 x the container's memory limit, comparing its RSS (observed: 460.80 MiB at a 512 MiB limit).

| Case | Records per shard | Records x 500 B | Required limit (base 0.20 GiB, caches 1.49 GiB) |
|---|---|---|---|
| Baseline, 4.8 INSERT/s per shard (17,280 per table, 103,680 per shard), 1 / 2 / 4 shards | 103,680 | 52 / 104 / 207 MB | 2.1 GiB at 4 shards (less below): **3Gi covers it** |
| Worst case, full window (sustained over 69 INSERT/s per shard for 1 h: 1.5 M per shard), 1 shard | 1,500,000 | 750 MB | 2.65 GiB: 3Gi covers it |
| Worst case, 2 shards | 1,500,000 | 1.5 GB | 3.43 GiB: **set 4Gi**. 3Gi (soft limit 2.7 GiB) covers it only while the caches stay under about 1.1 GiB, which is not guaranteed |
| Worst case, 4 shards | 1,500,000 | 3.0 GB | 4.98 GiB: **3Gi is not enough; set 6Gi** (5Gi leaves 0.02 GiB of margin) |

Set it with `clickhouse.keeper.resources.limits.memory` (the requests can stay). The chart keeps 3Gi as its default: it covers every baseline case up to 4 shards and the one-shard worst case.

*What you see when Keeper refuses writes (at 0.9 x the limit).* Keeper logs `Processing requests refused because of max_memory_usage_soft_limit` (as reported from the ClickHouse 26.8 Keeper; the line was not re-read from the source here). INSERTs fail with a Keeper error. The sink retries and holds the claim: nothing is committed, so nothing is stored twice, and `sanzu_sink_errors_total` rises. `SanzuSinkPartitionBlocked` fires (warning above 120 s for 1 m, critical above 900 s: reason `transient` while ClickHouse errors are retried), and the lag alerts follow: `SanzuKafkaConsumerLagHigh` (more than 100,000 records for 10 m) and `SanzuKafkaLagTimeHigh` (oldest unread record over 5 minutes for 5 m). Nothing is lost while `flows-raw` still holds the records: 48 h by default (`kafka.topics.flowsRaw.retentionHours`). **There is no alert on Keeper memory today**; watch the Keeper pod's memory against its limit yourself. Beyond the container limit the kernel OOM-kills Keeper, which restarts from its snapshot and changelog (the records are durable); INSERTs fail while the quorum is lost (inferred, not provoked).

The table itself is smaller: 252-277 heap bytes per interface entry (`sanzu_enrich_bytes` estimates 242-258). The rest is the re-sync. Each enricher is also capped at `max_bytes` (256 MiB of table, about a million entries): a larger list is refused (alert `SanzuEnricherSyncRejected`), so raise `settings.max_bytes` and the memory together. Lookup-only enrichers hold only the keys seen, under the same cap.

## Query lanes

Two ClickHouse users with the same grants, one Grafana datasource each (design, reasons and limits of it: [docs/benchmarks/query-lanes.md](../../docs/benchmarks/query-lanes.md)). A lane is a choice of datasource, not an access boundary.

| Lane | User, datasource | Limits | Chart default |
|---|---|---|---|
| Dashboards | `grafana`, **ClickHouse** (default) | `clickhouse.grafanaLimits`; priority 1; query cache, 60 s TTL | 120 s, 4 GB per query |
| Forensics | `grafana_forensics`, **ClickHouse (forensics)** (Raw flows, Explore when picked) | `clickhouse.forensicsLimits`; spills at half its memory; no query cache | 600 s, 2 GB per query and 4 GB for all of them together, 4 threads, 4 queries at once, priority 10 |

- A dashboard answer can be up to 60 s old.
- `grafanaLimits.maxExecutionTime` must be at least 65 s: Grafana's plugin asks for up to that with each query, and ClickHouse refuses a query that asks for more than the limit (observed on Docker: the plugin sent 64 s, docs/benchmarks/results/20261209T230246Z-T14-query-cache.txt; the refusal through Grafana is from source, not yet observed).
- `forensicsLimits.maxMemoryUsageForUser` caps the memory of all running searches on a replica, so that they leave room for inserts. A search that would pass it fails, also one under its own limit. It must be at least `maxMemoryUsage` (the chart refuses less).
- The server's cache memory is `clickhouse.queryCache.*` (512 MiB per replica by default).
- The datasource's `queryTimeout` follows `forensicsLimits.maxExecutionTime` (minus 10 s); it is the one line of the provisioning files the chart changes.
- The sizes are judgement for the default 8Gi pod, not measured. Installed on kind: both datasources answered as their ClickHouse users; the limits and the cache were not exercised there (Docker: query-lanes.md).

## Tiered raw storage

Raw flows (`sanzu.flows`) stay 3 days on the ClickHouse data disk, then move to the disk `cold` at `/var/lib/clickhouse-cold`, and are deleted after 15 days (migration `0213`; behaviour, sizing and how to change the days: [docs/benchmarks/tiered-retention.md](../../docs/benchmarks/tiered-retention.md)). The chart ships the repo's `storage.xml` and mounts something writable at that path in every ClickHouse pod:

| `clickhouse.coldStorage.enabled` | `/var/lib/clickhouse-cold` is | Volumes per replica |
|---|---|---|
| `false` (default) | the directory `sanzu-cold` of the data volume (a `subPath` mount) | `data` (`clickhouse.storage`) |
| `true` | its own volume, `clickhouse.coldStorage.size` / `.storageClass` | `data` and `cold` |

The default is `false` so that a plain install works with one storage class and no size to choose for a second volume. The schema and the migrations are the same either way.

With `false`:

- `storage.size` has to hold hot and cold raw (all 15 days), as before `0213`.
- Moving saves no space, but costs I/O: ClickHouse copies each raw part once, at 3 days, on the same filesystem.
- `system.disks` shows `default` and `cold` with the same free space; do not add them up. Below 10 % free, ClickHouse's `move_factor` copies raw parts to `cold` early, which frees nothing.

With `true`, size the volumes per replica from the table in [tiered-retention.md](../../docs/benchmarks/tiered-retention.md#sizing): at 10,000 flows/s about 100 GB of hot raw (plus rollups and free space) on `data` and 400 GB on `cold` (arithmetic from one measured bytes-per-flow number, not a bound). An empty `coldStorage.storageClass` means the cluster's default class, not `storage.storageClass`.

**Choose before parts reach the cold disk** (3 days after the install or the upgrade; late or replayed rows older than 3 days go there at once). Switching either way mounts an empty directory over the old one and does not copy the files. Switch only if this returns nothing:

```sql
SELECT hostName(), count() FROM clusterAllReplicas('sanzu', system.parts) WHERE disk_name = 'cold' GROUP BY 1;
```

Moving a release that has parts there is not supported and not tested.

### Upgrading an existing release

From a release without tiered raw storage (0.1.1 and earlier), four things have to happen before `helm upgrade`, the first one first:

- Finish any [DLQ replay](#replaying-the-dead-letter-topic) and delete its Job (a replay row whose INSERT had an unknown outcome gets a new token after the upgrade and can be stored twice, [why](../../docs/delivery.md#upgrading-a-cluster-that-ran-the-pre-release-exactly-once-sink)).

- The migrations run in a `pre-upgrade` hook, against the ClickHouse that is already deployed, and `0213` needs the storage policy there: apply the new ClickHouseInstallation first.
- It names the Secret key `forensics-password` ([Query lanes](#query-lanes)), which the old release does not have: add that before. `helm upgrade` keeps the value. With `clickhouse.auth.existingSecret`, add the key to your own Secret (or to whatever manages it); that is needed on any upgrade to this chart.
- Connect must be stopped while the rollup migration `0303` runs ([why](../../docs/enrichers.md#outputs-as-rollup-keys)). Kafka keeps the flows meanwhile (48 h by default).

Also set `images.connect` to your copy of the [Sanzu Connect image](#connect-image) in `values.yaml` (0.1.1 ran the stock image, which this chart refuses), and `clickhouse.coldStorage` if you want the second volume. The commands are for release `sanzu` in namespace `sanzu` with the default 1 shard x 2 replicas:

```sh
helm get values sanzu -n sanzu -o yaml > values.yaml
# Now edit values.yaml: images.connect, and clickhouse.coldStorage if wanted.

S=sanzu-clickhouse-users   # or your clickhouse.auth.existingSecret
[ -n "$(kubectl -n sanzu get secret $S -o jsonpath='{.data.forensics-password}')" ] ||
  kubectl -n sanzu patch secret $S --type merge -p "{\"stringData\":{\"forensics-password\":\"$(openssl rand -hex 16)\"}}"

helm template sanzu deploy/helm/sanzu -n sanzu -f values.yaml --show-only templates/clickhouse/chi.yaml \
  | kubectl apply -n sanzu -f -
# The operator restarts the replicas one at a time. Wait until every one (shards x replicas) has the policy.
REPLICAS=2
PW=$(kubectl -n sanzu get secret $S -o jsonpath='{.data.admin-password}' | base64 -d)
until [ "$(kubectl -n sanzu exec chi-sanzu-sanzu-0-0-0 -c clickhouse -- clickhouse-client --user sanzu_admin --password "$PW" \
    -q "SELECT count() FROM clusterAllReplicas('sanzu', system.storage_policies) WHERE policy_name = 'sanzu_tiered' AND volume_name = 'cold'")" = "$REPLICAS" ]; do
  sleep 10
done
kubectl -n sanzu wait chi/sanzu --for=jsonpath='{.status.status}'=Completed --timeout=15m

N=$(kubectl -n sanzu get deployment sanzu-connect -o jsonpath='{.spec.replicas}')
kubectl -n sanzu scale deployment/sanzu-connect --replicas=0
kubectl -n sanzu wait --for=delete pod -l app.kubernetes.io/instance=sanzu,app.kubernetes.io/component=connect --timeout=180s
helm upgrade sanzu deploy/helm/sanzu -n sanzu -f values.yaml --timeout 20m
kubectl -n sanzu scale deployment/sanzu-connect --replicas="$N"   # or the new connect.replicas, if you changed it
kubectl -n sanzu rollout status deployment/sanzu-connect --timeout=10m
```

Without the ClickHouseInstallation applied first, the migration Job waits, says that the policy is missing, and fails the upgrade after `migrations.waitTimeoutSeconds` with nothing applied. If `helm upgrade` fails, fix the cause and run it again; leave Connect stopped meanwhile (Kafka's retention is the deadline). Parts stored before the upgrade stay on the data disk until they expire.

**Installed on kind** ([results](../../docs/benchmarks/results/20261210T012013Z-T13-helm-kind.txt); `SANZU_KIND_FROM=v0.1.1` or `SANZU_KIND_COLD=1` `tests/helm_kind.sh` repeats it): the upgrade from 0.1.1 by the commands above, with `coldStorage.enabled: false`, lost no row in raw or the rollups, and a fresh install with `true` works. In both, parts moved to `cold` and back, and the totals held after deleting both ClickHouse pods at once. `kubectl apply` warns that the ClickHouseInstallation lacks the `last-applied-configuration` annotation; that is expected. Not tested: a real storage driver (kind's volumes are world-writable, so `fsGroup` was not exercised; the pods run as uid/gid 101 with `fsGroup` 101, and on a driver that ignores it and gives a root-owned volume ClickHouse will not start), several nodes or shards, Helm 3, switching `coldStorage` on a running release, and moves by TTL over days.

## Security (PRD X1)

- **Kafka**: one listener, `tls` on 9093, with SCRAM-SHA-512 and `simple` authorization; there is no plaintext listener. KafkaUsers `<release>-goflow2` (Write flows-raw) and `<release>-connect` (Read flows-raw, group sanzu-connect; Write flows-dlq; for the [DLQ replay](#replaying-the-dead-letter-topic) Job also Write flows-raw, Read flows-dlq and Read on groups prefixed `dlqReplay.group`, default `sanzu-dlq-replay`). Topic and group names as configured, see [Names](#names). Clients trust the Strimzi cluster CA.
- **ClickHouse**: clients use HTTPS 8443 or native TLS 9440. Users are `sanzu_admin` (migrations, backups), `sanzu_ingest` (Connect: INSERT/SELECT on `sanzu.*`), `grafana` and `grafana_forensics` (both readonly=2, SELECT on `sanzu.*`, limits held by constraints: [Query lanes](#query-lanes)) and `sanzu_metrics` (Prometheus `clickhouse-tables` and `clickhouse-exporters` scrapes: SELECT on `system.parts`, plus SELECT on only the `flows_1m`/`flows_1h` columns the exporters query reads, and on `sanzu.rollup_reconcile` for the `clickhouse-rollup-reconcile` scrape; no raw flows). The query-text logs (`system.query_log`, `query_thread_log`, `query_views_log`) expire after `clickhouse.queryLogTTLDays` (15, as raw flows). Their passwords are in Secret `<release>-clickhouse-users`, generated once and kept on upgrade; bring your own with `clickhouse.auth.existingSecret` (keys `admin-password`, `ingest-password`, `grafana-password`, `forensics-password`, `metrics-password`). Plaintext 8123/9000/9009 stay open only for the operator and the replicas themselves; a NetworkPolicy enforces that (`clickhouse.networkPolicy`). The certificate comes from `clickhouse.tls.existingSecret`, or a cert-manager `Certificate` (`clickhouse.tls.certManager.issuerRef`), or else a self-signed CA that Helm generates and keeps. Set `clickhouse.tls.interserver: true` to encrypt replica-to-replica traffic too.
- **Grafana**: connects as the read-only `grafana` and `grafana_forensics` users over TLS. SSO goes through `grafana.env` / `grafana.envFromSecrets`, for example:
  ```yaml
  grafana:
    env:
      GF_SERVER_ROOT_URL: https://grafana.example.internal/
      GF_AUTH_GENERIC_OAUTH_ENABLED: "true"
      GF_AUTH_GENERIC_OAUTH_NAME: SSO
      GF_AUTH_GENERIC_OAUTH_CLIENT_ID: sanzu-grafana
      GF_AUTH_GENERIC_OAUTH_SCOPES: openid profile email
      GF_AUTH_GENERIC_OAUTH_AUTH_URL: https://sso.example.internal/authorize
      GF_AUTH_GENERIC_OAUTH_TOKEN_URL: https://sso.example.internal/token
      GF_AUTH_GENERIC_OAUTH_API_URL: https://sso.example.internal/userinfo
      GF_AUTH_DISABLE_LOGIN_FORM: "true"
    envFromSecrets: [grafana-oauth]   # holds GF_AUTH_GENERIC_OAUTH_CLIENT_SECRET
  ```
  Without a `GF_AUTH_*` key in `grafana.env`, the install notes warn that only the local admin login is configured. To use an existing Grafana instead, set `grafana.enabled: false`. The dashboard ConfigMaps still render with label `grafana_dashboard: "1"` for the Grafana sidecar; provision both datasources there from `grafana/provisioning/datasources/clickhouse.yaml` with the `SANZU_CLICKHOUSE_*` variables (`SANZU_CLICKHOUSE_FORENSICS_USER` = `grafana_forensics` and `_PASSWORD` from `forensics-password`), and keep its `queryTimeout` at `clickhouse.forensicsLimits.maxExecutionTime` - 10.
- **Pod security**: every pod the chart renders (goflow2 with its `udp-metrics` sidecar, Connect, Grafana, the ClickHouse and Keeper pod templates, the migration Job, the backup CronJob, and the Strimzi broker, entity-operator and Kafka-exporter pods) meets Pod Security Standard `restricted`, so the chart installs into a namespace labelled `pod-security.kubernetes.io/enforce: restricted`. That means non-root, seccomp `RuntimeDefault`, no privilege escalation and all capabilities dropped. Our own pods also set `automountServiceAccountToken: false`, since none of them call the Kubernetes API. The Strimzi entity operator keeps its token because it does call the API. goflow2, its `udp-metrics` sidecar, Connect, Grafana and the clickhouse-client Jobs run with a read-only root filesystem and an emptyDir on `/tmp`; Grafana writes only `/var/lib/grafana`, its data volume, which also holds the plugins it installs at start. ClickHouse and Keeper keep a writable root because their entrypoint and server write under `/etc` (users.d, preprocessed configs). Strimzi pods keep Strimzi's own root filesystem setting. The uids come from the pinned images (goflow2 100:65533, Connect 10001, Grafana 472, ClickHouse/Keeper 101). Override them in `podSecurity` only if you also change the image. `tests/helm/assert_podsecurity.py` checks all of this for every values case.

### Who searched for which address (owner decision open)

Today every Grafana user reads flows as the one ClickHouse user `grafana`, so `system.query_log` shows which queries ran (kept `clickhouse.queryLogTTLDays`, 15 days) but not which person ran them, and Grafana OSS has no audit log. Prometheus no longer shares that credential (it scrapes as `sanzu_metrics`, which cannot read raw flows and sees only exporter, time, byte and sampling columns of the rollups). Options for per-person attribution, none enabled by default:

1. **Grafana request log.** `grafana.env: {GF_SERVER_ROUTER_LOGGING: "true"}` logs every HTTP request, including `/api/ds/query`, at Info. It ties a user session to the time of a query, not to the query text; correlate with `system.query_log` by time and dashboard. Cheapest; coarse.
2. **Forward the Grafana user to ClickHouse.** The datasource's `forwardGrafanaHeaders` (plugin 4.16+) sends `X-Grafana-User` and dashboard/panel ids, but only over the HTTP protocol (the chart uses native TLS 9440), and ClickHouse does not record custom headers in `query_log`. It needs the datasource switched to HTTPS 8443 plus a small header-aware proxy (or a ClickHouse HTTP handler) that copies `X-Grafana-User` into the `log_comment` setting. Not verified here.
3. **Per-user ClickHouse identity.** Grafana's "Forward OAuth identity" (`oauthPassThru`) works only with ClickHouse Cloud or builds that accept JWTs; open-source ClickHouse would need per-person ClickHouse users (e.g. LDAP) and one datasource per group.

Decision for the owner (with legal/DPO, PRD X3): is "who searched for which IP" required for the pilot, and if so is option 1 enough or is option 2's proxy worth building?

## Grafana access

The bundled Grafana is a ClusterIP Service by default: reach it with `kubectl -n sanzu port-forward svc/<release>-grafana 3000:3000`. Two ways to expose it:

- **NodePort** (labs, k3s): `grafana.service.type: NodePort` and `grafana.service.nodePort: 32304` (30000-32767; the chart refuses a nodePort with type ClusterIP and the schema refuses one out of range). A fixed port keeps the URL stable across upgrades; unset, Kubernetes picks one. The login is then served over plain HTTP on every node address, so use it only on a trusted network.
- **Ingress**: `grafana.ingress.enabled: true` with `host` (required), optional `className`, `annotations`, `path` (`/`), `pathType` (`Prefix`) and `tls.secretName`. It renders a `networking.k8s.io/v1` Ingress to the Grafana Service port `http` and needs no annotations on Traefik (k3s default): `className: traefik`. The `tls:` block appears only when `tls.secretName` is set. With `host` set and no `GF_SERVER_ROOT_URL` in `grafana.env`, the chart sets `GF_SERVER_ROOT_URL` to `https://<host>/` (`http://<host>/` without TLS), which Grafana needs for OAuth redirects. A `grafana.env` value wins; set it yourself when Grafana is served under a sub-path.

```yaml
grafana:
  ingress:
    enabled: true
    className: traefik
    host: grafana.example.internal
    tls:
      secretName: grafana-tls
```

The TLS Secret is a `kubernetes.io/tls` Secret in the release namespace (or let cert-manager create it with the `cert-manager.io/cluster-issuer` annotation on the Ingress):

```sh
kubectl -n sanzu create secret tls grafana-tls --cert=tls.crt --key=tls.key
```

For production:

- Put SSO in front (generic OAuth settings in [Security](#security-prd-x1) and `grafana.env` in values.yaml) or an authenticating proxy, and set `GF_AUTH_DISABLE_LOGIN_FORM: "true"` once SSO works, so the local admin form is not exposed.
- Never expose the admin login over plain HTTP on an untrusted network: use the Ingress with TLS, not a bare NodePort.
- Rotate the generated admin password (Secret `<release>-grafana-admin`, key `admin-password`; or bring your own with `grafana.adminSecret`), and restart Grafana after changing the Secret.
- Viewers need read-only access only: map SSO groups to the `Viewer` role (`GF_AUTH_GENERIC_OAUTH_ROLE_ATTRIBUTE_PATH`) and give `Admin` to few people. Whatever the role, Grafana reaches ClickHouse as the read-only `grafana` and `grafana_forensics` users.

## Sizing and scaling

Connect is the tier that needs cores; it is CPU-bound and scales with replicas in one consumer group
(owner decision 2026-12-05: keep Connect, scale horizontally; full numbers and method in
[docs/benchmarks/load-test-b.md](../../docs/benchmarks/load-test-b.md#sizing)). The shipped pipeline
(input batching off) measured **~2,450 flows/s per Connect core** with all four enrichment processors
on, and ClickHouse **~0.11 cores per 1,000 flows/s** per 2-replica shard. Planning Connect at 70 % CPU
at the peak rate:

| Peak flows/s | `connect.replicas` x `resources.requests.cpu` | ClickHouse cores per replica (2 replicas) | `kafka.topics.flowsRaw.partitions` |
|---|---|---|---|
| 5,000 | 3 x 1 (defaults) | 1 | 24 |
| 10,000 | 3 x 2 | 1 | 24 |
| 20,000 (extrapolated) | 3 x 4 | 2 | 24 |
| 30,000 (extrapolated) | 5 x 4 | 3 | 24 |
| 50,000 (extrapolated) | 8 x 4 | 4 | 24 |
| 100,000 (extrapolated) | 15 x 4 | 4, with 2 shards | 24 |
| 200,000 (extrapolated) | 24 x 5 | 8, with 2 shards | 48 (24 is the cap) |
| 500,000 (extrapolated) | 74 x 4 | 8, with ~5 shards | >= 96 |

The shipped configuration was measured on one 16-vCPU host up to 19,569 flows/s (Connect saturated)
and kept up at 16,000 flows/s. Rows marked (extrapolated) apply the measured per-core rate to higher
rates and are not measurements; check them with `make bench-loadtest` (or real traffic) before
relying on them. Keep the Connect memory limit at 3Gi for at-least-once (exactly-once runs in 1Gi; `connect.sink.maxInFlightRows` bounds the rows it holds).
The figures above are for the at-least-once pipeline (0.1.x). Exactly-once sizing (unreleased) is measured in [docs/benchmarks/exactly-once.md](../../docs/benchmarks/exactly-once.md); until then plan it as at-least-once. In at-least-once mode, turning on input batching (`CONNECT_INPUT_BATCH_COUNT` in `connect.env`) cuts Connect cores by about a quarter (3,260 instead of 2,440 flows/s per core) but sends a rejected row's whole input batch to `flows-dlq`.

How to scale:

- **Fixed**: set `connect.replicas` and `connect.resources.requests.cpu` from the table; `helm upgrade`.
  Adding or removing a replica rebalances the consumer group: partitions pause for a few seconds and
  uncommitted batches are re-read (at-least-once mode: duplicates, never loss; exactly-once mode, unreleased: re-read blocks are recognised and not stored again).
- **Autoscaling on CPU**: `connect.autoscaling.enabled: true` renders a HorizontalPodAutoscaler
  (`autoscaling/v2`, needs metrics-server) on CPU utilisation of the requests, with `minReplicas`,
  `maxReplicas` and `targetCPUUtilizationPercentage` (default 70), and a slow scale-down (one pod per
  2 minutes after a 10-minute window) to avoid rebalance storms. `connect.replicas` is then ignored.
  Switching an existing release to autoscaling removes `spec.replicas` from the Deployment, so the
  upgrade briefly scales Connect to 1 pod (and rebalances the consumer group) until the HPA restores
  `minReplicas`; do it at a quiet time, or expect a short backlog that then drains.
  The chart refuses a `maxReplicas` above the `flows-raw` partition count, because extra consumers get
  no partition.
- **Autoscaling on consumer lag** needs an external-metrics adapter (KEDA's Kafka scaler or
  prometheus-adapter on `kafka_consumergroup_lag`); the chart does not ship one.
- **Partitions cap parallelism**: one partition is consumed by one replica, so 24 partitions mean at most
  24 busy replicas. Raise `kafka.topics.flowsRaw.partitions` before going past that (Kafka cannot
  reduce partitions; adding them remaps exporters to partitions once, which the pipeline tolerates).
  Flows are keyed by exporter, so the busiest exporter must fit one replica (~9,800 flows/s at 4 cores).
- **Signals**: lag that grows (`SanzuKafkaConsumerFallingBehind`, `SanzuKafkaLagTimeHigh`; `SanzuConnectScaleCeiling` when more replicas cannot help) while Connect runs at its CPU request means
  add replicas; lag that grows while Connect is idle points at ClickHouse or one hot partition.

## Production checklist

[`deploy/helm/examples/production-values.yaml`](examples/production-values.yaml) is the starting point: 10,000 flows/s, exactly-once, 2 ClickHouse shards x 2 replicas, monitoring, backups and a TLS Ingress for Grafana, with the changes for 50,000 flows/s as comments. Every sizing number in it carries its source in the file's comments (measured: [load-test-b](../../docs/benchmarks/load-test-b.md#sizing), [exactly-once](../../docs/benchmarks/exactly-once.md), [storage](../../docs/benchmarks/storage.md); anything else is marked extrapolated, judgement or chart default). It is one file, not a 10k and a 50k file, because 50,000 flows/s was never measured (the shipped configuration stored about 18,000 rows/s on one host): the 50k lines stay comments until you have ramped to them. `make test-helm` renders the file and `tests/helm/assert_production.py` checks the render (resources on every container, PDBs, monitors and rules, backup, Ingress with TLS, replicas, exactly-once); it does not prove the sizes fit your traffic.

Walk this before go-live. The file does not install as is: the lines marked `REPLACE` / `REPLACE_ME` (image, enrichment data claim, ingress class) fail on purpose.

**Sizing and storage**

- [ ] Peak flows/s measured at the exporters, not guessed; `connect.replicas` x `requests.cpu` from [Sizing and scaling](#sizing-and-scaling) at 70 % CPU. The busiest exporter must fit one Connect replica (~9,800 flows/s at 4 cores).
- [ ] `clickhouse.storage.size` from your own bytes per flow: `loadtest/study/bytes_per_flow.py --sizes` on a sample of your traffic ([storage.md](../../docs/benchmarks/storage.md)). The file's 6Ti is an upper bound from a synthetic generator; the 1h rollup kept 365 days dominates. A PVC grows but never shrinks: use a StorageClass with `allowVolumeExpansion: true`, and alert on `SanzuClickHouseDiskFillingUp`.
- [ ] `kafka.storage.size` (250Gi in the file) rests on ~110 bytes per `flows-raw` record, measured on the k3s lab with NetFlow v5 (2026-12-11): 10,000 flows/s x 110 B x 48 h = 190 GB per broker, +30 %. IPFIX / v9 with IPv6 or more fields is larger: re-measure on your traffic (`du -b` of one partition's `*.log` files divided by its current minus oldest offset) and resize before the topic reaches its retention.
- [ ] Nodes: ClickHouse 2 CPU / 8 GiB x 4 pods, Connect 2 CPU / 1 GiB x 3, Kafka 1 CPU / 4 GiB x 3, Keeper x 3, goflow2 x 3 fit on the nodes you have with room for one node lost; `clickhouse.nodeSelector` / `tolerations` if the data tier gets dedicated nodes.
- [ ] Enrichment data: `connect.dataVolume` holds your own exporters, interfaces, prefixes and a real GeoIP database; `connect.sampleData` is off. Connect memory raised for the enricher tables ([Memory](#memory)).

**Retention**

- [ ] `kafka.topics.flowsRaw.retentionHours` (48) is the time you have to repair Connect or ClickHouse before unread records are deleted. The chart refuses a value that, plus 24 h, reaches the 15-day raw TTL (exactly-once would store a late record again). Raising it means more Kafka disk.
- [ ] Raw 15 d, 1m 7 d, 5m 90 d, 1h 365 d, query logs `clickhouse.queryLogTTLDays` (15; the exactly-once sink reads its INSERT history from `system.query_log`: the chart refuses less than 5 (the longest look-back is 108 h), see [Residuals](../../docs/delivery.md#residuals)): agree with your data-retention policy before sending real addresses. The query logs hold the addresses people searched for.

**High availability**

- [ ] At least 3 nodes (3 zones if you have them). Spreading defaults to soft: the chart's topology spread (goflow2, Connect, Kafka) and ClickHouse / Keeper pod anti-affinity are *preferred*, so on fewer nodes than replicas pods share a node and one node loss takes more than one replica. Check `kubectl -n sanzu get pods -o wide` after install. `clickhouse.antiAffinity: required` and `clickhouse.keeper.antiAffinity: required` make it hard (one pod of that kind per node, or per `topologyKey` domain such as `topology.kubernetes.io/zone`): ClickHouse then needs at least `shardsCount` x `replicasCount` schedulable nodes and Keeper at least `replicas`, otherwise the surplus pods stay Pending. `examples/production-values.yaml` sets both, with the node arithmetic.
- [ ] Node drains with node-pinned storage (local-path, local PVs). A drain of a node that holds **two ClickHouse pods cannot finish**: the operator's PodDisruptionBudget (`maxUnavailable: 1`) is taken by the first evicted pod, which then stays Pending because its volume is pinned to the drained node, so the second eviction is refused for ever (observed on the k3s lab, [k8s-chaos.md](../../docs/benchmarks/k8s-chaos.md), "Drain blocked by a PDB"; the chaos run was aborted by it). Pick one: (a) `clickhouse.antiAffinity: required`, one ClickHouse pod per node, so a drain evicts one pod; (b) network storage that follows the pod; (c) the manual procedure, one ClickHouse pod at a time: `kubectl cordon <node>`, `kubectl -n sanzu delete pod <one clickhouse pod on it>`, wait until replication has caught up (`SYSTEM SYNC REPLICA <table>` returns, and `SELECT sum(queue_size), countIf(is_readonly) FROM system.replicas WHERE database = 'sanzu'` is 0 / 0 on every replica, the convergence check of `tests/k8s/chaos.py`), then the next pod; drain the rest once no ClickHouse pod is left on the node. With (a) or (c) the evicted pod stays Pending until the node is uncordoned (local storage), and its shard runs on one replica meanwhile.
- [ ] PodDisruptionBudgets: the chart renders goflow2's and Connect's (`maxUnavailable: 1`); the Strimzi and Altinity operators create Kafka's, the ClickHouse cluster's (`chi-<name>-<cluster>`) and Keeper's (observed on the lab cluster, `kubectl -n sanzu get pdb`). Node drains then go one pod at a time.
- [ ] goflow2 placement and exporter addressing ([Collector placement](#collector-placement)): exporters send to a **VIP** announced only from nodes that run a goflow2 pod (MetalLB L2 or BGP with `externalTrafficPolicy: Local`, set by the chart), not to a fixed node IP: a node without a goflow2 pod does not deliver the packet to goflow2 (on the lab it was refused, and for a while delivered with a wrong exporter address through k3s ServiceLB), so flows are lost or mis-attributed without any sign on the router side. Run goflow2 as a DaemonSet (`goflow2.kind: DaemonSet`, `goflow2.nodeSelector` on the labelled ingress nodes) when exporters must reach every ingress node. The VIP is fixed (`goflow2.service.annotations` / `loadBalancerIP`), exporters refresh their NetFlow v9 / IPFIX templates at least every 60 s, and the nodes receive UDP from the exporters.
- [ ] The chart ships no egress NetworkPolicy and the pods have no CPU limits; both are cluster policy, set them there if you need them.

**Monitoring and alerts**

- [ ] prometheus-operator CRDs and a Prometheus that selects the chart's monitors and rules: `monitoring.labels` equals the Prometheus' `serviceMonitorSelector` / `podMonitorSelector` / `ruleSelector` labels ([Monitoring hooks](#monitoring-hooks)). `grafana.prometheusUrl` points at it.
- [ ] Every scrape target is UP (`SanzuTargetDown` silent) and the *Pipeline health* and *Sanzu operations* dashboards show data.
- [ ] Alertmanager routes `severity` labels to a pager or channel somebody reads, and a test alert reaches it. The runbook for the alerts below is [docs/operations-runbook.md](../../docs/operations-runbook.md).
- [ ] The capacity alerts are understood by whoever is on call: `SanzuKafkaConsumerFallingBehind`, `SanzuKafkaLagTimeHigh`, `SanzuKafkaRetentionHeadroomLow` / `Critical`, `SanzuConnectScaleCeiling`, `SanzuKafkaDiskFillingUp`, `SanzuClickHouseDiskFillingUp`, `SanzuClickHouseTooManyParts`.
- [ ] Prometheus keeps enough history for the ops rules (`SanzuPrometheusHistoryTooShort` silent).

**Delivery (exactly-once)**

- [ ] `connect.delivery: exactly-once` (the default). Settings left at the defaults unless a measurement says otherwise (`connect.blocks.*`, `connect.sink.*`); the mechanism and its limits are in [docs/delivery.md](../../docs/delivery.md).
- [ ] Alerts for the sink are routed: `SanzuSinkConfigError`, `SanzuSinkPartitionBlocked`, `SanzuSinkUnverified`, `SanzuSinkRollupsUnchecked`, `SanzuProvenanceDuplicates`, `SanzuRollupMismatch`.
- [ ] Alerts for the collector are routed: `SanzuCollectorKafkaDrops`, `SanzuCollectorUdpLoss`, `SanzuCollectorReceiveDrops`, `SanzuUnknownExporter`, `SanzuExporterClusterAddress`.
- [ ] `monitoring.clusterCIDRs` lists this cluster's pod and service CIDRs; empty, `SanzuExporterClusterAddress` cannot fire and an exporter behind NAT shows only as unknown ([Collector placement](#collector-placement)).
- [ ] Never switch `connect.delivery` on a running release without scaling Connect to 0 first (install notes).

**Backups and restore**

- [ ] `backup.enabled: true` with a real `s3Endpoint` and `credentialsSecret` ([Backups](#backups-prd-s10)); a bucket lifecycle rule expires old backups. Only `flows_5m` and `flows_1h` are backed up: raw `flows` and the 1m rollup are not.
- [ ] A backup was run by hand (`kubectl -n sanzu create job --from=cronjob/<release>-clickhouse-backup <name>`) and succeeded, **and a restore was tested** in a scratch environment, with the commands in the Backups section. A backup nobody restored is not a backup.
- [ ] Kafka and ClickHouse volumes are covered by your cluster's own volume snapshots or a decision that they are not.

**Grafana and secrets**

- [ ] Grafana is reached through the Ingress with TLS (`grafana.ingress`, a `kubernetes.io/tls` Secret), the Service is ClusterIP, no `nodePort` ([Grafana access](#grafana-access)).
- [ ] SSO (or an authenticating proxy) is in front, `GF_AUTH_DISABLE_LOGIN_FORM` is set once it works, SSO groups map to `Viewer` for most people, the generated admin password is rotated or `grafana.adminSecret` is your own.
- [ ] Passwords come from your secret store: `clickhouse.auth.existingSecret`, `grafana.adminSecret`, `backup.credentialsSecret`, `grafana.envFromSecrets`; none of them in a values file in git.
- [ ] ClickHouse TLS from your issuer (`clickhouse.tls.existingSecret` or `certManager.issuerRef`), `clickhouse.tls.interserver: true`; the namespace is labelled `pod-security.kubernetes.io/enforce=restricted` (the pods meet it).
- [ ] `clickhouse.networkPolicy.metricsFrom` is narrowed from its default (any pod in the cluster may scrape 9363 and Keeper's metrics port) to your Prometheus namespace.

**Images, upgrades and migrations**

- [ ] `images.connect` and `images.goflow2` are the Sanzu builds (`make connect-image`, `make goflow2-image`) in your own registry, pinned tags (never `latest`); the other images are the chart's pinned versions ([docs/versions.md](../../docs/versions.md)), mirrored if the nodes cannot pull the public ones. The pull Secret is named in the top-level `imagePullSecrets` (not under `images:`).
- [ ] The operators (Strimzi 1.3.1, Altinity 0.27.4) are installed once, at the pinned versions, and upgraded before the chart needs it ([Prerequisites](#prerequisites)).
- [ ] You have read [Migrations and upgrades](#migrations-and-upgrades): `helm upgrade -f <your values>` with `--timeout 20m`, never `--reuse-values`; migrations run before the upgrade and must stay backward compatible; `helm rollback` does not undo a schema change.
- [ ] The values file is in version control and the same file is used by every upgrade; `helm template` of it is the diff you review.

## Example: small k3s cluster

A worked example: [`deploy/helm/examples/k3s-values.yaml`](examples/k3s-values.yaml), whose comments explain every sizing choice. It was run on k3s v1.37.3 (above the Kubernetes 1.32 Strimzi requires) with three nodes — a control plane of 4 CPU / 8 GB and two workers of 16 CPU / 16 GB — k3s's default `local-path` StorageClass and its built-in ServiceLB. It is a lab, not a production install: sample enrichment data, no monitoring stack, no backups ([what it is not](#what-it-is-not)).

1. Install the operators once per cluster, exactly as in [Prerequisites](#prerequisites):

   ```sh
   helm install strimzi https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.3.1/strimzi-kafka-operator-helm-3-chart-1.3.1.tgz \
     -n strimzi --create-namespace --set watchAnyNamespace=true
   helm install clickhouse-operator https://github.com/Altinity/clickhouse-operator/releases/download/release-0.27.4/altinity-clickhouse-operator-0.27.4.tgz \
     -n kube-system
   ```

2. Build and push the [Connect image](#connect-image), then set `images.connect` in the values file to `<registry>/sanzu-connect:<tag>` (it ships as a `REPLACE_ME` placeholder). Make the package public, or create a `docker-registry` Secret in the namespace and name it in the top-level `imagePullSecrets` (not under `images:`): Connect, goflow2, Grafana, ClickHouse, Keeper and the migration Job get it; the Kafka pods run Strimzi's public images:

   ```sh
   make connect-image
   docker tag sanzu-connect:$(cat VERSION) <registry>/sanzu-connect:$(cat VERSION)
   docker push <registry>/sanzu-connect:$(cat VERSION)
   ```

3. Create the namespace and label it (every pod meets PSS `restricted`; `helm install` below does not create the namespace), then install:

   ```sh
   kubectl create namespace sanzu
   kubectl label namespace sanzu pod-security.kubernetes.io/enforce=restricted
   helm install sanzu deploy/helm/sanzu -n sanzu -f deploy/helm/examples/k3s-values.yaml --wait --timeout 20m
   ```

   Keep `--wait --timeout 20m`: the migration hook Job may need most of that time (its own `migrations.activeDeadlineSeconds` is 1200), and a shorter Helm client timeout leaves the release `failed` while the Job is still running. Nothing is wrong in that case: run `helm upgrade` with the same flags and it finishes:

   ```sh
   helm upgrade sanzu deploy/helm/sanzu -n sanzu -f deploy/helm/examples/k3s-values.yaml --wait --timeout 20m
   ```

4. Send flows. The goflow2 Service is type LoadBalancer with `externalTrafficPolicy: Local` (not a values knob, every type but ClusterIP gets it), so the exporter's source address survives to `sampler_address` (ClientIP session affinity keeps one exporter on one pod). The cost: **only nodes that run a goflow2 pod answer**; a node IP without a goflow2 pod is not a safe target (lost flows, or on ServiceLB possibly delivered with a wrong exporter address: see [Collector placement](#collector-placement)). Point exporters at the LoadBalancer VIP, not at a node IP (see [Collector placement](#collector-placement)). On k3s, ServiceLB exposes the Service on every node IP, so for a lab with generators aimed at node IPs run goflow2 as a DaemonSet on those nodes. Traffic without real exporters comes from the repo's demo generator, `TARGET=<address> python3 generator/flowgen.py` (sFlow carries its agent address inside the datagram; NetFlow v9 and IPFIX without `CAP_NET_RAW` use the sending host's address as the exporter, which the sample data does not describe).

5. Verify. Per-shard counts, on any ClickHouse replica:

   ```sh
   PW=$(kubectl -n sanzu get secret sanzu-clickhouse-users -o jsonpath='{.data.admin-password}' | base64 -d)
   kubectl -n sanzu exec chi-sanzu-sanzu-0-0-0 -c clickhouse -- clickhouse-client --user sanzu_admin --password "$PW" \
     -q "SELECT hostName(), count() FROM clusterAllReplicas('sanzu', sanzu.flows_local) GROUP BY 1"
   ```

   Expect four rows — one per replica — with rows on every shard and the two replicas of a shard agreeing. Rollups = raw when the reconciliation query of [docs/rollups.md](../../docs/rollups.md#reading-the-table) returns no rows (the `rollup_reconcile` view checks every replica every 15 minutes):

   ```sh
   kubectl -n sanzu exec -i chi-sanzu-sanzu-0-0-0 -c clickhouse -- \
     clickhouse-client --user sanzu_admin --password "$PW" <<'SQL'
   SELECT replica, hour, `rollup`,
          argMax(raw_flows - rollup_flows, check_time)     AS flows_diff,
          argMax(raw_bytes - rollup_bytes, check_time)     AS bytes_diff,
          argMax(raw_packets - rollup_packets, check_time) AS packets_diff,
          max(check_time) AS last_check
   FROM clusterAllReplicas('sanzu', sanzu.rollup_reconcile)
   WHERE hour > now() - INTERVAL 6 DAY
   GROUP BY replica, hour, `rollup`
   HAVING argMax(differs, check_time)
   ORDER BY hour, replica, `rollup`
   SQL
   ```

   And the exactly-once sink holds no partition back — this must print nothing (the log line of the state `SanzuSinkPartitionBlocked` alerts on; with monitoring off here, the log is what you have):

   ```sh
   kubectl -n sanzu logs -l app.kubernetes.io/instance=sanzu,app.kubernetes.io/component=connect --prefix --tail=-1 | grep "claim is waiting"
   ```

   The bundled Grafana is a ClusterIP Service: `kubectl -n sanzu port-forward service/sanzu-grafana 3000:3000`, local admin login, password in the `sanzu-grafana-admin` Secret.

### What it is not

- No prometheus-operator CRDs on the cluster: `monitoring.serviceMonitors` and `monitoring.prometheusRules` are `false`, so no ServiceMonitors, PodMonitors or PrometheusRules render; the alerts and most of the operations dashboard need them ([Operations dashboard](#operations-dashboard)).
- No S3: `backup.enabled: false`, no backup CronJob.
- `connect.sampleData: true`: flows are enriched with the repo's **sample** data only ([Enrichment data](#enrichment-data)).
- Not production sizing: the sizes fit three lab nodes, not a target rate ([Sizing and scaling](#sizing-and-scaling)).

`make test-helm` lints, renders and validates the example values (no assertions beyond that).

## High availability (milestone 5)

| Tier | Replicas | Single-pod loss |
|---|---|---|
| goflow2 | 3, spread over nodes, PDB maxUnavailable 1 | The LB re-hashes that pod's exporters to another pod. Packets in flight and the NetFlow v9/IPFIX templates are lost until the exporter re-sends templates (keep template refresh <= 60 s, PRD C6). This is UDP, so nothing was acknowledged. |
| Kafka | 3 dual-role KRaft nodes, RF 3, min.insync.replicas 2 | Partitions fail over. Connect's offsets live in Kafka. |
| Connect | 3, one consumer group, PDB maxUnavailable 1 | The group rebalances and uncommitted batches are re-read. Offsets are committed only after ClickHouse acks (E4), so the worst case is duplicates. |
| ClickHouse | shards x 2 replicas, Keeper x 3 | Inserts go to the other replica. `sanzu_ingest` uses `distributed_foreground_insert=1`, so an ack means the row is in a replicated part on a PVC (not that it reached the disk's platters: ClickHouse does not fsync parts by default, so a power loss or host crash can lose a part that only the crashed replica held, [delivery.md](../../docs/delivery.md#residuals)). You can sync raw parts by hand ([below](#syncing-raw-to-disk)); the chart has no value for it and its cost was not measured. In exactly-once mode a partition can wait, with no timeout, for the lost pod if it needs a part that only that pod holds ([runbook](../../docs/operations-runbook.md#sanzusinkpartitionblocked)). |

Known limit: stock goflow2 v2.2.7 hard-codes its Kafka producer settings (acks=1, 3 retries 100 ms apart) and has no flag to change them, so a broker restart cost flows: on the k3s lab (2026-12-11, `tests/k8s/chaos.sh`, [docs/benchmarks/k8s-chaos.md](../../docs/benchmarks/k8s-chaos.md)) a graceful broker pod delete lost 24 flows at the collector and a node drain lost 72 (`Failed to produce message to topic flows-raw`), in 2 of 4 runs, while every record that reached Kafka was stored exactly once. The chart therefore runs the Sanzu goflow2 build (`images.goflow2`, [goflow2/README.md, Producer](../../goflow2/README.md#producer)): acks=all, an idempotent producer with one in-flight produce per broker, produce and metadata retries that cover `goflow2.producer.retryMax x retryBackoff` (60 s by default) and an in-memory buffer (`goflow2.producer.bufferMessages`). On the lab, with that build, 3 broker kills and 1 node drain gave goflow2's flow count = Kafka's offsets exactly, with 0 missing and 0 duplicated rows and the producer's drop counter at 0 ([docs/benchmarks/goflow2-producer.md](../../docs/benchmarks/goflow2-producer.md); a low traffic rate, about 40-70 flows/s). What can still lose flows is visible: Kafka unreachable for longer than the retry budget (counted in `goflow2_kafka_dropped_flows_total`, alert `SanzuCollectorKafkaDrops`), a buffer that fills (the excess then drops at the UDP queue, `SanzuCollectorReceiveDrops` / `SanzuCollectorUdpLoss`), and a broker lost beyond its replication. Not measured: the throughput limit of one in-flight produce per broker at high rates, and a pod shutdown during a broker outage. `SanzuCollectorKafkaShortfall` compares goflow2's count with Kafka's. UDP loss before the collector cannot be recovered (PRD M4).

### Syncing raw to disk

An option, off by default; its cost was not measured. What it closes and leaves: [delivery.md](../../docs/delivery.md#option-sync-raw-to-disk-before-an-insert-is-acknowledged). Set it on every ClickHouse server (namespace and release `sanzu` here; not tested as written):

```sh
PW=$(kubectl -n sanzu get secret sanzu-clickhouse-users -o jsonpath='{.data.admin-password}' | base64 -d)
for p in $(kubectl -n sanzu get pods -l clickhouse.altinity.com/chi=sanzu -o jsonpath='{.items[*].metadata.name}'); do
  kubectl -n sanzu exec $p -c clickhouse -- clickhouse-client --user sanzu_admin --password "$PW" -q \
    "ALTER TABLE sanzu.flows_local MODIFY SETTING fsync_after_insert = 1, fsync_part_directory = 1"
done
```

Read it back with the query in delivery.md, in the same loop; both columns must be 1.

## Replaying the dead-letter topic

`flows-dlq` records can be inspected and re-sent with a one-off Job, rendered on its own with the release's
name, namespace and values:

```sh
helm get values sanzu -n sanzu -o yaml > values.yaml
helm template sanzu deploy/helm/sanzu -n sanzu -f values.yaml --set dlqReplay.enabled=true \
  --show-only templates/connect/dlq-replay.yaml | kubectl apply -n sanzu -f -
kubectl logs -n sanzu -f job/sanzu-dlq-replay
kubectl delete -n sanzu job/sanzu-dlq-replay configmap/sanzu-dlq-replay
```

It is a dry run unless `dlqReplay.dryRun=false`; filter with `dlqReplay.class`, `from`, `to`. In exactly-once mode (unreleased) the Job goes through the same sink as the pipeline: a second replay of insert records is a no-op while their rows are in raw, and decode records re-produced to `flows-raw` get new offsets (a second replay of those stores them twice). In at-least-once mode each record is
replayed once per consumer group (`dlqReplay.group`), except the last ~1 s of a run that died hard and an
INSERT that completed but whose reply timed out: those records are sent again (insert rows then rely on a
best-effort dedup token, decode records are stored twice). Do not reset the group or use a new one for
classes already replayed. Rows dead-lettered by 0.1.0 are skipped
(batching unknown); if that install never set `connect.pipeline.inputBatchCount` above 1, set
`dlqReplay.includeLegacy=true`. Details and limits: [docs/dlq-replay.md](../../docs/dlq-replay.md). `make helm-kind` runs
this Job (dry run, replay, second run) against rows ClickHouse rejected on the kind cluster.

## Backups (PRD S10)

Off by default. `backup.enabled: true` adds a daily CronJob (`backup.schedule`) that runs
`BACKUP TABLE sanzu.flows_5m_local, TABLE sanzu.flows_1h_local ON CLUSTER '<cluster>' TO S3(sanzu_backup, '<UTC timestamp>/')`.
`sanzu_backup` is a ClickHouse named collection holding `backup.s3Endpoint` and the credentials from `backup.credentialsSecret` (keys `access-key-id`, `secret-access-key`). Without that secret, it uses environment or IAM credentials. No credential appears in a query or a log. Raw `flows` (15-day TTL) and `flows_1m` (7-day TTL) are not backed up. Expire old backups with a bucket lifecycle rule.

`ON CLUSTER` on replicated tables stores each shard's data once. Replicas agree through Keeper on which one writes each part. A backup taken from N shards restores to N shards (the bucket holds `shards/<n>/replicas/1/...`).

**Set up S3** (any S3-compatible store: AWS S3, GCS interoperability, Ceph, SeaweedFS ...):

```sh
kubectl -n <ns> create secret generic sanzu-backup-s3 \
  --from-literal=access-key-id=... --from-literal=secret-access-key=...
# values:
#   backup: {enabled: true, s3Endpoint: "https://s3.eu-west-1.amazonaws.com/my-bucket/sanzu/", credentialsSecret: sanzu-backup-s3}
```

The endpoint is `<scheme>://<host>[:port]/<bucket>/<prefix>/` with a trailing slash. Changing it or the Secret rolls the ClickHouse pods one at a time (the operator restarts each replica; ingestion keeps going from Kafka). For a lab store on k3s see `examples/lab/seaweedfs-s3.yaml` (pinned SeaweedFS, not for production).

**Run a backup on demand:**

```sh
kubectl -n <ns> create job --from=cronjob/<release>-clickhouse-backup backup-manual-1
kubectl -n <ns> wait --for=condition=complete job/backup-manual-1 --timeout=10m
kubectl -n <ns> logs job/backup-manual-1      # "BACKUP_CREATED", then "backup: done"
```

**Verify a backup by restoring it into a scratch database** (never touches `sanzu.*`; tested on the k3s lab, results in [docs/benchmarks/k8s-backup.md](../../docs/benchmarks/k8s-backup.md)).
Do not run `RESTORE ... AS <other name>` alone: the backup keeps each table's Keeper path, which the live tables already use, so the restored table would claim the live tables' replica path (expected to fail with `REPLICA_ALREADY_EXISTS`; not run on the lab, to keep the live tables' Keeper nodes untouched). Create the scratch tables yourself with their own Keeper path, then restore into them. `allow_different_table_def=1` is needed because the definition differs by that path (without it: `CANNOT_RESTORE_TABLE`).

```sh
CH="kubectl -n <ns> exec chi-<chi>-<cluster>-0-0-0 -c clickhouse -- clickhouse-client --user sanzu_admin --password <password>"
B=<yyyymmddThhmmssZ>
$CH -q "CREATE DATABASE scratch_restore ON CLUSTER '<cluster>'"
for t in flows_5m_local flows_1h_local; do   # same DDL, scratch database + scratch Keeper path
  $CH --query "$($CH -q "SHOW CREATE TABLE sanzu.$t" --format TSVRaw \
    | sed -e "s#CREATE TABLE sanzu\.$t#CREATE TABLE scratch_restore.$t ON CLUSTER '<cluster>'#" \
          -e "s#/sanzu/$t'#/scratch_restore/$t'#")"
done
$CH --query "RESTORE TABLE sanzu.flows_5m_local AS scratch_restore.flows_5m_local,
                   TABLE sanzu.flows_1h_local AS scratch_restore.flows_1h_local ON CLUSTER '<cluster>'
             FROM S3(sanzu_backup, '$B/') SETTINGS allow_different_table_def=1"
```

Compare only time buckets that were complete when the backup started (buckets before `toStartOfFiveMinute` / `toStartOfHour` of the backup's start time; newer ones keep changing): `count()` and `sum(flow_count)` of `scratch_restore.flows_5m_local` against `sanzu.flows_5m_local` and against the raw `sanzu.flows_local` row count, per host through `clusterAllReplicas`. Then clean up (`SYNC` removes the tables' Keeper nodes):

```sh
$CH -q "DROP DATABASE scratch_restore ON CLUSTER '<cluster>' SYNC"
```

ClickHouse leaves an empty `/clickhouse/tables/<shard>/scratch_restore` Keeper node behind; it is harmless (`clickhouse-keeper-client -q "rm '/clickhouse/tables/<shard>/scratch_restore'"` removes it).

**Real restore** (also in the comment at the top of `templates/clickhouse/backup.yaml`). This is the documented procedure; it was **not run on the live tables** (only the scratch restore above was):

1. Pick the backup: each run writes under `<s3Endpoint><yyyymmddThhmmssZ>/`.
2. Make sure the schema exists (install/upgrade runs the migrations Job) and the cluster has the same number of shards as when the backup was taken.
3. **Stop Connect** (`kubectl -n <ns> scale deploy/<release>-connect --replicas=0`; Kafka keeps the records, 48 h). Nothing may write into the rollups while they are restored and rebuilt. `RESTORE` needs empty target tables. This deletes their current rows:
   ```sh
   kubectl -n <ns> exec -it chi-<chi>-<cluster>-0-0-0 -c clickhouse -- clickhouse-client \
     --user sanzu_admin --ask-password --multiquery --query "
     TRUNCATE TABLE sanzu.flows_5m_local ON CLUSTER '<cluster>' SYNC;
     TRUNCATE TABLE sanzu.flows_1h_local ON CLUSTER '<cluster>' SYNC;
     RESTORE TABLE sanzu.flows_5m_local, TABLE sanzu.flows_1h_local ON CLUSTER '<cluster>'
       FROM S3(sanzu_backup, '<yyyymmddThhmmssZ>/')"
   ```
   Replication fills the other replicas, and `sanzu.flows_5m` / `sanzu.flows_1h` show the rows straight away.
4. **Rebuild the hours after the backup from raw.** This is always case B of [the rebuild rule](../../docs/rollups.md#when-connect-may-keep-running-exactly-once-mode) (derived from the code and checked in the simulator only), because `TRUNCATE` also empties the current hours: Connect at 0, no INSERT by `sanzu_ingest` running, rebuild, then the raise in step 5. The restored `flows_5m` and `flows_1h` hold nothing newer than the backup. Raw is kept 15 days, so rebuild every whole hour from the hour of the backup up to the hour of now for both tables, as [Rebuild a rollup from raw](../../docs/rollups.md#rebuild-a-rollup-from-raw) says (one replica per shard, after `SYSTEM SYNC REPLICA sanzu.flows_local`). **Nothing alerts for this gap:** the reconciliation checks only the hours up to 48 to 49 hours back, so a backup of 5 days leaves the days between 5 days and 2 days ago short without any alert if you skip this step. `flows_1m` and the distinct-address tables are not in the backup and are not touched.
5. **Raise the generation** (`clickhouse/raise_generation.sh --helm --namespace <ns> --release <release> --reason "restore of <backup>"`; a restore is one of its cases) and run `clickhouse/raise_generation.sh --check`, then **verify** with `clickhouse/verify_rollups.sh --helm --namespace <ns> --release <release> --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'` over the hours you rebuilt (only hours that have ended, not older than 6 days). Then scale Connect back up. The drill [`docs/benchmarks/k8s-restore-drill.md`](../../docs/benchmarks/k8s-restore-drill.md) does steps 3 to 5 (it scales Connect back up and audits once the lag is gone); the raise in step 5 and `verify_rollups.sh` are not part of the drill script.

## Monitoring hooks

- `monitoring.serviceMonitors.enabled`: ServiceMonitors for goflow2 and Connect, and PodMonitors for goflow2's UDP counters (9100, see below), ClickHouse (9363), Kafka brokers and the Kafka Exporter (consumer lag, M2).
- `monitoring.prometheusRules.enabled` (default `false`): one PrometheusRule per rule file in `prometheus/rules/`, plus `monitoring.prometheusRules.extraGroups`.
- `monitoring.prometheusRules.ops.enabled` (default `true`, used only with the rules enabled): the operations rules, `prometheus/rules/sanzu-ops-*.yaml` (lag in records and time, retention headroom, capacity and their [alerts](../../docs/operations-runbook.md)).
- `grafana.dashboards.operations.enabled` (default `true`): the [Sanzu operations](#operations-dashboard) dashboard's ConfigMap and its mount in the bundled Grafana.
- `monitoring.labels`: labels your Prometheus selects on, e.g. `release: kube-prometheus-stack`.

The rules in `prometheus/rules/*.yaml` are shared with Docker. The chart changes only your topic and group names (see [Names](#names)) and the retention constant of the operations rules: `sanzu:kafka_topic_retention_seconds` is `48 * 3600` in `sanzu-ops-retention.yaml`, and the chart puts `kafka.topics.flowsRaw.retentionHours` in its place (rendering fails if that line is no longer there). If you change the topic's retention outside the chart, the lag alerts compare against the wrong number. Every monitor sets the Prometheus `job` label to the Docker job name from `prometheus/prometheus.yaml`: `goflow2`, `goflow2-udp`, `connect`, `kafka` (Kafka Exporter: `kafka_consumergroup_lag`, `kafka_topic_partition_current_offset`), `clickhouse`, `keeper`, `kafka-broker` (Strimzi's broker JMX, with `kafka.metrics.enabled`, default `true`). The PodMonitor `<release>-clickhouse-ops` adds job `clickhouse-ops` on every ClickHouse pod, unless both `monitoring.prometheusRules.ops.enabled` and `grafana.dashboards.operations.enabled` are `false` (only those rules and that dashboard read it): the `system.parts` query of `prometheus/scrape.d/ops.yaml` (newest row, most parts in a partition, table bytes), over HTTPS 8443 as `sanzu_metrics`. There is no `kafka-disk` job on Kubernetes; the disk rules read the kubelet's volume statistics. The `clickhouse-tables` job (`sanzu_clickhouse_table_rows`) is a second endpoint on the ClickHouse PodMonitor. It sends the same SQL, read from `prometheus/prometheus.yaml`, over HTTPS 8443 as `sanzu_metrics`. The `clickhouse-exporters` job (`sanzu_exporter_*`, for the exporter alerts) is a third endpoint with the same access, kept to one pod (shard 0, replica 0) because its query reads the Distributed rollups. The `clickhouse-rollup-reconcile` job (`sanzu_rollup_mismatch_hours`, `sanzu_rollup_check_age_seconds`, for `SanzuRollupMismatch` and `SanzuRollupReconcileStale`) is a fourth endpoint on every ClickHouse pod, because each replica checks its own tables ([docs/rollups.md](../../docs/rollups.md#reconciliation-raw-against-the-rollups)). Grafana's Prometheus datasource (uid `prometheus`, for the Pipeline health and Sanzu operations dashboards) points at `grafana.prometheusUrl`.

### Installing kube-prometheus-stack for it

Proven on k3s v1.37 with chart `prometheus-community/kube-prometheus-stack` **96.2.1** (app version v0.95.2), release `kube-prometheus-stack` in namespace `monitoring`. Sanzu's own Grafana is used, so the stack's Grafana is off:

```yaml
# kps-values.yaml
grafana: {enabled: false}
alertmanager:
  alertmanagerSpec:
    resources: {requests: {cpu: 10m, memory: 64Mi}, limits: {memory: 128Mi}}
prometheus:
  prometheusSpec:
    retention: 2d              # the Sanzu retention alerts want 42 h of history for 48 h topic retention
    resources: {requests: {cpu: 200m, memory: 1Gi}, limits: {memory: 2Gi}}
    storageSpec:
      volumeClaimTemplate:
        spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 10Gi}}}
prometheusOperator:
  resources: {requests: {cpu: 20m, memory: 64Mi}, limits: {memory: 256Mi}}
```

```
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install kube-prometheus-stack prometheus-community/kube-prometheus-stack --version 96.2.1 \
  -n monitoring --create-namespace -f kps-values.yaml --wait
```

**Selector choice: labels, not `selectorNilUsesHelmValues=false`.** The stack's Prometheus selects only ServiceMonitors, PodMonitors and PrometheusRules labelled `release: kube-prometheus-stack` (in every namespace). Sanzu's values carry that label, so nothing else on the cluster is picked up by accident and nothing in the stack's values has to change:

```yaml
monitoring:
  labels: {release: kube-prometheus-stack}
  serviceMonitors: {enabled: true}
  prometheusRules: {enabled: true}
grafana:
  prometheusUrl: http://kube-prometheus-stack-prometheus.monitoring.svc:9090   # the stack's Service
```

After `helm upgrade` the operator regenerates the Prometheus configuration, and the first Sanzu targets appear after about a minute (the config Secret reaches the pod through the kubelet's sync, then the reloader reloads); targets read `unknown` until their first scrape, rules until their first evaluation. Expect `SanzuPrometheusHistoryTooShort` to fire on a new Prometheus for the first 42 h (it is the designed warning that the retention alerts cannot yet see far back); `SanzuExporterUnknownSamplingRate` fires for any exporter that sends no sampling rate (the nflow-generator test traffic does).

What was proven, with timestamps: [docs/benchmarks/k8s-monitoring.md](../../docs/benchmarks/k8s-monitoring.md).

### Operations dashboard

**Sanzu operations** answers whether Connect is keeping up and whether flows are being lost ([top row and lag estimate](../../README.md#operations-dashboard-and-alerts)). On Kubernetes it needs:

- the monitors (`monitoring.serviceMonitors.enabled`) and the operations rules (`monitoring.prometheusRules.enabled` and `.ops.enabled`, or your own copy of the rule files). Without the rules most of the top row is empty;
- a Prometheus at `grafana.prometheusUrl` that selects those objects and **keeps at least 42 h of history for the default 48 h topic retention** (time and size retention; in general the smallest lag-ladder step above three quarters of `kafka.topics.flowsRaw.retentionHours`, and up to 224 h keeping the topic retention is always enough). With less, `SanzuKafkaRetentionHeadroomCritical` cannot fire, because an unread record's age cannot be bounded further back than the history held. `SanzuPrometheusHistoryTooShort` fires while the history is shorter, and with `reason="unknown"` when Prometheus does not scrape its own metrics (`prometheus_tsdb_lowest_timestamp_seconds`), so let it scrape itself (kube-prometheus-stack does by default). The [runbook](../../docs/operations-runbook.md#sanzuprometheushistorytooshort) covers rules evaluated by Thanos Ruler or Mimir;
- from your cluster monitoring, not from this chart: kubelet volume statistics (`kubelet_volume_stats_*`) for the Kafka disk panels and `SanzuKafkaDiskFillingUp`; kube-state-metrics for *Connect autoscaler replicas* and the autoscaler branch of `SanzuConnectScaleCeiling` (which only matches an autoscaler whose name contains `sanzu` and ends in `-connect`); cAdvisor and kube-state-metrics for *CPU vs limit per pod*.

The Kubernetes-only panels and the disk rules' Kubernetes branch were run on a 3-node k3s cluster with kube-prometheus-stack ([results](../../docs/benchmarks/k8s-monitoring.md)); `make test-helm` checks only what the chart renders. Three of those panels are empty on a default install for reasons that are not faults: *Connect autoscaler replicas* (needs `connect.autoscaling.enabled`, there is no HorizontalPodAutoscaler otherwise), the CPU-limit series of *CPU vs limit per pod* (`connect.resources.limits.cpu` is unset by default, so the pod has no limit to compare with), and the two *predicted time until full* panels, which stay empty until Prometheus holds 1 h of history (and while the disk is not shrinking).

### UDP loss ahead of the collector (PRD M4)

With `goflow2.udpMetrics.enabled` (default `true`) each goflow2 pod runs a `udp-metrics` sidecar (node-exporter with only the `netstat` and `udp_queues` collectors, port 9100, image `images.nodeExporter`). The containers of a pod share one network namespace, and the kernel keeps `/proc/net/snmp` per namespace, so the counters cover only that pod's sockets. It needs no `hostNetwork`, `hostPath` or capability.

### Collector placement

`goflow2.kind` chooses how the collectors are placed:

| `goflow2.kind` | Pods | Use when |
|---|---|---|
| `Deployment` (default) | `goflow2.replicas` (3), spread softly over nodes, PodDisruptionBudget `maxUnavailable: 1` | Exporters send to a VIP; the LB sends traffic only to nodes with a goflow2 pod. |
| `DaemonSet` | one per node that `goflow2.nodeSelector` / `tolerations` select, rolling update one node at a time, no PDB, `goflow2.replicas` must be unset (the chart refuses it) | Every ingress node must accept NetFlow: label them (`kubectl label node <n> sanzu.io/ingress=true`) and set `goflow2.nodeSelector: {sanzu.io/ingress: "true"}`. |

Both kinds render the same container, producer flags and volumes (one shared template), so a change to the producer settings applies to both.

**Why the Service stays `externalTrafficPolicy: Local`.** With `Cluster` kube-proxy SNATs the packet to a node address, so goflow2 records the node, not the router, as `sampler_address`, and per-exporter sampling rates (`sampling_rate` joined by exporter) and the exporter dashboards are wrong. With `Local` the source address is kept, and a node with no local endpoint does not forward the packet. What the exporter then sees is not established here. On the k3s lab (ServiceLB) traffic sent to the IP of a node with no goflow2 pod was delivered, not refused: the ServiceLB (`svclb`, klipper-lb) pod DNATs it to the node's NodePort with SNAT, so ClickHouse recorded the exporter as the svclb pod's IP (`10.42.0.10`, `10.42.1.6`, `10.42.2.5`) instead of its own address (`192.168.1.219`). A UDP flow already open to a node whose goflow2 pod went away lost every packet until the pod was back, while a new flow to the same IP was delivered (a stale conntrack entry is suspected, not captured). Refusals (ICMP port unreachable, which makes nflow-generator exit) were seen only once per socket at pod changes ([k8s-chaos.md](../../docs/benchmarks/k8s-chaos.md), "Generators that vanished"; [k8s-collector-placement.md](../../docs/benchmarks/k8s-collector-placement.md), Result 2). `hostPort` is not offered (see below); the DaemonSet plus `Local` gives reach to every ingress node with the usual Service and VIP.

**What a k3s / bare-metal user should do.**

- **A VIP from MetalLB (L2 or BGP) with `externalTrafficPolicy: Local`** (set by the chart), with the collector as a DaemonSet (`goflow2.kind: DaemonSet`, `goflow2.nodeSelector`) on the nodes that can hold the VIP, and exporters aimed at the VIP. The VIP moves to another node with a local goflow2 pod when its node fails (MetalLB's documented behaviour, quoted below). **Not tested here**: the lab runs k3s ServiceLB, not MetalLB.
- **k3s ServiceLB (svclb) is not suitable for exporters**, as measured on the lab ([k8s-collector-placement.md](../../docs/benchmarks/k8s-collector-placement.md), "Conditions" and Result 2): a node IP with no ready goflow2 pod is delivered through the svclb pod with the svclb pod's IP as `sampler_address`. This is now detected: `SanzuExporterClusterAddress` (critical) fires when flows are stored with an exporter address inside `monitoring.clusterCIDRs` (k3s: `["10.42.0.0/16", "10.43.0.0/16"]`), and `SanzuUnknownExporter` (warning) for any address missing from `exporters.csv`. On the lab it went pending at the first scrape (01:15:49) and firing about four minutes after the traffic started (same page, "Part D proof").

**MetalLB beside k3s ServiceLB (recipe, not tested here: no MetalLB was installed on the lab and no free LAN range was available).** Each step cites the page it comes from.
1. Install MetalLB with a load-balancer class so it only takes Services that carry it: "the `--lb-class=<CLASS_NAME>` parameter must be provided to both the speaker and the controller", and "the helm charts support it via the `loadBalancerClass` parameter" ([MetalLB, Installation, "Setting the LoadBalancer Class"](https://metallb.io/installation/#setting-the-loadbalancer-class)). The same page says the speaker "requires elevated permission", so MetalLB belongs in its own namespace labelled `pod-security.kubernetes.io/enforce: privileged` (`metallb-system`), never in the `restricted` Sanzu namespace.
2. Give it an address range and announce it ([MetalLB, Configuration, "Layer 2 configuration"](https://metallb.io/configuration/#layer-2-configuration)); use a free range of your LAN, outside DHCP:
   ```yaml
   apiVersion: metallb.io/v1beta1
   kind: IPAddressPool
   metadata: {name: sanzu, namespace: metallb-system}
   spec: {addresses: ["192.168.1.240-192.168.1.241"]}
   ---
   apiVersion: metallb.io/v1beta1
   kind: L2Advertisement
   metadata: {name: sanzu, namespace: metallb-system}
   spec: {ipAddressPools: [sanzu]}
   ```
3. Set the class and pin the VIP on the goflow2 Service (the chart keeps `externalTrafficPolicy: Local`; with it "kube-proxy on the node that received the traffic sends it only to the service's pod(s) that are on the same node", [MetalLB, Usage, "Traffic policies"](https://metallb.io/usage/#layer2)). MetalLB documents the annotation `metallb.io/loadBalancerIPs` ([Usage, "Requesting specific IPs"](https://metallb.io/usage/#requesting-specific-ips)); the chart's `ha` test case still uses the older `metallb.universe.tf/loadBalancerIPs`, which those pages do not mention, so use the documented one:
   ```yaml
   goflow2:
     kind: DaemonSet
     nodeSelector: {sanzu.io/ingress: "true"}   # the nodes that may hold the VIP
     service:
       type: LoadBalancer
       loadBalancerClass: metallb               # the value given to --lb-class
       annotations: {metallb.io/loadBalancerIPs: 192.168.1.240}
   ```
4. **ServiceLB and the class (measured on one k3s version).** The k3s documentation says only that the ServiceLB controller "watches Kubernetes Services with the `spec.type` field set to `LoadBalancer`" ([K3s, Networking Services](https://docs.k3s.io/networking/networking-services#how-servicelb-works)) and does not mention `loadBalancerClass`; `servicelb.go` on k3s `master` has only a `spec.type` check (a fetch-tool read, other wiring files not read). **Measured on k3s v1.37.3+k3s1 (lead probe, 2026-12-12 ~01:33 UTC):** in a scratch namespace, two `LoadBalancer` Services with `externalTrafficPolicy: Local`, no endpoints, UDP ports 39991/39992, one with `loadBalancerClass: metallb.io/metallb` and one without. After 20 s ServiceLB had created the DaemonSet `svclb-probe-plain-*` (3/3 pods) for the plain Service and **nothing** for the classed one, which got no ingress address; the namespace was then deleted. So on that version ServiceLB ignores a Service that has a `loadBalancerClass`, and MetalLB started with `--lb-class` can run beside it without changing the node configuration. On other k3s versions check the same way: `kubectl -n kube-system get ds -l svccontroller.k3s.cattle.io/svcname=<service>` must list nothing for the classed Service. MetalLB itself was not installed in that probe. The alternative is to switch ServiceLB off: "To disable ServiceLB, configure all servers in the cluster with the `--disable=servicelb` flag. This is necessary if you wish to run a different LB, such as MetalLB" (same page, "Disabling ServiceLB"); that is a k3s server configuration change.
5. Exporters send to the VIP; check `SanzuExporterClusterAddress` stays quiet. Behaviour on node failure follows MetalLB's L2 mode ("one node in your cluster will attract traffic for the service IP", Usage page above); the failover time is not documented there and was not measured.

**`hostPort` / `hostNetwork`: not offered.** Pod Security `baseline` and `restricted` both forbid them (Kubernetes "Pod Security Standards"; documentation, not tested here), and the chart puts every component into one namespace labelled `pod-security.kubernetes.io/enforce=restricted`. On the lab a DaemonSet with `hostPort` 2055/6343 (helm revision 18, 2026-12-12 01:23) created **no pods**: `FailedCreate ... violates PodSecurity "restricted:latest": hostPort (container "goflow2" uses hostPorts 2055, 6343)`, and the collector was down for about one minute until the Deployment was restored. Offering it would mean relaxing the namespace of the whole stack to `privileged`, so the chart does not. An operator who wants node-address exporters must run goflow2 outside the chart, in a namespace they relax on purpose. `tests/helm/assert_collector_placement.py` checks that no collector pod renders a `hostPort` or `hostNetwork`.

**Exporter addressing.** Send NetFlow / IPFIX / sFlow to a VIP, never to a fixed node IP: use MetalLB (L2 or BGP) or another load balancer that announces or routes only to nodes with a local endpoint. MetalLB's documented behaviour (its "Layer 2 mode" concept page and the `externalTrafficPolicy: Local` notes of its usage page; **not tested here**, the lab uses k3s ServiceLB, not MetalLB): in L2 mode one node answers ARP/NDP for a VIP, and with `Local` only a node that has a ready local endpoint is eligible; when that node fails, another eligible node takes over the VIP and sends gratuitous ARP, so exporters follow after some seconds (the MetalLB docs give no figure; measure it on your network). Packets sent meanwhile are lost: UDP is not retried. One node per VIP means all exporters of that VIP reach the same node; BGP mode (ECMP) or several VIPs spread the load. Template-based exporters (NetFlow v9 / IPFIX) need until their next template refresh (set it to 60 s or less) to be decodable on the new node. **k3s ServiceLB is not suitable for exporters** (measured on the lab, MetalLB not tested): a node IP without a goflow2 pod is delivered through the svclb pod with the svclb pod's IP as `sampler_address`, and a long-lived UDP flow to a node whose pod went away is dropped until the pod is back. Use MetalLB (or another VIP) for exporters; ServiceLB is fine for the demo generators. Measurements: [k8s-collector-placement.md](../../docs/benchmarks/k8s-collector-placement.md).

### goflow2's decode queue bound

`goflow2.queueSize` (default `1500`) bounds goflow2's in-memory queue of packets it has read but not yet decoded (one queue per `-listen` URL, shared by its sockets): goflow2's default of 1,000,000 packets x ~9 kB would OOM-kill a flooded collector pod. With the bound, the excess is dropped and counted in `goflow2_flow_dropped_packets_total` (alert `SanzuCollectorReceiveDrops`). The flag lands on both listeners of the shipped `-listen`; a custom `-listen` in `goflow2.extraArgs` replaces it, so repeat `queue_size` there. Sizing and measurements (worst case 2 x N x ~9.3 kB live; measured peak 137 MB with N = 1500
under the hardest flood = 51 % of the Docker stack's 256M limit, 26 % of the 512Mi here; no
drops at 49,000 valid flows/s): [goflow2/README.md, Queue bound](../../goflow2/README.md#queue-bound).

- `node_netstat_Udp_RcvbufErrors` (`Udp6_` for IPv6 exporters): datagrams dropped because a goflow2 socket's receive buffer was full. These flows are lost and goflow2 never sees them.
- Recording rules `sanzu:collector_udp_rcvbuf_drops:rate1m` and `sanzu:collector_udp_loss:ratio_rate5m` (drops / (read + drops)), alert `SanzuCollectorUdpLoss` (ratio > 0.1% for 5 minutes), and a panel on the Pipeline health dashboard.
- Not counted: loss on the network, on the node's interfaces and backlog, or in the load balancer path before the packet reaches the pod. Counters restart at 0 with a new pod.

When it fires:

1. Check goflow2's CPU. A pod that is throttled or starved reads its sockets too slowly: raise `goflow2.resources.requests.cpu`, or add `goflow2.replicas` (each exporter stays on one pod, so this helps only when many exporters share the load).
2. Raise the socket buffer **on the nodes** that run goflow2: `net.core.rmem_default` (goflow2 v2.2.7 does not set its own socket buffer, so `rmem_max` alone changes nothing), e.g. `net.core.rmem_default=8388608` and `net.core.rmem_max=8388608` through your node configuration (`/etc/sysctl.d`, Talos `machine.sysctls`, a node tuning operator). It is a node-wide setting that a pod `securityContext.sysctls` cannot change. Restart the Deployment afterwards: the size is applied when a socket is opened.
3. With many exporters, open more sockets (each has its own buffer): `goflow2.extraArgs: ["-listen=netflow://:2055?queue_size=1500&count=8,sflow://:6343?queue_size=1500&count=4"]` (the last `-listen` wins, so a custom one must repeat `queue_size`; the sockets share the listener's single queue, so `count` does not change the memory bound). One exporter always lands on one socket.

## Tests

```sh
make test-helm   # no cluster, ~10 s: helm lint --strict, render every tests/helm/values/*.yaml case,
                 # kubeconform -strict (k8s 1.35 + Strimzi/Altinity/prometheus-operator/cert-manager CRDs),
                 # tests/helm/assert_*.py contract checks; part of the default suite
SANZU_KIND_FROM=v0.1.1 tests/helm_kind.sh   # slow: the upgrade from 0.1.1 by the README's commands
SANZU_KIND_COLD=1 tests/helm_kind.sh        # slow: fresh install with coldStorage.enabled
make helm-kind   # slow, needs Docker: kind cluster, operators, chart, generator, single-pod kills,
                 # acked-data and backup checks, cluster deleted afterwards; not in the default suite
```

### What `make helm-kind` proves, and what it doesn't

It uses one kind node (Kubernetes 1.35.8) with the pinned operators and `tests/helm/kind-values.yaml` (small resources, goflow2 Service as ClusterIP because kind has no LoadBalancer). A test producer writes marker flow records to `flows-raw` with acks=all and counts the acks. Meanwhile the test kills one pod at a time and waits for full recovery after each: goflow2, Connect, a Kafka broker, a ClickHouse replica (the one serving inserts) and a Keeper node, each once gracefully (pod delete) and once by a hard crash (SIGKILL of the container from the node runtime, no SIGTERM; goflow2 graceful only). Markers go round-robin over all 24 flows-raw partitions, so every broker and Connect pod is on the path. Then it checks: ClickHouse marker rows >= acked records, the DLQ is empty, generator rows keep arriving after the last kill, Grafana's datasource and a query work over TLS, the read-only user cannot write, and a triggered backup holds both rollup tables. Run with hard kills (2026-12-05): 15,364 acked markers over 24/24 partitions, all 15,364 in ClickHouse (0 missing; 0.67% duplicates from the SIGKILLed consumers, as at-least-once allows), about 10.5 min wall time. The summary prints, per kill, the acked id window and how many of those ids are stored.

Still to check on a real multi-node cluster:
- the UDP LoadBalancer path: MetalLB or Cilium BGP, `externalTrafficPolicy: Local`, source IP preserved as `sampler_address`, one exporter sticking to one pod;
- pod spreading over nodes, and PDBs during node drains;
- durability on real storage classes, including a whole-node loss (kind only kills pods);
- throughput and sizing on Kubernetes (milestone 4 / 7; Docker numbers in [Sizing and scaling](#sizing-and-scaling));
- cert-manager issuance (only rendered and schema-checked here), and SSO against the real IdP.
- `connect.dataVolume` (a volume mounted at `/connect/data` inside the read-only `/connect` ConfigMap mount). It is rendered and asserted, but the kind run uses the sample data (`connect.sampleData: true`).

Tools (helm, kubeconform, kubectl, kind) are pinned and downloaded with sha256 checks into `$SANZU_TOOLS_DIR` (default `~/.cache/sanzu/tools`) by `tests/helm/tools.sh`. Nothing is installed system-wide.
