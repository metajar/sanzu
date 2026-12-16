# Upgrading from 0.1.1 to 0.2.0

For an operator of a running 0.1.1 install. Follow [Helm](#helm) or [Docker](#docker), in order. The reasons behind the
steps are in [CHANGELOG.md](../CHANGELOG.md), section 0.2.0.

The steps are written so that they can be run again: a cluster that already runs an unreleased build between 0.1.1 and
0.2.0 may have some of the pieces (the Secret key, the storage policy, some migrations). Follow every step anyway.

**What was tested.** On 2026-12-12 the Helm steps of this guide were followed end to end on a 3-node k3s lab (k3s
v1.37.3, ClickHouse 2 shards x 2 replicas, Helm 4), from a chart 0.1.1 release (Helm revision 28, with interim Sanzu
images) to 0.2.0 with the release candidate images `rc-704beae`. That run produced 6 corrections to the guide. An
earlier form of the Helm commands (steps 5 to 8) also took 0.1.1 to an unreleased build on kind (single node, 1 shard x
2 replicas, [results](benchmarks/results/20261210T012013Z-T13-helm-kind.txt)). The system log rename was measured on
Docker. Untested: this corrected guide in one full run (the corrections came after the k3s run: step 6's
`set-last-applied` was checked piece by piece, the new waits and checks of steps 8 and 9 by `bash -n` and the rendered
resource names), the Docker steps as a whole, Helm 3, a ClickHouse storage driver that ignores `fsGroup`, GitOps tools. This guide does not cover moving to MetalLB (layer 2 was tested
separately; an existing release needs its goflow2 Service deleted first,
[Collector placement](../deploy/helm/README.md#collector-placement)).

## Before you start

- [ ] **First, also when you come from 0.1.1: finish (or stop and complete) any [DLQ replay](dlq-replay.md)** and delete its Job or
      container, before Connect goes to 0 and before any version changes. Start the next one only after the upgrade. A replay row whose
      INSERT had an unknown outcome gets a new token after the upgrade and can be stored twice, and no check shows it.
- [ ] **You changed how long raw flows are kept?** Migration `0213` sets it to 15 days, whatever it was. Right after the upgrade, set your own value again,
      or ClickHouse deletes what is older (never less than 4.5 days; `<days>` is yours). Run both statements, in this order:

      ```sql
      ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}' MODIFY SETTING materialize_ttl_recalculate_only = 1;
      ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'
          MODIFY TTL time_received + INTERVAL 3 DAY TO VOLUME 'cold', time_received + INTERVAL <days> DAY DELETE;
      ```

      The second one also gives the rows that are already stored your value; without the first it would rewrite them all
      ([details](benchmarks/tiered-retention.md#changing-hot-days-or-raw-retention)).
- [ ] You have read these **one-way changes**:
  - After migration `0213`, never `helm rollback` to a chart revision without tiered raw storage (and do not go back to the
    0.1.1 Docker files): ClickHouse cannot load `sanzu.flows_local` without the `sanzu_tiered` storage policy.
  - Migration `0214`: 5-minute distinct-address sketches are kept 30 days instead of 90. ClickHouse deletes the older
    ones in the background after the migration. They cannot be rebuilt.
- [ ] A window in which Connect can be stopped. Kafka keeps the flows meanwhile (`flows-raw` retention, 48 h by default);
      that is also the deadline for fixing a failed upgrade. Rows appear in ClickHouse late, not never.
- [ ] Kafka retention of `flows-raw` (`kafka.topics.flowsRaw.retentionHours`, default 48) is at most 281 hours. The chart refuses more in
      exactly-once mode, because Connect sends rows older than 312 hours to the dead-letter topic.
- [ ] **More than one ClickHouse shard (Helm)?** Check that every server has the same tables; both numbers must be the same on every line:

      ```sql
      SELECT hostName(), count(), sum(cityHash64(name, engine)) FROM clusterAllReplicas('sanzu', system.tables)
      WHERE database = 'sanzu' GROUP BY 1 SETTINGS skip_unavailable_shards = 0
      ```

      If a server lacks tables, create them first from a server that has them; the upgrade stops otherwise. The lists in
      `sanzu.schema_migrations` may differ between shards: 0.1.1 recorded each migration on one shard only. That needs no
      repair, the 0.2.0 migration Job completes them. Do not change `clickhouse.shardsCount` in the same step as the upgrade.
- [ ] Free disk on every ClickHouse node: the old system log tables are kept until you drop them (the last step).
- [ ] No Pipeline or ClickHouse alert that you do not understand is firing now.
- [ ] If you changed the pipeline or added your own Bloblang processor: in 0.2.0 it goes into `flow_bloblang` in
      `connect/processors/flow.yaml` and needs the [Bloblang form](#the-native-pipeline-and-the-fallback).
- [ ] If your own dashboards or alerts use the `label` / `path` labels of `sanzu_enrich_*`, or match the text of
      `sanzu_error` for stage `decode`: both changed. Aggregate by `processor`, and match on the stage.
- [ ] If you keep your own copy of the ClickHouse users file or override the `sanzu_metrics` grants: add
      `SELECT` on `flow_count` of `sanzu.flows_1m` and `sanzu.flows_1m_local`, or the `clickhouse-exporters` scrape fails.

## Helm

The commands are for bash, release `sanzu` in namespace `sanzu`, with no `fullnameOverride`, `kafka.name`, `clickhouse.name` or
`clickhouse.cluster` of your own. Change `NS` and `REL` if yours differ. Keep one shell open for all steps; if you lose
it, run step 1 again.

### 1. Get the 0.2.0 chart and set the variables

```sh
git fetch --tags origin
git checkout v0.2.0          # before the tag exists: the release candidate commit you were given

NS=sanzu
REL=sanzu
S=$REL-clickhouse-users      # or your clickhouse.auth.existingSecret
chi_pods() { kubectl -n $NS get pods -l clickhouse.altinity.com/chi=$REL -o jsonpath='{.items[*].metadata.name}'; }
chq() {                      # chq POD QUERY (port 9000: the image's client config would try TLS on 9440 first)
  kubectl -n $NS exec "$1" -c clickhouse -- clickhouse-client --port 9000 --user sanzu_admin \
    --password "$(kubectl -n $NS get secret $S -o jsonpath='{.data.admin-password}' | base64 -d)" -q "$2"
}
```

### 2. Have the two Sanzu images

0.2.0 needs the Sanzu builds of Connect (`images.connect`; 0.1.1 ran the stock image, which this chart refuses) and of
goflow2 (`images.goflow2`; the chart passes producer flags that the stock `netsampler/goflow2` image does not have, and
refuses it). Use published images if you were given them. Otherwise build and push your own:

```sh
make connect-image goflow2-image
R=registry.example.com        # your registry
for i in sanzu-connect sanzu-goflow2; do docker tag $i:0.2.0 $R/$i:0.2.0 && docker push $R/$i:0.2.0; done
```

### 3. Prepare your values file

Use the values file you installed with. If you have none, take it from the release:

```sh
[ -f values.yaml ] || helm get values $REL -n $NS -o yaml > values.yaml
cp -n values.yaml values-before-0.2.0.yaml
```

Edit `values.yaml`:

- Set `images.connect` and `images.goflow2` to the images of step 2 (add `imagePullSecrets` for a private registry).
- Delete `connect.pipeline.inputBatchCount` and `inputBatchPeriod` if present: they fail the render.
- If it sets `connect.resources.limits.memory` (the 0.1.1 default was `3Gi`): exactly-once, the new default, runs in
  `1Gi`. A value you set is kept.
- With the Prometheus monitors on, set `monitoring.clusterCIDRs` to the cluster's pod and service ranges, for example
  `["10.42.0.0/16", "10.43.0.0/16"]` on a default k3s. Empty, the alert `SanzuExporterClusterAddress` cannot fire.
- Decide `clickhouse.coldStorage.enabled` now (default `false`: a directory of the data volume). Changing it after parts
  reach the cold disk hides them ([Tiered raw storage](../deploy/helm/README.md#tiered-raw-storage)).
- If `connect.dataVolume` names a PVC or ConfigMap, make sure it exists. Do not use `connect.sampleData` for real traffic.
- If you have Connect changes to hold back, set them here: `connect.delivery`, `connect.pipeline.mode`
  ([below](#the-native-pipeline-and-the-fallback)). Every other new value has a default
  ([list](../CHANGELOG.md#020---2026-12-12)).

Do **not** swap in [`production-values.yaml`](../deploy/helm/examples/production-values.yaml) as part of an upgrade: it is a
starting point for a new install, and its shard count and volume sizes differ from the defaults (changing them on a
running release is untested). If you already use it, or copy settings from it, replace every placeholder:
`images.connect` and `images.goflow2` (`REPLACE_ME`), `connect.dataVolume.persistentVolumeClaim.claimName`,
`grafana.ingress.className` (`REPLACE`), `grafana.ingress.host` and its TLS Secret, `backup.s3Endpoint` and
`credentialsSecret`, `grafana.prometheusUrl`, `monitoring.labels` and `monitoring.clusterCIDRs`.

### 4. Check that the chart renders

```sh
helm template $REL deploy/helm/sanzu -n $NS -f values.yaml | grep -E '^ +(- )?image:' | sort -u
```

An error here means a value to fix; nothing has changed yet. Check that the Connect and goflow2 images listed are yours.
Helm 4 also prints `level=INFO msg="found symbolic link in path"` lines for the chart's `files/` links; they are expected.
Never upgrade with `--reuse-values`: it leaves out the new defaults and the render fails.

### 5. Add the Secret key `forensics-password`

The new ClickHouse user `grafana_forensics` needs it, and 0.1.1 did not create it. This adds it only if it is missing.
With `clickhouse.auth.existingSecret`, add the key to whatever manages your Secret instead, if that would overwrite it.

```sh
[ -n "$(kubectl -n $NS get secret $S -o jsonpath='{.data.forensics-password}')" ] ||
  kubectl -n $NS patch secret $S --type merge -p "{\"stringData\":{\"forensics-password\":\"$(openssl rand -hex 16)\"}}"
```

### 6. Apply the new ClickHouseInstallation, before `helm upgrade`

The migrations run in a `pre-upgrade` hook against the ClickHouse that is deployed at that moment, and `0213` needs the
storage policy `sanzu_tiered` there. This also brings the system log TTLs, the server log at `information` and the new
users. The operator restarts the replicas.

The first two commands tell `kubectl apply` what Helm applied last (the release's current ClickHouseInstallation), so
that it also removes what 0.2.0 drops, such as 0.1.1's `config.d/sanzu-query-log.xml`. Without them `kubectl apply`
only adds, `helm upgrade` (step 8) removes the leftovers, and the operator restarts every replica a second time, during
step 9.

```sh
helm get manifest $REL -n $NS | awk '/^# Source: [^\/]*\/templates\/clickhouse\/chi.yaml$/ {p = 1; next} /^---/ {p = 0} p' > chi-before.yaml
kubectl -n $NS apply set-last-applied --create-annotation -f chi-before.yaml
helm template $REL deploy/helm/sanzu -n $NS -f values.yaml --show-only templates/clickhouse/chi.yaml \
  | kubectl apply -n $NS -f -
```

Then wait until every replica (shards x replicas) has the policy, the operator is done and the pods are Ready:

```sh
sleep 30      # let the operator start: on a cluster that already has the policy the loop below passes at once
FIRST=chi-$REL-sanzu-0-0-0
until R=$(chq $FIRST "SELECT count() FROM system.clusters WHERE cluster = 'sanzu'") &&
      [ "$(chq $FIRST "SELECT count() FROM clusterAllReplicas('sanzu', system.storage_policies) WHERE policy_name = 'sanzu_tiered' AND volume_name = 'cold'")" = "$R" ]; do
  sleep 10
done
kubectl -n $NS wait chi/$REL --for=jsonpath='{.status.status}'=Completed --timeout=15m
kubectl -n $NS wait pod -l clickhouse.altinity.com/chi=$REL --for=condition=Ready --timeout=15m
for p in $(chi_pods); do echo "$p uptime $(chq $p 'SELECT uptime()') s"; done
```

Every uptime should be shorter than the time since the `kubectl apply`. Errors from the loop while a replica restarts
are expected.

### 7. Stop Connect

Required: migration `0303` must not run under a writing Connect, and old and new Connect pods writing the same partitions
can store rows twice. There is no rolling switch to exactly-once.

```sh
N=$(kubectl -n $NS get deployment $REL-connect -o jsonpath='{.spec.replicas}')
[ "$N" -gt 0 ] || N=3     # already 0 from an earlier run: use your connect.replicas
echo "Connect replicas to restore: $N"
kubectl -n $NS scale deployment/$REL-connect --replicas=0
kubectl -n $NS wait --for=delete pod -l app.kubernetes.io/instance=$REL,app.kubernetes.io/component=connect --timeout=180s
```

With `connect.autoscaling.enabled`, restore `connect.autoscaling.minReplicas` in step 8 (the autoscaler does not scale
up from 0). Alerts about Connect and consumer lag are expected until it is back.

### 8. Upgrade; Connect starts again

```sh
helm upgrade $REL deploy/helm/sanzu -n $NS -f values.yaml --timeout 20m
kubectl -n $NS scale deployment/$REL-connect --replicas="$N"   # or the new connect.replicas, if you changed it
kubectl -n $NS rollout status deployment/$REL-connect --timeout=10m
sleep 30      # let the operators start on the label changes below
kubectl -n $NS wait kafka/$REL-kafka --for=condition=Ready --timeout=15m
kubectl -n $NS wait chk/$REL-keeper --for=jsonpath='{.status.status}'=Completed --timeout=15m
kubectl -n $NS wait chi/$REL --for=jsonpath='{.status.status}'=Completed --timeout=15m
kubectl -n $NS wait pod -l clickhouse.altinity.com/chi=$REL --for=condition=Ready --timeout=15m
```

`helm upgrade` runs the migrations first and then starts Connect itself, with `connect.replicas` from your values. The `scale`
command matters when that number is not the one you want, or with autoscaling, where Connect stays at 0 until you scale it.

`helm upgrade` changes the chart version labels of every component, so Strimzi rolls the Kafka brokers and the Altinity
operator the Keeper replicas, one at a time (the quorums hold; the collector's producer and Connect retry), and goflow2,
Connect and Grafana get new pods. The ClickHouse replicas are not restarted again if step 6 completed. Exporters keep
sending to the goflow2 Service; UDP sent while no goflow2 pod is ready is lost, and the sender may get ICMP port
unreachable ("connection refused"). Routers keep sending; some test generators (for example nflow-generator) exit on the
first refusal and must be started again.

If `helm upgrade` fails, leave Connect stopped, read the migration Job
(`kubectl -n $NS logs job/$REL-clickhouse-migrate --all-containers`), fix the cause and run the same command again.
Migrations already applied stay applied. A Job that says a replica has no storage policy `sanzu_tiered` means step 6 did
not finish.

**With a lot of raw data the first run can fail with `TIMEOUT_EXCEEDED`**, or the Job reaches its 20 minutes
(`DeadlineExceeded`, and its log can be gone): ClickHouse is still building the new index and projection on the stored
rows, and a later migration waits only 180 s for that. Nothing is lost. Leave Connect stopped, wait for the end with the
commands below, then run the same `helm upgrade` again. Kafka keeps the flows meanwhile, for its retention time.

```sh
for p in $(chi_pods); do
  until n=$(chq $p "SELECT count() FROM system.mutations WHERE database = 'sanzu' AND NOT is_done") && [ "$n" = 0 ]; do
    echo "$p: ${n:-no answer}, still working"; sleep 30
  done
done
```

If the number does not go down for a long time, `latest_fail_reason` in `system.mutations` says why.

The upgrade also replaces the collector: goflow2 is now the Sanzu build, with `goflow2.producer.closeTimeout` `60s` and
`goflow2.terminationGracePeriodSeconds` `90` (the pod's `terminationGracePeriodSeconds`; the chart refuses a
closeTimeout that is not below it). A goflow2 pod can therefore take longer to stop than before.

### 9. Drop the old system log tables

ClickHouse does not alter a system log table whose definition changed: it renames it to `<name>_0` (`_1`, ... if that
exists) and starts a new one with the TTL. The renamed tables keep their rows, with no TTL, until you drop them. List
them on every replica (no output: nothing to do):

```sh
for p in $(chi_pods); do
  echo "== $p"
  until chq $p "SELECT 1" >/dev/null; do echo "   $p not answering yet, waiting"; sleep 10; done
  chq $p "SYSTEM FLUSH LOGS" &&     # a table is renamed at its next flush
  chq $p "SELECT name, formatReadableSize(total_bytes) FROM system.tables WHERE database = 'system' AND match(name, '_log_[0-9]+$') ORDER BY name" ||
    echo "!! $p did not answer: wait until it is Ready, then run this again"
done
```

Drop them once you no longer need their history. **This deletes that history and cannot be undone.** It touches only
tables named `system.<something>_log_<number>`:

```sh
for p in $(chi_pods); do
  until chq $p "SELECT 1" >/dev/null; do echo "   $p not answering yet, waiting"; sleep 10; done
  for t in $(chq $p "SELECT name FROM system.tables WHERE database = 'system' AND match(name, '_log_[0-9]+$')"); do
    chq $p "DROP TABLE system.\`$t\` SYNC" && echo "$p: dropped system.$t"
  done
done
```

Each loop waits for a replica that is restarting. Then run the listing above again: it must print only the `==` lines;
if it shows a table or a `!!` line, run both blocks again.

For about 12 minutes after the ClickHouse restart, the sink may count rollup heals it could not check
(`SanzuSinkUnverified`, `no_log`) because `part_log` was renamed too. Nothing is lost or blocked.

Then [verify](#verify-after-helm).

## Docker

Run from the repo checkout that runs the stack. **Never run `make down`**: it deletes the volumes and all data.

### 1. Prepare

```sh
[ -f .env ] || touch .env     # the compose commands below name it; an empty one changes nothing
dc() { docker compose --env-file .env -f deploy/docker/compose.yaml "$@"; }
dc ps
```

`make up` in step 3 builds `sanzu-connect` and `sanzu-goflow2` and downloads the JMX exporter jar: the host needs network
access. If you have local changes under `deploy/`, `clickhouse/` or `connect/`, carry them over (see
[Before you start](#before-you-start)).

### 2. Stop Connect, then get 0.2.0

Required: migration `0303` must not run under a writing Connect.

```sh
dc stop connect
git fetch --tags origin
git checkout v0.2.0          # before the tag exists: the release candidate commit you were given
```

### 3. Start the new stack

```sh
make up
```

This gives every replica the storage policy `sanzu_tiered` and the cold volume, runs the migrations, and starts Connect
only once they have completed. It also replaces goflow2 with the Sanzu build (`-transport.kafka.closetimeout=60s`,
`stop_grace_period: 90s`), so UDP sent while it restarts is lost. If it fails, `dc logs clickhouse-migrate` says why;
fix that and run `make up` again.

`TIMEOUT_EXCEEDED` there means that ClickHouse is still building the new index and projection on the stored rows
([Helm step 8](#8-upgrade-connect-starts-again)). Nothing is lost. Leave Connect stopped, wait, then run `make up` again:

```sh
for h in clickhouse-01 clickhouse-02; do
  until n=$(dc exec -T $h clickhouse-client -q "SELECT count() FROM system.mutations WHERE database = 'sanzu' AND NOT is_done") && [ "$n" = 0 ]; do
    echo "$h: ${n:-no answer}, still working"; sleep 30
  done
done
```

### 4. Restart ClickHouse, then Connect

`make up` does **not** restart running ClickHouse containers, and they can keep the old `config.d/sanzu.xml`. Without
this restart the system logs keep no TTL and `text_log` keeps logging at debug/trace, with nothing to say so.

```sh
docker compose --env-file .env -f deploy/docker/compose.yaml restart clickhouse-01 clickhouse-02
until dc exec -T clickhouse-01 clickhouse-client -q 'SELECT 1' && dc exec -T clickhouse-02 clickhouse-client -q 'SELECT 1'; do sleep 3; done
docker compose --env-file .env -f deploy/docker/compose.yaml restart connect
```

### 5. Drop the old system log tables

See [Helm step 9](#9-drop-the-old-system-log-tables) for what these are. List them (no table names: nothing to do):

```sh
for h in clickhouse-01 clickhouse-02; do
  echo "== $h"
  dc exec -T $h clickhouse-client -q "SYSTEM FLUSH LOGS"      # a table is renamed at its next flush
  dc exec -T $h clickhouse-client -q "SELECT name, formatReadableSize(total_bytes) FROM system.tables WHERE database = 'system' AND match(name, '_log_[0-9]+$') ORDER BY name"
done
```

Drop them once you no longer need their history. **This deletes that history and cannot be undone.**

```sh
for h in clickhouse-01 clickhouse-02; do
  for t in $(dc exec -T $h clickhouse-client -q "SELECT name FROM system.tables WHERE database = 'system' AND match(name, '_log_[0-9]+$')"); do
    dc exec -T $h clickhouse-client -q "DROP TABLE system.\`$t\` SYNC" && echo "$h: dropped system.$t"
  done
done
```

Then [verify](#verify-after-docker).

## Verify after

Run the queries on **every** replica. Expected:

| Check | Query | Expected |
|---|---|---|
| Migrations | `SELECT uniqExact(version) FROM sanzu.schema_migrations WHERE version NOT LIKE 'started:%'` | the number printed by `ls clickhouse/migrations/*.sql \| wc -l`, on every replica of every shard (a `started:` row marks the beginning of a migration, not its end) |
| Tiered storage | `SELECT storage_policy FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local'` | `sanzu_tiered` |
| Mutations | `SELECT table, command FROM system.mutations WHERE database = 'sanzu' AND NOT is_done` | no rows, after `0212` has built its index on old parts |
| System log TTL | `SYSTEM FLUSH LOGS`, then `SELECT name FROM system.tables WHERE database = 'system' AND endsWith(name, '_log') AND engine LIKE '%MergeTree' AND position(engine_full, ' TTL ') = 0` | no rows |
| Server log level | `SELECT count() FROM system.text_log WHERE level IN ('Debug', 'Trace', 'Test') AND event_time > now() - INTERVAL 5 MINUTE` | `0` |
| Data flowing | `SELECT count(), max(time_received) FROM sanzu.flows WHERE time_received > now() - INTERVAL 5 MINUTE` | rows, with a recent time, if exporters are sending |

A system log TTL or level check that fails means that replica has not restarted with the new configuration (on
Kubernetes, delete one such pod at a time and wait for it to be Ready).

### Verify after (Helm)

```sh
kubectl -n $NS get pods                      # all Running and Ready (the migration Job: Completed)
for p in $(chi_pods); do
  echo "== $p"
  chq $p "SELECT uniqExact(version) FROM sanzu.schema_migrations WHERE version NOT LIKE 'started:%'"
  chq $p "SELECT storage_policy FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local'"
  chq $p "SELECT table, command FROM system.mutations WHERE database = 'sanzu' AND NOT is_done"
  chq $p "SYSTEM FLUSH LOGS"
  chq $p "SELECT name FROM system.tables WHERE database = 'system' AND endsWith(name, '_log') AND engine LIKE '%MergeTree' AND position(engine_full, ' TTL ') = 0"
  chq $p "SELECT count() FROM system.text_log WHERE level IN ('Debug', 'Trace', 'Test') AND event_time > now() - INTERVAL 5 MINUTE"
  chq $p "SELECT count(), max(time_received) FROM sanzu.flows WHERE time_received > now() - INTERVAL 5 MINUTE"
done
kubectl -n $NS get deployment $REL-connect -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="CONNECT_PIPELINE")].value}{"\n"}'   # native
```

Counters, one port-forward at a time (goflow2 with `goflow2.kind: DaemonSet`: use `daemonset/$REL-goflow2`; each
port-forward reaches one pod):

```sh
kubectl -n $NS port-forward deployment/$REL-connect 4195 >/dev/null & PF=$!; sleep 3
curl -s localhost:4195/metrics | grep -E '^(sanzu_flow_fallback_total|output_sent\{.*label="dlq")'
kill $PF
kubectl -n $NS port-forward deployment/$REL-goflow2 8080 >/dev/null & PF=$!; sleep 3
curl -s localhost:8080/metrics | grep -E '^goflow2_kafka_dropped_flows_total|^goflow2_flow_dropped_packets_total'
kill $PF
```

No series, or a value that does not grow, is what you want: nothing falling back, dead-lettered or dropped. Then open
Grafana: both data sources (**ClickHouse** and **ClickHouse (forensics)**) answer.

### Verify after (Docker)

```sh
dc ps                                          # all services up and healthy
for h in clickhouse-01 clickhouse-02; do
  echo "== $h"
  ch() { dc exec -T $h clickhouse-client -q "$1"; }
  ch "SELECT uniqExact(version) FROM sanzu.schema_migrations WHERE version NOT LIKE 'started:%'"
  ch "SELECT storage_policy FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local'"
  ch "SELECT table, command FROM system.mutations WHERE database = 'sanzu' AND NOT is_done"
  ch "SYSTEM FLUSH LOGS"
  ch "SELECT name FROM system.tables WHERE database = 'system' AND endsWith(name, '_log') AND engine LIKE '%MergeTree' AND position(engine_full, ' TTL ') = 0"
  ch "SELECT count() FROM system.text_log WHERE level IN ('Debug', 'Trace', 'Test') AND event_time > now() - INTERVAL 5 MINUTE"
  ch "SELECT count(), max(time_received) FROM sanzu.flows WHERE time_received > now() - INTERVAL 5 MINUTE"
done
```

Prometheus (`http://localhost:9090/alerts`) and Grafana (`http://localhost:3000`) use their default ports unless `.env`
says otherwise.

### Alerts you may see

- `SanzuSinkUnverified`: for about 12 minutes after the ClickHouse restart (above).
- `SanzuPrometheusHistoryTooShort`: while Prometheus keeps less than 42 h of history (default 48 h Kafka retention).
- `SanzuUnknownExporter`: an exporter that is not in your `exporters.csv`. The Docker demo's generators fire it, and
  `SanzuExporterUnknownSamplingRate`, by design.
- `SanzuExporterClusterAddress` (critical): traffic reaches goflow2 through NAT. Not an artifact of the upgrade: see
  [Collector placement](../deploy/helm/README.md#collector-placement).

## The native pipeline and the fallback

The hot path is now the Go processor `sanzu_flow` (`connect.pipeline.mode: native`, Docker `CONNECT_PIPELINE=native`),
by default. It writes the same rows, metrics and DLQ records as the Bloblang form. To fall back:

- Helm: set `connect.pipeline.mode: bloblang` in `values.yaml`, then stop Connect, upgrade and start it
  (steps 7 and 8).
- Docker: add `CONNECT_PIPELINE=bloblang` to `.env`, then `make up`.

The Bloblang form takes 6.9x the Connect CPU per stored row (464 against 67 CPU-µs, exactly-once, 8,000 flows/s,
Docker load-test stack), so check Connect's CPU headroom and consumer lag.

The alert `SanzuFlowNativeFallback` (warning) means that for 10 minutes the native form has been handing flows to the
Bloblang form. Accuracy is not affected; it costs CPU. The `reason` label of `sanzu_flow_fallback_total` says why:
[runbook](operations-runbook.md#sanzuflownativefallback).

## Delivery mode

`exactly-once` is the new default ([delivery.md](delivery.md)). To go back to the 0.1.x at-least-once pipeline, set
`connect.delivery: at-least-once` (Docker: `SANZU_DELIVERY=at-least-once` in `.env`). **Scale Connect to 0 first** (Helm
steps 7 and 8; Docker `dc stop connect`, then `make up`), in either direction. Do the same for any later upgrade that
changes the Connect image, the pipeline or the schema. This changes the delivery mode only; it does not undo the schema.

## Optional: replay records from the dead-letter topic

0.2.0 stores some valid records that 0.1.1 could send to `flows-dlq` at stage `decode` (unknown fields numbered 2^22 or
more, tags padded to 10 bytes). To replay them, dry run first: Docker `make dlq-replay ARGS="--dry-run --class
'^decode'"`; Helm: [Replaying the dead-letter topic](../deploy/helm/README.md#replaying-the-dead-letter-topic) with
`dlqReplay.class: "^decode"`. See [dlq-replay.md](dlq-replay.md).
