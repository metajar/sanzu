# Operations runbook

One section per alert in `prometheus/rules/sanzu-ops-alerts.yaml`. Thresholds are starting points for the Docker stack; tune them per site. The older alerts in `sanzu-alerts.yaml` (collector drops, DLQ, output errors, exporters) are described in the [README](../README.md#monitoring).

Commands are for the Docker stack, run from the repo root. On Kubernetes use `kubectl -n <namespace> get pods` and `kubectl -n <namespace> logs <pod>`; the Kafka tools are in the broker pods under `/opt/kafka/bin` and need the cluster's TLS/SCRAM client settings ([deploy/helm/README.md](../deploy/helm/README.md)).

```sh
dc() { docker compose --env-file .env -f deploy/docker/compose.yaml "$@"; }
# per partition: committed offset, log end offset, lag, which member owns it
dc exec -e KAFKA_HEAP_OPTS=-Xmx64m kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sanzu-connect
dc exec -e KAFKA_HEAP_OPTS=-Xmx64m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic flows-raw
dc logs --tail=100 connect
dc exec clickhouse-01 clickhouse-client
```

Dashboards: **Sanzu operations** (backlog, disks, brokers, ClickHouse; the **Panels** lines below name its panels) and **Pipeline health** (flows/s per tier). PromQL below can be pasted into Prometheus or Grafana Explore.

## How to read lag

Data path: goflow2 → Kafka `flows-raw` → Connect (group `sanzu-connect`) → ClickHouse. If Connect is slower than the collector, records wait in Kafka. They are safe there until the topic's retention (48 h by default) passes. After that Kafka deletes them whether or not they were read, and those flows are lost.

| Question | Series |
|---|---|
| How many records are waiting? | `sanzu:kafka_lag_messages:sum`, per partition `sanzu:kafka_lag_messages:partition` |
| How old is the oldest unread record? | `sanzu:kafka_lag_seconds:max` (estimate), `sanzu:kafka_lag_seconds_upper:max` (conservative) |
| Is it getting worse? | `sanzu:kafka_lag_growth:rate5m` (records/s, > 0 is worse), `sanzu:kafka_keepup:ratio_rate5m` (< 1 is worse) |
| When will it be gone? | `sanzu:kafka_catchup_seconds:estimate` (0: caught up, oldest unread record at most 60 s old; `+Inf`: older than that and not catching up) |
| How long until data is lost? | `sanzu:kafka_retention_headroom_seconds`, `sanzu:kafka_retention_used:ratio` |

**How the age is estimated.** kafka-exporter reports offsets, not record timestamps. Prometheus keeps the history of each partition's log end offset, and the record at the committed offset was appended when the end offset first passed it. The rules look back a fixed ladder of times (30 s, 1 m, 2 m, 5 m, ... 36 h, 42 h, 48 h, ... 168 h; `prometheus/tools/gen_lag_ladder.py`) and take the two samples on either side:

- `sanzu:kafka_lag_seconds_lower:partition`: the record is at least this old.
- `sanzu:kafka_lag_seconds_upper:partition`: the record is at most this old.
- `sanzu:kafka_lag_seconds:partition`: straight-line interpolation between the two. With steady traffic it is close to the real age; with bursty traffic it can be anywhere inside the bracket. Between 30 h and 36 h behind, for example, the bracket is 6 hours wide.

Limits:

- **It needs the history.** **Minimum Prometheus history for the retention alerts: the smallest ladder step above three quarters of the topic retention, 42 h for the default 48 h (Prometheus retention time *and* size; for a retention of whole hours up to 224 h, keeping at least the topic retention is always enough).** [SanzuPrometheusHistoryTooShort](#sanzuprometheushistorytooshort) fires while Prometheus holds less (`sanzu:prometheus_history_seconds` vs `sanzu:prometheus_history_needed_seconds`). In general the age needs history, back to the next ladder step above the age, not just to the age: a record 16 minutes old needs 30 minutes of history, one 25 h old needs 30 h. After a new Prometheus, a lost Prometheus volume, or with Prometheus keeping less than that, there is no upper bound for old records. The estimate then equals the lower bound, and the `:max` upper value and the retention alerts use the lower bound for that partition: they can then **understate** the age. The Docker stack keeps 7 days but also caps storage at 1 GB (`--storage.tsdb.retention.size`), which can shorten that.
- Ages above 168 h read as 168 h. A retention longer than that is not covered.
- Values are as of the last scrape (15 s). "Caught up" shows 0 even though a record may have arrived since.
- Even when Connect keeps up, the age is not 0: rows are written in batches (up to 1 s) and offsets committed every 5 s, so a few seconds to tens of seconds is normal.
- **Caught up** therefore means: oldest unread record at most 60 s old (`sanzu:kafka_lag_seconds:max <= 60`). The catch-up estimate is 0 then, even though some records are in flight and even if the backlog is slowly growing; [SanzuKafkaConsumerFallingBehind](#sanzukafkaconsumerfallingbehind) is what reports growth. Above 60 s it is backlog / (consume rate - produce rate), from 5-minute rates, so it lags a sudden change: after Connect restarts it reads `+Inf` and then much too long for the first 5 minutes or more ([lag drill](benchmarks/lag-drill.md#catch-up-estimate)). In the first 2 minutes of a new Prometheus there is too little history to measure the age, so an old backlog can show as caught up.
- A partition with no committed offset has no lag and no age at all ([SanzuKafkaPartitionUnconsumed](#sanzukafkapartitionunconsumed)).
- `sanzu:kafka_topic_retention_seconds` is a constant in `prometheus/rules/sanzu-ops-retention.yaml`, not read from Kafka. If you change `retention.ms` on the running topic, change it too.
- Kafka deletes whole segment files, so records are removed at or after their retention time, never exactly at it. Do not count on the extra time.

## SanzuKafkaConsumerFallingBehind

**Meaning.** For 10 minutes Connect has committed more than 2% fewer records per second than arrived (5-minute rates), and there is a backlog.

**Impact on accuracy.** Nothing lost yet. Flows reach ClickHouse later and later. If it continues, records pass retention and are lost; `sanzu:kafka_retention_headroom_seconds` says how long that takes.

**Check.**
- `sanzu:kafka_produce_rate:sum_rate5m` against `sanzu:kafka_consume_rate:sum_rate5m`: did input rise, or consumption fall?
- `sanzu:kafka_partition_skew:ratio_rate5m`: records are keyed by exporter, so one busy router fills one partition, and only one consumer can read it.
- `dc logs connect` for insert errors and retries.

**Panels.** *Keep-up ratio*, *Produced vs consumed (all partitions)*, *Lag growth and total lag*, *CPU cores used per replica*, *Delayed and rejected inserts*.

**Act.**
- Connect at its CPU limit: add replicas (Helm `connect.replicas` or autoscaling), up to the partition count (24), or give each more CPU. The Docker stack runs one Connect with a published host port, so `--scale connect=N` needs that port mapping removed first (and Prometheus scrapes only one of them).
- ClickHouse slow or throttling: fix that first (see the ClickHouse alerts); more Connect replicas add load to it.
- Input spike from a misconfigured router (sampling too low): fix the router.
- Watch the headroom and raise retention early if the fix will take long ([SanzuKafkaRetentionHeadroomCritical](#sanzukafkaretentionheadroomcritical)).

## SanzuKafkaLagTimeHigh

**Meaning.** The oldest unread record in the worst partition has been more than 5 minutes old for 5 minutes (estimate, see [How to read lag](#how-to-read-lag)).

**Impact on accuracy.** Delayed, not lost. Dashboards and alerts built on ClickHouse are at least that far behind for that exporter set.

**Check.**
- `sanzu:kafka_lag_seconds:partition > 300`: one partition or all of them?
- `sanzu:kafka_catchup_seconds:estimate`: `+Inf` means the backlog is still growing or flat; 0 means the age is back to 60 s or less.

**Panels.** *Oldest unconsumed record age*, *Lag age per partition*, *Catch-up ETA*.

**Act.** If catching up, wait and watch the estimate fall. If not, treat as [SanzuKafkaConsumerFallingBehind](#sanzukafkaconsumerfallingbehind); if only some partitions, as [SanzuKafkaPartitionStalled](#sanzukafkapartitionstalled).

## SanzuKafkaRetentionHeadroomLow

**Meaning.** The oldest unread record has used more than half of the topic retention (24 h of 48 h), for 5 minutes. The conservative age is used, and it moves in ladder steps: with 48 h retention the alert can fire from about 20 h behind.

**Impact on accuracy.** At risk. Records that reach retention unread are lost.

**Check.**
- `sanzu:kafka_retention_headroom_seconds` and `sanzu:kafka_lag_seconds_upper:partition`.
- Is consumption running at all (`sanzu:kafka_consume_rate:sum_rate5m`)? Which other Kafka or ClickHouse alerts fire?
- Kafka disk space (`sanzu:kafka_disk_free:ratio`) before you consider raising retention.

**Panels.** *Retention headroom (time left)*, *Retention used*, *Kafka disk free*.

**Act.** Fix consumption (see [SanzuKafkaConsumerFallingBehind](#sanzukafkaconsumerfallingbehind) or [SanzuKafkaConsumerGroupEmpty](#sanzukafkaconsumergroupempty)). If you cannot be sure to finish in time, raise retention now (next section).

## SanzuKafkaRetentionHeadroomCritical

**Meaning.** More than three quarters of the retention is used (36 h of 48 h), for 1 minute. Because the conservative age moves in ladder steps, with 48 h retention this can fire from about 30 h behind; `sanzu:kafka_lag_seconds:max` is the better estimate of the real age.

**Impact on accuracy.** Flows will be deleted unread unless consumption catches up or retention is raised. The headroom in the alert text is the estimate of the time left; a negative value means records are already past retention and survive only until their segment is removed.

**Check.** As above, plus free disk on every broker: longer retention needs disk, and a full disk loses more than a short retention does.

**Panels.** *Retention headroom (time left)*, *Retention used*, *Kafka disk free*.

**Act.**
1. Raise retention (example: 96 h):
   ```sh
   dc exec -e KAFKA_HEAP_OPTS=-Xmx64m kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 \
     --alter --entity-type topics --entity-name flows-raw --add-config retention.ms=345600000
   ```
   `kafka-init` sets 48 h again on the next `make up`, so also change `retention.ms` in `deploy/docker/kafka.yaml`. On Kubernetes set `kafka.topics.flowsRaw.retentionHours` and upgrade the release (the topic operator would undo a manual change).
2. Change the constant in `prometheus/rules/sanzu-ops-retention.yaml` to match (Helm does this from `retentionHours`).
3. Fix consumption.

## SanzuPrometheusHistoryTooShort

**Meaning.** Prometheus holds less history than the two retention alerts need, for 10 minutes. The need is the smallest ladder step above three quarters of the topic retention (`sanzu:prometheus_history_needed_seconds`: 42 h for 48 h); the history held is how far back Prometheus's own storage reaches (`sanzu:prometheus_history_seconds`, from `prometheus_tsdb_lowest_timestamp_seconds`; with several Prometheus servers scraped, the youngest one counts). Label `reason="unknown"`: Prometheus does not scrape its own metrics, so the history cannot be read.

**Impact on accuracy.** None by itself, but the guard is down: with too little history an old unread record has no upper age bound, its lower bound stops at the oldest step held, and [SanzuKafkaRetentionHeadroomCritical](#sanzukafkaretentionheadroomcritical) (and with much less, [Low](#sanzukafkaretentionheadroomlow)) cannot fire. Flows could approach deletion with no warning. [SanzuKafkaFlowsDeletedUnread](#sanzukafkaflowsdeletedunread) still reports a loss after it happens.

**Check.** How much history Prometheus holds and why: a new Prometheus or a lost volume (expected; it clears once the history reaches the need), or retention cutting it. The Docker stack keeps 7 days but at most 1 GB (`--storage.tsdb.retention.time` and `--storage.tsdb.retention.size` in `deploy/docker/monitoring.yaml`); size can win first. On Kubernetes, retention is your Prometheus's setting, not this chart's. If the alert is evaluated somewhere other than the Prometheus that stores the data (Thanos Ruler, Mimir), the local storage is not what the rules read: silence it there.

```promql
sanzu:prometheus_history_seconds / 3600
sanzu:prometheus_history_needed_seconds / 3600
```

**Panels.** *Firing Sanzu alerts*. While it fires, watch *Oldest unconsumed record age* yourself.

**Act.**
1. New Prometheus: nothing to fix; it resolves after the needed time. Watch the lag age meanwhile.
2. Otherwise raise the Prometheus retention time and size so at least the topic retention is kept.
3. `reason="unknown"`: add a scrape of Prometheus itself (the Docker stack has job `prometheus`; kube-prometheus-stack scrapes its Prometheus by default).
4. A value of `+Inf` for the need: three quarters of the topic retention is beyond the last ladder step (168 h), so the retention alerts can never see that far; shorten the retention or extend `STEPS` in `prometheus/tools/gen_lag_ladder.py`.

## SanzuKafkaFlowsDeletedUnread

**Meaning.** In the last hour a partition's log start offset was above the committed offset: Kafka removed records the group had not committed. The value is the largest gap seen per partition, summed.

**Impact on accuracy.** **Flows are lost.** (Exception: an operator deleting records on purpose also triggers it.)

**This alert can miss a loss.** A running Connect moves its offset to the new log start within seconds, and with a 15 s scrape the gap may never be seen. It is reliable when the consumer is stopped or stalled. The retention headroom alerts are the protection; absence of this alert does not prove that nothing was lost.

**Check.**
- `max_over_time(sanzu:kafka_deleted_unread:messages[6h]) > 0` for the partitions.
- When did it start (`sanzu:kafka_lag_seconds_upper:max` before it), and for how long was consumption behind?
- `dc logs connect` for "offset out of range" or reset messages.

**Panels.** *Records deleted unread*, *Records deleted unread per partition*.

**Act.** Restore consumption, raise retention if the backlog is still old, and record the time range as incomplete: routers do not resend flows. Rollups and bills built on that range are low.

## SanzuKafkaPartitionStalled

**Meaning.** A partition had unread records 10 minutes ago, still has, and its committed offset has not changed since, for another 5 minutes.

**Impact on accuracy.** The exporters hashed to that partition are not reaching ClickHouse. Lost when the records pass retention.

**Check.**
- The `--describe` command above: does the partition have an owner (`CONSUMER-ID`)?
- `dc logs connect`: a record retried for ever, an insert that keeps failing, a stuck batch.
- `sanzu:kafka_partitions_stalled:count`: all partitions stalled points at the output (ClickHouse), one partition at a member or a record.

**Panels.** *Stalled partitions*, *Lag per partition (records)*, *Consume rate per partition*.

**Act.** Fix the failing output if there is one. Otherwise restart Connect (`dc restart connect`; Kubernetes: delete the owning pod). Uncommitted records are read again, so expect duplicates, not loss.

## SanzuKafkaPartitionUnconsumed

**Meaning.** Records have arrived for 15 minutes on a partition for which `sanzu-connect` has no committed offset. The lag and age series do not exist for it, so no other backlog alert sees it. A partition that gets records less often than every 5 minutes cannot hold the condition long enough.

**Impact on accuracy.** Not stored. Lost when they pass retention.

**Check.** `--describe` for the partition's owner; `dc logs connect`. After adding partitions, check that Connect has picked them up.

**Panels.** *Produce rate per partition*, *Consume rate per partition*.

**Act.** Restart Connect so the group rebalances. A group without a committed offset starts from Connect's configured start offset: confirm that the older records of the partition were stored.

## SanzuKafkaConsumerGroupEmpty

**Meaning.** Records arrive, and for 5 minutes the group has had no member (or Kafka no longer knows the group).

**Impact on accuracy.** Nothing is being stored. Records wait in Kafka until retention.

**Check.** `dc ps connect`, `dc logs connect` (crash loop, bad configuration, cannot reach Kafka). Kubernetes: Connect Deployment, pod events, the KafkaUser/ACL.

**Panels.** *Members, Connect replicas and partitions*.

**Act.** Start or fix Connect. Then watch `sanzu:kafka_catchup_seconds:estimate` and the headroom.

## SanzuKafkaRebalanceStorm

**Meaning.** The number of group members changed more than 6 times in 30 minutes. A heuristic: three restarts are 6 changes. Rebalances that leave the member count unchanged between two scrapes are not counted.

**Impact on accuracy.** Delayed. Re-reading uncommitted batches can create duplicate rows.

**Check.** Restarting or OOM-killed Connect pods (`dc ps -a`, `kubectl get pods`), autoscaler going up and down, "rebalance" / "heartbeat" messages in the Connect log.

**Panels.** *Rebalances (member count changes, 5 m)*, *Members, Connect replicas and partitions*.

**Act.** Fix the restart cause (memory limit, probes). Widen the autoscaler's stabilisation window.

## SanzuKafkaUnderReplicated

**Meaning.** Some partitions have had fewer in-sync replicas than replicas for 10 minutes. (Not possible on the single-broker Docker stack, which has one replica.)

**Impact on accuracy.** At risk: another broker failure can lose records or take partitions offline.

**Check.** `kafka_brokers`, broker pods and logs, `kafka-topics.sh --describe --under-replicated-partitions`, broker disk and network.

**Panels.** *Under-replicated partitions*, *ISR shrinks and expands*, *Brokers*.

**Act.** Bring the missing broker back; do not restart a second one while partitions are under-replicated.

## SanzuKafkaUnderMinIsr

**Meaning.** A broker leads partitions with fewer in-sync replicas than `min.insync.replicas`.

**Impact on accuracy.** Writes with `acks=all` are refused for those partitions (for example Connect's DLQ writes). goflow2 v2.2.7 produces with `acks=1`, which Kafka still accepts: flows keep arriving but may exist on one broker only, and are lost if it fails.

**Check.** As for under-replicated; `kafka-topics.sh --describe --under-min-isr-partitions`.

**Panels.** *Under min-ISR partitions*, *Brokers*.

**Act.** Restore brokers. Lowering `min.insync.replicas` does not add copies; it only hides the problem.

## SanzuKafkaOfflinePartitions

**Meaning.** Partitions without a leader (controller metric `offlinepartitionscount`, or kafka-exporter reporting replicas but no leader).

**Impact on accuracy.** **Loss while it lasts**: nothing can be written to or read from those partitions. goflow2 has no durable buffer, so flows it cannot produce are dropped once its producer gives up.

**Check.** Broker pods, broker and controller logs, disks. `kafka-topics.sh --describe --unavailable-partitions`.

**Panels.** *Offline partitions*, *Brokers*.

**Act.** Bring back a broker that holds a replica. Unclean leader election makes the partition writable again at the price of the records only the old leader had: decide that deliberately.

## SanzuKafkaDiskFillingUp

**Meaning.** A Kafka data volume has less than 15% free for 10 minutes (`reason="low_free"`), or at the rate of the last 6 hours it is full within 3 days, for 30 minutes (`reason="filling"`).

**Impact on accuracy.** A broker with a full disk stops: flows arriving then are lost.

**Check.** `sanzu:kafka_disk_free:ratio`, `sanzu:kafka_disk_full_in_seconds:predict6h`, ingest rate. A new installation fills steadily until the retention time is first reached, so `filling` can fire in the first two days although the size would level off: compare the free space with (bytes per day × retention).

**Panels.** *Kafka disk free*, *Kafka disk: predicted time until full*, *Log size per partition*.

**Act.** Grow the volume (Kubernetes `kafka.storage.size`, with a storage class that allows expansion), or reduce retention. Reducing retention deletes unread records older than the new value: check the lag age first.

## SanzuConnectScaleCeiling

**Meaning.** Connect is falling behind (same condition as above) for 15 minutes while it cannot scale out: members ≥ partitions of `flows-raw`, or the Connect HorizontalPodAutoscaler is at its maximum (needs kube-state-metrics; the HPA name must match `.*sanzu.*-connect`).

**Impact on accuracy.** As falling behind: delayed now, lost at retention.

**Check.** `sanzu:connect_cpu_cores:rate5m` against the CPU limit; skew; ClickHouse insert health (a slow ClickHouse looks the same, and more replicas do not help it).

**Panels.** *Members, Connect replicas and partitions*, *Connect autoscaler replicas*, *CPU cores used per replica*, *Partition skew (hottest / mean)*.

**Act.**
- Autoscaler at its maximum but below the partition count: raise `connect.autoscaling.maxReplicas`.
- At the partition count: give each replica more CPU, or add partitions. Adding partitions changes which partition each exporter's records go to (the key is hashed over the partition count), cannot be undone, and does not move the existing backlog.

## SanzuClickHouseTooManyParts

**Meaning.** One table partition has had more than 500 active parts for 15 minutes. ClickHouse slows inserts at 1000 (`parts_to_delay_insert`) and refuses them at 3000 (`parts_to_throw_insert`), the defaults of the pinned image. Change the threshold if you change those.

**Impact on accuracy.** None yet.

**Check.**
```sql
SELECT database, table, partition, count() FROM system.parts WHERE active GROUP BY ALL ORDER BY count() DESC LIMIT 10;
SELECT * FROM system.merges;
```
Many small inserts (Connect batch size), merges blocked by disk space or CPU, or many partitions receiving late data.

**Panels.** *Max active parts in one partition*, *Merges*.

**Act.** Larger batches (`CONNECT_BATCH_COUNT`), fewer parallel inserts (`CONNECT_MAX_IN_FLIGHT`), more CPU or disk for ClickHouse.

## SanzuClickHouseInsertsDelayed

**Meaning.** ClickHouse has been delaying inserts for 5 minutes because of the part count.

**Impact on accuracy.** Delayed: Connect slows down and Kafka lag grows.

**Check.** `rate(ClickHouseProfileEvents_DelayedInserts[5m])`, `ClickHouseAsyncMetrics_MaxPartCountForPartition`, and the queries under [SanzuClickHouseTooManyParts](#sanzuclickhousetoomanyparts).

**Panels.** *Delayed and rejected inserts*, *Max active parts in one partition*.

**Act.** As for too many parts: larger batches, fewer parallel inserts, more CPU or disk for ClickHouse.

## SanzuClickHouseInsertsRejected

**Meaning.** At least one insert was refused ("too many parts") in the last 5 minutes.

**Impact on accuracy.** Connect retries; records stay in Kafka meanwhile. Check `flows-dlq`: rows that end up there are not in ClickHouse until replayed ([dlq-replay.md](dlq-replay.md)).

**Check.** `system.errors` (`TOO_MANY_PARTS`), `sanzu:dlq_flows:rate1m`, the part query above.

**Panels.** *Delayed and rejected inserts*, *Output errors, rejections and DLQ*.

**Act.** Reduce the insert load and let merges catch up; then replay the DLQ if anything went there.

## SanzuClickHouseReplicaReadonly

**Meaning.** A replica has had read-only replicated tables for 2 minutes, usually because it lost its Keeper session or Keeper metadata.

**Impact on accuracy.** Inserts into those tables fail; records wait in Kafka.

**Check.** `dc ps clickhouse-keeper`, Keeper logs; `SELECT database, table, is_readonly, last_queue_update_exception FROM system.replicas WHERE is_readonly`.

**Panels.** *Read-only replicated tables*, *Keeper*.

**Act.** Restore Keeper (quorum on Kubernetes). A replica that lost its metadata needs `SYSTEM RESTORE REPLICA <table>`.

## SanzuClickHouseReplicationLag

**Meaning.** A replica has been more than 5 minutes behind for 10 minutes.

**Impact on accuracy.** Queries served by that replica miss recent flows; new data has fewer copies.

**Check.** `SELECT table, queue_size, absolute_delay, last_queue_update_exception FROM system.replicas ORDER BY absolute_delay DESC`; `system.replication_queue`; network and disk between replicas.

**Panels.** *Replication queue and delay*.

**Act.** Fix the cause shown in the queue. Until then, prefer the other replica for queries that must be complete.

## SanzuClickHouseDiskFillingUp

**Meaning.** The ClickHouse data filesystem has less than 15% free for 10 minutes, or is full within 3 days at the last 6 hours' rate, for 30 minutes. As for Kafka, a young installation fills until the table TTLs start dropping data.

**Impact on accuracy.** A full disk fails inserts and merges; records wait in Kafka and are lost if they pass retention.

**Check.** `sanzu:clickhouse_disk_free:ratio`; `SELECT database, table, formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE active GROUP BY ALL ORDER BY sum(bytes_on_disk) DESC`.

**Panels.** *ClickHouse disk free*, *ClickHouse disk: predicted time until full*, *Table size on disk*.

**Act.** Grow the volume, or shorten TTLs (this deletes history). Remember detached parts and large system logs.

## SanzuDataStale

**Meaning.** goflow2 is decoding flows, but the newest row in `sanzu.flows_local` is more than 5 minutes old, for 5 minutes (`reason="stale"`), or the table has had no rows at all for 10 minutes while the ClickHouse scrape works (`reason="no_rows"`). It looks at the newest row on any replica or shard, so one stale shard among several does not show here.

**Impact on accuracy.** Recent flows are missing from queries. Delayed if they are still in Kafka, lost if they are failing somewhere else.

**Check.** In order: `sanzu:kafka_lag_seconds:max` (waiting in Kafka), `sanzu:dlq_flows:rate1m` (going to the DLQ), `dc logs connect`, the ClickHouse alerts, `sanzu:collector_kafka_shortfall:ratio_rate5m` (never reaching Kafka).

**Panels.** *Data freshness (age of newest row)*, *Rows inserted*, *Output errors, rejections and DLQ*.

**Act.** Follow the alert of the tier at fault.

## SanzuCollectorKafkaShortfall

**Meaning.** For 15 minutes more than 2% of the flows goflow2 decoded did not show up as new records in `flows-raw` (only evaluated above 1 flow/s). The two counters are scraped separately, so small differences in either direction are normal.

**Impact on accuracy.** **The missing flows are lost**: goflow2 has no durable buffer for records it failed to produce, and it exposes no metric for producer errors.

**Check.** `dc logs goflow2` for Kafka producer errors; broker health and disks; message size limits. `sanzu:collector_loss:ratio_rate5m` covers loss before decoding, which is separate. Other producers writing to `flows-raw` (DLQ replay, load test) raise the append count and can hide a shortfall.

**Panels.** *Decoded vs appended to Kafka*, *Shortfall into Kafka*.

**Act.** Fix Kafka reachability or the broker problem; restart goflow2 if its producer is stuck.

## ClickHouse disks

Raw flows use two disks: `default` (the data directory: raw from the last 3 days, and all other tables)
and `cold` (`/var/lib/clickhouse-cold`, raw older than 3 days). No alert watches either; check

```sql
SELECT name, free_space, total_space FROM system.disks;
```

Below 10 % free on `default`, ClickHouse moves raw parts to `cold` early (`move_factor` default; from
ClickHouse's documentation of the setting, not tested).

**Before changing the TTL of any Sanzu table** (`flows_local`, the rollups, the sketch tables), first set
on that table:

```sql
ALTER TABLE sanzu.<table>_local ON CLUSTER '{cluster}'
    MODIFY SETTING materialize_ttl_recalculate_only = 1;
```

Without it, on ClickHouse 26.8.55.16, a `MATERIALIZE TTL` that drops expired parts inside the mutation
left every later mutation of the table unfinished (observed,
[probes](benchmarks/results/20261209T224047Z-T13-alter-probes.txt)); whether a restart clears that was not
tried. On `flows_local` the setting also stops every existing part being rewritten (observed). Then follow
[tiered retention, "Changing hot days or raw retention"](benchmarks/tiered-retention.md#changing-hot-days-or-raw-retention),
and keep the query-log TTL equal to raw retention. The moves and the
upgrade were run on a Docker stack ([results](benchmarks/results/20261209T224047Z-T13-stack-tests.txt),
[upgrade](benchmarks/results/20261209T224047Z-T13-upgrade.txt)); a full data disk was not. The Helm chart was installed on kind (single
node, moves forced, [results](benchmarks/results/20261210T012013Z-T13-helm-kind.txt)).

## Query lanes

Dashboards query as `grafana`; raw-flow and ad-hoc searches as `grafana_forensics` (data source
**ClickHouse (forensics)**). Pick that data source in Explore for anything heavy. The limits below are the
Docker values; on Kubernetes they are `clickhouse.forensicsLimits` ([chart README](../deploy/helm/README.md#query-lanes);
installed on kind, single node, [results](benchmarks/results/20261210T012013Z-T13-helm-kind.txt):
both data sources answered; the limits and the cache were not exercised there). The cache age bound and the limits were checked on a
Docker stack ([query lanes](benchmarks/query-lanes.md), "Observed results", which also lists what was not).

- A dashboard answer may be up to 60 s old (query cache). To check against current data, run the query
  with the forensics data source, or add `SETTINGS use_query_cache = 0`.
- `TOO_MANY_SIMULTANEOUS_QUERIES` for `grafana_forensics`: four searches are already running (the limit
  covers all Grafana users). Wait, or find them in `system.processes` and `KILL QUERY`.
- Raising the forensics time limit: on Docker, change `max_execution_time` and its constraint in the
  profile, and the data source's `queryTimeout`, which must stay at least 5 s lower or every query is
  refused. On Helm, change only `clickhouse.forensicsLimits.maxExecutionTime`: the chart sets
  `queryTimeout` to that value minus 10.
