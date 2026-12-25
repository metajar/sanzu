# Operations runbook

One section per alert in `prometheus/rules/sanzu-ops-alerts.yaml`, then the alerts of **exactly-once delivery**, `SanzuConnectRestartLoop`, `SanzuFlowNativeFallback`, `SanzuRollupMismatch`, the two provenance alerts, `SanzuExporterClusterAddress` and `SanzuUnknownExporter` from `prometheus/rules/sanzu-alerts.yaml` at the end ([delivery.md](delivery.md)). Thresholds are starting points for the Docker stack; tune them per site. The older alerts in `sanzu-alerts.yaml` (collector drops, DLQ, output errors, exporters) are described in the [README](../README.md#monitoring).

Commands are for the Docker stack, run from the repo root (without a `./.env`, leave out `--env-file .env`). On Kubernetes use `kubectl -n <namespace> get pods` and `kubectl -n <namespace> logs <pod>`; the Kafka tools are in the broker pods under `/opt/kafka/bin` and need the cluster's TLS/SCRAM client settings ([deploy/helm/README.md](../deploy/helm/README.md)).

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
- Even when Connect keeps up, the age is not 0: rows are written in batches (exactly-once: blocks of up to 5 s; at-least-once: up to 1 s) and offsets committed every 5 s, so a few seconds to tens of seconds is normal.
- **Caught up** therefore means: oldest unread record at most 60 s old (`sanzu:kafka_lag_seconds:max <= 60`). The catch-up estimate is 0 then, even though some records are in flight and even if the backlog is slowly growing; [SanzuKafkaConsumerFallingBehind](#sanzukafkaconsumerfallingbehind) is what reports growth. Above 60 s it is backlog / (consume rate - produce rate), from 5-minute rates, so it lags a sudden change: after Connect restarts it reads `+Inf` and then much too long for the first 5 minutes or more ([lag drill](benchmarks/lag-drill.md#catch-up-estimate)). In the first 2 minutes of a new Prometheus there is too little history to measure the age, so an old backlog can show as caught up.
- A partition with no committed offset has no lag and no age at all ([SanzuKafkaPartitionUnconsumed](#sanzukafkapartitionunconsumed)).
- `sanzu:kafka_topic_retention_seconds` is a constant in `prometheus/rules/sanzu-ops-retention.yaml`, not read from Kafka. If you change `retention.ms` on the running topic, change it too.
- Kafka deletes whole segment files, so records are removed at or after their retention time, never exactly at it. `flows-raw` starts a new segment every 6 hours (`segment.ms`), so they stay about 6 hours longer at most. Do not count on the extra time.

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

**Act.** Fix the failing output if there is one. Otherwise restart Connect (`dc restart connect`; Kubernetes: delete the owning pod). In exactly-once mode, first see whether [SanzuSinkPartitionBlocked](#sanzusinkpartitionblocked) fires: a restart does not clear such a hold. Uncommitted records are read again: at-least-once mode can store duplicates, exactly-once mode recognises stored rows; nothing is lost.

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

**Impact on accuracy.** Delayed. In at-least-once mode, re-reading uncommitted batches can create duplicate rows; exactly-once mode recognises stored rows.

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

**Impact on accuracy.** Writes with `acks=all` are refused for those partitions (for example Connect's DLQ writes). goflow2 (the Sanzu build, `acks=all`) is refused too: it retries and buffers, and flows it gives up on are lost and counted (`goflow2_kafka_dropped_flows_total`, `SanzuCollectorKafkaDrops`); when the buffer is full, the excess drops at the UDP queue ([goflow2/README.md, Producer](../goflow2/README.md#producer)). (0.1.1's stock goflow2 used `acks=1`, which Kafka still accepts.)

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

**Act.** Larger batches, fewer parallel inserts, more CPU or disk for ClickHouse. Exactly-once: `CONNECT_INPUT_BATCH_COUNT` and `CONNECT_INPUT_BATCH_PERIOD` (Helm `connect.blocks.count`, `connect.blocks.period`; a longer period also means fewer inserts). At-least-once: `CONNECT_BATCH_COUNT` and `CONNECT_MAX_IN_FLIGHT`.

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

**Act.** Restore Keeper (quorum on Kubernetes); if it lost its data, stop Connect before that. Then tell two cases apart:

- **One replica lost its metadata, Keeper still has the table and the other replica:** it needs `SYSTEM RESTORE REPLICA <table>`. The deduplication records are in Keeper. **It can still lose rows without a message** (from ClickHouse's source, not tested live): all parts of the table on that server go to `detached/`, and because it is not the first server of the table it attaches none of them and copies everything from the other one. Rows that only it had are then missing from the table. So:
  1. Stop Connect (scale to 0), and any DLQ replay.
  2. Before the restore, compare this server with the others of its shard, raw and the rollups (the queries of step 2 under **Keeper lost its data** below).
  3. **Both hold the same, or the other holds more:** restore it. When the query of step 3 below returns nothing and this server has fetched the rows (compare again), start Connect. No raise. Equal counts in every hour, or fewer here, do not prove it when the servers had been out of touch. This query decides it for raw, over the hours around the failure (query not run; rows without provenance are not compared):

     ```sql
     SELECT kafka_partition, kafka_offset
     FROM clusterAllReplicas('{cluster}', view(
         SELECT hostName() AS server, kafka_partition, kafka_offset
         FROM sanzu.flows_local
         WHERE time_received >= 'YYYY-MM-DD HH:00' AND time_received < 'YYYY-MM-DD HH:00' AND kafka_partition != 65535))
     GROUP BY kafka_partition, kafka_offset
     HAVING uniqExact(server) = 1 AND any(server) = 'THIS-SERVER'  -- its hostName()
     LIMIT 20;
     ```

     The query is for shards with two or more replicas: with one replica per shard every row matches. It returns nothing when this case applies; any line means case 4. In doubt take 4: it costs only time, because rows still in raw are recognised and not stored again.
  4. **This server holds rows the others lack:** those rows are lost with the restore, as if the server had been lost. Restore it, then follow steps 4 to 7 below (raise, set the consumer group back, start, audit and verify); no `--dropped-replica`, the server answers.

  Do not run `ATTACH PARTITION ALL` and do not attach its detached parts wholesale: they hold rows the other server already has. Keep `detached/` until the audit ends with 0.
- **Keeper itself lost its data** (empty, or restored from an old snapshot): see **Keeper lost its data** below, and stop Connect before anything else.

**After a Keeper outage of more than 10 minutes**, run `clickhouse/verify_rollups.sh` for the hours from the start of the outage until Connect has caught up (whole ended hours, not older than 6 days). `SanzuRollupMismatch` is the automatic signal. Why: parts of INSERTs that lost Keeper in their commit can be detached once Keeper is back, and the sink waits for such parts (reason `visibility`) rather than count them as stored ([delivery.md](delivery.md#how-it-works), item 7); a rollup cut off by the outage is healed or counted by the sink, and the check shows what it could not. **[SanzuSinkUnverified](#sanzusinkunverified) is expected here** (measured live: 11 and 10 counts after two outages of 12 minutes, reason `gave_up`, and every rollup was exact): the INSERTs ended with their time limit, so the sink cannot vouch for them. Run `verify_rollups.sh` for the hours that the WARN names; if it ends with 0, there is nothing to do.

**Keeper lost its data: it is empty** (exactly-once mode; the steps below are from ClickHouse's source and the scripts, **not tested live**). Its deduplication records are gone, and until the generation is raised a heal of the sink can send an identical INSERT again, up to about 50 minutes after the first one. No table remembers it then, so raw and the rollups take the rows a second time (shown in the simulator, not on real servers).

**`SYSTEM RESTORE REPLICA` can lose rows without a message.** It moves every part of the table on that server to `detached/`. Only the first server restored for a table attaches its own parts again; every later one starts empty and copies from the first. Rows that only a later server had are then missing from the table. So compare first, and restore in that order:

1. **Stop Connect first** (scale to 0), and any DLQ replay.
2. **Compare the servers of each shard, per table, before you restore anything.** Which server is in which shard: `system.clusters`. For raw:

   ```sql
   SELECT server, hour, rows
   FROM clusterAllReplicas('{cluster}', view(
       SELECT hostName() AS server, toStartOfHour(time_received) AS hour, count() AS rows
       FROM sanzu.flows_local GROUP BY server, hour))
   ORDER BY hour, server;
   ```

   Do the same for the five rollup tables (for `flows_1m_local`, `flows_5m_local` and `flows_1h_local` compare `sum(flow_count)`, not `count()`), for `sanzu.sink_generation` (`max(gen)`) and for `sanzu.schema_migrations` (rows). Note for each table and shard which server holds more; if in doubt, raw decides. `sanzu.sink_generation` is one table for the whole cluster: choose one server of all for it. Rollup hours older than raw keeps (15 days) cannot be rebuilt later.
3. **Restore.** Take the list of read-only tables from the servers, not from memory:

   ```sql
   SELECT hostName(), database, table FROM clusterAllReplicas('{cluster}', system.replicas) WHERE is_readonly;
   ```

   For each table and shard run `SYSTEM RESTORE REPLICA <database>.<table>` **first on the server you chose**, wait until it has finished, then on the others. There are eight replicated tables: `flows_local`, the five rollup tables (`flows_1m_local`, `flows_5m_local`, `flows_1h_local`, `flows_distinct_5m_local`, `flows_distinct_1h_local`), `sink_generation` and `schema_migrations` (if it stays read-only, the next migration run cannot record its versions). Done when the query returns nothing.

   **Do not run `ATTACH PARTITION ALL`, and do not attach the detached parts of a later server wholesale:** they hold rows the first server already has, and these would be stored twice. Keep `detached/` until the audit ends with 0.
4. **Raise the generation:** `clickhouse/raise_generation.sh --docker --reason 'Keeper data lost'` (or `--helm --namespace NS --release NAME`). It refuses unless Connect and the DLQ replay are stopped, every replica answers, none of seven replicated tables (the six flow tables and `sink_generation`) is read-only on a server that answers, and no INSERT by `sanzu_ingest` runs ([what it checks](#what-raise_generationsh-checks)). `sanzu.schema_migrations` is not among the seven, so the query of step 3 must still return nothing first.
5. **Set the consumer group back, so that rows only a later server had are read from Kafka again,** not from `detached/`. `--from` is the hour before the failure, or before the oldest hour in which the servers differed. Kafka keeps 48 h.

   ```sh
   clickhouse/replay_offsets.sh --docker --from 'YYYY-MM-DD HH:00'            # the plan
   clickhouse/replay_offsets.sh --docker --from 'YYYY-MM-DD HH:00' --apply    # go on only with 0
   ```

   Rows still in raw are recognised and not stored again. [All refusals](#when-replay_offsetssh-refuses).
6. **Start Connect.** It holds until the new generation is usable (15 minutes by default).
7. **Check, then repair:** wait until `clickhouse/replay_offsets.sh --docker --caught-up --from ... --to ...` says `PAST`, run the provenance audit ([schema.md](schema.md#audit)), then `clickhouse/verify_rollups.sh` for those hours, and [rebuild](rollups.md#rebuild-a-rollup-from-raw) what differs.

**Keeper restored from an old snapshot** is outside supported operation, and the steps above are not for it: `SYSTEM RESTORE REPLICA` works only on a table that is read-only and whose replica path is gone from Keeper, and here the path is still there, so it refuses ("nothing to restore"). The deduplication records are old all the same: **stop Connect, then raise the generation** before you start it again.

**If rows were stored twice this way:** no counter of the sink shows it. [SanzuProvenanceDuplicates](#sanzuprovenanceduplicates) does, for the closed hour. `SanzuRollupMismatch` does not, because the rollups hold the rows twice too and agree with raw.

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

**Act.** Grow the volume, or shorten TTLs (this deletes history). Remember detached parts and system logs: every system log has a TTL (`clickhouse.queryLogTTLDays` 15, `clickhouse.systemLogTTLDays` 7; Docker the same), but tables ClickHouse renamed after a TTL change (`system.<name>_0`) keep their rows until dropped (`SELECT name, total_bytes FROM system.tables WHERE database = 'system' AND match(name, '_log_[0-9]+$')`). A logger level of `debug` or `trace` (`clickhouse.logger.level`) fills `system.text_log` fast.

## SanzuDataStale

**Meaning.** goflow2 is decoding flows, but the newest row in `sanzu.flows_local` is more than 5 minutes old, for 5 minutes (`reason="stale"`), or the table has had no rows at all for 10 minutes while the ClickHouse scrape works (`reason="no_rows"`). It looks at the newest row on any replica or shard, so one stale shard among several does not show here.

**Impact on accuracy.** Recent flows are missing from queries. Delayed if they are still in Kafka, lost if they are failing somewhere else.

**Check.** In order: `sanzu:kafka_lag_seconds:max` (waiting in Kafka), `sanzu:dlq_flows:rate1m` (going to the DLQ), `dc logs connect`, the ClickHouse alerts, `sanzu:collector_kafka_shortfall:ratio_rate5m` (never reaching Kafka).

**Panels.** *Data freshness (age of newest row)*, *Rows inserted*, *Output errors, rejections and DLQ*.

**Act.** Follow the alert of the tier at fault.

## SanzuCollectorKafkaShortfall

**Meaning.** For 15 minutes more than 2% of the flows goflow2 decoded did not show up as new records in `flows-raw` (only evaluated above 1 flow/s). The two counters are scraped separately, so small differences in either direction are normal.

**Impact on accuracy.** **The missing flows are lost**: goflow2 has no durable buffer for records it failed to produce. The flows its producer gave up on are counted in `goflow2_kafka_dropped_flows_total` (alert `SanzuCollectorKafkaDrops`).

**Check.** `dc logs goflow2` for Kafka producer errors; broker health and disks; message size limits. `sanzu:collector_loss:ratio_rate5m` covers loss before decoding, which is separate. Other producers writing to `flows-raw` (DLQ replay, load test) raise the append count and can hide a shortfall.

**Panels.** *Decoded vs appended to Kafka*, *Shortfall into Kafka*.

**Act.** Fix Kafka reachability or the broker problem; restart goflow2 if its producer is stuck.

## SanzuSinkPartitionBlocked

**Exactly-once delivery mode only** (the `sanzu_sink_*` series come from the `sanzu_clickhouse` output).

**Meaning.** The sink holds one partition of `flows-raw` back for more than 2 minutes (warning), or more than 15 minutes (critical), each held for 1 minute (so it fires after about 3 and 16 minutes). The alert follows the partition and has no `reason` label: a hold that changes its reason stays one alert, and its text names the current reason. The times count from the start of the partition's wait, also when the reason changes. `sanzu_sink_partition_blocked_seconds{partition, reason}` says how long the current wait has lasted and why. The other partitions continue.

| `reason` | What the sink waits for |
|---|---|
| `predecessor` | an earlier block of the same partition is not resolved yet (it is being retried or is held for one of the reasons below) |
| `visibility` | something the sink must see before it goes on: typically a replica that is down or far behind in replication and holds a committed part, or an INSERT of its own that it cannot confirm (also when the server logs cannot say whether it created a part: "the server logs cannot say whether its INSERT created a part"). **The hold has no timeout** ([what to do](#reasonvisibility-what-to-do)), except for the two cases that proceed and count ([SanzuSinkUnverified](#sanzusinkunverified)) |
| `generation` | the claim sends nothing until the generation's `usable_from` (15 minutes after a raise), or while a generation it has seen is not visible yet on the replicas it reads |
| `unit_history` | the sink must first read from `system.query_log` which units earlier INSERTs used. After a start this takes moments, longer on a day with very many INSERTs; if it lasts, the read keeps failing (the log line names the error: `system.query_log` off, not readable by `sanzu_ingest`, or ClickHouse overloaded), or it succeeds but has taken over 5 minutes (the WARN that it takes long says how much is left, `still_to_read`). |
| `identity` | ClickHouse stored a part for this block, but its rows cannot be found under their `kafka_partition`, `kafka_offset` and `time_received`, so the sink stopped inserting it: every further INSERT would add a copy, and those already sent may have. No timeout. Check that the records carry these three fields unchanged into `sanzu.flows` (a changed mapping or view). |
| `layout` | Connect saw another shard layout in `system.clusters` in two reads in a row. It sends nothing new, is not ready, and logs an ERROR with the steps for a layout change every 5 minutes. INSERTs already under way finish. Up to about 70 s can pass between the change and the hold (from the code, not tested live). When the old layout is back, the hold ends by itself after two reads at least 10 s apart, if no INSERT was sent under another layout meanwhile. If the check fails, it is repeated after the topology refresh interval (at least 1 minute), so after the cause is gone the hold can last about a minute longer. If one was, or the log cannot be read, the hold stays and the ERROR says why. Do the layout change as described in [Changing the shard layout](#changing-the-shard-layout). |
| `unit_missing` | a unit the sink itself wrote (an INSERT it got OK for, or one `system.query_log` shows as finished) is not visible in raw: it was deleted, or a replica lost it. Shown after 30 s and only once Keeper vouches for the lookup (`visibility` before that). The sink never takes an index below it ([what to do](#unit_missing-holds)) |
| `transient` | ClickHouse keeps failing the INSERT or a lookup (down, overloaded, too many parts, timeouts). The sink retries without limit |
| `config` | a configuration error: see `SanzuSinkConfigError` |

When every replica of a claim's shard is silent and Keeper has not vouched for the lookup, an empty lookup is not read as "nothing stored": the claim waits with no timeout and `SanzuSinkPartitionBlocked` fires (see the WARN's `reason`). The cause is the whole shard being down or unreachable. When every server of one shard is down, the sink also stores nothing on the other shards until a server of that shard is back or it is dropped (the same holds for a dead shard with weight 0; take a shard out of the cluster configuration only when it is empty) ([A ClickHouse server is lost for good](#a-clickhouse-server-is-lost-for-good)): after a change of the shard count or the weights a row can lie on another shard, so "not stored yet" is only known when every shard has answered. From the moment the shard is down, Kafka's retention clock runs for all records, not only for those of that shard. Nothing is lost while Kafka's retention outlasts the outage (48 h is the default: `kafka.topics.flowsRaw.retentionHours` in the chart, `retention.ms` in `deploy/docker/kafka.yaml`; do not rely on it after you changed it); with one server of a shard down, storing goes on as long as Keeper lists no part that only the silent server holds (from the code, not tested live).

**Impact on accuracy.** None while it holds: nothing is stored twice and nothing is dropped. The partition's lag grows, and records Kafka deletes before they are read (48 h) are lost, so it is delayed now and lost at retention. This is the price of the guarantee: the sink waits rather than guess.

**Check.** The reason named in the alert text first (on the metric it is the `reason` label). Connect's log names the cause (`dc logs connect`; the line carries the partition and the ClickHouse error). For `visibility`: `system.replicas` and `system.replication_queue` on each replica (is a replica down, readonly or far behind?), and `sanzu_sink_replicas_skipped_total{replica}` (a replica the sink could not ask). If the log says `claim holds: the server logs cannot say ...`: `system.part_log` and `system.query_log` enabled, flushing, and readable by `sanzu_ingest` (column `error` of `part_log` included). For `transient`: the ClickHouse alerts (`SanzuClickHouseInsertsRejected`, `SanzuClickHouseTooManyParts`, `SanzuClickHouseReplicaReadonly`).

**Panels.** *Pipeline health*, row *Exactly-once delivery*: *Blocked partitions*; row *Kafka*: *Lag per partition*.

**Act.** Fix what the reason names; the sink resumes by itself and needs no restart. Do not restart Connect to clear a hold: a restart re-reads the block and waits again, and it restarts the 60-minute clock of the ERROR below. A dropped replica needs no restart either. For `reason="visibility"`, follow the steps below.

### `reason="visibility"`: what to do

The hold has no timeout. Kafka keeps `flows-raw` for 48 h, so **act within 48 h**, less any lag the partition already had when the hold began: after that, records Kafka deletes unread are lost. The time actually left is the retention headroom in the alerts below. `SanzuKafkaRetentionHeadroomLow` and `SanzuKafkaRetentionHeadroomCritical` are the second signal.

1. **From about 30 s, then every 5 minutes,** Connect's log has the WARN `claim is waiting`, with `reason` (for a replica it starts with
   `visibility:`), `partition`, `day`, `shard`, `token`, `waiting`, and, when known, `silent_replicas` (the hosts that did not answer) and
   `blocking_parts` (`<part> (listed by <replica>)`, Keeper's replica names). This is all you see in the first hour, including when the
   warning and critical alerts first fire.
2. **At `sink.visibilityTimeout`** (60 min) a claim that keeps waiting also logs one ERROR per claim, `claim holding past the visibility timeout: ...`,
   with the same names and `held`. The WARN goes on. A claim that waits only because the server logs cannot say whether its INSERT created a
   part has no such ERROR: it logs `claim holds: the server logs cannot say ...`.
3. **Bring the replica back** (start it, fix its disk or network). The sink resumes by itself. This loses nothing.
4. **Only if the replica cannot come back (a server lost for good),** follow [A ClickHouse server is lost for good](#a-clickhouse-server-is-lost-for-good): stop Connect, `SYSTEM DROP REPLICA` on the seven replicated tables, raise the generation with `--dropped-replica`, set the consumer group back, start Connect, verify, rebuild the rollups.

   **Rows that existed only on the dropped replica and whose offsets Kafka had already committed do not come back by themselves.** `flows-raw`
   still has them for 48 h: the procedure sets the consumer group back so that they are read again. Rows not yet committed are read
   again in any case. Normally only the last seconds of unreplicated parts exist on one replica alone; in a test that had stopped
   replication on purpose, 353,315 IDs existed only on the dropped replica and 223,215 of them were lost.

   Dropping the replica alone, without the raise, also releases the visibility hold by itself, with no restart, even though `system.clusters` still lists the host: once every replica Keeper
   still knows has answered, the sink treats the unknown one as dropped (in a test the survivor's replication queue cleared 11 s after the drop, the partitions drained in about 106 s, and there were 0 duplicates). **That is not the recommended way:** if the dropped replica held the only copy of a unit, the unit number can be used again; the sink normally holds (`unit_missing`), but if the only log entry left is a failed INSERT, or none, it goes on and a rollup can be wrong.

### `unit_missing` holds

**Exactly-once delivery mode only.**

`reason="unit_missing"`: the claim's cell (one Kafka partition, one day, one shard) holds fewer committed units than the sink knows it wrote (a hole in the units of the current generation, which must be exactly 1..N, shows with the same reason). The sink knows what it wrote from its own OKs in this process, and the highest index of the generation that `system.query_log` shows as a finished INSERT on this shard. The sink never reuses an index it knows was used and never takes the smallest unused one, so it holds, with no timeout, and `SanzuSinkPartitionBlocked` fires. Nothing is stored twice and nothing is lost within Kafka's retention (48 h).

**Typical cause.** Raw rows were deleted (a whole unit goes with them) and the generation was not raised before Connect replayed, or a replica that held the only copy of a unit was dropped (`SYSTEM DROP REPLICA`) or lost. **Fix.** Follow [the procedure](#deleting-raw-rows-and-replaying-them-backfill) for the affected hours, from step 1; its step 4 is the raise (`clickhouse/raise_generation.sh`). After a server is lost for good, follow [A ClickHouse server is lost for good](#a-clickhouse-server-is-lost-for-good): the raise then uses `--dropped-replica HOST` (without it, the script ends with exit 5 while `system.clusters` still lists the server). A claim also waits, without sending anything, until the new generation's `usable_from` has passed (15 minutes after the raise).

A silent replica does not make a hole by itself: the sink logs a WARN, counts it and reads again later.

**After a Connect restart**, the first claim per (day, shard) reads `system.query_log` in slices; the hold reason is `unit_history` (see [`unit_history` holds](#unit_history-holds) for the figures). The first read after a start goes back to the start of the day minus 24 h, or to the time from which the current generation may be used (`usable_from`) minus 1 minute, whichever is later. The gauge and the alert times are in that section. A failing slice does not restart it, so a real fault still alerts. **Keep raw for at least 108 hours (4.5 days)**: with a shorter DELETE TTL expiring parts leave holes in units 1..N that hold a cell, so ingest can stall (reason `unit_missing`; fix the TTL and raise the generation); Connect warns at start-up, `INGEST CAN STALL: raw's DELETE TTL is too short`. Rows older than max(TTL - 48 h, 60 h) go to the DLQ as `expired` (`sanzu_sink_expired_rows_total`).

### `unit_history` holds

`reason="unit_history"`: after a Connect start the sink reads which units earlier INSERTs used from `system.query_log`, before its first claim of each (day, shard).

- **How long it takes.** The first read after a start goes back to the start of the day minus 24 h, or to the time from which the current generation may be used (`usable_from`) minus 1 minute, whichever is later. **Measured** with a synthetic log (48 h, 40.4 million rows, 117 INSERTs per second in total) on one server with a 4 GB memory limit on a heavily loaded host (load 48 to 53 on 16 CPUs): 1 shard 12.5 s; 2 shards at the same time 15 to 16 s; 4 shards 22 to 32 s; the longest single query took 3.2 s. **Scaled, not measured:** if each shard has 117 INSERTs per second and one server logs them all, 2 shards about 32 s and 4 shards 90 to 130 s. **On real stacks** the hold after a Connect restart lasted 1.0 s at most (1 and 2 shards), but with logs of only a few thousand rows; no real log of the size above was measured. It is a pause after a start; no data is wrong.
- **The dependency.** The read asks the servers of all shards. A server of another shard that answers but reads its `system.query_log` slowly delays this shard's first claims.
- **The alert** is `SanzuSinkPartitionBlocked` (the alert's text names `unit_history` while that is the reason): a warning when the gauge passes 120 s, critical when it passes 900 s (each with `for: 1m`). The hold gauge restarts after each slice only while the slices of one read have taken less than 5 minutes in all; after that it counts on, also when every slice succeeds, until the read is finished. So `SanzuSinkPartitionBlocked` (reason `unit_history`) gives its warning about 8 minutes after such a read starts and goes critical about 21 minutes after: 5 minutes plus the rule's threshold (120 s warning, 900 s critical) plus its `for: 1m` (computed from the code and the rule in `prometheus/rules/sanzu-alerts.yaml`, not measured). Once per read the Connect log has a WARN, "sink: reading the INSERT history (system.query_log) takes long; the claims of the shard wait for it", with `reading_for`, `still_to_read` and `slice`. The same holds when a server that was silent answers again and the sink reads what it missed (up to 48 h back); such reads had no gauge before. If the claim is already held for another reason, that reason and its time stay. Only the partition whose claim does the reading shows the gauge; the other partitions of the shard wait for the same read without one.
- **What to do.** Find the slow server: `system.processes` on each server, or the `system.query_log` of `sanzu_ingest` for its queries on `system.query_log`. Then look at that server's disk and at the size of its `system.query_log`.

## SanzuSinkUnverified

**Exactly-once delivery mode only.** Critical, no `for`.

**Limit: counts in the last seconds before Connect ends are never read** (from the code and the rules, not tested live). Prometheus reads the counters every 15 s on Docker (`prometheus/prometheus.yaml`) and every 30 s with the chart's default (`monitoring.serviceMonitors.interval`), so what Connect counts just before it ends raises no alert. That holds for a kill and also for an orderly stop, because the sink checks its own last INSERTs while it stops (3 s at most). What remains is the WARN line with `verify_rollups` in Connect's log, and the comparison `rollup_reconcile` (`SanzuRollupMismatch`), which does not depend on Connect. So after every stop that was not planned, look for that WARN line in the log of the ended Connect, or run `clickhouse/verify_rollups.sh` for those hours. On Kubernetes the old pod's log goes with the pod unless it is collected (`kubectl logs --previous` helps only after a restart in the same pod). The same holds for [SanzuSinkRollupsUnchecked](#sanzusinkrollupsunchecked).

The expression (from `prometheus/rules/sanzu-alerts.yaml`):

```
sum by (instance) (
  increase(sanzu_sink_rollups_unverified_total{job="connect"}[30m]) > 0
  or
  (
    ((sanzu_sink_rollups_unverified_total{job="connect"} unless sanzu_sink_rollups_unverified_total{job="connect"} offset 30m)
      and on (instance) (up{job="connect"} offset 30m == 1)) + 0
  )
  or
  ((sanzu_sink_rollups_unverified_total{job="connect"} and on (instance) (time() - process_start_time_seconds{job="connect"} < 1800)) + 0)
) > 0
```

It also counts the first counts of a fresh process (the counter exists at 0 from the start, and a first count alerts), and it clears 30 minutes after the count, or 30 minutes after the process started if it was counted before the first scrape. An old count seen again after a scrape gap does not fire it. It is about rollups only, and the `kind` label is always `rollups` (from the alert rules).

**Meaning.** An INSERT stored rows in raw but the sink could not repeat it identically until ClickHouse acknowledged it within `sink.identicalRetryTimeout` (10 min by default), so a rollup (`flows_1m`, `flows_5m`, `flows_1h`) may be short of rows that raw holds (`sanzu_sink_rollups_unverified_total`).

**Impact on accuracy.** Raw is right and a rollup may understate. It is not silent for the cases the sink counts: this alert is the sink saying so. It is still silent for residual (i) in [delivery.md](delivery.md) (no process that took over asks for the claim within 10 minutes after a hard stop), where the sink neither heals nor counts; `SanzuRollupMismatch` is the only signal there.

**Check.** `SanzuRollupMismatch` reports it within about 30 minutes; see its entry below.

**Expected after a long Keeper outage** (measured live: 11 and 10 counts after two outages of 12 minutes, reason `gave_up`, and every rollup was exact): the INSERTs ended with their time limit, so the sink cannot vouch for them. Run `clickhouse/verify_rollups.sh` for the hours that the WARN names; if it ends with 0, there is nothing to do.

**Panels.** *Pipeline health*, row *Exactly-once delivery*.

**Act.** Rebuild the rollups of those hours from raw ([rollups.md](rollups.md#rebuild-a-rollup-from-raw); Connect is stopped for it: [the rule](rollups.md#connect-during-a-rebuild-exactly-once-mode)); raw is right.

## Rollup heals and unverified rollups (`sanzu_sink_rollup_heals_total`, `sanzu_sink_rollups_unverified_total`)

**Exactly-once delivery mode only.** No separate alert: `rollups_unverified` raises `SanzuSinkUnverified` (above), a WARN is logged for each case, and `rollup_heals_total{result}` says what happened.

**Meaning.** After a hard stop (SIGKILL, crash, or a grace period that ran out) during an INSERT whose outcome was unknown, ClickHouse may have committed the raw part while the push to the three rollups died with the query. The next owner of the partition finds rows stored that it did not send. If the part is younger than `identicalRetryTimeout` (10 min) it recovers the original INSERT from `system.query_log` and `system.part_log` and sends it again identically, when it can prove the exact row set.

| `result` | Meaning | Rollups |
|---|---|---|
| `mv_ok` | the creating INSERT's rollup parts are all in `system.part_log` (`flows_1m_local`, `flows_5m_local`, `flows_1h_local`, option `rollup_tables`; the two sketches (`flows_distinct_5m_local`, `flows_distinct_1h_local`) are required too, and the parts may come from any INSERT with the same token, not only the creating query id): the pushes happened, nothing was short | exact; nothing counted |
| `healed` | the identical INSERT was re-sent; the starved rollup received it | exact |
| `old_generation` | the part belongs to an older generation (before a raise) and is younger than `identical_retry_timeout` (10 min), and its materialized-view pushes are not logged as OK. It is never re-sent (after a raise its records may be gone from one table and not another). Incomplete logs count as `no_log` instead; parts whose pushes are logged OK are skipped. Check the hours with `clickhouse/verify_rollups.sh` and rebuild them from raw if it reports a shortfall ([rule for Connect](rollups.md#connect-during-a-rebuild-exactly-once-mode)) | short, counted (`sanzu_sink_rollups_unverified_total` +1, `SanzuSinkUnverified` fires) |
| `no_log` | `system.query_log` / `system.part_log` has no entry, is disabled, or `sanzu_ingest` cannot read it (a read that fails is retried, and counted as `no_log` after 3 failures). Also a part (or a merge or mutation source) that no replica logged creating and that Keeper's deduplication records do not prove older than 10 minutes (one of its blocks belongs to an INSERT committed in the last 12 minutes, or the records do not reach back 12 minutes, as for a new table): its INSERT may be young but unlogged (the inserting replica crashed before its log flush, or is down). A raw part that has no `part_log` row of its own is judged once per process, by its rows, not once per claim; if no logged INSERT had exactly these rows it counts as unchecked (`sanzu_sink_rollups_unchecked_total`), not as `no_log` | may be short, counted |
| `merged` | the part was merged before migration 0205 (a merged part heals exactly through `_block_number` since then), or its rows were deleted | may be short, counted |
| `not_in_claim` | the original INSERT held rows the new owner does not hold (rows already acknowledged); counted, never sent | may be short, counted |
| `other_insert` | in a hand-over, two INSERTs with one token and different rows met: in flight at the same moment, or one sent on a lookup from just before the other's commit (a retry is not sent once raw shows the other writer's rows): raw keeps one, at least one rollup table the other. The sink counts it (also +1 in `sanzu_sink_rollups_unverified_total`), with the table and the hours in the WARN. Nothing repairs it. | may be short or over, counted |
| `foreign_token`, `rowset_mismatch` | the token is not the sink's, or the rows are not exactly the INSERT's (a block number used twice, as after a re-created table, counts here) | may be short, counted |
| `insert_failed` | the re-send failed | may be short, counted |

**Impact on accuracy.** Raw is right in every case. Only the rows of a counted case can be missing from `flows_1m`, `flows_5m`, `flows_1h`. It is also uncounted if Connect stays down for more than 10 minutes after the hard stop.

**Check.** Every unverified count has one WARN with the attribute `verify_rollups`, ready to paste: `--from '...' --to '...'`. For `other_insert` it names the whole day, because the other INSERT's rows are not known. `verify_rollups.sh` refuses a `--to` that has not ended, so for the current day set `--to` to the last full hour. A token that could not be checked at all is counted apart: [SanzuSinkRollupsUnchecked](#sanzusinkrollupsunchecked). `rate(sanzu_sink_rollup_heals_total[1h])` by `result`; `mv_ok` and `healed` are fine. For any other result, `SanzuRollupMismatch` reports the affected hours about 30 minutes after the hour ends. For `no_log`: `SELECT count() FROM system.query_log` and `system.part_log` as `sanzu_ingest` (both tables must exist, be enabled, and be granted to it by column, `event_date` of `part_log` included: `users.xml`, or `chi.yaml` in the chart).

**After a ClickHouse crash or a node drain: counted, often not short.** A crashed replica loses the part_log and query_log rows it had not flushed.
A drained node takes its replica's logs away until the replica is back. If the Connect that wrote to this replica was on the same node, its successor
cannot read the proof and counts the last INSERTs before the drain (measured on Kubernetes, 0.2.0: 2 counted `no_log`, 8 unchecked, so
`SanzuSinkUnverified` and `SanzuSinkRollupsUnchecked` both fired; 0 rows short). Run `clickhouse/verify_rollups.sh` for the hours once they have ended: exit 0 means nothing to do.
For about 12 minutes afterwards (`identical_retry_timeout` + 2 min; the alert then stays up to 30 minutes) a heal that meets parts committed shortly before the crash cannot prove their rollup pushes and counts them
(`no_log`, `not_in_claim`), and `SanzuSinkUnverified` (`kind="rollups"`) fires, even when the rollups are right (measured in the fault
tests on d278311: 1 and 0 counted, 0 rows short, by `connect-kill` 80 and 53 s after a SIGKILL of a replica; 11 and 19 under the
earlier rule of 68fe3db). The sink cannot tell these apart from a real shortfall;
the reconciliation can. **Confirm:** wait until `SanzuRollupMismatch` has evaluated the hours concerned (about 30 minutes after each
hour ends), or run `SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv` on every replica and read the newest rows of `sanzu.rollup_reconcile`
for those hours. No difference: nothing was short, nothing to do. A difference: follow `SanzuRollupMismatch`. A replica that
catches up after downtime, is added, or re-fetches a broken part does not count when the parts it fetches were committed more than 12
minutes ago (Keeper's deduplication records show it); unit-tested; under faults, `connect-kill` right after a ClickHouse SIGKILL counted 0 and 1 where the earlier rule counted 27 and 33 (benchmarks/insert-faults.md).

**Act.** `mv_ok`: nothing; it is normal, and a high `mv_ok` count after a hard kill is expected. `healed`: nothing. `not_in_claim`: check the reconciliation (`SanzuRollupMismatch`); if it reports a difference for the hour, run the provenance audit and rebuild the hour from raw. Anything else: wait for `SanzuRollupMismatch`, run the provenance audit ([schema.md](schema.md#audit)); if raw is clean, [rebuild](rollups.md#rebuild-a-rollup-from-raw) the hours. For `no_log`, fix the logs or grants first, or every hard stop leaves a counted gap. A stop must be graceful where possible: Connect's `shutdown_timeout` is 45 s and the stop grace period 60 s (compose `stop_grace_period`, Helm `terminationGracePeriodSeconds`); do not shorten them. Connect refuses to start (config error) if the deduplication window in seconds is below twice `identicalRetryTimeout`.

## SanzuSinkRollupsUnchecked

**Exactly-once delivery mode only.** Warning, no `for`.

The expression (from `prometheus/rules/sanzu-alerts.yaml`):

```
sum by (instance) (
  increase(sanzu_sink_rollups_unchecked_total{job="connect"}[30m]) > 0
  or
  (
    (sanzu_sink_rollups_unchecked_total{job="connect"} unless sanzu_sink_rollups_unchecked_total{job="connect"} offset 30m)
    and on (instance) (up{job="connect"} offset 30m == 1)
  ) + 0
  or
  (sanzu_sink_rollups_unchecked_total{job="connect"} and on (instance) (time() - process_start_time_seconds{job="connect"} < 1800)) + 0
) > 0
```

**Meaning.** Not known, not wrong: for an INSERT the server logs do not say whether the rollups (`flows_1m`, `flows_5m`, `flows_1h`) and the two distinct-address tables hold the same rows as raw. Inserting goes on. A single count fires, the first of a process too: a ClickHouse server that died after it stored the rows in raw and before it pushed them to the rollups, and lost its log, shows only here, as one short burst about 10 minutes after the crash. The alert clears by itself about 30 minutes after the last count; clearing does not mean the hours were checked.

**When it is counted.** A server that is down for more than 10 minutes raises it for the INSERTs on its shard. A token also counts when a server of the shard restarted in the period, or when its `query_log` or `part_log` does not reach back far enough and only the logs of the other INSERT could have told. It does not rise only after those 10 minutes: the heal counts at once when a claim finds rows stored by another process and the logs cannot exclude another INSERT's rows, for example while a replica is silent or within about 1 h 20 min after a ClickHouse restart (2 x `identical_retry_timeout` + 1 h). The metric has no label; the reason is in the WARN.

**Once, right after the upgrade of a cluster that ran the pre-release exactly-once sink: expected.** The query ids of the old version do not say which rows an INSERT carried, so the sink cannot prove that the rollups of its last INSERTs are right.

**Act.** Take the hours from the WARN's attribute `compare` (`--from '...' --to '...'`; `--to` must have ended) and run `clickhouse/verify_rollups.sh`. [Rebuild](rollups.md#rebuild-a-rollup-from-raw) what differs from raw; the two distinct-address tables have [their own rebuild](rollups.md#rebuild-a-distinct-address-sketch-from-raw). One WARN names no hours, "too many wait for the server logs": take the time from that line.

**If it keeps rising:** a ClickHouse replica does not answer, or `system.query_log` and `system.part_log` are off, kept too short, or not readable by `sanzu_ingest`. After a ClickHouse restart, counts can go on for about 1 h 20 min.

## SanzuSinkConfigError

**Exactly-once delivery mode only.** Critical, immediate.

**Meaning.** The sink got a configuration-class error from ClickHouse: not enough privileges (497), a bad or missing table (170, 60), an unknown database (81), authentication (516), or a wrong user or password (192, 194). It keeps retrying and the Connect pod stays not ready; the partitions it touches show `reason="config"` in `SanzuSinkPartitionBlocked`.

**Impact on accuracy.** None while it holds, as for a blocked partition: delayed now, lost at retention (48 h).

**Check.** The Connect log line with `class=config` has ClickHouse's message. Compare `sanzu_ingest`'s grants with `clickhouse/config/server/users.d/sanzu-users.xml`: the sink needs `REMOTE` (shown as `READ ON REMOTE`) and `SELECT` on a few system tables, beyond `INSERT, SELECT ON sanzu.*` ([schema.md](schema.md#exactly-once-delivery-what-it-needs-from-the-schema)). A missing migration after an upgrade also stops the sink: without the column `sanzu_unit` or the projection `prov_units` it refuses to start and names migration 0215; a missing 0204 looks like a missing table or function. It also refuses to start without `SELECT(error)` on `system.part_log` or `SELECT(event_time)` on `system.query_log`: the sink needs `error` on `system.part_log` and `event_time` on `system.query_log`; the chart and compose grant both, a custom user needs them. It also does not start when the profile forbids a setting that every INSERT carries (the error names it), or when a server has no `system.query_log` or `system.part_log` ([the settings and the logs](delivery.md#conditions)).

**Panels.** *Exactly-once delivery* row.

**Act.** Fix the grant, run the migration, or correct the credentials in the Connect environment (`CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, the cluster name). The sink resumes by itself.

### Connect does not start: settings or logs

| Connect's log says | What to do |
|---|---|
| `does not accept a setting that every INSERT must carry` | The error names the setting, the server and the user, and lists the values. In `users.xml` on that server, remove the constraint or `readonly` for this setting, or lock it at the value in the list. Connect tries again by itself |
| only ClickHouse's `Setting ... should not be changed` | `log_queries_min_query_duration_ms` and `max_execution_time` must not be locked at any value, because the sink's reads send other values than its INSERTs. Remove the constraint |
| `there is no system.query_log on <server>` (or `part_log`), after 30 s | Put the section back into the server's configuration (`clickhouse/config/server/config.d/sanzu.xml` has both). Restart ClickHouse if it does not take the change by itself. On a server that has just started: wait, it ends by itself |
| WARN `nothing was written in the last 10m0s to ...` | Connect runs. Check that the log's section is still in the configuration, its flush interval, and the disk. Put it right soon: without the log, rows can be lost or a partition can stop |
| WARN `internal_replication is false` (shards with two or more replicas) | Set it to `true` in `remote_servers`. The chart ships `true`. In a test with `false` raw was right; for the rollups it is not shown |

## Deleting raw rows and replaying them (backfill)

**Exactly-once delivery mode only.**

For replacing bad data of a recent day from Kafka, and also after restoring from a backup or losing a replica. The records must still be in `flows-raw` (48 hours). The sink never reuses a unit index it knows was used: the token and the rows carry a **generation** that every lookup reads from ClickHouse (`sanzu.sink_generation`), and an operator raises it after any manual change to raw or a rollup. Without the raise the sink usually holds (`unit_missing`) rather than guess. **Never delete rows from raw, or drop a partition, without raising the generation afterwards.** Not always a hold: if the deleted rows came from an INSERT that failed after raw had stored them, and Connect died before it could confirm them, the log shows only a failed INSERT, and the sink uses the unit number again. Raw stays right; a rollup can be too high or too low for those rows. Then run `clickhouse/verify_rollups.sh` for those hours and [rebuild](rollups.md#rebuild-a-rollup-from-raw) what differs; `SanzuRollupMismatch` also shows it after the hour has closed. A follow-up (not in 0.2.0) is proof from `system.part_log`; so far this was found in the simulator, and the log entries were seen on a real 2-shard server; it was not reproduced end to end.

Every command is run from the repo root. Write `--docker` as shown (add `--project NAME` if your Compose project is not the one in `./.env`), or put `--helm --namespace NS --release NAME` in its place. The example replaces the hour 12:00 to 13:00 of 2026-12-16; hours are whole hours in the ClickHouse server's time zone (UTC as shipped).

**The order matters: look first, delete second.** Step 2 tells you, while nothing is lost yet, whether Kafka can still give the rows back.

1. **Stop Connect**, and check that no DLQ replay runs.

   ```sh
   docker compose --env-file .env -f deploy/docker/compose.yaml stop connect     # Docker
   kubectl -n NS scale deploy/RELEASE-connect --replicas=0                       # Kubernetes
   ```

2. **See the plan.** It changes nothing.

   ```sh
   clickhouse/replay_offsets.sh --docker --from '2026-12-16 12:00'
   ```

   `--from` is the first hour you will delete. **Go on only with exit status 0.** With 4, do not delete this hour: see [when a script refuses](#when-replay_offsetssh-refuses).
3. **Delete the whole hours from raw and from all five view targets.** The replay runs the materialized views again, so rows left in one of them are counted twice. In `clickhouse-client` as the admin user, with your hours:

   ```sql
   SELECT hostName(), query_id FROM clusterAllReplicas('{cluster}', system.processes) WHERE initial_user = 'sanzu_ingest' AND query_kind = 'Insert';  -- must be empty
   ALTER TABLE sanzu.flows_local             ON CLUSTER '{cluster}' DELETE WHERE time_received >= '2026-12-16 12:00:00' AND time_received < '2026-12-16 13:00:00' SETTINGS mutations_sync = 2;
   ALTER TABLE sanzu.flows_1m_local          ON CLUSTER '{cluster}' DELETE WHERE time_received >= '2026-12-16 12:00:00' AND time_received < '2026-12-16 13:00:00' SETTINGS mutations_sync = 2;
   ALTER TABLE sanzu.flows_5m_local          ON CLUSTER '{cluster}' DELETE WHERE time_received >= '2026-12-16 12:00:00' AND time_received < '2026-12-16 13:00:00' SETTINGS mutations_sync = 2;
   ALTER TABLE sanzu.flows_1h_local          ON CLUSTER '{cluster}' DELETE WHERE time_received >= '2026-12-16 12:00:00' AND time_received < '2026-12-16 13:00:00' SETTINGS mutations_sync = 2;
   ALTER TABLE sanzu.flows_distinct_5m_local ON CLUSTER '{cluster}' DELETE WHERE time_received >= '2026-12-16 12:00:00' AND time_received < '2026-12-16 13:00:00' SETTINGS mutations_sync = 2;
   ALTER TABLE sanzu.flows_distinct_1h_local ON CLUSTER '{cluster}' DELETE WHERE time_received >= '2026-12-16 12:00:00' AND time_received < '2026-12-16 13:00:00' SETTINGS mutations_sync = 2;
   ```

4. **Raise the generation.** Go on only with exit status 0, and write down the number it prints. With 6, do not start Connect: repair the replica and run it again. ([What it checks](#what-raise_generationsh-checks))

   ```sh
   clickhouse/raise_generation.sh --docker --reason 'bad data 2026-12-16 12:00, to be replayed'
   ```

5. **Set the consumer group back.** The same command as in step 2, with `--apply`. Go on only with exit status 0.

   ```sh
   clickhouse/replay_offsets.sh --docker --from '2026-12-16 12:00' --apply
   ```

   **Never use `kafka-consumer-groups.sh --reset-offsets --to-datetime` for this.** It also moves a partition that lags *forward*, over records nobody has read, and they are lost without any alert. The script never moves a partition forward. In our live test a reset by hand lost 20,010 records: 17,670 of the deleted hour and 2,340 of a partition that lagged.
6. **Start Connect** (`docker compose ... start connect`, or `kubectl -n NS scale deploy/RELEASE-connect --replicas=N`). It holds for 15 minutes after the raise, then reads. If a replica was rebuilt or restored, run `clickhouse/raise_generation.sh --docker --check` **before** this step and start only if it passes ([why](#after-a-crash-a-power-failure-a-restore-or-a-replica-rebuild)).
7. **Wait until the replay is through.** Repeat this until it says `PAST` (exit status 0); 1 means not yet. `--to` is the end of the last deleted hour.

   ```sh
   clickhouse/replay_offsets.sh --docker --caught-up --from '2026-12-16 12:00' --to '2026-12-16 13:00'
   ```

   It is the test for "lag 0" that also works while new flows arrive. It can say `PAST` 30 minutes after the last hour ended at the earliest. Do not run step 8 before: an hour that is still empty on both sides looks equal.
8. **Run both checks.** They answer different questions, and neither replaces the other. In the same test `verify_rollups.sh` reported no difference after that loss, because raw and the rollups were short alike; only the audit found it.

   *Raw against Kafka: is a record missing, or stored twice?* Start **one hour before** the first deleted hour: the audit cannot see what is missing before the first row of its window. Leave out `--to`.

   ```sh
   clickhouse/audit/provenance.py --docker --from 2026-12-16T11:00:00Z     # UTC
   ```

   *The rollups against raw:*

   ```sh
   clickhouse/verify_rollups.sh --docker --from '2026-12-16 12:00' --to '2026-12-16 13:00'
   ```

   **The hours that `raise_generation.sh` prints do not cover rows that were deleted or lost with a server:** they are those of the last rows Connect stored before the stop. Check the hours you deleted as well, in addition to the printed ones.

   Done when both end with 0.
   - **Audit 1, `unexplained`:** records are missing. Their rows may lie before the hour you gave: repeat steps 1, 2, 5, 6, 7 and 8 with an earlier `--from`; nothing needs to be deleted for that.
   - **Audit 1, `duplicate_rows`:** [SanzuProvenanceDuplicates](#sanzuprovenanceduplicates).
   - **`verify_rollups.sh` 1:** first get the audit to 0, then [rebuild](rollups.md#rebuild-a-rollup-from-raw) the hours and tables it names. The two distinct-address sketches (`flows_distinct_5m`, `flows_distinct_1h`) have [their own rebuild](rollups.md#rebuild-a-distinct-address-sketch-from-raw) (run in a single-server test, not on a replicated cluster). Rebuild only with Connect stopped: stop Connect, rebuild, raise the generation, start Connect. **4:** nothing differs, but the hours it names have no row at all. If flows came in those hours, the replay is not through or did not work: go back to step 7. **5:** it could not check; it says why.

**The audit on Kubernetes** reads no Kafka offsets by itself. Let the script write them, and give the audit a way to a ClickHouse pod:

```sh
clickhouse/replay_offsets.sh --helm --namespace NS --release NAME --caught-up --from '2026-12-16 12:00' --to '2026-12-16 13:00' |
  awk 'NR > 1 && $2 != "-" {print $1, $2}' > committed.txt
kubectl -n NS port-forward pod/CLICKHOUSE-POD 18123:8123 &
export CLICKHOUSE_URL=http://127.0.0.1:18123 CLICKHOUSE_USER=sanzu_admin
export CLICKHOUSE_PASSWORD="$(kubectl -n NS get secret NAME-clickhouse-users -o 'jsonpath={.data.admin-password}' | base64 -d)"
clickhouse/audit/provenance.py --committed committed.txt --from 2026-12-16T11:00:00Z
```

Without `--dlq-headers` it counts dead-lettered records as `unexplained`: [how to pass them](schema.md#audit).

### When `replay_offsets.sh` refuses

Nothing was changed with 1 to 5. `--help` has the details.

| Exit | What it means | What to do |
|---|---|---|
| 1 | `--caught-up` only: not yet | The message says what is missing. Run it again later. If a partition does not move, look at [SanzuSinkPartitionBlocked](#sanzusinkpartitionblocked) |
| 2 | Usage: for example not a whole hour | Correct the command |
| 3 | Connect, a DLQ replay or another member of the group runs | Stop it. After a killed Connect a member stays for about a minute: wait, run it again |
| 4 | A record that is needed is gone from Kafka (48 h), or Kafka cannot show that it has all of them | **Not deleted yet:** do not delete this hour. Try a later `--from`, and delete only from there. If the message says **"never read"**, that partition lost records before Connect got to them: every `--from` ends with 4, and nothing brings those back; with `--accept-deleted` the replay goes on without them. **Already deleted or lost:** add `--accept-deleted` to get back what Kafka still has; the rest is lost |
| 5 | It could not check: a partition has no leader, the group does not exist, no access | Repair what it names, run it again |
| 6 | The reset was sent, but the offsets are not the ones asked for | **Do not start Connect.** Run the same command again |

It looks 10 minutes before the hour (`--margin-minutes`), in case the collector's clock was set back. A partition that has only been quiet is no reason for a 4 while the hour is younger than the topic's retention (at most 48 h are counted). Rows that are still in raw are found there and not stored again, so an offset that is too early costs time only. Tested against doubles of `docker`, `kubectl` and the Kafka tools; not yet run against a live Kafka.

### What `raise_generation.sh` checks

`--reason` is stored in the table. It inserts a row into `sanzu.sink_generation` with `gen = greatest(now, max(gen) + 1)` (the unix time of the raise, so a restored backup cannot lead to an old value being used again) and `usable_from = now + --wait-minutes` (default 15, 0 to 1440). The 15 minutes cover a send of the old generation that is still in flight (30 s lookup age, up to 10 minutes of identical retries, 30 s INSERT) and leave no part young enough to be healed. It refuses to raise unless Connect and the DLQ replay are at 0, every replica answers, none of seven replicated tables (`flows_local`, `flows_1m_local`, `flows_5m_local`, `flows_1h_local`, `flows_distinct_5m_local`, `flows_distinct_1h_local`, `sink_generation`; not `schema_migrations`) is read-only on it and none runs an INSERT by `sanzu_ingest` (a read-only table ends it, and `--check`, with exit 5, naming server and tables), and it waits (`--confirm-seconds`, default 60) until every replica shows the new generation. `--check` runs the checks and raises nothing. The only line on stdout is the new generation. Exit status: 0 raised and shown everywhere; 2 usage or a missing tool; 3 Connect or a DLQ replay is not at 0 (nothing raised); 4 an INSERT by `sanzu_ingest` is running (nothing raised); 5 a check could not be made (nothing raised); **6 the INSERT was sent but not every replica is known to show it: do not start Connect; repair the replica and run it again** (one more raise does no harm).

The raise also goes above the highest generation found in raw. If the script warns that raw could not be read, run `clickhouse/raise_generation.sh --check` again once raw can be read. The raise and `--check` also compare the servers' clocks: more than 5 s apart they warn, more than 60 s apart they stop with exit 5 and nothing is raised. Fix the clocks (NTP) first. If it warns that reading the clocks took long, a server answered slowly and the clocks could not be compared exactly: run `--check` again when the servers are less busy.

The generation is normally the unix time of the raise. If an earlier raise was made while a server's clock ran ahead, later raises are that number + 1 until the clock has passed it, so the number then does not tell the time of the raise (the column `at` in `sanzu.sink_generation` does). This check is what prevents a generation from the future when the clocks differ from each other; it cannot notice that all of them are wrong together. A raw row with generation 4294967295, for example a corrupt one, makes every raise end with exit 5 until that row is deleted.

### What `verify_rollups.sh` compares

Read-only. Only hours that have ended and are not older than 6 days (`flows_1m` keeps 7). It compares, per replica, hour and exporter, raw against all five view targets: `flows_1m`, `flows_5m` and `flows_1h` exactly (flows, bytes, packets), and `flows_distinct_5m` and `flows_distinct_1h` by distinct source and destination addresses. A differing hour is compared again after `--recheck-seconds` (default 15), so an INSERT or part on its way to a replica is not reported. A line per difference goes to stdout (tab-separated: hour, replica, table, exporter, then raw minus table); it names the replicas that differ, not the shard: which servers form a shard is in `system.clusters` (columns `shard_num` and `host_name`); exit status 0 every hour compared on every replica and equal, 1 differences, 2 usage or a missing tool, 5 could not check (a replica does not answer, or an hour is still changing), 4 no difference, but hours of the range have no row at all, neither in raw nor in the five tables: it names them. Nothing was compared there; after a delete it means that the replay has not stored them (yet). A sketch shows only a shortfall, never a double (rows stored twice in it change nothing); a double in raw and in the rollups together, if raw AND they hold the same rows twice, shows nowhere here: only the provenance audit finds it ([schema.md](schema.md#audit)). Hours from before the sketch tables existed (an upgrade from 0.1.1) differ in the sketches by design. The alert is the slower fallback: it fires about 36-37 minutes after an hour ends (computed from the schedule, not observed; [timing](delivery.md#residuals)); older hours are first looked at up to 15 hours later and nothing is checked after 48-49 hours. After a lost replica, rebuild those hours from raw.

### When to raise, and when not

- **Raw rows deleted: always raise.** A GDPR-style delete too: it can remove a whole small unit.
- **Rollup rows deleted and not rebuilt**: raise.
- **A rollup rebuilt from raw** ([rollups.md](rollups.md#rebuild-a-rollup-from-raw)): always with Connect stopped, then raise.

**Do not touch Keeper's deduplication records or `replicated_deduplication_window`.** Never clear the records, and never change the window on these tables while Connect runs, nor on one table and not the others: each table deduplicates only against its own records, and a raw block that is deduplicated still pushes its materialized views, so tables holding different records can double-count or shorten the rollups. The generation, not Keeper's records, is what makes a replay safe after Keeper lost its data or was restored from an old snapshot: raise it, with Connect stopped first ([order](#sanzuclickhousereplicareadonly)). Rows stored twice before the raise show in [SanzuProvenanceDuplicates](#sanzuprovenanceduplicates) for the closed hour, not in `SanzuRollupMismatch`.

**What can still go wrong** (the design's table; none of it is verified here):

| Case | Result | How it shows |
|---|---|---|
| Raise forgotten; whole units deleted by any command, at any age | The sink usually holds before any send; not if the deleted rows came from an INSERT that failed after raw stored them and Connect died before confirming them (then the unit number is used again; a rollup can be too high or too low) | `unit_missing`, `SanzuSinkPartitionBlocked`; otherwise `SanzuRollupMismatch` |
| Same, but no answering server logged the unit's INSERT (the sink reads the INSERT history of every server of the cluster; an INSERT is logged where it was sent and where it was stored), after `DROP PARTITION` or `DROP REPLICA` without a raise | A reused index can leave rollups short, or over if raw still holds the unit's dedup record while the rollups do not | `SanzuRollupMismatch` flags both for 1m/5m/1h, the distinct sketches only a shortfall |
| Power loss or a host crash (not a process kill) | A part that only the crashed replica held, written shortly before the crash, can be lost although its INSERT was acknowledged (ClickHouse does not fsync parts by default). If its offsets were committed, the rows are missing from raw until you [read them again from Kafka](#after-a-crash-a-power-failure-a-restore-or-a-replica-rebuild) (within 48 h); if the sink delivers them again it may hold with `unit_missing` until you raise the generation. If all servers of a shard lost power, rows delivered again can in addition be stored twice in raw or counted twice in a rollup (simulator only; [what and how to check](delivery.md#residuals)). Rollups may have kept what raw lost: after a raise compare with `clickhouse/verify_rollups.sh` and rebuild those hours. A rollup can also hold a row **twice**, not only miss it (found in the simulator, 1 of 100 runs of one seed, never seen on a real server). It needs three things together: the rollup lost a part and its deduplication record with the disk, a late INSERT of an old Connect arrives under the same token, and that INSERT carries other rows. Raw stays exact. `clickhouse/verify_rollups.sh` shows it, and the rebuild repairs it. | `SanzuRollupMismatch` for 1m/5m/1h; `unit_missing` hold |
| Rows deleted from raw but not from the five view targets (any amount, whole units included), then a raise and a replay | Those rows are counted twice in the rollups (the documented procedure deletes from raw and all five view targets) | `SanzuRollupMismatch` only |
| `DROP REPLICA` loses a committed unit | Holds until a raise | `unit_missing` |
| A process frozen for more than 15 minutes between its age check and its send | Raw duplicate | `SanzuProvenanceDuplicates` |

So a visible hold is not absolute for undocumented deletes: only `SanzuRollupMismatch` sees some of them.

## After a crash, a power failure, a restore or a replica rebuild

Not tested end to end.

1. **Check the generation.** Run `clickhouse/raise_generation.sh --check` (`--docker [--project NAME]`, or `--helm --namespace NS --release NAME`); it raises nothing. Connect may stay up. After the **rebuild of a replica from an empty disk**, run it **before** you start Connect. It prints the generation that every replica holds.
   - **Exit 5** names its cause; the remedy differs:
     - *A replica does not answer* ("N replica(s) do not answer or lack the table"): bring it back first. If it is lost for good: [A ClickHouse server is lost for good](#a-clickhouse-server-is-lost-for-good) (the raise with `--dropped-replica HOST`), then run `--check` again. A raise is refused while a replica is down.
     - *The servers' clocks differ by at least N ms, over 60 s* ("the servers' clocks differ by at least N ms, over 60 s: ..."): fix the clocks (NTP) first, then run it again. With `--check` this comes before the refusal that Connect is running, so the exit status is 5, not 3.
     - *The replicas show different generations* ("the replicas show different generations. The highest is G; behind: ..."): look at `system.replicas` and `system.replication_queue` for `sanzu.sink_generation` on the replicas it names. Usually they catch up by themselves; run `--check` again. If one does not catch up: **stop Connect and raise again**.
     - *Raw holds flows of a higher generation than the table* ("raw flows hold units of generation R, but the table only shows G: a raise was lost"): **stop Connect and raise again** ([the procedure above](#deleting-raw-rows-and-replaying-them-backfill)).
     - *It could not read the generation in raw* ("cannot read the highest generation in raw ... on every replica"): find out why that replica does not answer the query, then run it again.
   - With Connect running and nothing wrong it prints the table (on stderr; `--check` prints nothing on stdout) and ends with **exit 3**: that is expected, because the script reports that Connect is not at 0.
2. **If all replicas agree, still compare the number with the one the last raise printed.** So write that number down at every raise.

3. **After a power failure or a host crash: are rows missing?** A server can lose rows it had confirmed. Kafka still has them for 48 h, so look now, with all servers up and Connect running:

   ```sh
   clickhouse/audit/provenance.py --docker --from 2026-12-16T10:00:00Z     # UTC; at least one hour before the failure
   ```

   (On Kubernetes: [how to run the audit](#deleting-raw-rows-and-replaying-them-backfill).) Exit status 0: nothing is missing; go to 4. Exit status 1 with `unexplained` offsets: **get them back, in this order.** Nothing is deleted here. Exit status 1 is also given for **duplicates** (the audit prints "duplicates per partition" with examples, and exit status 1 for duplicates, unexplained or reused offsets alike): rows stored twice after a power loss of all servers of a shard (simulator only, never seen on a real server). The way out would be the [delete-and-replay procedure](#deleting-raw-rows-and-replaying-them-backfill) for those hours within 48 h; **not run for this case.**
   1. Stop Connect. Check that no DLQ replay runs.
   2. `clickhouse/raise_generation.sh --docker --reason 'power failure 2026-12-16 11:20'`. Go on only with 0.
   3. `clickhouse/replay_offsets.sh --docker --from '2026-12-16 10:00'` shows the plan; the same with `--apply` sets the offsets. `--from` is the hour **before** the failure, or earlier: too early costs only time. Exit status 4: add `--accept-deleted` to get what Kafka still has ([all refusals](#when-replay_offsetssh-refuses)).
   4. Start Connect. It holds for 15 minutes.
   5. `clickhouse/replay_offsets.sh --docker --caught-up --from '2026-12-16 10:00' --to '2026-12-16 12:00'` until it says `PAST`.
   6. Run the audit again. Still `unexplained` offsets: repeat 1, 3, 4, 5 and 6 with an earlier `--from`.

   **The hours that `raise_generation.sh` prints do not cover rows that were deleted or lost with a server:** they are those of the last rows Connect stored before the stop. Name the hours around the failure yourself in step 4, in addition to the printed ones.
4. **Compare the rollups with raw, and rebuild what differs,** but only now: `clickhouse/verify_rollups.sh --docker --from '2026-12-16 10:00' --to '2026-12-16 12:00'`. After a replay a difference is **expected**: a rollup that had kept the rows got them a second time. [Rebuild](rollups.md#rebuild-a-rollup-from-raw) the hours and tables it names, then run it again until it ends with 0. Rebuild only with Connect stopped: stop Connect, rebuild, raise the generation, start Connect. Rebuilding **before** the replay would remove the rows from the rollups too, and the replay would then be the only way to get them back.

**Limit (the second case shown in the simulator, not on a real server; the rest reasoned, not tested).** A replica rebuilt from an empty disk shows the old generation until it has fetched the row. If every other replica is silent at that moment, a freshly started Connect could insert under the old generation, and a row of an INSERT in flight could be stored twice (reasoned, not tested). A second case: a day that was dropped or deleted, whose generation was raised, and that is **not yet replayed**, can then be written under the old generation, because no stored part of that day is left that would make the sink wait. Raw is right after a dropped partition; a rollup can come out short if it still holds the old token's deduplication record (reasoned, not shown). That the sink does not wait was shown in a simulator test (1 shard, 2 replicas); nothing of this was run on a real server. The conditions are the same: the rebuilt server has not fetched the row yet, every other server of every shard is silent, and Connect was freshly started. The guard: `clickhouse/raise_generation.sh --check` must pass before Connect starts. That is why the check comes before Connect starts.

## A ClickHouse server is lost for good

Live test passed once (2026-12-15, Docker stack, 2 shards x 2 replicas, `tests/sink_generation.sh` live with `DESTROY_REPLICA=1`, about 5.5 minutes): one server was removed with its volumes; the raise was refused without the flag, and with the flag until the seven printed DROP commands had run; then the raise and `verify_rollups.sh` went ahead without it; the server was rebuilt under its old name with an empty disk (with the loop that is now `clickhouse/rebuild_tables.sh`; the script itself has only run against doubles so far): 25 tables, the same rows as its peer, `--check` passed, flows arrived again. **Not shown live:** either script with `--helm` on a real cluster; a server that crashes hard (here it was stopped cleanly and Keeper released it at once; after a crash the DROP is refused for longer); the loss of the only copy of rows, the case the flag was made for (the peer had everything). For a server whose disk is gone or that cannot come back, and that may have held the only copy of a unit. Kafka keeps `flows-raw` for 48 h, **less the lag the partition already had**: these steps must be done inside that time, step 4 above all. Replacing the server, or removing it from the cluster configuration, can wait until after step 5.

1. **Stop Connect** (`docker compose ... stop connect`, or `kubectl -n NS scale deploy/RELEASE-connect --replicas=0`), and check that no DLQ replay runs.
2. **`SYSTEM DROP REPLICA` on a surviving replica of the same shard, for all seven replicated tables** (raw, the five view targets and `sanzu.sink_generation`). The name of the lost replica is its Keeper name `<r>` (the `{replica}` macro) for six of them, and **`<shard>-<r>`** (the `{shard}` macro, a hyphen, then `{replica}`) for `sanzu.sink_generation` (migration 0217). The eighth replicated table, `sanzu.schema_migrations`, is not in this list: `clickhouse/rebuild_tables.sh` removes its old entry when the server is replaced (step 6). If you never replace it, the entry stays; the sink does not read that table (from the code).

   ```sql
   SYSTEM DROP REPLICA '<r>' FROM TABLE sanzu.flows_local;
   SYSTEM DROP REPLICA '<r>' FROM TABLE sanzu.flows_1m_local;
   SYSTEM DROP REPLICA '<r>' FROM TABLE sanzu.flows_5m_local;
   SYSTEM DROP REPLICA '<r>' FROM TABLE sanzu.flows_1h_local;
   SYSTEM DROP REPLICA '<r>' FROM TABLE sanzu.flows_distinct_5m_local;
   SYSTEM DROP REPLICA '<r>' FROM TABLE sanzu.flows_distinct_1h_local;
   SYSTEM DROP REPLICA '<shard>-<r>' FROM TABLE sanzu.sink_generation;
   ```

   **Find `<shard>` on the surviving replica:** `SELECT getMacro('shard')` (and `SELECT getMacro('replica')` for the name of a server). Do not take it from `shard_num` in `system.clusters`: that starts at 1, and the macro may not (the Altinity operator probably counts shards from 0; not checked on a cluster). With a wrong name the command reports success and does nothing. If you run step 3 anyway, `clickhouse/raise_generation.sh` refuses while Keeper still lists the lost server and prints the `SYSTEM DROP REPLICA` commands that are missing (from the script's header, not run here); copy the names from there.

   ClickHouse refuses a DROP until Keeper has ended the lost server's session, so repeat it for a while (after a hard crash it is refused for longer than after a clean stop). Run each command on a surviving replica of the same shard: elsewhere, or with a wrong name, it reports success and does nothing.
3. **Raise the generation with the flag:** `clickhouse/raise_generation.sh --dropped-replica HOST --reason "..."` (`--docker [--project NAME]`, or `--helm --namespace NS --release NAME`), with `HOST` the lost server as `system.clusters` lists it; it can be given once, and also with `--check`. The script goes ahead without HOST only if all of these hold, and otherwise ends with **exit 5**, nothing raised, naming the one that fails: HOST is listed in `system.clusters` (if not: "not needed"); HOST does not answer (if it answers: run without the flag); every other listed server answers (only HOST may be missing); every server has the seven replicated tables; on every server the `{replica}` macro equals its name in `system.clusters` (so the name of HOST in Keeper is certain); at least one other server of HOST's shard is left; and Keeper no longer lists HOST for any of the seven tables. When it still does, the refusal prints the commands that are missing, "on SERVER: SYSTEM DROP REPLICA 'name' FROM TABLE sanzu.table", with the right name per table (`<shard>-<r>` for `sanzu.sink_generation`). Without the flag the refusal names the flag and this section; the flag is only for a server that is lost for good, and one that will come back: bring it back. The reason is stored with "(without HOST)" added. `HOST` is the name `system.clusters` lists, **without** the `-0` that the pod name adds on Kubernetes: on the lab cluster `{replica}` equals `host_name` on all four servers (read-only query, 2026-12-15), for example `chi-sanzu-sanzu-0-0`, while the pod is `chi-sanzu-sanzu-0-0-0`.
4. **Set the consumer group back, so that rows whose only copy died are read from Kafka again.** Connect is still stopped.

   ```sh
   clickhouse/replay_offsets.sh --docker --dropped-replica HOST --from '2026-12-16 10:00'            # the plan
   clickhouse/replay_offsets.sh --docker --dropped-replica HOST --from '2026-12-16 10:00' --apply    # go on only with 0
   ```

   `--from` is the hour **before** the server was lost. If its replication was behind (a full disk, `SanzuClickHouseReplicationLag`), take the hour before that began. When in doubt go back further: rows that are still in raw are not stored again, it costs only time. Exit status 4: part of it is gone from Kafka; run it with `--accept-deleted` to get back the rest. [All refusals](#when-replay_offsetssh-refuses).
5. **Start Connect, wait, then check, in this order.** It holds until `usable_from` (15 minutes after the raise). **The hours that `raise_generation.sh` prints do not cover rows that were deleted or lost with a server:** they are those of the last rows Connect stored before the stop. Use your own hours around the loss here, in addition to the printed ones.
   1. Wait until this says `PAST` (exit status 0). `--to` is the first full hour after the loss.

      ```sh
      clickhouse/replay_offsets.sh --docker --dropped-replica HOST --caught-up --from '2026-12-16 10:00' --to '2026-12-16 12:00'
      ```
   2. Raw against Kafka, from one hour before `--from`, in UTC. The audit asks `clickhouse-01`; only if that is the lost server, run the first line too.

      ```sh
      export CLICKHOUSE_URL=http://$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(docker compose --env-file .env -f deploy/docker/compose.yaml ps -q clickhouse-02)"):8123
      clickhouse/audit/provenance.py --docker --from 2026-12-16T09:00:00Z
      ```

      (On Kubernetes: [how to run the audit](#deleting-raw-rows-and-replaying-them-backfill), with `--dropped-replica HOST` for `replay_offsets.sh`.)
      `unexplained` offsets: the loss goes back further. Stop Connect and repeat steps 4 and 5 with an earlier `--from`; no new raise is needed.
   3. Only when the audit ends with 0, or what it misses is what Kafka no longer has: the rollups against raw.

      ```sh
      clickhouse/verify_rollups.sh --docker --dropped-replica HOST --from '2026-12-16 10:00' --to '2026-12-16 12:00'
      ```

      Differences are **expected** here: a rollup that had kept the rows got them a second time from the replay. [Rebuild](rollups.md#rebuild-a-rollup-from-raw) the hours and tables it names, then run it again until it ends with 0. The two distinct-address sketches (`flows_distinct_5m`, `flows_distinct_1h`) have [their own rebuild](rollups.md#rebuild-a-distinct-address-sketch-from-raw) (run in a single-server test, not on a replicated cluster). Rebuild only with Connect stopped: stop Connect, rebuild, raise the generation, start Connect. **Never rebuild before the replay is through:** that would make the rollups as short as raw, and every check would then say OK. It checks only hours that have ended and are not older than 6 days.
**A server that came back with an empty disk while Keeper still lists it** (not tested live; static tests only): `clickhouse/raise_generation.sh --check --dropped-replica HOST` (Connect may run) raises nothing, ends with 5 and prints the `SYSTEM DROP REPLICA` commands only for the tables HOST lacks. Run them, then `clickhouse/rebuild_tables.sh --server HOST`, then `raise_generation.sh` **without** `--dropped-replica`. No command is printed if HOST has any row (add `--docker` or `--helm ...` to each as usual).

6. **Afterwards, replace the server** (recommended), under the same name and with an empty disk:
   1. **Stop Connect** before the new server comes up. Kafka keeps the records meanwhile: 48 h, less the lag.
   2. Start the server.
   3. **Create its tables:**

      ```sh
      clickhouse/rebuild_tables.sh --docker --server clickhouse-02                                # Docker
      clickhouse/rebuild_tables.sh --helm --namespace NS --release NAME --server chi-NAME-sanzu-0-1   # Kubernetes
      ```

      It copies the definitions from another server of the same shard, creates only what is missing and deletes nothing, so it can be repeated. Do not run the migrations for this: they skip everything that the other servers have recorded. Exit status 0: all tables are there. 1: it prints what ClickHouse refused; repair that, run it again ("replica already exists": the `SYSTEM DROP REPLICA` it prints was forgotten; a session that is still open: wait a minute). 3: stop Connect. 5: the new server, or another one of its shard, does not answer.
   4. **Repeat `clickhouse/raise_generation.sh --docker --check` until it ends with 0.** A rebuilt server shows the old generation until it has fetched the table ([why this matters](#after-a-crash-a-power-failure-a-restore-or-a-replica-rebuild)).
   5. Start Connect.

   The alternative is to remove the server from the cluster configuration (`<remote_servers>` in `clickhouse/config/server/config.d/sanzu.xml`, or `deploy/docker/2shard/remote-servers.xml` in the 2-shard test stack; `clickhouse.replicasCount` in the chart): lowering `replicasCount` may remove another replica than the lost one, so check which one before you do it; whether the remaining servers need a restart is not tested.

If the script refuses, do what the refusal names (for example the missing `SYSTEM DROP REPLICA` commands). **Do not start Connect without the raise,** and not before the offsets are set back: without that, the rows whose only copy died are gone once Kafka deletes them.

## SanzuConnectRestartLoop

**Meaning.** The Connect process on one instance started more than twice in 15 minutes (`changes(process_start_time_seconds{job="connect"}[15m]) > 2`). It works with Docker and with Kubernetes and needs no kube-state-metrics. A rolling update does not count (the new pod is a new `instance`); one restart does not either.

**Impact on accuracy.** None by itself: a restarted Connect re-reads from its last committed offset and the sink recognises rows already stored (exactly-once mode; in at-least-once mode the replay can duplicate). Lag grows while it is down, and every start repeats the start-up checks and the heal queries against ClickHouse.

**Find the exit reason.** Every exit Sanzu code causes logs one ERROR line, `sanzu_exit: reason="..." code=N`, and writes the same text to `/dev/termination-log`:

```sh
# Kubernetes: Last State shows Exit Code, Reason (OOMKilled, Error, Completed) and Message (the sanzu_exit line)
kubectl -n <ns> describe pod <connect-pod>
kubectl -n <ns> logs <connect-pod> --previous | grep -a sanzu_exit
kubectl -n <ns> get pod <connect-pod> -o jsonpath='{.status.containerStatuses[0].lastState}'
# Docker
docker inspect -f 'exit={{.State.ExitCode}} oom={{.State.OOMKilled}} restarts={{.RestartCount}} finished={{.State.FinishedAt}}' <container>
docker logs <container> 2>&1 | grep -a sanzu_exit
docker events --since 1h --filter container=<container> --filter event=die --filter event=oom
```

| Exit code | Where it is logged | Meaning |
|---|---|---|
| 3 | `sanzu_exit: reason="predecessor_watchdog: ..."` | The sink's predecessor watchdog: a block of a partition never reached the sink for `predecessor_watchdog` (a bug in the pipeline, report it with the log). The process restarts on purpose. |
| 2 | `sanzu_exit: reason="panic: ..."` + stack (a panic on the main goroutine). **No `sanzu_exit` line** for a Go runtime fatal error or a crash on another goroutine: Go prints `fatal error: ...`, `unexpected fault address`, `[signal SIGSEGV ...]` or `panic: ...` and a goroutine stack to **stderr only** (not the structured log) and exits 2. | A crash. Kubernetes: Last State `Error`, exit code 2, and with `FallbackToLogsOnError` the Message is the tail of that stack (`kubectl logs --previous` has all of it). Docker: `docker logs <container> 2>&1 \| grep -a -B2 -A30 'fatal error\|SIGSEGV\|^panic:'`. If it repeats at the same place after each start, the cause may be a record the pipeline re-reads after every restart (a malformed `flows-raw` record that crashes the protobuf decoder is crash-looping on one offset: the consumer group's committed offset stops moving while `SanzuConnectRestartLoop` fires). |
| 1 | `sanzu_exit: reason="engine error: ..."` / `"engine exited"`; also Connect's WARN `Service failed to close cleanly within allocated time` (a stop that outlasted `shutdown_timeout`, followed by a goroutine dump) | A configuration error, a component that cannot start, or a forced stop. |
| 0 | `sanzu_exit: reason="engine returned without a stop signal ..."` (ERROR); Connect's own line is only INFO `Pipeline has terminated. Shutting down the service` | The pipeline ended by itself (the input closed). Docker's `restart: unless-stopped` and Kubernetes restart it anyway. |
| 0 | `sanzu_exit: reason="stopped by terminated"` (INFO) | A requested stop (SIGTERM/SIGINT): a rollout, `docker stop`, node drain. |
| 137 | none (SIGKILL cannot be caught) | Killed: the kernel for memory (`State.OOMKilled=true`, Kubernetes Reason `OOMKilled`, `docker events` shows `oom`), the grace period expiring (`docker stop -t`, `terminationGracePeriodSeconds`), `docker kill`, or a failed liveness probe (Kubernetes events: `Liveness probe failed`, `Container ... failed liveness probe, will be restarted`). |

No `sanzu_exit` line and exit 137 with `OOMKilled=false`: look at the events (`kubectl -n <ns> get events --field-selector involvedObject.name=<pod>`) for a probe failure or an eviction, and at the node's kernel log (`journalctl -k | grep -i oom`; a cgroup OOM can be logged without Docker setting the flag when the OOM victim is a child cgroup).

**Check.** Memory: `container_memory_working_set_bytes` against the limit (`connect.resources.limits.memory`); the sink bounds its in-flight rows from the Go memory limit (80 % of the container limit), so a bound that is too high for the limit shows as OOM only under bursts (a replay after an outage). The Kubernetes liveness probe is `/ping`, which answers from Connect's HTTP server whatever the pipeline is doing (it does not wait for ClickHouse or Kafka), 3 s timeout, 6 failures at 10 s intervals; the startup probe gives start-up 5 minutes before liveness begins.

**Act.** By exit: fix the configuration (1), report the log of a panic or watchdog exit (2, 3), raise the memory limit or lower `CONNECT_MAX_IN_FLIGHT_ROWS` (137 with OOMKilled), look at what closes the input (0 without a signal: the log lines before `Pipeline has terminated`).

## SanzuFlowNativeFallback

Warning. Only with the native hot path (`CONNECT_PIPELINE=native`, the default; Helm `connect.pipeline.mode`).

**Meaning.** For 10 minutes, Connect has been sending flows that it stores through the Bloblang form of the hot path, not the native one ([pipeline forms](enrichment.md#pipeline-forms)). `sanzu_flow_fallback_total{reason}` counts every record `sanzu_flow` hands over. The `reason` label says why:

| `reason` | Flows sent through the Bloblang path |
|---|---|
| `data_file` | every flow, while a data file in `connect/data/gen` is in a shape the native form does not read |
| `enum` | flows with a flow type number that has no name in `connect/proto/flow.proto` |
| `metadata` | records whose Kafka metadata (`kafka_partition`, `kafka_offset`) has an unexpected type |
| `data` | flows that match a data record the native form does not read (a prefix organization without four fields) |
| `decode` | valid records in an encoding goflow2 does not write (non-minimal varints, an unknown group, a field repeated) |

Malformed records also fall back (`decode`, `value`, `errored`) and go to `flows-dlq` in both forms; `SanzuDLQRateNonZero` covers those. So the rule for `decode` fires only when more records fall back with these three reasons than Connect sends to the DLQ (output `dlq`), by more than 0.01 per second. The other four reasons fire at any rate that lasts 10 minutes, but a single record does not.

**Impact on accuracy.** None. Both forms write the same rows, `enrich_missing` flags, metrics and DLQ records. The cost is CPU: the Bloblang form takes 6.9 times the Connect CPU per stored row (464 against 67 CPU-µs, exactly-once, 8,000 flows/s, Docker load-test stack with 2 Connect replicas x 5 CPUs: [connect-profile.md](benchmarks/connect-profile.md#native-sanzu_flow-vs-bloblang-same-host-state)). With `data_file` every flow pays it. If Connect is short of that CPU, lag grows (`SanzuKafkaConsumerFallingBehind`).

**Check.**

```promql
sum by (instance, reason) (rate(sanzu_flow_fallback_total{job="connect"}[10m]))
sum by (instance) (rate(output_sent{job="connect", label="dlq"}[10m]))
# valid records the decode check re-encodes before Connect's decoder (all of them fall back as decode)
sum by (instance, reason) (rate(sanzu_protobuf_reencoded_total{job="connect"}[10m]))
```

- `data_file`: the Connect log has `sanzu_flow: <processor> data not read natively, its flows take the Bloblang path: <error>`, which names the processor and the error. The file was not written by `connect/data/build` from this version, for example it was edited by hand or is left over from another release.
- `enum`: goflow2 sends a flow type that `flow.proto` does not name. Compare the goflow2 version with [versions.md](versions.md).
- `metadata`: something other than Connect's `kafka_franz` input fed the pipeline, or a custom input.
- `data`: the prefix organization records in `connect/data/prefixes.csv`.
- `decode`: a producer on `flows-raw` other than goflow2, or a goflow2 build that encodes differently. `dc exec -e KAFKA_HEAP_OPTS=-Xmx64m kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic flows-raw --max-messages 5 --property print.offset=true | xxd | head -40` shows a few records to compare with what goflow2 writes.

**Panels.** *Pipeline health*, row *Connect hot path*.

**Act.** Nothing is urgent, because the stored data is correct. For `data_file`, rebuild the data with `make enrich-data` and restart Connect ([data workflow](enrichment.md#data-workflow)); both forms read data files only at start. For `enum`, update `flow.proto` with the goflow2 release. For `metadata` and `decode`, find the other input or producer. Until then, give Connect the CPU, or accept the lag.

## SanzuSinkDedupWindowShort

**Exactly-once delivery mode only.** Warning under 32 minutes, critical under 16 minutes.

**Meaning.** The sink's estimate of how long the deduplication count window keeps a record is below 32 min (critical: 16 min, the span an identical retry or heal needs). It comes from Keeper's record counters per table and shard, read every few minutes while Connect writes the shard, and is the gauge `sanzu_sink_dedup_window_span_seconds{shard,table}` (a fresh or quiet table reports the 1 h cap; the thresholds assume `identical_retry_timeout` 10m).

**Impact on accuracy.** None while it is a warning. Below 16 min the sink counts instead of re-sending (`sanzu_sink_rollups_unverified_total`, heal result `window_short`; an identical retry gives up and its rollups are counted unverified): rollups may be short ([SanzuSinkUnverified](#sanzusinkunverified)). A repair can store rows twice only if, while a single attempt is running, a burst of other INSERTs on the same shard pushes the INSERT's record out of the count window (`replicated_deduplication_window`) (from the code, not tested).

**Check.** Which `table` and `shard` the alert names, and the INSERT rate of that shard (`connect.blocks.count` / `connect.blocks.period`, other writers into `flows_local`). The current setting is in `SHOW CREATE TABLE sanzu.<table>`; migration 0216 sets 250000.

**Act.** Raise `replicated_deduplication_window` on all six tables to the same value (`flows_local`, `flows_1m_local`, `flows_5m_local`, `flows_1h_local`, `flows_distinct_5m_local`, `flows_distinct_1h_local`): `ALTER TABLE sanzu.<t> ON CLUSTER sanzu MODIFY SETTING replicated_deduplication_window = <n>` for each of the six. Size Keeper memory at about 500 B per record x 6 x n per shard on every Keeper replica. Or lower the INSERT rate: fewer, larger blocks, or fewer other writers. Do not set the six to different values: the sink refuses to start unless they are equal ([delivery.md](delivery.md#how-it-works), condition 7).

## SanzuSinkForeignOffsets

**Exactly-once delivery mode only.** Warning.

**Meaning.** In the last 15 minutes the sink found, for at least one block, that another row already held the `flows-raw` partition and offset in `sanzu.flows`, while the block's own rows were not there. It treated the block's rows as not stored and inserted them (`sanzu_sink_foreign_offsets_total`). The counter can rise more than once for the same offsets: a block that has to start over counts them again. Likely causes: the `flows-raw` topic was recreated the same day (offsets restarted from 0), or rows were inserted by hand with a `kafka_partition` and `kafka_offset` that a real record also has.

**Impact on accuracy.** The block is stored once; nothing is lost and nothing is doubled by the sink. But the `(kafka_partition, kafka_offset)` pair is now held by two different rows, so the provenance audit reports those offsets as shared by different records (`conflicting_pairs`, `reused_offsets`) and **its other counts cannot be trusted for that window** ([schema.md](schema.md#audit)). The duplicate check (`SanzuProvenanceDuplicates`) counts rows beyond the first per pair, so it can fire for the same reason without a delivery fault.

**Check.** Was the topic recreated or Kafka's data lost (`kafka-topics.sh --describe`, creation time against the alert)? Were rows inserted by hand or replayed with provenance set (a DLQ replay of insert records keeps the original pair; that is not foreign)? `SELECT kafka_partition, kafka_offset, count(), uniqExact(time_received, exporter_address) FROM sanzu.flows_local WHERE kafka_partition != 65535 GROUP BY 1, 2 HAVING uniqExact(time_received, exporter_address) > 1 LIMIT 20` lists pairs shared by different flows on a replica (run on a Docker stack: two rows with one pair and different `time_received` were listed, then removed with `ALTER TABLE ... DELETE`).

**Panels.** *Pipeline health*, row *Exactly-once delivery*.

**Act.** If the topic was recreated deliberately, expect the alert for the day's first blocks; the pairs of the old and new incarnations stay shared until the old rows expire (15 days), so audit windows that span the recreation are unreliable. If rows were inserted by hand, stop reusing provenance values: leave `kafka_partition` and `kafka_offset` at their defaults (65535 and the maximum UInt64), which every check ignores.

## SanzuProvenanceDuplicates

**Needs migration 0204 and the `clickhouse-provenance` scrape.** Critical.

**Meaning.** `flows_local` on a replica holds rows beyond the first for the same `flows-raw` record `(kafka_partition, kafka_offset)` in the closed hours of the last 3 days (`sanzu.provenance_check`, one check every 15 minutes, newest check per hour). In exactly-once mode that means the guarantee was broken; in at-least-once mode it is the expected cost of a redelivery.

**Impact on accuracy.** Flows, bytes and packets of those hours are overstated in raw, and in the rollups too unless `SanzuRollupMismatch` says otherwise (a block doubled by a ClickHouse crash left the rollups right in the fault tests).

**Check.** Which hours: `SELECT hour, raw_rows, distinct_offsets, duplicate_rows FROM sanzu.provenance_check WHERE duplicate_rows > 0 ORDER BY check_time DESC LIMIT 20` on the replica. Which pairs: the provenance audit ([schema.md](schema.md#audit)). Likely causes: Connect ran in at-least-once mode, or an older version beside a newer one, during a rolling update; a manual INSERT or a DLQ replay of decode records (those get new offsets and are stored again, so they are not duplicates by this check; a replay with `--include-legacy` or `--include-batched` can be); a consumer group reset while the deduplication window had expired and raw rows had expired too.

**`kind="cross_shard"`:** records are stored on more than one shard (`sanzu.provenance_cross_shard`, migration 0220). Each shard alone is right, but every query on `sanzu.flows` and the rollups counts those flows more than once, and `SanzuRollupMismatch` does not fire. Likely cause: the shard count or the weights changed while Connect was running, so that old and new processes used different layouts and sent the same record to different shards. Change neither again until the cause is known. Hours: `SELECT hour, argMax(cross_shard_copies, check_time) AS copies FROM sanzu.provenance_cross_shard GROUP BY hour HAVING copies > 0` on a replica of shard 1; records: `clickhouse/audit/provenance.py`, which reads all shards.

**Both checks, inside a shard (0204) and across shards (0220),** compare only `(kafka_partition, kafka_offset)` per hour, not the records. If `flows-raw` was deleted and created again within such an hour, its offsets started at 0 again and different records can share an offset: the audit (`clickhouse/audit/provenance.py`) marks such pairs as different flows, and they are no copies.

**Panels.** *Pipeline health*, row *Provenance* (collapsed).

**Act.** Find the cause first; stop it if it continues (scale Connect to 0, fix the mode or version, scale up). There is no tested procedure for removing duplicate raw rows. Leave them, record the hours, and rebuild the rollups of those hours only once raw is right. The alert clears 3 days after the last bad hour.

## SanzuProvenanceCheckStale

**Needs migration 0204 and the `clickhouse-provenance` scrape.** Warning.

**Meaning.** No provenance check was recorded on a replica for more than an hour (it runs every 15 minutes), so a duplicate stored there would go unnoticed. A very large age means no check was ever recorded.

**Impact on accuracy.** None directly: the guarantee is not being watched on that replica. It covers both views, `provenance_check_mv` and `provenance_cross_shard_mv`. The second one fails on purpose while a shard does not answer or all its replicas are more than 5 minutes behind: bring the shard back first.

**Check.** On that replica, `SELECT view, status, exception, last_success_time FROM system.view_refreshes WHERE view IN ('provenance_check_mv', 'provenance_cross_shard_mv')`.

**Act.** Fix the exception (a failed refresh, a replica busy or stopped, the view dropped after a restore). `SYSTEM REFRESH VIEW sanzu.provenance_check_mv` (or `sanzu.provenance_cross_shard_mv`) runs a check now. After a new install the first check appears within 15 minutes.

## SanzuExporterClusterAddress

**What it means.** Flows were stored with an exporter address inside `monitoring.clusterCIDRs` (pod or service addresses, e.g. 10.42.0.0/16 on k3s). The router's source address was replaced before goflow2 saw it: NAT in front of the collector. Evidence for the k3s case: [k8s-collector-placement.md](benchmarks/k8s-collector-placement.md), "Conditions" (a node IP with no ready goflow2 pod is delivered through the svclb pod, which masquerades).

**Impact on accuracy.** Everything keyed by exporter is wrong for that traffic: the inventory lookup finds nothing (no name, site, role, inventory sampling rate), exporter dashboards show a pod address, and per-exporter sampling scaling can be missing. Totals of flows and bytes are not lost.

**Check.** `sanzu_exporter_unknown_flows{cluster_address="1"}` in Prometheus names the address. Which node does the traffic enter on? Exporters must send only to a node that runs a ready goflow2 pod (`kubectl -n sanzu get pods -l app.kubernetes.io/component=goflow2 -o wide`) or to a VIP with `externalTrafficPolicy: Local`.

**Act.** Send exporters only to a VIP with `externalTrafficPolicy: Local` (MetalLB L2 was tested on the k3s lab; BGP was not) whose node has a ready goflow2 pod, or to an address that reaches a goflow2 pod without NAT ([README, Collector placement](../deploy/helm/README.md#collector-placement); `hostPort` is not offered). The alert clears about 15 minutes after the last such flow. Stored rows keep the wrong address.

## SanzuUnknownExporter

**What it means.** An address that is not in `connect/data/exporters.csv` sent flows for 15 minutes or more (`sanzu_exporter_unknown_flows{cluster_address="0"}`).

**Check.** Is it a router? Then add it to the inventory ([enrichment.md](enrichment.md)). If the address is not a router you know, it may be the router's other interface, or a NAT or proxy address (compare with `SanzuExporterClusterAddress`). A dual-stack exporter must export from the address family and IP written in the inventory: a v4 row does not match its v6 address.

**Act.** Add the row and restart Connect (new flows get the name; stored rows are not changed), or fix the export source. The Docker demo's `generator` containers (dynamic container IPs) fire it by design.

## SanzuRollupMismatch

**Meaning.** Flows, bytes or packets in a rollup (`flows_1m`, `flows_5m`, `flows_1h`) differ from raw (`flows_local`) for closed hours on a replica (`sanzu.rollup_reconcile`, every 15 minutes). The same alert, with `kind="distinct"` (the rule for the two distinct-address sketches, from `sanzu.distinct_reconcile`; the rollup rule has no `kind`), fires when a sketch's distinct source or destination addresses differ from raw: a push into the sketch was lost, or rows were deleted from raw only. The full procedure, queries and rebuild: [rollups.md](rollups.md#when-sanzurollupmismatch-fires).

**Impact on accuracy.** Dashboards that read the rollup are wrong for those hours.

**Check, in this order.**
1. Rule out the passing cases: a replica catching up (`system.replication_queue`), late data (consumer lag, a DLQ replay).
2. Run the provenance audit for the hour ([schema.md](schema.md#audit)) or look at `SanzuProvenanceDuplicates`. **Exactly-once mode:** if raw has 0 duplicate `(partition, offset)` pairs and no rows are missing against Kafka, **raw is authoritative**: rebuild all three rollups from raw. A rollup push that failed inside ClickHouse aborts all three pushes of that INSERT, and in a race with a second writer all three rollups can end up over raw by the same amount and agree with each other (or the five tables the views fill can disagree with each other), so agreement of the rollups says nothing about raw. A rebuild from raw fixes it (fault matrix: [benchmarks/insert-faults.md](benchmarks/insert-faults.md#exactly-once-mode)). **At-least-once mode:** keep the older reasoning: duplicate rows in raw mean the rollups that differ from raw may be the correct ones, do not rebuild; three rollups that agree with each other and differ from raw mean raw may be the wrong side.

**Act.** [Rebuild](rollups.md#rebuild-a-rollup-from-raw) (Connect is stopped for it: [the rule](rollups.md#connect-during-a-rebuild-exactly-once-mode)) the hour of `flows_1m`, `flows_5m` and `flows_1h` (delete the rollup rows first); with `kind="distinct"` rebuild the sketch with [its own block](rollups.md#rebuild-a-distinct-address-sketch-from-raw) (run in a single-server test, not on a replicated cluster), because the first block rebuilds only those three tables; then `SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv` on every replica. In exactly-once mode `SanzuSinkUnverified` with `kind="rollups"` fires for the cases the sink can see; the reconciliation catches the ones it cannot.

## Changing the shard layout

**Exactly-once delivery mode only. This is only for MORE shards. Never lower the number: the rows of a removed shard are gone from all queries, and nothing here moves them.** Existing rows stay where they are; only new rows are spread, so a full first shard does not get emptier except by its TTL. The layout is the number of shards and their weights (`clickhouse.shardsCount`; the chart has no setting for weights, so weights concern a cluster definition edited by hand). Adding or removing replicas needs none of this.

- **Lag is no condition.** With Connect at 0, goflow2 goes on producing, so the stopped group always has lag. Rows that were stored and not committed are found on whatever shard they are, and are not stored again (shown in the simulator, for a shard added from 1 to 2 and for weights 1,1 to 1,3, not on real servers).
- **Without the raise Connect does not start** (or holds, reason `layout`): rows go to a shard by partition, offset and weights, and the tokens carry the number of shards, so writers with different layouts do not fence each other and rows can be stored twice.
- **A rolling restart across the change is not supported.**
- **Step 6 matters:** an INSERT that was cut off at the stop can have its raw rows without all its rollup rows. Connect repairs that within 10 minutes under the same layout only. After a layout change it does not repair it: if it looks at the INSERT soon enough (about 2 minutes in the test) it counts it (`sanzu_sink_rollups_unverified_total`), and 30 minutes later it neither repairs nor counts it (shown in the simulator, not on real servers). **So step 6 is required, not only advisable.**

**Helm.** Set `NS`, `REL` (release), `CHI` (the ClickHouseInstallation name, by default the release name) and `CLUSTER` (`clickhouse.cluster`, default `sanzu`). `values.yaml` is your values file. The commands use the names the chart creates; the whole procedure is from the code, not run on a cluster yet. **Two cases, the same steps otherwise. CASE 1, `connect.autoscaling.enabled: false` (the default): Connect is stopped and started through `connect.replicas` in `values.yaml`; do not scale by hand, because the next upgrade would start Connect again. CASE 2, `connect.autoscaling.enabled: true`: leave autoscaling and `connect.replicas` in `values.yaml` as they are; the chart then writes no replica number, so a Connect scaled to 0 by hand stays at 0 through every `helm upgrade`, and the autoscaler does nothing at 0. Do not switch autoscaling on or off during the procedure.**

1. **Finish any DLQ replay** (delete its Job: `kubectl -n $NS delete job/$REL-dlq-replay configmap/$REL-dlq-replay`), then **stop Connect** (case 1: through the values; case 2: by hand, below) (run these upgrades with the chart version that is running now: with a newer checkout the first `helm upgrade` would be the version upgrade as well, with its migrations while Connect still writes) and check that no INSERT by `sanzu_ingest` runs. Note the time.

   ```sh
   date -u +%Y-%m-%dT%H:%M:%SZ     # write it down: the hour before it is the start of step 6
   # case 1: in values.yaml set connect.replicas: 0, then
   helm upgrade $REL deploy/helm/sanzu -n $NS -f values.yaml --timeout 20m
   # case 2: instead of the two lines above
   kubectl -n $NS scale deploy/$REL-connect --replicas=0
   kubectl -n $NS wait --for=delete pod -l app.kubernetes.io/instance=$REL,app.kubernetes.io/component=connect --timeout=180s
   kubectl -n $NS get deploy/$REL-connect -o jsonpath='{.spec.replicas}'      # must print 0
   kubectl -n $NS exec chi-$CHI-$CLUSTER-0-0-0 -c clickhouse -- clickhouse-client --user sanzu_admin --password "$PW" \
     -q "SELECT hostName(), query_id FROM clusterAllReplicas('$CLUSTER', system.processes) WHERE initial_user = 'sanzu_ingest' AND query_kind = 'Insert'"   # must print nothing
   ```

   (`PW` is the admin password: `PW=$(kubectl -n $NS get secret $REL-clickhouse-users -o jsonpath='{.data.admin-password}' | base64 -d)`, or your own Secret.)
2. **Change the layout, Connect still at 0:** in `values.yaml` set the new `clickhouse.shardsCount` (case 1: keep `connect.replicas: 0`) and run the same `helm upgrade`. **Case 2: after EVERY `helm upgrade` of steps 1 to 4** run `kubectl -n $NS get deploy/$REL-connect -o jsonpath='{.spec.replicas}'`. It must print 0. If not, scale to 0 again and wait until the Connect pods are gone before the next step. The number of ClickHouse servers must become N = `clickhouse.shardsCount` x `clickhouse.replicasCount`. **Do not trust `Completed` alone:** right after the upgrade the installation still says `Completed` from before the change. So first wait until the cluster lists N servers (with a time limit), then wait for `Completed`, then count the tables:

   ```sh
   N=4        # shardsCount x replicasCount of the NEW values
   helm upgrade $REL deploy/helm/sanzu -n $NS -f values.yaml --timeout 20m
   CH="kubectl -n $NS exec chi-$CHI-$CLUSTER-0-0-0 -c clickhouse -- clickhouse-client --user sanzu_admin --password $PW"
   for i in $(seq 1 90); do [ "$($CH -q "SELECT count() FROM system.clusters WHERE cluster = '$CLUSTER'")" = "$N" ] && break; sleep 10; done   # up to 15 minutes
   $CH -q "SELECT count() FROM system.clusters WHERE cluster = '$CLUSTER'"                                    # must print N
   kubectl -n $NS wait chi/$CHI --for=jsonpath='{.status.status}'=Completed --timeout=15m
   $CH -q "SELECT hostName(), count() FROM clusterAllReplicas('$CLUSTER', system.tables) WHERE database = 'sanzu' GROUP BY 1 ORDER BY 1"
   ```

   The last query must print exactly N lines, all with the same count. Right after `Completed` the operator may still be creating tables (not known; the kind run shows it): repeat the query for up to 5 minutes before you conclude that a server has none. **A server without any table has no line there, so count the lines.** If a new server still has no tables after that, create them: for the FIRST server of each new shard run `clickhouse/rebuild_tables.sh --helm --namespace $NS --release $REL --server NEW --definitions-from OLD`, where NEW is the new server and OLD any server of an old shard, both as `system.clusters` names them. It checks every server and every definition first and creates nothing if the new server could join the replication of an old shard. For the other servers of the same new shard run it without `--definitions-from`. **All servers in `system.clusters` must be up, because the script asks every one of them.** Do not use this if a shard with the same `{shard}` value existed before and was removed: its entries may still be in Keeper, and the script does not notice that in advance. If it ends with 1 and a message that the replica already exists, that is the case: stop, leave Connect at 0 and do not raise. Then repeat the count. Go on only when there are N lines with the same count. On Docker use `--docker` instead of `--helm ...`. Static tests only, not run on a cluster.

3. **The same `helm upgrade` again, Connect still at 0** (case 2: the same check of the replica number afterwards). The migration Job runs before a new shard exists, so only this second run gives the new shard its records and checks the schema.

   ```sh
   helm upgrade $REL deploy/helm/sanzu -n $NS -f values.yaml --timeout 20m
   ```

4. **Raise the generation, then check it.** Go on only with exit status 0 from both.

   ```sh
   clickhouse/raise_generation.sh --helm --namespace $NS --release $REL --reason 'layout change'
   clickhouse/raise_generation.sh --helm --namespace $NS --release $REL --check      # every server of every shard shows the generation
   ```

5. **Start Connect:** case 1: put `connect.replicas` back in `values.yaml` and run the `helm upgrade` below; case 2: run `kubectl -n $NS scale deploy/$REL-connect --replicas=MIN` instead (MIN = `connect.autoscaling.minReplicas`; the autoscaler takes over from there). (the new generation is usable 15 minutes after the raise, `--wait-minutes`, default 15: Connect started earlier runs but stores nothing until then, hold reason `generation`; that is right, do not intervene. It goes on when the rows in `sanzu.flows` grow again, or when the gauge for reason `generation` ends)

   ```sh
   helm upgrade $REL deploy/helm/sanzu -n $NS -f values.yaml --timeout 20m
   kubectl -n $NS rollout status deployment/$REL-connect --timeout=10m
   ```

6. **Required: when the hours around the stop have ended, and Connect is past them, check the rollups.** Run the two commands that `raise_generation.sh` printed in step 4 (by hand: the hours of the last rows Connect stored before the stop, which with a backlog are older than the stop by the lag). First run `clickhouse/replay_offsets.sh --helm --namespace $NS --release $REL --caught-up --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'` until it says `PAST` (otherwise the check runs over hours that are not read yet). Then check from the hour before the time you noted in step 1 to the hour after Connect started (whole hours, `--to` exclusive; only hours that have ended and are not older than 6 days). If a rollup is short, [rebuild it from raw](rollups.md#connect-during-a-rebuild-exactly-once-mode) (Connect stopped, then a raise).

   ```sh
   clickhouse/verify_rollups.sh --helm --namespace $NS --release $REL --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'
   ```

**Docker and a hand-edited cluster definition:** the same order, without the Helm steps. Stop Connect (`docker compose --env-file .env -f deploy/docker/compose.yaml stop connect`), finish any DLQ replay, check that no INSERT by `sanzu_ingest` runs (the query of step 1), change the cluster definition and bring the new servers up with their tables, raise and check the generation (`clickhouse/raise_generation.sh --docker --reason 'layout change'`, then the same with `--check`), start Connect (`docker compose --env-file .env -f deploy/docker/compose.yaml up -d connect`), and run step 6 with `clickhouse/verify_rollups.sh --docker`. Note that `make up` starts Connect too.

**Start-up refusal and hold.** If Connect is started or left running without the raise, it does not start when the newest INSERTs of the current generation were sent for another number of shards, or other shard weights, than the cluster has now. The error begins with `sink: Connect does not start: the cluster has ...` and names the steps; a raise makes it start. Connect keeps trying, so an error that came from a cluster definition that was wrong for a moment ends by itself. If the INSERT log or the generation cannot be read, or the newest INSERTs had another layout but a replica does not answer, Connect starts and logs a WARN ("the shard layout of earlier INSERTs is not known ... and Connect starts. The comparison is not repeated while it runs."): the check cannot protect you then. Connect refuses only when every ClickHouse replica answered. The check looks back 96 h at most, and not past the last raise. The DLQ replay is not checked (from the code, not tested live). **Limits of the check:** between two layouts no old and new process may run at the same time, so Connect is at 0 before the change; two at once can store rows twice. The check is a second net, not the protection: it does not see INSERTs of about the last 7.5 s, it refuses nothing while any replica is silent, and at very high INSERT rates it can run out of its 10 s and end as a WARN (estimated, not measured). A running Connect holds with reason `layout` (see [the table](#sanzusinkpartitionblocked)). The background is in [delivery.md](delivery.md#residuals).

## Changing a materialized view on `flows_local` (migrations and upgrades)

**Exactly-once delivery mode.** Never `ALTER` an insert materialized view (`MODIFY QUERY`, `MODIFY COMMENT`, `SQL SECURITY`, ...) while Connect runs. On ClickHouse 26.8, an MV's deduplication id includes the view's identity, which is its name after CREATE, ATTACH or a restart but its UUID after any ALTER on the MV in that server process (from the ClickHouse 26.8.55.16 source, `InsertDeduplication.cpp`). A block re-sent across the ALTER then counts twice in the rollups. Procedure: stop Connect (scale to 0), ALTER, then RENAME the view away and back (back to the name form), then start Connect. Sanzu's migrations do this, and `make test` rejects a migration that ALTERs an insert MV without the rename pair (`tests/migrations_mv_alter.sh`).

## ClickHouse disks

Raw flows use two disks: `default` (the data directory: raw from the last 3 days, and all other tables)
and `cold` (`/var/lib/clickhouse-cold`, raw older than 3 days). `SanzuClickHouseDiskFillingUp` watches the
filesystem of the data directory; no alert watches `cold` when it is a volume of its own. Check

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
