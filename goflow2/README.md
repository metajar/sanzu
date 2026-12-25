# goflow2

Collector service `goflow2` in `deploy/docker/collector.yaml`, image
`sanzu-goflow2:<version>`: upstream goflow2 **v2.2.7** (BSD-3-Clause) plus one patch to its
Kafka producer, built from `goflow2/build/` (`make goflow2-image`, [Producer](#producer)).
Upstream's `netsampler/goflow2:v2.2.7` still runs the same flags except the producer ones below;
do not use its `latest` or `v2` tags, which are not release builds.

## Flags

| Flag | Value | Why |
|---|---|---|
| `-listen` | `netflow://:2055?queue_size=1500,sflow://:6343?queue_size=1500` | NetFlow v5/v9 and IPFIX all arrive on `netflow://`; sFlow on 6343. `queue_size` bounds the per-listener decode queue ([Queue bound](#queue-bound)). |
| `-addr` | `:8080` | Prometheus `/metrics` and `/__health` (used by the healthcheck). |
| `-format` | `bin` | Binary protobuf `flowpb.FlowMessage` (`connect/proto/flow.proto`). |
| `-mapping` | `/etc/goflow2/mapping.yaml` | Mounted from `goflow2/mapping.yaml`; sets the Kafka key. |
| `-transport` | `kafka` | |
| `-transport.kafka.brokers` | `kafka:9092` | Internal PLAINTEXT listener. |
| `-transport.kafka.topic` | `flows-raw` | Created by `kafka-init` (24 partitions). |
| `-transport.kafka.hashing` | on | Partition by key, so one exporter -> one partition. |
| `-transport.kafka.version` | `2.8.0` | sarama protocol level (the Sanzu build uses IBM/sarama v1.62.0). Verified against apache/kafka 4.4.0: produce works. Kafka 4 dropped only very old API versions, which 2.8.0 does not use. |
| `-transport.kafka.flushfreq` | `1s` | Default is 5 s; shorter keeps end-to-end latency low. |
| `-transport.kafka.acks` | `all` | Sanzu build. Upstream is hard-wired to acks=1 ([Producer](#producer)). |
| `-transport.kafka.idempotent` | on | Sanzu build. A retried produce is not written twice ([Producer](#producer)). |
| `-transport.kafka.maxopenrequests` | `1` | Sanzu build. One unacknowledged produce per broker, so a retry cannot reorder batches (sarama default 5). |
| `-transport.kafka.retry.max`, `.retry.backoff` | `600`, `100ms` | Sanzu build (upstream: 3 x 100 ms). Not a time bound by itself ([Producer](#producer)). |
| `-transport.kafka.metadata.retry.max`, `.retry.backoff`, `.refresh` | `600`, `100ms`, `1m` | Sanzu build. About 60 s per leader lookup (upstream: 3 x 250 ms), refresh every minute. |
| `-transport.kafka.closetimeout` | `60s` | Sanzu build. Shutdown deadline: what is not delivered by then is counted and logged. Must be below the stop grace period ([Producer](#producer)). |
| `-transport.kafka.buffer.messages` | `100000` | Sanzu build. Flows held in memory while the producer waits (about 40 MB). |

Host ports: `${NETFLOW_PORT:-2055}/udp`, `${SFLOW_PORT:-6343}/udp`,
`${GOFLOW2_METRICS_PORT:-8080}` -> 8080.

## Output contract

- One Kafka record per flow.
- **Key**: 4-byte FNV-32 hash of `sampler_address` (from the mapping), not
  the address text. Constant per exporter.
- **Value**: a varint length prefix followed by one serialized
  `flowpb.FlowMessage` (protodelim). goflow2 v2.2.7 has no flag to drop the
  prefix, so consumers must strip it.
- `sampler_address` (field 11) is the UDP source address of the export
  packet, i.e. the exporter's container IP inside Docker. For sFlow it is
  the agent address carried in the datagram.

## Mapping

`mapping.yaml` only sets `formatter.key: [sampler_address]`. Adding
`protobuf:` custom fields would put fields in the output that the vendored
proto does not define; change both together if ever needed.

## UDP loss

PRD M4. goflow2 only counts packets it has read. A packet that arrives while a socket's receive
buffer is full is dropped by the kernel before that, so a second container,
`goflow2-netstat` (`prom/node-exporter`, `netstat` and `udp_queues` collectors only), runs in
goflow2's network namespace and exports the namespace's UDP counters on `goflow2:9100`
(Prometheus job `goflow2-udp`; not published on the host). The Helm chart does the same with a
sidecar (`deploy/helm/README.md`).

| Series (`Udp6_` for IPv6 senders) | Meaning |
|---|---|
| `node_netstat_Udp_RcvbufErrors` | Datagrams dropped: receive buffer full. **Lost flows.** |
| `node_netstat_Udp_InErrors` | All receive errors, `RcvbufErrors` included (also bad checksums, memory limits). |
| `node_netstat_Udp_InDatagrams` | Datagrams a socket read. |
| `node_netstat_Udp_NoPorts` | Datagrams for a port nobody listens on (a wrong exporter port, or goflow2 starting). |
| `node_udp_queues{queue="rx"}` | Memory now held by datagrams waiting to be read. |

The counters are per network namespace, so they cover only goflow2's sockets (plus the few DNS
replies it gets), and restart at 0 when the namespace is recreated. Recording rules:
`sanzu:collector_udp_rcvbuf_drops:rate1m` and `sanzu:collector_udp_loss:ratio_rate5m`
(drops / (read + drops)). Alert `SanzuCollectorUdpLoss` fires above 0.1% for 5 minutes. The
Pipeline health dashboard shows both. `tests/udp_loss.sh` floods a running stack and checks that
the counters rise, and that the queue bound holds under a flood that would OOM-kill an
unbounded goflow2 ([Queue bound](#queue-bound)).

**Not counted:** loss on the network, on the host's interface, or in Docker's published-port path
(`docker-proxy` has its own socket in the host namespace, and its drops show only in the host's
`nstat`).

**When it fires**

1. Check goflow2's CPU: a starved collector reads its sockets too slowly.
2. Raise the socket buffer **on the Docker host**:
   `sysctl -w net.core.rmem_default=8388608 net.core.rmem_max=8388608` (persist it in
   `/etc/sysctl.d/`). goflow2 v2.2.7 does not set its own buffer size, so its sockets get
   `rmem_default`; raising `rmem_max` alone changes nothing. A container cannot set it
   (`sysctls:` fails for it). Then recreate goflow2, since the size applies when a socket opens:
   `docker compose --env-file .env -f deploy/docker/compose.yaml up -d --force-recreate goflow2`
   (leave out `--env-file .env` if you have no `.env`).
3. With many exporters, open more sockets, each with its own buffer:
   `-listen=netflow://:2055?queue_size=1500&count=8,sflow://:6343?queue_size=1500&count=4`.
   One exporter always lands on one socket. A custom `-listen` replaces the shipped one (the
   last `-listen` flag wins), so keep `queue_size` in it: the sockets share the listener's one
   queue, whose bound does not grow with `count`.

If goflow2 is restarted by Docker on its own (a crash), the sidecar is briefly left in the old,
empty namespace; its healthcheck notices, ends it, and it restarts in the new one. If it does not
come back, `SanzuTargetDown` fires for job `goflow2-udp`, and
`up -d goflow2-netstat` (with `--force-recreate`) fixes it.

## Queue bound

**The decode queue is capped at 1500 packets per listener.** Packets goflow2 has read but not
yet decoded wait in an in-memory queue; goflow2's default `queue_size` is 1,000,000 packets per
`-listen` URL, each with a 9000-byte buffer, which is far more than the memory limit: a queue
past ~28,000 packets (253 MB) already exceeds the 256M Docker limit, so a flood whose packets
decode slower than they arrive OOM-kills an unbounded goflow2. The shipped `-listen` sets
`?queue_size=1500` on both listeners; the Helm chart sets the same through the `goflow2.queueSize`
value (default 1500).

**Memory math.** The queue is per `-listen` URL - its sockets (`count`) share one queue, so
`count` does not change the bound. Worst case (both listeners' queues full):
2 x N x ~9.3 kB = 28 MB live heap for N = 1500. Measured 2026-12-08 (shared host, load 18-27)
under the hardest flood we could construct - 8900-byte
datagrams that cost ~0.2-1 ms of CPU to decode each (NetFlow v9 full of tiny flow sets whose
templates never arrive), sent at ~40 kpps to both listeners, which is far above what the two
decode workers drain:

| queue_size | peak memory | of the 256M limit | queue drops counted | restarts |
|---|---|---|---|---|
| none (1,000,000) | OOM-killed | - (kernel oom-kill at 253 MB anon, Docker restart) | - | +1 |
| 1000 | 114 MB | 43 % | 90,745 | 0 |
| 1500 (shipped) | 137 MB | 51 % | 112,030 | 0 |
| 2000 | 173 MB | 64 % | 103,316 | 0 |

Go's GC held roughly 3-4x the live heap at peak (observed; no `GOMEMLIMIT` is set - the bound
alone keeps the peak at about half the limit, so the extra GC CPU is not worth it). With no bound
the same flood OOM-killed goflow2 within a second.

**No queue drops at the tested rates.** With N = 1500 the collector decoded 23,600 flows/s and 49,200
flows/s of valid flowgen traffic (sFlow + NetFlow v9 + IPFIX, 60 s each, same host and load)
with `goflow2_flow_dropped_packets_total` unchanged (3 kernel `RcvbufErrors` at the 49k rate,
none at 23.6k). A valid 25-record NetFlow v9 packet decodes in ~0.3 ms. How long 1500 slots last if decoding
stalls depends on records per packet: at the pipeline's measured 16,000-19,500 flows/s end to
end that is about 2 s with 25 records per packet, but only about 0.4 s with 5 (sFlow datagrams
often carry a handful of samples). The no-drop result above is for flowgen's packets. A restart in
Docker also restarts these counters at 0.

**What drops look like.** When a queue is full the receive loop drops the packet and counts it
in `goflow2_flow_dropped_packets_total` / `goflow2_flow_dropped_bytes_total` (labels
`remote_ip`, `local_ip`, `local_port`); alert `SanzuCollectorReceiveDrops` fires on an increase
over 5 minutes held for 1 minute. goflow2 creates a labelled counter series on its first drop, so
a burst that starts and ends inside one 15 s scrape interval appears as a series born already at
its final value, which `increase()` alone does not see (measured with `tests/udp_loss.sh`). The
alert therefore also counts, with its whole value, a series that did not exist 5 minutes ago on
a target Prometheus was already scraping then (not after a Prometheus restart, when every series
looks new); promtool tests cover both cases. `tests/udp_loss.sh` still paces its flood over 30 s
so it exercises the sustained case.

**Changing it.** Edit `-listen` in `deploy/docker/collector.yaml` (or `goflow2.queueSize` in
Helm) and budget ~9.3 kB x N per listener of live heap. A custom `-listen` in
`goflow2.extraArgs` (Helm) replaces the shipped one entirely, so repeat `queue_size` in it -
see the `count` example below.

## Producer

**What upstream does** (goflow2 v2.2.7, commit `74af41be`; sarama v1.38.1, `go.mod:8`). `transport/kafka/kafka.go:134-141`
sets only the version, `Return.Successes=false`, `Return.Errors=true`, message and flush sizes, flush
frequency and the partitioner; everything else is sarama's default (`config.go:503-549`): `RequiredAcks=WaitForLocal`
(acks=1), `Producer.Retry.Max=3` with 100 ms backoff (about 0.3 s), `Metadata.Retry` 3 x 250 ms, no
idempotence, `Net.MaxOpenRequests=5`. A flow whose produce fails after that, or whose leader lookup fails
(`async_producer.go:616-621`, `returnError` at `:1283-1301`), is handed to `Errors()`. goflow2 passes it on
with a non-blocking send (`kafka.go:281-284`) and the collector only logs it, rate-limited
(`pkg/goflow2/collector/collector.go:178-208`): the flow is gone and no metric counts it. A graceful
broker pod delete on the k3s lab lost 24 flows that way (`dial tcp ...:9093: connect: connection refused`).
No upstream release has flags for it: v2.2.7 is the newest tag, and `main` (unreleased) only moves the
same file to the `v3` module path and IBM/sarama.

**The patch** (`build/patches/0001-kafka-producer-rides-out-broker-restart.patch`, applied to the tag whose
commit the Dockerfile verifies) adds flags with upstream's values as defaults:

| Flag | Upstream behaviour (default) | Sanzu setting |
|---|---|---|
| `-transport.kafka.acks` `none\|local\|all` | `local` | `all` |
| `-transport.kafka.retry.max` / `.retry.backoff` | 3 / 100ms | 600 / 100ms |
| `-transport.kafka.metadata.retry.max` / `.retry.backoff` | 3 / 250ms | 600 / 100ms |
| `-transport.kafka.metadata.refresh` | 10m | 1m |
| `-transport.kafka.buffer.messages` | 0 (none) | 100000 |
| `-transport.kafka.idempotent` | off | on |
| `-transport.kafka.maxopenrequests` | 5 | 1 |

and a metric: `goflow2_kafka_dropped_flows_total`, incremented for every `ProducerError` before
the lossy forward, so each flow the producer gives up on is counted (alert `SanzuCollectorKafkaDrops`).
`goflow2_kafka_buffered_messages` / `goflow2_kafka_buffer_capacity_messages` show the buffer.

**Bounded memory.** `Send` blocks when the producer cannot take a flow: sarama's input channel is
unbuffered (`async_producer.go:126`), and the buffer is a channel of `buffer.messages` entries. While
Kafka is away the buffer fills, then the decode pipeline stalls, then the UDP queue (`queue_size`) fills
and the excess is dropped there and counted (`goflow2_flow_dropped_packets_total`, `SanzuCollectorReceiveDrops`).
The buffer holds flows, about 0.4 kB each: size it as `rate x outage` and keep it under the pod's memory
limit. At 10,000 flows/s per collector, 100,000 flows cover 10 s; the rest relies on the UDP queue and
the kernel buffer, so a longer outage at high rates still loses flows, visibly.

**Idempotent producer, on sarama v1.62.0.** The Sanzu build replaces `github.com/Shopify/sarama` v1.38.1 with
`github.com/IBM/sarama` v1.62.0 (two import lines in `kafka.go` and `scram_client.go`, plus `go.mod`/`go.sum`; the
hash partitioner gives the same partition for the same key). Reason: with acks=all and retries but no idempotence, a
produce that Kafka stored whose reply was lost is retried and written twice (about one batch, ~118 flows, per lost
reply in the mock test), and such a duplicate has new offsets, so neither the sink's (partition, offset) dedup nor the
provenance audit sees it. sarama v1.38.1's idempotent mode is not usable: it fails flows after a retry (`message out of
sequence added to a batch`, `produce_set.go:89`; 30 of 90,000 missing in the restart test, 166 in the lost-reply test).
The fix is in IBM/sarama v1.61.1: "number idempotent batches at flush" (PR #3762, commit `bb7b39d`), with "keep resent
batches muted on retry" (#3765), "bump idempotent epoch once per batch" (#3768) and "enforce MaxOpenRequests before
writing" (#3782). Idempotence forces acks=all and `-transport.kafka.maxopenrequests=1` (one unacknowledged produce
per broker: the throughput limit to watch). Kafka needs only `Write` on the topic for it (KIP-679), which the
chart's KafkaUser has.

**Tests.** The patch brings `transport/kafka/resilience_test.go` and `duplicates_test.go`: a sarama mock broker, 3,000
unique flows per run, and two injected failures: the broker unreachable for 5 s, and a proxy that cuts the connection
after the broker stored every 3rd produce request (reply lost). Each run counts the records the broker received:
missing, duplicates and reordering. The mock itself does not de-duplicate; for the idempotent producer the test
**models** Kafka's rule when it counts: a batch whose (producer id, epoch, first sequence) was already received is not
counted again, as a broker acknowledges such a resend without writing it. So the idempotent rows show that sarama
resends a lost-reply batch with the same sequence numbers and does not lose or reorder flows; they do not show that
Kafka de-duplicates. Zero duplicates at the Kafka level is proven only by the cluster runs. `go test` runs in the Docker build, so an image that
loses or duplicates flows in the short version is not built. 30 runs per cell (`SANZU_DUP_RUNS=30`), 90,000 flows each:

| failure | settings | missing | duplicates | reordered |
|---|---|---|---|---|
| restart 5 s | v2.2.7 defaults | 7,864 | 0 | 0 |
| restart 5 s | Sanzu, not idempotent (open=5 / open=1) | 0 / 0 | 0 / 0 | 0 |
| restart 5 s | **Sanzu, idempotent** | **0** | **0** | 0 |
| lost reply (120 / 101 / 91 / 90 events) | v2.2.7 defaults | 0 | 15,800 | 0 |
| lost reply | Sanzu, not idempotent (open=5 / open=1) | 0 / 0 | 10,292 / 10,777 | 0 |
| lost reply | **Sanzu, idempotent** | **0** | **0** | 0 |

The idempotent rows count with the modelled dedupe described above. The mock stores whatever it receives, so this shows the producer's behaviour, not a real broker's; the cluster runs
([docs/benchmarks/goflow2-producer.md](../docs/benchmarks/goflow2-producer.md)) are the proof against Kafka. The drop
counter counts every flow the producer gave up on, those given up during shutdown included.

**How long it rides out an outage.** Not "600 x 100 ms = 60 s". That is one metadata (leader lookup) refresh, and
sarama v1.62.0 runs several in a row before it gives a flow up. Measured with the shipped settings, one flow in flight and
a mock broker that drops the connection and then refuses new ones: the flow was given up after 3 min 3 s (a refresh after
the lost connection, the background refresh that the retry's leader lookup waits behind, then that lookup; each about
61 s), and `retry.max` was never reached. `Close` returned after 4 min 3 s to 4 min 8 s, waiting for one more background
refresh. Connections that hang instead of being refused add sarama's dial timeout (30 s by default) per attempt: read
from the code, not measured. Do not rely on the figure for other failures.

**Shutdown.** `-transport.kafka.closetimeout` (60 s) starts when shutdown begins. When it passes, `Send` stops blocking,
`Close` returns, and every flow not delivered (queued, in flight, or decoded afterwards) is counted and logged as
`kafka producer closed` with `flows_not_delivered` (ERROR when above 0) and `close_deadline_expired=true`. That log line
is the record: the process exits before Prometheus is likely to scrape the counter again. The deadline must stay below
the grace period (`goflow2.terminationGracePeriodSeconds` 90 s, which the chart enforces; compose `stop_grace_period`
90s, which nothing checks). So a restart during a broker outage gives up after 60 s what a running process would have
kept trying to deliver. The bounds:

- Flows are lost **uncounted** (and without that line) only if the process dies before `Close` returns for another
  reason: an OOM kill, node loss, `kill -9`, or a grace period set below the deadline by hand.
- UDP packets still in the kernel's receive buffer at shutdown were never flows to goflow2 and are not counted.
- It can over-count: a flow reported as failed, or still unacknowledged at the deadline, may have been stored.

**Rebuilding.** `make goflow2-image` builds `sanzu-goflow2:<version>` (Docker's `up` builds it too).
To move to another upstream tag, change `GOFLOW2_TAG` and `GOFLOW2_COMMIT` in `build/Dockerfile`,
re-apply the patch to the new tag (`git apply --3way`) and regenerate it. `build/LICENSE.goflow2` is upstream's
BSD-3-Clause notice (Copyright 2021 NetSampler), which a modified binary must keep.
