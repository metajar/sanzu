# goflow2

Collector service `goflow2` in `deploy/docker/collector.yaml`, image
`netsampler/goflow2:v2.2.7` (BSD-3-Clause). Do not use the `latest` or `v2`
tags: they are not release builds.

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
| `-transport.kafka.version` | `2.8.0` | sarama (v1.38.1 in goflow2) protocol level. Verified against apache/kafka 4.4.0: produce works. Kafka 4 dropped only very old API versions, which 2.8.0 does not use. |
| `-transport.kafka.flushfreq` | `1s` | Default is 5 s; shorter keeps end-to-end latency low. |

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
  packet, i.e. the exporter's container IP inside Docker.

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
   `docker compose --env-file .env -f deploy/docker/compose.yaml up -d --force-recreate goflow2`.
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
2 x N x ~9.3 kB = 28 MB live heap for N = 1500. Measured 2026-12-08 (slot s20, host load 18-27,
other agents run stacks on the host) under the hardest flood we could construct - 8900-byte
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
