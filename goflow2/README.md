# goflow2

Collector service `goflow2` in `deploy/docker/collector.yaml`, image
`netsampler/goflow2:v2.2.7` (BSD-3-Clause). Do not use the `latest` or `v2`
tags: they are not release builds.

## Flags

| Flag | Value | Why |
|---|---|---|
| `-listen` | `netflow://:2055,sflow://:6343` | NetFlow v5/v9 and IPFIX all arrive on `netflow://`; sFlow on 6343. |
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
the counters rise.

**Not counted:** loss on the network, on the host's interface, or in Docker's published-port path
(`docker-proxy` has its own socket in the host namespace, and its drops show only in the host's
`nstat`).

**Known limit: a hard flood can run goflow2 out of memory.** Packets goflow2 has read but not
yet decoded wait in an in-memory queue of up to `queue_size` = 1,000,000 packets per listener
(the default), each with a 9000-byte buffer, which is far more than the memory limit. A 3 s flood
of about 600,000 packets/s OOM-killed it in Docker (256M). When the queue is bounded
(`?queue_size=N` on `-listen`; budget about 9 kB x N per listener) the excess is dropped and
counted in `goflow2_flow_dropped_packets_total` instead (`SanzuCollectorReceiveDrops`). The
shipped config does not set it. A restart in Docker also restarts these counters at 0.

**When it fires**

1. Check goflow2's CPU: a starved collector reads its sockets too slowly.
2. Raise the socket buffer **on the Docker host**:
   `sysctl -w net.core.rmem_default=8388608 net.core.rmem_max=8388608` (persist it in
   `/etc/sysctl.d/`). goflow2 v2.2.7 does not set its own buffer size, so its sockets get
   `rmem_default`; raising `rmem_max` alone changes nothing. A container cannot set it
   (`sysctls:` fails for it). Then recreate goflow2, since the size applies when a socket opens:
   `docker compose --env-file .env -f deploy/docker/compose.yaml up -d --force-recreate goflow2`.
3. With many exporters, open more sockets, each with its own buffer:
   `-listen=netflow://:2055?count=8,sflow://:6343?count=4`. One exporter always lands on one
   socket.

If goflow2 is restarted by Docker on its own (a crash), the sidecar is briefly left in the old,
empty namespace; its healthcheck notices, ends it, and it restarts in the new one. If it does not
come back, `SanzuTargetDown` fires for job `goflow2-udp`, and
`up -d goflow2-netstat` (with `--force-recreate`) fixes it.

