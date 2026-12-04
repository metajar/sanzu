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
