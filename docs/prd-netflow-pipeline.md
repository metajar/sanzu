# PRD: Sanzu Netflow Collector Pipeline

| | |
|---|---|
| Status | Draft for review |
| Date | 2026-12-04 |
| Repo | `sanzu` |
| Open inputs | None |

## 1. Summary

Sanzu is a self-hosted flow telemetry pipeline. Network devices export NetFlow v9, IPFIX and sFlow to a pool of goflow2 collectors, which publish protobuf to Kafka. A Redpanda Connect pipeline decodes each flow, runs it through a chain of enrichment processors, and inserts it into ClickHouse, where rollup tables keep long history cheap. Grafana is the only UI in v1.

The system is assembled from existing open-source projects. v1 contains no custom services: the `sanzu` repo holds configuration, SQL, pipelines, dashboards and deployment manifests. (Since 0.2.0 it also holds Go code: Sanzu's own builds of goflow2 and Redpanda Connect, see [versions.md](versions.md).)

Every tier scales by adding units (collector replicas, Kafka partitions, ETL replicas, ClickHouse shards) with no redesign.

## 2. Goals

1. Give network engineers capacity and peering analysis over a year of history.
2. Support ad-hoc forensics over full-detail flows for 15 days ("who talked to this IP last Tuesday").
3. Scale linearly. v1 is validated at 50,000 flows/s; the design is load-tested to 500,000 flows/s.
4. Make flows queryable within 60 seconds of receipt, with under 0.1% loss between collector and ClickHouse.
5. Run with one command in Docker for testing, and on Kubernetes in production.
6. Make enrichment easy to change: each enrichment is its own processor that can be added, replaced or removed without touching the others.

## 3. Non-goals (v1)

- Alerting on traffic, DDoS detection, or any real-time detection.
- Usage billing or any use requiring exact accounting.
- Multi-tenancy, or offering this as a service.
- A custom web console. Grafana only.
- BGP enrichment via BMP (AS path, communities). Deferred to v2.
- Hot/cold storage tiering to object storage. Documented later option.
- Regional collector deployments. The design allows them; v1 is one central site.

## 4. Users

Network engineers of one organization, single tenant. Access is through Grafana behind existing SSO.

## 5. Architecture

```
 exporters (NetFlow v9 / IPFIX / sFlow, sampled)
        |  UDP to one virtual IP
        v
 L4 UDP load balancer  (source-IP hash, source IP preserved)
        |
        v
 goflow2 collectors  (stock binary, N replicas)
        |  protobuf, keyed by exporter address
        v
 Kafka  topic: flows-raw (24 partitions, 24-48h retention)
        |                         \
        v                          -> flows-dlq (undecodable messages)
 Redpanda Connect  (N replicas, one consumer group)
   - decode protobuf, normalize fields
   - enrichment processors, one per concern:
     exporter, interface, GeoIP/ASN, own-prefix
        |  batched inserts, offsets committed after ack
        v
 ClickHouse  (shards x 2 replicas, Keeper x 3)
   - stores flows already enriched
   - raw table -> materialized views -> 1m / 5m / 1h rollups
        |
        v
 Grafana  (official ClickHouse data source, dashboards as code)

 Prometheus scrapes every tier.
```

## 6. Scale and service targets

| Target | Value |
|---|---|
| v1 validated throughput | 50,000 flows/s sustained, raised as needed |
| Design load-test ceiling | 500,000 flows/s |
| Ingest latency | Queryable within 60 s of receipt |
| Loss, collector to ClickHouse | Under 0.1% |
| Delivery | At-least-once; rare duplicates accepted (0.1.x). Since 0.2.0: exactly-once into raw by default, at-least-once as a mode: [delivery.md](delivery.md) |
| Replay buffer | 24-48 h of raw flows in Kafka |

"Infinite horizontal scale" is defined as: each tier grows by adding replicas, partitions or shards, and none requires a redesign or a schema change to do so.

The 50,000 to 500,000 flows/s range is the agreed working target. It is expected to rise as the network grows, and raising it must only require adding units.

## 7. Requirements by tier

### 7.1 Collection (goflow2)

- C1. Run the stock goflow2 v2 binary, configured by flags. No custom mapping file is expected. A custom wrapper built on goflow2 as a library is permitted only if a requirement cannot be met otherwise. (Since 0.2.0: a Sanzu build of goflow2 v2.2.7 with more Kafka producer settings, and a mapping file that sets the Kafka key: [goflow2/README.md](../goflow2/README.md).)
- C2. Accept NetFlow v9, IPFIX and sFlow from Cisco, Arista, MikroTik, Juniper and Linux exporters. goflow2 decodes all of these natively.
- C3. Publish protobuf to the `flows-raw` Kafka topic, keyed by exporter address.
- C4. Run as a multi-replica Deployment behind an L4 UDP load balancer that hashes on source IP and preserves it (MetalLB or Cilium in BGP mode, `externalTrafficPolicy: Local`). NetFlow v9 and IPFIX templates are per exporter, so all packets from one exporter must reach the same pod.
- C5. Exporters target a single virtual IP.
- C6. Exporters must use an active flow timeout of 60 s or less. Template refresh should also be 60 s or less so a restarted collector pod recovers quickly.
- C7. Expose Prometheus metrics, including receive drops and decode errors.

### 7.2 Transport (Kafka)

- K1. Dedicated Apache Kafka in KRaft mode, run by the Strimzi operator on Kubernetes; a single broker in Docker.
- K2. Topic `flows-raw`: protobuf, 24 partitions, replication factor 3, retention 24-48 h.
- K3. Topic `flows-dlq` for messages the ETL cannot decode.
- K4. No enriched topic in v1. The ETL writes straight to ClickHouse.
- K5. Partition count is revisited at the load test, including skew from keying by exporter.

### 7.3 ETL (Redpanda Connect)

- E1. Use Redpanda Connect with Apache-2.0 (Community and Certified) components only. No enterprise connectors.
- E2. Keep pipelines compatible with Bento (MIT fork) as an exit path.
- E3. The pipeline decodes protobuf, normalizes fields, runs the enrichment processors (section 7.5), and inserts in batches.
- E4. Commit Kafka offsets only after ClickHouse acknowledges the batch.
- E5. Route undecodable messages to `flows-dlq`.
- E6. A flow that a processor cannot enrich (unknown exporter, unknown interface, lookup failure) is stored and flagged, never dropped.
- E7. Scale by adding replicas in one consumer group.
- E8. Benchmark gate: if Connect cannot sustain 50,000 flows/s into ClickHouse (section 10), replace it with a small custom Go consumer. This is the one planned exception to "no custom services".
  - Note (2026-12-05): load test B did not meet the gate on one 16-vCPU host (about 32,000 flows/s, CPU-bound). The owner decided to keep Redpanda Connect and scale it horizontally with replicas; the Go consumer will not be built. Sizing from the shipped configuration: [docs/benchmarks/load-test-b.md](benchmarks/load-test-b.md#sizing).

### 7.4 Storage (ClickHouse)

- S1. Self-hosted with the Altinity operator and ClickHouse Keeper (3 nodes). Two replicas per shard.
- S2. All tables are replicated and fronted by distributed tables from day one, including the single-shard Docker setup, so adding shards needs no schema change.
- S3. Connect writes to the distributed table with random shard distribution. Direct per-shard writes are a documented later optimization. (Since 0.2.0 `flows` is sharded by Kafka partition and offset, not at random.)
- S4. Adding a shard requires no rebalancing: new data spreads evenly, old data ages out by TTL.
- S5. Tables and retention:

| Table | Resolution | Retention | Contents |
|---|---|---|---|
| `flows` | Per flow | 15 days | All columns, including addresses and ports |
| `flows_1m` | 1 minute | 7 days | No addresses or ports |
| `flows_5m` | 5 minutes | 90 days | No addresses or ports |
| `flows_1h` | 1 hour | 1 year | No addresses or ports |

- S6. `flows` is sorted by time received, then exporter and interfaces, and partitioned by time so expiry drops whole partitions.
- S7. Rollups are summing tables keyed on every remaining dimension, each fed by a materialized view from `flows`.
- S8. Bytes and packets are stored as reported, with the sampling rate per flow. Scaling is applied at query time.
- S9. Schema changes are numbered SQL files in `sanzu`, applied cluster-wide by an init container (Docker) or a Job (Kubernetes). Changes are additive. A destructive change needs a written migration plan.
- S10. Backups: none for `flows`. `flows_5m` and `flows_1h` are backed up daily to object storage.

### 7.5 Enrichment

All enrichment happens in the Connect pipeline, as a chain of processors. ClickHouse receives flows already enriched and does no lookups of its own.

Each processor owns one concern end to end. How it gets its data, how it caches it, and how it keeps it fresh are the processor's own business. The pipeline only relies on the contract below.

v1 processors:

| Processor | Adds |
|---|---|
| Exporter | Exporter name, site, role |
| Interface | Name, description, speed and boundary for the in and out interfaces |
| GeoIP/ASN | Country and AS number for source and destination |
| Own-prefix | Name, site, role and tenant for source and destination |

Processor contract:

- N1. One processor per concern. Processors do not depend on each other's output, so any one can be added, replaced or removed alone.
- N2. A processor owns its data source and its freshness. The PRD does not prescribe the source (file, API, SNMP, database) or the refresh method.
- N3. A processor never blocks the pipeline on a slow or failed source. It answers from its cache, and on a miss it leaves its fields empty and flags the flow (E6).
- N4. Each processor exposes metrics: lookups, misses, errors, and age of its data.
- N5. Each processor declares the columns it fills. Adding a processor that needs new columns comes with an additive migration (S9).
- N6. Processors are built from stock Connect components where possible. A custom Go plugin is allowed when a processor needs one; that means shipping our own Connect build.
- N7. AS number rule for the GeoIP/ASN processor: use the flow's AS when non-zero, otherwise the lookup result.

### 7.6 Visualization (Grafana)

- G1. Official Grafana ClickHouse data source, using a read-only ClickHouse user.
- G2. Dashboards are provisioned from `sanzu`.
- G3. Each dashboard selects its table (`flows`, `flows_1m`, `flows_5m`, `flows_1h`) from the chosen time range through a variable.
- G4. v1 dashboards:
  1. Traffic overview
  2. Top talkers by AS, country and prefix
  3. Per exporter and per interface
  4. Raw flow search
  5. Pipeline health

### 7.7 Monitoring

- M1. Prometheus scrapes goflow2, Kafka, Connect and ClickHouse.
- M2. Alerts on Kafka consumer lag and collector drops.
- M3. The pipeline health dashboard shows flows/s per tier, lag, drop and DLQ rates, and insert latency.
- M4. UDP loss ahead of the collector is measured where possible but is not recoverable.

### 7.8 Security

- X1. Kubernetes: TLS and authentication on Kafka and ClickHouse, read-only ClickHouse user for Grafana, Grafana behind existing SSO.
- X2. Docker: plaintext and default credentials, for local testing only.
- X3. No special privacy constraints on IP addresses. Full addresses and ports exist only in `flows` for 15 days.

### 7.9 Deployment

- D1. Docker Compose brings up the full stack, including a flow generator, with one command.
- D2. Kubernetes deployment through Helm charts, using the Strimzi and Altinity operators.
- D3. One central site in v1.

## 8. Data model: v1 columns

| Group | Columns |
|---|---|
| Time and sampling | Time received, flow start, flow end, sampling rate |
| Exporter | Address, name, site, role |
| Interfaces (in and out) | Name, description, speed, boundary |
| Endpoints (source and destination) | Address, port, AS, country, own-prefix name, site, role, tenant |
| Traffic | IP version, protocol, TCP flags, ToS, forwarding status, bytes, packets |

Time received at the collector is the bucketing time. Exporter timestamps are stored but not used for bucketing.

Not in v1: VLAN, MAC addresses, MPLS labels, NAT translations, next hop.

## 9. Repository contents

`sanzu` holds everything, with no custom services in v1:

- Docker Compose stack
- Helm charts
- ClickHouse migrations (numbered SQL)
- Redpanda Connect pipelines
- goflow2 configuration
- Enrichment processor definitions and any data files they choose to use
- Grafana dashboards and provisioning
- Flow generator configuration
- Documentation, including this PRD

## 10. Testing and benchmarks

- T1. Synthetic NetFlow from an off-the-shelf generator in the Docker stack.
- T2. No packet captures are available, so real template behavior is first exercised in the pilot (milestone 6), not in Docker.
- T3. v1 acceptance requires one real device per platform (Cisco, Arista, MikroTik, Juniper, Linux) validated end to end in the pilot.
- T4. Load test A: UDP into the collectors, to size the collection tier.
- T5. Load test B: protobuf injected straight into Kafka, to isolate Connect and ClickHouse.
- T6. The Connect go/no-go gate (E8) is load test B at 50,000 flows/s with every enrichment processor enabled.
- T7. Hardware sizing and a cost-per-flow figure are outputs of the 500,000 flows/s test.

## 11. Milestones

No dates. Each milestone has an exit criterion.

| # | Milestone | Exit criterion |
|---|---|---|
| 1 | Docker stack end to end | One command starts the stack; generated flows appear in ClickHouse |
| 2 | Schema, rollups, dashboards | All four tables populate; dashboards 1-4 render from the correct table per time range |
| 3 | Enrichment | All four processors in 7.5 meet the contract; unenrichable flows are flagged, not dropped |
| 4 | Benchmark gate | Load test B passes at 50,000 flows/s with all processors on, or the Go consumer fallback is chosen |
| 5 | Helm charts with high availability | Killing any single pod loses no acknowledged data; monitoring and alerts are live |
| 6 | Production pilot | A subset of real exporters, one per platform, meets the section 6 targets for two weeks |
| 7 | Full rollout | All exporters onboarded; 500,000 flows/s test done; sizing documented |

## 12. Decision log

| Decision | Choice | Why |
|---|---|---|
| Storage engine | ClickHouse | High-cardinality flow data |
| Collector | Stock goflow2 v2; since 0.2.0 a Sanzu build of it | Proven; BSD-3-Clause; decodes all five exporter platforms natively |
| Transport | Dedicated Kafka (Strimzi, KRaft) | Decouples tiers; replay buffer |
| ETL | Redpanda Connect, Apache-2.0 parts, Bento-compatible | Config-driven enrichment; exit path if licensing changes |
| ETL fallback | Custom Go consumer behind a benchmark gate | Insert throughput through a generic SQL output is the main unknown |
| Enrichment | All in Connect, one self-contained processor per concern | Each processor owns its source and freshness; easy to add or swap |
| Schema approach | Akvorado's ideas, DDL written from scratch | AGPL-3.0: reuse concepts, copy nothing |
| Retention | 15 d raw, 7 d / 90 d / 1 y rollups | Akvorado's defaults; fast queries without storing detail forever |
| Sharding | Random via distributed table; since 0.2.0 raw flows by Kafka partition and offset | No rebalancing when shards are added |
| Delivery | At-least-once (0.1.x); exactly-once into raw is the default since 0.2.0, see [delivery.md](delivery.md) | The original decision: exactly-once cost was not justified for sampled data. Revisited because crash replays measurably double-counted |
| Time basis | Time received | Exporter clocks and long flows are unreliable for bucketing |
| AS source | Flow AS, then processor lookup | Routers often report zero |
| ClickHouse hosting | Self-hosted, Altinity operator | Control and cost at scale |
| UI | Grafana with official ClickHouse plugin | No UI to build |
| Site model | One central deployment | Simplest; regional collectors possible later |

## 13. Risks

1. **Connect throughput with enrichment in-line.** Every lookup now costs ETL CPU, and insert throughput through a generic SQL output is unproven at target rates. Covered by the milestone 4 gate, run with all processors on.
2. **No pre-production test with real exporters.** Without packet captures, vendor-specific behavior (template quirks, sampling-rate reporting) is first seen in the pilot. The pilot must include one device per platform.
3. **Processor data going stale.** Freshness is each processor's job (N2). The data-age metric (N4) is how a stale processor gets noticed.
4. **Partition skew.** Keying by exporter can overload a partition if a few exporters dominate. Checked at the load test (K5).
5. **Collector restarts.** A restarted goflow2 pod drops NetFlow v9 and IPFIX data until templates are re-sent. Short template refresh (C6) limits the gap.
6. **Uneven rollups after adding shards.** `flows_1h` stays lopsided for up to a year after a shard is added. Expected to be harmless given its size; confirm at the 500,000 flows/s test.
7. **Licensing.** Akvorado is AGPL-3.0. This project uses design ideas from it and copies no code. A line-by-line comparison with the Akvorado source (commit `eada76f`, 2026-12-25) found only import lists, common one-line statements, shared library versions and standard Grafana dashboard JSON in common. Sanzu is released under Apache 2.0. Keep it so: do not copy Akvorado code into this repository.
8. **Duplicates.** In 0.1.x (and the `at-least-once` mode) a crash can double-count a batch. Acceptable under the non-goals; would not be for billing. The exactly-once mode (the default since 0.2.0) removes the duplicate in raw and keeps rollups exact except after an in-ClickHouse write failure ([delivery.md](delivery.md)).

## 14. Credits

The multi-resolution table layout and materialized-view rollups follow the design described publicly by the Akvorado project (https://github.com/akvorado/akvorado). No Akvorado code or SQL is included in this repository.
