# generator

Demo flow sources for the Docker stack: `generator` (NetFlow v5) and
`sflow-demo` (sFlow).

## generator (nflow-generator)

Service `generator` in `deploy/docker/collector.yaml`: mock flow exporters
that send to `goflow2:2055`. It runs with `deploy.replicas: 2`; each replica
is one exporter, and goflow2 records the replica's container IP as
`sampler_address`.

Its records have ifIndex 0 and sampling rate 0 and come from addresses that are
not in the inventory, so they have no interface boundary. The dashboards' default
Count ("Entering at the edge") does not show them; the `sflow-demo` service
(last section) covers that.

### Image

`networkstatic/nflow-generator@sha256:e8a187f9f68abc8bf45b26d2091a9dc3baa63feea5048d8608e1f42c2f6146fd`
(Apache-2.0, source https://github.com/nerdalert/nflow-generator). The only
published tag is `latest` (2024-05-07), so the image is pinned by digest.
Run unmodified with `-t goflow2 -p 2055`; no config and no job to start.

- Protocol: NetFlow v5. Each datagram carries 8 or 16 random records of mixed
  traffic (HTTP, SSH, DNS, MySQL, ...), random src/dst IPs, ports and ASes.
- Rate: about 20 flows/s per replica (about 40/s for two). There is no rate
  flag; scale with more replicas (`--scale generator=N`).
- Memory: about 2 MiB per replica (limit 128M).
- Quirks: packets and octets are `rand.Intn(max)`, so the occasional record
  has 0 bytes or 0 packets. `sampling_rate` is 0 and `in_if`/`out_if` are 0.
  The target name is resolved at start; `depends_on: goflow2 (healthy)` and
  `restart: unless-stopped` cover ordering.

### Why not the IPFIX generator (first choice)

`ghcr.io/wenisch-tech/ipfix-generator:0.6.9` (digest
`sha256:0af2bf65b1b1a3ca3b93ca5d9d61976ef5e4b61874f9dee5b6a34f6e252f622e`)
was tried first. goflow2 v2.2.7 decodes its output fine (type `IPFIX`,
`IPV4_FIVE_TUPLE` template, correct sampler address). It was dropped because
it cannot run as a long-lived generator inside the 128M limit:

1. It is a Spring Boot JVM that already uses ~127 MiB of 128 MiB when idle.
2. Every sent packet is appended to an in-memory per-job history list (with
   the full message text) that is never trimmed, and there is no API to
   delete jobs. With 3 continuous jobs at 100 pps it hit
   `java.lang.OutOfMemoryError` and GC thrashing (~380% CPU) in about 80 s.
3. A job sends the same flow record every time (only timestamps change),
   so it needs many jobs for any variety, which makes item 2 worse.
4. Jobs live in memory, so every container restart needs a one-shot service
   to POST `/api/jobs` again to each replica.

Raising the memory limit only delays the OOM. If IPFIX coverage is needed
later, revisit (e.g. pmacct `nfprobe_version: 10` replaying a pcap).

## sflow-demo (`sflow_demo.py`)

Service `sflow-demo` in `deploy/docker/demo.yaml`: two sFlow v5 agents in one
`python:3.13.18-alpine3.24` container (standard library only, about 7 MiB,
limit 64M). sFlow carries the agent address in the datagram, and goflow2 v2.2.7
records it as `sampler_address` whatever the UDP source, so the agents can be
the sample exporters of `connect/data/exporters.csv`:

| Agent | Inventory name | Rate in the samples | ifIndex 1 | ifIndex 2 |
|---|---|---|---|---|
| 192.0.2.1 | edge-2 | 1000 | ge-0/0/0 peering-ix, external | ge-0/0/1 office-lan, internal |
| 192.0.2.2 | edge-3 | 512 | ge-0/0/0 transit-b, external | ge-0/0/1 branch-lan, internal |

Each agent sends one datagram per second with 8 flow samples, each one raw
Ethernet/IPv4/TCP-or-UDP header. About two thirds enter on ifIndex 1 (internet
hosts in 198.51.100.0/24, 203.0.113.0/24 and 8.8.0.0/16 to own prefixes from
`prefixes.csv`), the rest leave on it. So every enrichment processor hits, and
Traffic overview and Top talkers show traffic with their default Count.
Env: `TARGET` (goflow2), `PORT` (6343), `SAMPLES` (8), `INTERVAL` (1.0 s).
`python3 generator/sflow_demo.py --selftest` checks the encoding without sending.

If the sample inventory rows for 192.0.2.1/2 change, the demo still sends but
its flows lose names or boundaries; keep the rows in step with this table.
