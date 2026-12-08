# generator

Demo flow sources for the Docker stack: `flowgen` (sFlow, NetFlow v9, IPFIX)
and `generator` (NetFlow v5).

## flowgen (`flowgen.py`)

Service `flowgen` in `deploy/docker/demo.yaml`: a standard-library Python
sender (`python:3.13.18-alpine3.24`, limit 64M) that stands in for four of the
sample exporters of `connect/data/exporters.csv`.

| Exporter | Inventory name | Format | UDP port | Rate | ifIndex 1 (external) | ifIndex 2 (internal) |
|---|---|---|---|---|---|---|
| 192.0.2.1 | edge-2 | sFlow v5 | 6343 | 1000 | ge-0/0/0 peering-ix | ge-0/0/1 office-lan |
| 192.0.2.2 | edge-3 | sFlow v5 | 6343 | 512 | ge-0/0/0 transit-b | ge-0/0/1 branch-lan |
| 192.0.2.3 | edge-4 | NetFlow v9 | 2055 | 100 | ge-0/0/0 transit-c | ge-0/0/1 warehouse-lan |
| 192.0.2.4 | edge-5 | IPFIX | 2055 | 2000 | xe-0/0/0 transit-d | xe-0/0/1 campus-lan |

Each exporter sends one packet per second with 8 records. About two thirds enter
on ifIndex 1 (internet hosts in 198.51.100.0/24, 203.0.113.0/24 and 8.8.0.0/16
to own prefixes from `prefixes.csv`), the rest leave on it. So every enrichment
processor hits, and Traffic overview and Top talkers show traffic with their
default Count. If the inventory rows for 192.0.2.1-4 change, flowgen still sends
but its flows lose names or boundaries; keep the rows in step with this table.

| Env | Default | Meaning |
|---|---|---|
| `FORMATS` | `sflow,netflow9,ipfix` | Comma list; any one or several |
| `TARGET` | `goflow2` | Collector host |
| `NETFLOW_PORT` | `2055` | NetFlow v9 and IPFIX |
| `SFLOW_PORT` | `6343` | sFlow |
| `SAMPLES` | `8` | Records per packet (v9/IPFIX capped at 25 to stay under the MTU) |
| `INTERVAL` | `1.0` | Seconds between packets per exporter |
| `TEMPLATE_INTERVAL` | `10` | Seconds between template and sampling-option re-sends |

`python3 generator/flowgen.py --selftest` (part of `make test`) encodes and
checks every format without sending. `make test-flowgen` checks the stored rows
of each exporter in the running stack.

### Templates and sampling rate (v9, IPFIX)

The first packet and then one every `TEMPLATE_INTERVAL` seconds carry the data
template, an options template (scope: v9 System, IPFIX observationDomainId) and
an options data record with `samplingInterval` (34) and `samplingAlgorithm`
(35). goflow2 stores the rate per exporter address, version and source id /
observation domain (fixed at 256) and puts it on every later record. After a
goflow2 restart, data records are dropped until the next template send.
The inventory rows of 192.0.2.3/4 have no default rate, so a stored rate of
100 or 2000 can only have come from the packets.

### Source addresses and NET_RAW

sFlow carries the agent address inside the datagram. For NetFlow v9 and IPFIX,
goflow2 v2.2.7 always records the UDP source address as `sampler_address` (the
mapping file cannot override it), and a container's address changes between
starts, so no inventory row could describe it. flowgen therefore builds the IPv4
and UDP headers itself and sends v9/IPFIX from a raw socket with source
192.0.2.3 / 192.0.2.4. That needs `CAP_NET_RAW`. Docker gives capabilities to
root only, so the container runs as root with every other capability dropped, a
read-only filesystem, `no-new-privileges` and no published ports.

Without the capability flowgen prints one warning and uses a normal UDP socket.
sFlow is unaffected; v9 and IPFIX arrive from the container's own address, with
rates and ifIndexes but no inventory names.

### Memory

flowgen keeps no history of what it sent: its only state is two sequence
counters and a timestamp per exporter, so memory is flat whatever the run
length (about 9 MiB). Keep it that way; see the next section for what happens
otherwise.

## generator (nflow-generator)

Service `generator` in `deploy/docker/collector.yaml`: mock flow exporters
that send to `goflow2:2055`. It runs with `deploy.replicas: 2`; each replica
is one exporter, and goflow2 records the replica's container IP as
`sampler_address`.

Its records have ifIndex 0 and sampling rate 0 and come from addresses that are
not in the inventory, so they have no interface boundary. The dashboards' default
Count ("Entering at the edge") does not show them; the `flowgen` service
(above) covers that.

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

## Why not the Java IPFIX generator

`ghcr.io/wenisch-tech/ipfix-generator:0.6.9` (digest
`sha256:0af2bf65b1b1a3ca3b93ca5d9d61976ef5e4b61874f9dee5b6a34f6e252f622e`)
was tried first. goflow2 v2.2.7 decodes its output, but it ran out of memory
inside a 128M limit:

1. It is a Spring Boot JVM that already uses ~127 MiB of 128 MiB when idle.
2. The leak: every sent packet is appended to an in-memory per-job history list
   (with the full message text) that is never trimmed, and there is no API to
   delete jobs. With 3 continuous jobs at 100 pps it hit
   `java.lang.OutOfMemoryError` and GC thrashing (~380% CPU) in about 80 s.
3. A job sends the same flow record every time (only timestamps change),
   so it needs many jobs for any variety, which makes item 2 worse.
4. Jobs live in memory, so every container restart needs a one-shot service
   to POST `/api/jobs` again to each replica.

Raising the memory limit only delays the OOM, so `flowgen.py` replaces it.
