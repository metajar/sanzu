# generator

Service `generator` in `deploy/docker/collector.yaml`: mock flow exporters
that send to `goflow2:2055`. It runs with `deploy.replicas: 2`; each replica
is one exporter, and goflow2 records the replica's container IP as
`sampler_address`.

## Image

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

## Why not the IPFIX generator (first choice)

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
