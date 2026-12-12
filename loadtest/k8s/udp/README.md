# UDP load for the collector: 50k flows/s of NetFlow v9 / IPFIX into goflow2 (PP4b)

`loadtest/k8s/` (PP4a) loads **Kafka -> Connect -> ClickHouse** by producing straight into `flows-raw`. This
directory loads the other half: **UDP -> goflow2 -> Kafka**, to answer one question in the lab window: *does the
patched goflow2 producer (idempotent, acks=all, `maxopenrequests=1`) sustain 50,000 flows/s into `flows-raw` with
its drop counters at 0, and if not, where does it cap?* It sends NetFlow v9 and IPFIX from `PODS` pods inside the
cluster to the collector's **ClusterIP Service** (not the LoadBalancer / k3s ServiceLB address: deploy/helm/README.md),
and measures every stage from the senders to ClickHouse. Built and tested **offline**; it has not run against a
cluster (see "Not verified").

## Files

| File | What |
|---|---|
| `sender.py` | The sender (stdlib python3; encoders from `generator/flowgen.py`). `--selftest` checks encoding, sequence numbers and pacing on loopback. |
| `manifests/udpgen-job.yaml.tmpl` | The Indexed Job: restricted-PSA pods, spread over nodes, `backoffLimit: 0`, requests/limits, readiness on the sender's own `/metrics`. |
| `prepare.sh` | Local, no cluster: renders `out/udpgen-job.yaml`, `out/udpgen-code.yaml` (ConfigMap with `sender.py` + `flowgen.py`), `out/udpgen-params.env`. Reuses `../render.py`. |
| `run.sh` | `check`, `up`, `measure`, `down`, `all`, `status`. |
| `measure.sh`, `summarize.py` | The measurement and the PASS/FAIL with the first stage that falls short. |
| `selftest.sh`, `test/fake-kubectl`, `test/mkrun.py` | Offline tests. |
| `Dockerfile` | Optional image of the sender (default: stock `python:3.13.18-alpine3.24` + the ConfigMap, nothing to build). |
| `../lib.sh` | The knobs (`UDPGEN_*`, `COLLECTOR_*`, `SCRAPE_CMD`; added by this work, the rest are PP4a's). |

## The sender

`RATE` flows/s per pod in `RECORDS` (28) records per datagram: NetFlow v9 datagrams are 1,088 B, IPFIX 1,308 B (limit
1,400 B; 30 records is the most the IPFIX layout allows). `FORMAT=mixed` (default) alternates v9 and IPFIX datagrams on
two sockets (two source ports; goflow2 keys templates by exporter address, version and observation domain). Templates
(data template, options template, options data with `samplingInterval=100`) go in a datagram of their own at start and
every 10 s (`UDPGEN_TEMPLATE_INTERVAL`; PRD C6 wants <= 60 s); they carry no flows and are not counted. v9 sequence =
datagrams sent, IPFIX sequence = data records sent before, as in `flowgen.py`.

**Population.** 100,000 distinct flows (`UDPGEN_POPULATION`), drawn by `flowgen.data_record` from `random.Random(SEED=1)`:
internet hosts (198.51.100.0/24, 203.0.113.0/24, 8.8.0.0/16) <-> own hosts (192.0.2.0/25, 10.0.0.0/24, 10.0.1.0/24,
10.20.0.0/22), the 8 service mixes of `flowgen.py` (443 x3, 80, 53, 22, udp 443, 3306), ifIndex 1/2 (2/3 inbound), fixed
packets and bytes per flow. Every pod uses the same population and walks it in order from offset `index x population/16`;
the pool is built once at start (about 7 CPU-s, 30 MiB). Only the first/last-switched times are written per datagram
(8 durations, 0-10 s, ending 0-1 s ago), so flows always look current. Same seed = byte-identical flows.

**Pacing.** A 10 ms tick; at each tick the flows owed are `RATE x elapsed`, and the sender sends full datagrams until
it has caught up, so a late tick sends a bigger burst. A backlog beyond `MAX_CATCHUP` (2 s of traffic) is forgiven and
counted as `behind` (a stall must not become a flood). `sent` counts only datagrams `sendto()` accepted. Stdout, every
10 s: `sender t=10s interval: 2000 flows/s 71 pkts/s | total: ... errors=0 behind=0 cpu=8%`, and at exit `sender final:
sent N flows in M packets ...`. The same counters are on `:9102/metrics` (`sanzu_udpgen_flows_sent_total`, ...), which
`measure.sh` reads.

**Decoding verified.** Against the Sanzu goflow2 image (`ghcr.io/metajar/sanzu-goflow2:rc-2bcace8`, JSON to a file) in
Docker: 588 flows sent, 588 records out, `NETFLOW_V9` and `IPFIX` in about the right mix, `sampling_rate` 100, flow times
current, `goflow2_flow_process_nf_flowset_records_total{type="DataFlowSet"}` = flows sent exactly (59,864 of 59,864 in
the 5k/s run), no decoder errors.

### What one CPU sends (measured in Docker, `--cpus 1`, python 3.13 alpine, 2026-12-12; the host was at load average 170, so these are conservative)

| Run | Result |
|---|---|
| unpaced (`RATE=0`) to a goflow2 container, 15 s | **1.11 M flows/s** (39.6 k datagrams/s), 1.6 M flows per CPU-second |
| paced 50,000 flows/s, one pod, 20 s | 49,980 flows/s, `behind=0`, **0.22 CPU** |
| paced 5,000 flows/s | 4,998 flows/s, ~0.10 CPU |
| paced 2,000 flows/s | 1,999 flows/s, ~0.08 CPU (the 100 Hz tick costs about 0.07 CPU by itself) |

So one core could send the whole 50k/s about 20 times over; the pod count is chosen for the **number of exporters**,
not for CPU (next section). **Sizing:** request 100m, limit 1 CPU (the limit is for the ~7 CPU-s start-up burst: at a
0.1 CPU limit start-up takes a minute), 64 MiB request / 192 MiB limit (30 MiB used). 25 pods x 2,000/s need about
2 CPU and 0.8 GiB in all; the 10 x 5,000/s of the PP4a layout would need about 1 CPU.

## Design decisions and what they change

- **`sampler_address` is the sender pod's IP.** goflow2 takes the exporter from the UDP source address; the chart's
  enrichment data (exporters, interfaces, prefixes) does not know the pod IPs, so every flow misses the exporter and
  interface lookup. That is acceptable for a producer/collector test but **it changes the enrichment hit ratios compared
  with the Kafka-direct run** (PP4a replays the bench fleet's 240 exporters): the Connect numbers of a UDP run are
  "all exporter misses", not comparable with the PP4a numbers. To compare Connect, use PP4a's run.
- **One Kafka key per sender pod.** goflow2 hashes `sampler_address` to the partition, so `PODS` senders use at most `PODS`
  of the 24 `flows-raw` partitions, with the usual hash skew (10 pods -> about 8 partitions; 25 pods -> most). The
  run book therefore uses **25 pods x 2,000/s**. Fewer pods concentrate the load on few partitions (a Connect and a
  broker-leader skew, which would be a property of the test, not of Sanzu).
- **Sender -> collector spread.** The Service has `sessionAffinity: ClientIP`, so each sender pod sticks to one
  collector pod: 25 senders over 3 collectors is not exactly 3 x 16.7k/s. `summary.txt` lists the decoded rate, drops and
  CPU **per collector pod**; read the busiest one: a collector that caps at, say, 25k/s caps the lab if the affinity
  hands it 30k/s. Rerun with another `PODS` to move the hashing, or set `UDPGEN_TARGET` to a specific pod IP to
  force a split (a pod IP is `kubectl get pod -o wide`; document that in the report).
- **ClusterIP, from inside the cluster**, as deploy/helm/README.md says for the lab: the LoadBalancer path (ServiceLB,
  `externalTrafficPolicy: Local`) is not under test. kube-proxy's conntrack entry per sender socket is the only
  Service-level cost in the path.
- **No extra permissions for the senders**: no CAP_NET_RAW, no hostNetwork (restricted PSA). Source spoofing, which
  `flowgen.py` does with a raw socket, is therefore not used.
- **Collector metrics are read through the API server's pod proxy** (`kubectl get --raw
  /api/v1/namespaces/<ns>/pods/<pod>:8080/proxy/metrics`, and `:9100` for the udp-metrics sidecar, `:9102` for the
  senders): the goflow2 image has no shell (`kubectl exec` cannot run curl in it) and `port-forward` needs one
  long-lived process per pod. It needs RBAC `get` on `pods/proxy`. If that is denied, `SCRAPE_CMD='<cmd>'` runs `<cmd> <pod>
  <port>` and must print the metrics (a port-forward wrapper, `kubectl exec` into a debug pod, ...); `run.sh check`
  tests the scrape first.
- **Only v9/IPFIX are counted as decoded flows**: `goflow2_flow_process_nf_flowset_records_total{type="DataFlowSet"}`,
  the same selector as the `sanzu:collector_flows:rate1m` recording rule (`version=~"9|10"`). A pod restart resets its counters;
  `summarize.py` adds deltas per pod and treats a decrease as a restart.

## Run book (the commands for the window)

Prerequisite: the release is installed with the patched goflow2 (`images.goflow2`, goflow2/README.md "Producer"), and
the PP4a values if you also want Connect/ClickHouse sized as in the Kafka-direct run (`loadtest/k8s/README.md`, step 3).
Check `goflow2.replicas`, `goflow2.resources` (the chart default has **no CPU limit**) and `goflow2.producer.*` and write
them in the report. Run from the repo root.

```sh
export KUBE_CONTEXT=<k3s context> NS=sanzu RELEASE=sanzu
export PODS=25                                   # sender pods (see "One Kafka key per sender pod")

# 0. Local, no cluster: the offline tests (~5 min on a busy host)
loadtest/k8s/udp/selftest.sh

# 1. Preflight (read-only): collectors ready, which producer flags they run (warns if not the patched build), Service, scrape
RATE=5000 loadtest/k8s/udp/prepare.sh && loadtest/k8s/udp/run.sh check

# 2. Smoke: 5,000 flows/s for 2 min (25 pods x 200/s), ~5 min in all. Expect PASS.
RATE=5000 WARMUP=30 WINDOW=120 LOADGEN_SLACK=60 loadtest/k8s/udp/prepare.sh
RATE=5000 WARMUP=30 WINDOW=120 loadtest/k8s/udp/run.sh all

# 3. The 50k run: 3 min warm-up, 15 min window, ~22 min in all. Exit 0 = PASS, 1 = FAIL.
RATE=50000 loadtest/k8s/udp/prepare.sh
RATE=50000 loadtest/k8s/udp/run.sh all
```

`run.sh all` runs `down` even after a FAIL (the senders stop; Connect drains the backlog, the lag in `samples.tsv` shows
how long). Steps separately: `run.sh up`, `run.sh measure`, `run.sh down`; to measure something already running:
`RATE=50000 loadtest/k8s/udp/measure.sh --window 900`. Results: `loadtest/k8s/udp/results/<stamp>/` (gitignored: copy what
goes in a report). A second pass with a different collector layout (`goflow2.replicas`, `goflow2.kind=DaemonSet`) needs
only a `helm upgrade` and a rerun. To find the cap if 50k fails, step the rate (`RATE=20000`, `30000`, `40000`, same `PODS`
if it divides) and keep the first rate that passes.

Knobs (`../lib.sh`): `RATE PODS WARMUP WINDOW LOADGEN_SLACK SAMPLE_INTERVAL TAIL RESULTS_DIR NS RELEASE FULLNAME KUBE_CONTEXT`
and `UDPGEN_FORMAT UDPGEN_RECORDS UDPGEN_POPULATION UDPGEN_TEMPLATE_INTERVAL UDPGEN_PORT UDPGEN_TARGET UDPGEN_IMAGE
UDPGEN_CPU_REQUEST/LIMIT UDPGEN_MEM_REQUEST/LIMIT COLLECTOR_SELECTOR COLLECTOR_METRICS_PORT COLLECTOR_UDP_PORT
SCRAPE_CMD`. The senders run `WARMUP + WINDOW + LOADGEN_SLACK` seconds (1,260 by default).

## What `measure.sh` records, and the verdict

Every `SAMPLE_INTERVAL` (30 s) for `WINDOW` (900 s), into `loadtest/k8s/udp/results/<stamp>/`:

| File | Content |
|---|---|
| `sender.tsv` | per sender pod and sample: flows, datagrams, sendto errors, flows forgiven as `behind` (the pod's own counters) |
| `collector.tsv` | per collector pod and sample: `decoded` (v9/IPFIX data records), `rx_packets` (datagrams read), `dropped_pkts` (`goflow2_flow_dropped_packets_total`), `kafka_dropped` (`goflow2_kafka_dropped_flows_total`), `buffered`/`buffer_cap` (`goflow2_kafka_buffered_messages` / `_buffer_capacity_messages`), `decoder_errors`, `rcvbuf_errors` and `udp_in` (kernel, from the udp-metrics sidecar: `node_netstat_Udp(6)_RcvbufErrors`, `_InDatagrams`); `NA` = series absent |
| `samples.tsv` | per sample: sums of the above (`sent decoded dropped_pkts kafka_dropped rcvbuf_err`) and `produced` (sum of flows-raw log-end offsets), `committed`, `lag`, `uncommitted`, `shard0`/`shard1` (`count()` of `sanzu.flows_local` on replica 0 of each shard), as PP4a |
| `cpu.tsv` | `kubectl top pod`: CPU (m) and memory (MiB) per pod and component (goflow2, connect, clickhouse, keeper, kafka, kafka-ops, udpgen) |
| `summary.txt/json` | the verdict, the rates, per-collector table, CPU per component |
| `collector-spec.txt` | the collector pods' node, image and **flags** (the producer settings under test) |
| `stored-per-minute.tsv`, `pods-*.txt`, `nodes-top-*.txt`, `restarts.txt`, `udpgen-job-status.json`, `senders-end.txt`, `collector-logs.txt`, `collector-error-lines.count`, `connect-claim-waiting.count`, `params.txt`, `measure.log`, `kafka.err` | end-of-run evidence |

**PASS** needs all of (`summarize.py`; 0.98 x is `--ratio`):

1. senders sent >= 0.98 x `RATE` over the window (else the generator was the limit, not Sanzu);
2. goflow2 decoded >= 0.98 x sent;
3. flows-raw gained >= 0.98 x `RATE` per second (log-end offsets);
4. `goflow2_flow_dropped_packets_total` and `goflow2_kafka_dropped_flows_total` delta 0;
5. kernel UDP loss <= 0.1 % of datagrams (the `SanzuCollectorUdpLoss` threshold; a smaller loss is a note);
6. ClickHouse stored >= 0.98 x `RATE` over the last 10 min; 7. consumer lag not growing (slope <= 0.5 % of `RATE`/s).

On FAIL the first stage that falls short is named, in this order: **sender, kernel/UDP, goflow2 decode, goflow2 Kafka
producer, Connect, ClickHouse**; later shortfalls are printed as "downstream, expected". A goflow2-side shortfall (decoded
< sent, queue drops, kernel loss) is attributed by what the collector shows: **producer** if it gave up on flows
(`kafka_dropped` > 0) or its buffer filled to 10 % (`buffered`/`buffer_cap`): the producer is slower than decode, the
decode pipeline stalls, then the UDP queue (`queueSize` 1500) drops; **decode** if there are queue drops or decoder errors
with a drained buffer; **kernel/UDP** if the datagrams were lost in the kernel buffer (`RcvbufErrors`) or between sender
and socket (datagrams read < 98 % of sent) with a drained buffer and no queue drops. These are heuristics from counters, not
a profile: confirm with the per-collector CPU (a collector at its CPU limit while the buffer is empty is decode-bound) and
`collector-logs.txt` (`Failed to produce`).

Reading the cap if the producer is the limit: the idempotent producer allows **one unacknowledged produce request per
broker** (`maxopenrequests=1`), so each broker connection moves one batch per round trip (TLS + SCRAM listener, acks=all
waits for the in-sync replicas). The ceiling is then about `batch size / round-trip time` per collector pod x brokers it
leads; `goflow2.flushFreq` (1 s) and sarama's batch limits set the batch. The numbers to quote: decoded/s per pod,
`buffered_max`, produced/s, and the round trip if known (`kafka-producer` metrics are not scraped here).

## Not verified (first things to look at in the window)

Built with no cluster access, from the chart's source and Docker tests, not observed on the cluster:

- That the cluster can pull `python:3.13.18-alpine3.24` (else build `Dockerfile` and set `UDPGEN_IMAGE`).
- **API-server pod proxy scraping** of ports 8080/9100/9102 (RBAC `pods/proxy`; `run.sh check` tests the goflow2 one) and the
  `kubectl top`, Kafka-probe and Altinity-label calls inherited from PP4a (see `../README.md`, "Not verified").
- The fake-kubectl selftest proves the parsing and the verdict logic on canned metrics; it does not prove the real
  goflow2 series names on the cluster build: the selectors are the ones of `prometheus/rules/sanzu-recording.yaml`
  (`goflow2_flow_process_nf_flowset_records_total{type="DataFlowSet"}`), and the producer's `goflow2_kafka_*` series come
  from `goflow2/build/patches/0001-*.patch`. If `kafka_dropped` is `NA` the collectors are the stock image (warning in `measure.log`).
- That 25 senders over the ClientIP-affine Service spread acceptably over the collectors (see per-collector table), and
  that the kube-proxy/CNI path forwards 1,800 datagrams/s per collector without loss (kernel loss is visible only if the
  `udp-metrics` sidecar is enabled; the senders cannot see loss).
- Docker host numbers for sender CPU were taken at load average 170; the cluster nodes will do better, not worse.
- The enrichment (hit ratios, geo) of a UDP run is all-miss for the exporter, see above; Connect/ClickHouse CPU under
  this load is therefore not comparable with PP4a's.
- A real exporter's burstiness: the senders are smooth (10 ms ticks). Real exporters flush in bursts, which stresses the
  kernel receive buffer more than this does.
