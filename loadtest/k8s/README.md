# 50k flows/s on the k3s cluster (PP4a)

A load generator and a measurement script for the Sanzu Helm release on the k3s lab cluster
(2 workers x 16 CPU; chart `deploy/helm/sanzu`, namespace `sanzu`, release `sanzu`; Strimzi Kafka
on the TLS + SCRAM listener). It runs the **same loader as the Docker load test**
(`loadtest/gen_data.py` -> `loader.yaml`, Redpanda Connect `generate` -> `kafka_franz`) as `PODS`
Kubernetes Job pods, each producing `RATE/PODS` flows/s into `flows-raw`, and measures what Connect
and ClickHouse sustain. nflow-generator and the UDP path are not involved: like the Docker bench this
measures Kafka -> Connect -> ClickHouse.

Nothing here touches the cluster except `run.sh`, `measure.sh` and your `helm`/`kubectl` calls
below. Built and checked **offline** (`selftest.sh`); it has **not** run against a cluster yet - see
"Not verified".

## Files

| File | What |
|---|---|
| `prepare.sh` | Local, no cluster: generates the bench fleet data and the loader config for `RATE/PODS`, renders `out/` (`loader.yaml`, `configmap.yaml`, `loadgen-job.yaml`, `gen/`). |
| `manifests/loadgen-job.yaml.tmpl` | The Indexed Job (rendered by `prepare.sh`): restricted-PSA-compliant pods, even spread over nodes, CPU/memory requests+limits, `backoffLimit: 0`. |
| `mkloader.py`, `render.py` | Switch the loader's output to TLS + SCRAM; fill the Job template. |
| `build-data-image.sh`, `data-image/Dockerfile` | Packages the bench enrichment data as an image (an image volume for Connect). |
| `values-bench.yaml` | Helm overlay: bench data volume, Connect 2 x 5 CPU x 1 GiB (as `docs/benchmarks/exactly-once.md`). |
| `run.sh` | `check`, `up`, `measure`, `down`, `all`, `status`. |
| `measure.sh`, `summarize.py` | The measurement and the PASS/FAIL. |
| `steal.sh` | CPU steal per node over N s (see "Steal"). |
| `p3.sh` | The replica-scaling driver (see "P3 replica scaling"). |
| `selftest.sh`, `test/fake-kubectl` | Offline tests (syntax, shellcheck, kubeconform, verdict and steal logic, `measure.sh`, `steal.sh` and `p3.sh` against a fake kubectl/helm, Helm overlay renders). |
| `lib.sh` | All knobs (environment variables) with their defaults. |

## Design decisions (and what the chart could not do)

- **Enrichment data needs an image volume.** Hit ratios only match the Docker runs with the bench fleet
  (240 exporters, 8,277 interfaces, 50 prefixes; `loadtest/gen_data.py`, deterministic: `out/gen` is
  byte-identical to the Docker bench's `loadtest/data/gen`). The chart takes data as `connect.dataVolume`
  (any volume source at `/connect/data`) or the packaged sample data. A ConfigMap/Secret cannot carry it:
  `interfaces.blobl` is 1.27 MB, the limit 1 MiB (and the chart caps its own ConfigMap at 900 KiB). A PVC
  would have to be ReadWriteMany; k3s `local-path` is node-local. So `values-bench.yaml` uses an **image
  volume** (`connect.dataVolume.image.reference`, built by `build-data-image.sh`; Kubernetes ImageVolume,
  present in k3s v1.37). The chart renders it as is (checked with `helm template`); **no chart change**.
  GeoIP is the repo's synthetic DB, as in the Docker runs. If the cluster's runtime cannot do image
  volumes, the fallbacks need a chart change or RWX storage: write that to the lead, do not hack around it.
- **Producer identity.** The loader reuses the chart's `sanzu-goflow2` KafkaUser (SCRAM, Write+Describe on
  `flows-raw`) and the Strimzi cluster CA secret: no new users or ACLs.
- **The loader config goes in a ConfigMap, which holds 1 MiB**, and the Docker one carries a 20,000-record
  pool (4.3 MB). `prepare.sh` therefore uses `LOADTEST_POOL=4000` (0.87 MB). In `pool` mode that limits the
  run to 4,000 distinct addresses (the Docker bench: 20,000); in `zipf` mode (`CARDINALITY=zipf`) addresses,
  ports and AS are drawn per flow and the pool only holds templates, so cardinality is not affected. The
  enrichment hit mix (exporter/interface/prefix/GeoIP miss ratios) is the same in both. All pods run the
  same config, so in `zipf` mode every pod draws the same seeded sequence (the populations are the same;
  the same address rank can be sent by several pods in the same instant, which is just more traffic to it).
- **Rate per pod** = `RATE/PODS`, a multiple of 100 (the loader ticks every 10 ms with `rate/100`
  flows; anything else rounds the rate and `prepare.sh` refuses it). Default 10 pods x 5,000/s. A pod needs
  ~0.1 CPU at 5k/s in `pool` mode (125k flows/s per CPU), ~0.3 in `zipf` mode (~20k/s per CPU); requests
  500m, limits 2 CPU leave headroom. Spread: `topologySpreadConstraints` (max skew 1 per node, honoring
  taints) and, by default, no control-plane nodes (`LOADGEN_EXCLUDE_CONTROL_PLANE=0` to allow them).
  **10 pods x 500m = 5 CPU requested** next to Connect 2 x 5, 4 ClickHouse, Keeper and Kafka on 2 x 16 CPU:
  lower `LOADGEN_CPU_REQUEST` or `PODS` if the scheduler cannot place them.
- A generator pod that dies is **not** restarted (`backoffLimit: 0`): a restart would resend and break the
  produced count. The run's produced rate shows it; `restarts.txt` names the pod.

## Run book (the commands for the window)

Prerequisite: the Sanzu Connect image pushed to a registry the cluster can pull
(`make connect-image`, `deploy/helm/examples/k3s-values.yaml`). `KUBE_CONTEXT=<ctx>` selects a kubectl
context, `NS`/`RELEASE` the namespace/release (defaults `sanzu`/`sanzu`). Run from the repo root.

```sh
export KUBE_CONTEXT=<k3s context> NS=sanzu RELEASE=sanzu
export RATE=50000 PODS=10                       # target flows/s, generator pods

# 1. Local build of the config, manifests and bench data (no cluster, no Docker). ~15 s.
loadtest/k8s/prepare.sh

# 2. The bench data as an image Connect mounts (needs Docker + push rights on this workstation).
loadtest/k8s/build-data-image.sh <registry>/sanzu-bench-data:bench1

# 3. Install/upgrade the chart with the bench data and the benchmark sizing.
#    First install, or any change of image/mode: scale Connect to 0 first on an existing release
#    (deploy/helm/README.md, "Delivery mode"). Delivery mode defaults to exactly-once.
helm upgrade --install "$RELEASE" deploy/helm/sanzu -n "$NS" --create-namespace \
  -f deploy/helm/examples/k3s-values.yaml -f loadtest/k8s/values-bench.yaml \
  --set images.connect=<registry>/sanzu-connect:<tag> \
  --set connect.dataVolume.image.reference=<registry>/sanzu-bench-data:bench1
kubectl --context "$KUBE_CONTEXT" -n "$NS" rollout status deploy/"$RELEASE"-connect --timeout=10m

# 4. Preflight (read-only): Connect ready, bench data mounted (interfaces.blobl 1.27 MB), topic, secrets.
loadtest/k8s/run.sh check

# 5. Smoke first (~6 min): 2 pods x 2,500 flows/s, 2 min window. Expect PASS.
RATE=5000 PODS=2 WARMUP=30 WINDOW=120 LOADGEN_SLACK=60 loadtest/k8s/prepare.sh
RATE=5000 PODS=2 WARMUP=30 WINDOW=120 loadtest/k8s/run.sh all

# 6. The 50k run: 10 pods x 5,000/s; 3 min warm-up, 15 min window (about 22 min in all).
#    (drop the smoke's `prepare.sh` output: run prepare again with the real RATE/PODS)
loadtest/k8s/prepare.sh
loadtest/k8s/run.sh all            # check, up, measure (verdict), down; exit 0 = PASS, 1 = FAIL, 3 = INVALID
```

`run.sh all` runs `down` even after a FAIL (the generators are stopped; Connect drains the backlog,
`kubectl -n $NS exec ... kafka-consumer-groups` / the lag in `samples.tsv` shows how long). Steps
separately: `run.sh up`, `run.sh measure` (sleeps `WARMUP`, then measures `WINDOW`), `run.sh down`; to
measure something already running: `RATE=50000 loadtest/k8s/measure.sh --window 900`. Between runs
nothing needs cleaning except `down`; ClickHouse keeps the rows (use a fresh window, the measurement is
all deltas). A second delivery mode: `helm upgrade ... --set connect.delivery=at-least-once --set
connect.resources.limits.memory=3Gi` (Connect to 0 first, then up) and run steps 4-6 again.

Everything is a variable (`lib.sh`): `NS RELEASE FULLNAME KUBE_CONTEXT KAFKA_NAME CHI_NAME RATE PODS
WARMUP WINDOW LOADGEN_SLACK CARDINALITY LOADGEN_IMAGE LOADGEN_CPU_REQUEST/LIMIT LOADGEN_MEM_REQUEST/LIMIT
SAMPLE_INTERVAL TAIL RESULTS_DIR CH_PODS KAFKA_PROBE_POD`. Zipf cardinality: `CARDINALITY=zipf`
(+ `LOADTEST_SRC_ADDRS` etc., `loadtest/README.md`). The generators run
`WARMUP + WINDOW + LOADGEN_SLACK` seconds (1,260 by default) from when they start.

## What `measure.sh` records and the verdict

Every `SAMPLE_INTERVAL` (30 s) for `WINDOW` (900 s), into `loadtest/k8s/results/<stamp>/` (gitignored;
copy what goes in a report):

| File | Content |
|---|---|
| `samples.tsv` | per sample: `produced` (sum of flows-raw log-end offsets = flows produced, from `kafka-get-offsets.sh` in a broker pod), `committed` and `lag` of group `sanzu-connect` (`kafka-consumer-groups.sh`), `uncommitted` partitions, `shard0`/`shard1` = `count()` of `sanzu.flows_local` on replica 0 of each shard |
| `cpu.tsv` | `kubectl top pod`: CPU (m) and memory (MiB) per pod and component (connect, clickhouse, keeper, kafka, kafka-ops, loadgen) |
| `stored-per-minute.tsv` | rows per `time_received` minute from `sanzu.flows` (both shards), at the end |
| `summary.txt/json` | the verdict and the rates, lag, CPU per component |
| `pods-*.txt`, `nodes-top-*.txt`, `restarts.txt`, `connect-claim-waiting.count`, `loadgen-job-status.json`, `params.txt`, `measure.log`, `kafka.err` | cluster state at start/end, restarts, the exactly-once "claim is waiting" log lines (must be 0), run parameters |

**PASS** needs all of (`summarize.py`): produced rate >= 0.98 x target over the window (else the
generators, not Sanzu, were the limit); stored rate (delta of the summed shard counts) >= 0.98 x target
over the **last 10 min**; consumer lag **not growing** over the last 10 min (least-squares slope
<= 0.5 % of the target per second, 250 rows/s at 50k: 150,000 rows = 3 s of traffic per 10 min). The
stored rate counts rows on replica 0 of each shard; a replica that is behind on replication shows as a
slightly low stored rate, which is why the per-minute table reads the distributed table.

## Steal

The lab's VMs share a hypervisor, so a run is only valid if the nodes got their CPU. `measure.sh` reads
`/proc/stat` of every node at the window start, every `SAMPLE_INTERVAL` and at the end (`kubectl exec ... cat
/proc/stat` in one Running release pod per node, the next pod if that fails; the file is host-wide inside a
container). `steal.tsv` has per node and interval `steal_pct` = d(steal) / d(all jiffies) and
`total_cpu_busy_pct` (everything but idle and iowait, steal included). The verdict is **INVALID** (exit 3,
beats PASS and FAIL: repeat the run) when a node has more than one interval, or its window mean, above
`STEAL_MAX_PCT` (5), or its data is missing (no readings, the window not covered, three or more reads in a row
lost). `STEAL_MAX_PCT=off` records without judging. A node without a Running release pod is "not measured"
(a note, not INVALID): check the summary names all the nodes you expect.

```sh
loadtest/k8s/steal.sh --seconds 30     # before the window and before each run; exit 0 quiet, 3 stolen or unreadable
```

`summary.txt/json` also give CPU per stored row (mean cores over the window / stored rows/s, as CPU-us) for
Connect, ClickHouse, Keeper and Kafka; "missing" when `kubectl top` did not report all pods of the component
in at least 80 % of the samples.

## P3 replica scaling

`p3.sh` runs one cell per `REPLICAS_LIST` entry (2 4 6): Connect with that many replicas of `CONNECT_CPU` (2) /
`CONNECT_MEM` (1Gi), exactly-once, at `RATE` (50000), `WARMUP` 180, `WINDOW` 300. It is a dry run unless
`--apply` is given.

```sh
export KUBE_CONTEXT=<ctx> LAB_VALUES=<cluster values.yaml> CONNECT_IMAGE=<ref> DATA_IMAGE=<ref>
loadtest/k8s/p3.sh            # print the commands
loadtest/k8s/p3.sh --apply
```

Each cell scales Connect to 0 (the delivery-mode rule of `deploy/helm/README.md`), runs `helm upgrade` with
`LAB_VALUES` + `values-bench.yaml` from this checkout (so the checkout's chart is what gets deployed), waits for
N/N Ready, waits for the lag to fall under `DRAIN_LAG` (100000; at most `DRAIN_MAX_S`, 600), checks steal (over
the limit: the cell is INVALID and not loaded) and runs `prepare.sh` + `run.sh all`. `results/p3-<stamp>/`
holds `cells.tsv` (rates, lag slope, cores and CPU-us per row, max node steal, verdict, the lag the cell started
with), one directory per cell and `values-before.yaml`. It does not restore the release; it prints the commands.

## Not verified (first things to look at in the window)

Built with no cluster access, so these are from the chart's source, not observed:

- **Image volumes** work on the cluster (the `connect` pods start with the `data` volume); `run.sh check`
  fails with a clear message if the data is not mounted.
- **`kafka-get-offsets.sh` / `kafka-consumer-groups.sh` under `/opt/kafka/bin` in a Strimzi broker pod**,
  with the heap of the probe JVM capped at 160 MB (the broker's own `KAFKA_OPTS`/JMX agent are unset for
  it). It runs inside a broker pod, next to a 1 GiB-heap broker in a 2 GiB limit; if that proves tight
  use `KAFKA_PROBE_POD` or a sampling interval of 60 s. The Connect KafkaUser's credentials are copied into
  a mode-600 file under `/tmp` of that pod and removed on exit.
- `kubectl top` (metrics-server, shipped with k3s) and the Altinity labels
  `clickhouse.altinity.com/chi|shard|replica` used to find one pod per shard (`CH_PODS` overrides).
- The loader pods on the restricted Pod Security profile and the idempotence setting
  (`idempotent_write: false`), the Redpanda Connect 4.121.0 image running as uid 10001.
- Everything tested offline: `loadtest/k8s/selftest.sh` (needs python3; uses shellcheck, kubeconform and
  helm from `~/.cache/sanzu/tools` when present).

## UDP load generator (PP4b): `udp/`

The same cluster, the other half of the pipeline: `udp/` sends **NetFlow v9 / IPFIX over UDP from inside the cluster to the
collector's ClusterIP Service** at 50,000 flows/s (25 pods x 2,000/s, 28 records per datagram, templates every 10 s) and
measures goflow2 (decoded flows, drop counters, producer buffer, kernel UDP loss, per collector pod), the flows-raw
produce rate, Connect lag, the ClickHouse stored rate and CPU per component. The verdict names the first stage that
falls short (sender, kernel/UDP, goflow2 decode, goflow2 Kafka producer, Connect, ClickHouse). One CPU sends about
1.1 M flows/s unpaced; a 2,000 flows/s pod needs ~0.1 CPU. Details, sizing, caveats (`sampler_address` is the pod IP, so
enrichment hit ratios differ from this directory's Kafka-direct run) and the "Not verified" list: `udp/README.md`.

```sh
export KUBE_CONTEXT=<k3s context> NS=sanzu RELEASE=sanzu PODS=25
RATE=5000 WARMUP=30 WINDOW=120 LOADGEN_SLACK=60 loadtest/k8s/udp/prepare.sh   # smoke: 5k flows/s, 2 min
RATE=5000 WARMUP=30 WINDOW=120 loadtest/k8s/udp/run.sh all
RATE=50000 loadtest/k8s/udp/prepare.sh                                        # the window: 50k flows/s, 15 min
RATE=50000 loadtest/k8s/udp/run.sh all                                        # exit 0 PASS, 1 FAIL
```

