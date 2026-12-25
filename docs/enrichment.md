# Flow enrichment

Redpanda Connect enriches every normalized flow row with four processors before it is written to `sanzu.flows` (PRD 7.5, N1-N7, E6). Each processor is a resource in `connect/processors/<name>.yaml` (label `enrich_<name>`). The Bloblang form of the hot path (`flow_bloblang` in `connect/processors/flow.yaml`) calls them in order: exporter, interface, geoip, prefix. The default, native form (`sanzu_flow`) does the same in Go, with the same output; see [Pipeline forms](#pipeline-forms).

Every lookup is served from memory. The data is compiled from human-edited CSV files into `connect/data/gen/` and loaded once, when Connect starts. A processor never makes per-message I/O or network calls, never blocks, and never drops or errors a message. When a lookup that should succeed fails, the flow is still stored, and the processor appends its name to `enrich_missing` (E6). The same holds when a processor's data file is missing or corrupt; see [Missing or corrupt data files](#missing-or-corrupt-data-files).

## Enrichers (external sources)

For data that lives in another system (NetBox, an IPAM, a billing system, your own service) use an [enricher](enrichers.md) instead of exporting it to a CSV: it syncs or looks up the source while Connect runs, without a restart. Enrichers run after the four processors below, write only their own columns and flag the same `enrich_missing`. NetBox device and interface data and a customer-prefix table ship with Sanzu, off by default.

## Processors

| Processor | Columns filled | Data source | Key | Flagged in `enrich_missing` when | Refresh |
|---|---|---|---|---|---|
| `exporter` | `exporter_name`, `exporter_site`, `exporter_role`; `sampling_rate` only when the flow reports 0 and the inventory has a rate ([Exporter sampling rate](#exporter-sampling-rate)) | `connect/data/exporters.csv` -> `gen/exporters.blobl` (Bloblang literal map) | `exporter_address` | `exporter`: the address is not in the table, including `::` (no address). `sampling`: the flow reports rate 0 and the inventory has no rate for it (also when the exporter is unknown). | edit the CSV, `make enrich-data`, restart Connect |
| `interface` | `in_if_*` and `out_if_*`: `name`, `description`, `speed` (bit/s), `boundary` (`''`, `external`, `internal`) | `connect/data/interfaces.csv` -> `gen/interfaces.blobl` (literal map) | `exporter_address` + `in_if_index` / `out_if_index` | a **non-zero** index has no entry. Index 0 means "not reported": it is not looked up and not flagged. | same |
| `geoip` | `src_country`, `dst_country` (ISO 3166 alpha-2); `src_as`, `dst_as` only when the flow reports 0 (N7) | one combined `.mmdb` (`GEOIP_DB`, default the synthetic test DB `gen/geoip.mmdb` built from `connect/data/geoip/test-networks.csv`) | `src_addr`, `dst_addr` (global addresses only) | a global address has no country, or its AS is still 0 after N7, or a lookup raised an error. Special-purpose addresses (10/8, 192.168/16, fc00::/7, ...) are not looked up and not flagged. | swap or rebuild the DB, restart Connect |
| `prefix` | `src_net_*` and `dst_net_*`: `name`, `site`, `role`, `tenant` | `connect/data/prefixes.csv` -> `gen/prefixes.mmdb` (longest prefix match) | `src_addr`, `dst_addr` | a private address (10/8, 100.64/10, 172.16/12, 192.168/16, fc00::/7) matches no own prefix, or a lookup error. A public address with no own prefix is external: not flagged. | edit the CSV, `make enrich-data`, restart Connect |

Common rules:
- A processor only overwrites its own columns. It appends its name to `enrich_missing` at most once per flow, after any existing entries. The one extra flag is `sampling`, appended by `exporter` (see below).
- Address keys are in the form normalize emits: IPv4 as `::ffff:a.b.c.d`, IPv6 fully expanded lower case. The builders convert whatever notation the CSV uses.
- The header comment of each processor file is the authoritative contract (N5): columns, source, miss rule, refresh and metrics.

## Exporter sampling rate

goflow2 reports `sampling_rate` 0 when it does not know an exporter's rate: NetFlow v5 without the sampling field, or v9/IPFIX before the sampler option table has arrived at that collector pod (after a restart, or after the load balancer moves the exporter to another pod), or an exporter that never sends it. Dashboards scale rate 0 as 1:1, so such traffic would be under-counted by the real rate.

`exporters.csv` therefore has an optional fifth column:

```
address,name,site,role,sampling_rate
192.0.2.1,edge-2,north,edge,1000
192.0.2.2,edge-3,south,edge,
```

- `sampling_rate` is empty (not set) or an integer from 1 to 4294967295 (1-in-N). Anything else stops the build with a message naming the line.
- The older 4-column header `address,name,site,role` is still accepted and means no rates.
- `enrich_exporter` uses it only when the flow reports 0: it writes the inventory rate into `sampling_rate`. A flow with a non-zero rate is never changed, so the inventory value is a fallback, not an override. Set it to the rate configured on the router.
- When the flow reports 0 and there is no inventory rate (empty column, unknown exporter, or the exporter processor's data cannot be loaded), the flow keeps rate 0 and gets `sampling` in `enrich_missing`.
- `sanzu_enrich_sampling_default_total{processor="exporter"}` counts flows given the inventory rate.
- The rate is applied at ingest, so it is baked into the rollups. Changing it later does not rescale stored rows.

The Prometheus alert `SanzuExporterUnknownSamplingRate` fires when more than 1% of an exporter's bytes still have rate 0; [docs/rollups.md](rollups.md#sampling-rate) has the query-time side.

## The inventory also guards attribution

`exporters.csv` is what tells a real exporter from an address that only looks like one. Flows from an address not in it are counted by `sanzu_exporter_unknown_flows{exporter, cluster_address}` (flows over the last 15 minutes, from `flows_1m` rows with an empty `exporter_name`) and raise `SanzuUnknownExporter` (warning, 15 minutes). When the address is inside `monitoring.clusterCIDRs` (Helm; pod and service ranges, e.g. `10.42.0.0/16`, `10.43.0.0/16` on k3s) the series has `cluster_address="1"` and `SanzuExporterClusterAddress` (critical, 5 minutes) fires: a pod or service address as exporter means NAT in front of goflow2 ([Collector placement](../deploy/helm/README.md#collector-placement)). The Docker stack has no CIDR list, so only the warning exists there. The Docker demo's NetFlow `generator` containers get dynamic addresses, so the demo fires `SanzuUnknownExporter` (as it does `SanzuExporterUnknownSamplingRate`) until you add their addresses to `exporters.csv`.

A dual-stack exporter must keep sending from the address (and family) it is registered under: its exporter address is the source address it uses, and a v4 inventory row does not match its v6 address (the flows then count as unknown). Register both addresses if it can use either.

The query and `SanzuExporterClusterAddress` were checked on the k3s lab with a flow recorded under a pod address ([k8s-collector-placement.md](benchmarks/k8s-collector-placement.md), "Part D proof").

## Metrics (N4)

Connect serves them on `/metrics` (port `CONNECT_HTTP_PORT`, default 4195). Each series has the label `processor` = `exporter|interface|geoip|prefix`. Connect adds its own `label` and `path` labels, and a processor that reports through several `switch` branches exposes one series per branch, so always aggregate: `sum by (processor) (rate(sanzu_enrich_lookups_total[5m]))`, `max by (processor) (sanzu_enrich_data_age_seconds)`. The age gauge is refreshed on the first flow, every 1000th flow and every flagged flow.

| Metric | Type | Meaning |
|---|---|---|
| `sanzu_enrich_lookups_total` | counter | Flows the processor looked at. For `interface`, only flows with at least one non-zero ifindex. |
| `sanzu_enrich_misses_total` | counter | Flows the processor flagged in `enrich_missing` with its own name (a `sampling` flag alone is not a miss). |
| `sanzu_enrich_sampling_default_total` | counter | `exporter` only: flows that reported sampling rate 0 and were given the inventory rate. |
| `sanzu_enrich_errors_total` | counter | Flows where a lookup raised an error. These are also flagged. |
| `sanzu_enrich_data_age_seconds` | gauge | `now - build epoch` of the loaded data, in seconds. For `geoip` it is `now - GEOIP_DB_EPOCH`, updated on the first flow, every 1000th flow and every flagged flow. |

Useful queries:
- Miss ratio: `rate(sanzu_enrich_misses_total[5m]) / rate(sanzu_enrich_lookups_total[5m])`.
- Stale data: `sanzu_enrich_data_age_seconds > 86400 * 30`.
- In ClickHouse: `SELECT arrayJoin(enrich_missing) AS p, count() FROM sanzu.flows WHERE time_received > now() - 3600 GROUP BY p`.

## Data workflow

1. Edit a source: `connect/data/exporters.csv` (`address,name,site,role,sampling_rate`), `interfaces.csv`, `prefixes.csv` or `geoip/test-networks.csv`. Each file's header documents its format.
2. Run `make enrich-data`, which runs `connect/data/build`. Every `connect/data/tools/build_<name>.py` compiles its source into `connect/data/gen/<name>.*` and stamps `gen/<name>.epoch`. Invalid input (bad address, duplicate key, `|` in a field, a `sampling_rate` that is not empty or an integer >= 1) stops the build with a message.
3. Commit `connect/data/gen/`. `make test` runs `connect/data/build --check`, which fails when `gen/` is out of date.
4. Restart Connect: `docker compose ... restart connect` (Docker) or a rolling restart (Kubernetes). The data age metric drops back to near zero.

The builders are byte-deterministic for a given epoch: `SOURCE_DATE_EPOCH=N connect/data/build` reproduces the committed files.

## GeoIP data

`enrich_geoip` reads **one** MaxMind DB file in a combined layout: `database_type` `GeoLite2-ASN`, where `autonomous_system_number` is the AS and `autonomous_system_organization` is the ISO country code. It costs one stock `geoip_asn` call per global address. Details are in [connect/data/geoip/README.md](../connect/data/geoip/README.md).

| Option | What it is | How to use |
|---|---|---|
| Synthetic test DB (default) | `connect/data/gen/geoip.mmdb`, built from `connect/data/geoip/test-networks.csv`. The countries and AS numbers are **made up**: documentation ranges, plus one country and one private-use AS per public IPv4 /8, so that the Docker demo shows data. | Nothing to set (Docker). The Helm chart packages it only with `connect.sampleData: true` and warns; otherwise supply `connect.dataVolume` ([deploy/helm/README.md](../deploy/helm/README.md#enrichment-data)). |
| DB-IP Lite (free, CC BY 4.0, no account) | Real country + ASN data, refreshed monthly. | Run `connect/data/geoip/fetch-dbip.sh`, which downloads into the gitignored `connect/data/geoip/dbip/`, compiles `geoip.mmdb` and prints the two env lines. Attribution "IP Geolocation by DB-IP" is required wherever the data is shown. |
| MaxMind GeoLite2 / GeoIP2 | Needs a MaxMind account and licence key. | Download Country (or City) and ASN (or ISP) `.mmdb` files, then run `python3 connect/data/tools/geoip_compile.py COUNTRY.mmdb ASN.mmdb connect/data/geoip/dbip/geoip.mmdb`. It prints the epoch. |

To switch to a real DB, set these variables in `./.env` and run `make up`, which recreates Connect (a plain restart keeps the old environment). `deploy/docker/connect.yaml` passes both through.

| Variable | Default (empty) | Meaning |
|---|---|---|
| `GEOIP_DB` | `/connect/data/gen/geoip.mmdb` | Path inside the container. `connect/` is mounted at `/connect`. |
| `GEOIP_DB_EPOCH` | the test DB's epoch | Build time of the DB (unix seconds). Drives the data age metric. `python3 connect/data/tools/mmdb.py meta FILE` prints `build_epoch`. |

Never point `GEOIP_DB` at a plain ASN DB: it loads, but it reports AS organization names as countries. Always compile it with `geoip_compile.py`. If the file is missing or is not an mmdb, Connect still runs: `geoip` flags every flow and counts an error (next section).

## Missing or corrupt data files

Each processor loads its data files (`connect/data/gen/*.blobl`, `*.mmdb`, or `GEOIP_DB`) when Connect builds it. If a file is missing or corrupt, that processor cannot be built. What happens then (PRD N3, E6, N1):

- **Redpanda Connect (the stack).** Connect starts and stays ready. The broken processor leaves its columns empty, appends its name to `enrich_missing` on every flow, and counts every flow in `sanzu_enrich_errors_total` (plus lookups and misses). The other processors enrich as usual, every flow is stored in `sanzu.flows`, and nothing goes to `flows-dlq` for this reason. Alert on the error ratio in the Pipeline health dashboard. Both [pipeline forms](#pipeline-forms) give the same rows and metrics; they differ in cost and logs:
  - **Native** (`CONNECT_PIPELINE=native`, the default): `sanzu_flow` tries to build `enrich_<name>_core` at the first flow and, when that fails, flags and counts the flows itself at full speed. It logs a warning once (`enrich_<name>_core cannot be built (data file missing or corrupt)`), checks the processor's files (size and modification time) once per batch, and tries again when one changes.
  - **Bloblang** (`CONNECT_PIPELINE=bloblang`): Connect tries to build the core again for every flow and logs the cause (`Failed to obtain processor resource 'enrich_<name>_core'`) each time. That costs 5-300 ms of CPU per flow, depending on the file (the `.mmdb` files and the 100 k-entry tables are the slow ones), against about 0.2 ms for a healthy flow. Throughput collapses until the file is fixed: one pipeline thread then handles about 3-200 flows/s instead of about 5,000, so a Connect sized for normal load falls behind and consumer lag grows. Prefer the native form; with the Bloblang form, alert on `sanzu_enrich_errors_total` and fix the file quickly. No cheap fix exists in configuration: Connect retries building a failed resource on every access, and caching the failure in the guard (a `cache` with a TTL) would keep flagging flows for up to the TTL after the file is fixed, which the native form does not do. The native form pays this cost only for a record it hands to the Bloblang path that is then enriched there (a valid record in a form goflow2 does not write), not for its other flows.
- **How.** The pipeline calls `enrich_<name>`, a small guard. The guard runs `enrich_<name>_core`, which holds the data and the lookups, inside a one-case `switch`, and a `catch` turns a failed build into a flagged flow. Without the `switch`, a core that failed to build returns a processor-level error that skips the `catch`. It is a `switch` and not a `try` because `try` runs its children one message at a time and loses batching; see [Performance](#performance). `deploy/docker/connect.yaml` and the Helm chart (`deploy/helm/sanzu/templates/connect/deployment.yaml`) start Connect with `run --chilled`. Without that flag, a missing or corrupt `.blobl` import is a startup lint error, and Connect refuses to start at all. Config mistakes are still caught by `make test`, which lints in Connect and Bento.
- **Bento.** Bento builds every resource at startup, so a broken data file stops it from starting (non-zero exit, nothing consumed). It never errors flows into the DLQ.
- **Fix.** Restore or rebuild the file (`make enrich-data`, or fix `GEOIP_DB`). Both forms pick up the repaired file without a restart (the Bloblang form at the next flow, the native form at the next batch after the file changes) and enrich from then on. Restarting Connect also works. A file that was read successfully is never read again: removing or breaking it later changes nothing until a restart.

`make test-enrichment-degraded` (`tests/enrichment_degraded.sh`) proves this for every data file of every processor, both missing and corrupt.

## Pipeline forms

The hot path (decode, normalize, the four processors, enrichers, the row bytes) exists in two forms with the same output. `connect/pipeline.yaml` and `connect/pipeline-at-least-once.yaml` run `resource: flow_${CONNECT_PIPELINE:native}`, so the environment variable `CONNECT_PIPELINE` picks one. The native form takes 6.9 times less Connect CPU per stored row: 67 CPU-µs against 464 for the Bloblang form. That was measured end to end in exactly-once mode at 8,000 flows/s, on the Docker load-test stack (2 Connect replicas x 5 CPUs), both forms in the same host state ([connect-profile.md](benchmarks/connect-profile.md#native-sanzu_flow-vs-bloblang-same-host-state)).

| `CONNECT_PIPELINE` | Resource | What runs | CPU per flow (in-process processor benchmark `BenchmarkPipeline`, golden records, 1 core) |
|---|---|---|---|
| `native` (default) | `flow_native` | `sanzu_flow`, one Go processor in the Sanzu builds of Connect and Bento (`enrichers/build/connect/flow`) | about 19 µs (4 cores: 12-14 µs) |
| `bloblang` | `flow_bloblang` | the protobuf processor, Bloblang mappings and the `enrich_*` resources | about 183 µs (4 cores: 82-92 µs) |

`BenchmarkPipeline` runs the 2,044 golden records through the real pipeline section in batches of 1,000 (`go test -run '^$' -bench BenchmarkPipeline -benchtime 30x -benchmem -cpu 1,4 ./golden/` in `enrichers/build/connect`), on a shared 16-core host; the 4-core figures vary most. The native form allocates about 290 times per flow, the Bloblang form about 1,500. With no enricher enabled (the default), the native form skips `enrich_plugins` once its core has built, which then returns every batch untouched; with one enabled, both forms run it.

Set it with Docker `CONNECT_PIPELINE` (`deploy/docker/connect.yaml`) or Helm `connect.pipeline.mode` (`native` or `bloblang`; the chart rejects anything else). Any other value makes Connect fail at start (no resource `flow_<value>`).

**Same output.** Both forms write the same row bytes, the same `enrich_missing` flags, the same `sanzu_enrich_*` metrics, and the same DLQ records (payload, `sanzu_error`, `sanzu_stage`, `sanzu_raw`). The tests in `enrichers/build/connect/golden` prove it on every change (`make test`): the golden file for both forms, a differential test over the fleet data, every field, enum value, address length, missing field, zero and maximum value, broken and unusual data files and the GeoIP epoch forms, and a fuzz test (`FuzzFlow`).

**Fallback.** `sanzu_flow` never imitates an error. A record it does not model exactly goes, as it arrived, to `flow_bloblang` in the same batch, and gets the Bloblang form's output, error text and DLQ record. `sanzu_flow_fallback_total{reason}` counts these records:

| `reason` | Records |
|---|---|
| `decode` | not a valid FlowMessage, or an encoding goflow2 does not write (non-minimal varints, repeated or unknown fields, ...) |
| `enum` | a flow type number without a name in the proto |
| `value` | a value normalize rejects: an address of a length other than 0, 4 or 16, a number out of its column's range, a time it cannot convert |
| `metadata` | Kafka metadata in an unusual shape |
| `errored` | already errored when it arrived |
| `data` | a data record the native form does not read (a prefix organization without four fields) |
| `data_file` | every record while a data file is in a shape the core reads but the native form does not |

On the golden records 11 of 2,044 fall back (6 `decode`, 5 `value`; all of them go to the DLQ either way). A high fallback rate with `data_file` means a data file the builders did not write; the flows are still correct, at Bloblang cost. Alert `SanzuFlowNativeFallback` fires when flows that are stored keep taking this path for 10 minutes: any rate of `enum`, `metadata`, `data` or `data_file`, or `decode` beyond the malformed records sent to `flows-dlq` ([runbook](operations-runbook.md#sanzuflownativefallback)). The *Connect hot path* row of the Pipeline health dashboard shows the rate by reason.

**Metric labels.** The `sanzu_enrich_*` values per `processor` are the same in both forms, but Connect adds its own `label` and `path` labels, and those differ: the Bloblang form has one series per `metric` step of each `enrich_*` resource (empty `label`, `path` = that step), the native form one per processor, all with `label="flow_native"` and the `path` of that resource. Aggregate these metrics by `processor`, never by `label` or `path`; `tests/enrich_metric_labels.py` (in `make test`) fails if a rule, promtool test or dashboard does otherwise.

**When to use `bloblang`.** Only to run your own Bloblang processor inside the hot path (step 4 of [Adding a processor](#adding-replacing-or-removing-a-processor)), or as a precaution after an upgrade if the native form misbehaves. Switching needs a Connect restart and changes nothing in the stored data. Custom fields that come from another system belong in an [enricher](enrichers.md): both forms run `enrich_plugins` after the four processors.

**Data reload.** Neither form reloads data while running: both read the data files at the first flow. A file that could not be read is tried again ([Missing or corrupt data files](#missing-or-corrupt-data-files)).

**Undecodable records.** Both forms check every record with the official protobuf runtime (`google.golang.org/protobuf`) before Connect's own decoder. A record that runtime rejects goes to `flows-dlq` with stage `decode` and `sanzu_error` = `unmarshalling protobuf message: 'sanzu.FlowEnvelope': proto: cannot parse invalid wire-format data`. Connect's decoder on amd64 and arm64 (`hyperpb`) crashed the whole process on some malformed records, and its error text varied. Every record the official runtime accepts decodes, including encodings goflow2 does not write: unknown fields, repeated fields, non-minimal (overlong) varints. `hyperpb` rejects some of those valid records, for example ones with a tag padded to 10 bytes or with an unknown field numbered 2^22 or more. The check therefore re-encodes two kinds of record with the official runtime before the decoder sees them:
- a record with a non-minimal tag or length anywhere the decoder reads it: the record's length prefix, the FlowMessage, fields after it, unknown groups. Non-minimal values are passed on unchanged, because `hyperpb` reads them.
- a record holding a field numbered 2^18 or more.

The re-encoded record has minimal tags and lengths and no unknown fields; no output uses unknown fields, and the decoders discard them anyway. Its decoded fields, and so its row, are unchanged. The original bytes stay in `sanzu_raw`, which is what a DLQ record carries. `sanzu_protobuf_reencoded_total{reason}` counts these records (`overlong_varint`, `large_field_number`). At decode, only records the official runtime rejects go to `flows-dlq`; a decoded record can still fail normalize (an address of 5 bytes, say) and go there with that error. The `sanzu_protobuf_check` option `drop_large_unknown_fields` covers only the second kind. It is on by default; `SANZU_PROTOBUF_DROP_LARGE_UNKNOWN=false` turns it off and is for tests only. With it off, a record whose only issue is a field numbered 2^22 or more goes to `flows-dlq` again, as before. A record with a non-minimal tag or length is re-encoded either way, without its unknown fields. Valid records that earlier versions sent to `flows-dlq` for either reason (stage `decode`, a `hyperpb ... variable length integer overflow` error) can be replayed: `make dlq-replay ARGS="--class '^decode'"` re-sends every decode record, so check with `--dry-run` first and replay only the window you need ([dlq-replay.md](dlq-replay.md); replaying a decode record twice stores it twice). The check costs the Bloblang form about 7-8 µs of CPU and 35 allocations per flow (about 4 %); the native form runs it only on the records it hands over. `make test-insert-dlq` (`tests/decode_dlq.sh`) checks this on the stack in both forms and both delivery modes, with the crash record, fuzz-found malformed records and valid non-canonical ones.

## Adding, replacing or removing a processor

Processors are independent (N1). Each owns its resource file, its data, its unit test (`connect/tests/enrich_<name>_test.yaml`, which runs against `connect/tests/harness/<name>.yaml`, the resource alone) and its columns. `tests/enrichment_check.sh` proves this. For each processor in turn, in a temp copy of `connect/`, it deletes the processor's `resource:` lines in `connect/processors/flow.yaml`, its file, test and harness. Then, in Connect and Bento and in both forms (`CONNECT_PIPELINE=native` and `bloblang`), the pipeline must still lint, the other processors' tests must pass, and every fixture record must still produce an unerrored 43-column row without the processor's columns or flag. The differential test in `enrichers/build/connect/golden` (`removed/<name>`) checks the same in both [pipeline forms](#pipeline-forms): same rows and metrics, nothing flagged or filled for the removed processor.

**Add** a processor `<name>`:
1. Write `connect/processors/<name>.yaml` with one `processor_resources` entry labelled `enrich_<name>`. Start it with a header comment (N5) that gives the columns filled, data source, key, miss rule, refresh and metrics.
2. Follow the contract:
   - In-memory data only.
   - Total Bloblang (`.catch()` / `.or()`) or a `try`/`catch`, so the message is never left errored.
   - Change only your own columns.
   - Append `<name>` to `enrich_missing` once, on a miss.
   - Emit the four `sanzu_enrich_*` metrics with `processor: <name>`.
   - Delete any temporary metadata before the resource returns.
3. If the processor has data, put the source in `connect/data/` and its builder in `connect/data/tools/build_<name>.py`. The builder takes `--out` and `--epoch`, uses the stdlib only, and writes `gen/<name>.*` plus `gen/<name>.epoch`.
4. Add `- resource: enrich_<name>` to the `try:` list of `flow_bloblang` in `connect/processors/flow.yaml`, and run Connect with `CONNECT_PIPELINE=bloblang`: the native form does not run Bloblang processors added there. To keep the native form, write the processor as an [enricher](enrichers.md) instead; both forms run enrichers ([Pipeline forms](#pipeline-forms)).
5. Add `connect/tests/harness/<name>.yaml` and `connect/tests/enrich_<name>_test.yaml`, with full 43-column rows in and every column asserted. Then run `make test`.
6. **New columns (N5):** add an additive migration `clickhouse/migrations/02NN_<name>.sql` in the reserved range 0200-0299. Use `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ... ON CLUSTER '{cluster}'` on `flows_local` and `flows`. Set normalize's default for the column in `connect/processors/flow.yaml`, document it in `docs/schema.md`, and update the 43-column checks. v1 needed no new columns: every enrichment column has existed since `0001_flows.sql`.

**Replace:** keep the label and columns, swap the file body or the data, and update the unit test.

**Remove:**
1. Delete the processor file, its `- resource: enrich_<name>` line in `flow_bloblang` (`connect/processors/flow.yaml`), its test and harness, and its builder and data. The native form runs a processor only while its `enrich_<name>` resource exists, so this removes it from both [pipeline forms](#pipeline-forms). For `enrich_plugins`, also delete its line under `flow_native` and write `plugins: []`.
2. Its columns keep their defaults. Never drop columns (PRD S9).
3. Update the exact expectations in `connect/tests/pipeline_test.yaml`.

## Performance

Measured on 2026-12-05 with `tests/enrichment_bench.sh` (`make bench-enrichment`) in `redpandadata/connect:4.121.0`, `--cpus 4`, 4 pipeline threads, on a shared 16-core host. Expect ±10-15% from run to run.

**Cost of the data-file guard.** Measured by interleaved A/B on the same host (1 M rows, `--cpus 4`, `ENRICH_BENCH_FULL_ROWS=0`). The "direct" runs used a temp copy of the bench that calls `enrich_<name>_core` and bypasses the guard.

| Guard | Through the guard | Direct (no guard) | Cost |
|---|---|---|---|
| `try` + `catch` (2c7691c) | 41.7-48.4 k flows/s | 63.4-64.6 k | about 25%, about 20 µs CPU per flow |
| one-case `switch` + `catch` (now) | 59.3, 59.2, 56.9 k | 64.0, 63.1, 62.7 k | about 8%, about 5 µs CPU per flow for all four guards |

An earlier version of this page called the `try` guard's cost run-to-run noise. That was wrong: the A/B above shows a steady 25%.

The bench threshold is soft: 50 k flows/s needs about 4 cores for the four processors, which cost about 75 µs CPU per flow. The hard 50 k flows/s gate (milestone 4, every processor on) was measured in the load tests ([load-test-b.md](benchmarks/load-test-b.md)), which scale Connect by pipeline threads and replicas (E7).

The rows are pre-normalized: 70% IPv4 and 30% IPv6, 85% known exporters, a mix of known, unknown and 0 ifindexes, and own-prefix, private-unmatched and public addresses. The bench subtracts a baseline run that feeds the same rows without the processors.

| Run | Throughput | CPU per flow |
|---|---|---|
| All four processors | 47-59 k flows/s before the perf pass; 50.5 k after it. 57-59 k with the data-file guard (see below). On `--cpus 2`: about 34 k. | about 68 µs |
| `enrich_exporter` alone | 360-510 k flows/s | about 8-11 µs |
| `enrich_interface` alone | 240-260 k flows/s | about 16 µs |
| `enrich_geoip` alone | 80-200 k flows/s (most variable; two `geoip_asn` calls for flows with two global addresses) | about 20-50 µs |
| `enrich_prefix` alone | 185-190 k flows/s | about 21 µs |
| Full pipeline (decode + normalize + enrich) on the fixture records | 19-25 k flows/s | about 160-210 µs |

The per-processor lines come from `ENRICH_BENCH_EACH=1`. Most of the cost is in the two mmdb lookups (geoip, prefix) and in the per-flow `metric` processors (four per processor). Unit measurements on 1 thread are in [connect/data/geoip/README.md](../connect/data/geoip/README.md#cost): geoip costs about 25-30 µs/flow on the test DB and about 33-47 µs/flow on DB-IP Lite. A literal-map lookup costs about 1.3 µs at 5 k entries and about 4 µs at 100 k entries.

## Design notes

- **Literal maps, folded at parse time.** The builders write the exporter and interface tables as Bloblang literal objects (`map <name>_lookup`) whose values are compact `"f1|f2|..."` strings. Connect builds a literal once, when it parses the config, so a lookup is a map get. Compact strings keep startup fast: 100 k interfaces take about 2.5 s and fit in 512 MB, against about 17 s as nested objects. Each `map <name>_meta` (epoch, entry count) lives in its own `gen/<name>_meta.blobl`, so the processors' catch fallback can read the epoch without parsing the lookup table a second time (that halved config parse time with 100 k interfaces, from about 9 s to about 4.8 s). `get()` treats `.` as a path separator, so keys are escaped (`~` -> `~0`, `.` -> `~1`) at lookup time.
- **Why not `file()`.** `file("x").parse_json()` and `"<json>".parse_json()` are evaluated again for every message, which is unusably slow. Data files are never read per message.
- **mmdb trick for prefixes.** Bloblang has no bitwise operators, so longest-prefix match uses the stock `geoip_asn` reader on an mmdb that `connect/data/tools/mmdb.py` (stdlib writer) builds in the `GeoLite2-ASN` layout:
  - own prefix -> number 1, organization `name|site|role|tenant`;
  - private range with no own prefix -> number 2;
  - not found -> 0.
  The mmdb search tree gives the longest match for free, and no custom plugin is needed, so the setup also runs on Bento (N6).
- **Combined GeoIP DB.** Country and AS live in one ASN-layout file, with the country in the organization field. That makes one `geoip_asn` call per address instead of a separate `geoip_country` call, which alone cost 17-25 µs. `geoip_compile.py` merges any country DB and ASN DB into this layout.
- **Runtimes.** Everything lints and passes its unit tests in both Redpanda Connect 4.124.0 and Bento 1.23.0 (`tests/smoke_connect.sh`, `tests/enrichment_check.sh`).

## Tests

| Command | Needs | Checks |
|---|---|---|
| `make test` | Docker | `tests/smoke_connect.sh` (lint and all Connect unit tests in Connect and Bento) and `tests/enrichment_check.sh`; the Go tests of both [pipeline forms](#pipeline-forms) (`enrichers/build/connect/golden`, `flow`, and the Bento twin), about 1.5 min |
| `make test-enrichment` | Docker | `connect/data/build --check`, the data-tool unit tests, `tests/enrichment_mmdb.sh`, and N1 independence of each processor |
| `make test-enrichment-e2e` | the stack (`make up`) | Fixture records go into Kafka `flows-raw`. The test finds them in `sanzu.flows` with the expected columns and flags, checks that nothing went to `flows-dlq`, and checks that all 16 metric series are on `/metrics`. |
| `make test-enrichment-degraded` | Docker | For each data file of each processor, missing and corrupt: in Connect every fixture flow comes out unerrored, flagged and with that processor's columns empty, and errors are counted; Bento refuses to start; the stack runs Connect with `--chilled` |
| `make bench-enrichment` | Docker | Throughput as above. Soft threshold: prints WARN below `ENRICH_BENCH_MIN` (default 50000); `ENRICH_BENCH_STRICT=1` makes it fail. |

The fixtures in `connect/tests/fixtures/` (`*.json`, encoded with `gen.sh` into `*.bin`):
- `flow_v4`, `flow_v6`: known exporters, every processor hits.
- `flow_unknown_exporter`: an unknown exporter, a private source with no own prefix, and a global IPv6 destination outside the test GeoIP data. All four processors flag it.
- `flow_unknown_ifindex`: a known exporter with an unknown non-zero ifindex. Only `interface` flags it.
