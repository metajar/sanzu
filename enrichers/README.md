# Sanzu enrichers

An enricher adds columns to every flow from an outside source (NetBox, an IPAM, a
billing system). It is one small Go file; the SDK does the caching, syncing,
rate limiting, flagging, metrics and failure handling. Enrichers run in-process
inside one processor of a Sanzu build of Redpanda Connect, so a flow never waits
on the network for a key already known.

## Write one

```sh
cd enrichers
go run ./cmd/sanzu-enrich new exporter_team --keys exporter_address:ip --outputs team
$EDITOR exporter_team/exporter_team.go      # Config, Key, Out, Lookup (and List)
go test -race ./exporter_team               # runs the conformance suite
SANZU_ENRICH_EXPORTER_TEAM_URL=http://... \
  go run ./cmd/sanzu-enrich exporter_team lookup exporter_address=192.0.2.1
cd .. && make enrichers-gen && make check   # generate, then what CI runs
```

`make enrichers-gen` runs `sanzu-enrich gen`, which writes every derived file:

- imports of the binaries;
- the first YAML;
- the migration;
- the docs and the manifest;
- `deploy/enrichers.env` and the Compose variables;
- a disabled block in the Helm values.

`gen --check` (part of `make check`) fails if any of them is stale or if two
migrations share a number. No other file needs an edit: `make
test-enrichers-newcomer` proves it on a scaffolded enricher. If you delete an
enricher, also remove its line from `cmd/sanzu-enrich/imports.go` and its block
from `deploy/helm/sanzu/values.yaml`.

`new` scaffolds an HTTP/JSON source. For a static table or a file, see
docs/enrichers.md, "From a static table". `--keys` and `--outputs`: see
`sanzu-enrich help`. A column is named `<Bindings[].Prefix><output>`; the
scaffold uses `<name>_`.

The contract is `sdk/api.go`. Rules that matter:

- Return `sdk.ErrNotFound` only when the source says there is no such object,
  `sdk.ErrAmbiguous` when several match, and any other error when you cannot tell.
- If the source can enumerate everything, implement `List`: there is then no call
  per key at all. `List` must return an error if any part fails.
- Where absence is normal (a public address is no customer), implement
  `FlagMiss(k) bool` and return false: defaults, no flag.
- A key that `List` emits twice is ambiguous, even with equal values.
- Convert API objects to `Out` in one function used by both paths.
- Do not cache, retry or rate-limit; honour the context. A panic in a goroutine
  you start yourself cannot be contained by the SDK.

Field tags: `sanzu:"name[,opt]"`. Key types `string`, `sdk.IP`, `uint64`; key
options `norm=lower|shorthost|ifname`. Output types `string` (option
`highcard`), `uint64`, `int64`, `float64`, `bool`, `[]string`.

## Configuration

`connect/enrichers/<name>.yaml`:

```yaml
exporter_team:
  enabled: ${SANZU_ENRICH_EXPORTER_TEAM_ENABLED:false}
  config:
    url: ${SANZU_ENRICH_EXPORTER_TEAM_URL:}
    # secrets come only from SANZU_ENRICH_<NAME>_<FIELD>
  ttl: 15m            # any setting below
```

| Setting | Default | Applies to | Meaning |
|---|---|---|---|
| `sync_interval` | 10m | listed | full list period (±10 %) |
| `preload_wait` | 2m | listed | the first batch waits this long for the first lists |
| `max_delete_ratio` | 0.10 | listed | a list dropping more than this share is rejected ... |
| `max_delete_floor` | 10 | listed | ... unless it drops at most this many entries (an empty list is always rejected) |
| `lookup_unlisted` | false | listed | also `Lookup` keys absent from the list |
| `ttl` / `negative_ttl` | 15m / 1m | lookup | lifetime of a value / of "not found" and "ambiguous"; both are refreshed ahead at 80 % and served while they are refetched |
| `wait_budget` | 20ms | lookup | longest a flow waits for a cold key |
| `wait_allowance` | 50ms | lookup | waiting per second per replica, summed over all batches |
| `source_rps` / `max_in_flight` | 20 / 8 | lookup | call limits per replica |
| `timeout` / `list_timeout` | 5s / 5m | | per call / per full list |
| `breaker_failures` / `breaker_cooldown` | 5 / 30s | lookup | stop calling a failing source (cooldown doubles to 5m) |
| `stale_after` | 2 × sync_interval, or ttl | | flag values older than this |
| `max_bytes` | 256MiB | | table bound (a larger list is rejected) |
| `snapshot_dir` | `$SANZU_ENRICH_SNAPSHOT_DIR` | listed | warm start after a restart (neither set: no snapshot; an empty YAML value keeps the default) |

Malformed YAML, unknown keys or enrichers, a secret in YAML and a dependency
cycle stop the processor from starting. Everything else (missing token, bad
value, unreachable source, missing column) degrades only that enricher.

## What lands in `enrich_missing`

| Flag | Meaning |
|---|---|
| `<name>` | the source has no such object (as of processing) |
| `<name>:unavailable` | it could not be determined: error, timeout, breaker, degraded, list not loaded, ambiguous, missing column |
| `<name>:stale` | older than `stale_after` because the source is failing (also added to a `<name>` verdict from such a table) |

A key that was not reported (address `::`, a number 0, an empty string in a
column no processor fills, or a column whose processor already flagged the flow)
is skipped without a flag. An enricher with a
column missing from `flows` or `flows_local` writes no columns at all, only the
flag.

A legitimate mass deletion above both limits is rejected too: raise one and remove
`<snapshot_dir>/<name>.snap`.
An empty list never replaces a non-empty table. To empty a source on purpose,
disable the enricher, or delete its snapshot file and restart.

## Metrics

All carry `processor="<name>"`, prefix `sanzu_enrich_`.

| Metric | Counts |
|---|---|
| `lookups_total` | flows with at least one key looked up |
| `misses_total` | flows given any of the three flags |
| `unavailable_total{reason}`, `stale_total` | flows given that flag (reason: error, budget, allowance, breaker, degraded, incomplete, ambiguous, schema, dependency) |
| `errors_total` | failed source calls and lists, plus flows passed through a degraded enricher |
| `cache_hits_total`, `skipped_total` | per binding: answered from memory / not looked up |
| `source_requests_total`, `source_latency_seconds` | calls to the source |
| `sync_rejected_total`, `list_lookup_mismatch_total` | lists not applied / List and Lookup disagreeing |
| `data_age_seconds`, `entries`, `bytes`, `breaker_open` | gauges |
| `sync_interval_seconds` | gauge, listed enrichers only: alert on `data_age_seconds > 3 * sync_interval_seconds` |

The ten most missed keys of each enricher are logged every five minutes.

## Inspect

```sh
sanzu-enrich list-enrichers
sanzu-enrich <name> lookup field=value ...
sanzu-enrich <name> list --limit 20
sanzu-enrich <name> explain --row row.json   # one flow as a JSON object of row columns; - reads stdin
sanzu-enrich <name> coverage --clickhouse http://localhost:8123 --since 1h
```

## Without Go: remote enrichers

Declare an HTTP service in YAML (`type: remote`); no image rebuild is needed,
only its migration from `gen`. The format and protocol are documented in
`remote/remote.go`. `remote.Serve(addr, source)` serves a Go source the same way.

## Engines

`sdk` has no Connect or Bento dependency. An adapter calls `sdk.NewRuntime`, then
`ProcessBatch` with each message's structured map; see `enrichers/build/`.
