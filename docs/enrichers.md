# Enrichers

An enricher adds columns to every flow from a source outside the flow: NetBox, an IPAM, a billing
system, a service you write. You write the part that talks to the source; the Sanzu enricher SDK
keeps the answers in memory inside Redpanda Connect, so storing a flow never waits for a call it
can avoid. Three ship with Sanzu, all **off by default**:

| Enricher | Looks up | Writes | Source |
|---|---|---|---|
| `netbox_device` | the exporter's address | `exporter_nb_*` | NetBox |
| `netbox_interface` | the exporter's in and out interface | `in_if_nb_*`, `out_if_nb_*` | NetBox |
| `customer` | source and destination address (longest prefix) | `src_customer_*`, `dst_customer_*` | a CSV file or URL |

Enrichers run after the four built-in processors (exporter, interface, GeoIP, prefix:
[enrichment.md](enrichment.md)) and never write their columns. Column types and the full list:
[schema-enrichers.md](schema-enrichers.md). Writing your own: [below](#write-your-own-in-15-minutes).
The developer reference is [enrichers/README.md](../enrichers/README.md).

Enrichers need the Sanzu build of Redpanda Connect (`sanzu-connect`, `enrichers/build/`). The stock
image does not start with this repository's `connect/` directory.

## Try it

```sh
make up-enrichers          # the stack plus a NetBox test double, all three enrichers on
curl -s 'http://localhost:8123/' --data-binary "
  SELECT exporter_nb_name, in_if_nb_name, in_if_nb_description, src_customer_name, enrich_missing
  FROM sanzu.flows WHERE time_received > now() - 60 AND exporter_nb_name != '' LIMIT 5 FORMAT PrettyCompact"
make down
```

The double (`enrichers/netbox/netboxtest`) holds the demo exporters of `connect/data/`. It is a test
double, not NetBox.

## Flags: what an empty value means

A flow is always stored. What an enricher could not do is recorded in `enrich_missing`:

| Flag | Meaning | The value |
|---|---|---|
| `<name>` | the source has no such object, as of processing | empty, and that is the truth |
| `<name>:unavailable` | it could not be determined: source down and nothing cached, no list loaded yet, an ambiguous match, columns missing in ClickHouse, a broken configuration | empty: **a gap** |
| `<name>:stale` | the source is failing and the value is older than `stale_after` | present, probably right |

`netbox_interface` and `customer` do two lookups per flow (in/out, source/destination); there is one
flag per enricher, so look at the columns to see which side it is about.

```sql
-- rows an enricher could not resolve (the gaps), last hour
SELECT count() FROM sanzu.flows
WHERE time_received > now() - INTERVAL 1 HOUR AND has(enrich_missing, 'netbox_interface:unavailable');

-- any flag of one enricher
SELECT arrayJoin(arrayFilter(x -> startsWith(x, 'netbox_interface'), enrich_missing)) AS flag, count()
FROM sanzu.flows WHERE time_received > now() - INTERVAL 1 HOUR GROUP BY flag;

-- exporters NetBox does not know
SELECT DISTINCT exporter_address FROM sanzu.flows
WHERE time_received > now() - INTERVAL 1 HOUR AND has(enrich_missing, 'netbox_device');
```

A key that the flow simply does not carry (interface index 0, address `::`, or an interface name the
`interface` processor already flagged) is skipped: no lookup, no flag.

Rows are not repaired later. ClickHouse mutations on the raw table are heavy and the rollup views
never fire again, so `:unavailable` rows stay as they are.

## Outputs as rollup keys

By default an enricher column exists only in `sanzu.flows` (15 days). Tag an output `rollup` and
`sanzu-enrich gen` also writes one migration (`03NN_enrich_rollups.sql`) that appends the column to the
sorting key of `flows_{1m,5m,1h}_local`, adds it to the Distributed tables and replaces each
rollup view with `ALTER ... MODIFY QUERY` (never a drop), then renames each view away and back so that
re-sent INSERTs stay deduplicated in the rollups after a ClickHouse restart. Totals stay exact. Rows stored
before the migration, and rows around it, may carry the empty value for the new key.

**Stop Connect while a rollup migration runs** (the release carrying `0303_enrich_rollups.sql`, and any later
`03NN_enrich_rollups.sql`). Kafka keeps the flows meanwhile; Connect resumes from its committed offsets.

- Docker: `docker compose --env-file .env -f deploy/docker/compose.yaml stop connect` (without a `./.env`,
  leave out `--env-file .env`), then `make up`.
  `make up` runs `clickhouse-migrate` and starts Connect only once it has completed (Connect depends on
  it), so Connect is down for the whole migration. Running `make up` with Connect still up would migrate
  under a running Connect. Without rebuilding anything: `stop connect`, `run --rm clickhouse-migrate`,
  `start connect` (same `docker compose --env-file .env -f deploy/docker/compose.yaml` prefix).
- Helm: the migrations are a pre-upgrade hook and the old Connect keeps writing while it runs, so scale it
  down first and back up after:

  ```sh
  kubectl -n <ns> scale deployment/<fullname>-connect --replicas=0
  kubectl -n <ns> wait --for=delete pod --timeout=180s \
    -l app.kubernetes.io/instance=<release>,app.kubernetes.io/component=connect
  helm upgrade <release> ...          # the pre-upgrade hook Job applies the migrations
  kubectl -n <ns> scale deployment/<fullname>-connect --replicas=<connect.replicas>
  ```

  `<fullname>` is the release name unless `fullnameOverride` is set. With `connect.autoscaling.enabled`
  the Deployment has no `replicas` and the HPA does not scale up from 0: scale to
  `connect.autoscaling.minReplicas` in the last step.

Migrating with Connect running anyway: an INSERT that starts within one of the renames (about 0.2 ms
per view) skips that view and the rollup is short; an INSERT that lands between a view's `MODIFY QUERY` and
its rename (milliseconds) and is re-sent later counts twice there. Either makes the rollup differ from raw
for that hour: `SanzuRollupMismatch` fires once the hour is checked and
[rebuilding the hour from raw](rollups.md#rebuild-a-rollup-from-raw) repairs it. A hand-written migration
that ALTERs a rollup view needs the same rename and the same stop:
[why](benchmarks/enricher-rollups.md#mv-dedup-after-alter).

Every key column multiplies rollup rows by the number of distinct values it adds, so tag an output only if

1. it is a function of keys the rollup already has (`exporter_address`, `in_if_index`,
   `out_if_index`) or has a small fixed set of values (a customer id), and
2. it raises 1-hour rollup rows per raw row by at most 5 % on a zipf run with enrichers
   (`tests/enrichers_rollup_cardinality.sh`; [numbers](benchmarks/enricher-rollups.md)), and
3. it is not free text, a list or something that is edited often: descriptions and tags are
   refused (`highcard`, `[]string` and `float64` outputs cannot be `rollup`).

Renaming a value at the source (a NetBox site, say) splits a rollup row from then on, because old rows
keep the old value. Removing the tag later does not remove the key; that takes a hand-written migration.
The shipped enrichers tag: see `docs/schema-enrichers.md` (the Rollup column).

## How fresh is a value?

An enricher either **lists** its source (all three shipped ones) or **looks up** one key at a time.

- **Listed.** Every `sync_interval` (10 minutes, ±10 %) the whole source is read and the table in
  memory is replaced in one step. A change at the source, including a rename of a device's site or a
  deletion, reaches flows within `sync_interval` + the time the list takes. A key that is not in a
  complete table is "not found" without a call.
- **Lookup only** (`netbox_interface` with `mode: lookup`, `remote` without `list`). A value is
  re-read after `ttl` (15 minutes), a "not found" or "ambiguous" after `negative_ttl` (1 minute).
  Both are refreshed ahead at 80 % of that time and served while they are refetched. A flow with a key
  not in the cache waits at most `wait_budget` (20 ms), and all flows together at most
  `wait_allowance` (50 ms per second per enricher and replica); after that it is stored flagged
  `:unavailable` while the answer is fetched for the flows that follow.
- **Source failing.** Values already in memory keep being used. Beyond `stale_after` (listed:
  2 x `sync_interval`; lookup: `ttl`) the flows are flagged `:stale`. There is no age at which
  values are thrown away.
- **"As of the flow" means "as of processing".** After consumer lag, an outage or a DLQ replay,
  flows get the values current when they are processed, not when they were captured. Two Connect
  replicas can differ for up to one sync interval.
- **Restarts.** Each accepted list is saved to `SANZU_ENRICH_SNAPSHOT_DIR`; a restarted Connect
  starts from it (flagged `:stale` if old) instead of waiting. With no snapshot and the source down,
  the first flows wait up to `preload_wait` (2 minutes; Kafka buffers them), then are stored flagged
  `:unavailable`.
- **A suspicious list is refused.** An empty list, or one that would drop more than 10 % of the
  entries (and more than 10 entries), is not applied: the old table stays and
  `sanzu_enrich_sync_rejected_total` rises. For an intended mass deletion raise
  `max_delete_ratio`, or delete `<snapshot_dir>/<name>.snap` and restart.

Source load does not depend on the flow rate: a listed enricher reads its source once per
`sync_interval` per Connect replica; a lookup one asks once per distinct key per `ttl` per replica,
capped by `source_rps` (20).

## NetBox

NetBox 4.x REST API. Both enrichers find the device by `exporter_address` = its **primary** IPv4 or
IPv6 address; if your exporters send from a loopback, make that the primary address. Virtual
machines and members of a virtual chassis without their own primary address are not found. Two
devices with the same primary address (two VRFs) are ambiguous: `:unavailable`, never a guess.

**`netbox_device`**: `exporter_nb_name`, `_site`, `_role`, `_tenant`, `_platform`.

**`netbox_interface`**: `in_if_nb_*` and `out_if_nb_*`: `name`, `description`, `speed` (bit/s),
`type`, `tags` (slugs). Two ways to match the flow's interface:

- `ifindex_field` set to a NetBox interface custom field that holds the SNMP ifIndex (e.g.
  `snmp_index`): preferred, it depends on nothing else.
- empty (default): by `in_if_name` / `out_if_name`, which the `interface` processor takes from your
  `interfaces.csv`. Vendor abbreviations match (`Gi0/0/1` = `GigabitEthernet0/0/1`). An exporter
  that is not in the CSV has no name to match with.

`mode: list` (default) keeps every interface in memory. `mode: lookup` asks per interface (three
requests each) and caches: for estates where listing is too slow.

**Token rights** (read only): `dcim.device`, `dcim.interface`, `ipam.ipaddress` "view". A token that
may see only part of the estate looks like deletions to the enricher: the guard above refuses the
list.

NetBox and the CSVs overlap (names, sites). Each writes its own columns; query the `*_nb_*` ones if
NetBox is your source of truth.

| Setting | Variable (Docker) | Helm |
|---|---|---|
| on/off | `SANZU_ENRICH_NETBOX_DEVICE_ENABLED`, `SANZU_ENRICH_NETBOX_INTERFACE_ENABLED` | `enrichers.<name>.enabled` |
| URL | `SANZU_ENRICH_NETBOX_DEVICE_URL`, `SANZU_ENRICH_NETBOX_INTERFACE_URL` | `enrichers.<name>.config.url` |
| token | `SANZU_ENRICH_NETBOX_DEVICE_TOKEN`, `SANZU_ENRICH_NETBOX_INTERFACE_TOKEN` | `enrichers.<name>.secretRef.token` |
| ifIndex custom field | `SANZU_ENRICH_NETBOX_INTERFACE_IFINDEX_FIELD` | `enrichers.netbox_interface.config.ifindex_field` |
| list or lookup | `SANZU_ENRICH_NETBOX_INTERFACE_MODE` | `enrichers.netbox_interface.config.mode` |

## Customer

`src_customer_id`, `src_customer_name`, `dst_customer_id`, `dst_customer_name`: the most specific
customer prefix containing the address. The source is a CSV file or an `http(s)://` URL serving it:

```csv
prefix,customer_id,customer_name
10.0.1.0/24,C-1002,Globex
10.0.1.128/25,C-1003,Globex Analytics
```

The header is required; `#` starts a comment; a bad line, or one prefix with two customers, rejects
the whole list (the previous table stays).

An address in no prefix is "not a customer": empty columns, **no flag**. Only addresses inside
`own_ranges` (space you hand to customers) with no customer are flagged `customer`.

`customer_id` is your billing or CRM customer; `src_net_tenant` (the `prefix` processor) is the
tenant of your own prefixes. Both are kept.

| Setting | Variable (Docker) | Helm |
|---|---|---|
| on/off | `SANZU_ENRICH_CUSTOMER_ENABLED` | `enrichers.customer.enabled` |
| CSV path or URL (default `/connect/data/customers.csv`, sample data) | `SANZU_ENRICH_CUSTOMER_SOURCE` | `enrichers.customer.config.source` |
| own ranges, comma separated | `SANZU_ENRICH_CUSTOMER_OWN_RANGES` | `enrichers.customer.config.own_ranges` |
| `Authorization` header of a URL source (whole value, e.g. `Bearer abc`) | `SANZU_ENRICH_CUSTOMER_TOKEN` | `enrichers.customer.secretRef.token` |

## Configuration

Each enricher has `connect/enrichers/<name>.yaml`: `enabled`, `config` and any cache setting
(`sync_interval`, `ttl`, `stale_after`, `max_bytes`, ... : full table in
[enrichers/README.md](../enrichers/README.md#configuration)). `${VAR:default}` is expanded; secrets
are read only from `SANZU_ENRICH_<NAME>_<FIELD>`. Restart Connect after a change.

A malformed file, an unknown key or enricher name stops the whole enrichers processor: every flow is
flagged `enrichers:unavailable` (`make test-enrichers` catches this before you deploy). Anything else
(source unreachable, bad token, missing column) affects only that enricher. None of it sends a flow
to the dead letter queue.

Apply an enricher's migration before you turn it on. At start Connect asks ClickHouse for the
columns, and an enricher whose columns are missing writes none (its flows are flagged
`:unavailable`) until they exist. If ClickHouse cannot be asked at start, the enrichers write their
columns anyway, and the check is repeated within 30 s. Should a column really be missing, the
batches already written with it are held, like any row with a field the table lacks (see
`connect/pipeline.yaml`): not stored, not dead-lettered, retried. That stops the whole Connect
replica, not only those rows. It stores nothing more, even after the enricher has fallen back
to flag-only for new flows, and the Kafka lag rises. Either of these ends it:

- Apply the migration. The held rows are then stored with their values.
- Restart Connect while ClickHouse is up. The uncommitted records are delivered again; the
  enricher, now degraded, writes no columns and flags them `<name>:unavailable`. Nothing is lost
  or stored twice.

`flows-raw` retention (48 hours) is the deadline for either. `SanzuConnectOutputErrors` and
`SanzuKafkaConsumerLagHigh` watch the stalled output and the backlog.

### Docker

The variables above go in `.env` or the shell; compose passes them on (the list,
`deploy/docker/connect-enrichers.yaml`, is generated). For your
own NetBox:

```sh
cat >> .env <<'EOF'
SANZU_ENRICH_NETBOX_DEVICE_ENABLED=true
SANZU_ENRICH_NETBOX_DEVICE_URL=https://netbox.example.com
SANZU_ENRICH_NETBOX_DEVICE_TOKEN=...
EOF
make up
```

Do not commit `.env`. Cache settings are edited in `connect/enrichers/<name>.yaml`. The Docker
Connect container has a 1 GB memory limit (`CONNECT_MEMORY_LIMIT`, `deploy/docker/connect.yaml`); a NetBox with more than
about 100,000 interfaces needs more ([sizing](../deploy/helm/README.md#memory)).

### Kubernetes

```yaml
enrichers:
  netbox_device:
    enabled: true
    config: {url: https://netbox.example.com}
    secretRef: {token: {name: netbox-token, key: token}}
    settings: {sync_interval: 15m}
```

See [deploy/helm/README.md](../deploy/helm/README.md#enrichers) for the image, secrets, snapshots,
memory sizing and egress.

### Check before you turn one on

`sanzu-enrich` (in `enrichers/`, `go run ./cmd/sanzu-enrich`) uses the same code as Connect:

```sh
sanzu-enrich netbox_device lookup device=192.0.2.1     # one key, straight to the source
sanzu-enrich netbox_interface list --limit 20          # what a sync would load
sanzu-enrich netbox_device coverage --clickhouse http://localhost:8123 --since 1h
                                                       # how many of your recent flows would resolve
```

## Metrics and alerts

All metrics carry `processor="<name>"` and the prefix `sanzu_enrich_`: `lookups_total`,
`misses_total` (any flag), `errors_total`, `cache_hits_total`, `skipped_total`,
`unavailable_total{reason}`, `stale_total`, `source_requests_total`, `source_latency_seconds`,
`sync_rejected_total`, `list_lookup_mismatch_total`, `entries`, `bytes`, `data_age_seconds`, `sync_interval_seconds` (listed only),
`breaker_open`. Definitions: [enrichers/README.md](../enrichers/README.md#metrics). Connect's log
names the ten most missed keys of each enricher every five minutes.

### Alerts

`prometheus/rules/sanzu-enrichers.yaml` (Docker Prometheus loads it; the chart renders it with
`monitoring.prometheusRules.enabled`):

| Alert | Fires when | First thing to check |
|---|---|---|
| `SanzuEnricherUnavailable` | over 1 % of an enricher's flows are `:unavailable` for 10 min | `unavailable_total` by `reason`, Connect's log |
| `SanzuEnricherBreakerOpen` | a lookup source has been failing for 5 min | the source |
| `SanzuEnricherSyncRejected` | a list failed or was refused in the last 30 min (one failed request to the source is enough) | Connect's log: `sync failed` (source) or `sync rejected` (a real mass deletion? token rights) |
| `SanzuEnricherDataStale` | a listed enricher has had no accepted list for 3 x its `sync_interval` | the source |
| `SanzuEnricherListLookupMismatch` | `List` and `Lookup` disagreed for a key | the enricher's code |
| `SanzuEnricherSchemaMissing` | columns missing in ClickHouse (at once) | run the migrations, restart Connect |
| `SanzuEnrichersNotRunning` | the whole processor could not be built | Connect's start-up log names the file |

## Write your own in 15 minutes

You need Go (the version in `enrichers/go.mod`) and Docker. The example adds the team that owns
each exporter, from a JSON API: `GET /devices?ip=192.0.2.1` returns
`{"results": [{"owner_team": "core-net"}]}`, or an empty list for an unknown address. The column
will be `exporter_team_team`.

**1. Scaffold** (about 2 s):

```sh
cd enrichers
go run ./cmd/sanzu-enrich new exporter_team --keys exporter_address:ip --outputs team
```

This writes `exporter_team/exporter_team.go` (Config, Key, Out, `Lookup`) and a test with an API
double that answers: one object, none, two, 404, 403, 500 and a timeout.

- `--keys field:type,...`: the row columns a lookup is keyed by, each `ip`, `string` or `uint64`.
- `--outputs field[:type],...`: the values it adds: `string` (default), `highcard`, `uint64`,
  `int64`, `float64`, `bool` or `[]string`.
- Each output becomes a column named `<prefix><field>`. The scaffold sets the prefix to
  `<name>_` in `Bindings[].Prefix`; change it there, before the first `gen`, for another name
  (`exporter_` would give `exporter_team`).

- Add `,rollup` to an output's tag (`Site string \`sanzu:"site,rollup"\``) to make its column a key
  of `flows_1m`, `flows_5m` and `flows_1h` as well as a raw column; see
  [Outputs as rollup keys](#outputs-as-rollup-keys).

The scaffold assumes an HTTP/JSON API. For a table that is compiled in or read from a file, see
[From a static table](#from-a-static-table) below.

**2. Fit it to your API.** In `exporter_team.go`, three changes:

```go
type apiObject struct {
	Team string `json:"owner_team"`          // the API's field name
}

// in Lookup: the API's query
query := url.Values{"ip": {k.ExporterAddress.String()}}
...
s.get(ctx, "/devices?"+query.Encode(), &body)
```

and the same in the test's double (path `/devices`, query `ip`, field `owner_team`). Keep the error
rules: `sdk.ErrNotFound` only when the API says there is no such object, `sdk.ErrAmbiguous` for
several, any other error when you cannot tell. Do not cache or retry; the SDK does. If your API can
list everything, add `List` and there is no call per key at all (see `enrichers/netbox/device.go`).

**3. Test and generate** (about 10 s):

```sh
go test -race ./exporter_team
cd .. && make enrichers-gen
```

`make enrichers-gen` (that is, `sanzu-enrich gen`) writes everything that follows from the new
package:

- the imports of Connect, Bento and the CLI;
- `connect/enrichers/exporter_team.yaml`;
- the migration `clickhouse/migrations/03NN_enrich_exporter_team.sql` (`03NN`: the next free number from 0300, assigned by the generator);
- the docs, the manifest and `deploy/enrichers.env`;
- the variables Docker Compose passes to Connect;
- a disabled `enrichers.exporter_team` block in `deploy/helm/sanzu/values.yaml`.

Try a key without the stack (only the API must be up):

```sh
cd enrichers
SANZU_ENRICH_EXPORTER_TEAM_URL=http://localhost:8000 \
  go run ./cmd/sanzu-enrich exporter_team lookup exporter_address=192.0.2.1
echo '{"exporter_address": "::ffff:192.0.2.1"}' | SANZU_ENRICH_EXPORTER_TEAM_URL=http://localhost:8000 \
  go run ./cmd/sanzu-enrich exporter_team explain --row -
```

`explain --row` takes one flow as a JSON object of row columns (as `SELECT ... FORMAT
JSONEachRow` prints them; columns the bindings do not read can be left out). It prints each
binding's key, verdict (`hit`, `not_found`, `unavailable` with its reason) and values, and the
flags the flow would get.

**4. Run it.** To try it, set in `connect/enrichers/exporter_team.yaml`:

```yaml
  enabled: true
  config:
    url: http://team-api:8000
```

then build, start the stack and give it an API. A stand-in, saved as `teamapi.py`:

```python
import http.server, json, urllib.parse
TEAMS = {"192.0.2.1": "core-net", "192.0.2.2": "core-net", "192.0.2.3": "warehouse-it", "192.0.2.4": "campus-it"}
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        ip = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query).get("ip", [""])[0]
        self.send_response(200); self.end_headers()
        self.wfile.write(json.dumps({"results": [{"owner_team": TEAMS[ip]}] if ip in TEAMS else []}).encode())
http.server.ThreadingHTTPServer(("", 8000), H).serve_forever()
```

```sh
make connect-image up
docker run -d --rm --name team-api --network docker_default --network-alias team-api \
  -v "$PWD/teamapi.py:/app.py:ro" python:3.13.18-alpine3.24 python3 /app.py
curl -s localhost:8123/ --data-binary "SELECT exporter_team_team, count() FROM sanzu.flows
  WHERE exporter_team_team != '' GROUP BY 1"
```

(`docker_default` is the stack's network; with `COMPOSE_PROJECT_NAME` set it is `<name>_default`.)
Rows appear within about 30 s: the first calls fail before the API is up, and the SDK then leaves
it alone for 30 s. Meanwhile those flows are stored flagged `exporter_team:unavailable`.

**5. Before you commit.** Put the `${SANZU_ENRICH_EXPORTER_TEAM_ENABLED:false}` and
`${SANZU_ENRICH_EXPORTER_TEAM_URL:}` defaults back (with an enricher on in the file, the pipeline
tests fail: they expect it off). Then run what CI runs on every push:

```sh
make enrichers-gen && make check
```

`make check` must pass with no other file edited. If it fails anywhere outside your package and
the generated files, that is a framework bug: `make test-enrichers-newcomer` checks this case
(a scaffolded enricher, `make enrichers-gen`, then `make check` of a copy). Docker and Kubernetes
need nothing more: `gen` added the Compose variables and the Helm values block (edit its comments
if you like; it is never rewritten). The alerts cover the new enricher as they are.

Measured while writing this (16-core host, load 18-30, Docker images and Go modules already
cached): scaffold 2 s, `go test -race` 6 s, `gen` 1 s, `make connect-image` 12 s, `make up` 30 s,
first rows 29 s later. The rest of the 15 minutes is yours for step 2. A first build with empty
caches takes longer (not measured).

### From a static table

A source with no API, such as a table in the code or a file read at start-up, needs no
scaffold beyond the package. It implements `List` instead of `Lookup`. The SDK then lists it at
start and every `sync_interval`, and answers every flow from memory. This one names the
destination port's service. Save it as `enrichers/port_service/port_service.go`:

```go
// Package port_service names the destination port's service from a table
// compiled in: no source to call. It is listed at start-up and once a day.
package port_service

import (
	"context"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
)

type Config struct{}

type Key struct {
	Port uint64 `sanzu:"port"`
}

type Out struct {
	Name string `sanzu:"name"`
}

var services = map[uint64]string{22: "ssh", 53: "dns", 80: "http", 443: "https"}

type source struct{}

// List makes the enricher listed: every flow is answered from memory, and a
// port not in the table is "not found" without any call.
func (source) List(_ context.Context, emit func(Key, Out)) error {
	for port, name := range services {
		emit(Key{port}, Out{name})
	}
	return nil
}

// FlagMiss false: an unnamed port is normal, so it gets an empty name and no flag.
func (source) FlagMiss(Key) bool { return false }

func init() {
	sdk.Register(sdk.Def[Config, Key, Out]{
		Name:     "port_service",
		Doc:      "Service name of the destination port: dst_port_service_name",
		Bindings: []sdk.Binding{{Prefix: "dst_port_service_", Key: map[string]string{"port": "dst_port"}}},
		New:      func(Config) (any, error) { return source{}, nil },
		Defaults: sdk.Settings{SyncInterval: 24 * time.Hour},
	})
}
```

Notes:

- The column is `Prefix` + output name: `dst_port_service_name`.
- `FlagMiss` returning false means a port that is not in the table gets `''` with no flag in
  `enrich_missing`. Leave `FlagMiss` out if a miss is worth flagging.
- To read a file instead, put its path in `Config` (for example ``Path string `sanzu:"path,required"` ``)
  and read it in `List`. A failed read must return an error: the SDK then keeps the last table.
  `enrichers/customer` reads a CSV file or URL this way.

Its test, `port_service_test.go`, runs the same conformance suite as any enricher:

```go
package port_service

import (
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

func TestConformance(t *testing.T) {
	sdktest.Conformance(t, "port_service", sdktest.Fixtures{
		Found:    []sdktest.Case{{Key: map[string]any{"port": uint64(443)}, Want: map[string]any{"name": "https"}}},
		NotFound: []map[string]any{{"port": uint64(8443)}},
	})
}
```

Then step 3 onwards as above:

```sh
go test -race ./port_service
cd .. && make enrichers-gen
cd enrichers && go run ./cmd/sanzu-enrich port_service lookup port=443
echo '{"dst_port": 8443}' | go run ./cmd/sanzu-enrich port_service explain --row -
```

The lookup prints `"status": "hit"` and `"name": "https"`. The explain prints `verdict not_found`
and `flags added to enrich_missing: []`. (Both checked while writing this.)

### The same as a separate service (`remote`)

Any HTTP service that speaks the small protocol in
[enrichers/remote/remote.go](../enrichers/remote/remote.go) works, in any language, with no rebuild
of Connect: the cache, flags and metrics stay inside Connect. For Go, `remote.Serve` turns a source
into such a service. Put the same `Key`, `Out` and `Lookup` in a `main` package:

```go
type source struct{ base string }

func (s source) Lookup(ctx context.Context, k Key) (Out, error) { /* as above */ }

func main() {
	log.Fatal(remote.Serve(":9000", source{base: os.Getenv("TEAM_API")}))
}
```

and declare it in `connect/enrichers/exporter_team.yaml` instead of a compiled-in package (the two
cannot share a name):

```yaml
exporter_team:
  type: remote
  enabled: true
  url: http://team-remote:9000
  keys:
    exporter_address: exporter_address
  outputs:
    team: string
```

`make enrichers-gen` still writes the migration; apply it (`make up`), run the service where Connect
can reach it, and restart Connect. A token, if the service wants one, is
`SANZU_ENRICH_EXPORTER_TEAM_TOKEN`, sent as `Authorization: Bearer`.

## Performance

Measured cost, capacity numbers and the cache proof: [benchmarks/enrichers.md](benchmarks/enrichers.md).

## Without the custom build: literal maps

If you cannot run the Sanzu Connect image, an enumerable source can still be exported to a file and
compiled into a Bloblang map, the way `connect/data/` and the four built-in processors work
([enrichment.md](enrichment.md)). It also works from memory (per flow it costs more: about 6-7 µs against 1.2 µs for the SDK, [benchmarks](benchmarks/enrichers.md)), but:

- Connect loads the data at start; refreshing means a restart, or `run -w`, which stops the whole
  pipeline while the map is parsed (measured: 0.23 s for 10,000 entries, 2.3 s for 100,000, per
  refresh and replica).
- You write the exporter, the builder, the mapping, the flags and the metrics yourself.
- Only for sources small enough to export and parse; no stale flags, no lookup of unknown keys.

The same note applies to Bento, except that Sanzu also builds a Bento binary with the enrichers
(`enrichers/build/bento`).
