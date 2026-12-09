# Sanzu dashboards: conventions

Grafana loads every `*.json` in this directory, which is mounted at `/var/lib/grafana/dashboards`. The provider in `grafana/provisioning/dashboards/sanzu.yaml` (name `sanzu`) puts them in folder **Sanzu**. It sets `allowUiUpdates: false` and `disableDeletion: true` and rescans every 30 s. To change a dashboard, edit the JSON here. Edits made in the UI cannot be saved.

`tests/dashboards_static.py` checks every dashboard here except `pipeline-health.json` and `operations.json` (the Prometheus dashboards, checked by `tests/monitoring_dashboard.py` and `tests/operations_dashboard.py`) against the rules below. It runs offline with `python3 tests/dashboards_static.py [file ...]`, prints nothing on success, and exits 1 with one line per problem. Live checks: `make test-dashboards` (`tests/dashboards.py`: every query on every test range) and `make test-dashboards-boundary` (`tests/dashboards_boundary.py`: exact totals per Count option and 60 s buckets, on synthetic rows).

| File | uid | Default range | Reads |
|---|---|---|---|
| `traffic-overview.json` | `sanzu-overview` | `now-1h` | `sanzu.${table}` |
| `top-talkers.json` | `sanzu-top-talkers` | `now-1h` | `sanzu.${table}` |
| `exporters-interfaces.json` | `sanzu-exporters` | `now-1h` | `sanzu.${table}` |
| `raw-flows.json` | `sanzu-raw-flows` | `now-15m` | `sanzu.flows` only |

## Dashboard JSON

- Set `"id": null`. The uid comes from the table above, and new dashboards also use a `sanzu-` prefix. `tags` must include `sanzu`.
- Every `datasource` object, at panel, target and variable level, is exactly `{"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}`, except in `sanzu-raw-flows`, where it is uid `clickhouse-forensics` everywhere ([query lanes](../../docs/benchmarks/query-lanes.md)). Never reference the datasource by name, through a `${datasource}` variable, or through `__inputs`.
- Every target uses the shape that plugin 4.25.0 saves: `"editorType": "sql"`, `"rawSql"`, `"format"` (`0` = time series, `1` = table), `"queryType"` (`"timeseries"` / `"table"`), `"pluginVersion": "4.25.0"`.
- Time-series queries return the long format: `time`, one string label column and value columns. The plugin pivots this to wide, one field per label value. To show only the label in legends, set `fieldConfig.defaults.displayName` to `${__field.labels.<label column>}`.

## Hidden variables (identical in every dashboard)

`table`, `res` and `flow_count_expr` are `type: query`, `hide: 2`, `refresh: 2` (refresh on time range change), with the query as a plain SQL string.

`table` picks the source table from the time range. Let span = to - from and age = now - from. The rule:

- `flows` when span <= 1 h and age <= 15 d
- otherwise `flows_1m` when span <= 24 h and age <= 7 d
- otherwise `flows_5m` when span <= 31 d and age <= 90 d
- otherwise `flows_1h`

For example, a 1 h window that ended 10 days ago still reads `flows`.

```sql
SELECT multiIf(
  toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime) <= 3600    AND toUnixTimestamp(now()) - toUnixTimestamp($__fromTime) <= 15*86400, 'flows',
  toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime) <= 86400   AND toUnixTimestamp(now()) - toUnixTimestamp($__fromTime) <= 7*86400,  'flows_1m',
  toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime) <= 31*86400 AND toUnixTimestamp(now()) - toUnixTimestamp($__fromTime) <= 90*86400, 'flows_5m',
  'flows_1h')
```

The raw-flow search dashboard (`sanzu-raw-flows`) uses `SELECT 'flows'` instead, because addresses and ports exist only in `flows`.

The plugin backend expands `$__fromTime` / `$__toTime` to `toDateTime(<unix s>)` in variable queries too. Variable queries go through `metricFindQuery` with the dashboard range.

`res` is the narrowest time bucket, in seconds: the table's resolution, floored at the flow export interval (`export_interval`, below). So `flows` gives `${export_interval}` (60 by default), `flows_1m` gives `greatest(60, ${export_interval})`, `flows_5m` `greatest(300, ...)` and `flows_1h` `greatest(3600, ...)`:

```sql
SELECT multiIf('${table}' = 'flows_1m', greatest(60, ${export_interval}), '${table}' = 'flows_5m', greatest(300, ${export_interval}), '${table}' = 'flows_1h', greatest(3600, ${export_interval}), ${export_interval})
```

Why the floor: an exporter flushes a long-lived flow once per active timeout (60 s by PRD C6), so all the bytes of that minute arrive in one record with one `time_received`. On the default 1 h view the table is `flows` and Grafana's `$__interval_s` is about 2-5 s. With a 1 s floor, a minute of bytes landed in one 2 s bucket and was divided by 2 s: sawtooth peaks of tens of times the real rate, and utilisation panels far above 100 %. With buckets at least one export interval wide, each bucket holds about one flush per flow.

`export_interval` ("Flow export interval (s)") is a visible `custom` variable, the same in every dashboard: options `60,30,120,300`, default `60`. Set it to the active timeout your exporters use (the onboarding rule is 60 s or less). It is visible, not hidden, so a NOC whose routers flush every 30 s can get 30 s buckets without editing JSON; raising it smooths further. It sits before `res` in the variable list because `res` reads it.

`flow_count_expr` gives the flow count expression, used as `${flow_count_expr:raw}`:

```sql
SELECT if('${table}' = 'flows', 'count()', 'sum(flow_count)')
```

## Filter variables

Filter variables are `type: query`, `multi: true`, `includeAll: true`, `allValue: "'__all__'"` (quotes included), `refresh: 2`, and default to All (`"current": {"text": ["All"], "value": ["$__all"]}`). They take their options from `sanzu.${table}` with `WHERE $__timeFilter(time_received)`. For a value/text pair, return two columns: the plugin uses the first column as the value and the second as the text. For example:

```sql
SELECT DISTINCT toString(exporter_address) AS value,
       if(exporter_name = '', toString(exporter_address), exporter_name) AS text
FROM sanzu.${table} WHERE $__timeFilter(time_received) ORDER BY text
```

In panel SQL, apply each filter as `('__all__' IN (${var:singlequote}) OR <expr> IN (${var:singlequote}))`. Dashboards 1-3 have `exporter` (expr `toString(exporter_address)`). Top talkers adds a custom `direction` variable (`src`, `dst`). Exporters adds an interface filter that follows the same pattern.

Why `allValue` has the quotes: when All is selected, Grafana inserts a custom `allValue` verbatim and does not apply the `:singlequote` format to it. With `allValue: "__all__"`, the filter would render as `'__all__' IN (__all__)` and ClickHouse would fail with "Unknown expression or table expression identifier __all__". With `"'__all__'"` it renders as `'__all__' IN ('__all__')`, which is true. A concrete selection still goes through `:singlequote`, giving `IN ('a','b')`.

## Counting each packet once: the `boundary` variable ("Count")

goflow2 v2.2.7 gives flow records no direction, and the network totals sum every exporter. A flow seen by two exporters (in at an edge router, out at another), or sampled at both ingress and egress of one router, would be counted twice. `traffic-overview.json` and `top-talkers.json` therefore have a visible `custom` variable `boundary`, label **Count**, single value, default `in`:

| Text | Value | Panel condition |
|---|---|---|
| Entering at the edge (in = external) | `in` (default) | `in_if_boundary = 'external'` |
| Leaving at the edge (out = external) | `out` | `out_if_boundary = 'external'` |
| Crossing the edge (in or out external) | `edge` | `in_if_boundary = 'external' OR out_if_boundary = 'external'` |
| Every record (no filter; double-counts) | `all` | none |

(The last text uses `;`, not `,`: a comma would split the custom variable's option list.)

Every read of `sanzu.${table}` in those two dashboards, subqueries included, is filtered with exactly this expression (the static check enforces it), except the panels listed as exempt below:

```sql
AND multiIf('${boundary}' = 'in', in_if_boundary = 'external', '${boundary}' = 'out', out_if_boundary = 'external', '${boundary}' = 'edge', in_if_boundary = 'external' OR out_if_boundary = 'external', 1)
```

Panel titles show the filter: `(count: ${boundary})` on the narrow stats, `· ${boundary:text}` on the rest.

**Why `in` is the default, and the onboarding rule.** Sample **ingress only, on every interface** of every exporter. Then each packet produces one record at each router it enters, and exactly one of those records has an external input interface: the one where it entered the network. Counting `in_if_boundary = 'external'` counts every packet entering the network once. `edge` ("in OR out external", the focus group's suggestion) counts transit between external ports on two different routers twice: once at the entry router (in external) and once at the exit router (in internal, out external). It counts once only what enters and leaves on one router. Traffic that starts inside the network (from an interface marked `internal`) and leaves is not counted under `in`. Use `out` for it, or mark customer-facing ports `external` if customers should count as outside the network.

What each panel counts under each option ("record" = one flow record, scaled by sampling rate; a transit flow A to B across two routers leaves one record at A, in external / out internal, and one at B, in internal / out external):

| Dashboard | Panels | `in` (default) | `out` | `edge` | `all` |
|---|---|---|---|---|---|
| Overview | Total traffic, Average bit rate, Total packets, Flow records; bits/s and packets/s by IP version; flows/s by flow type; bits/s and average by protocol; average and bits/s by exporter | records entering the network from outside: each inbound or transit packet once, at its entry router. Traffic sourced on internal ports is not included | records leaving the network: each outbound or transit packet once, at its exit router | records touching an external port: transit across two routers twice, everything else once | every record: transit twice or more, plus internal-only hops and records with unknown boundary |
| Overview | Exporters | every exporter seen (filter not applied) | same | same | same |
| Overview | Traffic with unknown sampling rate | share of all records' reported (unscaled) bytes with `sampling_rate = 0` (filter not applied) | same | same | same |
| Overview | Traffic not counted: unknown boundary | share of bytes with `in_if_boundary = ''` | share with `out_if_boundary = ''` | share where one side is `''` and the other is not external | 0 |
| Top talkers | every panel (AS, country, own prefix, site / role / tenant; time series, bar gauges, tables) | as overview `in`: talkers by the traffic entering the network. With Direction `src` that is who sends to you, with `dst` which of your destinations receive it | as overview `out` | as overview `edge` | every record |

Records whose interfaces are not in the inventory (`connect/data/interfaces.csv`) have boundary `''` and are counted only under `all`. The stat "Traffic not counted: unknown boundary" shows their share for the selected option, so un-inventoried interfaces are never silently hidden. It is computed over all records of the selected exporters.

**Docker demo:** the `flowgen` service (`deploy/docker/demo.yaml`, `generator/flowgen.py`) sends sFlow, NetFlow v9 and IPFIX as the sample exporters edge-2 to edge-5, on inventory interfaces with boundary `external` and `internal`, so the overview and top talkers have traffic under the default. The NetFlow v5 `generator` sends ifIndex 0, so its rows have boundary `''` and show there only under **Every record**. `tests/dashboards.py` runs its "returns rows" check with every variable at its default, so a demo whose default view is empty fails it.

**Sampling rate 0** now means neither the flow nor the exporter inventory knew the rate (Connect applies a per-exporter default rate from the inventory when the flow reports 0). Such traffic is counted 1:1. The overview stat "Traffic with unknown sampling rate" shows its share of all records' bytes, and the Exporters table on `sanzu-exporters` has an `unknown sampling share` column per exporter.

## Sampling error (±% at 95 %)

`top-talkers.json` and `traffic-overview.json` show the sampling error of every scaled value they rank or total. The formula, its derivation and its limits are in `docs/rollups.md` "Sampling error"; the SQL is built in `tests/sampling_error.py`, and `python3 tests/sampling_error.py --static` fails when the JSON drifts from it.

- Both dashboards have a hidden `constant` variable `max_packet_bytes` (default `1522`, `hide: 2`): S, the largest packet size in the bytes bound. Set `9216` on jumbo-frame networks.
- Top talkers: every table panel has the columns `±% bytes (95%)` and `±% packets (95%)` next to `bits/s` and `packets/s`. They are text: `±0.42 %` (2 significant digits), `unknown rate` (every rate is 0 or 1 and some are 0: the value may be under-counted), `unsampled` (every rate is 1) or `too few samples` (fewer than 50 sampled packets). A cell that also holds rate-0 rows shows `±x % (excl. unknown rate)`: the ±% covers the sampled rows only. The bar gauges and time series have no error display (the plugin has no second value or error bar); their description points at the table columns.
- Overview: stats "Total traffic error" and "Total packets error" next to the totals, the table "Sampling error by exporter", and the time series "Sampling error per bucket" (numbers; gaps where the table would say `unknown rate`, `unsampled` or `too few samples`).
- The error queries use the same filters, `Count` expression and scaling expression as their neighbours. Variances are written with the scaled value (`toFloat64(bytes * N) * (toFloat64(N) - 1)`), so the rule that `bytes` and `packets` are always scaled still holds.

## Raw flow search (`sanzu-raw-flows`)

- `table` is `SELECT 'flows'`. `res`, `flow_count_expr` and `export_interval` are kept so every dashboard has the same variables. Panels read `sanzu.flows` directly, and a text panel says search covers the last 15 days.
- Filters are `textbox` variables (`src`, `dst`, `port`, `proto`, `exporter`). Interpolate them only as `${var:sqlstring}`, which quotes and escapes the value. An empty box matches everything: `(trimBoth(${var:sqlstring}) = '' OR ...)`.
- Addresses: IPv4 is stored IPv4-mapped (`::ffff:a.b.c.d`). Strip `^::ffff:` before `isIPAddressInRange`, and turn a bare address into `/32` or `/128`. Invalid input makes the panel show ClickHouse's "Neither IPv4 nor IPv6 address" error.
- Rows can show the reported `bytes` / `packets` next to the scaled columns. Any aggregate over them still uses the exact scaling expression, and the static check enforces this for this dashboard only.

## Panel SQL

- Read only `sanzu.${table}`, written as `${table}` and not `$table` (raw search: `sanzu.flows`). Always filter with `$__timeFilter(time_received)`.
- Bucket time series with `toStartOfInterval(time_received, INTERVAL greatest($__interval_s, ${res}) SECOND) AS time`. To get a per-second rate, divide sums by the same width, `greatest($__interval_s, ${res})`. Whole-range rates (stats, bar gauges) divide by `(toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime))`.
- Scale at query time, always with exactly `bytes * if(sampling_rate = 0, 1, sampling_rate)` and `packets * if(sampling_rate = 0, 1, sampling_rate)`. Never use bare `bytes` or `packets`. Bits/s is `8 * sum(bytes * if(sampling_rate = 0, 1, sampling_rate)) / <width>`.
- Sampling rate 0 means the exporter did not report one and is treated as 1. The overview's "Traffic with unknown sampling rate" stat shows the share of bytes this applies to. See `docs/rollups.md`.
- The one exception to scaling is that share. It is exactly `sumIf(bytes, sampling_rate = 0) / greatest(sum(bytes), 1)`, reported bytes on both sides: rate-0 bytes cannot be scaled, so scaling only the other side would shrink the share by about the sampling rate (a 1:1000 exporter that lost its rate on half its records would read 0.1%). The static check allows bare `bytes` only in this expression and requires it in the overview stat and the Exporters table.
- Always `sum()` the measures, because SummingMergeTree parts may still be unmerged. Count flows with `${flow_count_expr:raw}`.
- Dashboards 1-3 may use only columns that exist in the rollups: `time_received`, the dimension columns, `bytes`, `packets` and `flow_count`. `src_addr`, `dst_addr`, `src_port`, `dst_port`, `time_flow_start`, `time_flow_end` and `enrich_missing` exist only in `flows`.
- Show empty strings and AS 0 as `(unknown)`. Enrichment fills these in later.

## Testing a panel by hand

Substitute the variables in the panel SQL:

- `${table}` becomes the resolved table.
- `${res}` becomes its resolution floored at `export_interval` (60 for `flows` and `flows_1m` by default).
- `${flow_count_expr:raw}` becomes `count()` or `sum(flow_count)`.
- Each `${x:singlequote}` becomes `'__all__'`.
- Custom variables take their default (`export_interval` 60, `boundary` `in`; use `all` on Docker generator data).

Leave the plugin macros as they are. Then POST it to `/api/ds/query` as admin:

```json
{"from": "<ms>", "to": "<ms>", "queries": [{"refId": "A", "datasource": {"uid": "clickhouse"},
  "editorType": "sql", "rawSql": "...", "format": 1, "intervalMs": 60000}]}
```
