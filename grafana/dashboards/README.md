# Sanzu dashboards: conventions

Grafana loads every `*.json` in this directory, which is mounted at `/var/lib/grafana/dashboards`. The provider in `grafana/provisioning/dashboards/sanzu.yaml` (name `sanzu`) puts them in folder **Sanzu**. It sets `allowUiUpdates: false` and `disableDeletion: true` and rescans every 30 s. To change a dashboard, edit the JSON here. Edits made in the UI cannot be saved.

`tests/dashboards_static.py` checks every dashboard here except `pipeline-health.json` (the monitoring dashboard) against the rules below. It runs offline with `python3 tests/dashboards_static.py [file ...]`, prints nothing on success, and exits 1 with one line per problem.

| File | uid | Default range | Reads |
|---|---|---|---|
| `traffic-overview.json` | `sanzu-overview` | `now-1h` | `sanzu.${table}` |
| `top-talkers.json` | `sanzu-top-talkers` | `now-1h` | `sanzu.${table}` |
| `exporters-interfaces.json` | `sanzu-exporters` | `now-1h` | `sanzu.${table}` |
| `raw-flows.json` | `sanzu-raw-flows` | `now-15m` | `sanzu.flows` only |

## Dashboard JSON

- Set `"id": null`. The uid comes from the table above, and new dashboards also use a `sanzu-` prefix. `tags` must include `sanzu`.
- Every `datasource` object, at panel, target and variable level, is exactly `{"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}`. Never reference the datasource by name, through a `${datasource}` variable, or through `__inputs`.
- Every target uses the shape that plugin 4.25.0 saves: `"editorType": "sql"`, `"rawSql"`, `"format"` (`0` = time series, `1` = table), `"queryType"` (`"timeseries"` / `"table"`), `"pluginVersion": "4.25.0"`.
- Time-series queries return the long format: `time`, one string label column and value columns. The plugin pivots this to wide, one field per label value. To show only the label in legends, set `fieldConfig.defaults.displayName` to `${__field.labels.<label column>}`.

## Hidden variables (identical in every dashboard)

All three are `type: query`, `hide: 2`, `refresh: 2` (refresh on time range change), with the query as a plain SQL string.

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

`res` is the table's resolution in seconds:

```sql
SELECT multiIf('${table}' = 'flows_1m', 60, '${table}' = 'flows_5m', 300, '${table}' = 'flows_1h', 3600, 1)
```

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

## Raw flow search (`sanzu-raw-flows`)

- `table` is `SELECT 'flows'`. `res` and `flow_count_expr` are kept so every dashboard has the same three variables. Panels read `sanzu.flows` directly, and a text panel says search covers the last 15 days.
- Filters are `textbox` variables (`src`, `dst`, `port`, `proto`, `exporter`). Interpolate them only as `${var:sqlstring}`, which quotes and escapes the value. An empty box matches everything: `(trimBoth(${var:sqlstring}) = '' OR ...)`.
- Addresses: IPv4 is stored IPv4-mapped (`::ffff:a.b.c.d`). Strip `^::ffff:` before `isIPAddressInRange`, and turn a bare address into `/32` or `/128`. Invalid input makes the panel show ClickHouse's "Neither IPv4 nor IPv6 address" error.
- Rows can show the reported `bytes` / `packets` next to the scaled columns. Any aggregate over them still uses the exact scaling expression, and the static check enforces this for this dashboard only.

## Panel SQL

- Read only `sanzu.${table}`, written as `${table}` and not `$table` (raw search: `sanzu.flows`). Always filter with `$__timeFilter(time_received)`.
- Bucket time series with `toStartOfInterval(time_received, INTERVAL greatest($__interval_s, ${res}) SECOND) AS time`. To get a per-second rate, divide sums by the same width, `greatest($__interval_s, ${res})`. Whole-range rates (stats, bar gauges) divide by `(toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime))`.
- Scale at query time, always with exactly `bytes * if(sampling_rate = 0, 1, sampling_rate)` and `packets * if(sampling_rate = 0, 1, sampling_rate)`. Never use bare `bytes` or `packets`. Bits/s is `8 * sum(bytes * if(sampling_rate = 0, 1, sampling_rate)) / <width>`.
- Sampling rate 0 means the exporter did not report one and is treated as 1. The overview's "Traffic with unknown sampling rate" stat shows the share of bytes this applies to. See `docs/rollups.md`.
- Always `sum()` the measures, because SummingMergeTree parts may still be unmerged. Count flows with `${flow_count_expr:raw}`.
- Dashboards 1-3 may use only columns that exist in the rollups: `time_received`, the dimension columns, `bytes`, `packets` and `flow_count`. `src_addr`, `dst_addr`, `src_port`, `dst_port`, `time_flow_start`, `time_flow_end` and `enrich_missing` exist only in `flows`.
- Show empty strings and AS 0 as `(unknown)`. Enrichment fills these in later.

## Testing a panel by hand

Substitute the variables in the panel SQL:

- `${table}` becomes the resolved table.
- `${res}` becomes its resolution.
- `${flow_count_expr:raw}` becomes `count()` or `sum(flow_count)`.
- Each `${x:singlequote}` becomes `'__all__'`.
- Custom variables take their default.

Leave the plugin macros as they are. Then POST it to `/api/ds/query` as admin:

```json
{"from": "<ms>", "to": "<ms>", "queries": [{"refId": "A", "datasource": {"uid": "clickhouse"},
  "editorType": "sql", "rawSql": "...", "format": 1, "intervalMs": 60000}]}
```
