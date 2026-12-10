# Query lanes and the dashboard query cache (T14)

**Status: observed on a Docker stack (ClickHouse 26.8.55.16, one shard, two replicas).** The Helm
chart was installed on kind (single node, [results](results/20261210T012013Z-T13-helm-kind.txt)): both datasources answered as their
ClickHouse users; the limits and the cache were not exercised there. Statements marked "from source" come from the
sources of ClickHouse `v26.8.55.16-lts`, grafana-clickhouse-datasource `v4.25.0` (with clickhouse-go
`v2.51.0` and sqlds `v5.6.0`) and Grafana `v13.3.2` and were not observed.

## Observed results

`make test-query-cache`, two consecutive passes
([output](results/20261209T230246Z-T14-query-cache.txt)). Staleness: rows inserted into a scratch table at random
0.5-3 s intervals while `grafana` counted them for 200 s, once directly and once as a rollup-shaped
query on a Distributed table (both gave the same figures):

| | Pass 1 | Pass 2 |
|---|---|---|
| Queries per query shape | 396 | 396 |
| Cache hits | 392 | 392 |
| Answers that missed a completed insert | 386 | 390 |
| Largest age of a missed row (TTL 60 s) | 59.64 s | 59.59 s |
| Answers outside the bounds | 0 | 0 |

Also observed in both passes:

- a Traffic overview panel run twice through Grafana: a miss, then a cache hit;
- the plugin sent `max_execution_time` 64 (dashboard datasource) and 594 (forensics datasource), and
  the forensics query ran as `grafana_forensics` without the cache;
- both users got the settings in the tables below, and every attempted raise or zeroing was refused;
- forensics: an over-limit query got `MEMORY_LIMIT_EXCEEDED`; a time limit lowered per query to 2 s
  got `TIMEOUT_EXCEEDED`; a large `GROUP BY` (spill threshold lowered per query to 100 MB) spilled to
  disk; with four searches running the fifth got `TOO_MANY_SIMULTANEOUS_QUERIES` while a dashboard
  query still ran.

`make test-security`, `make test-dashboards` (raw-flow search through `clickhouse-forensics`) and the two
pipeline-health queries with the cache off also passed
([record](results/20261209T230246Z-T14-other-checks.txt)).

Not observed: priority making forensics yield; the per-user memory total stopping a query; a
`queryTimeout` above the limit being refused through Grafana; two Grafana users sharing an entry; more
than one shard.

## Design

Two ClickHouse users, two profiles, two Grafana datasources:

| Lane | User / profile | Datasource uid | Used by |
|---|---|---|---|
| Dashboards | `grafana` / `grafana` | `clickhouse` (default) | every dashboard except raw-flow search |
| Forensics | `grafana_forensics` / `forensics` | `clickhouse-forensics` | `sanzu-raw-flows`, Explore when picked |

Both users have `SELECT` on `sanzu.*` and nothing else. A lane is a choice of datasource, not an access
boundary: a Grafana user who may query datasources can pick either.

## Limits (Docker values) and why

The Helm chart has the same two lanes with its own sizes (`clickhouse.grafanaLimits`, whose
`maxExecutionTime` must be at least 65, see "Query timeout" below;
`clickhouse.forensicsLimits`, `clickhouse.queryCache`, Secret key `forensics-password`; forensics memory 2 GB per query and
`maxMemoryUsageForUser` 4 GB for all of them, which may not be below the per-query value; datasource
`queryTimeout` = `forensicsLimits.maxExecutionTime` - 10; [chart README](../../deploy/helm/README.md#query-lanes)):
installed on kind, single node ([results](results/20261210T012013Z-T13-helm-kind.txt)); `existingSecret`, Helm 3 and several nodes
were not tested.

Dashboard profile `grafana`:

| Setting | Value | Why | Constraint |
|---|---|---|---|
| `readonly` | 2 | no writes; query settings may change | (readonly=2) |
| `max_execution_time` | 120 s | unchanged | 1..120 |
| `max_memory_usage` | 1 000 000 000 B | unchanged; containers have 2 GB | 1..same |
| `priority` | 1 | highest; forensics queries yield to it | none |
| `use_query_cache` | 1 | repeat SELECTs answered from memory | none |
| `query_cache_ttl` | 60 s | not above the 1m refresh of the ClickHouse dashboards | max 60 |
| `query_cache_nondeterministic_function_handling` | `save` | panels and the table-choosing variables use `now()`; the default `throw` would fail them | none |
| `query_cache_system_table_handling` | `ignore` | a system-table query runs uncached; default `throw` | none |
| `query_cache_share_between_users` | 0 | nobody else's cached result is served | cannot change |

Forensics profile `forensics`:

| Setting | Value | Why | Constraint |
|---|---|---|---|
| `readonly` | 2 | as above | (readonly=2) |
| `max_execution_time` | 600 s | a search over 15 days of raw may take minutes | 1..600 |
| `max_memory_usage` | 800 000 000 B | per query, of a 2 GB container | 1..same |
| `max_memory_usage_for_user` | 1 200 000 000 B | all searches of the lane together: an out-of-memory kill of ClickHouse would stop ingest too | 1..same |
| `max_bytes_before_external_group_by`, `max_bytes_before_external_sort` | 400 000 000 B | half the memory limit: spill to disk instead of failing | none |
| `max_threads` | 4 | one search never takes every core | 1..4 |
| `priority` | 10 | below dashboards | min 10 |
| `max_concurrent_queries_for_user` | 4 | bounds the lane; the fifth query fails with `TOO_MANY_SIMULTANEOUS_QUERIES` | 1..4 |
| `use_query_cache` | 0 | a search shows current data; raw results would evict dashboard entries | `query_cache_ttl` max 60, share cannot change |

Server `<query_cache>` (`config.d/sanzu.xml`, per replica): 128 MiB, 1024 entries, 8 MiB and 1 M rows per
entry. The server defaults are 1 GiB, 1024, 1 MiB and 30 M rows; 128 MiB is about 6 % of a 2 GB
container. A result over a per-entry limit is not cached. The sizes are judgement, not measured.

### Two things that differ from the first design

- **`priority` 0 is not "first".** In 26.8 a lower value is a higher priority, 1 is the highest, and 0
  (the default) means priorities are not used: such a query neither waits nor makes others wait
  (`QueryPriorities.h`). Forensics at 10 would not have yielded to dashboards at 0, so dashboards are 1.
  The effect: while a priority-1 query runs, a priority-10 query pauses between blocks for up to
  `low_priority_query_wait_time_ms` (1 s, a BETA setting) each time. It slows forensics; it does not
  reserve CPU or memory, and under continuous dashboard load a long search may reach its 600 s.
- **A max alone does not hold a limit.** `0` means "no limit" for `max_execution_time`,
  `max_memory_usage`, `max_threads` (auto) and `max_concurrent_queries_for_user`, and 0 passes a
  max-only constraint (`SettingsConstraints.cpp` compares only against min and max). Each has `min 1`,
  including the two existing `grafana` limits, which had max only.

### Not covered

- The per-user total bounds the forensics lane only. Dashboards (1 GB per query, no total), inserts and
  merges are bounded by the server's own memory limit. When the lane is over its total, ClickHouse
  stops a query of that user (`MEMORY_LIMIT_EXCEEDED`); the total itself is not exercised by a test.
- The concurrency limit counts per ClickHouse user, so it is shared by all Grafana users.
- On more than one shard, remote parts of a query run as the cluster's inter-server user with the
  initiator's changed settings. Not tested (Docker and the tests have one shard).

## Query timeout: the plugin sets `max_execution_time` itself

The plugin gives each query a context deadline of its datasource's `queryTimeout` (default 60 s,
sqlds), and clickhouse-go then sends `max_execution_time = int(seconds left + 5)` with the query
(`context.go`). So:

- dashboard queries from Grafana run with 64 s (observed), not the profile's 120 s (unchanged by this work);
- forensics needs `queryTimeout: 590` (observed: 594 s sent). Left at the default it would stop at 64 s;
  at 596 or more the value would exceed the constraint and **every** query would be refused.
  `tests/query_lanes_static.py` checks `queryTimeout + 5 <= 600`.

## What the cache can and cannot serve (from source)

- An entry expires `query_cache_ttl` after it was created, whoever reads it, and reads do not extend it
  (`QueryResultCache::IsStale`). It is created when execution starts, so a slow query does not add its
  own run time to the bound. Hence: an answer may miss rows inserted up to 60 s before the query. This
  is the property `tests/query_cache.py` checks.
- The key is the query's syntax tree, the current database, the user and roles, and the changed settings
  other than the cache's own and `log_comment` / `output_format_*`. Comments and the plugin's client
  info (dashboard, panel, user) are not part of it, so two Grafana users share entries (both are
  ClickHouse user `grafana`).
- The cache is per replica. Only `SELECT`s from the initiating query are cached.

## Cache hits and time rounding

The plugin expands time macros to literals with second precision (`pkg/macros/macros.go`):

    $__timeFilter(t)  ->  t >= toDateTime(<from, unix s>) AND t <= toDateTime(<to, unix s>)
    $__fromTime       ->  toDateTime(<from, unix s>)
    $__interval_s     ->  <whole seconds>

With the dashboards' `now-1h` .. `now`, SQL repeats only when two loads fall in the same second. Two
viewers refreshing together can hit; one viewer's 1m refresh never does.

`now-1h/m` .. `now/m` would make all loads within a minute send identical SQL: Grafana rounds `from`
down and `to` **up** (`convertRawToRange`: `roundUp: true` for `to`), giving `M-60:00` .. `M:59`.
(Panels using `$__interval_s` can still differ between screen widths.) It was **not applied**:

- the span becomes 3659 s, over the 3600 s limit of the `table` variable, so the default view would move
  from raw `flows` to `flows_1m`;
- rates divide by `to - from`, which would include up to 59 s that have not happened yet: understated by
  up to 1.6 %.

The default ranges are unchanged. Hits therefore come only from identical queries (same second, or an
absolute or already rounded range). No hit rate is claimed.

### Operator option: rounded ranges for wall screens and NOC displays

Where many viewers watch the same dashboard, set the range to `now-1h/m` .. `now-1m/m` (in the time
picker, or `?from=now-1h/m&to=now-1m/m` in the display's URL). From source, not yet observed:

- every load within a minute sends the same SQL (given the same panel widths), so one viewer's query
  can answer the others;
- the span is 3599 s: the view stays on raw `flows`, only complete minutes are shown, and no rate
  divides by future seconds;
- trade-off: the newest 0-60 s are not shown, on top of the cache's up to 60 s and the ingest delay.

Not the default, because it hides the newest data from every single viewer to save queries only where
there are several. The cache's correctness is shown by the staleness test, not by a dashboard hit rate.

## Refresh shorter than the TTL: pipeline-health

A cached answer must not outlive the dashboard's refresh. `sanzu-pipeline-health` refreshes every 30 s,
so the two ClickHouse queries of its collapsed Provenance row end with `SETTINGS use_query_cache = 0`
(allowed under `readonly = 2`). `tests/query_lanes_static.py` requires this of every `clickhouse` query in
a dashboard whose refresh is shorter than 60 s.

## Tests

- `python3 tests/query_lanes_static.py` (no stack): profiles, constraints, users, grants, server cache
  section, datasources, `queryTimeout`, Docker env, datasource per dashboard.
- `tests/security_docker.sh live`: grants and limits of `grafana_forensics`.
- `python3 tests/query_cache.py` (stack, about 5 min): settings and constraint refusals per
  user; the staleness bound over 200 s on a scratch table, directly and through a Distributed
  rollup-shaped query; a panel twice through Grafana (second is a hit; records the settings the plugin
  sends); memory, time, concurrency limits and spill to disk for forensics.

## Proposed docs text

**CHANGELOG (Unreleased)**

> - Query lanes: a second ClickHouse user `grafana_forensics` (profile `forensics`) and Grafana
>   datasource **ClickHouse (forensics)** for raw-flow search, with its own time, memory, thread and
>   concurrency limits; `sanzu-raw-flows` uses it.
> - Dashboard queries use the ClickHouse query cache with a 60 s TTL: a dashboard answer can be up to
>   60 s old. The `grafana` profile's limits can no longer be lifted by setting them to 0.

**docs/operations-runbook.md, "Query lanes"**

> Dashboards query as `grafana`; ad-hoc and raw-flow searches as `grafana_forensics` (datasource
> **ClickHouse (forensics)**). Pick that datasource in Explore for anything heavy.
>
> A dashboard answer may be up to 60 s old (query cache). To check against current data, run the query
> with the forensics datasource, or add `SETTINGS use_query_cache = 0`.
>
> `TOO_MANY_SIMULTANEOUS_QUERIES` for `grafana_forensics`: four searches are already running (the limit
> covers all Grafana users). Wait, or find them in `system.processes` and `KILL QUERY`.
>
> Raising the forensics time limit: change `max_execution_time` and its constraint in the profile and
> the datasource's `queryTimeout` (keep it at least 5 s lower).

**docs/rollups.md** (where dashboard freshness is described)

> Dashboard queries are cached in ClickHouse for 60 s, so a panel may lag newly inserted rows by up to
> 60 s on top of ingest delay. Details: docs/benchmarks/query-lanes.md.

**grafana/dashboards/README.md** ("Dashboard JSON")

> `sanzu-raw-flows` uses `{"type": "grafana-clickhouse-datasource", "uid": "clickhouse-forensics"}`
> everywhere; the other dashboards use uid `clickhouse`.

**Makefile** (lead): add `python3 tests/query_lanes_static.py` to `test`, and

    test-query-cache: up ## Start the stack, then check the query lanes and that the dashboard query cache never serves data older than its TTL (~5 min; docs/benchmarks/query-lanes.md)
    	python3 tests/query_cache.py
