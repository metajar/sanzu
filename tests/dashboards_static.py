#!/usr/bin/env python3
"""Offline check of grafana/dashboards/*.json against grafana/dashboards/README.md.

Skips pipeline-health.json and operations.json (Prometheus dashboards, other conventions).
Quiet on success; prints one line per problem and exits 1 otherwise.
Usage: python3 tests/dashboards_static.py [dashboard.json ...]
"""
import glob
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASH_DIR = os.path.join(ROOT, "grafana", "dashboards")
SKIP = {"pipeline-health.json", "operations.json"}  # Prometheus dashboards, checked separately

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
# Raw-flow search runs in the forensics query lane (docs/benchmarks/query-lanes.md).
RAW_DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse-forensics"}
# Grafana's standard built-in annotation ("Annotations & Alerts") uses its own datasource.
BUILTIN_ANNOTATION_DS = {"type": "grafana", "uid": "-- Grafana --"}
UIDS = {
    "traffic-overview.json": "sanzu-overview",
    "top-talkers.json": "sanzu-top-talkers",
    "exporters-interfaces.json": "sanzu-exporters",
    "raw-flows.json": "sanzu-raw-flows",
}
RAW_UID = "sanzu-raw-flows"
ALL_VALUE = "'__all__'"  # quotes included: see grafana/dashboards/README.md

TABLE_SQL = """SELECT multiIf(
  toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime) <= 3600    AND toUnixTimestamp(now()) - toUnixTimestamp($__fromTime) <= 15*86400, 'flows',
  toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime) <= 86400   AND toUnixTimestamp(now()) - toUnixTimestamp($__fromTime) <= 7*86400,  'flows_1m',
  toUnixTimestamp($__toTime) - toUnixTimestamp($__fromTime) <= 31*86400 AND toUnixTimestamp(now()) - toUnixTimestamp($__fromTime) <= 90*86400, 'flows_5m',
  'flows_1h')"""
RAW_TABLE_SQL = "SELECT 'flows'"
HIDDEN_VARS = {
    # Table resolution floored at the exporters' active timeout (export_interval), so a
    # 60 s flush of a long flow is never drawn into a 2 s bucket as a spike.
    "res": "SELECT multiIf('${table}' = 'flows_1m', greatest(60, ${export_interval}), "
           "'${table}' = 'flows_5m', greatest(300, ${export_interval}), "
           "'${table}' = 'flows_1h', greatest(3600, ${export_interval}), ${export_interval})",
    "flow_count_expr": "SELECT if('${table}' = 'flows', 'count()', 'sum(flow_count)')",
}
# Custom variables every dashboard has, and the custom `boundary` variable of the dashboards
# that sum traffic across exporters (see "Counting each packet once" in the README).
EXPORT_INTERVAL_VALUES = ["60", "30", "120", "300"]
EXPORT_INTERVAL_DEFAULT = "60"
BOUNDARY_UIDS = {"sanzu-overview", "sanzu-top-talkers"}
BOUNDARY_VALUES = ["in", "out", "edge", "all"]
BOUNDARY_DEFAULT = "in"
BOUNDARY_EXPR = ("multiIf('${boundary}' = 'in', in_if_boundary = 'external', "
                 "'${boundary}' = 'out', out_if_boundary = 'external', "
                 "'${boundary}' = 'edge', in_if_boundary = 'external' OR out_if_boundary = 'external', 1)")
# Panels of those dashboards that deliberately count every record (by title).
BOUNDARY_EXEMPT = {"Exporters", "Traffic with unknown sampling rate", "Traffic not counted: unknown boundary"}
SCALE = {
    "bytes": "bytes * if(sampling_rate = 0, 1, sampling_rate)",
    "packets": "packets * if(sampling_rate = 0, 1, sampling_rate)",
}
# The unknown-sampling share compares like with like: reported (unscaled) bytes on both
# sides. Scaling only the known-rate side would shrink the share by about the sampling rate
# (a 1:1000 exporter with half its records at rate 0 would read 0.1%). This exact expression
# is the only place bare `bytes` is allowed, and the panels that show the share must use it.
UNKNOWN_SAMPLING_SHARE = "sumIf(bytes, sampling_rate = 0) / greatest(sum(bytes), 1)"
UNKNOWN_SAMPLING_PANELS = {("sanzu-overview", "Traffic with unknown sampling rate"),
                           ("sanzu-exporters", "Exporters")}
BUCKET = "toStartOfInterval(time_received, INTERVAL greatest($__interval_s, ${res}) SECOND)"
# Distinct-address sketch panels (T10, docs/benchmarks/distinct-sketch.md): they read the sketch
# tables through hidden variables of the overview, bucket on the sketch resolution, and must carry
# the measured error string of the doc in title, description and legend.
SKETCH_UID = "sanzu-overview"
# Retention of flows_distinct_5m_local (migration 0214). The routing is by age: the 5m table only when
# the range STARTS within it, so a short window further back reads 1h and not an emptied 5m table.
SKETCH_5M_DAYS = 30
# Not $__timeFilter: a bucket is stamped with its start, so a window shorter than a bucket would match
# none and show 0. Take every bucket that overlaps the range.
SKETCH_FILTER = ("time_received >= toStartOfInterval($__fromTime, INTERVAL ${sketch_res} SECOND) "
                 "AND time_received <= $__toTime")
SKETCH_TABLE_SQL = ("SELECT if(toUnixTimestamp(now()) - toUnixTimestamp($__fromTime) <= %d*86400, "
                    "'flows_distinct_5m', 'flows_distinct_1h')" % SKETCH_5M_DAYS)
SKETCH_RES_SQL = "SELECT if('${sketch_table}' = 'flows_distinct_5m', 300, 3600)"
SKETCH_BUCKET = "toStartOfInterval(time_received, INTERVAL greatest($__interval_s, ${sketch_res}) SECOND)"
SKETCH_DOC = os.path.join(ROOT, "docs", "benchmarks", "distinct-sketch.md")
SKETCH_ERR_RE = r"Error string: `(estimated; RMSE [\d.]+ %, max [\d.]+ % \(\d+ seeds \+ zipf data\))`"
SKETCH_PRECISION_RE = r"Precision: P = (\d+)"
# Raw address lookup (T11, docs/benchmarks/addr-lookup.md): the exact-address filter must be a plain
# `<col> = <constant>` conjunct after Grafana substitutes the textbox, so the bloom_filter skip index of
# migration 0212 can prune granules; the isIPAddressInRange clause (CIDR, text matching) stays as well.
ADDR_INDEX_MIGRATION = os.path.join(ROOT, "clickhouse", "migrations", "0212_addr_index.sql")
ADDR_FILTERS = [
    ("src", "src_addr", "src_addr_bf"),
    ("dst", "dst_addr", "dst_addr_bf"),
]
# Columns that exist only in sanzu.flows (not in the rollups): banned in dashboards 1-3.
RAW_ONLY = ["src_addr", "dst_addr", "src_port", "dst_port",
            "time_flow_start", "time_flow_end", "enrich_missing"]


def norm(sql):
    return " ".join(sql.split())


def strip_literals(sql):
    """Drop '...' string literals and `...` / "..." quoted identifiers (labels, regexes,
    aliases like `packets/s`) so words inside them are not checked."""
    sql = re.sub(r"'(?:[^'\\]|\\.)*'", "''", sql)
    return re.sub(r"`[^`]*`|\"[^\"]*\"", "x", sql)


def walk_panels(panels):
    for p in panels or []:
        yield p
        yield from walk_panels(p.get("panels"))


def walk_datasources(node, path="$"):
    """Yield (path, value) for every 'datasource' key anywhere in the JSON."""
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "datasource":
                yield f"{path}.{k}", v
            yield from walk_datasources(v, f"{path}.{k}")
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from walk_datasources(v, f"{path}[{i}]")


def sketch_doc():
    """(error string, precision) from the benchmark doc, or (None, None)."""
    try:
        text = open(SKETCH_DOC).read()
    except OSError:
        return None, None
    e, p = re.search(SKETCH_ERR_RE, text), re.search(SKETCH_PRECISION_RE, text)
    return (e.group(1) if e else None), (int(p.group(1)) if p else None)


def check_addr_filter(t, where, errs):
    """The raw-flows table panel: sargable exact-address conjunct per address filter, and its index exists."""
    sql = norm(t["rawSql"])
    try:
        mig = open(ADDR_INDEX_MIGRATION).read()
    except OSError:
        mig = ""
    for var, col, index in ADDR_FILTERS:
        want = (f"(trimBoth(${{{var}:sqlstring}}) = '' OR position(trimBoth(${{{var}:sqlstring}}), '/') > 0 "
                f"OR {col} = toIPv6OrDefault(trimBoth(${{{var}:sqlstring}})))")
        if want not in sql:
            errs.append(f"{where}: missing the index-friendly exact-address conjunct: AND {want}")
        if not re.search(rf"ADD INDEX IF NOT EXISTS {index} {col} TYPE bloom_filter\(", mig):
            errs.append(f"{where}: {os.path.relpath(ADDR_INDEX_MIGRATION, ROOT)} must add index {index} on {col}")


def check_sketch_panel(p, t, where, errs):
    """A panel reading the sketch tables: error string everywhere, doc precision, no sketch outside."""
    sql = t["rawSql"]
    err, prec = sketch_doc()
    if err is None:
        errs.append(f"{where}: {os.path.relpath(SKETCH_DOC, ROOT)} has no 'Error string: `estimated; RMSE x %, max y % (n seeds + zipf data)`' line")
        return
    if err not in (p.get("title") or ""):
        errs.append(f"{where}: panel title must carry the measured error string {err!r}")
    if err not in (p.get("description") or ""):
        errs.append(f"{where}: panel description must carry the measured error string {err!r}")
    if "estimated" not in sql or f"uniqCombined64Merge({prec})" not in sql:
        errs.append(f"{where}: must merge with uniqCombined64Merge({prec}) (the doc's precision) and name the value 'estimated'")
    if p.get("type") == "timeseries":
        name = (p.get("fieldConfig") or {}).get("defaults", {}).get("displayName", "")
        if err not in name:
            errs.append(f"{where}: legend (displayName) must carry the measured error string {err!r}")
    if SKETCH_FILTER not in sql:
        errs.append(f"{where}: sketch time filter must be {SKETCH_FILTER}")
    if sql.count(SKETCH_BUCKET) + sql.count(SKETCH_FILTER) != sql.count("toStartOfInterval("):
        errs.append(f"{where}: time bucket must be {SKETCH_BUCKET}")


def check_sketch_ttl(errs):
    """The last TTL the migrations give flows_distinct_5m_local is SKETCH_5M_DAYS, reaches old parts, and
    only recalculates them: otherwise ClickHouse 26.8 leaves every later mutation of the table unfinished."""
    last = None
    recalculate = False
    for path in sorted(glob.glob(os.path.join(ROOT, "clickhouse", "migrations", "*.sql"))):
        with open(path) as f:
            text = re.sub(r"--[^\n]*", "", f.read())
        for s in (" ".join(x.split()) for x in text.split(";")):
            if not re.match(r"(ALTER TABLE|CREATE TABLE)( IF (NOT )?EXISTS)? sanzu\.flows_distinct_5m_local\b", s):
                continue
            m = re.search(r"\bmaterialize_ttl_recalculate_only = (\d)", s)
            if m:
                recalculate = m.group(1) == "1"
            if re.search(r"\bTTL\b", s):
                last = (os.path.basename(path), s, recalculate)
    want = f"MODIFY TTL time_received + INTERVAL {SKETCH_5M_DAYS} DAY SETTINGS materialize_ttl_after_modify = 1"
    if not last or not last[1].endswith(want) or "ON CLUSTER '{cluster}'" not in last[1]:
        errs.append(f"clickhouse/migrations: the last TTL of flows_distinct_5m_local must be an ON CLUSTER "
                    f"'{want}', got {last}")
    elif not last[2]:
        errs.append(f"clickhouse/migrations: {last[0]} must set materialize_ttl_recalculate_only = 1 on "
                    f"flows_distinct_5m_local before its MODIFY TTL")


def check_sql(sql, where, raw, filter_vars, errs, sketch=False):
    """Panel SQL rules; also applied to filter-variable option queries."""
    table_ref = "sanzu.flows" if raw else "sanzu.${sketch_table}" if sketch else "sanzu.${table}"
    refs = re.findall(r"\bsanzu\.(\$\{\w+\}|\$\w+|\w+)", sql)
    if not refs:
        errs.append(f"{where}: does not read {table_ref}")
    for r in refs:
        if f"sanzu.{r}" != table_ref:
            errs.append(f"{where}: reads sanzu.{r}, only {table_ref} allowed")
    if not sketch and "$__timeFilter(time_received)" not in sql:
        errs.append(f"{where}: missing $__timeFilter(time_received)")
    if re.search(r"\$table\b", sql):
        errs.append(f"{where}: use ${{table}}, not $table")
    code = strip_literals(sql).replace(UNKNOWN_SAMPLING_SHARE, "unknown_sampling_share()")
    for col, expr in SCALE.items():
        if raw:
            # Raw search lists single flows and may show the reported value next to the
            # scaled one; any aggregate over a measure must still be scaled.
            for m in re.finditer(rf"\b(?:sum|avg|min|max|sumIf|avgIf)\(\s*{col}\b", code):
                if not code.startswith(expr, m.end() - len(col)):
                    errs.append(f"{where}: aggregate over '{col}' without the exact scaling '{expr}'")
            continue
        n_tokens = len(re.findall(rf"(?<![\w.$]){col}(?!\w)", code))
        n_scaled = code.count(expr)
        if n_tokens != n_scaled:
            errs.append(f"{where}: '{col}' used without the exact scaling '{expr}'")
    for m in re.finditer(r"toStartOfInterval\(", sql):
        if sketch and sql.startswith(SKETCH_FILTER, m.start() - len("time_received >= ")):
            continue
        if not sql.startswith(SKETCH_BUCKET if sketch else BUCKET, m.start()):
            errs.append(f"{where}: time bucket must be {SKETCH_BUCKET if sketch else BUCKET}")
    if not raw:
        for col in RAW_ONLY:
            if re.search(rf"\b{col}\b", code):
                errs.append(f"{where}: column {col} is not in the rollups")
    for v in re.findall(r"\$\{(\w+):singlequote\}", sql):
        if v not in filter_vars:
            errs.append(f"{where}: ${{{v}:singlequote}} is not a filter variable")
        elif f"'__all__' IN (${{{v}:singlequote}})" not in sql:
            errs.append(f"{where}: filter {v} must be ('__all__' IN (${{{v}:singlequote}}) OR <expr> IN (...))")


def check_custom(rel, variables, name, values, default, errs):
    v = variables.get(name)
    if v is None:
        errs.append(f"{rel}: missing variable {name}")
        return
    if v.get("type") != "custom" or v.get("multi") or v.get("includeAll"):
        errs.append(f"{rel}: variable {name} must be type custom, single value, no All")
    got = [o.get("value") for o in v.get("options") or []]
    if got != values:
        errs.append(f"{rel}: variable {name} option values {got}, expected {values}")
    q_vals = [part.rsplit(" : ", 1)[-1].strip() for part in (v.get("query") or "").split(",")]
    if q_vals != values:
        errs.append(f"{rel}: variable {name} query gives values {q_vals}, expected {values}")
    if (v.get("current") or {}).get("value") != default:
        errs.append(f"{rel}: variable {name} must default to {default!r}")


def check_dashboard(path, errs, seen_uids):
    name = os.path.basename(path)
    rel = os.path.relpath(path, ROOT)
    try:
        with open(path) as f:
            d = json.load(f)
    except (OSError, ValueError) as e:
        errs.append(f"{rel}: not valid JSON: {e}")
        return
    if "__inputs" in d:
        errs.append(f"{rel}: must not use __inputs")
    if d.get("id", "missing") is not None:
        errs.append(f"{rel}: \"id\" must be null")
    uid = d.get("uid")
    if name in UIDS and uid != UIDS[name]:
        errs.append(f"{rel}: uid {uid!r}, expected {UIDS[name]!r}")
    if not isinstance(uid, str) or not uid.startswith("sanzu-"):
        errs.append(f"{rel}: uid must start with 'sanzu-'")
    if uid in seen_uids:
        errs.append(f"{rel}: uid {uid!r} also used by {seen_uids[uid]}")
    seen_uids[uid] = rel
    if "sanzu" not in (d.get("tags") or []):
        errs.append(f"{rel}: tags must include 'sanzu'")
    raw = uid == RAW_UID
    want_from = "now-15m" if raw else "now-1h"
    if (d.get("time") or {}).get("from") != want_from:
        errs.append(f"{rel}: default time range must start {want_from}")

    for a in (d.get("annotations") or {}).get("list") or []:
        if a.get("builtIn") == 1 and a.get("datasource") not in (BUILTIN_ANNOTATION_DS, DS):
            errs.append(f"{rel}: built-in annotation datasource must be {json.dumps(BUILTIN_ANNOTATION_DS)}")
    custom_annotations = [a for a in (d.get("annotations") or {}).get("list") or [] if a.get("builtIn") != 1]
    rest = {k: v for k, v in d.items() if k != "annotations"}
    want_ds = RAW_DS if raw else DS
    for p, v in [*walk_datasources(rest), *walk_datasources(custom_annotations, "$.annotations.list(custom)")]:
        if v != want_ds:
            errs.append(f"{rel}: {p} must be {json.dumps(want_ds)}, got {json.dumps(v)}")

    variables = {}
    for v in (d.get("templating") or {}).get("list") or []:
        variables[v.get("name")] = v
    hidden = dict(HIDDEN_VARS, table=RAW_TABLE_SQL if raw else TABLE_SQL)
    if uid == SKETCH_UID:
        hidden.update(sketch_table=SKETCH_TABLE_SQL, sketch_res=SKETCH_RES_SQL)
    for vname, sql in hidden.items():
        v = variables.get(vname)
        if v is None:
            errs.append(f"{rel}: missing variable {vname}")
            continue
        if v.get("type") != "query" or v.get("hide") != 2 or v.get("refresh") != 2:
            errs.append(f"{rel}: variable {vname} must be type query, hide 2, refresh 2")
        q = v.get("query")
        q = q.get("rawSql") if isinstance(q, dict) else q
        if norm(q or "") != norm(sql):
            errs.append(f"{rel}: variable {vname} SQL differs from the convention")

    check_custom(rel, variables, "export_interval", EXPORT_INTERVAL_VALUES, EXPORT_INTERVAL_DEFAULT, errs)
    has_boundary = uid in BOUNDARY_UIDS
    if has_boundary:
        check_custom(rel, variables, "boundary", BOUNDARY_VALUES, BOUNDARY_DEFAULT, errs)
    elif "boundary" in variables:
        errs.append(f"{rel}: variable boundary only belongs in {sorted(BOUNDARY_UIDS)}")

    filter_vars = {n for n, v in variables.items() if n not in hidden and v.get("type") == "query"}
    for vname in sorted(filter_vars):
        v = variables[vname]
        # Grafana inserts a custom allValue verbatim (no :singlequote formatting), so the
        # quotes must be part of the value for ('__all__' IN (${var:singlequote})) to parse.
        if not v.get("multi") or not v.get("includeAll") or v.get("allValue") != ALL_VALUE:
            errs.append(f"{rel}: filter variable {vname} must be multi, includeAll, allValue {json.dumps(ALL_VALUE)}")
        cur = v.get("current") or {}
        if cur and cur.get("value") not in ("$__all", ["$__all"]):
            errs.append(f"{rel}: filter variable {vname} must default to All ($__all)")
        q = v.get("query")
        q = q.get("rawSql") if isinstance(q, dict) else q
        # A filter's options may cascade on other filters (same All pattern).
        check_sql(q or "", f"{rel}: variable {vname}", raw, filter_vars - {vname}, errs)
    if not raw and "exporter" not in filter_vars:
        errs.append(f"{rel}: missing filter variable exporter")

    n_targets = 0
    unknown_seen = set()
    for p in walk_panels(d.get("panels")):
        for t in p.get("targets") or []:
            n_targets += 1
            where = f"{rel}: panel {p.get('title')!r} target {t.get('refId')}"
            if t.get("editorType") != "sql" or not t.get("rawSql"):
                errs.append(f"{where}: must be editorType sql with rawSql")
                continue
            is_sketch = bool(re.search(r"\bsanzu\.\$\{sketch_table\}", t["rawSql"]))
            if is_sketch and uid != SKETCH_UID:
                errs.append(f"{where}: sketch tables are only read by {SKETCH_UID}")
            check_sql(t["rawSql"], where, raw, filter_vars, errs, sketch=is_sketch)
            if is_sketch:
                check_sketch_panel(p, t, where, errs)
            if raw and "isIPAddressInRange" in t["rawSql"]:
                check_addr_filter(t, where, errs)
            if (d.get("uid"), p.get("title")) in UNKNOWN_SAMPLING_PANELS:
                unknown_seen.add((d.get("uid"), p.get("title")))
                if UNKNOWN_SAMPLING_SHARE not in t["rawSql"]:
                    errs.append(f"{where}: unknown sampling share must be exactly {UNKNOWN_SAMPLING_SHARE}")
            if has_boundary and p.get("title") not in BOUNDARY_EXEMPT:
                # Every read of the table (subqueries too) carries the filter.
                n_reads = t["rawSql"].count("sanzu.${table}")
                if t["rawSql"].count(BOUNDARY_EXPR) < max(n_reads, 1):
                    errs.append(f"{where}: every FROM sanzu.${{table}} must be filtered with AND {BOUNDARY_EXPR}")
    if n_targets == 0:
        errs.append(f"{rel}: no panel queries")
    for uid, title in UNKNOWN_SAMPLING_PANELS - unknown_seen:
        if uid == d.get("uid"):
            errs.append(f"{rel}: no panel {title!r} with the unknown sampling share")


def main(argv):
    paths = argv[1:] or sorted(glob.glob(os.path.join(DASH_DIR, "*.json")))
    paths = [p for p in paths if os.path.basename(p) not in SKIP]
    if not paths:
        print("dashboards_static: no dashboards found in grafana/dashboards")
        return 1
    errs, seen = [], {}
    check_sketch_ttl(errs)
    for p in paths:
        check_dashboard(p, errs, seen)
    for e in errs:
        print(e)
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
