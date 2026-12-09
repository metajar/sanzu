#!/usr/bin/env python3
"""Live check of the Sanzu Grafana dashboards (run after `make up`; `make test-dashboards` does both).

For every grafana/dashboards/*.json except pipeline-health.json (and requiring the four
uids sanzu-overview, sanzu-top-talkers, sanzu-exporters, sanzu-raw-flows):
  1. the dashboard is provisioned in folder "Sanzu" (GET /api/search);
  2. its `table` variable SQL, run through POST /api/ds/query, resolves to the table the
     rule in grafana/dashboards/README.md gives, for every test range (raw search: always flows);
  3. for every test range, every panel query and every filter-variable query runs without
     error and reads only sanzu.<selected table>. Variables are substituted as Grafana does:
     hidden ones from their own SQL, custom/text box ones with their default, and filter
     variables (run in dashboard order) with their allValue inserted verbatim, as Grafana does
     for a custom all value (all option values, formatted, when there is no allValue). For the
     15 min range every panel also runs with each filter set to its first option value;
  4. the main time-series panel (first by position) of each rollup-capable dashboard returns rows
     for the last 15 min (raw flows) and, with `table` pinned to each rollup, for the last 2 h.
     All variables keep their defaults, `boundary` (Count) included: the demo exporters
     (service flowgen, deploy/docker/demo.yaml) send on inventory interfaces with an external boundary, so a
     newcomer's default view after `make up` has traffic (the NetFlow generator has ifIndex 0
     and shows only under Count = Every record);
  5. `res` resolves, with export_interval at its default 60, to 60 for flows and flows_1m,
     300 for flows_5m and 3600 for flows_1h (time buckets never narrower than a flow export).

Waits up to WAIT seconds (default 90) for demo rows entering on an external interface in flows
and every rollup first.
Quiet on success; prints the problems and exits 1 otherwise. Ports come from .env.
Env: ENV_FILE (./.env), WAIT (90).
"""
import base64
import glob
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASH_DIR = os.path.join(ROOT, "grafana", "dashboards")
SKIP = {"pipeline-health.json", "operations.json"}  # Prometheus dashboards, checked separately
REQUIRED_UIDS = {"sanzu-overview", "sanzu-top-talkers", "sanzu-exporters", "sanzu-raw-flows"}
RAW_UID = "sanzu-raw-flows"
FOLDER = "Sanzu"
DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
HIDDEN = ("table", "res", "flow_count_expr")
# Hidden variables of the overview for the distinct-address sketch panels (tests/dashboards_static.py).
SKETCH_HIDDEN = ("sketch_table", "sketch_res")
SKETCH_TABLES = ("flows_distinct_5m", "flows_distinct_1h")
# res per table with export_interval at its default (60 s).
EXPECTED_RES = {"flows": "60", "flows_1m": "60", "flows_5m": "300", "flows_1h": "3600"}
ROLLUPS = ("flows_1m", "flows_5m", "flows_1h")
DAY = 86400


def env(name, default):
    path = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
    val = ""
    try:
        with open(path) as f:
            for line in f:
                if line.startswith(name + "="):
                    val = line.split("=", 1)[1].strip()
    except OSError:
        pass
    return val or default


GRAFANA = f"http://localhost:{env('GRAFANA_PORT', '3000')}"
CLICKHOUSE = f"http://localhost:{env('CLICKHOUSE_HTTP_PORT', '8123')}/"
AUTH = "Basic " + base64.b64encode(b"admin:admin").decode()


def http(url, body=None, auth=True):
    req = urllib.request.Request(url, data=body)
    if auth:
        req.add_header("Authorization", AUTH)
    if body is not None and url.startswith(GRAFANA):
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def ch(sql):
    status, body = http(CLICKHOUSE, sql.encode(), auth=False)
    if status != 200:
        raise RuntimeError(f"ClickHouse: {body.strip()}")
    return body.strip()


def test_ranges(now):
    """(name, from_s, to_s, expected table) per the README rule. Whole seconds, so the
    plugin's toDateTime() of from/to gives exact spans."""
    h = 3600
    return [
        ("last 15m", now - 900, now, "flows"),
        ("last 1h", now - h, now, "flows"),
        ("1h ending 10d ago", now - 10 * DAY - h, now - 10 * DAY, "flows"),
        ("last 1h+1s", now - h - 1, now, "flows_1m"),
        ("last 6h", now - 6 * h, now, "flows_1m"),
        ("last 24h", now - DAY, now, "flows_1m"),
        ("1h ending 20d ago", now - 20 * DAY - h, now - 20 * DAY, "flows_5m"),
        ("last 7d", now - 7 * DAY, now, "flows_5m"),
        ("last 31d", now - 31 * DAY, now, "flows_5m"),
        ("last 60d", now - 60 * DAY, now, "flows_1h"),
        ("1h ending 100d ago", now - 100 * DAY - h, now - 100 * DAY, "flows_1h"),
    ]


def interval_ms(frm, to):
    # Roughly what Grafana sends: range / ~1000 points, at least 1 s.
    return max(1000, (to - frm) * 1000 // 1000)


def ds_query(sql, frm, to, fmt=1, ds=DS):
    """Run SQL through Grafana's /api/ds/query on datasource ds. Returns (error or None, list of frames)."""
    body = {
        "from": str(frm * 1000),
        "to": str(to * 1000),
        "queries": [{
            "refId": "A",
            "datasource": ds,
            "editorType": "sql",
            "rawSql": sql,
            "format": fmt,
            "queryType": "timeseries" if fmt == 0 else "table",
            "intervalMs": interval_ms(frm, to),
            "maxDataPoints": 1000,
        }],
    }
    status, text = http(GRAFANA + "/api/ds/query", json.dumps(body).encode())
    try:
        res = json.loads(text)["results"]["A"]
    except (ValueError, KeyError):
        return f"HTTP {status}: {text[:300]}", []
    if res.get("error"):
        return res["error"][:400], []
    if status != 200:
        return f"HTTP {status}: {text[:300]}", []
    return None, res.get("frames") or []


def frame_rows(frames):
    n = 0
    for f in frames:
        vals = (f.get("data") or {}).get("values") or []
        if vals:
            n += len(vals[0] or [])
    return n


def first_value(frames):
    for f in frames:
        vals = (f.get("data") or {}).get("values") or []
        if vals and vals[0]:
            return vals[0][0]
    return None


def var_sql(v):
    q = v.get("query")
    return q.get("rawSql") if isinstance(q, dict) else (q or "")


def default_value(v):
    cur = (v.get("current") or {}).get("value")
    if isinstance(cur, list):
        cur = cur[0] if cur else None
    if cur not in (None, "", "$__all"):
        return str(cur)
    opts = v.get("options") or []
    if opts:
        return str(opts[0].get("value", ""))
    if v.get("type") == "custom":
        return (v.get("query") or "").split(",")[0].strip()
    return str(v.get("query") or "") if v.get("type") in ("textbox", "constant") else ""


def fmt_values(vals, fmt):
    """Format a list of values the way Grafana's ${var:fmt} does for SQL."""
    if fmt == "singlequote":
        return ",".join("'" + v.replace("'", "\\'") + "'" for v in vals)
    if fmt == "sqlstring":
        return ",".join("'" + v.replace("'", "''") + "'" for v in vals)
    if fmt == "doublequote":
        return ",".join('"' + v.replace('"', '\\"') + '"' for v in vals)
    return ",".join(vals)


def substitute(sql, values, filters):
    """Replace ${name}, ${name:fmt} and $name; leave plugin macros ($__...) for the backend.
    values: name -> single value. filters: name -> str (an includeAll allValue, which Grafana
    inserts verbatim whatever the format) or list of selected values (formatted)."""
    def repl(m):
        name, fmt = m.group(1) or m.group(3), m.group(2)
        if name.startswith("__"):
            return m.group(0)
        if name in filters:
            sel = filters[name]
            return sel if isinstance(sel, str) else fmt_values(sel, fmt)
        if name in values:
            return fmt_values([values[name]], fmt)
        return m.group(0)
    return re.sub(r"\$\{(\w+)(?::(\w+))?\}|\$(\w+)", repl, sql)


def column_values(frames):
    """Values of the option column of a variable query: __value / value, else the first column."""
    for f in frames:
        names = [x.get("name") for x in ((f.get("schema") or {}).get("fields") or [])]
        cols = (f.get("data") or {}).get("values") or []
        idx = next((names.index(n) for n in ("__value", "value") if n in names), 0)
        if cols and idx < len(cols):
            return [str(v) for v in cols[idx] or []]
    return []


def walk_panels(panels):
    for p in panels or []:
        yield p
        yield from walk_panels(p.get("panels"))


def wait_for_data(errs):
    limit = int(os.environ.get("WAIT", "90"))
    deadline = time.time() + limit
    for t in ("flows",) + ROLLUPS:
        while True:
            try:
                n = int(ch(f"SELECT count() FROM sanzu.{t} WHERE flow_type NOT LIKE 'TEST-%'"
                           " AND in_if_boundary = 'external'"))
            except (RuntimeError, ValueError, OSError):
                n = 0
            if n > 0:
                break
            if time.time() > deadline:
                errs.append(f"no demo rows with in_if_boundary = external in sanzu.{t} after {limit}s"
                            " (is the flowgen service running?)")
                return False
            time.sleep(2)
    return True


def wait_provisioned(uids, errs):
    deadline = time.time() + 90
    while True:
        status, text = http(GRAFANA + "/api/search?type=dash-db&limit=5000")
        found = {}
        if status == 200:
            for item in json.loads(text):
                found[item.get("uid")] = item.get("folderTitle")
        missing = [u for u in uids if found.get(u) != FOLDER]
        if not missing:
            return True
        if time.time() > deadline:
            for u in missing:
                errs.append(f"{u}: not provisioned in folder {FOLDER!r} (got folder {found.get(u)!r})")
            return False
        time.sleep(3)


def check_dashboard(d, now, errs):
    uid = d.get("uid")
    raw = uid == RAW_UID
    variables = {v.get("name"): v for v in (d.get("templating") or {}).get("list") or []}
    for name in HIDDEN:
        if name not in variables:
            errs.append(f"{uid}: missing variable {name}")
            return
    filter_names = [n for n, v in variables.items() if v.get("type") == "query" and n not in HIDDEN + SKETCH_HIDDEN]
    others = {n: default_value(v) for n, v in variables.items()
              if n not in HIDDEN + SKETCH_HIDDEN and n not in filter_names}
    targets = []
    for p in walk_panels(d.get("panels")):
        for t in p.get("targets") or []:
            if t.get("rawSql"):
                targets.append((p, t))
    # Every query runs on its own datasource, as in Grafana (raw-flow search: the forensics lane).
    def panel_ds(p, t):
        return t.get("datasource") or p.get("datasource")
    if not targets:
        errs.append(f"{uid}: no panel queries")

    def hidden_values(table, frm, to):
        vals = dict(others, table=table)  # res reads ${export_interval}
        for name in ("res", "flow_count_expr"):
            err, frames = ds_query(substitute(var_sql(variables[name]), vals, {}), frm, to,
                                   ds=variables[name].get("datasource"))
            val = first_value(frames)
            if err or val is None:
                errs.append(f"{uid}: variable {name} for {table}: {err or 'no value'}")
                return None
            vals[name] = str(val)
        for name in SKETCH_HIDDEN:
            if name in variables:
                err, frames = ds_query(substitute(var_sql(variables[name]), vals, {}), frm, to,
                                   ds=variables[name].get("datasource"))
                val = first_value(frames)
                if err or val is None:
                    errs.append(f"{uid}: variable {name}: {err or 'no value'}")
                    return None
                vals[name] = str(val)
        if vals["res"] != EXPECTED_RES.get(table) and others.get("export_interval") == "60":
            errs.append(f"{uid}: res for {table} is {vals['res']}, want {EXPECTED_RES.get(table)}")
        return vals

    def run(where, sql, fmt, table, frm, to, ds):
        """Check one substituted query; returns its frames (None on a problem)."""
        left = re.findall(r"\$\{?(?!__)\w+", sql)
        if left:
            errs.append(f"{where}: unsubstituted variables {left}")
            return None
        refs = set(re.findall(r"\bsanzu\.(\w+)", sql))
        if refs != {table} and not (refs and refs <= set(SKETCH_TABLES)):
            errs.append(f"{where}: reads {sorted(refs)}, expected only sanzu.{table}")
        err, frames = ds_query(sql, frm, to, fmt, ds)
        if err:
            errs.append(f"{where}: {err}")
            return None
        return frames

    def resolve_filters(label, vals, table, frm, to, mode):
        """Run each filter variable's query in dashboard order, like Grafana. mode 'all': each
        includeAll variable takes its allValue verbatim (or all its options when it has none);
        mode 'one': each takes its first option, when it has any."""
        filters = {}
        for n in filter_names:
            v = variables[n]
            frames = run(f"{uid} [{label}] variable {n}", substitute(var_sql(v), vals, filters),
                         1, table, frm, to, v.get("datasource"))
            opts = column_values(frames or [])
            if mode == "one" and opts:
                filters[n] = opts[:1]
            elif v.get("includeAll"):
                filters[n] = v["allValue"] if v.get("allValue") is not None else opts
            else:
                filters[n] = opts[:1]
        return filters

    def run_all(label, table, frm, to, mode="all"):
        vals = hidden_values(table, frm, to)
        if vals is None:
            return
        vals.update(others)
        tag = label if mode == "all" else label + ", one value per filter"
        filters = resolve_filters(tag, vals, table, frm, to, mode)
        for p, t in targets:
            run(f"{uid} [{tag}] panel {p.get('title')!r} {t.get('refId')}",
                substitute(t["rawSql"], vals, filters), t.get("format", 1), table, frm, to, panel_ds(p, t))

    # Table rule and every query, per test range.
    for label, frm, to, want in test_ranges(now):
        if raw:
            want = "flows"
        err, frames = ds_query(var_sql(variables["table"]), frm, to, ds=variables["table"].get("datasource"))
        got = first_value(frames)
        if err or got != want:
            errs.append(f"{uid} [{label}]: table variable gave {got!r} ({err or 'ok'}), want {want!r}")
            continue
        run_all(label, want, frm, to)
        if label == "last 15m" and filter_names:
            run_all(label, want, frm, to, mode="one")

    if raw:
        # A search by a src address seen in the last few minutes returns rows in a table panel.
        if "src" not in others:
            errs.append(f"{uid}: no `src` text box variable")
            return
        try:
            addr = ch("SELECT replaceRegexpOne(toString(src_addr), '^::ffff:', '') FROM sanzu.flows "
                      "WHERE time_received > now() - 600 AND flow_type NOT LIKE 'TEST-%' "
                      "ORDER BY time_received DESC LIMIT 1")
        except (RuntimeError, OSError) as e:
            errs.append(f"{uid}: reading a src address: {e}")
            return
        vals = hidden_values("flows", now - 900, now)
        if vals is None or not addr:
            errs.append(f"{uid}: no src address to search for")
            return
        vals.update(others, src=addr)
        filters = resolve_filters("search", vals, "flows", now - 900, now, "all")
        tables = [(p, t) for p, t in targets if p.get("type") == "table"]
        hits = 0
        for p, t in tables:
            err, frames = ds_query(substitute(t["rawSql"], vals, filters), now - 900, now + 60, t.get("format", 1),
                                   panel_ds(p, t))
            if err:
                errs.append(f"{uid}: search src={addr}: {err}")
            hits += frame_rows(frames)
        if not hits:
            errs.append(f"{uid}: search src={addr} returned no rows (table panels: {len(tables)})")
        return
    # Main time-series panel returns rows from flows (15 m) and from each pinned rollup (2 h:
    # an hourly bucket starts up to an hour before now).
    ts = [p for p, t in targets if p.get("type") == "timeseries"]
    if not ts:
        errs.append(f"{uid}: no time-series panel")
        return
    main = min(ts, key=lambda p: ((p.get("gridPos") or {}).get("y", 0), (p.get("gridPos") or {}).get("x", 0)))
    for table, frm in [("flows", now - 900)] + [(r, now - 7200) for r in ROLLUPS]:
        vals = hidden_values(table, frm, now)
        if vals is None:
            continue
        vals.update(others)
        filters = resolve_filters(f"main panel on {table}", vals, table, frm, now, "all")
        for t in main.get("targets") or []:
            if not t.get("rawSql"):
                continue
            err, frames = ds_query(substitute(t["rawSql"], vals, filters), frm, now, t.get("format", 0),
                                   panel_ds(main, t))
            if err or frame_rows(frames) == 0:
                errs.append(f"{uid}: main panel {main.get('title')!r} {t.get('refId')} on {table}: "
                            f"{err or 'no rows'}")


def main():
    errs = []
    paths = [p for p in sorted(glob.glob(os.path.join(DASH_DIR, "*.json")))
             if os.path.basename(p) not in SKIP]
    uids = []
    for p in paths:
        try:
            with open(p) as f:
                uids.append(json.load(f)["uid"])
        except (OSError, ValueError, KeyError) as e:
            errs.append(f"{os.path.relpath(p, ROOT)}: {e}")
    for u in sorted(REQUIRED_UIDS - set(uids)):
        errs.append(f"{u}: no dashboard JSON with this uid in grafana/dashboards")

    status, _ = http(GRAFANA + "/api/health", auth=False)
    if status != 200:
        errs.append(f"Grafana not answering on {GRAFANA}")
    elif wait_for_data(errs) and wait_provisioned(uids, errs):
        now = int(time.time())
        for uid in uids:
            status, text = http(GRAFANA + f"/api/dashboards/uid/{uid}")
            if status != 200:
                errs.append(f"{uid}: GET /api/dashboards/uid -> HTTP {status}")
                continue
            check_dashboard(json.loads(text)["dashboard"], now, errs)

    for e in errs:
        print("dashboards: FAIL: " + e, file=sys.stderr)
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
