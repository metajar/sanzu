#!/usr/bin/env python3
"""Live check of the `boundary` (Count) filter and of `res` bucketing (`make test-dashboards-boundary`).

Inserts five synthetic rows into sanzu.flows for two exporters nothing else uses (random
addresses in 2001:db8:b0::/48, flow_type TEST-boundary-*), in a 1 h window 2 days ago, so the
`table` rule picks flows. They mimic, with interface boundaries from the inventory:

  row  exporter  in_if     out_if    bytes x rate   scaled   what
  r1   A         external  internal  1000 x 10      10000    transit flow entering at A
  r2   B         internal  external  1000 x 10      10000    the same flow leaving at B
  r3   A         external  internal   200 x 100     20000    inbound to a customer on A
  r4   A         internal  external    30 x 1000    30000    outbound from that customer
  r5   A         ''        ''          500 x 0        500    un-inventoried interfaces, rate unknown

Then, through Grafana /api/ds/query with the dashboards' own SQL (variables substituted as
tests/dashboards.py does, exporter filter = A and B), it checks:
  1. overview "Total traffic" for each Count option: in 30000, out 40000, edge 70000, all 70500
     (edge counts the transit flow twice; that is why in is the default);
  2. overview "Traffic not counted: unknown boundary": 500/70500 for in, out and edge, 0 for all;
  3. overview "Traffic with unknown sampling rate": 500/2730 whatever the Count option: the
     share of reported (unscaled) bytes, like with like on both sides;
  4. exporters table "unknown sampling share" for A: 500/1730, for B: 0;
  5. res for the window is 60, and overview "Traffic (bits/s) by IP version" (Count = all,
     Grafana interval 2 s) puts r1..r4 (seconds 600, 605, 630, 659) in one bucket at +600 and
     r5 (second 700) in one at +660: buckets are 60 s wide, never the 2 s interval.
  6. the clickhouse-exporters scrape query (read from prometheus/prometheus.yaml, run on
     ClickHouse as sanzu_metrics, as Prometheus does) on exporter C, which samples 1:100 and whose records
     arrive with rate 0 on 1 of 10 (same size each; inserted a minute ago so they are in the
     15-minute window): sanzu_exporter_unknown_sampling_ratio for C is 0.1, above the
     SanzuExporterUnknownSamplingRate threshold (0.01, read from the rule), so the alert
     trips. Scaling the known side would have read 1000/901000 = 0.0011 and never fired.
The rows are deleted afterwards (best effort). Quiet on success; exits 1 with the problems.
"""
import base64
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dashboards as live  # noqa: E402  (shared HTTP / substitution helpers)

OVERVIEW = "sanzu-overview"
EXPORTERS = "sanzu-exporters"
SCALED = {"in": 30000, "out": 40000, "edge": 70000, "all": 70500}
UNKNOWN_BOUNDARY = {"in": 500 / 70500, "out": 500 / 70500, "edge": 500 / 70500, "all": 0.0}
UNKNOWN_SAMPLING = 500 / (1000 + 1000 + 200 + 30 + 500)  # reported bytes, not scaled
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def scrape_query():
    """The clickhouse-exporters query from prometheus/prometheus.yaml (a `- >-` folded block)."""
    lines = open(os.path.join(ROOT, "prometheus", "prometheus.yaml")).read().splitlines()
    i = next(n for n, l in enumerate(lines) if l.strip() == "- job_name: clickhouse-exporters")
    i = next(n for n in range(i, len(lines)) if lines[n].strip() == "- >-")
    indent = len(lines[i + 1]) - len(lines[i + 1].lstrip())
    out = []
    for l in lines[i + 1:]:
        if l.strip() and len(l) - len(l.lstrip()) < indent:
            break
        out.append(l.strip())
    return " ".join(x for x in out if x)


def unknown_sampling_threshold():
    rules = open(os.path.join(ROOT, "prometheus", "rules", "sanzu-alerts.yaml")).read()
    m = re.search(r"\(sanzu_exporter_unknown_sampling_ratio\)\s*>\s*([0-9.]+)", rules)
    if not m:
        raise RuntimeError("no SanzuExporterUnknownSamplingRate threshold in sanzu-alerts.yaml")
    return float(m.group(1))


def ch_insert(rows):
    url = live.CLICKHOUSE + "?" + urllib.parse.urlencode({
        "query": "INSERT INTO sanzu.flows FORMAT JSONEachRow",
        "distributed_foreground_insert": 1})
    body = "\n".join(json.dumps(r) for r in rows).encode()
    status, text = live.http(url, body, auth=False)
    if status != 200:
        raise RuntimeError(f"insert into sanzu.flows: {text.strip()}")


def dashboard(uid):
    status, text = live.http(live.GRAFANA + f"/api/dashboards/uid/{uid}")
    if status != 200:
        raise RuntimeError(f"GET dashboard {uid}: HTTP {status}")
    return json.loads(text)["dashboard"]


def panel(d, title):
    for p in live.walk_panels(d.get("panels")):
        if p.get("type") != "row" and p.get("title", "").startswith(title):
            return p
    raise RuntimeError(f"{d.get('uid')}: no panel titled {title!r}")


def frame_columns(frames):
    """{field name: values} of the first frame."""
    for f in frames:
        names = [x.get("name") for x in ((f.get("schema") or {}).get("fields") or [])]
        cols = (f.get("data") or {}).get("values") or []
        return dict(zip(names, cols))
    return {}


def close(a, b):
    return a is not None and abs(float(a) - b) <= 1e-9 * max(1.0, abs(b))


def main():
    errs = []
    status, _ = live.http(live.GRAFANA + "/api/health", auth=False)
    if status != 200:
        print(f"dashboards_boundary: FAIL: Grafana not answering on {live.GRAFANA}", file=sys.stderr)
        return 1
    if not live.wait_provisioned([OVERVIEW, EXPORTERS], errs):
        for e in errs:
            print("dashboards_boundary: FAIL: " + e, file=sys.stderr)
        return 1

    tag = random.randrange(1, 0xffff)
    addr_a = live.ch(f"SELECT toString(toIPv6('2001:db8:b0:{tag:x}::a'))")
    addr_b = live.ch(f"SELECT toString(toIPv6('2001:db8:b0:{tag:x}::b'))")
    addr_c = live.ch(f"SELECT toString(toIPv6('2001:db8:b0:{tag:x}::c'))")
    marker = f"TEST-boundary-{int(time.time())}-{os.getpid()}"
    h0 = (int(time.time()) // 3600 - 48) * 3600  # whole hour two days ago: table = flows
    frm, to = h0, h0 + 3600

    def row(sec, exporter, in_b, out_b, nbytes, rate, src):
        t = h0 + sec
        return {"time_received": t, "time_flow_start": t - 5, "time_flow_end": t,
                "sampling_rate": rate, "flow_type": marker, "exporter_address": exporter,
                "in_if_index": 1 if in_b else 0, "out_if_index": 2 if out_b else 0,
                "in_if_boundary": in_b, "out_if_boundary": out_b,
                "src_addr": f"::ffff:198.51.100.{src}", "dst_addr": "::ffff:203.0.113.1",
                "src_port": 40000 + src, "dst_port": 443, "ip_version": 4, "proto": 6,
                "bytes": nbytes, "packets": 1}
    rows = [
        row(600, addr_a, "external", "internal", 1000, 10, 1),
        row(605, addr_b, "internal", "external", 1000, 10, 1),
        row(630, addr_a, "external", "internal", 200, 100, 2),
        row(659, addr_a, "internal", "external", 30, 1000, 3),
        row(700, addr_a, "", "", 500, 0, 4),
    ]
    # Exporter C: 1:100, one record in ten arrives with rate 0 (rows a minute ago).
    now_off = int(time.time()) - 60 - h0
    rows += [row(now_off, addr_c, "external", "internal", 1000, 0 if i == 0 else 100, 10 + i)
             for i in range(10)]
    try:
        ch_insert(rows)
        overview, exporters = dashboard(OVERVIEW), dashboard(EXPORTERS)
        check(overview, exporters, addr_a, addr_b, frm, to, h0, errs)
        check_scrape(addr_c, errs)
    except (RuntimeError, OSError, ValueError, KeyError) as e:
        errs.append(str(e))
    finally:
        for t in ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local"):
            try:
                live.ch(f"ALTER TABLE sanzu.{t} DELETE WHERE flow_type = '{marker}'")
            except (RuntimeError, OSError):
                pass
        for t in ("flows_distinct_5m_local", "flows_distinct_1h_local"):  # no flow_type there
            try:
                live.ch(f"ALTER TABLE sanzu.{t} DELETE WHERE toString(exporter_address) IN ('{addr_a}', '{addr_b}', '{addr_c}')")
            except (RuntimeError, OSError):
                pass
    for e in errs:
        print("dashboards_boundary: FAIL: " + e, file=sys.stderr)
    return 1 if errs else 0


def check(overview, exporters, addr_a, addr_b, frm, to, h0, errs):
    def setup(d):
        variables = {v["name"]: v for v in d["templating"]["list"]}
        vals = {n: live.default_value(v) for n, v in variables.items()
                if v.get("type") != "query"}
        err, frames = live.ds_query(live.var_sql(variables["table"]), frm, to)
        vals["table"] = str(live.first_value(frames))
        if err or vals["table"] != "flows":
            raise RuntimeError(f"{d['uid']}: table for the test window is {vals['table']!r} ({err}), want flows")
        for name in ("res", "flow_count_expr"):
            err, frames = live.ds_query(live.substitute(live.var_sql(variables[name]), vals, {}), frm, to)
            if err:
                raise RuntimeError(f"{d['uid']}: variable {name}: {err}")
            vals[name] = str(live.first_value(frames))
        filters = {n: [addr_a, addr_b] if n == "exporter" else v.get("allValue")
                   for n, v in variables.items() if v.get("type") == "query" and n not in live.HIDDEN}
        return vals, filters

    def query(p, vals, filters, interval_ms=None):
        t = p["targets"][0]
        sql = live.substitute(t["rawSql"], vals, filters)
        body = {"from": str(frm * 1000), "to": str(to * 1000), "queries": [{
            "refId": "A", "datasource": live.DS, "editorType": "sql", "rawSql": sql,
            "format": 1, "queryType": "table",
            "intervalMs": interval_ms or live.interval_ms(frm, to), "maxDataPoints": 1000}]}
        status, text = live.http(live.GRAFANA + "/api/ds/query", json.dumps(body).encode())
        res = json.loads(text).get("results", {}).get("A", {})
        if status != 200 or res.get("error"):
            raise RuntimeError(f"panel {p['title']!r}: {res.get('error') or text[:300]}")
        return frame_columns(res.get("frames") or [])

    vals, filters = setup(overview)
    if vals["res"] != "60":
        errs.append(f"overview: res for flows is {vals['res']}, want 60 (export_interval default)")
    total = panel(overview, "Total traffic")
    unknown_b = panel(overview, "Traffic not counted: unknown boundary")
    unknown_s = panel(overview, "Traffic with unknown sampling rate")
    for opt, want in SCALED.items():
        v = dict(vals, boundary=opt)
        got = next(iter(query(total, v, filters).values()), [None])[0]
        if got is None or int(got) != want:
            errs.append(f"Total traffic, Count={opt}: {got}, want {want}")
        got = next(iter(query(unknown_b, v, filters).values()), [None])[0]
        if not close(got, UNKNOWN_BOUNDARY[opt]):
            errs.append(f"unknown boundary share, Count={opt}: {got}, want {UNKNOWN_BOUNDARY[opt]}")
        got = next(iter(query(unknown_s, v, filters).values()), [None])[0]
        if not close(got, UNKNOWN_SAMPLING):
            errs.append(f"unknown sampling share, Count={opt}: {got}, want {UNKNOWN_SAMPLING}")

    # Bucketing: Grafana interval 2 s, buckets must still be 60 s.
    ts = panel(overview, "Traffic (bits/s) by IP version")
    cols = query(ts, dict(vals, boundary="all"), filters, interval_ms=2000)
    times = cols.get("time") or []
    got = {}
    for t, bps in zip(times, cols.get("bps") or []):
        got[int(t) // 1000] = got.get(int(t) // 1000, 0) + bps
    want = {h0 + 600: 8 * 70000 / 60, h0 + 660: 8 * 500 / 60}
    if set(got) != set(want) or not all(close(got[k], want[k]) for k in want):
        errs.append(f"bits/s buckets (unix s -> bps) {got}, want {want} (60 s buckets, rate over 60 s)")

    # Exporters table: unknown sampling share per exporter.
    vals, filters = setup(exporters)
    cols = query(panel(exporters, "Exporters"), vals, filters)
    shares = dict(zip(cols.get("exporter address") or [], cols.get("unknown sampling share") or []))
    want = {addr_a: 500 / 1730, addr_b: 0.0}
    for a, w in want.items():
        if not close(shares.get(a), w):
            errs.append(f"Exporters table unknown sampling share for {a}: {shares.get(a)}, want {w} (got {shares})")


def check_scrape(addr_c, errs):
    """Exporter C (1:100, 1 of 10 records at rate 0) trips the unknown-sampling alert.
    Runs as sanzu_metrics, the user Prometheus scrapes with (prometheus.yaml basic_auth)."""
    req = urllib.request.Request(live.CLICKHOUSE, data=scrape_query().encode())
    req.add_header("Authorization", "Basic " + base64.b64encode(b"sanzu_metrics:sanzu_metrics").decode())
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            body = r.read().decode()
    except urllib.error.HTTPError as e:
        errs.append(f"scrape: clickhouse-exporters query as sanzu_metrics failed: {e.read().decode().strip()}")
        return
    pat = re.compile(r'^sanzu_exporter_unknown_sampling_ratio\{exporter="([^"]*)",[^}]*\}\s+(\S+)$')
    got = None
    for line in body.splitlines():
        m = pat.match(line)
        if m and m.group(1) == addr_c:
            got = float(m.group(2))
    threshold = unknown_sampling_threshold()
    if not close(got, 0.1):
        errs.append(f"scrape: sanzu_exporter_unknown_sampling_ratio for {addr_c} (1:100, 1 of 10 "
                    f"records at rate 0) is {got}, want 0.1")
    elif not got > threshold:
        errs.append(f"scrape: ratio {got} for {addr_c} does not exceed the alert threshold {threshold}")


if __name__ == "__main__":
    sys.exit(main())
