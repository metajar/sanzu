#!/usr/bin/env python3
"""Checks of grafana/dashboards/pipeline-health.json (PRD 7.7 M3, dashboard 5 of G4).

Default (offline, no stack): the dashboard follows the shared rules of
grafana/dashboards/README.md that apply to a Prometheus dashboard: "id": null, uid
sanzu-pipeline-health, tags include sanzu, default range now-1h, no __inputs, and every
datasource object (panel and target) is exactly {"type": "prometheus", "uid": "prometheus"}
(the built-in annotation keeps Grafana's own). Also: unique panel ids, every query panel has
targets with a PromQL expr and unique refIds, and every sanzu:* recording rule it uses is
defined in prometheus/rules/, and the panels in REQUIRED exist with their series (PRD M4: UDP
drops ahead of the collector).

--live (stack running; never starts or stops it): every panel expression, with
$__rate_interval set to 1m, is run through the Prometheus HTTP API and must return at least
one series, except enrichment panels (sanzu_enrich_*), which may be empty until the
enrichment processors are deployed. Retries for up to WAIT seconds (default 120).
Quiet on success; prints problems and exits 1 otherwise. Env: ENV_FILE (./.env), WAIT.
"""
import glob
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASH = os.path.join(ROOT, "grafana", "dashboards", "pipeline-health.json")
RULES = glob.glob(os.path.join(ROOT, "prometheus", "rules", "*.yaml"))
DS = {"type": "prometheus", "uid": "prometheus"}
BUILTIN_ANNOTATION_DS = {"type": "grafana", "uid": "-- Grafana --"}
UID = "sanzu-pipeline-health"
NO_QUERY = {"row", "text"}
OPTIONAL = "sanzu_enrich_"  # enrichment series: may be absent until enrichment lands
# panel title -> expressions it must query
REQUIRED = {
    "UDP drops before goflow2 (kernel receive buffer)": {
        "sanzu:collector_udp_rcvbuf_drops:rate1m", "sanzu:collector_udp_loss:ratio_rate5m"},
}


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


def walk_panels(panels):
    for p in panels or []:
        yield p
        yield from walk_panels(p.get("panels"))


def walk_datasources(node, path="$"):
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "datasource":
                yield f"{path}.{k}", v
            yield from walk_datasources(v, f"{path}.{k}")
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from walk_datasources(v, f"{path}[{i}]")


def targets(d):
    for p in walk_panels(d.get("panels")):
        for t in p.get("targets") or []:
            yield p, t


def static(d):
    errs = []
    if "__inputs" in d:
        errs.append("must not use __inputs")
    if d.get("id", "missing") is not None:
        errs.append('"id" must be null')
    if d.get("uid") != UID:
        errs.append(f"uid {d.get('uid')!r}, expected {UID!r}")
    if "sanzu" not in (d.get("tags") or []):
        errs.append("tags must include 'sanzu'")
    if (d.get("time") or {}).get("from") != "now-1h":
        errs.append("default time range must start now-1h")
    for a in (d.get("annotations") or {}).get("list") or []:
        if a.get("builtIn") == 1 and a.get("datasource") != BUILTIN_ANNOTATION_DS:
            errs.append("built-in annotation datasource must be Grafana's own")
    rest = {k: v for k, v in d.items() if k != "annotations"}
    for path, v in walk_datasources(rest):
        if v != DS:
            errs.append(f"{path} must be {json.dumps(DS)}, got {json.dumps(v)}")

    rules = set()
    for f in RULES:
        rules |= set(re.findall(r"^\s*-\s*record:\s*(\S+)", open(f).read(), re.M))
    ids = set()
    n = 0
    for p in walk_panels(d.get("panels")):
        title = p.get("title")
        if p.get("id") in ids:
            errs.append(f"panel {title!r}: duplicate id {p.get('id')}")
        ids.add(p.get("id"))
        if "gridPos" not in p:
            errs.append(f"panel {title!r}: no gridPos")
        if p.get("type") in NO_QUERY:
            continue
        ts = p.get("targets") or []
        if not ts:
            errs.append(f"panel {title!r}: no targets")
        refs = [t.get("refId") for t in ts]
        if len(set(refs)) != len(refs) or None in refs:
            errs.append(f"panel {title!r}: refIds must be set and unique")
        for t in ts:
            n += 1
            expr = t.get("expr") or ""
            if not expr.strip():
                errs.append(f"panel {title!r} target {t.get('refId')}: empty expr")
            for r in re.findall(r"\bsanzu:[a-z0-9_:]+", expr):
                if r not in rules:
                    errs.append(f"panel {title!r}: recording rule {r} is not defined in prometheus/rules/")
    if n == 0:
        errs.append("no panel queries")
    for title, exprs in REQUIRED.items():
        got = {t.get("expr") for p, t in targets(d) if p.get("title") == title}
        if not exprs <= got:
            errs.append(f"panel {title!r} must query {sorted(exprs)}, got {sorted(got)}")
    return errs


def live(d):
    prom = f"http://localhost:{env('PROMETHEUS_PORT', '9090')}"
    errs = []
    for p, t in targets(d):
        expr = t["expr"].replace("$__rate_interval", "1m").replace("${__rate_interval}", "1m")
        url = f"{prom}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
        try:
            with urllib.request.urlopen(url, timeout=10) as r:
                body = json.load(r)
        except urllib.error.HTTPError as e:
            errs.append(f"panel {p['title']!r} {t['refId']}: HTTP {e.code}: {e.read()[:200]!r}")
            continue
        if body.get("status") != "success":
            errs.append(f"panel {p['title']!r} {t['refId']}: {body}")
        elif not body["data"]["result"] and OPTIONAL not in expr:
            errs.append(f"panel {p['title']!r} {t['refId']}: no data for {expr}")
    return errs


def main(argv):
    try:
        with open(DASH) as f:
            d = json.load(f)
    except (OSError, ValueError) as e:
        print(f"monitoring_dashboard: FAIL: {DASH}: {e}")
        return 1
    errs = static(d)
    if not errs and "--live" in argv:
        deadline = time.time() + int(os.environ.get("WAIT", "120"))
        while True:
            try:
                errs = live(d)
            except (urllib.error.URLError, OSError, ValueError) as e:
                errs = [f"cannot reach Prometheus: {e}; is the stack up (make up)?"]
            if not errs or time.time() > deadline:
                break
            time.sleep(5)
    for e in errs:
        print(f"monitoring_dashboard: FAIL: {e}")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
