#!/usr/bin/env python3
"""Static check: no query reads the sanzu_enrich_* metrics by Benthos's `label` or `path` labels.

The two pipeline forms (CONNECT_PIPELINE, docs/enrichment.md "Pipeline forms") emit the same
sanzu_enrich_* values per `processor`, but under different `label` / `path` labels: the Bloblang
form one series per `metric` processor of each enrich_* resource (label "", path
root.processor_resources...switch.N...), the native form one per processor (label flow_native).
So every rule, promtool test and dashboard must aggregate them by `processor`, never select,
match or group them by `label` or `path`.

Checked: the PromQL of `expr:` in prometheus/rules and prometheus/tests (and their Helm copies),
and of "expr" / "query" in the Grafana dashboards (and their Helm copies). An expression that
names a sanzu_enrich_* metric fails when it
  - selects on label/path: sanzu_enrich_x{..., label="...", ...} (any matcher), or
  - groups or matches on label/path anywhere in it: by / without / on / ignoring /
    group_left / group_right (label|path, ...).
Quiet on success; non-zero with the offending file and expression on failure.
Usage: tests/enrich_metric_labels.py [--selftest]. Python 3 standard library only.
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIRS = [
    "prometheus/rules", "prometheus/tests", "grafana",
    "deploy/helm/sanzu/files/prometheus", "deploy/helm/sanzu/files/grafana",
]
METRIC = re.compile(r"\bsanzu_enrich_[a-z0-9_]+")
SELECT = re.compile(r"\bsanzu_enrich_[a-z0-9_]+\s*\{[^}]*\b(label|path)\s*(=~|!~|!=|=)")
GROUP = re.compile(r"\b(by|without|on|ignoring|group_left|group_right)\s*\(([^)]*)\)")


def bad(expr):
    """The reason expr reads sanzu_enrich_* by label/path, or None."""
    if not METRIC.search(expr):
        return None
    m = SELECT.search(expr)
    if m:
        return f"selects sanzu_enrich_* on `{m.group(1)}`"
    for m in GROUP.finditer(expr):
        names = {n.strip().strip('"') for n in m.group(2).split(",")}
        hit = names & {"label", "path"}
        if hit:
            return f"{m.group(1)} ({', '.join(sorted(hit))}) in an expression on sanzu_enrich_*"
    return None


def yaml_exprs(text):
    """The values of every `expr:` key: a one-line value or a block scalar (| or >)."""
    lines = text.split("\n")
    i = 0
    while i < len(lines):
        m = re.match(r"^(\s*)(?:- )?expr:\s*(.*)$", lines[i])
        i += 1
        if not m:
            continue
        indent, value = len(m.group(1)), m.group(2).strip()
        if value[:1] in ("|", ">"):
            block = []
            while i < len(lines) and (not lines[i].strip() or len(lines[i]) - len(lines[i].lstrip()) > indent):
                block.append(lines[i])
                i += 1
            yield "\n".join(block)
        else:
            yield value.strip("'\"")


def json_exprs(obj):
    """Every "expr" and "query" string (Grafana targets and template variables)."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in ("expr", "query") and isinstance(v, str):
                yield v
            yield from json_exprs(v)  # also {"query": {"query": "..."}}
    elif isinstance(obj, list):
        for v in obj:
            yield from json_exprs(v)


def check(root):
    problems, n = [], 0
    for d in DIRS:
        top = os.path.join(root, d)
        for base, _, files in os.walk(top):
            for f in sorted(files):
                path = os.path.join(base, f)
                rel = os.path.relpath(path, root)
                if f.endswith((".yaml", ".yml")):
                    with open(path) as fh:
                        exprs = list(yaml_exprs(fh.read()))
                elif f.endswith(".json"):
                    with open(path) as fh:
                        exprs = list(json_exprs(json.load(fh)))
                else:
                    continue
                for e in exprs:
                    if METRIC.search(e):
                        n += 1
                    why = bad(e)
                    if why:
                        problems.append(f"{rel}: {why}: {' '.join(e.split())}")
    return problems, n


def selftest():
    good = [
        'sum by (processor) (rate(sanzu_enrich_lookups_total[5m]))',
        'max by (processor, instance) (sanzu_enrich_data_age_seconds{processor="geoip"})',
        'sum by (label) (rate(output_error{job="connect"}[5m]))',  # not an enrich metric
        'sanzu_enrich_errors_total{processor=~"exp.*"} > 0',
    ]
    worse = [
        'sum by (label) (rate(sanzu_enrich_lookups_total[5m]))',
        'sum by (processor, path) (rate(sanzu_enrich_misses_total[5m]))',
        'sanzu_enrich_errors_total{label="enrich_exporter"}',
        'sanzu_enrich_errors_total{processor="x", path=~"root.*"}',
        'rate(sanzu_enrich_errors_total[5m]) / ignoring(path) rate(sanzu_enrich_lookups_total[5m])',
        'sum without (label) (sanzu_enrich_data_age_seconds)',
    ]
    errs = [g for g in good if bad(g)] + [w for w in worse if not bad(w)]
    ys = list(yaml_exprs("groups:\n  - rules:\n      - expr: |\n          sum by (path) (\n            sanzu_enrich_x)\n        for: 5m\n      - expr: 'up == 0'\n"))
    if len(ys) != 2 or not bad(ys[0]) or ys[1] != "up == 0":
        errs.append(f"yaml_exprs: {ys}")
    js = list(json_exprs({"panels": [{"targets": [{"expr": "a"}]}], "templating": {"list": [{"query": {"query": "b"}}]}}))
    if js != ["a", "b"]:
        errs.append(f"json_exprs: {js}")
    if errs:
        print("enrich_metric_labels: selftest FAIL: " + "; ".join(errs), file=sys.stderr)
        return 1
    return 0


def main(argv):
    if "--selftest" in argv:
        return selftest()
    if selftest():
        return 1
    problems, n = check(ROOT)
    if n == 0:
        print("enrich_metric_labels: FAIL: found no expression on sanzu_enrich_* (paths moved?)", file=sys.stderr)
        return 1
    if problems:
        print("enrich_metric_labels: FAIL: aggregate sanzu_enrich_* by processor, not by label/path "
              "(docs/enrichment.md#pipeline-forms):", file=sys.stderr)
        for p in problems:
            print("  " + p, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
