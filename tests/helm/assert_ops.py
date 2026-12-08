"""Operations rules and dashboard on the rendered chart.

ha / ops-retention (defaults): the "Sanzu operations" dashboard ConfigMap is there and mounted.
ops-disabled: neither it nor any sanzu-ops-* PrometheusRule; the other rules and dashboards stay.

The rule checks run on a temporary copy of the chart (following the files/ symlinks), so they
also hold before the repo has prometheus/rules/sanzu-ops-*.yaml: then stand-in files are written.
Once the repo has any of them it must have all three, and the real files are checked:
defaults render the three ops PrometheusRules, with retention 48 * 3600; retentionHours 72 gives
72 * 3600; ops disabled omits exactly those three; a retention rule without the literal
"48 * 3600" (or no such rule) makes the render fail.
"""
import glob
import json
import os
import shutil
import subprocess
import tempfile

import lib
from lib import dig

t = lib.Checks()
OPS_FILES = ["sanzu-ops-recording", "sanzu-ops-alerts", "sanzu-ops-retention"]
RETENTION = "sanzu:kafka_topic_retention_seconds"
DASH_CM = "sanzu-dashboard-operations"
repo_dashboards = glob.glob(os.path.join(lib.ROOT, "grafana/dashboards/*.json"))


def dashboard_mounts(docs):
    vols = dig(t.one(docs, "Deployment", "sanzu-grafana"), "spec", "template", "spec", "volumes", default=[])
    return [s["configMap"]["name"] for v in vols if v["name"] == "dashboards"
            for s in dig(v, "projected", "sources", default=[])]


def retention_exprs(docs):
    return [r.get("expr") for pr in t.all(docs, "PrometheusRule")
            for g in dig(pr, "spec", "groups", default=[]) for r in g.get("rules", [])
            if r.get("record") == RETENTION]


def ops_rules(docs):
    """PrometheusRules of the sanzu-ops-* files (named <fullname>-<file stem>)."""
    return sorted(pr["metadata"]["name"] for pr in t.all(docs, "PrometheusRule")
                  if pr["metadata"]["name"] in {"sanzu-" + n for n in OPS_FILES})


# ---- dashboard, from the values cases
for case in ("ha", "ops-retention"):
    docs = t.load(case)
    cm = t.one(docs, "ConfigMap", DASH_CM)
    t.eq(sorted(cm.get("data", {})), ["operations.json"], f"[{case}] operations dashboard ConfigMap")
    t.ok(DASH_CM in dashboard_mounts(docs), f"[{case}] operations dashboard mounted in Grafana")
off = t.load("ops-disabled")
t.ok(not t.all(off, "ConfigMap", DASH_CM), "[ops-disabled] no operations dashboard ConfigMap")
t.ok(DASH_CM not in dashboard_mounts(off), "[ops-disabled] operations dashboard not mounted")
t.eq(len(dashboard_mounts(off)), len(repo_dashboards) - 1, "[ops-disabled] the other dashboards stay mounted")
t.eq(ops_rules(off), [], "[ops-disabled] no ops PrometheusRule")
t.ok(t.all(off, "PrometheusRule", "sanzu-sanzu-alerts"), "[ops-disabled] the other PrometheusRules stay")

# ---- rules, on a chart copy
FIXTURES = {
    "sanzu-ops-recording": """groups:
  - name: sanzu-ops-fixture-recording
    rules:
      - record: sanzu:fixture:up
        expr: up
""",
    "sanzu-ops-alerts": """groups:
  - name: sanzu-ops-fixture-alerts
    rules:
      - alert: SanzuOpsFixture
        expr: up == 0
""",
    "sanzu-ops-retention": """# fixture: 48 * 3600 in a comment must not count
groups:
  - name: sanzu-ops-fixture-retention
    rules:
      - record: sanzu:kafka_topic_retention_seconds
        expr: vector(48 * 3600)
        labels:
          topic: flows-raw
""",
}
present = [n for n in OPS_FILES if os.path.exists(os.path.join(lib.ROOT, "prometheus/rules", n + ".yaml"))]
t.ok(present in ([], OPS_FILES), f"prometheus/rules has only some of the ops rule files: {present}")


def render(chart, *args):
    return subprocess.run(["helm", "template", "sanzu", chart, "--namespace", "sanzu", *args],
                          capture_output=True, text=True)


def objects(chart, case, extra=()):
    r = render(chart, "-f", os.path.join(lib.ROOT, "tests/helm/values", case + ".yaml"), *extra)
    if not t.ok(r.returncode == 0, f"[copy {case}] helm template failed: {r.stderr[-1500:]}"):
        return []
    out = os.path.join(tmp, case + ".yaml")
    with open(out, "w") as f:
        f.write(r.stdout)
    subprocess.run([os.path.join(lib.ROOT, "tests/helm/yaml2json.sh"), out, out + ".json"], check=True)
    with open(out + ".json") as f:
        return json.load(f)["docs"]


tmp = tempfile.mkdtemp(prefix="sanzu-ops-")
try:
    chart = os.path.join(tmp, "sanzu")
    shutil.copytree(os.path.join(lib.ROOT, "deploy/helm/sanzu"), chart, symlinks=False)
    rules_dir = os.path.join(chart, "files/prometheus/rules")
    for name in OPS_FILES:
        if name not in present:
            with open(os.path.join(rules_dir, name + ".yaml"), "w") as f:
                f.write(FIXTURES[name])
    want = sorted("sanzu-" + n for n in OPS_FILES)
    docs = objects(chart, "ha")
    t.eq(ops_rules(docs), want, "[copy ha] the three ops PrometheusRules")
    exprs = retention_exprs(docs)
    t.ok(len(exprs) == 1 and "48 * 3600" in exprs[0], f"[copy ha] default retention 48 * 3600: {exprs}")
    exprs = retention_exprs(objects(chart, "ops-retention"))
    t.ok(len(exprs) == 1 and "72 * 3600" in exprs[0] and "48 * 3600" not in exprs[0],
         f"[copy ops-retention] retentionHours 72 gives 72 * 3600: {exprs}")
    docs = objects(chart, "ops-disabled")
    t.eq(ops_rules(docs), [], "[copy ops-disabled] no ops PrometheusRule")
    t.ok(t.all(docs, "PrometheusRule", "sanzu-sanzu-alerts"), "[copy ops-disabled] other rules stay")

    retention = os.path.join(rules_dir, "sanzu-ops-retention.yaml")
    good = open(retention).read()
    for label, bad, message in (
            ("literal gone", good.replace("48 * 3600)", "172800)").replace("expr: 48 * 3600", "expr: 172800"),
             'must contain the literal'),
            ("rule renamed", good.replace("record: " + RETENTION, "record: sanzu:other"),
             "no rule " + RETENTION)):
        t.ok(bad != good, f"[copy {label}] the broken file differs from the good one")
        with open(retention, "w") as f:
            f.write(bad)
        r = render(chart, "-f", os.path.join(lib.ROOT, "tests/helm/values/ops-retention.yaml"))
        t.ok(r.returncode != 0 and message in r.stderr,
             f"[copy {label}] render must fail with {message!r}: rc={r.returncode} {r.stderr[-300:]}")
finally:
    shutil.rmtree(tmp, ignore_errors=True)

t.done()
