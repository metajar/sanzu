"""Sample enrichment data contract (security Blocker 2, Should-fix 9) on the rendered chart.

connect.sampleData (no dataVolume): the Connect ConfigMap holds every connect/data/gen file and
the NOTES carry the sample-data WARNING. dataVolume set (ingest-options, sampleData also true):
no data/ key in the ConfigMap and no warning. The bare defaults must fail to render: that is
tests/helm/values-fail/ in run.sh. NOTES warn about Grafana SSO when grafana is enabled and
grafana.env has no GF_AUTH_* key (ha has one; grafana-disabled has no Grafana).
"""
import base64
import os

import lib
from lib import dig

t = lib.Checks()
REL = "sanzu"
GEN = sorted(f for f in os.listdir(os.path.join(lib.ROOT, "connect/data/gen")) if not f.startswith("."))
SAMPLE_WARN = "WARNING: SAMPLE ENRICHMENT DATA"
SSO_WARN = "WARNING: Grafana SSO is not configured"
t.ok(GEN, "no files in connect/data/gen")


def notes(case):
    with open(os.path.join(t.dir, case + ".notes")) as f:
        return f.read()


def gen_keys(cm):
    keys = list(cm.get("data", {})) + list(cm.get("binaryData", {}))
    return sorted(k[len("data__gen__"):] for k in keys if k.startswith("data__gen__"))


for case in t.cases():
    docs = t.load(case)
    cm = t.one(docs, "ConfigMap", f"{REL}-connect-files")
    n = notes(case)
    t.ok(n.startswith("NOTES:"), f"{case}: NOTES rendered")
    if case == "ingest-options":
        t.eq(gen_keys(cm), [], f"{case}: dataVolume -> no data/ files in the ConfigMap")
        t.ok(SAMPLE_WARN not in n, f"{case}: no sample-data warning with dataVolume")
    else:
        t.eq(gen_keys(cm), GEN, f"{case}: sampleData -> ConfigMap holds connect/data/gen")
        # Byte-for-byte the repo's generated files (connect/data/build output, kept in sync with
        # the CSVs by `make test`), so the chart ships e.g. the exporters sampling_rate column.
        for f in GEN:
            k = "data__gen__" + f
            got = cm.get("data", {}).get(k)
            got = got.encode() if got is not None else base64.b64decode(cm.get("binaryData", {}).get(k, ""))
            t.ok(got == lib.repo_file("connect/data/gen/" + f), f"{case}: ConfigMap {k} = connect/data/gen/{f}")
        t.ok(SAMPLE_WARN in n, f"{case}: sample-data warning in NOTES")
    want_sso = case not in ("ha", "grafana-disabled")
    t.eq(SSO_WARN in n, want_sso, f"{case}: Grafana SSO warning in NOTES")

t.done()
