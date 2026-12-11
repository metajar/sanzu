"""The documented example values (deploy/helm/examples/*.yaml), rendered by tests/helm/run.sh step 2b
with the README's pull secret set (`imagePullSecrets: [{name: example-pull}]`, a top-level key): every
pod spec the chart itself renders carries it. Kafka's pods are created by the Strimzi operator from its
own images (operator-level pull secrets), so the Strimzi custom resources are not pod specs here."""
import json, os
import lib

SECRET = "example-pull"

t = lib.Checks()
d = os.path.join(t.dir, "examples")
files = sorted(f for f in os.listdir(d) if f.endswith(".json")) if os.path.isdir(d) else []
t.ok(files, "no rendered example values in " + d)


def pod_specs(doc):
    kind, spec = doc.get("kind"), doc.get("spec") or {}
    name = f'{kind}/{doc.get("metadata", {}).get("name")}'
    if kind in ("Deployment", "StatefulSet", "DaemonSet", "Job", "ReplicaSet"):
        yield name, spec.get("template", {}).get("spec", {})
    elif kind == "CronJob":
        yield name, spec.get("jobTemplate", {}).get("spec", {}).get("template", {}).get("spec", {})
    elif kind in ("ClickHouseInstallation", "ClickHouseKeeperInstallation"):
        for pt in spec.get("templates", {}).get("podTemplates", []):
            yield f'{name} podTemplate {pt.get("name")}', pt.get("spec", {})


for f in files:
    with open(os.path.join(d, f)) as fh:
        docs = json.load(fh)["docs"]
    seen = 0
    for doc in docs:
        for name, ps in pod_specs(doc):
            seen += 1
            names = [s.get("name") for s in ps.get("imagePullSecrets") or []]
            t.ok(SECRET in names, f"{f}: {name} has no imagePullSecrets {SECRET} (has {names})")
    t.ok(seen > 0, f"{f}: no pod specs found")
    # the chart key is top-level: images.imagePullSecrets would be ignored silently
    connect = [p for doc in docs for n, p in pod_specs(doc) if n.startswith("Deployment/") and "connect" in n]
    t.ok(connect, f"{f}: no Connect Deployment rendered")
t.done()
