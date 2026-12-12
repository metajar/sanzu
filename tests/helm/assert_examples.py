"""The documented example values (deploy/helm/examples/*.yaml), rendered by tests/helm/run.sh step 2b
with the file's OWN private-registry lines activated: the commented `#  - name: X` block right under
a top-level `imagePullSecrets: []` is uncommented (`--activate FILE` prints that variant). An example
that documents none, or documents it anywhere else (e.g. under images:), fails. Every pod spec the
chart itself renders then carries X. Kafka's pods are created by the Strimzi operator from its
own images (operator-level pull secrets), so the Strimzi custom resources are not pod specs here."""
import json, os, re, sys

# `imagePullSecrets: []` at column 0, then comment lines `#  - name: X` (the documented secret).
BLOCK = re.compile(r"^imagePullSecrets: \[\]\s*\n((?:#[ \t]+- name: \S+[ \t]*\n?)+)", re.M)


def activate(text):
    """(values text with the documented pull secret active, [names]) or (None, [])."""
    m = BLOCK.search(text)
    if not m:
        return None, []
    lines = m.group(1).splitlines()
    names = [re.search(r"name: (\S+)", l).group(1) for l in lines]
    active = "imagePullSecrets:\n" + "".join("  - name: %s\n" % n for n in names)
    return text[:m.start()] + active + text[m.end():], names


if len(sys.argv) == 3 and sys.argv[1] == "--activate":
    out, names = activate(open(sys.argv[2]).read())
    if out is None:
        sys.exit(f"{sys.argv[2]}: documents no pull secret (expected a commented `#  - name: <secret>` block "
                 "directly under a top-level `imagePullSecrets: []`)")
    sys.stdout.write(out)
    sys.exit(0)

import lib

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
    src = os.path.join(lib.ROOT, "deploy/helm/examples", f[:-len(".json")][len("example-"):] + ".yaml")
    _, want = activate(open(src).read())
    t.ok(want, f"{f}: example documents no pull secret")
    with open(os.path.join(d, f)) as fh:
        docs = json.load(fh)["docs"]
    seen = 0
    for doc in docs:
        for name, ps in pod_specs(doc):
            seen += 1
            names = [s.get("name") for s in ps.get("imagePullSecrets") or []]
            for secret in want:
                t.ok(secret in names, f"{f}: {name} has no imagePullSecrets {secret} (has {names})")
    t.ok(seen > 0, f"{f}: no pod specs found")
    # the chart key is top-level: images.imagePullSecrets would be ignored silently
    connect = [p for doc in docs for n, p in pod_specs(doc) if n.startswith("Deployment/") and "connect" in n]
    t.ok(connect, f"{f}: no Connect Deployment rendered")
t.done()
