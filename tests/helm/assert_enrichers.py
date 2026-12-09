#!/usr/bin/env python3
"""Enrichers in the rendered chart (docs/enrichers.md), driven by enrichers/manifest.json.

Every manifest enricher has a values.yaml block (off). Off: its connect/enrichers YAML ships byte for
byte, no token env. On (case "enrichers"): enabled/config/settings written into the YAML, tokens only
as secretKeyRef, snapshot volume, extra CA; and the alert rule file becomes a PrometheusRule. The
stale-data alert names no enricher, and deploy/docker/connect-enrichers.yaml has every variable. Values that must
refuse to render are in values-fail/enricher-*.yaml; the stock image in stock-connect-image.yaml.
"""
import json, os, re, subprocess, sys, tempfile

import lib
from lib import dig

t = lib.Checks()
manifest = {e["name"]: e for e in json.loads(lib.repo_file("enrichers/manifest.json"))["enrichers"]}
t.ok(manifest, "enrichers/manifest.json lists no enricher")


def yaml_json(text):
    with tempfile.TemporaryDirectory() as d:
        src, out = os.path.join(d, "in.yaml"), os.path.join(d, "out.json")
        with open(src, "w") as f:
            f.write(text)
        subprocess.run([os.path.join(lib.ROOT, "tests/helm/yaml2json.sh"), src, out], check=True)
        with open(out) as f:
            return json.load(f)["docs"][0]


values = yaml_json(lib.repo_file("deploy/helm/sanzu/values.yaml").decode())
for name in manifest:
    t.ok(name in values.get("enrichers", {}), f"values.yaml has no enrichers.{name} block")
    t.eq(dig(values, "enrichers", name, "enabled"), False, f"values.yaml enrichers.{name}.enabled")


def connect(docs):
    dep = t.one(docs, "Deployment", "sanzu-connect")
    c = dig(dep, "spec", "template", "spec", "containers", 0)
    env = {e["name"]: e for e in c["env"]}
    vols = {v["name"]: v for v in dig(dep, "spec", "template", "spec", "volumes")}
    items = {i["path"] for i in dig(vols, "connect", "configMap", "items")}
    return c, env, vols, items


for case in t.cases():
    docs = t.load(case)
    cm = t.one(docs, "ConfigMap", "sanzu-connect-files")
    c, env, vols, items = connect(docs)
    on = case == "enrichers"
    for name in manifest:
        key, path = f"enrichers__{name}.yaml", f"enrichers/{name}.yaml"
        t.ok(path in items, f"{case}: {path} is not mounted")
        if not on:
            t.eq(dig(cm, "data", key), lib.repo_file("connect/" + path).decode(), f"{case}: {key} unchanged")
    secrets = sorted(k for k in env if k.startswith("SANZU_ENRICH_") and k != "SANZU_ENRICH_SNAPSHOT_DIR")
    t.eq(secrets, ["SANZU_ENRICH_NETBOX_DEVICE_TOKEN", "SANZU_ENRICH_NETBOX_INTERFACE_TOKEN"] if on else [],
         f"{case}: enricher env")
    t.eq(dig(env, "SANZU_ENRICH_SNAPSHOT_DIR", "value"), "/var/lib/sanzu-enrich", f"{case}: snapshot dir env")
    t.eq([m["mountPath"] for m in c["volumeMounts"] if m["name"] == "enrich-snapshots"], ["/var/lib/sanzu-enrich"],
         f"{case}: snapshot mount")
    if not on:
        t.eq(dig(vols, "enrich-snapshots", "emptyDir"), {"sizeLimit": "1Gi"}, f"{case}: snapshot emptyDir")
        t.ok("data__customers.csv" not in cm.get("data", {}), f"{case}: sample customers.csv without the enricher")
    # GOMEMLIMIT is 80 % of the memory limit in exactly-once mode (the sink's own derivation), 90 % in at-least-once
    al = case in ("at-least-once", "dlq-replay")  # the values files with delivery: at-least-once
    t.ok(al == ("pipeline-at-least-once.yaml" in json.dumps(c)), f"{case}: delivery mode as expected")
    limit = dig(c, "resources", "limits", "memory", default="")
    m = re.fullmatch(r"(\d+)(Mi|Gi)", limit)
    if t.ok(m, f"{case}: memory limit {limit!r}"):
        mib = int(m[1]) * (1024 if m[2] == "Gi" else 1)
        t.eq(dig(env, "GOMEMLIMIT", "value"), f"{mib * (9 if al else 8) // 10}MiB", f"{case}: GOMEMLIMIT")

if "enrichers" in t.cases():
    docs = t.load("enrichers")
    cm = t.one(docs, "ConfigMap", "sanzu-connect-files")
    c, env, vols, items = connect(docs)

    def rendered(name):
        return yaml_json(cm["data"][f"enrichers__{name}.yaml"])[name]

    dev = rendered("netbox_device")
    t.eq(dev["enabled"], True, "netbox_device enabled")
    t.eq(dev["config"], {"url": "https://netbox.example.com"}, "netbox_device config")
    t.eq(dev["sync_interval"], "15m", "netbox_device sync_interval")
    t.ok("max_bytes: 536870912" in cm["data"]["enrichers__netbox_device.yaml"], "max_bytes is not a plain integer")
    nif = rendered("netbox_interface")
    t.eq(nif["config"]["ifindex_field"], "snmp_index", "netbox_interface ifindex_field")
    t.eq(nif["config"]["mode"], "${SANZU_ENRICH_NETBOX_INTERFACE_MODE:list}", "unset keys keep the file's value")
    cust = rendered("customer")
    t.eq(cust["config"]["own_ranges"], ["10.0.0.0/8", "2001:db8::/32"], "customer own_ranges")
    t.eq(cm["data"].get("data__customers.csv"), lib.repo_file("connect/data/customers.csv").decode(),
         "customers.csv packaged")
    t.ok("data/customers.csv" in items, "customers.csv not mounted")
    t.eq(dig(env, "SANZU_ENRICH_NETBOX_DEVICE_TOKEN", "valueFrom", "secretKeyRef"),
         {"name": "netbox-token", "key": "token"}, "device token")
    t.eq(dig(env, "SANZU_ENRICH_NETBOX_INTERFACE_TOKEN", "valueFrom", "secretKeyRef"),
         {"name": "netbox-token", "key": "api"}, "interface token")
    t.eq(dig(vols, "enrich-snapshots"), {"name": "enrich-snapshots", "persistentVolumeClaim": {"claimName": "sanzu-enrich"}},
         "snapshot volume")
    ca = [i["path"] for s in dig(vols, "ca", "projected", "sources") for i in s["secret"]["items"]]
    t.eq(ca, ["kafka-ca.crt", "clickhouse-ca.crt", "source-ca-0.crt"], "CA files")
    rules = [r["alert"] for d in t.all(docs, "PrometheusRule")
             if d["metadata"].get("annotations", {}).get("sanzu.io/source") == "prometheus/rules/sanzu-enrichers.yaml"
             for g in d["spec"]["groups"] for r in g["rules"]]
    t.ok("SanzuEnricherSchemaMissing" in rules, f"enricher PrometheusRule: {rules}")

# The stale-data alert works for any listed enricher: no names, no fixed age.
rule = re.search(r"- alert: SanzuEnricherDataStale\n\s+expr: (.*)\n",
                 lib.repo_file("prometheus/rules/sanzu-enrichers.yaml").decode())
if t.ok(rule, "no data age rule"):
    t.ok("sanzu_enrich_sync_interval_seconds" in rule[1], f"data age rule ignores the sync interval: {rule[1]}")
    t.ok("{" not in rule[1] and not any(n in rule[1] for n in manifest), f"data age rule selects enrichers: {rule[1]}")

# Compose passes every variable of deploy/enrichers.env (both written by `sanzu-enrich gen`, whose
# --check in test-enrichers compares them byte for byte; this needs no Go).
env_names = re.findall(r"^(SANZU_ENRICH_\w+)=", lib.repo_file("deploy/enrichers.env").decode(), re.M)
compose = re.findall(r"^      (SANZU_ENRICH_\w+):", lib.repo_file("deploy/docker/connect-enrichers.yaml").decode(), re.M)
t.eq(compose, [n for n in env_names if n != "SANZU_ENRICH_SNAPSHOT_DIR"], "deploy/docker/connect-enrichers.yaml: run make enrichers-gen")

t.done()
