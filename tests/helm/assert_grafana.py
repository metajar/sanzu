"""Grafana unit contract (PRD G1, G2, X1) on the rendered chart.

default/ha: one ConfigMap per grafana/dashboards/*.json (byte-identical, sidecar label, folder
annotation); the provisioning ConfigMap holds every file under grafana/provisioning
byte-identical and the Grafana volume maps each key back to its relative path; the dashboards
volume projects every dashboard ConfigMap; SANZU_CLICKHOUSE_* point at TLS 9440 as user grafana.
ha: SSO env (login form disabled) and grafana.adminSecret. grafana-disabled: dashboards only.
grafana-persistence: PVC, envFrom, grafana.env merge (cannot override Secret-sourced env).
"""
import glob
import os

import lib
from lib import dig

t = lib.Checks()
LABEL = "grafana_dashboard"
DEPLOY = "sanzu-grafana"
CH_HOST = "clickhouse-sanzu.sanzu.svc"

dash_files = sorted(glob.glob(os.path.join(lib.ROOT, "grafana/dashboards/*.json")))
prov_files = sorted(os.path.relpath(p, os.path.join(lib.ROOT, "grafana/provisioning"))
                    for p in glob.glob(os.path.join(lib.ROOT, "grafana/provisioning/**"), recursive=True)
                    if os.path.isfile(p))
t.ok(dash_files, "no grafana/dashboards/*.json found")
t.ok("datasources/clickhouse.yaml" in prov_files, "provisioning file list")


def env_map(container):
    return {e["name"]: e for e in container.get("env", [])}


def check_dashboards(docs, p):
    cms = [d for d in t.all(docs, "ConfigMap") if dig(d, "metadata", "labels", LABEL) == "1"]
    t.eq(len(cms), len(dash_files), p + "one dashboard ConfigMap per repo dashboard")
    by_key = {}
    for cm in cms:
        data = cm.get("data", {})
        t.eq(len(data), 1, p + f"{cm['metadata']['name']}: one key")
        t.eq(dig(cm, "metadata", "annotations", "grafana_folder"), "Sanzu", p + f"{cm['metadata']['name']} folder")
        by_key.update({k: (cm["metadata"]["name"], v) for k, v in data.items()})
    for f in dash_files:
        key = os.path.basename(f)
        if t.ok(key in by_key, p + f"dashboard {key} has a ConfigMap"):
            t.ok(by_key[key][1].encode() == lib.repo_file(os.path.relpath(f, lib.ROOT)),
                 p + f"dashboard {key} byte-identical")
    return by_key


for case in ("default", "ha", "grafana-persistence"):
    docs = t.load(case)
    p = f"[{case}] "
    by_key = check_dashboards(docs, p)

    dep = t.one(docs, "Deployment", DEPLOY)
    spec = dig(dep, "spec", "template", "spec", default={})
    t.eq(dig(dep, "spec", "replicas"), 1, p + "replicas")
    c = (spec.get("containers") or [{}])[0]
    t.eq(c.get("image"), "grafana/grafana:13.3.2", p + "image")
    env = env_map(c)
    val = lambda k: dig(env, k, "value")
    t.eq(val("GF_PLUGINS_PREINSTALL_SYNC"), "grafana-clickhouse-datasource@4.25.0", p + "plugins")
    for k in ("GF_ANALYTICS_CHECK_FOR_UPDATES", "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES", "GF_NEWS_NEWS_FEED_ENABLED"):
        t.eq(val(k), "false", p + k)
    t.eq(val("SANZU_CLICKHOUSE_HOST"), CH_HOST, p + "CH host")
    t.eq(val("SANZU_CLICKHOUSE_PORT"), "9440", p + "CH port")
    t.eq(val("SANZU_CLICKHOUSE_SECURE"), "true", p + "CH secure")
    t.eq(val("SANZU_CLICKHOUSE_USER"), "grafana", p + "CH user")
    pw = dig(env, "SANZU_CLICKHOUSE_PASSWORD", "valueFrom", "secretKeyRef", default={})
    t.eq(pw.get("key"), "grafana-password", p + "CH password key")
    t.eq(pw.get("name"), "sanzu-clickhouse-users-ext" if case == "ha" else "sanzu-clickhouse-users", p + "CH password secret")
    t.eq(val("SANZU_CLICKHOUSE_FORENSICS_USER"), "grafana_forensics", p + "CH forensics user")
    fpw = dig(env, "SANZU_CLICKHOUSE_FORENSICS_PASSWORD", "valueFrom", "secretKeyRef", default={})
    t.eq((fpw.get("name"), fpw.get("key")), (pw.get("name"), "forensics-password"), p + "CH forensics password")
    ca = dig(env, "SANZU_CLICKHOUSE_CA_CERT", "valueFrom", "secretKeyRef", default={})
    t.eq((ca.get("name"), ca.get("key")), ("sanzu-clickhouse-tls", "ca.crt"), p + "CH CA secret")
    admin = "corp-grafana-admin" if case == "ha" else "sanzu-grafana-admin"
    for k, key in (("GF_SECURITY_ADMIN_USER", "admin-user"), ("GF_SECURITY_ADMIN_PASSWORD", "admin-password")):
        ref = dig(env, k, "valueFrom", "secretKeyRef", default={})
        t.eq((ref.get("name"), ref.get("key")), (admin, key), p + k)
    names = [e["name"] for e in c.get("env", [])]
    t.eq(len(names), len(set(names)), p + "no duplicate env")
    t.eq(dig(c, "readinessProbe", "httpGet", "path"), "/api/health", p + "readiness")
    ann = dig(dep, "spec", "template", "metadata", "annotations", default={})
    t.ok(ann.get("checksum/provisioning") and ann.get("checksum/dashboards"), p + "checksum annotations")

    # provisioning ConfigMap + volume: same relative paths, byte-identical
    pcm = t.one(docs, "ConfigMap", "sanzu-grafana-provisioning")
    vols = {v["name"]: v for v in spec.get("volumes", [])}
    items = {i["key"]: i["path"] for i in dig(vols, "provisioning", "configMap", "items", default=[])}
    t.eq(dig(vols, "provisioning", "configMap", "name"), "sanzu-grafana-provisioning", p + "provisioning volume")
    t.eq(sorted(items.values()), prov_files, p + "provisioning volume paths")
    t.eq(sorted(pcm.get("data", {})), sorted(items), p + "provisioning keys = volume keys")
    for key, rel in items.items():
        t.ok(dig(pcm, "data", key, default="").encode() == lib.repo_file("grafana/provisioning/" + rel),
             p + f"provisioning {rel} byte-identical")
    mounts = {m["name"]: m["mountPath"] for m in c.get("volumeMounts", [])}
    t.eq(mounts.get("provisioning"), "/etc/grafana/provisioning", p + "provisioning mount")
    t.eq(mounts.get("dashboards"), "/var/lib/grafana/dashboards", p + "dashboards mount")
    t.eq(mounts.get("data"), "/var/lib/grafana", p + "data mount")

    # dashboards: projected volume of every dashboard ConfigMap, file names unchanged
    proj = [(s["configMap"]["name"], i["key"], i["path"])
            for s in dig(vols, "dashboards", "projected", "sources", default=[]) for i in s["configMap"]["items"]]
    t.eq(sorted(proj), sorted((by_key[k][0], k, k) for k in by_key), p + "dashboards projected volume")

    svc = t.one(docs, "Service", DEPLOY)
    t.eq(dig(svc, "spec", "selector"), dig(dep, "spec", "selector", "matchLabels"), p + "service selector")

    if case == "default":
        t.ok("emptyDir" in vols.get("data", {}), p + "data on emptyDir")
        sec = t.one(docs, "Secret", admin)
        t.eq(sorted(sec.get("data", {})), ["admin-password", "admin-user"], p + "generated admin secret keys")
        t.eq(t.all(docs, "PersistentVolumeClaim", DEPLOY), [], p + "no PVC")
    if case == "ha":  # grafana.adminSecret = corp-grafana-admin (checked above), SSO env
        t.eq(val("GF_AUTH_DISABLE_LOGIN_FORM"), "true", p + "login form disabled")
        t.eq(val("GF_AUTH_GENERIC_OAUTH_ENABLED"), "true", p + "generic oauth")
        t.eq(t.all(docs, "Secret", "sanzu-grafana-admin"), [], p + "no generated admin secret with adminSecret set")
    if case == "grafana-persistence":
        t.eq(dig(vols, "data", "persistentVolumeClaim", "claimName"), DEPLOY, p + "data PVC")
        pvc = t.one(docs, "PersistentVolumeClaim", DEPLOY)
        t.eq(dig(pvc, "spec", "storageClassName"), "fast-ssd", p + "PVC storage class")
        t.eq([dig(e, "secretRef", "name") for e in c.get("envFrom", [])], ["grafana-oauth", "grafana-extra"], p + "envFrom")
        t.eq(val("GF_SERVER_ROOT_URL"), "https://grafana.example.com/", p + "user env")
        t.eq(val("GF_ANALYTICS_REPORTING_ENABLED"), "true", p + "user env overrides default")
        t.ok("valueFrom" in env.get("GF_SECURITY_ADMIN_PASSWORD", {}), p + "admin password stays Secret-sourced")
        t.eq(dig(svc, "spec", "type"), "LoadBalancer", p + "service type")
        t.eq(dig(svc, "spec", "ports", 0, "port"), 80, p + "service port")

# The forensics datasource's queryTimeout follows forensicsLimits.maxExecutionTime - 10 (the plugin
# sends queryTimeout + 5 as max_execution_time); nothing else of the file changes. The default case
# above is byte-identical to the repo file.
DS_KEY, DS = "datasources__clickhouse.yaml", lib.repo_file("grafana/provisioning/datasources/clickhouse.yaml").decode()
t.eq(DS.count("queryTimeout: 590"), 1, "repo datasource file: queryTimeout 590 = default maxExecutionTime 600 - 10")
for name in ("name: ClickHouse (forensics)", "uid: clickhouse-forensics",
             "username: $SANZU_CLICKHOUSE_FORENSICS_USER", "password: $SANZU_CLICKHOUSE_FORENSICS_PASSWORD"):
    t.ok(name in DS, f"repo datasource file: {name}")
ql = t.load("query-lanes")
t.eq(dig(t.one(ql, "ConfigMap", "sanzu-grafana-provisioning"), "data", DS_KEY),
     DS.replace("queryTimeout: 590", "queryTimeout: 290"), "[query-lanes] queryTimeout = 300 - 10")
checksum = lambda d: dig(t.one(d, "Deployment", DEPLOY), "spec", "template", "metadata", "annotations", "checksum/provisioning")
t.ok(checksum(ql) != checksum(t.load("default")), "[query-lanes] a new queryTimeout restarts Grafana")

# grafana.enabled=false: dashboard ConfigMaps still render, no Grafana workload
docs = t.load("grafana-disabled")
check_dashboards(docs, "[grafana-disabled] ")
for kind in ("Deployment", "Service", "Secret", "PersistentVolumeClaim"):
    t.eq(t.all(docs, kind, DEPLOY) + t.all(docs, kind, "sanzu-grafana-admin"), [], f"[grafana-disabled] no Grafana {kind}")
t.eq(t.all(docs, "ConfigMap", "sanzu-grafana-provisioning"), [], "[grafana-disabled] no provisioning ConfigMap")

t.done()
