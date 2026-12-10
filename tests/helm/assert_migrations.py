#!/usr/bin/env python3
"""Migrations finish before Connect rolls: hook order on every values case, and the
`helm template --is-upgrade` renders (tests/helm/run.sh, <render>/upgrade/) whose wait-cluster
must not wait for replicas the upgrade has not created yet. Both wait-cluster scripts are also run
against a fake clickhouse-client.
"""
import json, os, re, subprocess, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lib
from lib import dig

t = lib.Checks()
JOB, CM = "sanzu-clickhouse-migrate", "sanzu-clickhouse-migrations-hook"
OFF = {"clickhouse-external"}  # migrations.enabled: false
HOSTS = {"default": 2, "ha": 4}  # shardsCount x replicasCount
OLD_NAME = re.compile(r"-clickhouse-migrations(?!-hook)")


def load_upgrade(case):
    try:
        with open(os.path.join(t.dir, "upgrade", case + ".json")) as f:
            return json.load(f)["docs"]
    except OSError:
        t.fail(f"{case}: no --is-upgrade render")
        return []


def wait_container(docs, label):
    inits = dig(t.one(docs, "Job", JOB), "spec", "template", "spec", "initContainers", default=[])
    w = [c for c in inits if c.get("name") == "wait-cluster"]
    return w[0] if t.ok(len(w) == 1, f"{label}: one wait-cluster init container") else None


def check_hooks(docs, label):
    t.ok(not OLD_NAME.search(json.dumps(docs)), f"{label}: something still uses the 0.1.0 ConfigMap name")
    job, cm = t.one(docs, "Job", JOB), t.one(docs, "ConfigMap", CM)
    if not job or not cm:
        return
    ja, ca = (o["metadata"].get("annotations", {}) for o in (job, cm))
    t.eq(ja.get("helm.sh/hook"), "post-install,pre-upgrade", f"{label}: Job hook")
    t.eq(ca.get("helm.sh/hook"), "pre-install,pre-upgrade", f"{label}: ConfigMap hook")
    for kind, a in (("Job", ja), ("ConfigMap", ca)):
        t.eq(a.get("helm.sh/hook-delete-policy"), "before-hook-creation", f"{label}: {kind} delete policy")
    t.ok(int(ca.get("helm.sh/hook-weight", 0)) < int(ja.get("helm.sh/hook-weight", 0)),
         f"{label}: ConfigMap hook-weight must be lower than the Job's")
    vols = dig(job, "spec", "template", "spec", "volumes", default=[])
    t.eq([dig(v, "configMap", "name") for v in vols if v.get("name") == "migrations"], [CM],
         f"{label}: Job mounts the hook ConfigMap")


# Fake clickhouse-client: LISTED hosts in system.clusters; host $LAGGING sees one fewer; host
# $NOPOLICY has no storage policy sanzu_tiered.
FAKE = """#!/bin/sh
host=
while [ $# -gt 0 ]; do
    case $1 in --host) host=$2; shift ;; --query) query=$2; shift ;; esac
    shift
done
case $query in
    *storage_policies*) if [ "$host" = "${NOPOLICY:-}" ]; then echo 0; else echo 1; fi ;;
    *count*) if [ "$host" = "${LAGGING:-}" ]; then echo $((LISTED - 1)); else echo "$LISTED"; fi ;;
    *) i=0; while [ $i -lt "$LISTED" ]; do echo "host-$i"; i=$((i + 1)); done ;;
esac
"""


def run_wait(c, listed, lagging="", nopolicy=""):
    with tempfile.TemporaryDirectory() as d:
        fake = os.path.join(d, "clickhouse-client")
        with open(fake, "w") as f:
            f.write(FAKE)
        os.chmod(fake, 0o755)
        env = {e["name"]: e.get("value", "") for e in c.get("env", [])}
        env.update(PATH=d + os.pathsep + os.environ["PATH"], LISTED=str(listed), LAGGING=lagging, NOPOLICY=nopolicy,
                   WAIT_TIMEOUT="0")
        return subprocess.run(c["command"][:-1] + [c["command"][-1]], env=env, capture_output=True,
                              text=True, timeout=60)


for case in t.cases():
    docs, up = t.load(case), load_upgrade(case)
    if case in OFF:
        for d in (docs, up):
            t.ok(not t.all(d, "Job", JOB) and not t.all(d, "ConfigMap", CM), f"{case}: migrations off")
        continue
    check_hooks(docs, case)
    check_hooks(up, f"{case} (upgrade)")

for case, n in HOSTS.items():
    if case not in t.cases():
        continue  # HELM_CASES subset
    inst, up = wait_container(t.load(case), case), wait_container(load_upgrade(case), f"{case} (upgrade)")
    if not inst or not up:
        continue
    script, env = inst["command"][-1], {e["name"]: e.get("value") for e in inst["env"]}
    t.ok(f"want={n}\n" in script, f"{case}: install waits for {n} hosts")
    t.eq(len(env.get("HOSTS", "").split()), n, f"{case}: install asks every replica")
    uscript = up["command"][-1]
    t.ok(not re.search(r"want=\d", uscript), f"{case} (upgrade): must not require a rendered host count")
    t.ok("chi-" not in json.dumps(up), f"{case} (upgrade): must not name replicas that may not exist yet")

    r = run_wait(inst, n)
    t.eq(r.returncode, 0, f"{case}: install wait with all {n} hosts listed: {r.stderr}")
    r = run_wait(inst, n - 1)
    t.ok(r.returncode != 0, f"{case}: install wait must fail while only {n - 1} hosts are listed")
    r = run_wait(up, n - 1)  # a scale-out upgrade: fewer hosts exist than the new values ask for
    t.eq(r.returncode, 0, f"{case} (upgrade): wait with the {n - 1} current hosts: {r.stderr}")
    t.eq(r.stdout.count("sees all"), n - 1, f"{case} (upgrade): asks every current host")
    r = run_wait(up, 2, lagging="host-1")
    t.ok(r.returncode != 0, f"{case} (upgrade): must fail while a replica lists fewer hosts")
    r = run_wait(up, 0)
    t.ok(r.returncode != 0, f"{case} (upgrade): must fail when no cluster is listed")
    # 0213 needs the policy on every replica; the upgrade runs it against the old ClickHouse config.
    r = run_wait(up, 2, nopolicy="host-1")
    t.ok(r.returncode != 0, f"{case} (upgrade): must fail while a replica lacks sanzu_tiered")
    t.eq(r.stderr.count("apply the new ClickHouseInstallation first"), 1,
         f"{case} (upgrade): says once what to do: {r.stderr}")
    r = run_wait(inst, n, nopolicy=env["HOSTS"].split()[-1])
    t.ok(r.returncode != 0, f"{case}: install wait must fail while a replica lacks sanzu_tiered")

# A first install starts Connect before the tables exist: UNKNOWN_TABLE (60) and UNKNOWN_DATABASE
# (81) must stay transient (retried), not data errors (flows-dlq).
pipeline = lib.repo_file("connect/pipeline-at-least-once.yaml").decode()  # exactly-once classifies in the sink (enrichers/sink)
codes = re.findall(r"Code: \(([0-9|]+)\)", pipeline)
if t.ok(codes, "connect/pipeline-at-least-once.yaml: data_error code list not found"):
    for c in codes:
        t.ok(not {"60", "81"} & set(c.split("|")), f"pipeline-at-least-once.yaml treats code 60/81 as a data error: {c}")

t.done()
