#!/usr/bin/env python3
"""ClickHouse unit contract checks (PRD S1-S4, S9, S10, X1) on the rendered chart.

Cases: default (1x2, generated TLS + users, NetworkPolicy, no backup), ha (2x2, cert-manager,
existing users Secret, interserver TLS, backup with a credentials Secret) and
clickhouse-external (3x3, existing TLS + users Secrets, IAM backup, policy and migrations off).
"""
import base64, glob, os, re, sys
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lib
from lib import dig

t = lib.Checks()
DOCKER_METRICS_GRANTS = [g.strip() for g in re.findall(
    r"<query>(.*?)</query>",
    re.search(r"<users>.*?<sanzu_metrics>(.*?)</sanzu_metrics>",
              lib.repo_file("clickhouse/config/server/users.d/sanzu-users.xml").decode(), re.S).group(1))]
DOCKER_INGEST_GRANTS = [g.strip() for g in re.findall(
    r"<query>(.*?)</query>",
    re.search(r"<users>.*?<sanzu_ingest>(.*?)</sanzu_ingest>",
              lib.repo_file("clickhouse/config/server/users.d/sanzu-users.xml").decode(), re.S).group(1))]
INGEST_PROFILE = {
    "distributed_foreground_insert": 1,
    "async_insert": 0,
    "wait_for_async_insert": 1,
    "deduplicate_insert": "enable",
    "insert_deduplicate": 1,
    "async_insert_deduplicate": 1,
    "deduplicate_blocks_in_dependent_materialized_views": 1,
    # a row with a column the table lacks fails loudly instead of losing that value
    "input_format_skip_unknown_fields": 0,
}
DOCKER_INGEST_PROFILE = {el.tag: (el.text or "").strip() for el in ET.fromstring(
    lib.repo_file("clickhouse/config/server/users.d/sanzu-users.xml")).find("profiles/sanzu_ingest")}
RELEASE, NS = "sanzu", "sanzu"
CHI, CHK = "sanzu", "sanzu-keeper"
EXPECT = {
    # case: shards, replicas, tls source, users secret, backup creds secret (None = IAM), policy, migrations
    "default": dict(shards=1, replicas=2, tls="generated", users="sanzu-clickhouse-users",
                    backup=False, creds=None, policy=True, migrations=True, interserver=False),
    "ha": dict(shards=2, replicas=2, tls="cert-manager", users="sanzu-clickhouse-users-ext",
               backup=True, creds="sanzu-backup-s3", policy=True, migrations=True, interserver=True),
    "clickhouse-external": dict(shards=3, replicas=3, tls="existing", users="my-ch-users",
                                backup=True, creds=None, policy=False, migrations=False, interserver=True),
}
SECRET_RE = re.compile(r"(?i)(password|secret|access[_-]?key)\s*[=:]\s*\S|--password|IDENTIFIED")


# System logs that the Altinity operator (0.27.4, pinned in tests/helm_kind.sh) defines with an
# <engine> in its own config.d/01-clickhouse-0{3,4,5}-*.xml. A chart entry for one of these merges
# with the operator's unless it has replace="1".
# opentelemetry_span_log: ClickHouse's own config.xml defines it with an <engine>.
OPERATOR_ENGINE_LOGS = {"query_log", "part_log", "trace_log", "opentelemetry_span_log"}
QUERY_TEXT_LOGS = {"query_log", "query_thread_log", "query_views_log"}


def log_ttl_days(el):
    """Days of a system-log entry's TTL, from <ttl> or from the TTL clause of <engine>; None if none."""
    text = (el.findtext("ttl") or "") + " " + (el.findtext("engine") or "")
    m = re.search(r"\b(?:event|finish)_date \+ INTERVAL (\d+) DAY DELETE\b", text)
    return int(m.group(1)) if m else None


def docker_system_logs():
    root = ET.fromstring(lib.repo_file("clickhouse/config/server/config.d/sanzu.xml").decode())
    return {el.tag: el for el in root if el.tag.endswith("_log")}


def check_system_log_merge(case, name, body):
    """A chart config file must not give any system log both <engine> and <ttl> after merging."""
    try:
        root = ET.fromstring(body)
    except ET.ParseError as err:
        t.fail(f"{case}: {name} is not XML: {err}")
        return
    for el in root:
        if el.find("ttl") is None:
            continue
        t.ok(el.find("engine") is None, f"{case}: {name}: <{el.tag}> has both <engine> and <ttl>")
        t.ok(el.tag not in OPERATOR_ENGINE_LOGS or el.get("replace") == "1",
             f"{case}: {name}: <{el.tag}> <ttl> merges with the operator's <engine> "
             f"(use replace=\"1\" and put the TTL inside <engine>)")


def by_kind(docs, kind):
    return [d for d in docs if d.get("kind") == kind]


def mine(docs, kind, component):
    return [d for d in by_kind(docs, kind)
            if dig(d, "metadata", "labels", "app.kubernetes.io/component") == component]


def users_secret_ref(env, name):
    for e in env or []:
        if e.get("name") == name:
            return dig(e, "valueFrom", "secretKeyRef")
    return None


def check_no_secret_literals(case, obj, where):
    """No password/secret value in a Job/CronJob command, args or plain env value."""
    for c in dig(obj, "containers", default=[]) or []:
        for s in (c.get("command") or []) + (c.get("args") or []):
            t.ok(not SECRET_RE.search(s), f"{case}: {where} command/args carry a credential: {s[:80]!r}")
        for e in c.get("env") or []:
            if re.search(r"(?i)password|secret|access_key", e["name"]):
                t.ok("value" not in e and "valueFrom" in e,
                     f"{case}: {where} env {e['name']} must come from a Secret, not a literal")


def client_tls_mounts(case, pod, where):
    vols = {v["name"]: v for v in pod.get("volumes", [])}
    cfg = dig(vols, "client-config", "configMap", "name")
    t.eq(cfg, f"{RELEASE}-clickhouse-client", f"{case}: {where} mounts the client TLS ConfigMap")
    t.eq(dig(vols, "clickhouse-ca", "secret", "secretName"), tls_secret(case),
         f"{case}: {where} mounts the CA from the TLS Secret")
    mounts = {m["mountPath"]: m["name"] for m in pod["containers"][0].get("volumeMounts", [])}
    t.eq(mounts.get("/etc/clickhouse-client/config.d"), "client-config", f"{case}: {where} client config.d mount")
    t.eq(mounts.get("/etc/clickhouse-client/tls"), "clickhouse-ca", f"{case}: {where} CA mount")


def tls_secret(case):
    return "my-ch-tls" if EXPECT[case]["tls"] == "existing" else "sanzu-clickhouse-tls"


def replica_hosts(e):
    return [f"chi-{CHI}-sanzu-{s}-{r}" for s in range(e["shards"]) for r in range(e["replicas"])]


for case, e in EXPECT.items():
    if case not in t.cases():
        t.fail(f"values case {case} was not rendered")
        continue
    docs = t.load(case)

    # ---------------------------------------------------------------- Keeper
    chk = t.one(docs, "ClickHouseKeeperInstallation", CHK)
    t.eq(chk.get("apiVersion"), "clickhouse-keeper.altinity.com/v1", f"{case}: CHK apiVersion")
    t.eq(dig(chk, "spec", "configuration", "clusters", 0, "layout", "replicasCount"), 3, f"{case}: Keeper replicas")
    kpod = dig(chk, "spec", "templates", "podTemplates", 0, "spec", default={})
    t.eq(dig(kpod, "containers", 0, "image"), "clickhouse/clickhouse-keeper:26.8.55.16", f"{case}: Keeper image")
    t.ok(dig(kpod, "containers", 0, "resources", "requests"), f"{case}: Keeper resources")
    t.ok(dig(kpod, "affinity", "podAntiAffinity", "preferredDuringSchedulingIgnoredDuringExecution"),
         f"{case}: Keeper preferred anti-affinity")
    t.ok(not dig(kpod, "affinity", "podAntiAffinity", "requiredDuringSchedulingIgnoredDuringExecution"),
         f"{case}: Keeper has no hard anti-affinity")
    t.eq(dig(chk, "spec", "templates", "volumeClaimTemplates", 0, "spec", "resources", "requests", "storage"),
         "10Gi", f"{case}: Keeper PVC size")

    # ---------------------------------------------------------------- CHI
    chi = t.one(docs, "ClickHouseInstallation", CHI)
    t.eq(chi.get("apiVersion"), "clickhouse.altinity.com/v1", f"{case}: CHI apiVersion")
    conf = dig(chi, "spec", "configuration", default={})
    cl = dig(conf, "clusters", 0, default={})
    t.eq(len(conf.get("clusters", [])), 1, f"{case}: one cluster")
    t.eq(cl.get("name"), "sanzu", f"{case}: cluster name")
    t.eq(dig(cl, "layout", "shardsCount"), e["shards"], f"{case}: shardsCount")
    t.eq(dig(cl, "layout", "replicasCount"), e["replicas"], f"{case}: replicasCount")
    t.eq(str(cl.get("secure")).lower(), "yes", f"{case}: cluster secure (remote_servers on 9440 TLS)")
    t.eq(str(dig(cl, "secret", "auto")).lower(), "true", f"{case}: cluster secret auto (keeps initial user)")
    t.eq(dig(conf, "zookeeper", "nodes"), [{"host": f"keeper-{CHK}", "port": 2181}],
         f"{case}: zookeeper = the CHK client Service")
    settings = conf.get("settings", {})
    t.eq(settings.get("https_port"), 8443, f"{case}: https_port")
    t.eq(settings.get("tcp_port_secure"), 9440, f"{case}: tcp_port_secure")
    t.eq(settings.get("interserver_https_port"), 9010 if e["interserver"] else None, f"{case}: interserver_https_port")
    if case == "clickhouse-external":
        t.eq(settings.get("max_concurrent_queries"), 200, f"{case}: clickhouse.settings merged")
    files = conf.get("files", {})
    tlsx = files.get("config.d/sanzu-tls.xml", "")
    for p in ("tls.crt", "tls.key", "ca.crt"):
        t.ok(f"/etc/clickhouse-server/tls/{p}" in tlsx, f"{case}: openSSL config references {p}")
    t.ok("<verificationMode>strict</verificationMode>" in tlsx, f"{case}: replicas verify each other's certs")
    prom = files.get("config.d/sanzu-prometheus.xml", "")
    docker_prom = re.search(r"<prometheus>.*?</prometheus>",
                            lib.repo_file("clickhouse/config/server/config.d/sanzu.xml").decode(), re.S).group(0)
    t.ok(re.sub(r"\s+", "", docker_prom) in re.sub(r"\s+", "", prom),
         f"{case}: Prometheus endpoint matches the Docker config (9363 /metrics)")

    # users, grants, profiles
    users = conf.get("users", {})
    for user, key in (("sanzu_admin", "admin-password"), ("sanzu_ingest", "ingest-password"),
                      ("grafana", "grafana-password"), ("grafana_forensics", "forensics-password"),
                      ("sanzu_metrics", "metrics-password")):
        t.eq(dig(users, f"{user}/password", "valueFrom", "secretKeyRef"), {"name": e["users"], "key": key},
             f"{case}: {user} password from Secret")
        t.eq(users.get(f"{user}/networks/ip"), ["::/0"], f"{case}: {user} networks")
    t.eq(users.get("sanzu_admin/grants/query"), ["GRANT ALL ON *.* WITH GRANT OPTION"], f"{case}: admin grants")
    igrants = users.get("sanzu_ingest/grants/query") or []
    t.eq(igrants, DOCKER_INGEST_GRANTS, f"{case}: ingest grants = Docker's")
    t.ok("REVOKE INSERT, ALTER, TRUNCATE, DROP ON sanzu.sink_generation" in igrants and igrants.index("REVOKE INSERT, ALTER, TRUNCATE, DROP ON sanzu.sink_generation") > igrants.index("GRANT INSERT, SELECT ON sanzu.*"),
         f"{case}: sanzu_ingest cannot write sanzu.sink_generation (the REVOKE comes after the GRANT)")
    t.eq(sorted(igrants), sorted([
        "GRANT INSERT, SELECT ON sanzu.*", "REVOKE INSERT, ALTER, TRUNCATE, DROP ON sanzu.sink_generation", "GRANT REMOTE ON *.*", "GRANT SELECT ON system.clusters", "GRANT SELECT ON system.macros",
        "GRANT SELECT ON system.merge_tree_settings", "GRANT SELECT ON system.parts", "GRANT SELECT ON system.replicas",
        "GRANT SELECT ON system.replication_queue", "GRANT SELECT ON system.zookeeper",
        "GRANT SHOW COLUMNS ON system.part_log", "GRANT SHOW COLUMNS ON system.query_log",
        "GRANT SELECT(database, table, partition_id, part_name, event_type, error, rows, query_id, event_date, event_time, merged_from) ON system.part_log",
        "GRANT SELECT(query_id, initial_query_id, type, event_date, event_time, Settings) ON system.query_log"]),
         f"{case}: ingest grants: sanzu.* plus REMOTE, the system tables of the exactly-once sink and the heal's columns of part_log/query_log")
    t.eq(users.get("sanzu_ingest/profile"), "sanzu_ingest", f"{case}: ingest profile")
    t.eq(users.get("grafana/grants/query"), ["GRANT SELECT ON sanzu.*"], f"{case}: grafana grants")
    t.eq(users.get("grafana/profile"), "grafana", f"{case}: grafana profile")
    t.eq(users.get("grafana_forensics/grants/query"), ["GRANT SELECT ON sanzu.*"], f"{case}: forensics grants")
    t.eq(users.get("grafana_forensics/profile"), "forensics", f"{case}: forensics profile")
    # Prometheus' scrapes have their own user that cannot read raw flows (security Blocker 4):
    # system.parts for clickhouse-tables, and only the rollup columns the clickhouse-exporters
    # query reads. Same grants as the Docker users.d file.
    mgrants = users.get("sanzu_metrics/grants/query") or []
    t.eq(mgrants, DOCKER_METRICS_GRANTS, f"{case}: sanzu_metrics grants = Docker's")
    t.eq(mgrants[:2], ["GRANT SELECT ON system.parts", "GRANT SHOW TABLES ON sanzu.*"],
         f"{case}: sanzu_metrics grants system.parts + SHOW TABLES")
    t.ok("GRANT SELECT ON sanzu.rollup_reconcile" in mgrants, f"{case}: sanzu_metrics reads the reconciliation results")
    t.ok("GRANT SELECT ON sanzu.distinct_reconcile" in mgrants, f"{case}: sanzu_metrics reads the sketch reconciliation results")
    t.ok("GRANT SELECT ON sanzu.provenance_check" in mgrants, f"{case}: sanzu_metrics reads the provenance check results")
    t.ok("GRANT SELECT ON sanzu.provenance_cross_shard" in mgrants, f"{case}: sanzu_metrics reads the results of the provenance check over all shards")
    for g in mgrants[2:]:
        if g in ("GRANT SELECT ON sanzu.rollup_reconcile", "GRANT SELECT ON sanzu.distinct_reconcile", "GRANT SELECT ON sanzu.provenance_check",
                 "GRANT SELECT ON sanzu.provenance_cross_shard"):
            continue
        t.ok(re.fullmatch(r"GRANT SELECT\([a-z_, ]+\) ON sanzu\.flows_1[mh](_local)?", g),
             f"{case}: sanzu_metrics flow grant is column-scoped on a rollup: {g}")
    t.ok(not any(re.search(r"sanzu\.(\*|flows(_local)?\b(?!_))", g) and "SHOW TABLES" not in g for g in mgrants),
         f"{case}: sanzu_metrics has no grant on raw flows or sanzu.*")
    t.eq(users.get("sanzu_metrics/profile"), "sanzu_metrics", f"{case}: sanzu_metrics profile")
    for u in ("sanzu_admin", "sanzu_ingest", "grafana", "grafana_forensics", "sanzu_metrics"):
        # ClickHouse refuses other access settings next to <grants> and would not start.
        for k in users:
            if k.startswith(u + "/") and k.split("/")[1] in (
                    "access_management", "named_collection_control", "allow_databases", "databases"):
                t.fail(f"{case}: {k} cannot be combined with grants")
    t.ok(not any(k.startswith("default/") for k in users), f"{case}: operator's default user left alone")
    prof = conf.get("profiles", {})
    # Insert semantics (docs/benchmarks/insert-faults.md): each one pinned, same as the Docker file.
    for k, want in INGEST_PROFILE.items():
        t.eq(prof.get(f"sanzu_ingest/{k}"), want, f"{case}: ingest {k}={want}")
    t.eq({k.split("/", 1)[1]: str(v) for k, v in prof.items() if k.startswith("sanzu_ingest/")},
         DOCKER_INGEST_PROFILE, f"{case}: sanzu_ingest profile = Docker's")
    t.eq(prof.get("grafana/readonly"), 2, f"{case}: grafana readonly=2")
    t.eq(prof.get("sanzu_metrics/readonly"), 1, f"{case}: sanzu_metrics readonly=1")
    for k, want in (("max_execution_time", 120), ("max_memory_usage", 4000000000)):
        t.eq(prof.get(f"grafana/{k}"), want, f"{case}: grafana {k}")
        t.eq(prof.get(f"grafana/constraints/{k}/max"), want, f"{case}: grafana {k} capped by a constraint")
    # Every system log expires: the query-text ones with raw flows (queryLogTTLDays 15), the others
    # after systemLogTTLDays (7); the same set of logs as the Docker config, which has the same days.
    slog = files.get("config.d/sanzu-system-logs.xml", "")
    try:
        sroot = ET.fromstring(slog)
    except ET.ParseError as err:
        t.fail(f"{case}: config.d/sanzu-system-logs.xml is not XML: {err}")
        sroot = ET.Element("clickhouse")
    helm_logs = {el.tag: el for el in sroot}
    docker_logs = docker_system_logs()
    t.eq(sorted(helm_logs), sorted(docker_logs), f"{case}: the chart sets a TTL on the same system logs as Docker")
    t.ok(len(helm_logs) >= 23, f"{case}: every system log ClickHouse 26.8 enables ({len(helm_logs)} of 23)")
    for name, el in sorted(helm_logs.items()):
        want = 15 if name in QUERY_TEXT_LOGS else 7
        t.eq(log_ttl_days(el), want, f"{case}: system.{name} TTL days")
        t.eq(log_ttl_days(docker_logs.get(name, ET.Element(name))), want, f"Docker config: system.{name} TTL days")
        t.ok(name not in OPERATOR_ENGINE_LOGS or (el.get("replace") == "1" and el.find("ttl") is None),
             f"{case}: {name} replaces the entry that has an <engine> and puts the TTL inside it")
    # The server log: information, bounded files (the operator's default is debug, 10 x 1000M);
    # text_log at the same level (ClickHouse's default for it is trace).
    try:
        lroot = ET.fromstring(files.get("config.d/sanzu-logger.xml", ""))
    except ET.ParseError as err:
        t.fail(f"{case}: config.d/sanzu-logger.xml is not XML: {err}")
        lroot = ET.Element("clickhouse")
    t.eq(lroot.findtext("logger/level"), "information", f"{case}: ClickHouse logger level")
    t.eq(lroot.findtext("logger/size"), "100M", f"{case}: ClickHouse log file size")
    t.eq(lroot.findtext("logger/count"), "5", f"{case}: ClickHouse log files kept")
    t.eq(sroot.findtext("text_log/level"), "information", f"{case}: system.text_log level = logger level")
    # No chart system-log entry may end up with both <engine> and <ttl> once merged with the
    # operator's own config.d files (ClickHouse exits with BAD_ARGUMENTS, code 36).
    for name, body in files.items():
        if name.endswith(".xml"):
            check_system_log_merge(case, name, body)
    t.ok(not any(isinstance(v, str) and len(v) >= 16 and k.endswith("password") for k, v in users.items()),
         f"{case}: no literal password in the CHI")

    # pod template
    pod = dig(chi, "spec", "templates", "podTemplates", 0, "spec", default={})
    c = dig(pod, "containers", 0, default={})
    t.eq(c.get("name"), "clickhouse", f"{case}: CH container name")
    t.eq(c.get("image"), "clickhouse/clickhouse-server:26.8.55.16", f"{case}: CH image")
    ports = {p["containerPort"] for p in c.get("ports", [])}
    for p in (8123, 9000, 9009, 8443, 9440, 9363):
        t.ok(p in ports, f"{case}: container port {p}")
    t.ok(c.get("resources", {}).get("requests"), f"{case}: CH resources")
    t.ok(dig(pod, "affinity", "podAntiAffinity", "preferredDuringSchedulingIgnoredDuringExecution"),
         f"{case}: CH preferred anti-affinity")
    t.ok(not dig(pod, "affinity", "podAntiAffinity", "requiredDuringSchedulingIgnoredDuringExecution"),
         f"{case}: CH has no hard anti-affinity")
    vols = {v["name"]: v for v in pod.get("volumes", [])}
    t.eq(dig(vols, "tls", "secret", "secretName"), tls_secret(case), f"{case}: CH mounts the TLS Secret")
    t.eq(dig(chi, "spec", "templates", "volumeClaimTemplates", 0, "spec", "resources", "requests", "storage"),
         "500Gi", f"{case}: CH PVC size")
    svc = dig(chi, "spec", "templates", "serviceTemplates", 0, default={})
    t.eq(svc.get("generateName"), f"clickhouse-{CHI}", f"{case}: client Service name = sanzu.clickhouseHost")
    t.eq(sorted(p["port"] for p in dig(svc, "spec", "ports", default=[])), [8443, 9440],
         f"{case}: client Service exposes TLS ports only")

    # ---------------------------------------------------------------- TLS Secret / Certificate
    certs = by_kind(docs, "Certificate")
    tls_secrets = [d for d in by_kind(docs, "Secret") if d["metadata"]["name"] == "sanzu-clickhouse-tls"]
    want_names = {f"clickhouse-{CHI}.{NS}.svc", f"*.{NS}.svc", f"*.{NS}.svc.cluster.local", *replica_hosts(e)}
    if e["tls"] == "generated":
        t.eq(len(certs), 0, f"{case}: no Certificate")
        if t.eq(len(tls_secrets), 1, f"{case}: generated TLS Secret"):
            data = tls_secrets[0].get("data", {})
            t.eq(sorted(data), ["ca.crt", "tls.crt", "tls.key"], f"{case}: TLS Secret keys")
            pem = base64.b64decode(data.get("tls.crt", "")).decode()
            t.ok("BEGIN CERTIFICATE" in pem, f"{case}: tls.crt is a PEM certificate")
        t.eq(len([d for d in by_kind(docs, "Secret") if d["metadata"]["name"] == "sanzu-clickhouse-ca"]), 1,
             f"{case}: CA Secret kept for re-issuing")
    elif e["tls"] == "cert-manager":
        t.eq(len(tls_secrets), 0, f"{case}: no generated TLS Secret with cert-manager")
        if t.eq(len(certs), 1, f"{case}: one cert-manager Certificate"):
            cs = certs[0]["spec"]
            t.eq(cs.get("secretName"), "sanzu-clickhouse-tls", f"{case}: Certificate secretName")
            t.eq(cs.get("issuerRef"), {"kind": "ClusterIssuer", "name": "internal-ca"}, f"{case}: issuerRef")
            missing = want_names - set(cs.get("dnsNames", []))
            t.ok(not missing, f"{case}: Certificate dnsNames missing {sorted(missing)}")
    else:
        t.eq(len(certs) + len(tls_secrets), 0, f"{case}: existingSecret renders no TLS objects")

    # ---------------------------------------------------------------- users Secret
    us = [d for d in by_kind(docs, "Secret") if d["metadata"]["name"] == "sanzu-clickhouse-users"]
    if e["users"] == "sanzu-clickhouse-users":
        if t.eq(len(us), 1, f"{case}: users Secret"):
            t.eq(sorted(us[0].get("data", {})), ["admin-password", "forensics-password", "grafana-password", "ingest-password",
                                                  "metrics-password"],
                 f"{case}: users Secret keys")
    else:
        t.eq(len(us), 0, f"{case}: no users Secret with existingSecret")

    # ---------------------------------------------------------------- NetworkPolicy
    nps = {d["metadata"]["name"]: d for d in by_kind(docs, "NetworkPolicy")}
    if e["policy"]:
        np = nps.get("sanzu-clickhouse")
        if t.ok(np, f"{case}: ClickHouse NetworkPolicy exists"):
            t.eq(dig(np, "spec", "podSelector", "matchLabels"), {"clickhouse.altinity.com/chi": CHI},
                 f"{case}: policy selects CHI pods")
            plain, tls_open = None, None
            for rule in np["spec"]["ingress"]:
                pts = {p["port"] for p in rule.get("ports", [])}
                if 9000 in pts:
                    plain = rule
                if 9440 in pts:
                    tls_open = rule
            if t.ok(plain, f"{case}: plaintext rule"):
                t.ok({8123, 9000, 9009} <= {p["port"] for p in plain["ports"]}, f"{case}: 8123/9000/9009 restricted")
                t.ok(plain.get("from"), f"{case}: plaintext ports have a source restriction")
                srcs = plain.get("from", [])
                t.ok({"podSelector": {"matchLabels": {"clickhouse.altinity.com/chi": CHI}}} in srcs,
                     f"{case}: plaintext allowed from CH pods")
                t.ok({"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}} in srcs,
                     f"{case}: plaintext allowed from the operator namespace")
                t.ok(not ({8443, 9440} & {p["port"] for p in plain["ports"]}), f"{case}: TLS ports not in plaintext rule")
            if t.ok(tls_open, f"{case}: TLS rule"):
                t.ok("from" not in tls_open, f"{case}: 8443/9440 open to every client")
        t.ok("sanzu-keeper" in nps, f"{case}: Keeper NetworkPolicy exists")
    else:
        t.eq(len(nps), 0, f"{case}: NetworkPolicies off")

    # ---------------------------------------------------------------- client TLS config
    cc = t.one(docs, "ConfigMap", "sanzu-clickhouse-client")
    x = dig(cc, "data", "sanzu-tls.xml", default="")
    t.ok(x.lstrip().startswith("<config>"), f"{case}: client config root is <config> (clickhouse-client ignores <clickhouse> in config.d)")
    t.ok("<secure>true</secure>" in x, f"{case}: client config secure")
    t.ok("<caConfig>/etc/clickhouse-client/tls/ca.crt</caConfig>" in x, f"{case}: client CA")
    t.ok("<verificationMode>strict</verificationMode>" in x, f"{case}: client strict verification")

    # ---------------------------------------------------------------- migrations
    jobs = mine(docs, "Job", "migrations")
    cms = [d for d in mine(docs, "ConfigMap", "migrations")]
    if e["migrations"]:
        if t.eq(len(jobs), 1, f"{case}: one migrations Job") and t.eq(len(cms), 1, f"{case}: migrations ConfigMap"):
            job, cm = jobs[0], cms[0]
            ann = job["metadata"].get("annotations", {})
            t.eq(ann.get("helm.sh/hook"), "post-install,pre-upgrade", f"{case}: hook")
            t.eq(ann.get("helm.sh/hook-delete-policy"), "before-hook-creation", f"{case}: hook delete policy")
            t.eq(ann.get("helm.sh/hook-weight"), "0", f"{case}: hook weight")
            t.eq(dig(job, "spec", "backoffLimit"), 3, f"{case}: backoffLimit")
            data = cm.get("data", {})
            want = {"migrate.sh": "clickhouse/migrate.sh"}
            for p in sorted(glob.glob(os.path.join(lib.ROOT, "clickhouse/migrations/*.sql"))):
                want["migrations__" + os.path.basename(p)] = os.path.relpath(p, lib.ROOT)
            t.eq(sorted(data), sorted(want), f"{case}: migrations ConfigMap keys")
            for k, rel in want.items():
                t.ok(data.get(k, "").encode() == lib.repo_file(rel), f"{case}: {k} byte-identical to {rel}")
            pod = job["spec"]["template"]["spec"]
            c = pod["containers"][0]
            t.eq(c.get("command"), ["/bin/sh", "/clickhouse/migrate.sh"], f"{case}: Job runs migrate.sh unchanged")
            t.eq(c.get("image"), "clickhouse/clickhouse-server:26.8.55.16", f"{case}: Job image")
            env = {x["name"]: x for x in c.get("env", [])}
            t.eq(dig(env, "CLICKHOUSE_HOST", "value"), f"clickhouse-{CHI}.{NS}.svc", f"{case}: CLICKHOUSE_HOST")
            t.eq(dig(env, "CLICKHOUSE_PORT", "value"), "9440", f"{case}: CLICKHOUSE_PORT TLS")
            t.eq(dig(env, "CLICKHOUSE_USER", "value"), "sanzu_admin", f"{case}: CLICKHOUSE_USER")
            t.eq(users_secret_ref(c.get("env"), "CLICKHOUSE_PASSWORD"), {"name": e["users"], "key": "admin-password"},
                 f"{case}: CLICKHOUSE_PASSWORD from Secret")
            t.eq(dig(env, "MIGRATIONS_DIR", "value"), "/clickhouse/migrations", f"{case}: MIGRATIONS_DIR")
            t.eq(dig(env, "CLUSTER", "value"), "sanzu", f"{case}: CLUSTER")
            t.eq(dig(env, "WAIT_TIMEOUT", "value"), "900", f"{case}: WAIT_TIMEOUT")
            mounts = {m["mountPath"]: m["name"] for m in c.get("volumeMounts", [])}
            t.eq(mounts.get("/clickhouse"), "migrations", f"{case}: migrations mounted at /clickhouse")
            mv = {v["name"]: v for v in pod["volumes"]}
            items = {i["key"]: i["path"] for i in dig(mv, "migrations", "configMap", "items", default=[])}
            t.eq(items, {k: k.replace("__", "/") for k in want}, f"{case}: migrations volume items")
            client_tls_mounts(case, pod, "migrations Job")
            check_no_secret_literals(case, pod, "migrations Job")
    else:
        t.eq(len(jobs) + len(cms), 0, f"{case}: migrations off")

    # ---------------------------------------------------------------- backup
    cjs = by_kind(docs, "CronJob")
    if e["backup"]:
        if t.eq(len(cjs), 1, f"{case}: backup CronJob"):
            cj = cjs[0]
            t.eq(dig(cj, "spec", "schedule"), "30 2 * * *", f"{case}: backup schedule")
            t.eq(dig(cj, "spec", "successfulJobsHistoryLimit"), 3, f"{case}: success history")
            t.eq(dig(cj, "spec", "failedJobsHistoryLimit"), 3, f"{case}: failed history")
            pod = dig(cj, "spec", "jobTemplate", "spec", "template", "spec", default={})
            c = pod["containers"][0]
            script = " ".join(c.get("command", []) + c.get("args", []))
            q = re.search(r"BACKUP [^\"]*", script)
            if t.ok(q, f"{case}: backup query in the CronJob"):
                q = q.group(0)
                t.ok("TABLE sanzu.flows_5m_local" in q and "TABLE sanzu.flows_1h_local" in q,
                     f"{case}: backup names both tables: {q}")
                t.ok("ON CLUSTER '$CLUSTER'" in q, f"{case}: backup ON CLUSTER")
                t.ok("TO S3(sanzu_backup, '$dest')" in q, f"{case}: backup to the named collection")
            t.ok("set -eu" in script and "--secure" in script and "--port 9440" in script,
                 f"{case}: backup fails on error and uses TLS")
            env = {x["name"]: x for x in c.get("env", [])}
            t.eq(dig(env, "CLICKHOUSE_USER", "value"), "sanzu_admin", f"{case}: backup user")
            t.eq(users_secret_ref(c.get("env"), "CLICKHOUSE_PASSWORD"), {"name": e["users"], "key": "admin-password"},
                 f"{case}: backup password from Secret (read by clickhouse-client from env)")
            client_tls_mounts(case, pod, "backup CronJob")
            check_no_secret_literals(case, pod, "backup CronJob")
        nc = files.get("config.d/sanzu-backup.xml", "")
        t.ok("<sanzu_backup>" in nc, f"{case}: named collection sanzu_backup in the CHI")
        chenv = {x["name"]: x for x in dig(chi, "spec", "templates", "podTemplates", 0, "spec",
                                            "containers", 0, "env", default=[]) or []}
        if e["creds"]:
            t.ok('<access_key_id from_env="SANZU_BACKUP_ACCESS_KEY_ID"/>' in nc
                 and '<secret_access_key from_env="SANZU_BACKUP_SECRET_ACCESS_KEY"/>' in nc,
                 f"{case}: named collection credentials from env")
            t.eq(dig(chenv, "SANZU_BACKUP_ACCESS_KEY_ID", "valueFrom", "secretKeyRef"),
                 {"name": e["creds"], "key": "access-key-id"}, f"{case}: CH pod env access key from Secret")
            t.eq(dig(chenv, "SANZU_BACKUP_SECRET_ACCESS_KEY", "valueFrom", "secretKeyRef"),
                 {"name": e["creds"], "key": "secret-access-key"}, f"{case}: CH pod env secret key from Secret")
        else:
            t.ok("<use_environment_credentials>1</use_environment_credentials>" in nc and "from_env" not in nc,
                 f"{case}: named collection uses environment credentials")
            t.ok(not chenv, f"{case}: no backup env without a credentials Secret")
        if case == "clickhouse-external":
            t.ok("?a=1&amp;b=2</url>" in nc, f"{case}: endpoint XML-escaped")
    else:
        t.eq(len(cjs), 0, f"{case}: no CronJob when backup disabled")
        t.ok("config.d/sanzu-backup.xml" not in files, f"{case}: no named collection when backup disabled")

# Tiered raw storage (migration 0213) in every values case: the repo's storage.xml as it is, and a
# writable mount at the cold disk's path, on its own volume or a directory of the data volume.
STORAGE_XML = lib.repo_file("clickhouse/config/server/config.d/storage.xml")
sroot = ET.fromstring(STORAGE_XML)
COLD_PATH = (sroot.findtext("storage_configuration/disks/cold/path") or "").rstrip("/")
t.eq(COLD_PATH, "/var/lib/clickhouse-cold", "storage.xml: cold disk path the chart mounts")
t.ok(sroot.find("storage_configuration/policies/sanzu_tiered/volumes/cold") is not None,
     "storage.xml: policy sanzu_tiered with volume cold (the wait-cluster check asks for it)")
COLD_CASES = {"cold-storage": ("4Ti", "cold-hdd")}  # values cases with coldStorage.enabled
t.ok(set(COLD_CASES) <= set(t.cases()), f"values cases {sorted(COLD_CASES)} were rendered")
# Logger and system-log TTLs follow the values (clickhouse-logging case).
if "clickhouse-logging" in t.cases():
    chi = by_kind(t.load("clickhouse-logging"), "ClickHouseInstallation")[0]
    f = dig(chi, "spec", "configuration", "files", default={})
    sroot = ET.fromstring(f.get("config.d/sanzu-system-logs.xml", "<clickhouse/>"))
    lroot = ET.fromstring(f.get("config.d/sanzu-logger.xml", "<clickhouse/>"))
    for el in sroot:
        t.eq(log_ttl_days(el), 30 if el.tag in QUERY_TEXT_LOGS else 3, f"clickhouse-logging: system.{el.tag} TTL days")
    t.eq([lroot.findtext("logger/" + k) for k in ("level", "size", "count")], ["warning", "50M", "2"],
         "clickhouse-logging: logger level, size, count")
    t.eq(sroot.findtext("text_log/level"), "warning", "clickhouse-logging: text_log level")
else:
    t.fail("values case clickhouse-logging was not rendered")


for case in t.cases():
    for sub in ("", "upgrade/"):
        docs = t.load(sub + case)
        for chi in by_kind(docs, "ClickHouseInstallation"):
            where = f"[{sub}{case}]"
            got = dig(chi, "spec", "configuration", "files", "config.d/sanzu-storage.xml", default="")
            t.ok(got.encode() == STORAGE_XML, f"{where} config.d/sanzu-storage.xml byte-identical to the repo file")
            pod = dig(chi, "spec", "templates", "podTemplates", 0, "spec", default={})
            mounts = {m["mountPath"]: m for m in dig(pod, "containers", 0, "volumeMounts", default=[])}
            claims = {v["name"]: v["spec"] for v in dig(chi, "spec", "templates", "volumeClaimTemplates", default=[])}
            # Must be explicit: the operator skips its own mount once `data` is mounted elsewhere.
            t.eq(mounts.get("/var/lib/clickhouse"), {"name": "data", "mountPath": "/var/lib/clickhouse"},
                 f"{where} data volume mounted at the data directory")
            cold = mounts.get(COLD_PATH)
            if case in COLD_CASES:
                size, cls = COLD_CASES[case]
                t.eq(cold, {"name": "cold", "mountPath": COLD_PATH}, f"{where} cold volume mounted")
                t.eq(sorted(claims), ["cold", "data"], f"{where} volume claim templates")
                t.eq(dig(claims, "cold", "resources", "requests", "storage"), size, f"{where} cold size")
                t.eq(dig(claims, "cold", "storageClassName"), cls, f"{where} cold storageClass")
                t.eq(dig(claims, "cold", "accessModes"), ["ReadWriteOnce"], f"{where} cold accessModes")
                t.ok("storageClassName" not in claims.get("data", {}), f"{where} cold class does not reach data")
            else:
                t.eq(cold, {"name": "data", "mountPath": COLD_PATH, "subPath": "sanzu-cold"},
                     f"{where} cold path is a directory of the data volume")
                t.eq(sorted(claims), ["data"], f"{where} no second volume")
            # Writable by the ClickHouse user: kubelet gives the volumes to fsGroup.
            sc = pod.get("securityContext", {})
            t.eq((sc.get("runAsUser"), sc.get("runAsGroup"), sc.get("fsGroup")), (101, 101, 101),
                 f"{where} CH pod user and fsGroup")
        for job in mine(docs, "Job", "migrations"):
            inits = dig(job, "spec", "template", "spec", "initContainers", default=[])
            script = " ".join(c["command"][-1] for c in inits if c.get("name") == "wait-cluster")
            t.ok("policy_name = 'sanzu_tiered'" in script and '[ "$p" = 1 ]' in script,
                 f"[{sub}{case}] wait-cluster waits for the storage policy that 0213 needs")

# Query lanes (T14): both profiles hold the same settings and constraints as Docker's users.d file,
# with the chart's own limits; the server query cache the same keys as Docker's config.d.
def flatten(el, prefix=""):
    """XML profile -> {"constraints/max_threads/min": "1", ...}; a <readonly/> constraint -> "1"."""
    out = {}
    for child in el:
        key = prefix + child.tag
        if len(child):
            out.update(flatten(child, key + "/"))
        else:
            out[key] = (child.text or "").strip() or "1"
    return out


DOCKER_USERS = ET.fromstring(lib.repo_file("clickhouse/config/server/users.d/sanzu-users.xml"))
DOCKER_CACHE = flatten(ET.fromstring(lib.repo_file("clickhouse/config/server/config.d/sanzu.xml")).find("query_cache"))


def lane_overrides(g_time, g_mem, f_time, f_mem, f_user_mem, f_threads, f_queries, f_priority):
    """The settings that come from values, per profile; every other one must equal Docker's."""
    both = lambda k, v, lo="constraints/%s/max": {k: v, lo % k: v}
    return {
        "grafana": {**both("max_execution_time", g_time), **both("max_memory_usage", g_mem)},
        "forensics": {**both("max_execution_time", f_time), **both("max_memory_usage", f_mem),
                      **both("max_memory_usage_for_user", f_user_mem),
                      **both("max_threads", f_threads), **both("max_concurrent_queries_for_user", f_queries),
                      **both("priority", f_priority, "constraints/%s/min"),
                      "max_bytes_before_external_group_by": f_mem // 2,
                      "max_bytes_before_external_sort": f_mem // 2},
    }


DEFAULT_LANES = (lane_overrides(120, 4000000000, 600, 2000000000, 4000000000, 4, 4, 10), (536870912, 1024, 8388608, 1000000))
LANES = {"query-lanes": (lane_overrides(90, 8000000000, 300, 6000000001, 12000000000, 8, 2, 20), (1073741824, 2048, 16777216, 2000000))}
CACHE_KEYS = ("max_size_in_bytes", "max_entries", "max_entry_size_in_bytes", "max_entry_size_in_rows")
t.ok(set(LANES) <= set(t.cases()), f"values cases {sorted(LANES)} were rendered")
for case in t.cases():
    overrides, cache = LANES.get(case, DEFAULT_LANES)
    for chi in by_kind(t.load(case), "ClickHouseInstallation"):
        prof = dig(chi, "spec", "configuration", "profiles", default={})
        for name, mine_ in overrides.items():
            want = flatten(DOCKER_USERS.find(f"profiles/{name}"))
            t.ok(set(mine_) <= set(want), f"{name}: Docker's profile lacks {sorted(set(mine_) - set(want))}")
            want.update({k: str(v) for k, v in mine_.items()})
            got = {k.split("/", 1)[1]: str(v) for k, v in prof.items() if k.startswith(name + "/")}
            t.eq(got, want, f"[{case}] profile {name} = Docker's with the chart's limits")
        body = dig(chi, "spec", "configuration", "files", "config.d/sanzu-query-cache.xml", default="<clickhouse/>")
        section = ET.fromstring(body).find("query_cache")
        got = flatten(section) if section is not None else {}
        t.eq(sorted(got), sorted(DOCKER_CACHE), f"[{case}] query_cache has the same settings as Docker's")
        t.eq(got, {k: str(v) for k, v in zip(CACHE_KEYS, cache)}, f"[{case}] query_cache sizes")

# Migrations wait until every replica sees the whole cluster (race found by make helm-kind).
for case, want in (("default", 2), ("ha", 4)):
    job = t.one(t.load(case), "Job", "sanzu-clickhouse-migrate")
    inits = dig(job, "spec", "template", "spec", "initContainers", default=[])
    w = [c for c in inits if c.get("name") == "wait-cluster"]
    if t.ok(len(w) == 1, f"[{case}] migrate Job has a wait-cluster init container"):
        env = {e["name"]: e.get("value") for e in w[0].get("env", [])}
        t.eq(len(env.get("HOSTS", "").split()), want, f"[{case}] wait-cluster checks every replica")
        t.ok(f"want={want}" in w[0]["command"][-1], f"[{case}] wait-cluster wants {want} hosts")

# Placement knob (H10): clickhouse.antiAffinity / keeper.antiAffinity = required renders a hard term on the
# topologyKey and no soft one; the default (preferred, hostname) is asserted per EXPECT case above.
PL = "clickhouse-placement-required"
if t.ok(PL in t.cases(), f"values case {PL} was rendered"):
    pdocs = t.load(PL)
    for kind, name, label, lval, topo, shape in (
            ("ClickHouseInstallation", CHI, "clickhouse.altinity.com/chi", CHI, "kubernetes.io/hostname", "CH"),
            ("ClickHouseKeeperInstallation", CHK, "clickhouse-keeper.altinity.com/chk", CHK,
             "topology.kubernetes.io/zone", "Keeper")):
        o = t.one(pdocs, kind, name)
        aff = dig(o, "spec", "templates", "podTemplates", 0, "spec", "affinity", "podAntiAffinity", default={})
        t.eq(aff.get("requiredDuringSchedulingIgnoredDuringExecution"),
             [{"topologyKey": topo, "labelSelector": {"matchLabels": {label: lval}}}],
             f"{PL}: {shape} hard anti-affinity on {topo}")
        t.ok("preferredDuringSchedulingIgnoredDuringExecution" not in aff, f"{PL}: {shape} has no soft anti-affinity")

t.done()
