#!/usr/bin/env python3
"""Ingest unit (goflow2 collector + Redpanda Connect) contract checks on the rendered chart."""
import glob, os
import lib
from lib import dig

t = lib.Checks()
REL = "sanzu"
NS = "sanzu"
BOOTSTRAP = f"{REL}-kafka-kafka-bootstrap.{NS}.svc:9093"
KAFKA_CA = f"{REL}-kafka-cluster-ca-cert"
EXPECT_REPLICAS = {"default": (3, 3), "ha": (4, 6)}
AT_LEAST_ONCE = {"at-least-once"}  # cases rendered with connect.delivery at-least-once; every other case is exactly-once (the default)


def container(dep, name):
    for c in dig(dep, "spec", "template", "spec", "containers", default=[]):
        if c.get("name") == name:
            return c
    t.fail(f"{dep.get('metadata', {}).get('name')}: no container {name}")
    return {}


def envmap(c):
    return {e["name"]: e for e in c.get("env", [])}


def volume(dep, name):
    for v in dig(dep, "spec", "template", "spec", "volumes", default=[]):
        if v.get("name") == name:
            return v
    t.fail(f"{dep.get('metadata', {}).get('name')}: no volume {name}")
    return {}


def mount(c, name):
    return [m for m in c.get("volumeMounts", []) if m.get("name") == name]


def cm_bytes(cm, key):
    import base64
    if key in cm.get("data", {}):
        return cm["data"][key].encode()
    if key in cm.get("binaryData", {}):
        return base64.b64decode(cm["binaryData"][key])
    return None


def check_spread_pdb(docs, case, comp, dep):
    tsc = dig(dep, "spec", "template", "spec", "topologySpreadConstraints", default=[])
    t.ok(any(c.get("topologyKey") == "kubernetes.io/hostname" and c.get("whenUnsatisfiable") == "ScheduleAnyway"
             and dig(c, "labelSelector", "matchLabels", "app.kubernetes.io/component") == comp for c in tsc),
         f"{case}: {comp} hostname topologySpread ScheduleAnyway")
    t.ok(not dig(dep, "spec", "template", "spec", "affinity", "podAntiAffinity",
                 "requiredDuringSchedulingIgnoredDuringExecution"), f"{case}: {comp} no hard anti-affinity")
    pdb = t.one(docs, "PodDisruptionBudget", f"{REL}-{comp}")
    t.eq(dig(pdb, "spec", "maxUnavailable"), 1, f"{case}: {comp} PDB maxUnavailable")
    t.eq(dig(pdb, "spec", "selector", "matchLabels"), dig(dep, "spec", "selector", "matchLabels"),
         f"{case}: {comp} PDB selector")
    t.ok(dig(dep, "spec", "template", "metadata", "annotations", default={}), f"{case}: {comp} checksum annotation")
    for k, val in dig(dep, "spec", "template", "metadata", "annotations", default={}).items():
        t.ok(k.startswith("checksum/") and len(val) == 64, f"{case}: {comp} annotation {k} is a sha256")


def check_udp_metrics(case, dep, enabled):
    """goflow2.udpMetrics: node-exporter sidecar sharing the pod's network namespace (PRD M4)."""
    spec = dig(dep, "spec", "template", "spec", default={})
    names = [c.get("name") for c in spec.get("containers", [])]
    if not enabled:
        t.eq(names, ["goflow2"], f"{case}: no udp-metrics sidecar when disabled")
        return
    t.eq(names, ["goflow2", "udp-metrics"], f"{case}: goflow2 pod containers")
    t.ok(not spec.get("hostNetwork"), f"{case}: sidecar reads the pod's netns, not the node's")
    c = container(dep, "udp-metrics")
    t.eq(c.get("image"), "prom/node-exporter:v1.13.1", f"{case}: udp-metrics image")
    t.eq(c.get("args"), ["--collector.disable-defaults", "--collector.netstat",
                         "--collector.netstat.fields=^Udp6?_(InDatagrams|InErrors|RcvbufErrors|NoPorts)$",
                         "--collector.udp_queues", "--web.disable-exporter-metrics",
                         "--web.listen-address=:9100"], f"{case}: udp-metrics args")
    docker = lib.repo_file("deploy/docker/collector.yaml").decode()
    t.ok(f"image: {c.get('image')}\n" in docker, f"{case}: udp-metrics image matches Docker")
    for a in c.get("args", []):  # compose writes a literal $ as $$
        t.ok(f"- {a.replace('$', '$$')}\n" in docker, f"{case}: udp-metrics arg {a} matches Docker")
    t.eq([(p["name"], p["containerPort"]) for p in c.get("ports", [])], [("udp-metrics", 9100)],
         f"{case}: udp-metrics port")
    t.ok("readinessProbe" not in c, f"{case}: sidecar has no readiness probe (must not gate UDP ingest)")
    t.eq(dig(c, "livenessProbe", "httpGet", "port"), "udp-metrics", f"{case}: udp-metrics liveness")
    t.eq(dig(c, "securityContext", "readOnlyRootFilesystem"), True, f"{case}: udp-metrics read-only root")
    t.ok(dig(c, "resources", "limits", "memory"), f"{case}: udp-metrics memory limit")
    t.ok(not c.get("volumeMounts"), f"{case}: udp-metrics mounts nothing")


def check_goflow2(docs, case):
    dep = t.one(docs, "Deployment", f"{REL}-goflow2")
    if not dep:
        return
    t.eq(dep["spec"]["replicas"], EXPECT_REPLICAS.get(case, (3, 3))[0], f"{case}: goflow2 replicas")
    c = container(dep, "goflow2")
    # the Sanzu build (goflow2/build/): a bare repository gets the chart's appVersion
    t.eq(c.get("image"), "ghcr.io/metajar/sanzu-goflow2:" + lib.repo_file("VERSION").decode().strip(), f"{case}: goflow2 image")
    args = c.get("args", [])
    # goflow2.queueSize bounds the per-listener decode queue (goflow2/README.md, "Queue bound");
    # default 1500, ingest-options sets 4096. Same flags as deploy/docker/collector.yaml.
    queue = {"default": 1500, "ha": 1500, "ingest-options": 4096}.get(case, 1500)
    listen = f"-listen=netflow://:2055?queue_size={queue},sflow://:6343?queue_size={queue}"
    t.ok(listen in args, f"{case}: goflow2 arg {listen}")
    docker = lib.repo_file("deploy/docker/collector.yaml").decode()
    docker_listen = [l.strip()[2:] for l in docker.splitlines() if "-listen=netflow://" in l]
    if case == "default":
        t.ok(docker_listen == [listen], f"{case}: goflow2 -listen matches Docker ({docker_listen})")
    for a in ["-addr=:8080", "-format=bin", "-mapping=/etc/goflow2/mapping.yaml", "-transport=kafka",
              f"-transport.kafka.brokers={BOOTSTRAP}", "-transport.kafka.topic=flows-raw",
              "-transport.kafka.hashing", "-transport.kafka.version=2.8.0",
              "-transport.kafka.flushfreq=1s", "-transport.kafka.tls",
              "-transport.kafka.sasl=scram-sha512"]:
        t.ok(a in args, f"{case}: goflow2 arg {a}")
    # Producer that rides out a broker restart (goflow2/README.md, "Producer"): the same flags and
    # values as deploy/docker/collector.yaml. The retry budgets must cover >= 60 s of leader movement.
    producer = ["-transport.kafka.acks=all", "-transport.kafka.idempotent", "-transport.kafka.maxopenrequests=1",
                "-transport.kafka.retry.max=600", "-transport.kafka.retry.backoff=100ms",
                "-transport.kafka.metadata.retry.max=600", "-transport.kafka.metadata.retry.backoff=100ms",
                "-transport.kafka.metadata.refresh=1m", "-transport.kafka.buffer.messages=100000"]
    for a in producer:
        t.ok(a in args, f"{case}: goflow2 producer arg {a}")
    t.eq(sorted(a for a in args if a.startswith("-transport.kafka.") and args.count(a) > 1), [], f"{case}: no goflow2 transport flag twice")
    if case == "default":
        dflags = [l.strip()[2:] for l in docker.splitlines() if l.strip().startswith("- -transport.kafka.")]
        t.ok(all(a in dflags for a in producer), f"{case}: goflow2 producer flags match Docker ({dflags})")
    ca = [a for a in args if a.startswith("-transport.kafka.tls.ca=")]
    t.eq(len(ca), 1, f"{case}: goflow2 tls.ca flag")
    env = envmap(c)
    t.eq(dig(env, "KAFKA_SASL_USER", "value"), f"{REL}-goflow2", f"{case}: goflow2 KAFKA_SASL_USER")
    t.eq(dig(env, "KAFKA_SASL_PASS", "valueFrom", "secretKeyRef"), {"name": f"{REL}-goflow2", "key": "password"},
         f"{case}: goflow2 KAFKA_SASL_PASS from KafkaUser secret")
    # CA file path in the flag is served by the Strimzi CA secret mount
    if ca:
        path = ca[0].split("=", 1)[1]
        d, f = os.path.split(path)
        ms = [m for m in c.get("volumeMounts", []) if m["mountPath"] == d]
        t.eq(len(ms), 1, f"{case}: goflow2 CA dir {d} mounted")
        if ms:
            v = volume(dep, ms[0]["name"])
            t.eq(dig(v, "secret", "secretName"), KAFKA_CA, f"{case}: goflow2 CA secret")
            t.ok({"key": "ca.crt", "path": f} in dig(v, "secret", "items", default=[]), f"{case}: goflow2 CA key ca.crt")
    # mapping
    cm = t.one(docs, "ConfigMap", f"{REL}-goflow2-mapping")
    t.eq(cm_bytes(cm, "mapping.yaml"), lib.repo_file("goflow2/mapping.yaml"), f"{case}: mapping ConfigMap byte-identical")
    mv = volume(dep, "mapping")
    t.eq(dig(mv, "configMap", "name"), f"{REL}-goflow2-mapping", f"{case}: mapping volume")
    t.ok({"key": "mapping.yaml", "path": "mapping.yaml"} in dig(mv, "configMap", "items", default=[]),
         f"{case}: mapping volume item")
    t.eq([m["mountPath"] for m in mount(c, "mapping")], ["/etc/goflow2"], f"{case}: mapping mount")
    for p in ("readinessProbe", "livenessProbe"):
        t.eq(dig(c, p, "httpGet", "path"), "/__health", f"{case}: goflow2 {p} path")
        t.ok(dig(c, p, "httpGet", "port") in (8080, "metrics"), f"{case}: goflow2 {p} port")
    ports = {p["name"]: p for p in c.get("ports", [])}
    t.eq((dig(ports, "netflow", "containerPort"), dig(ports, "netflow", "protocol")), (2055, "UDP"), f"{case}: netflow port")
    t.eq((dig(ports, "sflow", "containerPort"), dig(ports, "sflow", "protocol")), (6343, "UDP"), f"{case}: sflow port")
    t.eq(dig(ports, "metrics", "containerPort"), 8080, f"{case}: metrics port")
    check_udp_metrics(case, dep, enabled=True)
    check_spread_pdb(docs, case, "goflow2", dep)

    svc = t.one(docs, "Service", f"{REL}-goflow2")
    s = svc.get("spec", {})
    t.eq(s.get("type"), "LoadBalancer", f"{case}: goflow2 Service type")
    t.eq(s.get("externalTrafficPolicy"), "Local", f"{case}: externalTrafficPolicy")
    t.eq(s.get("sessionAffinity"), "ClientIP", f"{case}: sessionAffinity")
    sp = sorted((p["port"], p["protocol"], p["targetPort"]) for p in s.get("ports", []))
    t.eq(sp, [(2055, "UDP", "netflow"), (6343, "UDP", "sflow")], f"{case}: LB ports")
    t.ok("sanzu.io/metrics" not in dig(svc, "metadata", "labels", default={}), f"{case}: LB Service has no metrics label")
    ann = dig(svc, "metadata", "annotations", default={}) or {}
    if case == "ha":
        t.eq(ann.get("metallb.universe.tf/loadBalancerIPs"), "192.0.2.10", f"{case}: MetalLB annotation")
    if case == "ingest-options":
        t.eq(s.get("loadBalancerIP"), "192.0.2.20", f"{case}: loadBalancerIP")
        t.eq(s.get("loadBalancerClass"), "io.cilium/bgp-control-plane", f"{case}: loadBalancerClass")
        t.ok("-loglevel=debug" in args, f"{case}: goflow2 extraArgs")
    else:
        t.ok("loadBalancerIP" not in s and "loadBalancerClass" not in s, f"{case}: no LB IP/class unless set")
    ms = t.one(docs, "Service", f"{REL}-goflow2-metrics")
    t.eq(dig(ms, "spec", "type"), "ClusterIP", f"{case}: metrics Service ClusterIP")
    t.eq(dig(ms, "metadata", "labels", "sanzu.io/metrics"), "true", f"{case}: metrics Service label")
    t.eq(dig(ms, "metadata", "labels", "app.kubernetes.io/component"), "goflow2", f"{case}: metrics Service component")
    t.eq([(p["name"], p["port"]) for p in dig(ms, "spec", "ports", default=[])], [("metrics", 8080)], f"{case}: metrics port")
    t.eq(dig(ms, "spec", "selector"), dig(dep, "spec", "selector", "matchLabels"), f"{case}: metrics selector")


def check_connect(docs, case):
    dep = t.one(docs, "Deployment", f"{REL}-connect")
    if not dep:
        return
    t.eq(dep["spec"]["replicas"], EXPECT_REPLICAS.get(case, (3, 3))[1], f"{case}: connect replicas")
    c = container(dep, "connect")
    eo = case not in AT_LEAST_ONCE
    # the Sanzu build, tagged with the chart's appVersion (the repo's VERSION)
    t.eq(c.get("image"), "ghcr.io/metajar/sanzu-connect:" + lib.repo_file("VERSION").decode().strip(), f"{case}: connect image")
    cmd = (c.get("command") or []) + (c.get("args") or [])
    t.eq(cmd, ["run", "--chilled", "-r", "/connect/processors/*.yaml",
               "/connect/pipeline.yaml" if eo else "/connect/pipeline-at-least-once.yaml"],
         f"{case}: connect command (pipeline file follows connect.delivery)")
    # --chilled keeps Connect running with a broken enrichment data file (degraded, flagged)
    t.ok("--chilled" in cmd, f"{case}: connect runs with --chilled")
    env = envmap(c)
    plain = {
        "KAFKA_BROKERS": BOOTSTRAP, "KAFKA_TLS_ENABLED": "true", "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
        "KAFKA_SASL_USER": f"{REL}-connect", "CLICKHOUSE_URL": f"https://clickhouse-{REL}.{NS}.svc:8443",
        "CLICKHOUSE_USER": "sanzu_ingest", "SSL_CERT_DIR": "/etc/sanzu/ca",
        # ClickHouse output knobs (connect/pipeline.yaml); ingest-options overrides the batch size
        "CONNECT_BATCH_COUNT": "5000" if case == "ingest-options" else "10000",
        "CONNECT_MAX_IN_FLIGHT": "4", "CONNECT_INSERT_RETRIES": "3", "CONNECT_ROW_RETRIES": "1",
        "CONNECT_THREADS": "-1",
        # connect.pipeline.mode: native by default, ingest-options picks the Bloblang form
        "CONNECT_PIPELINE": "bloblang" if case == "ingest-options" else "native",
    }
    if eo:
        # exactly-once: blocks, rows per INSERT and checkpoint limit (the case "exactly-once" sets its own
        # blocks and rows; the in-flight count is fixed inside the output, so there is no knob for it)
        own = case == "exactly-once"
        plain.update({"CONNECT_CHECKPOINT_LIMIT": "20000", "CONNECT_INPUT_BATCH_COUNT": "5000" if own else "1000",
                      "CONNECT_FETCH_MAX_BYTES": "8MiB", "CONNECT_MAX_IN_FLIGHT_ROWS": "-1",
                      "CONNECT_SINK_CLAIM_CONCURRENCY": "1",
                      "CONNECT_INPUT_BATCH_PERIOD": "2s" if own else "5s",
                      "CONNECT_SINK_MAX_ROWS": "40000" if own else "50000",
                      "CONNECT_SINK_IDENTICAL_RETRY_TIMEOUT": "20m" if own else "10m",
                      "CONNECT_SINK_VISIBILITY_TIMEOUT": "90m" if own else "60m",
                      "CONNECT_SINK_SETTLE": "15s" if own else "10s",
                      "CLICKHOUSE_URLS": f"https://clickhouse-{REL}.{NS}.svc:8443"})
        t.ok("CONNECT_SINK_MAX_IN_FLIGHT" not in env, f"{case}: connect env has no CONNECT_SINK_MAX_IN_FLIGHT")
    else:
        # at-least-once keeps 0.1.x: input batching off, 20000 un-acked flows per partition
        plain.update({"CONNECT_CHECKPOINT_LIMIT": "20000",
                      "CONNECT_INPUT_BATCH_COUNT": "1", "CONNECT_INPUT_BATCH_PERIOD": "50ms"})
        for k in ("CONNECT_FETCH_MAX_BYTES", "CONNECT_MAX_IN_FLIGHT_ROWS", "CONNECT_SINK_CLAIM_CONCURRENCY", "CONNECT_SINK_MAX_ROWS", "CONNECT_SINK_VISIBILITY_TIMEOUT", "CONNECT_SINK_IDENTICAL_RETRY_TIMEOUT", "CONNECT_SINK_SETTLE", "CONNECT_SINK_MAX_IN_FLIGHT", "CLICKHOUSE_URLS"):
            t.ok(k not in env, f"{case}: connect env has no {k} in at-least-once mode")
    for k, want in plain.items():
        t.eq(dig(env, k, "value"), want, f"{case}: connect env {k}")
    # memory limit follows the delivery mode (1Gi exactly-once, 3Gi at-least-once) unless set
    mem = dig(c, "resources", "limits", "memory")
    if case not in ("connect-autoscaling",):
        t.eq(mem, "1Gi" if eo else "3Gi", f"{case}: connect memory limit")
    t.eq(dig(env, "KAFKA_SASL_PASSWORD", "valueFrom", "secretKeyRef"), {"name": f"{REL}-connect", "key": "password"},
         f"{case}: KAFKA_SASL_PASSWORD from KafkaUser secret")
    chsec = "sanzu-clickhouse-users-ext" if case == "ha" else f"{REL}-clickhouse-users"
    t.eq(dig(env, "CLICKHOUSE_PASSWORD", "valueFrom", "secretKeyRef"), {"name": chsec, "key": "ingest-password"},
         f"{case}: CLICKHOUSE_PASSWORD secret")
    for p, path in (("readinessProbe", "/ready"), ("livenessProbe", "/ping")):
        t.eq(dig(c, p, "httpGet", "path"), path, f"{case}: connect {p} path")
        t.ok(dig(c, p, "httpGet", "port") in (4195, "http"), f"{case}: connect {p} port")
    # CA projected volume
    t.eq([m["mountPath"] for m in mount(c, "ca")], ["/etc/sanzu/ca"], f"{case}: CA mount")
    srcs = dig(volume(dep, "ca"), "projected", "sources", default=[])
    got = sorted((dig(s, "secret", "name"), tuple((i["key"], i["path"]) for i in dig(s, "secret", "items", default=[])))
                 for s in srcs)
    chtls = f"{REL}-clickhouse-tls"
    t.eq(got, sorted([(KAFKA_CA, (("ca.crt", "kafka-ca.crt"),)), (chtls, (("ca.crt", "clickhouse-ca.crt"),))]),
         f"{case}: CA projected sources")
    # connect tree: every repo file in the ConfigMap, byte-identical, mounted at the same relative path
    cm = t.one(docs, "ConfigMap", f"{REL}-connect-files")
    vol = volume(dep, "connect")
    t.eq(dig(vol, "configMap", "name"), f"{REL}-connect-files", f"{case}: connect volume ConfigMap")
    items = {i["path"]: i["key"] for i in dig(vol, "configMap", "items", default=[])}
    t.eq([m["mountPath"] for m in mount(c, "connect")], ["/connect"], f"{case}: connect tree mount")
    rels = ["connect/pipeline.yaml", "connect/pipeline-at-least-once.yaml"] + sorted(glob.glob("connect/processors/*.yaml", root_dir=lib.ROOT)) \
        + sorted(glob.glob("connect/proto/*.proto", root_dir=lib.ROOT)) \
        + sorted(glob.glob("connect/enrichers/*.yaml", root_dir=lib.ROOT))
    # case "enrichers" rewrites the enabled YAMLs and adds the sample customers.csv (assert_enrichers.py)
    if case == "enrichers":
        rels = [r for r in rels if not r.startswith("connect/enrichers/")]
        rels += ["connect/data/customers.csv"]
    data_files = sorted(p for p in glob.glob("connect/data/gen/**", root_dir=lib.ROOT, recursive=True)
                        if os.path.isfile(os.path.join(lib.ROOT, p)))
    use_data_volume = case == "ingest-options"
    if not use_data_volume:
        rels += data_files
    for rel in rels:
        r = rel[len("connect/"):]
        key = items.get(r)
        if t.ok(key, f"{case}: {rel} mounted at /connect/{r}"):
            t.eq(cm_bytes(cm, key), lib.repo_file(rel), f"{case}: {rel} byte-identical in ConfigMap")
    extra = len(glob.glob("connect/enrichers/*.yaml", root_dir=lib.ROOT)) if case == "enrichers" else 0
    t.eq(len(items), len(rels) + extra, f"{case}: connect volume item count")
    nkeys = len(cm.get("data", {})) + len(cm.get("binaryData", {}))
    t.eq(nkeys, len(rels) + extra, f"{case}: connect ConfigMap key count")
    if use_data_volume:
        t.ok(not any(p.startswith("data/") for p in items), f"{case}: data/ left out of ConfigMap with dataVolume")
        t.eq([m["mountPath"] for m in mount(c, "data")], ["/connect/data"], f"{case}: dataVolume mount")
        t.eq(dig(volume(dep, "data"), "persistentVolumeClaim", "claimName"), "sanzu-connect-data", f"{case}: dataVolume")
        t.eq(dig(env, "GEOIP_DB", "value"), "/connect/data/geoip/geoip.mmdb", f"{case}: connect.env")
    else:
        t.ok(not mount(c, "data"), f"{case}: no data mount without dataVolume")
    check_spread_pdb(docs, case, "connect", dep)
    svc = t.one(docs, "Service", f"{REL}-connect")
    t.eq(dig(svc, "spec", "type"), "ClusterIP", f"{case}: connect Service type")
    t.eq([(p["name"], p["port"]) for p in dig(svc, "spec", "ports", default=[])], [("http", 4195)], f"{case}: connect Service port")
    t.eq(dig(svc, "metadata", "labels", "sanzu.io/metrics"), "true", f"{case}: connect Service metrics label")


for case in ["default", "ha", "ingest-options", "exactly-once"]:
    if case not in t.cases():
        t.fail(f"values case {case} was not rendered")
        continue
    docs = t.load(case)
    check_goflow2(docs, case)
    check_connect(docs, case)
check_udp_metrics("udp-metrics-off", t.one(t.load("udp-metrics-off"), "Deployment", f"{REL}-goflow2"), enabled=False)
t.done()
