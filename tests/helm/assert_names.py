"""kafka.topics.*.name, kafka.connectGroup and clickhouse.cluster reach every rendered reference, on
every values case; expected names come from the case's values over the chart's."""
import json, os, re, subprocess, tempfile

import lib
from lib import dig

t = lib.Checks()
DEFAULTS = ("flows-raw", "flows-dlq", "sanzu-connect")


def values(rel):
    with tempfile.TemporaryDirectory() as d:
        out = os.path.join(d, "v.json")
        subprocess.run([os.path.join(lib.ROOT, "tests/helm/yaml2json.sh"), os.path.join(lib.ROOT, rel), out],
                       check=True)
        with open(out) as f:
            docs = json.load(f)["docs"]
    return docs[0] if docs else {}


def merge(a, b):
    if isinstance(a, dict) and isinstance(b, dict):
        return {k: merge(a.get(k), b[k]) if k in b else a[k] for k in {**a, **b}}
    return b


def rename(text, names):
    """The repo file as the chart should render it (one pass, so new names are not rewritten again)."""
    table = dict(zip(DEFAULTS, names))
    return re.sub("|".join(DEFAULTS), lambda m: table[m.group()], text)


def walk(obj, path=()):
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield from walk(v, path + (k,))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            yield from walk(v, path + (i,))
    elif isinstance(obj, str):
        yield path, obj


def containers(docs):
    for d in docs:
        spec = dig(d, "spec", "jobTemplate", "spec", "template", "spec") or dig(d, "spec", "template", "spec") or {}
        for c in spec.get("initContainers", []) + spec.get("containers", []):
            yield d, c


def env(c):
    return {e["name"]: e.get("value") for e in c.get("env", [])}


def matchers(p, where, text, raw, dlq, group):
    for label, op, got in re.findall(r'\b(topic|consumergroup)(=~|!=|!~|=)"([^"]*)"', text):
        want = (raw, dlq) if label == "topic" else (group,)
        t.ok(op == "=" and got in want, p + f"{where}: {label}{op}\"{got}\", want one of {want}")


chart = values("deploy/helm/sanzu/values.yaml")
seen_custom = False
for case in t.cases():
    p = f"[{case}] "
    v = merge(chart, values(f"tests/helm/values/{case}.yaml"))
    docs = t.load(case)
    raw = v["kafka"]["topics"]["flowsRaw"]["name"]
    dlq = v["kafka"]["topics"]["flowsDlq"]["name"]
    group = v["kafka"]["connectGroup"]
    cluster = v["clickhouse"]["cluster"]
    names = (raw, dlq, group)

    # collector, Connect, any other client of the topics
    args = [a for _, c in containers(docs) if c["name"] == "goflow2" for a in c["args"]
            if a.startswith("-transport.kafka.topic=")]
    t.eq(args, [f"-transport.kafka.topic={raw}"], p + "goflow2 topic argument")
    connect = [env(c) for d, c in containers(docs) if d["kind"] == "Deployment" and c["name"] == "connect"]
    t.eq(len(connect), 1, p + "one Connect container")
    for e in connect:
        t.eq((e.get("KAFKA_TOPIC_RAW"), e.get("KAFKA_TOPIC_DLQ"), e.get("KAFKA_CONSUMER_GROUP")), names,
             p + "Connect topic/group env")
    for d, c in containers(docs):
        e = env(c)
        where = p + f"{d['metadata']['name']}/{c['name']}"
        for key, want in (("KAFKA_TOPIC_RAW", raw), ("KAFKA_TOPIC_DLQ", dlq), ("CLUSTER", cluster)):
            if key in e:
                t.eq(e[key], want, f"{where} env {key}")

    # Strimzi topics, ACLs, exporter
    t.eq(sorted(dig(d, "spec", "topicName") for d in t.all(docs, "KafkaTopic")), sorted((raw, dlq)),
         p + "KafkaTopic topicName")
    t.eq(sorted(d["metadata"]["name"] for d in t.all(docs, "KafkaTopic")), sorted((raw, dlq)),
         p + "KafkaTopic names")
    replay_group = v.get("dlqReplay", {}).get("group") or "sanzu-dlq-replay"
    for u in t.all(docs, "KafkaUser"):
        groups = []
        for a in dig(u, "spec", "authorization", "acls", default=[]):
            r = a["resource"]
            if r["type"] == "topic":
                t.ok(r["name"] in (raw, dlq), p + f"{u['metadata']['name']}: ACL on unknown topic {r['name']}")
            if r["type"] == "group":
                groups.append((r["name"], r.get("patternType")))
        if u["metadata"]["name"].endswith("-connect"):
            # the pipeline's group (literal) and the DLQ replay groups (prefix dlqReplay.group)
            t.eq(sorted(groups), sorted([(group, "literal"), (replay_group, "prefix")]), p + "Connect ACL groups")
    ke = dig(t.one(docs, "Kafka"), "spec", "kafkaExporter")
    if ke is not None:
        user = v["kafka"]["kafkaExporter"]
        for key, wanted, other in (("groupRegex", (group,), (group + "x",)),
                                   ("topicRegex", (raw, dlq), ("__consumer_offsets",))):
            if user.get(key):
                t.eq(ke.get(key), user[key], p + f"explicit {key} kept")
                continue
            for n in wanted:
                t.ok(re.search(ke.get(key, "(?!)"), n), p + f"{key} {ke.get(key)!r} does not match {n}")
            for n in other:
                # the default group expression is the unanchored one of 0.1.0
                if not (key == "groupRegex" and group == DEFAULTS[2]):
                    t.ok(not re.search(ke.get(key, ""), n), p + f"{key} {ke.get(key)!r} also matches {n}")

    # alert/recording rules and dashboards
    rules = [d for d in t.all(docs, "PrometheusRule") if "sanzu.io/source" in d["metadata"].get("annotations", {})]
    if v["monitoring"]["prometheusRules"]["enabled"]:
        t.ok(rules, p + "no PrometheusRule from the repo's rule files")
        text = "\n".join(s for d in rules for _, s in walk(d["spec"]))
        for _, s in (x for d in rules for x in walk(d["spec"])):
            matchers(p, "PrometheusRule", s, *names)
        for want in (f'topic="{raw}"', f'consumergroup="{group}"', f"to {dlq}"):
            t.ok(want in text, p + f"PrometheusRules lack {want}")
    boards = {k: s for d in t.all(docs, "ConfigMap") if "-dashboard-" in d["metadata"]["name"]
              for k, s in d.get("data", {}).items()}
    t.ok("pipeline-health.json" in boards, p + "no pipeline health dashboard ConfigMap")
    for key, s in boards.items():
        t.eq(s, rename(lib.repo_file(f"grafana/dashboards/{key}").decode(), names), p + f"dashboard {key}")
        for _, q in walk(json.loads(s)):
            matchers(p, key, q, *names)
    health = boards.get("pipeline-health.json", "")
    for want in (f'topic=\\"{raw}\\"', f'consumergroup=\\"{group}\\"', f"to {dlq}, flows/s",
                 f"Consumer lag ({group} on {raw})"):
        t.ok(want in health, p + f"pipeline-health lacks {want}")

    # ClickHouse cluster
    t.eq([c.get("name") for c in dig(t.one(docs, "ClickHouseInstallation"), "spec", "configuration", "clusters",
                                     default=[])], [cluster], p + "CHI cluster name")
    jobs = [c["name"] for _, c in containers(docs) if "CLUSTER" in env(c)]
    if v["migrations"]["enabled"]:
        sql = {k: s for d in t.all(docs, "ConfigMap") for k, s in d.get("data", {}).items()
               if k.startswith("migrations__")}
        t.ok(sql, p + "no migration SQL in any ConfigMap")
        for key, s in sql.items():
            code = re.sub(r"--[^\n]*", "", s)
            for got in re.findall(r"ON\s+CLUSTER\s+([^\s;]+)", code, re.I):
                t.eq(got, "'{cluster}'", p + f"{key}: ON CLUSTER")
            for got in re.findall(r"Distributed\s*\(\s*([^,\s]+)", code, re.I):
                t.eq(got, "'{cluster}'", p + f"{key}: Distributed cluster")
        t.ok("migrate" in jobs, p + "migrate container has no CLUSTER env")
    if v["backup"]["enabled"]:
        t.ok("backup" in jobs, p + "backup container has no CLUSTER env")

    # nothing still says a default name
    old = [d for d, new in zip(DEFAULTS, names) if d != new]
    if old:
        seen_custom = True
        objects = {d["metadata"]["name"] for d in docs}
        for d in docs:
            # Connect's own files: pipeline.yaml keeps the defaults as ${KAFKA_TOPIC_*:default}
            # fallbacks (overridden by the env above) and its comments name them.
            if d["kind"] == "ConfigMap" and d["metadata"]["name"].endswith("-connect-files"):
                continue
            # goflow2/mapping.yaml is shipped verbatim; only its comments name the topic.
            if d["kind"] == "ConfigMap" and d["metadata"]["name"].endswith("-goflow2-mapping"):
                d = {**d, "data": {k: re.sub(r"(?m)^\s*#.*$", "", s) for k, s in d["data"].items()}}
            for path, s in walk(d):
                # "sanzu-connect" is also <release>-connect: the Deployment, Service, KafkaUser, ...
                if s in objects:
                    continue
                # the Connect image repository is ghcr.io/metajar/sanzu-connect
                if path[-1] == "image" and "/sanzu-connect:" in s:
                    continue
                for n in old:
                    t.ok(n not in s, p + f"{d['kind']}/{d['metadata']['name']} {'.'.join(map(str, path))}: "
                         f"still names {n}: {s[:120]!r}")
t.ok(seen_custom, "no values case with non-default names")
t.done()
