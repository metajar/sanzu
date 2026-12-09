#!/usr/bin/env python3
"""DLQ replay: nothing rendered unless dlqReplay.enabled; the Job runs the repo's replay tool as
Connect does (image, Kafka user, ClickHouse user, CAs); the Connect KafkaUser may do it."""
import lib
from lib import dig

t = lib.Checks()


def env(container):
    return {e["name"]: e.get("value", e.get("valueFrom")) for e in container.get("env") or []}


for case in t.cases():
    docs = t.load(case)
    p = f"[{case}] "
    jobs = [d for d in t.all(docs, "Job") if d["metadata"]["name"].endswith("-dlq-replay")]
    maps = [d for d in t.all(docs, "ConfigMap") if d["metadata"]["name"].endswith("-dlq-replay")]
    connect = [d for d in t.all(docs, "Deployment") if d["metadata"]["name"].endswith("-connect")]
    users = {d["metadata"]["name"].rsplit("-", 1)[1]: d for d in t.all(docs, "KafkaUser")}
    if not t.ok(len(connect) == 1 and {"connect", "goflow2"} <= set(users), p + "Connect and KafkaUsers rendered"):
        continue

    # ACLs, whatever the topics are called (goflow2 may only write the raw topic)
    raw = dig(users["goflow2"], "spec", "authorization", "acls", 0, "resource", "name")
    acls = {(a["resource"]["type"], a["resource"]["name"]): (a["resource"]["patternType"], set(a["operations"]))
            for a in dig(users["connect"], "spec", "authorization", "acls", default=[])}
    topics = [d["spec"].get("topicName", d["metadata"]["name"]) for d in t.all(docs, "KafkaTopic")]
    for topic in topics:
        t.ok({"Read", "Write", "Describe"} <= acls.get(("topic", topic), ("", set()))[1],
             p + f"Connect user may read and write {topic}")
    t.ok(raw in topics, p + f"raw topic {raw} among the KafkaTopics")
    prefixes = [name for (kind, name), (pattern, ops) in acls.items()
                if kind == "group" and pattern == "prefix" and ops == {"Read"}]
    t.eq(prefixes, ["sanzu-dlq-replay"], p + "replay group prefix ACL")

    if not case.startswith("dlq-replay"):
        t.eq((len(jobs), len(maps)), (0, 0), p + "no replay Job or ConfigMap unless dlqReplay.enabled")
        continue

    if not t.ok(len(jobs) == 1 and len(maps) == 1, p + "one replay Job and ConfigMap"):
        continue
    job, cm = jobs[0], maps[0]
    for f in ("replay.sh", "replay.yaml", "replay-at-least-once.yaml"):
        t.eq(dig(cm, "data", f"dlq__{f}"), lib.repo_file(f"connect/dlq/{f}").decode(), p + f"ConfigMap has {f}")
    spec = dig(job, "spec", "template", "spec")
    t.eq(dig(job, "spec", "backoffLimit"), 0, p + "backoffLimit")
    t.eq(spec.get("restartPolicy"), "Never", p + "restartPolicy")
    t.eq(dig(job, "spec", "template", "metadata", "labels", "app.kubernetes.io/component"), "dlq-replay",
         p + "pod is not selected as Connect")
    c = spec["containers"][0]
    cc = dig(connect[0], "spec", "template", "spec", "containers", 0)
    t.eq(c["image"], cc["image"], p + "Connect image")
    t.eq(c.get("command"), ["sh", "/connect/dlq/replay.sh"], p + "command")
    t.eq(sorted(c.get("args", [])), sorted([
        "--group=sanzu-dlq-replay", "--include-batched", "--include-legacy", "--class=insert:469",
        "--from=1796700000", "--to=2026-12-09T00:00:00Z"]), p + "args")
    e, ce = env(c), env(cc)
    for name in ("KAFKA_BROKERS", "KAFKA_TLS_ENABLED", "KAFKA_SASL_MECHANISM", "KAFKA_SASL_USER",
                 "KAFKA_SASL_PASSWORD", "CLICKHOUSE_URL", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD", "SSL_CERT_DIR"):
        t.eq(e.get(name), ce.get(name), p + f"env {name} as Connect")
    t.eq((e.get("KAFKA_TOPIC_RAW"), e.get("KAFKA_TOPIC_DLQ")), ("flows-raw", "flows-dlq"), p + "topic env")
    t.eq(e.get("REPLAY_SHARDS"), "2", p + "shard count for the dedup tokens (at-least-once)")
    # the replay follows the delivery mode of Connect: replay.yaml through the sink, or the http path
    t.eq(e.get("SANZU_DELIVERY"), "exactly-once" if case == "dlq-replay-exactly-once" else "at-least-once",
         p + "SANZU_DELIVERY")
    t.eq(e.get("CLICKHOUSE_URLS"), ce.get("CLICKHOUSE_URLS"), p + "CLICKHOUSE_URLS as Connect")
    ca = [v for v in spec["volumes"] if v["name"] == "ca"]
    cca = [v for v in dig(connect[0], "spec", "template", "spec", "volumes") if v["name"] == "ca"]
    t.eq(ca, cca, p + "CA volume as Connect")
    t.eq(spec.get("securityContext"), dig(connect[0], "spec", "template", "spec", "securityContext"),
         p + "pod securityContext as Connect")
    t.eq(c.get("securityContext"), cc.get("securityContext"), p + "container securityContext as Connect")
t.done()
