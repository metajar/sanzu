"""Kafka unit contract (PRD K1, K2, K3, X1, M2) on the rendered chart, default and ha cases."""
import lib
from lib import dig

t = lib.Checks()
KAFKA = "sanzu-kafka"
REPLICAS = {"default": 3, "ha": 5}
CONFIG = {
    "default.replication.factor": 3,
    "min.insync.replicas": 2,
    "offsets.topic.replication.factor": 3,
    "transaction.state.log.replication.factor": 3,
    "transaction.state.log.min.isr": 2,
    "auto.create.topics.enable": False,
    "unclean.leader.election.enable": False,
}


def acls(user):
    out = []
    for a in dig(user, "spec", "authorization", "acls", default=[]):
        r = a["resource"]
        out.append((r["type"], r.get("name"), r.get("patternType", "literal"),
                    tuple(sorted(a["operations"])), a.get("type", "allow")))
    return sorted(out)


for case, nreplicas in REPLICAS.items():
    docs = t.load(case)
    p = f"[{case}] "
    for d in docs:
        if d.get("apiVersion", "").startswith("kafka.strimzi.io/"):
            t.eq(d["apiVersion"], "kafka.strimzi.io/v1", p + f"{d['kind']} apiVersion")

    k = t.one(docs, "Kafka", KAFKA)
    kafka = dig(k, "spec", "kafka", default={})
    t.eq(kafka.get("version"), "4.3.2", p + "kafka version")
    ls = kafka.get("listeners", [])
    t.eq(len(ls), 1, p + "exactly one listener (no plaintext)")
    if ls:
        t.eq(ls[0].get("port"), 9093, p + "listener port")
        t.eq(ls[0].get("tls"), True, p + "listener tls")
        t.eq(ls[0].get("type"), "internal", p + "listener type")
        t.eq(dig(ls[0], "authentication", "type"), "scram-sha-512", p + "listener auth")
    t.eq(dig(kafka, "authorization", "type"), "simple", p + "authorization")
    for key, want in CONFIG.items():
        t.eq(dig(kafka, "config", key), want, p + f"config {key}")
    t.ok("topicOperator" in dig(k, "spec", "entityOperator", default={}), p + "topicOperator")
    t.ok("userOperator" in dig(k, "spec", "entityOperator", default={}), p + "userOperator")
    ke = dig(k, "spec", "kafkaExporter")
    t.ok(ke is not None, p + "kafkaExporter present")
    t.eq(dig(ke, "groupRegex"), "sanzu-connect", p + "kafkaExporter groupRegex")
    t.eq(dig(ke, "topicRegex"), "flows-.*", p + "kafkaExporter topicRegex")

    mc = dig(kafka, "metricsConfig", default={})
    t.eq(mc.get("type"), "jmxPrometheusExporter", p + "metricsConfig type")
    ref = dig(mc, "valueFrom", "configMapKeyRef", default={})
    t.eq(ref.get("name"), f"{KAFKA}-metrics", p + "metrics ConfigMap name")
    cm = t.one(docs, "ConfigMap", f"{KAFKA}-metrics")
    rules = dig(cm, "data", ref.get("key", ""), default="")
    t.ok("rules:" in rules and "kafka_server_" in rules and "kafka_controller_" in rules
         and "kafka_network_" in rules, p + "metrics ConfigMap key has kafka rules")

    pools = t.all(docs, "KafkaNodePool")
    t.eq(len(pools), 1, p + "one KafkaNodePool")
    for np in pools:
        t.eq(dig(np, "metadata", "labels", "strimzi.io/cluster"), KAFKA, p + "node pool cluster label")
        t.eq(np["spec"].get("replicas"), nreplicas, p + "node pool replicas")
        t.eq(sorted(np["spec"].get("roles", [])), ["broker", "controller"], p + "node pool roles")
        st = np["spec"].get("storage", {})
        t.eq(st.get("type"), "persistent-claim", p + "node pool storage type")
        t.eq(st.get("kraftMetadata"), "shared", p + "KRaft metadata on the data volume")
        tsc = dig(np, "spec", "template", "pod", "topologySpreadConstraints", default=[])
        aff = dig(np, "spec", "template", "pod", "affinity", "podAntiAffinity", default={})
        t.ok(tsc or aff, p + "node pool spreads pods")
        t.ok(all(c.get("whenUnsatisfiable") == "ScheduleAnyway" for c in tsc), p + "spread is soft")
        t.ok("requiredDuringSchedulingIgnoredDuringExecution" not in aff, p + "no hard anti-affinity")

    raw = t.one(docs, "KafkaTopic", "flows-raw")
    t.eq(dig(raw, "metadata", "labels", "strimzi.io/cluster"), KAFKA, p + "flows-raw cluster label")
    t.eq(dig(raw, "spec", "partitions"), 24, p + "flows-raw partitions")
    t.eq(dig(raw, "spec", "replicas"), 3, p + "flows-raw replicas")
    t.eq(dig(raw, "spec", "config", "retention.ms"), 172800000, p + "flows-raw retention.ms")
    t.eq(dig(raw, "spec", "config", "segment.ms"), 21600000, p + "flows-raw segment.ms (6 h)")
    docker = lib.repo_file("deploy/docker/kafka.yaml").decode()
    t.eq(docker.count("retention.ms=172800000"), docker.count("segment.ms=21600000"), "deploy/docker/kafka.yaml sets segment.ms wherever it sets retention.ms")
    t.eq(dig(raw, "spec", "config", "min.insync.replicas"), 2, p + "flows-raw min.insync.replicas")
    dlq = t.one(docs, "KafkaTopic", "flows-dlq")
    t.eq(dig(dlq, "metadata", "labels", "strimzi.io/cluster"), KAFKA, p + "flows-dlq cluster label")
    t.eq(dig(dlq, "spec", "replicas"), 3, p + "flows-dlq replicas")

    for name, want in {
        "sanzu-goflow2": [("topic", "flows-raw", "literal", ("Describe", "Write"), "allow")],
        "sanzu-connect": sorted([
            ("topic", "flows-raw", "literal", ("Describe", "Read", "Write"), "allow"),
            ("group", "sanzu-connect", "literal", ("Read",), "allow"),
            ("topic", "flows-dlq", "literal", ("Describe", "Read", "Write"), "allow"),
            ("group", "sanzu-dlq-replay", "prefix", ("Read",), "allow"),
        ]),
    }.items():
        u = t.one(docs, "KafkaUser", name)
        t.eq(dig(u, "metadata", "labels", "strimzi.io/cluster"), KAFKA, p + f"{name} cluster label")
        t.eq(dig(u, "spec", "authentication", "type"), "scram-sha-512", p + f"{name} auth")
        t.eq(dig(u, "spec", "authorization", "type"), "simple", p + f"{name} authz type")
        t.eq(acls(u), want, p + f"{name} ACLs")

# kafka.config wins over chart defaults; toggles remove exporter and metrics.
docs = t.load("kafka-overrides")
k = t.one(docs, "Kafka", KAFKA)
t.eq(dig(k, "spec", "kafka", "config", "min.insync.replicas"), 1, "[overrides] user config wins")
t.eq(dig(k, "spec", "kafka", "config", "log.retention.check.interval.ms"), 60000, "[overrides] user key added")
t.eq(dig(k, "spec", "kafka", "config", "default.replication.factor"), 3, "[overrides] defaults kept")
t.ok(dig(k, "spec", "kafkaExporter") is None, "[overrides] kafkaExporter off")
t.ok(dig(k, "spec", "kafka", "metricsConfig") is None, "[overrides] metricsConfig off")
t.eq(t.all(docs, "ConfigMap", f"{KAFKA}-metrics"), [], "[overrides] no metrics ConfigMap")
st = dig(t.one(docs, "KafkaNodePool"), "spec", "storage", default={})
t.eq((st.get("class"), st.get("deleteClaim")), ("fast-ssd", True), "[overrides] storage class/deleteClaim")

t.done()
