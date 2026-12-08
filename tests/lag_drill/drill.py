#!/usr/bin/env python3
"""Drive the lag drill on a running stack and record what Prometheus says (tests/lag_drill.sh).

Phases: warmup (steady load), throttle (Connect CPU limited to about half the input rate),
stopped (Connect stopped until Kafka deletes unread records), recover (retention restored,
Connect started). Every 10 s a sample goes to results/<UTC>/samples.jsonl and timeline.txt;
assert_timeline.py judges the recording at the end.
"""
import json
import os
import pathlib
import re
import shlex
import subprocess
import sys
import time
import urllib.parse
import urllib.request

import assert_timeline

ROOT = pathlib.Path(__file__).resolve().parents[2]
COMPOSE = shlex.split(os.environ["DRILL_COMPOSE"])
RATE = int(os.environ.get("LOADTEST_RATE", "2000"))
CPUS = float(os.environ.get("DRILL_CPUS", "0.4"))
# The age upper bound needs Prometheus history as old as the next ladder step: 30 min once the age
# passes 15 min. The age cannot pass 900 s sooner than 900 s after the throttle starts, so 900 s of
# warmup guarantees that history (with less, HeadroomCritical fires late and the estimate is only
# the lower bound).
WARMUP_S = int(os.environ.get("DRILL_WARMUP_S", "900"))
RETENTION_MS = 1500 * 1000   # = tests/lag_drill/retention.yaml
G = '{consumergroup="sanzu-connect", topic="flows-raw"}'

env = dict(l.split("=", 1) for l in (ROOT / ".env").read_text().splitlines() if "=" in l) \
    if (ROOT / ".env").exists() else {}
PROM = f"http://127.0.0.1:{env.get('PROMETHEUS_PORT', '9090')}"
OUT = ROOT / "tests" / "lag_drill" / "results" / time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
OUT.mkdir(parents=True)
START = time.time()


def sh(*cmd, check=True, timeout=120):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(cmd)}\n{p.stdout}{p.stderr}")
    return p.stdout


def compose(*args, **kw):
    return sh(*COMPOSE, *args, **kw)


def kafka(tool, *args, **kw):
    return compose("exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx64m", "kafka",
                   f"/opt/kafka/bin/{tool}", "--bootstrap-server", "kafka:9092", *args, **kw)


def query(expr, at=None):
    params = {"query": expr}
    if at:
        params["time"] = f"{at:.3f}"
    with urllib.request.urlopen(f"{PROM}/api/v1/query?" + urllib.parse.urlencode(params), timeout=30) as r:
        return [(x["metric"], float(x["value"][1])) for x in json.load(r)["data"]["result"]]


def one(expr):
    r = query(expr)
    return r[0][1] if r else None


def record(kind, **fields):
    entry = {"kind": kind, "t": round(time.time() - START, 1), **fields}
    with (OUT / "samples.jsonl").open("a") as f:
        f.write(json.dumps(entry) + "\n")
    return entry


def say(text):
    line = f"[{time.time() - START:7.1f}s {time.strftime('%H:%M:%S', time.gmtime())}Z] {text}"
    print(line, flush=True)
    with (OUT / "timeline.txt").open("a") as f:
        f.write(line + "\n")


def fmt(v, digits=0):
    if v is None:
        return "-"
    return "inf" if v == float("inf") else f"{v:.{digits}f}"


class Drill:
    def __init__(self):
        self.phase = "warmup"
        self.firing = set()
        self.last = {}

    def enter(self, phase):
        self.phase = phase
        load = pathlib.Path("/proc/loadavg").read_text().split()[:3]
        record("phase", phase=phase, load=load)
        say(f"=== phase {phase}; load {' '.join(load)}")

    def sample(self):
        s = {
            "phase": self.phase,
            "lag": one(f"sanzu:kafka_lag_messages:sum{G}"),
            "age": one(f"sanzu:kafka_lag_seconds:max{G}"),
            "age_upper": one(f"sanzu:kafka_lag_seconds_upper:max{G}"),
            "keepup": one(f"sanzu:kafka_keepup:ratio_rate5m{G}"),
            "catchup": one(f"sanzu:kafka_catchup_seconds:estimate{G}"),
            "used": one(f"sanzu:kafka_retention_used:ratio{G}"),
            "deleted": one("sum(sanzu:kafka_deleted_unread:messages)"),
            "produce_1m": one('sum(rate(kafka_topic_partition_current_offset{topic="flows-raw"}[1m]))'),
            "consume_1m": one(f"sum(rate(kafka_consumergroup_current_offset{G}[1m]) >= 0)"),
            "alerts": sorted({m["alertname"] for m, _ in query('ALERTS{alertstate="firing", alertname=~"SanzuKafka.*"}')}),
        }
        record("sample", **s)
        for name in sorted(set(s["alerts"]) - self.firing):
            say(f"ALERT firing   {name}")
        for name in sorted(self.firing - set(s["alerts"])):
            say(f"ALERT resolved {name}")
        self.firing = set(s["alerts"])
        self.last = s
        return s

    def line(self):
        s = self.last
        say(f"{self.phase:8s} lag={fmt(s['lag'])} age={fmt(s['age'])}s upper={fmt(s['age_upper'])}s "
            f"keepup={fmt(s['keepup'], 2)} produce={fmt(s['produce_1m'])}/s consume={fmt(s['consume_1m'])}/s "
            f"used={fmt(s['used'], 2)} catchup={fmt(s['catchup'])}s deleted={fmt(s['deleted'])}")

    def age_check(self):
        """Ladder values of the oldest partition against the real timestamp of the record at C."""
        ages = query(f"topk(1, sanzu:kafka_lag_seconds:partition{G} > 0)")
        if not ages:
            return
        part = ages[0][0]["partition"]
        sel = f'{{consumergroup="sanzu-connect", topic="flows-raw", partition="{part}"}}'
        at = time.time()
        def v(expr):
            r = query(expr, at)
            return r[0][1] if r else None
        evaluated = v(f"timestamp(sanzu:kafka_lag_seconds:partition{sel})")
        est = v(f"sanzu:kafka_lag_seconds:partition{sel}")
        low = v(f"sanzu:kafka_lag_seconds_lower:partition{sel}")
        up = v(f"sanzu:kafka_lag_seconds_upper:partition{sel}")
        offset = v(f"sanzu:kafka_committed_offset:partition{sel}")
        out = kafka("kafka-console-consumer.sh", "--topic", "flows-raw", "--partition", part,
                    "--offset", str(int(offset)), "--max-messages", "1", "--timeout-ms", "30000",
                    "--property", "print.timestamp=true", "--property", "print.value=false",
                    "--property", "print.offset=true", check=False)
        m = re.search(r"CreateTime:(\d+)\s+Offset:(\d+)", out)
        if not m or int(m.group(2)) != int(offset):
            say(f"age check: record {int(offset)} of partition {part} not readable (deleted or consumed away)")
            return
        true = evaluated - int(m.group(1)) / 1000
        record("age", phase=self.phase, partition=int(part), offset=int(offset), true=round(true, 1),
               est=est, lower=low, upper=up)
        say(f"age check p{part} offset {int(offset)}: true {true:.1f}s, estimate {fmt(est, 1)}s, "
            f"bounds [{fmt(low, 1)}, {fmt(up, 1)}]s")

    def run_until(self, phase, done, timeout, age_every=150, each=None):
        self.enter(phase)
        began = time.time()
        next_line = next_age = began + 30
        while True:
            tick = time.time()
            s = self.sample()
            if tick >= next_line:
                self.line()
                next_line = tick + 60
            if tick >= next_age and (s["age"] or 0) > 60:
                self.age_check()
                next_age = tick + age_every
            if each:
                each(s, tick - began)
            if done(s, tick - began):
                self.line()
                return True
            if tick - began > timeout:
                self.line()
                say(f"phase {phase}: TIMEOUT after {timeout}s")
                return False
            time.sleep(max(0, 10 - (time.time() - tick)))


def connect_cpus(cpus):
    cid = compose("ps", "-a", "-q", "connect").strip()
    sh("docker", "update", "--cpus", f"{cpus:.2f}", cid)


def deleted_check(drill):
    """Prometheus against the broker's own view: committed offsets and log start offsets."""
    prom = one("sum(sanzu:kafka_deleted_unread:messages)")
    described = kafka("kafka-consumer-groups.sh", "--describe", "--group", "sanzu-connect")
    committed = {int(f[2]): int(f[3]) for f in (l.split() for l in described.splitlines())
                 if len(f) > 5 and f[1] == "flows-raw" and f[3].isdigit()}
    earliest = {int(p): int(o) for _, p, o in
                (l.split(":") for l in kafka("kafka-get-offsets.sh", "--topic", "flows-raw", "--time", "-2").split())}
    gaps = {p: earliest[p] - c for p, c in committed.items() if earliest.get(p, 0) > c}
    record("deleted_check", phase=drill.phase, prom=prom, broker=sum(gaps.values()), partitions=len(gaps))
    say(f"deleted-unread: Prometheus {fmt(prom)}; broker (log start - committed) {sum(gaps.values())} "
        f"on {len(gaps)} partitions")
    (OUT / "consumer-groups-describe.txt").write_text(described)


def main():
    drill = Drill()
    say(f"lag drill: {RATE} flows/s, retention {RETENTION_MS // 1000}s; results in {OUT}")
    compose("--profile", "loadtest", "up", "-d", "--no-deps", "loader")
    # --no-deps: re-running kafka-init would put the 48 h retention back
    kafka("kafka-configs.sh", "--alter", "--entity-type", "topics", "--entity-name", "flows-raw",
          "--add-config", f"retention.ms={RETENTION_MS},segment.ms=60000")
    say(kafka("kafka-configs.sh", "--describe", "--entity-type", "topics", "--entity-name", "flows-raw").strip())

    drill.run_until("warmup", lambda s, e: e >= WARMUP_S, WARMUP_S + 60)

    cpus = [CPUS, 0.0]
    connect_cpus(cpus[0])
    say(f"Connect limited to {cpus[0]:.2f} CPUs")

    def steer(s, elapsed):
        """Hold consumption near half of production; the age then grows about 0.5 s per second."""
        if elapsed - cpus[1] < 75 or not s["produce_1m"] or s["consume_1m"] is None:
            return
        cpus[1] = elapsed
        ratio = s["consume_1m"] / s["produce_1m"]
        factor = 0.75 if ratio > 0.65 else 1.3 if ratio < 0.35 else 1
        if factor != 1:
            cpus[0] = min(4, max(0.05, cpus[0] * factor))
            connect_cpus(cpus[0])
            say(f"consume/produce {ratio:.2f}: Connect now {cpus[0]:.2f} CPUs")

    both = {"SanzuKafkaConsumerFallingBehind", "SanzuKafkaLagTimeHigh"}
    seen = set()

    def until_both(s, elapsed):
        seen.update(s["alerts"])
        return both <= seen

    drill.run_until("throttle", until_both, 1500, each=steer)

    compose("stop", "connect")
    say("Connect stopped")
    drill.run_until("stopped",
                    lambda s, e: "SanzuKafkaFlowsDeletedUnread" in s["alerts"] and (s["deleted"] or 0) > 0,
                    2100, age_every=200)
    deleted_check(drill)

    kafka("kafka-configs.sh", "--alter", "--entity-type", "topics", "--entity-name", "flows-raw",
          "--add-config", "retention.ms=172800000", "--delete-config", "segment.ms")
    say(kafka("kafka-configs.sh", "--describe", "--entity-type", "topics", "--entity-name", "flows-raw").strip())
    connect_cpus(4)
    compose("start", "connect")
    say("retention restored to 48 h; Connect started with 4 CPUs")

    gone = {"SanzuKafkaConsumerFallingBehind", "SanzuKafkaLagTimeHigh",
            "SanzuKafkaRetentionHeadroomLow", "SanzuKafkaRetentionHeadroomCritical"}
    drill.run_until("recover",
                    lambda s, e: e > 60 and s["age"] is not None and s["age"] <= 60 and not gone & set(s["alerts"]),
                    1800, age_every=90)
    drill.enter("end")
    drill.sample()
    sys.exit(assert_timeline.main(OUT / "samples.jsonl", say))


if __name__ == "__main__":
    main()
