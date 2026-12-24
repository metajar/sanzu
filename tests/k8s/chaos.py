#!/usr/bin/env python3
"""Chaos experiments on a real Sanzu cluster (k3s / any Kubernetes), with an exactly-once audit after each.

Usage:
  tests/k8s/chaos.sh [options] EXPERIMENT...        EXPERIMENT: drain | kafka-broker | keeper | audit | all
  tests/k8s/chaos.sh all                            drain, kafka-broker, keeper, one after the other
  tests/k8s/chaos.sh audit                          no fault: quiesce, count, audit (what every experiment ends with)
  tests/k8s/chaos.sh keeper-insert                  Keeper quorum lost in the middle of INSERTs (not part of `all`)

Per experiment (docs/benchmarks/k8s-chaos.md has the full description and the results):
  1. preflight: every node Ready and schedulable, every Sanzu pod Ready, no ClickHouse replica read-only.
  2. quiesce: the traffic generators are paused (docker pause) until Kafka's offsets stop moving and the
     consumer group's lag is 0 and ClickHouse has the same rows on both replicas of a shard. START COUNTS:
     Kafka end offset per partition, goflow2 flowset counter per pod, raw rows and flows_1m/5m/1h sums per replica.
  3. traffic resumes; after --warm seconds the FAULT:
       drain         kubectl drain <worker with the most Sanzu pods> --ignore-daemonsets --delete-emptydir-data
                     (--drain-timeout; PDBs and local-path volumes may hold it), held --drain-hold s, then uncordon
       kafka-broker  kubectl delete pod <leader of the busiest flows-raw partition>   (--broker to choose)
       keeper        kubectl delete pod <the Keeper leader>                            (--keeper to choose)
  4. RECOVERY: wait until every pod is Ready and no replica is read-only (--recovery-timeout); traffic keeps
     running --post more seconds.
  5. DRAIN: generators paused, wait until Kafka offsets are still for --stable seconds, lag = 0, replicas converged.
  6. AUDIT (END COUNTS, exact): goflow2 sent = Kafka offsets = raw rows (distinct per partition and offset, contiguous,
     nothing missing, nothing twice) = flows_1m/5m/1h per shard and replica; clickhouse/audit/provenance.py;
     DLQ unchanged; no "claim is waiting" in the Connect logs; Connect restarts with their termination reasons;
     alerts that fired (Prometheus). Generators are resumed at the end, always (also on error/Ctrl-C), and the
     drained node is uncordoned, always.
Exit status: 0 every check passed, 1 a check failed, 2 the run itself failed (cluster unreachable, timeout).
keeper-insert (test K), options --quorum-down S (45) --rounds N (1) --backlog-cmd CMD --keeper-max-mib (400):
  per round, two of the three Keeper pods (the leader among them) are deleted in one call and deleted again whenever
  one is Ready, for S seconds; never the third. A sampler in the surviving pod records when the quorum was gone
  (widened by the clock difference to every ClickHouse pod). The INSERTs of sanzu_ingest in system.query_log / part_log
  of all replicas are then classified (tests/k8s/keeper_hit.py): a cut, b stored but the client got an error (both
  hits), c late, d refused (no hit), unclear. Exit 0 hit and every check passed, 1 a check failed, 3 no a and no b
  (never a pass), 2 the run failed. With --backlog-cmd Connect is scaled to 0, the command fills Kafka, Connect is
  scaled back and the fault comes 20 s later; the check "goflow2 = Kafka" is then "not applicable". The scale is
  restored on every exit path. One run covers an outage of --quorum-down seconds only: NOT an outage of more than
  10 minutes (sink review finding B1).
Every experiment takes the lock ConfigMap `sanzu-test-lock` (shared with replay_drill.py and restore_drill.py): a second
run refuses to start. Needs `kubectl top` (metrics-server) for the Keeper memory guard of --backlog-cmd.

Needs: kubectl (context from KUBECONFIG/current), docker (to pause the generators, --gen), python3 stdlib.
Reads: kube-prometheus-stack's Prometheus through the API server proxy (ns monitoring) for alerts. No SSH to nodes.
Results: docs/benchmarks/results/k8s-chaos-<UTC time>-<experiment>.{txt,json} and ...-connect-log.txt.
Never deletes a PVC. Does not touch the Helm release.
"""
import argparse
import atexit
import datetime
import json
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # python3 -I does not add the script directory
import keeper_hit  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NO_PARTITION = 65535
ROLLUPS = ("flows_1m", "flows_5m", "flows_1h")
# An alert from this list firing during an experiment is a failed check (it says rows were lost, doubled,
# unverifiable or unwritable); every other alert is reported with its times.
INTEGRITY_ALERTS = {
    "SanzuProvenanceDuplicates", "SanzuRollupMismatch", "SanzuSinkUnverified", "SanzuSinkForeignOffsets",
    "SanzuSinkConfigError", "SanzuDLQRateNonZero", "SanzuConnectRestartLoop", "SanzuClickHouseInsertsRejected",
    "SanzuKafkaOfflinePartitions", "SanzuKafkaUnderMinIsr",
}
# Alerts that are a property of the lab, not of an experiment (docs/benchmarks/k8s-monitoring.md).
LAB_ALERTS = {"Watchdog", "InfoInhibitor", "SanzuPrometheusHistoryTooShort", "SanzuExporterUnknownSamplingRate"}


class RunError(Exception):
    """The run itself failed (exit 2), as opposed to a check (exit 1)."""


def now():
    return time.time()


def ts(t=None):
    return datetime.datetime.fromtimestamp(t or now(), datetime.timezone.utc).strftime("%H:%M:%S")


def stamp(t=None):
    return datetime.datetime.fromtimestamp(t or now(), datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


class Report:
    def __init__(self):
        self.lines = []
        self.lock = threading.Lock()

    def log(self, msg=""):
        line = f"{ts()} {msg}" if msg else ""
        with self.lock:
            self.lines.append(line)
            print(line, flush=True)

    def plain(self, msg=""):
        with self.lock:
            self.lines.append(msg)
            print(msg, flush=True)


REPORT = Report()
log = REPORT.log


def run(args, timeout=120, check=True, input=None):
    try:
        p = subprocess.run(args, capture_output=True, text=True, timeout=timeout, input=input)
    except subprocess.TimeoutExpired:
        raise RunError(f"timeout after {timeout}s: {' '.join(args)[:200]}")
    if check and p.returncode != 0:
        raise RunError(f"{' '.join(args)[:200]} -> rc={p.returncode}: {(p.stderr or p.stdout).strip()[:500]}")
    return p.stdout


class Cluster:
    def __init__(self, a):
        self.ns, self.mon_ns, self.a = a.namespace, a.monitoring_namespace, a
        self.kube = ["kubectl"] + (["--context", a.context] if a.context else [])

    def k(self, *args, timeout=120, check=True, input=None):
        return run(self.kube + list(args), timeout, check, input)

    def jget(self, *args, timeout=60):
        return json.loads(self.k(*args, "-o", "json", timeout=timeout))

    def raw(self, path, timeout=30):
        return self.k("get", "--raw", path, timeout=timeout)

    def pods(self, selector=None, ns=None):
        args = ["-n", ns or self.ns, "get", "pods"] + (["-l", selector] if selector else [])
        return self.jget(*args)["items"]

    def pod_metrics(self, pod, port, ns=None):
        return self.raw(f"/api/v1/namespaces/{ns or self.ns}/pods/{pod}:{port}/proxy/metrics")

    def prom(self, query):
        path = (f"/api/v1/namespaces/{self.mon_ns}/services/{self.a.prometheus}:9090/proxy/api/v1/query?"
                + urllib.parse.urlencode({"query": query}))
        d = json.loads(self.raw(path))
        if d.get("status") != "success":
            raise RunError(f"prometheus: {d}")
        return d["data"]["result"]

    def prom_alerts(self):
        path = f"/api/v1/namespaces/{self.mon_ns}/services/{self.a.prometheus}:9090/proxy/api/v1/alerts"
        return json.loads(self.raw(path))["data"]["alerts"]

    def ch(self, pod, sql, timeout=120):
        """Run SQL with clickhouse-client inside a ClickHouse pod (default user, local socket); TSV rows."""
        out = self.k("-n", self.ns, "exec", pod, "-c", "clickhouse", "--", "clickhouse-client", "--format", "TSV",
                     "-q", sql, timeout=timeout)
        return [line.split("\t") for line in out.splitlines() if line]


def parse_metrics(text):
    """Prometheus text -> [(name, {labels}, value)]."""
    rows = []
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        m = re.match(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)', line)
        if not m:
            continue
        labels = dict(re.findall(r'(\w+)="((?:[^"\\]|\\.)*)"', m.group(3) or ""))
        try:
            rows.append((m.group(1), labels, float(m.group(4))))
        except ValueError:
            pass
    return rows


# ----------------------------------------------------------------------------------------------------------
# Traffic
# ----------------------------------------------------------------------------------------------------------
GEN_RUN = ("docker run -d --rm --name {name} networkstatic/nflow-generator@sha256:"
           "e8a187f9f68abc8bf45b26d2091a9dc3baa63feea5048d8608e1f42c2f6146fd -t {target} -p 2055")


class Generators:
    def __init__(self, names, target, run=GEN_RUN):
        self.names = [n for n in names.split(",") if n]
        self.target, self.run_cmd = target, run

    def _do(self, verb):
        for n in self.names:
            st = run(["docker", "inspect", "-f", "{{.State.Status}} {{.State.Paused}}", n], check=False).strip()
            if not st:
                # the lab's generators run with --rm: one that exited is gone. Start it again (it is only traffic)
                cmd = self.run_cmd.format(name=n, target=self.target)
                log(f"generator container {n} is gone (it exited and --rm removed it): starting it again: {cmd}")
                run(cmd.split())
                if verb == "pause":
                    run(["docker", "pause", n])
                continue
            paused = st.endswith("true")
            if verb == "pause" and not paused:
                run(["docker", "pause", n])
            elif verb == "unpause" and paused:
                run(["docker", "unpause", n])
            elif st.startswith(("exited", "created")):
                raise RunError(f"generator {n} is {st}: start it before the run")

    def pause(self):
        self._do("pause")
        log(f"generators paused: {', '.join(self.names)}")

    def resume(self):
        self._do("unpause")
        log(f"generators running: {', '.join(self.names)}")


# ----------------------------------------------------------------------------------------------------------
# Observation
# ----------------------------------------------------------------------------------------------------------
class Kafka:
    """Offsets and lag from the Strimzi kafka-exporter pod (read on every call, not from Prometheus)."""

    def __init__(self, cl):
        self.cl, self.a = cl, cl.a

    def exporter_pod(self):
        for p in self.cl.pods(self.a.kafka_exporter_selector):
            if p["status"].get("phase") == "Running" and not p["metadata"].get("deletionTimestamp"):
                return p["metadata"]["name"]
        raise RunError("kafka-exporter pod not found/running")

    def read(self):
        for attempt in range(6):
            try:
                rows = parse_metrics(self.cl.pod_metrics(self.exporter_pod(), 9404))
                break
            except RunError as e:
                if attempt == 5:
                    raise
                time.sleep(3)
        topic, dlq, group = self.a.topic, self.a.dlq_topic, self.a.group
        d = {"hw": {}, "oldest": {}, "committed": {}, "leader": {}, "dlq_hw": {}}
        for name, l, v in rows:
            t = l.get("topic")
            if name == "kafka_topic_partition_current_offset":
                if t == topic:
                    d["hw"][int(l["partition"])] = int(v)
                elif t == dlq:
                    d["dlq_hw"][int(l["partition"])] = int(v)
            elif name == "kafka_topic_partition_oldest_offset" and t == topic:
                d["oldest"][int(l["partition"])] = int(v)
            elif name == "kafka_topic_partition_leader" and t == topic:
                d["leader"][int(l["partition"])] = int(v)
            elif name == "kafka_consumergroup_current_offset" and t == topic and l.get("consumergroup") == group:
                d["committed"][int(l["partition"])] = int(v)
        if not d["hw"]:
            raise RunError(f"no {topic} offsets from the kafka-exporter")
        d["pending"] = {p: hw - max(d["committed"].get(p, -1), d["oldest"].get(p, 0))
                        for p, hw in d["hw"].items()}
        d["total"] = sum(d["hw"].values())
        return d


class Monitor(threading.Thread):
    """Samples while an experiment runs: goflow2 counters per pod (1 s), pods (3 s), alerts (10 s)."""

    def __init__(self, cl, kafka, initial_goflow):
        super().__init__(daemon=True)
        self.cl, self.kafka, self.stop_ev = cl, kafka, threading.Event()
        self.goflow = {}      # pod -> {"first": v, "last": v, "last_seen": t, "gone": t or None}
        self.pod_state = {}   # pod -> (node, phase, ready, restarts)
        self.pod_events = []  # (t, text)
        self.connect_incarnations = {}  # pod -> {"uid", "restarts", "last_terminated": {...}, "node"}
        self.alerts = {}      # name -> {"first", "last", "states": set, "labels": set}
        self.errors = []
        self.first_sample = True
        self.initial_goflow = initial_goflow  # counters read while the generators were paused

    def run(self):
        t_pods = t_alert = 0
        while not self.stop_ev.is_set():
            t0 = now()
            try:
                self.sample_goflow()
                if t0 - t_pods >= 3:
                    t_pods = t0
                    self.sample_pods()
                if t0 - t_alert >= 10:
                    t_alert = t0
                    self.sample_alerts()
            except Exception as e:  # a failed sample is a gap, not a failed run
                self.errors.append(f"{ts()} {e}")
            self.first_sample = False
            self.stop_ev.wait(max(0.2, 1.0 - (now() - t0)))

    def stop(self):
        self.stop_ev.set()
        self.join(timeout=30)

    def sample_goflow(self):
        pods = {p["metadata"]["name"]: p for p in self.cl.pods(self.cl.a.goflow_selector)}
        for name, p in pods.items():
            if p["status"].get("phase") != "Running":
                continue
            try:
                rows = parse_metrics(self.cl.pod_metrics(name, 8080))
            except RunError:
                continue
            v = sum(val for n, l, val in rows if n == "goflow2_flow_process_nf_flowset_total")
            g = self.goflow.get(name)
            if g is None:
                # a pod of the start counts begins there (the first sample may come after traffic resumed);
                # a pod created later (replacement) starts counting from 0
                late = name not in self.initial_goflow
                self.goflow[name] = {"first": 0.0 if late else self.initial_goflow[name], "last": v,
                                     "last_seen": now(), "gone": None, "late": late}
            else:
                g["last"], g["last_seen"] = v, now()
        for name, g in self.goflow.items():
            if name not in pods and g["gone"] is None:
                g["gone"] = now()

    def sample_pods(self):
        t = now()
        items = self.cl.pods()
        seen = set()
        for p in items:
            name = p["metadata"]["name"]
            if p["status"].get("phase") == "Succeeded":
                continue
            seen.add(name)
            cs = p["status"].get("containerStatuses") or []
            ready = bool(cs) and all(c.get("ready") for c in cs) and p["status"].get("phase") == "Running"
            restarts = sum(c.get("restartCount", 0) for c in cs)
            node = p["spec"].get("nodeName") or "-"
            state = "Terminating" if p["metadata"].get("deletionTimestamp") else p["status"].get("phase", "?")
            cur = (node, state, ready, restarts)
            old = self.pod_state.get(name)
            if old != cur:
                if old is None:
                    self.pod_events.append((t, f"{name}: appeared on {node} ({state}, ready={ready})"))
                else:
                    self.pod_events.append((t, f"{name}: {old[1]}/ready={old[2]}/restarts={old[3]}@{old[0]} -> "
                                               f"{state}/ready={ready}/restarts={restarts}@{node}"))
                self.pod_state[name] = cur
            if "connect" in p["metadata"]["name"] and p["metadata"].get("labels", {}).get(
                    "app.kubernetes.io/component") == "connect":
                lt = None
                for c in cs:
                    s = c.get("lastState", {}).get("terminated")
                    if s:
                        lt = {"reason": s.get("reason"), "exitCode": s.get("exitCode"),
                              "message": (s.get("message") or "")[:300], "finishedAt": s.get("finishedAt")}
                self.connect_incarnations[name] = {"uid": p["metadata"]["uid"], "restarts": restarts,
                                                   "last_terminated": lt, "node": node}
        for name in list(self.pod_state):
            if name not in seen and self.pod_state[name][1] != "gone":
                old = self.pod_state[name]
                self.pod_events.append((t, f"{name}: gone (was {old[1]}/ready={old[2]}@{old[0]})"))
                self.pod_state[name] = (old[0], "gone", False, old[3])

    def sample_alerts(self):
        t = now()
        for al in self.cl.prom_alerts():
            name = al["labels"].get("alertname")
            if name in LAB_ALERTS:
                continue
            e = self.alerts.setdefault(name, {"first": t, "last": t, "states": set(), "firing": False,
                                              "labels": set()})
            e["last"] = t
            e["states"].add(al["state"])
            e["firing"] = e["firing"] or al["state"] == "firing"
            lab = {k: v for k, v in al["labels"].items() if k in ("pod", "instance", "partition", "node",
                                                                  "namespace", "exporter", "replica",
                                                                  "rollup", "reason")}
            e["labels"].add(json.dumps(lab, sort_keys=True))


class LogStreamer:
    """kubectl logs -f for every Connect pod incarnation, so an evicted pod's log is kept."""

    def __init__(self, cl, outdir_prefix, selector):
        self.cl, self.procs, self.files, self.prefix, self.selector = cl, {}, {}, outdir_prefix, selector
        self.stop_ev = threading.Event()
        self.t = threading.Thread(target=self.loop, daemon=True)

    def start(self):
        self.t.start()

    def loop(self):
        while not self.stop_ev.is_set():
            try:
                for p in self.cl.pods(self.selector):
                    name = p["metadata"]["name"]
                    st = p["status"].get("phase")
                    if st not in ("Running",) or name in self.procs and self.procs[name].poll() is None:
                        continue
                    if name in self.procs:  # stream ended (container restarted): re-attach for the new container
                        pass
                    f = self.files.get(name) or open(f"{self.prefix}-{name}.log", "ab")
                    self.files[name] = f
                    f.write(f"=== {ts()} attach {name}\n".encode())
                    self.procs[name] = subprocess.Popen(
                        self.cl.kube + ["-n", self.cl.ns, "logs", "-f", "--timestamps", "--since=5s", name],
                        stdout=f, stderr=subprocess.DEVNULL)
            except Exception:
                pass
            self.stop_ev.wait(2)

    def files_now(self):
        for f in self.files.values():
            f.flush()
        return sorted(set(f"{self.prefix}-{n}.log" for n in self.files))

    def stop(self):
        self.stop_ev.set()
        time.sleep(1)
        for p in self.procs.values():
            if p.poll() is None:
                p.terminate()
        for f in self.files.values():
            f.close()
        return sorted(set(f"{self.prefix}-{n}.log" for n in self.files))


# ----------------------------------------------------------------------------------------------------------
# Snapshots and checks
# ----------------------------------------------------------------------------------------------------------
class Lab:
    def __init__(self, a):
        self.a = a
        self.cl = Cluster(a)
        self.kafka = Kafka(self.cl)
        self.gen = Generators(a.gen, a.gen_target, a.gen_run) if a.gen else None
        self.shards, self.replicas = None, None
        self.expected_pods = set()
        self.abort_check = None   # keeper-insert: raises RunError when the Keeper memory guard trips
        self.kmem = None
        self.connect_saved = None

    def ch_pods(self):
        items = [p for p in self.cl.pods(self.a.ch_selector)]
        out = {}
        for p in items:
            labels = p["metadata"]["labels"]
            out[(int(labels["clickhouse.altinity.com/shard"]), int(labels["clickhouse.altinity.com/replica"]))] = p
        return out

    def ch_ready_pods(self):
        res = {}
        for key, p in self.ch_pods().items():
            cs = p["status"].get("containerStatuses") or []
            if p["status"].get("phase") == "Running" and cs and all(c.get("ready") for c in cs) \
                    and not p["metadata"].get("deletionTimestamp"):
                res[key] = p["metadata"]["name"]
        return res

    def replica_state(self):
        """(shard, replica) -> dict, for the replicas that answer."""
        out = {}
        for key, pod in self.ch_ready_pods().items():
            try:
                r = self.cl.ch(pod, "SELECT count(), countIf(is_readonly), sum(queue_size), "
                                    "max(absolute_delay) FROM system.replicas WHERE database = 'sanzu'")[0]
                out[key] = {"pod": pod, "tables": int(r[0]), "readonly": int(r[1]), "queue": int(r[2]),
                            "delay": float(r[3])}
            except RunError as e:
                out[key] = {"pod": pod, "error": str(e)[:200]}
        return out

    def counts(self, start):
        """Row counts per replica and (Distributed) over both shards, from offsets >= start[partition]."""
        starts = [start.get(p, 0) for p in range(max(start) + 1)]
        arr = "[" + ",".join(str(s) for s in starts) + "]"
        where = f"kafka_partition != {NO_PARTITION} AND kafka_offset >= arrayElement({arr}, kafka_partition + 1)"
        per_replica, ready = {}, self.ch_ready_pods()
        for key, pod in sorted(ready.items()):
            part = {int(r[0]): {"rows": int(r[1]), "distinct": int(r[2]), "min": int(r[3]), "max": int(r[4])}
                    for r in self.cl.ch(pod, f"SELECT kafka_partition, count(), uniqExact(kafka_offset), "
                                             f"min(kafka_offset), max(kafka_offset) FROM sanzu.flows_local "
                                             f"WHERE {where} GROUP BY kafka_partition ORDER BY kafka_partition")}
            tot = self.cl.ch(pod, "SELECT (SELECT count() FROM sanzu.flows_local), "
                                  + ", ".join(f"(SELECT sum(flow_count) FROM sanzu.{t}_local)" for t in ROLLUPS))[0]
            per_replica[key] = {"partitions": part, "raw_total": int(tot[0]),
                                "rollup_total": {t: int(tot[i + 1]) for i, t in enumerate(ROLLUPS)}}
        union = {}
        if ready:
            pod = ready[min(ready)]
            union = {int(r[0]): {"rows": int(r[1]), "distinct": int(r[2]), "min": int(r[3]), "max": int(r[4])}
                     for r in self.cl.ch(pod, f"SELECT kafka_partition, count(), uniqExact(kafka_offset), "
                                              f"min(kafka_offset), max(kafka_offset) FROM sanzu.flows "
                                              f"WHERE {where} GROUP BY kafka_partition ORDER BY kafka_partition",
                                         timeout=300)}
        return {"per_replica": {f"{s}-{r}": v for (s, r), v in per_replica.items()}, "union": union}

    def goflow_counter_now(self):
        out = {}
        for p in self.cl.pods(self.a.goflow_selector):
            if p["status"].get("phase") == "Running":
                rows = parse_metrics(self.cl.pod_metrics(p["metadata"]["name"], 8080))
                out[p["metadata"]["name"]] = sum(v for n, l, v in rows if n == "goflow2_flow_process_nf_flowset_total")
        return out

    def connect_pods(self):
        res = {}
        for p in self.cl.pods(self.a.connect_selector):
            cs = p["status"].get("containerStatuses") or []
            res[p["metadata"]["name"]] = {"uid": p["metadata"]["uid"], "node": p["spec"].get("nodeName"),
                                          "restarts": sum(c.get("restartCount", 0) for c in cs),
                                          "ready": bool(cs) and all(c.get("ready") for c in cs)}
        return res

    # -- waits -----------------------------------------------------------------------------------------
    def wait_settled(self, what):
        """Kafka offsets still for --stable s, lag 0, replicas not read-only with empty queues."""
        a, t0 = self.a, now()
        last_total, still_since, last = None, now(), None
        while now() - t0 < a.settle_timeout:
            if self.abort_check:
                self.abort_check()
            k = self.kafka.read()
            if k["total"] != last_total:
                last_total, still_since = k["total"], now()
            lag = sum(max(0, v) for v in k["pending"].values())
            rs = self.replica_state()
            bad = {f"{s}-{r}": v for (s, r), v in rs.items() if v.get("error") or v["readonly"] or v["queue"]}
            missing = self.expected_replicas - len(rs)
            state = (k["total"], lag, len(bad), missing)
            if state != last:
                log(f"settle[{what}]: kafka end offsets {k['total']}, lag {lag}, still for "
                    f"{int(now() - still_since)}s, replica queues/readonly {bad or 'none'}, replicas answering {len(rs)}")
                last = state
            if now() - still_since >= a.stable and lag == 0 and not bad and not missing:
                return k, now() - t0
            time.sleep(5)
        raise RunError(f"not settled after {a.settle_timeout}s ({what}): offsets {last_total}, "
                       f"lag {sum(max(0, v) for v in k['pending'].values())}")

    @property
    def expected_replicas(self):
        return self.shards * self.replicas

    def wait_ready(self, what, timeout):
        t0 = now()
        last = None
        while now() - t0 < timeout:
            if self.abort_check:
                self.abort_check()
            pods = self.cl.pods()
            notready = sorted(self.expected_pods - {p["metadata"]["name"] for p in pods})  # not recreated yet
            for p in pods:
                if p["status"].get("phase") == "Succeeded":
                    continue
                cs = p["status"].get("containerStatuses") or []
                if p["metadata"].get("deletionTimestamp") or not cs or not all(c.get("ready") for c in cs) \
                        or p["status"].get("phase") != "Running":
                    notready.append(p["metadata"]["name"])
            ready_ch = len(self.ch_ready_pods())
            state = (tuple(sorted(notready)), ready_ch)
            if state != last:
                log(f"waiting[{what}]: not ready: {', '.join(sorted(notready)) or 'none'}; ClickHouse pods ready {ready_ch}/"
                    f"{self.expected_replicas}")
                last = state
            if not notready and ready_ch == self.expected_replicas:
                rs = self.replica_state()
                if len(rs) == self.expected_replicas and not any(v.get("error") or v["readonly"] for v in rs.values()):
                    return now() - t0
            time.sleep(4)
        raise RunError(f"not all pods Ready after {timeout}s ({what}): {last}")

    def preflight(self):
        nodes = self.cl.jget("get", "nodes")["items"]
        for n in nodes:
            ready = any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"]["conditions"])
            if not ready or n["spec"].get("unschedulable"):
                raise RunError(f"node {n['metadata']['name']} is not Ready/schedulable: preflight failed")
        chp = self.ch_pods()
        self.shards = 1 + max(s for s, _ in chp)
        self.replicas = 1 + max(r for _, r in chp)
        if len(chp) != self.shards * self.replicas:
            raise RunError(f"ClickHouse pods {sorted(chp)} are not a full {self.shards}x{self.replicas} grid")
        self.wait_ready("preflight", 300)
        # pods that are not replaceable by name (StatefulSet / Strimzi pods: ClickHouse, Keeper, Kafka): each must
        # exist again after a fault, not only be Ready when it is listed
        self.expected_pods = {p["metadata"]["name"] for p in self.cl.pods()
                              if p["status"].get("phase") == "Running"
                              and (p["metadata"].get("ownerReferences") or [{}])[0].get("kind") not in
                              ("ReplicaSet", "Job", None)}
        log(f"preflight ok: {len(nodes)} nodes Ready, ClickHouse {self.shards} shards x {self.replicas} replicas, "
            f"{len(self.connect_pods())} Connect pods")


def snapshot(lab, start_offsets, label):
    k = lab.kafka.read()
    snap = {"label": label, "time": now(), "kafka": k, "counts": lab.counts(start_offsets),
            "replicas": {f"{s}-{r}": v for (s, r), v in lab.replica_state().items()},
            "connect": lab.connect_pods(), "goflow": lab.goflow_counter_now()}
    return snap


def evaluate(lab, base, end, mon, started, ended, logs, fault_info, prov, glogs, kx=None):
    """-> list of (name, ok, detail). base/end are snapshots; counts in end are relative to base's offsets.
    kx (experiment keeper-insert only): {"goflow_na", "fault_start", "recovery_end", "unverified_before",
    "unverified_after"}: the three rules that differ there (goflow2 check, waiting claims, rollups)."""
    a, checks = lab.a, []

    def add(name, ok, detail):
        checks.append((name, bool(ok), detail))

    kb, ke = base["kafka"], end["kafka"]
    parts = sorted(set(ke["hw"]) | set(kb["hw"]))
    delta = {p: ke["hw"].get(p, 0) - kb["hw"].get(p, 0) for p in parts}
    kafka_delta = sum(delta.values())
    active = {p: d for p, d in delta.items() if d}
    add("kafka: records produced during the experiment", kafka_delta > 0,
        f"{kafka_delta} records, partitions {active}")
    add("kafka: consumer lag 0 on every partition", all(v <= 0 for v in ke["pending"].values()),
        f"pending per partition {dict(sorted(ke['pending'].items()))}")
    dlq = sum(ke["dlq_hw"].values()) - sum(kb["dlq_hw"].values())
    add("DLQ: nothing dead-lettered", dlq == 0, f"{a.dlq_topic} end offsets moved by {dlq}")

    # goflow2 sent
    add_goflow = add if not (kx and kx.get("goflow_na")) else (
        lambda *_: add("goflow2 sent = Kafka offsets: not applicable", True,
                       "not applicable: the backlog loader writes to Kafka directly, so goflow2's count is not the "
                       "Kafka count"))
    sent, gone, detail = 0, [], []
    for pod, g in sorted(mon.goflow.items()):
        d = int(g["last"] - g["first"])
        sent += d
        detail.append(f"{pod}{'(replaced pod)' if g['late'] else ''}{'(gone ' + ts(g['gone']) + ')' if g['gone'] else ''}={d}")
        if g["gone"]:
            gone.append(pod)
    diff = kafka_delta - sent
    produce_errs = []
    for f in glogs:
        with open(f, errors="replace") as fh:
            produce_errs += [l.strip() for l in fh if "Failed to produce" in l or "transport error" in l]
    explained = diff < 0 and len(produce_errs) > 0
    # Kafka above goflow2: the last scrape of a pod that went away is a lower bound (a terminating pod's metrics
    # endpoint stops answering while it still handles packets). Bounded by what that unscraped time can carry.
    unscraped = sum(max(0.0, (g["gone"] - g["last_seen"]) + 1.0) for g in mon.goflow.values() if g["gone"])
    bound = int(a.goflow_max_rate * unscraped)
    bounded = diff > 0 and bool(gone) and diff <= bound
    ok = diff == 0 or (gone and 0 < abs(diff) <= a.goflow_slack) or explained or bounded
    note = ""
    if explained:
        note = (f"; COLLECTOR LOSS, explained: goflow2 counted {-diff} flows it could not produce, and logged "
                f"{len(produce_errs)} produce error line(s), first: {produce_errs[0][:200]}")
    if bounded:
        note = (f"; Kafka holds {diff} more than goflow2's last scrapes: goflow2 pod(s) {gone} went away and could not be "
                f"scraped for their final {unscraped:.0f} s (bound {bound} at --goflow-max-rate {a.goflow_max_rate}/s). "
                f"NOT a loss; raw = Kafka exactly (next check)")
    add_goflow("goflow2 sent = Kafka offsets" + (" -- COLLECTOR LOSS (before Kafka)" if explained else "")
        + (" -- within the unscraped window of a pod that went away" if bounded else ""), ok,
        f"goflow2 {sent} ({', '.join(detail)}), Kafka {kafka_delta}, Kafka - goflow2 = {diff}{note}"
        + (f"; goflow2 pods that went away: {gone}" if gone else ""))

    # raw rows per partition (union over the shards) = Kafka offsets: exact, contiguous, unique
    u = end["counts"]["union"]
    bad = []
    for p in parts:
        d = delta[p]
        r = u.get(p)
        if d == 0:
            if r:
                bad.append(f"p{p}: {r['rows']} rows but no new offsets")
            continue
        if not r:
            bad.append(f"p{p}: no rows, expected {d}")
            continue
        want_min, want_max = kb["hw"].get(p, 0), ke["hw"][p] - 1
        if r["rows"] != d:
            bad.append(f"p{p}: rows {r['rows']} != offsets {d}")
        if r["distinct"] != d:
            bad.append(f"p{p}: distinct offsets {r['distinct']} != {d}")
        if r["rows"] != r["distinct"]:
            bad.append(f"p{p}: duplicates {r['rows'] - r['distinct']}")
        if r["min"] != want_min or r["max"] != want_max:
            bad.append(f"p{p}: offsets {r['min']}..{r['max']} != {want_min}..{want_max}")
    raw_delta = sum(v["rows"] for v in u.values())
    raw_dist = sum(v["distinct"] for v in u.values())
    add("raw rows = Kafka offsets (0 missing, 0 duplicates, contiguous per partition)",
        not bad and raw_delta == kafka_delta,
        f"raw rows {raw_delta}, distinct (partition,offset) {raw_dist}, Kafka {kafka_delta}; "
        f"missing {kafka_delta - raw_dist}, duplicates {raw_delta - raw_dist}" + (f"; {bad}" if bad else ""))

    # per shard and replica: replicas of a shard agree, shards together = union, rollups = raw
    pr = end["counts"]["per_replica"]
    per_rep_rows = {k: sum(v["rows"] for v in r["partitions"].values()) for k, r in pr.items()}
    per_rep_dup = {k: sum(v["rows"] - v["distinct"] for v in r["partitions"].values()) for k, r in pr.items()}
    by_shard = {}
    for k, n in per_rep_rows.items():
        by_shard.setdefault(k.split("-")[0], {})[k] = n
    agree = all(len(set(v.values())) == 1 for v in by_shard.values()) and len(per_rep_rows) == lab.expected_replicas
    shard_sum = sum(next(iter(v.values())) for v in by_shard.values())
    add("replicas of each shard hold the same rows; shards add up to Kafka",
        agree and shard_sum == kafka_delta and not any(per_rep_dup.values()),
        f"rows per replica {per_rep_rows}, shard sum {shard_sum}, Kafka {kafka_delta}, duplicates per replica {per_rep_dup}")

    roll_bad, roll_detail = [], {}
    for k in sorted(pr):
        b = base["counts"]["per_replica"].get(k)
        e = pr[k]
        if not b:
            roll_bad.append(f"{k}: no baseline")
            continue
        raw_d = e["raw_total"] - b["raw_total"]
        row = {"raw": raw_d}
        for t in ROLLUPS:
            rd = e["rollup_total"][t] - b["rollup_total"][t]
            row[t] = rd
            if rd != raw_d:
                roll_bad.append(f"{k} {t}: +{rd} != raw +{raw_d}")
        row["absolute_raw_minus_rollup_1m/5m/1h"] = [e["raw_total"] - e["rollup_total"][t] for t in ROLLUPS]
        roll_detail[k] = row
        if raw_d != per_rep_rows[k]:
            roll_bad.append(f"{k}: raw total delta {raw_d} != rows from the Kafka offsets {per_rep_rows[k]}")
    if kx and roll_bad:
        # a rollup that differs from raw is always a finding; the counter (read here, not the alert) says whether the
        # sink knew. Either way the check fails, so that a person looks at it (exit 1).
        verdict, _, text = keeper_hit.rollup_verdict(False, kx.get("unverified_before"), kx.get("unverified_after"))
        if not all(ok for n, ok, _ in checks if n.startswith(("raw rows", "replicas of each shard"))):
            verdict, text = "raw_wrong", "raw is NOT exact and the rollup differs: " + text
        add("rollups flows_1m/5m/1h = raw, per shard and replica -- " + text if verdict == "short_counted"
            else "rollups flows_1m/5m/1h = raw, per shard and replica", False, f"{text}: {roll_detail}; {roll_bad}")
        fault_info["rollup_verdict"] = verdict
    else:
        add("rollups flows_1m/5m/1h = raw, per shard and replica", not roll_bad,
            f"{roll_detail}" + (f"; {roll_bad}" if roll_bad else ""))

    rs = end["replicas"]
    add("replication: no read-only replica, queues empty", len(rs) == lab.expected_replicas and
        all(not v.get("error") and not v["readonly"] and v["queue"] == 0 for v in rs.values()), f"{rs}")

    # provenance.py
    add("clickhouse/audit/provenance.py: 0 duplicates, 0 missing, 0 unexplained", prov.get("ok", False),
        prov.get("detail", "not run"))

    # claims, restarts, alerts
    waits, wait_times = [], []
    for f in logs:
        with open(f, errors="replace") as fh:
            for l in fh:
                if "claim is waiting" in l:
                    waits.append(l.strip())
                    wait_times.append(log_line_time(l))
    if kx:
        ok_w, late = keeper_hit.waiting_claims_ok([t for t in wait_times if t], kx["fault_start"],
                                                  kx["recovery_end"])
        add("waiting claims only from the fault until 5 min after recovery", ok_w and all(wait_times),
            f"{len(waits)} 'claim is waiting' lines, {len(late)} outside the window"
            + (f", {sum(1 for t in wait_times if not t)} without a time" if not all(wait_times) else "")
            + (f": {waits[:3]}" if late else ""))
    else:
        add("no waiting claims in the Connect logs", len(waits) <= a.tolerate_waits,
            f"{len(waits)} 'claim is waiting' lines" + (f": {waits[:3]}" if waits else ""))
    blocked = lab.cl.prom("max(sanzu_sink_partition_blocked_seconds)")
    bv = float(blocked[0]["value"][1]) if blocked else 0.0
    add("sanzu_sink_partition_blocked_seconds = 0 at the end", bv == 0, f"max {bv}")

    inplace = {p: v for p, v in mon.connect_incarnations.items()
               if v["restarts"] > base["connect"].get(p, {"restarts": 0})["restarts"]}
    reasons = {p: {"restarts": v["restarts"], "last_terminated": v["last_terminated"]} for p, v in inplace.items()}
    add("no Connect container restarted", not inplace, f"restarted containers: {reasons or 'none'}")

    # keeper-insert: SanzuClickHouseInsertsRejected is NOT excused. Its rule reads ClickHouseProfileEvents_RejectedInserts,
    # which counts only "too many parts"; an INSERT that fails because Keeper is gone does not raise it (rule and runbook,
    # not seen on a server). If it fires in this test, that is a finding.
    firing = {n: e for n, e in mon.alerts.items() if e["firing"]}
    integrity = sorted(n for n in firing if n in INTEGRITY_ALERTS)
    excused, why = False, ""
    if integrity and "drain_started" in fault_info:
        excused, why = drain_alert_expected(integrity, all(ok for _, ok, _ in checks), unverified_reasons(logs))
    add("no integrity alert fired" + (" -- except the documented one of a drained ClickHouse server" if excused else ""),
        not integrity or excused, f"integrity alerts that fired: {integrity or 'none'}" + (f"; {why}" if why else ""))

    info = {
        "alerts": {n: {"first": ts(e["first"]), "last": ts(e["last"]), "states": sorted(e["states"]),
                       "labels": sorted(e["labels"])[:4]} for n, e in sorted(mon.alerts.items())},
        "pod_events": [f"{ts(t)} {text}" for t, text in mon.pod_events],
        "connect_incarnations": mon.connect_incarnations,
        "goflow": {p: dict(g) for p, g in mon.goflow.items()},
        "monitor_errors": mon.errors[:20],
        "fault": fault_info,
    }
    return checks, info


def unverified_reasons(logs):
    """The reason of every count of sanzu_sink_rollups_unverified_total in the Connect logs: the sink writes one WARN
    with the attribute verify_rollups for each (docs/operations-runbook.md). "?" = such a line without a reason."""
    out = []
    for f in logs:
        with open(f, errors="replace") as fh:
            for l in fh:
                if "verify_rollups=" in l:
                    m = re.search(r"\breason=(\w+)", l)
                    out.append(m.group(1) if m else "?")
    return out


def drain_alert_expected(integrity, others_ok, reasons):
    """-> (expected, why). Experiment drain only. The drain can evict a ClickHouse replica together with the Connect that
    wrote to it; the log that proves the last INSERTs' rollups is then away with the replica, and the new Connect counts
    them as no_log (docs/operations-runbook.md, "After a ClickHouse crash or a node drain"). Expected only if this is the
    one integrity alert, every count is of that kind, and every other check passed (raw = Kafka, rollups = raw)."""
    if integrity != ["SanzuSinkUnverified"]:
        return False, "another integrity alert than SanzuSinkUnverified"
    if not reasons:
        return False, "no WARN with verify_rollups in the Connect logs explains it"
    other = sorted(set(reasons) - {"no_log", "not_in_claim"})
    if other:
        return False, f"counted for another reason than a missing server log: {other}"
    if not others_ok:
        return False, "another check failed"
    return True, f"expected: {len(reasons)} count(s), reasons {sorted(set(reasons))}, and every other check passed"


def wait_no_integrity_alert(lab, timeout=2400):
    """An alert of the experiment before stays up for 30 minutes; it must not count for this one."""
    t0 = now()
    while True:
        r = lab.cl.prom('ALERTS{alertstate="firing"}')
        up = sorted({x["metric"].get("alertname") for x in r} & INTEGRITY_ALERTS)
        if not up:
            return
        if now() - t0 > timeout:
            raise RunError(f"integrity alerts still firing before the experiment: {up}")
        log(f"waiting for alerts from before this experiment to clear: {up}")
        time.sleep(60)


def log_line_time(line):
    """Epoch seconds of a `kubectl logs --timestamps` line (RFC 3339, nanoseconds), or None. The kubelet writes its
    node's local time: "Z" on a node in UTC, else an offset such as -07:00."""
    m = re.match(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?(Z|[+-]\d\d:\d\d)", line)
    if not m:
        return None
    t = datetime.datetime.fromisoformat(m.group(1) + m.group(3).replace("Z", "+00:00")).timestamp()
    return t + (float(m.group(2)) if m.group(2) else 0.0)


def run_provenance(lab, base, end_time, committed):
    """clickhouse/audit/provenance.py against one ready ClickHouse pod through a port-forward."""
    ready = lab.ch_ready_pods()
    if not ready:
        return {"ok": False, "detail": "no ready ClickHouse pod"}
    pod = ready[min(ready)]
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    pw = run(lab.cl.kube + ["-n", lab.cl.ns, "get", "secret", lab.a.users_secret, "-o",
                            "jsonpath={.data.admin-password}"]).strip()
    import base64
    pw = base64.b64decode(pw).decode()
    pf = subprocess.Popen(lab.cl.kube + ["-n", lab.cl.ns, "port-forward", f"pod/{pod}", f"{port}:8123"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", port), 0.3).close()
                break
            except OSError:
                time.sleep(0.2)
        cfile = os.path.join(lab.a.tmpdir, f"committed-{stamp()}.txt")
        with open(cfile, "w") as f:
            for p, o in sorted(committed.items()):
                if o >= 0:
                    f.write(f"{p} {o}\n")
        env = dict(os.environ, CLICKHOUSE_URL=f"http://127.0.0.1:{port}", CLICKHOUSE_USER="sanzu_admin",
                   CLICKHOUSE_PASSWORD=pw)
        cmd = [sys.executable, "-I", os.path.join(ROOT, "clickhouse", "audit", "provenance.py"),
               "--from", str(int(base["time"]) - 300), "--to", str(int(end_time) + 120),
               "--committed", cfile, "--json"]
        p = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=1800)
        try:
            tot = json.loads(p.stdout)["totals"]
        except (ValueError, KeyError):
            return {"ok": False, "detail": f"rc={p.returncode} {p.stderr.strip()[:300]} {p.stdout.strip()[:300]}"}
        bad = {k: v for k, v in tot.items() if k in ("duplicate_rows", "missing", "unexplained", "reused_offsets",
                                                    "conflicting_pairs") and v}
        return {"ok": p.returncode == 0 and not bad, "totals": tot,
                "detail": f"rc={p.returncode} totals {tot}"}
    finally:
        pf.terminate()


# ----------------------------------------------------------------------------------------------------------
# Faults
# ----------------------------------------------------------------------------------------------------------
def fault_drain(lab, mon):
    cl, a = lab.cl, lab.a
    nodes = {n["metadata"]["name"]: n for n in cl.jget("get", "nodes")["items"]}
    count = {}
    for p in cl.pods():
        if p["status"].get("phase") in ("Running", "Pending") and p["spec"].get("nodeName"):
            count[p["spec"]["nodeName"]] = count.get(p["spec"]["nodeName"], 0) + 1
    workers = {n: c for n, c in count.items()
               if "node-role.kubernetes.io/control-plane" not in nodes[n]["metadata"].get("labels", {})
               and "node-role.kubernetes.io/master" not in nodes[n]["metadata"].get("labels", {})}
    node = a.node or max(workers, key=workers.get)
    info = {"node": node, "sanzu_pods_per_node": count,
            "pods_on_node": sorted(p["metadata"]["name"] for p in cl.pods() if p["spec"].get("nodeName") == node
                                   and p["status"].get("phase") in ("Running", "Pending"))}
    bare = [f"{q['metadata']['namespace']}/{q['metadata']['name']}"
            for q in cl.jget("get", "pods", "-A", "--field-selector", f"spec.nodeName={node}")["items"]
            if not q["metadata"].get("ownerReferences") and q["status"].get("phase") in ("Running", "Pending")]
    info["pods_without_controller"] = bare
    if bare and not a.force_drain:
        raise RunError(f"kubectl drain would refuse {node}: pods without a controller {bare} (a drain deletes them for "
                       f"good). Remove them yourself or pass --force-drain.")
    log(f"FAULT drain: {node} hosts {count.get(node)} Sanzu pods ({count}): {info['pods_on_node']}")
    log("PDBs: " + cl.k("-n", cl.ns, "get", "pdb", "--no-headers").replace("\n", " | "))
    t0 = now()
    cmd = cl.kube + ["drain", node, "--ignore-daemonsets", "--delete-emptydir-data",
                     f"--timeout={a.drain_timeout}s"] + (["--force"] if a.force_drain else [])
    log("running: " + " ".join(cmd))
    out = open(os.path.join(a.tmpdir, f"drain-{stamp()}.out"), "w+")
    p = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, text=True)
    info["drain_started"] = ts(t0)
    try:
        # the drain command may block (PDB, local-path volumes pin a pod to its node): hold, then end it
        while p.poll() is None and now() - t0 < a.drain_hold:
            time.sleep(2)
        if p.poll() is None:
            log(f"drain still running after the hold of {a.drain_hold}s: stopping it and uncordoning")
            info["drain_completed"] = False
            p.terminate()
            try:
                p.wait(20)
            except subprocess.TimeoutExpired:
                p.kill()
        else:
            info["drain_completed"] = p.returncode == 0
            info["drain_rc"] = p.returncode
            info["drain_seconds"] = round(now() - t0, 1)
            log(f"drain returned rc={p.returncode} after {info['drain_seconds']}s")
            rest = a.drain_hold - (now() - t0)
            if rest > 0:
                log(f"node stays cordoned for another {int(rest)}s (--drain-hold {a.drain_hold})")
                time.sleep(rest)
    finally:
        out.flush()
        out.seek(0)
        text = out.read()
        info["drain_output"] = text.strip().splitlines()[-40:]
        for line in text.strip().splitlines()[-40:]:
            log("drain| " + line)
        uncordon(cl, node)
    info["uncordoned"] = ts()
    info["cordoned_seconds"] = round(now() - t0, 1)
    return info


def uncordon(cl, node):
    cl.k("uncordon", node, check=False)
    n = cl.jget("get", "node", node)
    ok = not n["spec"].get("unschedulable")
    log(f"uncordon {node}: schedulable={ok}")
    if not ok:
        raise RunError(f"node {node} is still cordoned: run kubectl uncordon {node}")


def fault_kafka(lab, mon):
    cl, a = lab.cl, lab.a
    k = lab.kafka.read()
    leaders = {}
    for p, b in k["leader"].items():
        leaders.setdefault(b, []).append(p)
    busiest = max(k["hw"], key=lambda p: k["hw"][p] - lab.base_hw.get(p, 0)) if lab.base_hw else max(k["hw"], key=k["hw"].get)
    pod = a.broker or f"{a.broker_prefix}-{k['leader'].get(busiest, 0)}"
    info = {"pod": pod, "busiest_partition": busiest, "partition_leaders": {str(p): b for p, b in k["leader"].items()}}
    log(f"FAULT kafka-broker: delete pod {pod} (leader of the busiest partition {busiest}; leaders {leaders})")
    out = cl.k("-n", cl.ns, "delete", "pod", pod, "--wait=false")
    info["kubectl"] = out.strip()
    log(out.strip())
    return info


def fault_keeper(lab, mon):
    cl, a = lab.cl, lab.a
    modes = {}
    for p in sorted(cl.pods(a.keeper_selector), key=lambda p: p["metadata"]["name"]):
        name = p["metadata"]["name"]
        out = cl.k("-n", cl.ns, "exec", name, "--", "sh", "-c", "echo srvr | nc localhost 2181", check=False)
        m = re.search(r"Mode:\s*(\w+)", out)
        modes[name] = m.group(1) if m else "?"
    pod = a.keeper or next((n for n, m in modes.items() if m == "leader"), sorted(modes)[0])
    info = {"pod": pod, "modes": modes}
    log(f"FAULT keeper: delete pod {pod} (modes {modes})")
    out = cl.k("-n", cl.ns, "delete", "pod", pod, "--wait=false")
    info["kubectl"] = out.strip()
    log(out.strip())
    return info



# ---- keeper-insert (test K) -----------------------------------------------------------------------------------
SAMPLER = ('while :; do s=$(echo mntr | nc -w1 localhost 2181 2>/dev/null | awk \'/zk_server_state/{print $2}\'); '
           'echo "$(date +%s.%N) ${s:-none}"; sleep 0.2; done')


class QuorumSampler:
    """One long `kubectl exec` in the surviving Keeper pod: prints its own time and its mntr state about every 0.2 s."""

    def __init__(self, cl, pod):
        self.pod, self.lines = pod, []
        self.p = subprocess.Popen(cl.kube + ["-n", cl.ns, "exec", pod, "--", "sh", "-c", SAMPLER],
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.t = threading.Thread(target=self._read, daemon=True)
        self.t.start()

    def _read(self):
        for line in self.p.stdout:
            self.lines.append(line.strip())

    def stop(self):
        if self.p.poll() is None:
            self.p.terminate()
        self.t.join(5)
        return keeper_hit.parse_samples(self.lines)


class KeeperMemory(threading.Thread):
    """Memory of the Keeper pods every 10 s (kubectl top); sets `over` when one passes the limit."""

    def __init__(self, cl, selector, limit_mib):
        super().__init__(daemon=True)
        self.cl, self.selector, self.limit = cl, selector, limit_mib
        self.samples, self.errors, self.over = [], [], None
        self.stop_ev = threading.Event()

    def read(self):
        out = self.cl.k("-n", self.cl.ns, "top", "pod", "-l", self.selector, "--no-headers", timeout=30)
        res = {}
        for line in out.splitlines():
            f = line.split()
            if len(f) >= 3:
                res[f[0]] = keeper_hit.parse_mem(f[2])
        return res

    def run(self):
        while not self.stop_ev.is_set():
            try:
                m = self.read()
                self.samples.append((now(), m))
                o = keeper_hit.memory_stop(m, self.limit)
                if o and not self.over:
                    self.over = o
            except Exception as e:
                self.errors.append(f"{ts()} {e}")
            self.stop_ev.wait(10)

    def stop(self):
        self.stop_ev.set()
        if self.is_alive():
            self.join(timeout=35)


def date_reading(cl, pod, container=None):
    """(pod's `date +%s.%N`, local time before, local time after) for the clock difference."""
    a = now()
    args = ["-n", cl.ns, "exec", pod] + (["-c", container] if container else []) + ["--", "date", "+%s.%N"]
    out = cl.k(*args, timeout=30)
    b = now()
    return float(out.strip()), a, b


def keeper_modes(cl, selector):
    modes = {}
    for p in sorted(cl.pods(selector), key=lambda p: p["metadata"]["name"]):
        name = p["metadata"]["name"]
        out = cl.k("-n", cl.ns, "exec", name, "--", "sh", "-c", "echo srvr | nc localhost 2181", check=False)
        m = re.search(r"Mode:\s*(\w+)", out)
        modes[name] = (m.group(1) if m else "?")
    return modes


def keeper_ready(cl, selector):
    return {p["metadata"]["name"]: p["metadata"]["uid"] for p in cl.pods(selector)
            if p["status"].get("phase") == "Running" and not p["metadata"].get("deletionTimestamp")
            and (p["status"].get("containerStatuses") or []) and all(c.get("ready") for c in p["status"]["containerStatuses"])}


def keeper_whole(lab, timeout):
    """Wait until all three Keeper pods are Ready, exactly one leader, and no replica is read-only. -> seconds."""
    cl, a, t0 = lab.cl, lab.a, now()
    last = None
    while now() - t0 < timeout:
        ready = keeper_ready(cl, a.keeper_selector)
        modes = keeper_modes(cl, a.keeper_selector) if len(ready) == 3 else {}
        leaders = [n for n, m in modes.items() if m == "leader"]
        rs = lab.replica_state()
        ro = [f"{s}-{r}" for (s, r), v in rs.items() if v.get("error") or v["readonly"]]
        state = (len(ready), tuple(sorted(modes.items())), tuple(ro), len(rs))
        if state != last:
            log(f"keeper wait: Ready {len(ready)}/3, modes {modes or '-'}, read-only/unanswering replicas {ro or 'none'}")
            last = state
        if len(ready) == 3 and len(leaders) == 1 and not ro and len(rs) == lab.expected_replicas:
            return now() - t0
        time.sleep(2)
    raise RunError(f"Keeper not whole after {timeout}s: {last}")


def connect_scale(cl, a, n):
    cl.k("-n", cl.ns, "scale", "deploy", a.connect_deploy, f"--replicas={n}")


def connect_replicas(cl, a):
    return int(cl.k("-n", cl.ns, "get", "deploy", a.connect_deploy, "-o", "jsonpath={.spec.replicas}").strip() or 0)


def wait_connect_gone(cl, a, timeout=300):
    t0 = now()
    while now() - t0 < timeout:
        if not cl.pods(a.connect_selector):
            return
        time.sleep(3)
    raise RunError("Connect pods did not go away after scale 0")


def keeper_round(lab, rnd, mem):
    """One round: the fault, the recovery. -> info dict with the quorum intervals of this round."""
    cl, a = lab.cl, lab.a
    ready = keeper_ready(cl, a.keeper_selector)
    modes = keeper_modes(cl, a.keeper_selector)
    leaders = [n for n, m in modes.items() if m == "leader"]
    if len(ready) != 3 or len(modes) != 3 or len(leaders) != 1:
        raise RunError(f"round {rnd}: before the fault all three Keeper pods must be Ready with one leader; "
                       f"Ready {sorted(ready)}, modes {modes}: stopping")
    followers = [n for n in sorted(modes) if n not in leaders]
    survivor, victims = followers[0], [leaders[0], followers[1]]
    # clocks: the sampler pod against the two other Keeper pods and every ClickHouse pod
    sv = date_reading(cl, survivor)
    others = {pod: date_reading(cl, pod) for pod in sorted(modes) if pod != survivor}
    chs = {pod: date_reading(cl, pod, "clickhouse") for pod in lab.ch_ready_pods().values()}
    skew, skew_detail = keeper_hit.clock_difference(sv, dict(others, **chs))
    sv_off = sv[0] - (sv[1] + sv[2]) / 2.0     # survivor clock - local clock
    offsets = {pod: (r[0] - (r[1] + r[2]) / 2.0) - sv_off for pod, r in others.items()}   # pod clock - survivor clock
    log(f"round {rnd}: survivor {survivor} (never deleted), victims {victims}; clock difference to the other Keeper pods "
        f"and the ClickHouse pods {skew:.3f}s {skew_detail}")
    # the first loss is timed by all three pods (a follower alone answers until its election timeout)
    samplers = {pod: QuorumSampler(cl, pod) for pod in modes}
    survivor_sampler = samplers[survivor]

    def by_pod():
        return {pod: keeper_hit.parse_states(list(sm.lines)) for pod, sm in samplers.items()}

    def stop_all():
        for sm in samplers.values():
            sm.stop()   # a victim's exec ends when its container stops: expected, not an error

    msg = ""
    for _ in range(40):  # a parsed sample with a working quorum must exist before the delete
        ok_, msg = keeper_hit.prefault_check(by_pod(), survivor, offsets)
        if ok_:
            break
        time.sleep(0.5)
    else:
        raw = {pod: list(sm.lines)[:2] for pod, sm in samplers.items()}
        stop_all()
        raise RunError(f"round {rnd}: {msg}; first raw lines {raw}; needs `nc`, `awk` and `date +%s.%N` in the Keeper "
                       f"image: stopping before the fault")
    info = {"round": rnd, "survivor": survivor, "victims": victims, "skew": skew, "skew_detail": skew_detail,
            "deletes": [], "delete_starts": [], "offsets": offsets}
    t_fault = now()
    info["fault_start"] = t_fault
    try:
        info["delete_starts"].append(now())
        out = cl.k("-n", cl.ns, "delete", "pod", *victims, "--wait=false")
        info["deletes"].append((ts(), list(victims)))
        log(f"FAULT keeper-insert round {rnd}: {out.strip().replace(chr(10), ' | ')}")
        old_uid = {v: ready[v] for v in victims}
        while now() - t_fault < a.quorum_down:
            keeper_abort(lab)
            cur = keeper_ready(cl, a.keeper_selector)
            again = [v for v in victims if v in cur and cur[v] != old_uid[v]]
            # never the surviving pod, whatever the list says
            again = [v for v in again if v != survivor]
            if again:
                info["delete_starts"].append(now())
                cl.k("-n", cl.ns, "delete", "pod", *again, "--wait=false", check=False)
                info["deletes"].append((ts(), again))
                for v in again:
                    old_uid[v] = cur[v]
                log(f"  Ready again, deleted again: {again}")
            time.sleep(1)
        info["fault_seconds"] = round(now() - t_fault, 1)
        log(f"{a.quorum_down}s are over: no further deletes; waiting for Keeper to be whole")
        info["whole_after_seconds"] = round(keeper_whole(lab, a.recovery_timeout), 1)
    finally:
        states = by_pod()
        stop_all()
    samples = keeper_hit.parse_samples(list(survivor_sampler.lines))
    info["samples"] = len(samples)
    # first_bad and back come from the survivor; last_ok from the three pods (the survivor alone says it too late)
    timeline = keeper_hit.working_timeline(states, survivor, offsets)
    intervals = keeper_hit.refine_last_ok(keeper_hit.quorum_intervals(samples), timeline)
    # later losses of the round: the start of the delete call before the loss, in the survivor's clock
    info["intervals"] = keeper_hit.apply_delete_times(intervals, [d + sv_off for d in info["delete_starts"]])
    info["recovered_at"] = now()
    log(f"round {rnd}: {len(samples)} quorum samples; losses (last_ok, first_bad, back): "
        f"{[(round(i['last_ok'], 3), round(i['first_bad'], 3), i['back'] and round(i['back'], 3)) for i in info['intervals']]}")
    if not info["intervals"]:
        log(f"round {rnd}: the sampler saw NO quorum loss: this round shows nothing")
    return info


def restore_connect(lab):
    """Put Connect back to the count it had before --backlog-cmd scaled it to 0 (every exit path calls this)."""
    cl, a = lab.cl, lab.a
    saved = getattr(lab, "connect_saved", None)
    if saved is None:
        return
    try:
        connect_scale(cl, a, saved)
        lab.connect_saved = None
        log(f"backlog: Connect restored to {saved}")
    except Exception as e:
        print(f"RESTORE Connect to {saved} FAILED: {e}: run kubectl -n {cl.ns} scale deploy "
              f"{a.connect_deploy} --replicas={saved}", file=sys.stderr)


def keeper_abort(lab):
    """Called by the waits: the Keeper memory guard stops the run (kubectl top, every 10 s, whole run)."""
    mem = getattr(lab, "kmem", None)
    if mem and mem.over:
        raise RunError(f"Keeper {mem.over[0]} uses {mem.over[1]:.0f} MiB, above --keeper-max-mib {lab.a.keeper_max_mib}: "
                       f"stopping the run")


def fault_keeper_insert(lab, mon):
    cl, a = lab.cl, lab.a
    log("keeper-insert: one run covers an outage of --quorum-down seconds only, NOT an outage of more than 10 minutes "
        "(sink review finding B1)")
    info = {"rounds": [], "backlog": bool(a.backlog_cmd)}
    mem = lab.kmem
    try:
        for rnd in range(1, a.rounds + 1):
            if a.backlog_cmd:
                saved = connect_replicas(cl, a)
                log(f"backlog: Connect {saved} -> 0")
                lab.connect_saved = saved
                connect_scale(cl, a, 0)
                wait_connect_gone(cl, a)
                log(f"backlog: running {a.backlog_cmd}")
                run(shlex.split(a.backlog_cmd), timeout=a.recovery_timeout * 2)
                log(f"backlog: Connect 0 -> {saved}")
                connect_scale(cl, a, saved)
                lab.connect_saved = None
                log("backlog: fault in 20 s")
                time.sleep(20)
            info["rounds"].append(keeper_round(lab, rnd, mem))
    finally:
        restore_connect(lab)
    info["fault_start"] = info["rounds"][0]["fault_start"]
    info["recovery_end"] = info["rounds"][-1]["recovered_at"]
    return info


def require_sanzu_unit(lab):
    """keeper-insert runs only on the merged tree: the raw-unit proof reads sanzu.flows_local.sanzu_unit. Checked on every
    ready replica before the fault, not in the analysis after it."""
    missing = [pod for pod in lab.ch_ready_pods().values()
               if lab.cl.ch(pod, "SELECT count() FROM system.columns WHERE database = 'sanzu' AND table = 'flows_local' "
                                 "AND name = 'sanzu_unit'")[0][0] == "0"]
    if missing:
        raise RunError(f"keeper-insert needs the column sanzu.flows_local.sanzu_unit (migration 0215, the merged tree); "
                       f"missing on {missing}: not starting")


def unverified_total(lab, window=None):
    """sum of sanzu_sink_rollups_unverified_total over the Connect pods; with window (s) the sum of each pod's maximum
    over that window (a counter born at 1 is seen). None when Prometheus has no such series."""
    q = ("sum(max_over_time(sanzu_sink_rollups_unverified_total[%ds]))" % window if window
         else "sum(sanzu_sink_rollups_unverified_total)")
    r = lab.cl.prom(q)
    return float(r[0]["value"][1]) if r else None


def read_inserts(lab, t_from):
    """INSERT rows of sanzu_ingest from system.query_log of every ready replica, merged by initial_query_id."""
    sql = ("SELECT initial_query_id, query_id, toUnixTimestamp64Micro(query_start_time_microseconds), "
           "toUnixTimestamp64Micro(event_time_microseconds), exception_code, "
           "Settings['insert_deduplication_token'] FROM system.query_log "
           f"WHERE event_time >= toDateTime({int(t_from)}) AND query_kind = 'Insert' AND type != 'QueryStart' "
           "AND (user = 'sanzu_ingest' OR initial_user = 'sanzu_ingest')")
    merged = {}
    for key, pod in sorted(lab.ch_ready_pods().items()):
        for qid0, qid, st, en, code, tok in lab.cl.ch(pod, sql, timeout=300):
            m = merged.setdefault(qid0, {"qid": qid0, "query_ids": set(), "start_us": int(st), "end_us": int(en),
                                          "code": 0, "token": ""})
            m["query_ids"].add(qid)
            m["start_us"], m["end_us"] = min(m["start_us"], int(st)), max(m["end_us"], int(en))
            m["code"] = m["code"] or int(code)
            m["token"] = m["token"] or tok
    out = []
    for m in merged.values():
        m["query_ids"] = sorted(m["query_ids"] | {m["qid"]})
        out.append(m)
    return out


def read_parts_and_units(lab, t_from, inserts):
    """({query_id: NewPart rows}, {(shard from 1, sanzu_unit): rows in raw}) from all replicas."""
    parts, units = {}, {}
    wanted = {}   # shard from 1 -> {(partition, day, unit)}: units are numbered per cell (partition, day, shard)
    for i in inserts:
        tok = keeper_hit.parse_token(i.get("token"))
        if i["code"] and tok:
            wanted.setdefault(tok["shard"], set()).add((tok["partition"], tok["day"], keeper_hit.token_unit(i["token"])))
    done_shard = set()
    for (shard, rep), pod in sorted(lab.ch_ready_pods().items()):
        for qid, n in lab.cl.ch(pod, "SELECT query_id, count() FROM system.part_log WHERE event_type = 'NewPart' "
                                     f"AND database = 'sanzu' AND table = 'flows_local' "
                                     f"AND event_time >= toDateTime({int(t_from)}) GROUP BY query_id", timeout=300):
            parts[qid] = parts.get(qid, 0) + int(n)
        if shard not in done_shard and wanted.get(shard + 1):
            done_shard.add(shard)
            lst = ",".join(str(u) for u in sorted({c[2] for c in wanted[shard + 1]}))
            for p_, day, u, n in lab.cl.ch(pod, "SELECT kafka_partition, toYYYYMMDD(time_received), sanzu_unit, count() "
                                                f"FROM sanzu.flows_local WHERE sanzu_unit IN ({lst}) "
                                                "GROUP BY kafka_partition, toYYYYMMDD(time_received), sanzu_unit",
                                           timeout=300):
                units[(shard + 1, int(p_), int(day), int(u))] = int(n)
    return parts, units


def keeper_analysis(lab, t_from, fault_info):
    """Classify the INSERTs of the run. -> (res, raw_units, lines)"""
    intervals, skew = [], 0.0
    for r in fault_info["rounds"]:
        intervals += r["intervals"]
        skew = max(skew, r["skew"])
    inserts = read_inserts(lab, t_from)
    parts, units = read_parts_and_units(lab, t_from, inserts)
    res = keeper_hit.classify(inserts, parts, units, intervals, skew)
    fault_info["insert_rate_line"] = keeper_hit.insert_rate_line(inserts, fault_info["fault_start"])
    return res, units, intervals, skew, len(inserts)


FAULTS = {"drain": fault_drain, "kafka-broker": fault_kafka, "keeper": fault_keeper, "audit": None,
          "keeper-insert": fault_keeper_insert}


# ----------------------------------------------------------------------------------------------------------
# One experiment
# ----------------------------------------------------------------------------------------------------------
def experiment(lab, name):
    a = lab.a
    stamp0 = stamp()
    prefix = os.path.join(a.results, f"k8s-chaos-{stamp0}-{name}")
    REPORT.lines.clear()
    log(f"===== experiment {name} =====")
    cl = lab.cl
    log("image: " + cl.k("-n", cl.ns, "get", "deploy", a.connect_deploy, "-o",
                         "jsonpath={.spec.template.spec.containers[0].image}"))
    log("nodes: " + cl.k("get", "nodes", "--no-headers").replace("\n", " | "))
    lab.preflight()
    wait_no_integrity_alert(lab)
    try:
        if lab.gen:
            lab.gen.pause()
        k0, secs = lab.wait_settled("start")
        log(f"quiesced after {secs:.0f}s; START COUNTS")
        lab.base_hw = dict(k0["hw"])
        base = snapshot(lab, k0["hw"], "start")
        log(f"  Kafka end offsets {sum(k0['hw'].values())} {dict(sorted(k0['hw'].items()))}, committed {dict(sorted(k0['committed'].items()))}")
        log(f"  raw rows per replica {({k: v['raw_total'] for k, v in base['counts']['per_replica'].items()})}")
        log(f"  rollup sums per replica {({k: v['rollup_total'] for k, v in base['counts']['per_replica'].items()})}")
        log(f"  goflow2 counters {base['goflow']}")
        log(f"  Connect pods {base['connect']}")
        kx = None
        if name == "keeper-insert":
            require_sanzu_unit(lab)
            lab.kmem = KeeperMemory(cl, a.keeper_selector, a.keeper_max_mib)
            if a.backlog_cmd:
                try:
                    lab.kmem.read()
                except Exception as e:
                    raise RunError(f"--backlog-cmd needs the Keeper memory guard and `kubectl top` failed: {e}")
            lab.kmem.start()
            lab.abort_check = lambda: keeper_abort(lab)
            kx = {"goflow_na": bool(a.backlog_cmd), "unverified_before": unverified_total(lab)}
            log(f"  sanzu_sink_rollups_unverified_total {kx['unverified_before']}")
        mon = Monitor(cl, lab.kafka, base["goflow"])
        mon.sample_pods()
        mon.pod_events.clear()
        mon.start()
        logs = LogStreamer(cl, prefix + "-connect", a.connect_selector)
        logs.start()
        glogs = LogStreamer(cl, prefix + "-goflow2", a.goflow_selector)
        glogs.start()
        started = now()
        fault_info = {}
        if lab.gen:
            lab.gen.resume()
        log(f"traffic for {a.warm}s before the fault")
        time.sleep(a.warm)
        t_fault = now()
        try:
            if FAULTS[name]:
                fault_info = FAULTS[name](lab, mon)
                if kx:
                    kx.update(fault_start=fault_info["fault_start"], recovery_end=fault_info["recovery_end"])
                rec = lab.wait_ready(f"recovery after {name}", a.recovery_timeout)
                fault_info["recovery_seconds_after_fault_end"] = round(rec, 1)
                fault_info["fault_to_all_ready_seconds"] = round(now() - t_fault, 1)
                log(f"RECOVERED: every pod Ready {now() - t_fault:.0f}s after the fault started")
            log(f"traffic for {a.post}s after recovery")
            time.sleep(a.post)
        finally:
            if lab.gen:
                lab.gen.pause()
        k1, secs = lab.wait_settled("end")
        log(f"DRAINED after {secs:.0f}s (offsets still {a.stable}s, lag 0, replicas converged)")
        # the sink may still be confirming/healing: audit until the counts converge (bounded), report how long
        t_audit = now()
        attempt = 0
        while True:
            attempt += 1
            end = snapshot(lab, k0["hw"], "end")
            prov = run_provenance(lab, base, end["time"], end["kafka"]["committed"])
            if kx:
                kx["unverified_after"] = max(filter(lambda v: v is not None, [
                    unverified_total(lab), unverified_total(lab, int(now() - base["time"]) + 60)]), default=None)
            checks, info = evaluate(lab, base, end, mon, started, now(), logs.files_now(), fault_info, prov,
                                    glogs.files_now(), kx)
            failing = [c for c in checks if not c[1]]
            if not failing or now() - t_audit > a.audit_retry or attempt >= 6:
                break
            log(f"audit attempt {attempt}: {len(failing)} check(s) failing ({'; '.join(c[0][:45] for c in failing)}), "
                f"retrying in 20s (the sink may still be confirming, replicas fetching)")
            time.sleep(20)
        mon.stop()
        end_logs = logs.stop() + glogs.stop()
        info["audit_attempts"] = attempt
        info["audit_seconds"] = round(now() - t_audit, 1)
    finally:
        if lab.gen:
            lab.gen.resume()
        lab.abort_check = None
        if getattr(lab, "kmem", None):
            lab.kmem.stop()
        restore_connect(lab)
    hit_lines, lab.keeper_exit = [], None
    if kx:
        mem = lab.kmem
        peak = max([v for _, m in mem.samples for v in m.values()] or [0])
        fault_info["keeper_memory_mib"] = [(ts(t), m) for t, m in mem.samples]
        fault_info["keeper_memory_peak_mib"] = peak
        fault_info["keeper_memory_errors"] = mem.errors[:5]
        checks.append(("Keeper memory stayed below --keeper-max-mib for the whole run",
                       bool(mem.samples) and peak <= a.keeper_max_mib,
                       f"peak {peak:.0f} MiB of {a.keeper_max_mib}, {len(mem.samples)} samples (every 10 s)"
                       + (f"; errors {mem.errors[:2]}" if mem.errors else "")))
        res, units, intervals, skew, n_ins = keeper_analysis(lab, base["time"] - 5, fault_info)
        checks_ok = all(ok for _, ok, _ in checks)
        lab.keeper_exit = keeper_hit.exit_status(res, checks_ok)
        hit_lines = [fault_info["insert_rate_line"]] + keeper_hit.format_result(res, units, checks_ok)
        fault_info["classes"] = {k: [{x: (sorted(v) if isinstance(v, set) else v) for x, v in e.items()} for e in res[k]]
                                 for k in res}
        fault_info["inserts_read"] = n_ins
        fault_info["skew"] = skew
    log("")
    log(f"RESULTS {name}:")
    for n, ok, detail in checks:
        log(f"  {'PASS' if ok else 'FAIL'}  {n}")
        log(f"        {detail}")
    for line in hit_lines:
        log("  " + line)
    if kx:
        log("  note: this run covers an outage of --quorum-down seconds only, not an outage of more than 10 minutes (B1)")
    log("ALERTS during the experiment (excluding lab alerts): " +
        (json.dumps(info["alerts"], indent=1) if info["alerts"] else "none"))
    log("POD EVENTS:")
    for e in info["pod_events"]:
        log("  " + e)
    log("CONNECT incarnations: " + json.dumps(info["connect_incarnations"], indent=1))
    for f in end_logs:
        log(f"Connect log kept: {os.path.relpath(f, ROOT)}")
    with open(prefix + ".txt", "w") as f:
        f.write("\n".join(REPORT.lines) + "\n")
    with open(prefix + ".json", "w") as f:
        json.dump({"experiment": name, "start": base, "end": end, "provenance": prov, "info": info,
                   "checks": [{"name": n, "ok": ok, "detail": d} for n, ok, d in checks]}, f, indent=1,
                  default=str)
    log(f"results: {os.path.relpath(prefix, ROOT)}.txt/.json")
    return all(ok for _, ok, _ in checks)


def build_parser(positional=True):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog=__doc__)
    if positional:
        ap.add_argument("experiments", nargs="+", choices=["drain", "kafka-broker", "keeper", "keeper-insert", "audit", "all"])
    ap.add_argument("--namespace", "-n", default="sanzu")
    ap.add_argument("--monitoring-namespace", default="monitoring")
    ap.add_argument("--prometheus", default="kube-prometheus-stack-prometheus", help="Prometheus Service name")
    ap.add_argument("--context", default=os.environ.get("KUBE_CONTEXT", ""))
    ap.add_argument("--gen", default="sanzu-k3s-gen-1,sanzu-k3s-gen-2",
                    help="docker containers of the traffic generators (paused/unpaused); '' = traffic is not controlled "
                         "(then the quiesce step can only succeed if there is none)")
    ap.add_argument("--gen-target", default="192.168.1.115",
                    help="address the generators send to (used only to start a generator that has disappeared)")
    ap.add_argument("--gen-run", default=GEN_RUN, help="command that starts one generator ({name}, {target})")
    ap.add_argument("--warm", type=int, default=90, help="traffic seconds before the fault")
    ap.add_argument("--post", type=int, default=120, help="traffic seconds after recovery")
    ap.add_argument("--stable", type=int, default=45, help="seconds Kafka offsets must stand still to count as drained")
    ap.add_argument("--settle-timeout", type=int, default=900)
    ap.add_argument("--recovery-timeout", type=int, default=900)
    ap.add_argument("--audit-retry", type=int, default=300, help="seconds the audit may retry while counts converge")
    ap.add_argument("--drain-timeout", type=int, default=300, help="kubectl drain --timeout")
    ap.add_argument("--drain-hold", type=int, default=240, help="seconds the node stays drained before uncordon")
    ap.add_argument("--node", help="drain: node to drain (default: the worker running the most Sanzu pods)")
    ap.add_argument("--force-drain", action="store_true",
                    help="drain: pass --force (deletes pods that have no controller, e.g. a bare helper pod)")
    ap.add_argument("--broker", help="kafka-broker: pod to delete (default: leader of the busiest flows-raw partition)")
    ap.add_argument("--broker-prefix", default="sanzu-kafka-dual")
    ap.add_argument("--keeper", help="keeper: pod to delete (default: the current leader)")
    ap.add_argument("--quorum-down", type=int, default=45,
                    help="keeper-insert: seconds the two Keeper pods are kept down (deleted again whenever Ready)")
    ap.add_argument("--rounds", type=int, default=1, help="keeper-insert: fault rounds")
    ap.add_argument("--backlog-cmd", default="",
                    help="keeper-insert: command that fills Kafka while Connect is at 0 (default: none)")
    ap.add_argument("--keeper-max-mib", type=int, default=400, help="keeper-insert: stop above this Keeper memory")
    ap.add_argument("--goflow-slack", type=int, default=0,
                    help="flows that may lie between goflow2's last scrape of a pod that went away and Kafka")
    ap.add_argument("--goflow-max-rate", type=int, default=100,
                    help="flows/s that can hide in the unscraped final seconds of a goflow2 pod that went away")
    ap.add_argument("--tolerate-waits", type=int, default=0, help="'claim is waiting' lines tolerated")
    ap.add_argument("--topic", default="flows-raw")
    ap.add_argument("--dlq-topic", default="flows-dlq")
    ap.add_argument("--group", default="sanzu-connect")
    ap.add_argument("--connect-deploy", default="sanzu-connect")
    ap.add_argument("--users-secret", default="sanzu-clickhouse-users")
    ap.add_argument("--connect-selector", default="app.kubernetes.io/component=connect,app.kubernetes.io/instance=sanzu")
    ap.add_argument("--goflow-selector", default="app.kubernetes.io/component=goflow2,app.kubernetes.io/instance=sanzu")
    ap.add_argument("--keeper-selector", default="clickhouse-keeper.altinity.com/chk=sanzu-keeper")
    ap.add_argument("--ch-selector", default="clickhouse.altinity.com/chi=sanzu")
    ap.add_argument("--kafka-exporter-selector", default="strimzi.io/name=sanzu-kafka-kafka-exporter")
    ap.add_argument("--results", default=os.path.join(ROOT, "docs", "benchmarks", "results"))
    return ap


def main(argv):
    ap = build_parser()
    a = ap.parse_args(argv)
    exps = ["drain", "kafka-broker", "keeper"] if "all" in a.experiments else a.experiments
    os.makedirs(a.results, exist_ok=True)
    a.tmpdir = os.environ.get("TMPDIR", "/tmp")
    lab = Lab(a)
    lab.base_hw = {}
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    results = {}
    lab.keeper_exit = None
    lock = keeper_hit.TestLock(lab.cl.k, a.namespace, f"chaos.py {' '.join(exps)} pid {os.getpid()}")
    try:
        lock.acquire()
    except (keeper_hit.LockBusy, RunError) as ex:
        print(f"REFUSED: {ex}", file=sys.stderr)
        return 2
    try:
        for e in exps:
            results[e] = experiment(lab, e)
            if e == "keeper-insert":
                results[e] = {0: True, 1: False, 3: "MISS"}[lab.keeper_exit]
    except (RunError, KeyboardInterrupt) as ex:
        print(f"\nRUN FAILED: {ex}", file=sys.stderr)
        for n in lab.cl.jget("get", "nodes")["items"]:
            if n["spec"].get("unschedulable"):
                print(f"node {n['metadata']['name']} is cordoned: uncordoning", file=sys.stderr)
                lab.cl.k("uncordon", n["metadata"]["name"], check=False)
        print("summary so far: " + json.dumps(results), file=sys.stderr)
        return 2
    finally:
        lock.release()
    print("\nSUMMARY: " + ", ".join(f"{k}={'MISS' if v == 'MISS' else 'PASS' if v else 'FAIL'}" for k, v in results.items()))
    if any(v == "MISS" for v in results.values()) and all(v is True or v == "MISS" for v in results.values()):
        return keeper_hit.KEEPER_RETURN_CODES["no_hit"]
    return 0 if all(v is True for v in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
