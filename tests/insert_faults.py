#!/usr/bin/env python3
"""Insert fault-injection test (`make test-insert-faults`; needs the running Docker stack).

Checks that no record Kafka acknowledged is missing from raw flows under the faults listed
below and that the three rollups agree with raw, and measures duplicates. It says nothing
about other faults. Commit-after-ack ordering is what connect-kill-ch-down tests. Method and
results: docs/benchmarks/insert-faults.md.

Each fault produces its own records into flows-raw: its own exporter addresses, one unique
src_addr per record (the sequence number) and known bytes/packets, so the generator traffic
that keeps running is never counted. The set of acknowledged IDs is read back from Kafka with
each record's partition and offset, and compared with the stored IDs, ID by ID. Faults (FAULTS, default all):

  retry-block   the same INSERT blocks sent again, concurrently, to both replicas, as
                sanzu_ingest: every copy must be deduplicated, raw and rollups (no fault;
                checks the pinned insert settings)
  ch-kill       SIGKILL a replica of shard 1 that runs an INSERT of Connect, part-way through a run
  connect-kill  pause Kafka so offsets cannot be committed, let Connect insert what it has
                fetched, SIGKILL Connect, unpause Kafka; the test checks that rows were
                stored whose offsets were not committed
  stall         `docker pause` clickhouse-01 for STALL_S, longer than Connect's 30 s timeout
  connect-kill-ch-down
                `docker pause` clickhouse-01, start Connect on the backlog, SIGKILL it while
                its INSERTs are unanswered (Kafka up): catches an offset committed before
                ClickHouse acknowledged
  keeper-stall  `docker pause` clickhouse-keeper for STALL_S: clickhouse-01 has the whole
                request but cannot commit it before Connect gives up and sends it again
  keeper-stall-nodedup
                the same, with replicated_deduplication_window=0 on flows_local and the
                rollups while it runs: the resend as it would be after the window expired
  retry-block-restart
                the rollup migration (0303, ALTER ... MODIFY QUERY on the views) applied again,
                then 4 blocks, each with its own insert_deduplication_token, sent as sanzu_ingest
                through sanzu.flows on both replicas and re-sent 3 times through both after each
                of: nothing, a restart of clickhouse-01 only (re-sent first through clickhouse-02),
                a restart of clickhouse-02, the migration applied once more. Raw and rollups
                must count every block once (an ALTER on a view changes its pushes' dedup token
                until a restart unless the migration renames it; docs/benchmarks/enricher-rollups.md)

  raise-forgotten
                a (partition, day) cell holds at least 2 units; with Connect stopped the top one is deleted from
                raw and every view target and its offsets are replayed WITHOUT raising the generation: the cell
                must hold for HOLD_S (reason unit_missing, and Connect's log says so), then, after a raise, drain
  delete-and-replay
                the documented operator procedure on a whole hour while one partition lags behind it: with
                replay_offsets.sh and the default --wait-minutes nothing may be sent before usable_from, then the
                hour is replayed exactly and the lagging partition read on. Before it the control: the same with a
                reset by hand (--to-datetime) must lose records, and the provenance audit must show it
  mv-fail-handover
                a second Connect stores rows in raw while its push to flows_5m fails (Code 395) and is killed before a
                retry succeeds; the first one takes its partitions over and must heal those rollups or count them
  keeper-outage `docker stop` clickhouse-keeper for KEEPER_OUTAGE_S (12 min: longer than the sink's 10-minute timers) while
                INSERTs wait in their Keeper commit (failpoint rmt_delay_commit_part). Such an INSERT leaves an Active
                part on one replica that Keeper does not list; ClickHouse detaches it after Keeper is back. Its rows must be
                stored again, not acknowledged on the strength of that part. Only when FAULTS names it
  empty-server  (one shard) clickhouse-02 is killed and comes back with empty volumes while Keeper still lists it. The
                operator's way out with the shipped scripts: raise_generation.sh --dropped-replica must refuse (5) and print one
                SYSTEM DROP REPLICA per missing table; those are run, then rebuild_tables.sh and a raise without the flag.
                Everything was on both servers before the kill, so nothing may be lost. Only when FAULTS names it,
                and only if DESTROY_SERVER_OF names the project of a stack that was started from this source tree
  shard-down    (SANZU_SHARDS=2 only, else skipped) both replicas of shard 2 stopped for SHARD_DOWN_S while records
                for both shards are produced: shard 2's records hold with no timeout, shard 1 goes on

Records are stamped in a closed hour, so the rollup reconciliation (sanzu.rollup_reconcile)
checks them: it is refreshed after each fault. At the end the test's rows are deleted from raw
and the rollups and the table settings are reset (also after a failure), and both are verified.

  missing     acknowledged IDs with no row
  duplicates  sum over the IDs of (rows - 1)

FAILS when an ID is missing from raw (either replica) or a row has an unknown ID, when a
stored row's bytes, packets, time_received or kafka_partition/kafka_offset differ from its
record's, when a rollup differs from the raw rows of the same replica (totals per exporter
and bucket: rollups keep no IDs; the records span 4 minutes across a 5-minute boundary), when the rollup reconciliation does not see the fault's rows or records another
difference than the tables show, when clickhouse/audit/provenance.py (run after each fault)
reports missing or unexplained offsets or disagrees with the ID count, when something reached
flows-dlq, when connect-kill-ch-down finds a committed offset whose record is not stored, when
keeper-stall shows no late INSERT or no deduplicated resend, when a fault did not take effect on any of its
FAULT_ATTEMPTS (3) attempts (each miss is judged, then re-armed with a fresh backlog), or (retry-block and
retry-block-restart only) on any duplicate.
Duplicates caused by faults are reported, not failed.

One difference between a rollup and raw does not fail: after ch-kill, when the rollup holds
exactly what was produced, raw holds more, and the reconciliation reports exactly that (per
replica and rollup: flows, bytes, packets). A rollup short of what was produced fails. An INSERT and its
materialized views are not crash-durable together (ClickHouse issue 104661). The test prints
"ch-kill: rollup divergence (crash-durability), detected by reconciliation".

In exactly-once mode the sink never uses a unit index twice, so after the test rows of a fault are deleted the
harness does what an operator must: with Connect stopped it raises the sink's generation
(clickhouse/raise_generation.sh --wait-minutes 0), then starts Connect. The new generation is in the report of the
fault ("generations"); a raise that fails fails the fault and Connect stays stopped until one succeeds.

Connect's logs are kept in EO_LOG_DIR (default .ci-logs/eo-faults/<UTC time>/): <fault>[#attempt].connect.log
at the end of each attempt, <fault>[#attempt].connect.<n>.log for a container removed before that, and
<fault>[#attempt].<clone>.log for each extra Connect.

Environment: RECORDS (150000 per fault), FAULTS (space separated), STALL_S (40), HOLD_S (300), SHARD_DOWN_S
(default replicated_deduplication_window_seconds + 300; 300 at least, shorter than the window = mechanics only), MV_MIGRATION
(the migration retry-block-restart applies again; default clickhouse/migrations/0303_enrich_rollups.sql),
ENV_FILE (./.env), REPORT_JSON (write the results there), KEEP=1 (leave the test rows in),
SABOTAGE (proof that the checks can fail, applied before counting: lose-raw, alter-raw,
swap-raw (one ID lost, another stored twice: the totals still match), wrong-offset,
lose-rollup, extra-rollup, shift-rollup (a rollup row in the wrong minute), dup-raw (records
twice in raw only, rollups right)). Each must fail the run, except dup-raw with ch-kill,
which is the tolerated divergence.
"""
import base64
import collections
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
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Connect's logs (and rollup-findings.jsonl) of every run are kept here
LOG_DIR = os.environ.get("EO_LOG_DIR") or os.path.join(
    ROOT, ".ci-logs", "eo-faults", time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()))
LOG_LABEL = "setup"  # the fault (and attempt, "fault#2") the saved log files are named after
LOG_FILES = {}  # fault -> the log files saved for it, over all attempts
# Image tags are global on the Docker host and every worktree builds sanzu-connect:<VERSION>: another
# worktree can re-tag it to a build without the sink. The matrix uses a private tag per stack.
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
import flowpb  # noqa: E402
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import alert_watch  # noqa: E402
import eo_lib  # noqa: E402
import insert_overlaps  # noqa: E402

LOADER_IMAGE = "redpandadata/connect:4.121.0"  # the loader of loadtest/compose.override.yaml
KCAT_IMAGE = os.environ.get("KCAT_IMAGE", "edenhill/kcat:1.7.1")
RECORDS = int(os.environ.get("RECORDS", "150000"))
MODE = os.environ.get("SANZU_DELIVERY", "exactly-once")
T2_FAULTS = ["retry-block", "ch-kill", "connect-kill", "connect-kill-ch-down", "stall",
             "keeper-stall", "keeper-stall-nodedup", "retry-block-restart"]
EO_FAULTS = ["lost-reply", "keeper-unknown", "mv-fail-transient", "mv-fail-data", "mv-race", "midnight", "midnight-alt", "sigterm-during-unknown-insert", "catch-up",
             "rebalance-join", "rebalance-leave-kill", "rebalance-leave-graceful", "rebalance-stall",
             "zombie-late", "replica-down-wait", "replica-down-timeout", "group-reset", "replay-late",
             "data-error-bisect", "dlq-replay-twice",
             # new ones at the end: a fault's position is in its exporters' addresses
             "raise-forgotten", "delete-and-replay", "shard-down", "mv-fail-handover", "keeper-outage", "empty-server"]
ALL_FAULTS = T2_FAULTS + EO_FAULTS
ON_REQUEST = ("keeper-outage", "empty-server")  # run only when FAULTS names them; the second destroys the volumes of a server
# at-least-once is the control: accuracy-guard's faults only
FAULTS = os.environ.get("FAULTS", " ".join(T2_FAULTS if MODE == "at-least-once" else [f for f in ALL_FAULTS if f not in ON_REQUEST])).split()
DIRECT = ("retry-block", "retry-block-restart")  # INSERTs sent by the test, not through Connect
RB = DIRECT  # the same block sent again (kept under the old name in the exactly-once code)
STALL_S = int(os.environ.get("STALL_S", "40"))
SABOTAGE = os.environ.get("SABOTAGE", "")
KEEP = os.environ.get("KEEP") == "1"
ORIGINAL_WINDOW = None  # replicated_deduplication_window at the start of the run (None = unset)
DATASETS = []  # every dataset produced by this run, for the final cleanup
HOUR = 0  # start of the hour the records are stamped in
EXPORTERS = 12
PARTITIONS = 24  # of flows-raw (deploy/docker/kafka.yaml)
SHARDS = int(os.environ.get("SANZU_SHARDS", "1"))
REPLICAS = ("clickhouse-01", "clickhouse-02") + (("clickhouse-03", "clickhouse-04") if SHARDS == 2 else ())
LEADERS = REPLICAS[::2]  # one replica per shard: together they hold every row once
RAW = "sanzu.flows_local" if SHARDS == 1 else "sanzu.flows"  # what a harness query reads on clickhouse-01
ROLLUPS = ("flows_1m", "flows_5m", "flows_1h")
# every table a materialized view of flows_local writes (0211's sketches too): each keeps its own deduplication
# records, and the window settings must be the same on all of them (0216 sets all six)
SKETCHES = ("flows_distinct_5m", "flows_distinct_1h")  # 0211: uniqCombined64(14) states of src_addr / dst_addr
DEDUP_TABLES = ("flows",) + ROLLUPS + SKETCHES
DEDUP_WINDOW = 250000  # replicated_deduplication_window of all six (0216); the sink refuses to start on another
RAISE = os.path.join(ROOT, "clickhouse", "raise_generation.sh")
RAISES = []  # every generation raised: {"fault": LOG_LABEL, "reason", "gen", "wait_minutes"}
RAISE_PENDING = False  # rows were deleted and the generation is not raised yet: Connect must not be started
REPORT = {}  # what REPORT_JSON gets (write_report)
AUDIT = os.path.join(ROOT, "clickhouse", "audit", "provenance.py")
FAULT_AT = 0.15  # fault once this share of the run is stored
FAULT_ATTEMPTS = int(os.environ.get("FAULT_ATTEMPTS", "3"))  # attempts of a fault that misses (see Miss)
BUCKET_SIZE = {"flows_1m": 60, "flows_5m": 300, "flows_1h": 3600}
COMMIT_WAIT_S = 12  # more than two of Connect's 5 s commit periods, less than its 30 s timeout
SERVICES = ("clickhouse-keeper", "kafka") + REPLICAS + ("connect",)


def env_file():
    path = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
    if not os.path.exists(path):
        return None, {}
    pairs = (l.strip().split("=", 1) for l in open(path) if "=" in l and not l.startswith("#"))
    return path, dict(pairs)


ENV_PATH, ENV = env_file()
os.environ.setdefault("SANZU_VERSION", ENV.get("SANZU_VERSION") or "%s-eo" % ENV.get("COMPOSE_PROJECT_NAME", "docker"))
CH_URL = "http://localhost:%s/" % ENV.get("CLICKHOUSE_HTTP_PORT", "8123")
CONNECT_URL = "http://localhost:%s" % ENV.get("CONNECT_HTTP_PORT", "4195")
NETWORK = ENV.get("COMPOSE_PROJECT_NAME", "docker") + "_default"
COMPOSE = ["docker", "compose"] + (["--env-file", ENV_PATH] if ENV_PATH else []) + [
    "-f", os.path.join(ROOT, "deploy/docker/compose.yaml")] + (
    ["-f", os.path.join(ROOT, "deploy/docker/compose.2shard.yaml")] if SHARDS == 2 else []) + [
    "-f", os.path.join(ROOT, "deploy/docker/compose.eo-test.yaml")]


class Fail(Exception):
    pass


class Miss(Fail):
    """The fault did not take effect (its precondition did not hold, or it hit nothing): a timing miss of the harness,
    not evidence. run_one judges the attempt's records as usual, then main re-arms the fault with a fresh backlog,
    up to FAULT_ATTEMPTS attempts; only a miss on the last attempt fails the run."""


def log(msg):
    print("insert_faults: %s" % msg, flush=True)


def host_load():
    """The host's load averages (1, 5, 15 min) and CPUs now, in words: a fault that missed its moment may only show it."""
    return "host load %.1f %.1f %.1f on %d CPUs" % (os.getloadavg() + (os.cpu_count() or 0,))


SLOW = 5  # how much longer than on an idle host a helper may take (2026-12-16: `docker cp` hit 120 s at load 68)


def limit(seconds):
    """The time limit of a helper: docker, compose, an operator's script, an HTTP query to ClickHouse. It judges neither the
    sink nor Connect: those limits (wait(), the drain, the holds, the polls of /ready and /metrics) are not scaled."""
    return max(seconds, min(seconds * SLOW, 1800))


def run(cmd, data=None, timeout=120):
    CONNECT_WATCH.note_command(cmd)
    p = subprocess.run(cmd, input=data, capture_output=True, timeout=limit(timeout))
    if p.returncode:
        raise Fail("%s: exit %d: %s" % (" ".join(cmd[:8]), p.returncode,
                                         p.stderr.decode(errors="replace")[-600:]))
    return p.stdout


class ConnectWatch:
    """Diagnostics (H3): every Connect container exit during the run, from `docker events` (die, oom), and a
    report of the ones this harness did not cause, with the exit code, the OOM flag and the last log lines
    before the exit. An exit is the harness's own when, in the CAUSE_S seconds before it, run() issued a
    command that stops, kills, restarts or recreates that container (named by id or name in the command, or
    the `connect` service in a compose command). Everything else (the process exited by itself, or the
    kernel killed it) is printed as it happens and again at the end."""
    CAUSE_S = 150
    STOPPING = {"kill", "stop", "restart", "rm", "up", "down", "pause", "create", "recreate"}

    def __init__(self):
        self.marks = []  # (time, argument tokens of the command)
        self.events = []  # dicts: time, name, id, event, exit_code
        self.unexpected = []
        self.removed = set()  # ids of containers that were running when remove() removed them
        self.lock = threading.Lock()
        self.proc = None
        self.thread = None

    def note_command(self, cmd):
        try:
            if cmd[0] == "env":  # env A=b docker compose ...
                cmd = [c for c in cmd if "=" not in c or c.startswith("-")][1:]
            if cmd[0] == "docker" and self.STOPPING & set(cmd[1:3]) or (
                    cmd[:2] == ["docker", "compose"] and self.STOPPING & set(cmd)):
                with self.lock:
                    self.marks.append((time.time(), set(cmd)))
        except (IndexError, TypeError):
            pass

    def remove(self, name):
        """`docker rm -f` of a Connect the harness removes itself: its SIGKILL exit (137) is the harness's own.
        Recorded by id, and only if it is still running, so that one that had already exited is reported."""
        p = subprocess.run(["docker", "inspect", "-f", "{{.Id}} {{.State.Running}}", name],
                           capture_output=True, text=True)
        cid, _, running = p.stdout.strip().partition(" ")
        if running == "true":
            with self.lock:
                self.removed.add(cid)
        eo_lib.remove_container(name)

    def _caused(self, when, cid, name, service):
        with self.lock:
            return any(when - self.CAUSE_S <= t <= when + 5 and (cid in toks or name in toks or (
                service == "connect" and "connect" in toks)) for t, toks in self.marks)

    def start(self):
        self.proc = subprocess.Popen(
            ["docker", "events", "--since", str(int(time.time())), "--format", "{{json .}}", "--filter", "type=container",
             "--filter", "event=die", "--filter", "event=oom"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self):
        for line in self.proc.stdout:
            try:
                self.handle(line)
            except Exception as e:  # noqa: BLE001 - diagnostics must never die silently or fail the run
                log("ConnectWatch: could not handle %r: %s" % (line[:200], e))

    def handle(self, line):
        """One line of `docker events --format '{{json .}}'` ({"Action": "die", "Actor": {"ID": ..., "Attributes":
        {name, exitCode, com.docker.compose.*}}, "time": ...})."""
        e = json.loads(line)
        cid, a = e["Actor"]["ID"], e["Actor"]["Attributes"]
        name, service = a.get("name", ""), a.get("com.docker.compose.service", "")
        project = a.get("com.docker.compose.project", "")
        # an image that compose built carries the project and service labels, so every plain `docker run` of it (a DLQ
        # replay, a lint) has them too; only compose itself sets container-number
        ours = service == "connect" and project == prefix() and "com.docker.compose.container-number" in a
        if not (ours or name in CLONES):
            return
        action = e["Action"].split(":")[0]
        when = e.get("time") or time.time()
        ev = {"time": when, "exact": int(e.get("timeNano") or 0) / 1e9 or when, "name": name, "id": cid, "event": action, "exit_code": a.get("exitCode")}
        self.events.append(ev)
        if action == "oom":
            log("CONNECT OOM: %s was killed by the kernel for memory (docker event oom)" % name)
            self.unexpected.append(dict(ev, tail=self._tail(name, when)))
        elif not (cid in self.removed and str(a.get("exitCode")) == "137"
                  or self._caused(time.time(), cid, name, service)):
            ev["tail"] = self._tail(name, when, a.get("exitCode"))
            self.unexpected.append(ev)
            log("CONNECT EXIT NOT CAUSED BY THE HARNESS: %s exit code %s at %s; last log lines:\n%s"
                % (name, ev["exit_code"], time.strftime("%H:%M:%S", time.localtime(when)), ev["tail"]))

    FATAL = re.compile(r"fatal error:|unexpected fault address|SIGSEGV|^panic:|goroutine \d+ \[running\]")

    @classmethod
    def _tail(cls, name, when, exit_code=None):
        """The last 15 log lines before the exit. For exit 2 (a Go panic or a runtime fatal error: "fatal error:",
        "unexpected fault address", SIGSEGV; the runtime prints those to stderr only, with no sanzu_exit line) the
        block from the last such line on (up to 40 lines), since the stack comes after the message."""
        try:
            out = subprocess.run(["docker", "logs", "--until", str(int(when) + 1), "--tail", "300", name],
                                 capture_output=True, text=True, timeout=limit(30))
            lines = (out.stdout + out.stderr).splitlines()
            if str(exit_code) == "2":
                hits = [i for i, l in enumerate(lines) if cls.FATAL.search(l)]
                if hits:
                    # the last crash block: its first fatal line (hits within 60 lines of each other are one block)
                    start = hits[-1]
                    for h in reversed(hits):
                        if start - h <= 60:
                            start = h
                    return "    (runtime fatal error / panic, exit 2, no sanzu_exit line)\n" + "\n".join(
                        "    " + l for l in lines[start:start + 40])
            return "\n".join("    " + l for l in lines[-15:])
        except Exception as e:  # noqa: BLE001 - diagnostics must not fail the run
            return "    (no log: %s)" % e

    def ends(self):
        """When the stack's Connect ended, each time."""
        return [e["exact"] for e in self.events if e["event"] == "die" and e["name"] not in CLONES
                and "-connect-" in e["name"]]

    def report(self):
        if self.proc:
            self.proc.terminate()
        stops = [e for e in self.events if e["event"] == "die"]
        log("Connect container exits during the run: %d (%d the harness's own, %d not: %s)" % (
            len(stops), len(stops) - len([u for u in self.unexpected if u["event"] == "die"]),
            len([u for u in self.unexpected if u["event"] == "die"]),
            ", ".join("%s exit %s" % (u["name"], u["exit_code"]) for u in self.unexpected) or "none"))
        return {"exits": len(stops), "unexpected": [{k: v for k, v in u.items() if k != "tail"} for u in self.unexpected]}


CONNECT_WATCH = ConnectWatch()



def ch(sql, data=None, user=None, timeout=120, params=""):
    """Query clickhouse-01 over its published HTTP port."""
    url = CH_URL + "?" + params
    body = sql.encode()
    if data is not None:
        url += "&query=" + urllib.parse.quote(sql)
        body = data
    req = urllib.request.Request(url, data=body)
    if user:
        req.add_header("X-ClickHouse-User", user)
    try:
        with urllib.request.urlopen(req, timeout=limit(timeout)) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        raise Fail("ClickHouse: %s" % e.read().decode(errors="replace")[:600])


def rows(sql):
    return [l.split("\t") for l in ch(sql + " FORMAT TSV").splitlines()]


def on(replica, table):
    return "remote('%s', sanzu.%s_local)" % (replica, table)


def system_on(replica, *statements):
    """Run SYSTEM statements on one replica (remote() cannot)."""
    run(COMPOSE + ["exec", "-T", replica, "clickhouse-client", "--multiquery", "--query",
                   "; ".join(statements)], timeout=180)


def sync_replicas():
    for r in REPLICAS:
        system_on(r, *("SYSTEM SYNC REPLICA sanzu.%s_local" % t for t in DEDUP_TABLES))


def container(service):
    ids = run(COMPOSE + ["ps", "-a", "-q", service]).decode().split()
    if not ids:
        raise Fail("no container for service %s (is the stack up? make up)" % service)
    return ids[0]


def state(cid):
    return run(["docker", "inspect", "-f",
                "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}",
                cid]).decode().split()


def wait(what, check, timeout, every=1.0):
    end = time.time() + timeout
    last = None
    while True:
        try:
            got = check()
            if got:
                return got
        except (Fail, OSError, subprocess.TimeoutExpired) as e:
            last = e
        if time.time() > end:
            raise Fail("%s (after %ds)%s" % (what, timeout, ": %s" % last if last else ""))
        time.sleep(every)


def wait_healthy(*services):
    for s in services:
        cid = container(s)
        wait("%s not healthy" % s, lambda: state(cid) == ["running", "healthy"], 120)


def restore(services=SERVICES):
    """Leave the stack running and unpaused, whatever happened."""
    for s in services:
        if s == "connect" and RAISE_PENDING:
            log("restore: Connect stays stopped: rows were deleted and the generation is not raised yet")
            continue
        try:
            cid = container(s)
            st = state(cid)[0]
            if st == "paused":
                run(["docker", "unpause", cid])
            elif st != "running":
                run(["docker", "start", cid])
        except Exception as e:  # keep restoring the others
            log("restore %s: %s" % (s, e))
    try:
        wait_healthy(*(s for s in services if not (s == "connect" and RAISE_PENDING)))
    except Fail as e:
        log("restore: %s" % e)


# ---------------------------------------------------------------- Connect's logs

def save_log(container_id, name):
    """One `docker logs -t` of a container, stdout and stderr together, into LOG_DIR/name."""
    os.makedirs(LOG_DIR, exist_ok=True)
    with open(os.path.join(LOG_DIR, name), "wb") as f:
        subprocess.run(["docker", "logs", "-t", container_id], stdout=f, stderr=subprocess.STDOUT, timeout=limit(120))
    LOG_FILES.setdefault(LOG_LABEL.partition("#")[0], []).append(name)


def save_outgoing_log():
    """The stack's Connect is about to be removed (eo_lib.set_mode): keep its log. Never raises."""
    try:
        ids = run(COMPOSE + ["ps", "-a", "-q", "connect"]).decode().split()
        if ids:
            prefix_ = "%s.connect." % LOG_LABEL
            n = 1 + sum(1 for f in LOG_FILES.get(LOG_LABEL.partition("#")[0], ())
                        if f.startswith(prefix_) and f != prefix_ + "log")
            save_log(ids[0], "%s%d.log" % (prefix_, n))
    except Exception as e:  # diagnostics must not fail the run
        log("could not save the outgoing Connect's log: %s" % e)


eo_lib.BEFORE_RECREATE.append(save_outgoing_log)


def save_fault_logs():
    """The stack's Connect and every extra one, at the end of an attempt. Never raises."""
    try:
        save_log(container("connect"), "%s.connect.log" % LOG_LABEL)
    except Exception as e:
        log("could not save Connect's log: %s" % e)
    for name in list(CLONES):
        try:
            save_log(name, "%s.%s.log" % (LOG_LABEL, name.rsplit("-", 1)[-1]))
        except Exception as e:
            log("could not save %s's log: %s" % (name, e))


def with_logs(problem):
    """A problem line with the log files of the fault it names."""
    files = LOG_FILES.get(problem.partition(":")[0])
    return "%s [logs: %s]" % (problem, ", ".join(files)) if files else problem


# ---------------------------------------------------------------- Kafka

def kafka_tool(args):
    return run(COMPOSE + ["exec", "-T", "kafka", "sh", "-c",
                          "KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/%s" % args], timeout=60).decode()


def end_offsets(topic):
    out = kafka_tool("kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic %s" % topic)
    return {int(l.split(":")[1]): int(l.split(":")[2]) for l in out.split() if l.count(":") == 2}


def committed_offsets():
    out = kafka_tool("kafka-consumer-groups.sh --bootstrap-server kafka:9092 "
                     "--describe --group sanzu-connect")
    got = {}
    for l in out.splitlines():
        f = l.split()
        if len(f) > 4 and f[1] == "flows-raw" and f[3].isdigit():
            got[int(f[2])] = int(f[3])
    return got


# ---------------------------------------------------------------- records

class Dataset:
    """The records of one fault: identity is (exporter, sequence number)."""

    def __init__(self, nonce, fid, n, midnight=False, bad=(), alternate=False, hour=None, dated=False):
        self.n = n
        self.midnight, self.alternate = midnight, alternate
        self.bad = set(bad)  # records a constraint rejects: they go to the DLQ, not to raw
        self.dated = dated  # delete-and-replay: records from before and in `hour`, with the Kafka time of their day
        self.hour = hour
        self.reconciles = not midnight and not dated and hour in (None, HOUR)  # rollup_reconcile only looks at the test hour
        # fd5a:<nonce>:<fault>:<kind 1=exporter 2=source>::<number>
        base = bytes([0xFD, 0x5A]) + nonce.to_bytes(4, "big") + bytes([0, fid])
        self.exp_base = base + bytes([0, 1, 0, 0])
        self.src_base = base + bytes([0, 2, 0, 0])
        self.exporters = [self.exp_base + (k + 1).to_bytes(4, "big") for k in range(EXPORTERS)]
        self.exp_text = [ipv6_text(e) for e in self.exporters]
        self.where = "exporter_address IN (%s)" % ",".join("toIPv6('%s')" % e for e in self.exp_text)
        self.set_bad(self.bad)
        self.offset = {}  # sequence number -> (partition, offset), filled by produce()
        self.offset_ms = {}  # sequence number -> Kafka time
        # records span 4 minutes around this 5-minute boundary (midnight: the last day boundary at
        # least 2 hours back, so the records straddle two day partitions)
        self.boundary = last_midnight() if midnight else free_boundary(hour)
        self.window = (hour - 2400 if dated else self.boundary - 120, self.boundary + 120)  # holds every time_of()
        DATASETS.append(self)

    def set_bad(self, bad):
        """The records the table rejects (they are in the DLQ, not in raw); expected totals follow."""
        self.bad = set(bad)
        self.per_exporter = collections.defaultdict(lambda: [0, 0, 0])  # flows, bytes, packets
        for i in range(self.n):
            if i in self.bad:
                continue
            t = self.per_exporter[self.exp_text[i % EXPORTERS]]
            t[0] += 1
            t[1] += self.bytes_of(i)
            t[2] += self.packets_of(i)

    @staticmethod
    def bytes_of(i):
        return 1000 + i % 1000

    @staticmethod
    def packets_of(i):
        return 1 + i % 7

    def time_of(self, i):
        """time_received of record i. Default: one of 4 minutes, 2 on each side of the boundary. midnight:
        realistic, rising with the offset order so each partition crosses the day boundary once, with a
        +-2 s collector-skew jitter (interleaving) around it; alternate (midnight-alt): the day changes on
        every record of a partition, the worst case for claims (one claim = one day partition). dated: rising, a
        quarter 40 to 30 minutes before the hour, a quarter 15 to 5 minutes before it (replay_offsets.sh starts 10 minutes
        before: rows that are still in raw are read again), half around the boundary."""
        if self.dated:
            q = self.n // 4
            if i < 2 * q:
                return self.hour - (2400 if i < q else 900) + i % q * 600 // q
            return self.boundary - 120 + (i - 2 * q) * 240 // (self.n - 2 * q)
        if self.midnight and not self.alternate:
            return self.boundary - 100 + i * 200 // self.n + (i * 7919 % 5) - 2  # inside self.window
        return self.boundary - 120 + 60 * (i // EXPORTERS % 4) + 7  # inside self.window

    def kafka_ms(self, i):
        """dated: the Kafka time of record i, a second after its time_received."""
        return (self.time_of(i) + 1) * 1000

    def part_of(self, i):
        """dated: record i's partition. All of them get records of every time, as on a topic with many exporters."""
        return i // EXPORTERS % PARTITIONS

    def lags(self, i):
        """dated: is record i one that Connect has not read when the hour is deleted?"""
        return self.part_of(i) == LAGGING and i >= self.n // 4

    def produce_dated(self, wanted):
        """produce() with part_of and kafka_ms, which kcat cannot set: through the load test's plain Redpanda Connect.
        In order, one batch at a time, so that the Kafka times rise in each partition."""
        config = {"input": {"stdin": {}}, "pipeline": {"threads": 1, "processors": [{"mapping":
                  'meta k = this.k\nmeta p = this.p\nmeta t = this.t\nroot = this.v.decode("base64")'}]},
                  "output": {"kafka_franz": {"seed_brokers": ["kafka:9092"], "topic": "flows-raw", "key": '${! @k }',
                             "partitioner": "manual", "partition": '${! @p }', "timestamp_ms": '${! @t }',
                             "max_in_flight": 1, "batching": {"count": 5000, "period": "500ms"}}},
                  "logger": {"level": "WARN"}}
        lines = "".join(json.dumps({"k": self.exp_text[i % EXPORTERS], "p": str(self.part_of(i)), "t": str(self.kafka_ms(i)),
                                    "v": base64.b64encode(flowpb.record(self.message(i))).decode()}) + "\n" for i in wanted)
        os.makedirs(LOG_DIR, exist_ok=True)
        path = os.path.abspath(os.path.join(LOG_DIR, "dated-producer.yaml"))  # JSON is YAML
        with open(path, "w") as fh:
            json.dump(config, fh)
        os.chmod(path, 0o644)
        run(["docker", "run", "--rm", "-i", "--network", NETWORK, "-v", path + ":/producer.yaml:ro", LOADER_IMAGE, "run",
             "/producer.yaml"], data=lines.encode(), timeout=300)
        self.read_back(wanted, "beginning")
        wrong = [i for i in wanted if self.offset[i][0] != self.part_of(i) or self.offset_ms[i] != self.kafka_ms(i)]
        if wrong:
            raise Fail("%d records have another partition or Kafka time than asked for, e.g. %d: %s, %s" % (
                len(wrong), wrong[0], self.offset[wrong[0]], self.offset_ms[wrong[0]]))

    def src(self, i):
        return self.src_base + i.to_bytes(4, "big")

    def seq_of_hex(self, text):
        return int(text[-8:], 16)

    def produce(self, only=None, partition=None):
        """Produce to flows-raw (key = exporter address) and read back each record's offset. `only`: the sequence
        numbers of this call (default all; a fault that produces in steps must cover every one in the end);
        `partition`: all of them to this partition instead of the key's."""
        wanted = range(self.n) if only is None else list(only)
        t0 = (int(time.time()) - 5) * 1000  # Kafka record timestamps are wall clock
        keys = [e.encode() for e in self.exp_text]
        parts = []
        for i in wanted:
            parts.append(keys[i % EXPORTERS] + b"|SZK|" + flowpb.record(self.message(i)))
        run(["docker", "run", "--rm", "-i", "--network", NETWORK, KCAT_IMAGE, "-b", "kafka:9092",
             "-t", "flows-raw", "-P", "-K", "|SZK|", "-D", "|SZR|", "-X", "acks=all",
             "-X", "topic.partitioner=murmur2_random"] + (["-p", str(partition)] if partition is not None else []), data=b"|SZR|".join(parts))
        self.read_back(wanted, "s@%d" % t0)

    def message(self, i):
        return flowpb.encode({
            "type": "IPFIX", "time_received_ns": self.time_of(i) * 10**9,
            "time_flow_start_ns": (self.time_of(i) - 10) * 10**9,
            "time_flow_end_ns": self.time_of(i) * 10**9,
            "sampler_address": self.exporters[i % EXPORTERS], "sampling_rate": 1000,
            "src_addr": self.src(i), "dst_addr": bytes.fromhex("20010db8000000000000000000000001"),
            "etype": 34525, "proto": 6, "src_port": BAD_PORT if i in self.bad else 443, "dst_port": 51000,
            "bytes": self.bytes_of(i), "packets": self.packets_of(i)})

    def read_back(self, wanted, start):
        """Partition, offset and Kafka time of this dataset's records in flows-raw, from kcat's offset `start` on."""
        out = run(["docker", "run", "--rm", "--network", NETWORK, KCAT_IMAGE, "-b", "kafka:9092",
                   "-t", "flows-raw", "-C", "-e", "-q", "-o", start, "-f", "%p %o %S %T\n%s"],
                  timeout=180)
        pos = 0
        while pos < len(out):
            nl = out.index(b"\n", pos)
            p, o, size, ms = (int(x) for x in out[pos:nl].split())
            value = out[nl + 1:nl + 1 + size]
            pos = nl + 1 + size
            at = value.find(self.src_base)
            if at >= 0:
                i = int.from_bytes(value[at + 12:at + 16], "big")
                self.offset[i], self.offset_ms[i] = (p, o), ms
        lost = sum(i not in self.offset for i in wanted)
        if lost:
            raise Fail("read back %d of %d produced records from flows-raw" % (len(wanted) - lost, len(wanted)))
        self.partitions = sorted({p for p, _ in self.offset.values()})
        self.next_offset = {p: max(o for q, o in self.offset.values() if q == p) + 1
                            for p in self.partitions}

    def stored(self):
        return int(ch("SELECT uniqExact(src_addr) FROM %s WHERE %s" % (RAW, self.where),
                      timeout=10))

    def stored_ids(self):
        return {self.seq_of_hex(r[0]) for r in
                rows("SELECT DISTINCT hex(src_addr) FROM %s WHERE %s" % (RAW, self.where))}


BAD_PORT = 31338  # the CHECK constraint of data-error-bisect rejects this source port


def last_midnight():
    """The newest day boundary (server time zone) at least 2 hours old, as unix seconds."""
    return int(ch("SELECT toUnixTimestamp(toStartOfDay(now() - INTERVAL 2 HOUR))"))


HOURS_BACK = 8  # test hour candidates: 1 (2 with EO_KEEP_GENERATOR=1) to 8 hours back (hot volume and TTLs: days)


def current_hour():
    """Start of the hour of now - 10 min: the hours before it are closed (rollup_reconcile_mv, provenance_check_mv)."""
    return int(ch("SELECT toUnixTimestamp(toStartOfHour(now() - INTERVAL 10 MINUTE))"))


def hour_checked():
    """HOUR is among the last 3 closed hours, the ones rollup_reconcile_mv and provenance_check_mv check on every
    refresh. An older test hour (chosen because the recent ones had no free window, or left behind by an hour
    boundary during a long run) is not: the faults then compare each rollup with raw directly."""
    return HOUR >= current_hour() - 3 * 3600


def free_windows(hour):
    """The 5-minute boundaries b of `hour` whose test window [b-120, b+120) holds no row."""
    taken = {int(b) for b, n in rows(
        "SELECT intDiv(toUnixTimestamp(time_received) + 120, 300) * 300 AS b, count() FROM sanzu.flows "
        "WHERE time_received >= toDateTime(%d) AND time_received < toDateTime(%d) "
        "AND (toUnixTimestamp(time_received) + 120) %% 300 < 240 GROUP BY b" % (hour + 180, hour + 3420)) if int(n)}
    return [b for b in range(hour + 300, hour + 3600, 300) if b not in taken]


def choose_hour(needed, checked_only):
    """The newest candidate hour with `needed` free test windows; logs every candidate looked at. Other runs
    on the same stack (the suite shares one) may have left rows in the newest hours: they are not deleted."""
    first = 2 if os.environ.get("EO_KEEP_GENERATOR") == "1" else 1
    now, seen = current_hour(), []
    for k in range(first, (3 if checked_only else HOURS_BACK) + 1):
        hour = now - 3600 * k
        free = len(free_windows(hour))
        seen.append("-%dh %d" % (k, free))
        if free >= needed:
            log("test hour %s (%d h back): %d of 11 windows free, %d needed (free per candidate: %s)%s" % (
                time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(hour)), k, free, needed, ", ".join(seen),
                "" if k <= 3 else "; outside the 3 closed hours rollup_reconcile and provenance_check cover: "
                "rollups are compared with raw directly"))
            return hour
    raise Fail("no test hour with %d free 5-minute windows among %d to %d hours back (free per candidate: %s): "
               "rows of other runs fill them%s" % (needed, first, 3 if checked_only else HOURS_BACK, ", ".join(seen),
                                                   " (mv-race needs one of the 3 checked hours)" if checked_only else ""))


def empty_hour(back=24):
    """Start of the newest closed hour in which raw and every view target hold no row at all. delete-and-replay
    deletes a whole hour and replays it from its first offset: other rows there would be deleted too, and the span of
    Kafka offsets they come from may hold records of earlier faults that were deleted on purpose."""
    now = current_hour()
    for k in range(1, back + 1):
        hour = now - 3600 * k
        if not any(int(ch("SELECT count() FROM sanzu.%s WHERE time_received >= toDateTime(%d) AND time_received < "
                          "toDateTime(%d)" % (t, hour, hour + 3600))) for t in DEDUP_TABLES):
            return hour
    raise Fail("no hour without any row among the last %d closed ones" % back)


def free_boundary(hour=None):
    """A 5-minute boundary of `hour` (default HOUR) whose window holds no row and no other dataset's records,
    so the provenance audit over that window sees one fault."""
    hour = HOUR if hour is None else hour
    taken = {d.boundary for d in DATASETS}
    for b in range(hour + 300, hour + 3600, 300):
        if b not in taken and not int(ch(
                "SELECT count() FROM sanzu.flows WHERE time_received >= toDateTime(%d) "
                "AND time_received < toDateTime(%d)" % (b - 120, b + 120))):
            return b
    raise Fail("no free 5-minute window left in the test hour %s (free at the start: see 'test hour' above)"
               % time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(hour)))


def ipv6_text(b):
    return ":".join("%x" % int.from_bytes(b[i:i + 2], "big") for i in range(0, 16, 2))


# ---------------------------------------------------------------- observations

def dedup_blocks():
    out = {}
    for r in REPLICAS:
        v = rows("SELECT sum(value) FROM remote('%s', system.events) "
                 "WHERE event = 'DuplicatedInsertedBlocks'" % r)
        out[r] = int(v[0][0] or 0) if v else 0
    return out


def connect_metric(name, label):
    """A Connect counter summed over its paths (resets when Connect restarts)."""
    with urllib.request.urlopen(CONNECT_URL + "/metrics", timeout=5) as r:
        text = r.read().decode()
    return int(sum(float(l.split()[-1]) for l in text.splitlines()
                   if l.startswith('%s{label="%s"' % (name, label))))


def insert_errors():
    """Failed batch INSERT attempts of Connect. Exactly-once: the sink's log lines with op=insert, since its counter
    (sanzu_sink_errors_total) also counts failed lookups: a ch-kill that had only hit a lookup passed as a hit."""
    if MODE == "exactly-once":
        p = subprocess.run(["docker", "logs", container("connect")], capture_output=True, text=True, timeout=limit(60))
        return sum("clickhouse error" in l and "op=insert" in l for l in (p.stdout + p.stderr).splitlines())
    return connect_metric("output_error", "clickhouse")


def insert_connections():
    """Connect's established TCP connections to ClickHouse's HTTP port (8123 = 0x1FBB)."""
    out = run(["docker", "exec", container("connect"), "cat", "/proc/net/tcp"]).decode()
    return sum(1 for l in out.splitlines()[1:]
               if l.split()[2].endswith(":1FBB") and l.split()[3] == "01")


def table_uuids():
    return [r[0] for r in rows("SELECT toString(uuid) FROM system.tables WHERE database = 'sanzu' "
                               "AND name IN (%s)" % ",".join("'%s_local'" % t for t in ("flows",) + ROLLUPS))]


def unfinished_parts(cid, uuids):
    """tmp_insert_* directories of the flow tables in a stopped server's data: parts an
    INSERT was still writing when the process died."""
    # names only, from a container beside the stopped one: a copy of the whole store kept the server down for minutes
    image = run(["docker", "inspect", "-f", "{{.Image}}", cid]).decode().strip()
    listing = run(["docker", "run", "--rm", "--network", "none", "--volumes-from", cid + ":ro", "--entrypoint", "find", image,
                   "/var/lib/clickhouse/store", "-mindepth", "3", "-maxdepth", "3", "-name", "tmp_insert_*"]).decode()
    return len({m.group(0) for m in re.finditer(
        r"(%s)/tmp_insert_[^/\n]+" % "|".join(uuids), listing)})


def server_inserts(since):
    """What clickhouse-01 logged for Connect's INSERTs started since `since` (server time):
    failed ones, and ones it finished only after Connect's 30 s timeout."""
    system_on("clickhouse-01", "SYSTEM FLUSH LOGS")
    failed, late = rows(
        "SELECT countIf(type != 'QueryFinish'), countIf(type = 'QueryFinish' AND query_duration_ms > 30000) "
        "FROM system.query_log WHERE user = 'sanzu_ingest' AND query_kind = 'Insert' "
        "AND type != 'QueryStart' AND query_start_time >= toDateTime(%d)" % since)[0]
    return {"server_inserts_failed": int(failed), "server_inserts_finished_after_30s": int(late)}


# ---------------------------------------------------------------- faults

def wait_part_stored(ds):
    n = wait("Connect never stored %d%% of the run" % (FAULT_AT * 100),
             lambda: (lambda s: s if s >= ds.n * FAULT_AT else 0)(ds.stored()), 240, every=0.1)
    return n


def wait_insert_running(timeout=30, replicas=("clickhouse-01",)):
    """Wait (a miss is not an error here) until an INSERT of Connect runs on one of `replicas`; returns that replica
    and their query ids, or the first replica and none after `timeout`."""
    deadline = time.time() + timeout
    while True:
        for r in replicas:
            ids = [x[0] for x in rows("SELECT query_id FROM remote('%s', system.processes) WHERE query LIKE "
                                      "'INSERT INTO sanzu.flows%%' AND elapsed > 0.05 AND is_initial_query" % r)]
            if ids:
                return r, ids
        if time.time() >= deadline:
            return replicas[0], []
        time.sleep(0.05)


def died_at(cid):
    """When the stopped container's process ended (epoch seconds). What a server finished after that is not the killed
    one's: `docker kill` can return after the sink has already sent the INSERT again and had it answered."""
    at = run(["docker", "inspect", "-f", "{{.State.FinishedAt}}", cid]).decode().strip()
    return datetime.datetime.fromisoformat(at.replace("Z", "+00:00")).timestamp()


def finished_after(ids, t):
    """How many of the INSERTs `ids` some server finished (or failed) after time t: the sink sent them again. A sink
    that fails over sends the same query id to the other server and logs no error, and on an idle host an INSERT
    spends too little time writing its part for a kill to leave a tmp_insert part behind."""
    if not ids:
        return 0
    for r in REPLICAS:
        try:
            system_on(r, "SYSTEM FLUSH LOGS")
        except Fail:
            pass
    return int(rows("SELECT uniqExact(query_id) FROM clusterAllReplicas('sanzu', system.query_log) WHERE type != 'QueryStart' "
                    "AND is_initial_query AND event_time_microseconds > fromUnixTimestamp64Micro(%d) AND query_id IN (%s)"
                    % (int(t * 1e6), ",".join("'%s'" % i for i in ids)))[0][0])


def inserts_across(t0, t1):
    """INSERTs of the sink that had started by t0 and ended (or failed) after t1 (epoch seconds), on any replica:
    the ones in flight during a pause from t0 to t1."""
    n = 0
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH LOGS")
        n += int(rows("SELECT count() FROM remote('%s', system.query_log) WHERE user = 'sanzu_ingest' AND query_kind = "
                      "'Insert' AND type != 'QueryStart' AND event_time >= toDateTime(%d) AND "
                      "toUnixTimestamp64Micro(query_start_time_microseconds) <= %d AND "
                      "toUnixTimestamp64Micro(event_time_microseconds) >= %d"
                      % (r, int(t1) - 5, t0 * 1e6, t1 * 1e6))[0][0])
    return n


def stored_uncommitted(ds):
    """Stored records at or above their partition's committed offset, with Connect dead: the next one replays them."""
    committed = wait("cannot read committed offsets", committed_offsets, 60)
    return sum(ds.offset[i][1] >= committed.get(ds.offset[i][0], 0) for i in ds.stored_ids())


KILL_ATTEMPTS = int(os.environ.get("KILL_ATTEMPTS", "3"))


# when clickhouse-01 was last SIGKILLed in this process: a crash loses part_log rows not yet flushed and the
# restarted replica fetches parts again, so for the heal's window (identical_retry_timeout 10 min + its 120 s
# margin) a later fault's heal may meet young parts it cannot prove and count them (rollups_unverified)
CH_CRASHED_AT = 0.0
CH_CRASH_SHADOW_S = 720


def fault_ch_kill(ds, info):
    """SIGKILL of a replica of shard 1 while an INSERT of Connect is on it (up to KILL_ATTEMPTS kills; a kill
    that lands between two INSERTs is a miss and is retried while the backlog lasts; the attempts are reported).
    The replica is the one that runs an INSERT now: after a kill the sink stays on the other one."""
    start_backlog(ds)
    before = insert_errors()
    uuids = table_uuids()
    info["stored_at_fault"] = wait_part_stored(ds)
    attempts, unfinished, repeated = [], 0, 0
    for attempt in range(1, KILL_ATTEMPTS + 1):
        # kill while an INSERT of Connect is on the server, so the kill hits one (INSERTs are short: killing at an
        # arbitrary moment often lands between two of them)
        target, running = wait_insert_running(20, REPLICAS[:2])
        cid = container(target)
        run(["docker", "kill", cid])
        killed = time.time()
        died = died_at(cid)
        global CH_CRASHED_AT
        CH_CRASHED_AT = killed
        # proof, when present, that the kill landed in the middle of an INSERT
        found = unfinished_parts(cid, uuids)
        unfinished += found
        time.sleep(max(0, 8 - (time.time() - killed)))
        run(["docker", "start", cid])
        wait_healthy(target)
        again = finished_after(running, died)
        repeated += again
        hit = bool(found or again or insert_errors() - before)
        attempts.append({"attempt": attempt, "server": target, "unfinished_insert_parts": found, "running_at_kill": len(running),
                         "sent_again": again, "hit": hit})
        if hit or ds.stored() >= ds.n * 0.9:  # hit, or not enough backlog left for another kill
            break
    info["window"] = {"unfinished_insert_parts": unfinished, "inserts_sent_again": repeated, "kill_attempts": attempts}
    # batches Connect gave up on after its own retries; it then retries them forever
    errors = insert_errors() - before
    # the kill hit an INSERT when it left unfinished (tmp) parts, or when Connect counted a failed INSERT; the sink
    # fails over to clickhouse-02, so in exactly-once the unfinished parts are the usual evidence
    info["evidence"] = lambda: {"connect_failed_batches": errors or insert_errors() - before,
                                "unfinished_insert_parts": unfinished, "inserts_sent_again": repeated}


STALL_ATTEMPTS = int(os.environ.get("STALL_ATTEMPTS", "3"))


def pause_mid_stream(ds, info, service, after_start=None):
    """Pause `service` for STALL_S while Connect inserts flat out. The fault hits when an INSERT fails or outlasts
    Connect's timeout on the server (query_log). At-least-once also counts Connect's failed batch INSERTs for a
    clickhouse-01 pause: that output only talks to clickhouse-01. (Exactly-once's error counter is no evidence: an
    INSERT to the paused server fails over to clickhouse-02 inside the same call, and lookups count there too.)
    For clickhouse-01 a miss (the pause fell between two INSERTs) is retried, up to STALL_ATTEMPTS pauses, while a
    fifth of the backlog is left; the attempts are reported."""
    start_backlog(ds, after_start)
    since = int(float(ch("SELECT toUnixTimestamp(now())"))) - 2
    before = insert_errors()
    connect_evidence = MODE == "at-least-once" and service == "clickhouse-01"

    def evidence():
        e = server_inserts(since)
        if connect_evidence:
            e["connect_failed_batches"] = max(0, insert_errors() - before)  # a restarted Connect starts at 0
        return e

    info["stored_at_fault"] = wait_part_stored(ds)
    cid = container(service)
    attempts = []
    for attempt in range(1, (STALL_ATTEMPTS if service == "clickhouse-01" else 1) + 1):
        if service == "clickhouse-01":
            # pause while an INSERT of Connect is on this server (the sink also writes to clickhouse-02, so a
            # pause at an arbitrary moment often finds nothing in flight here)
            wait_insert_running()
        run(["docker", "pause", cid])
        time.sleep(STALL_S)
        run(["docker", "unpause", cid])
        wait_healthy(service, "clickhouse-01")
        hit = any(evidence().values())
        attempts.append({"attempt": attempt, "hit": hit})
        if hit or ds.stored() >= ds.n * 0.8:  # hit, or too little backlog left for another pause
            break
    info["window"] = {"stall_attempts": attempts}
    info["evidence"] = evidence


def fault_stall(ds, info):
    pause_mid_stream(ds, info, "clickhouse-01")


def fault_keeper_stall(ds, info):
    pause_mid_stream(ds, info, "clickhouse-keeper")


KEEPER_OUTAGE_S = int(os.environ.get("KEEPER_OUTAGE_S", "720"))
KEEPER_OUTAGE_PARTS = int(os.environ.get("KEEPER_OUTAGE_PARTS", "6"))  # INSERTs waiting in their commit when Keeper is stopped
FLOW_TABLES = ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local", "flows_distinct_5m_local",
               "flows_distinct_1h_local")


def active_parts():
    """{(replica, table): {part: rows}} of the Active parts of raw and the rollups."""
    out = {(r, t): {} for r in REPLICAS for t in FLOW_TABLES}
    for r in REPLICAS:
        for t, name, n in rows("SELECT table, name, rows FROM remote('%s', system.parts) WHERE active AND database = 'sanzu' "
                               "AND table IN %r" % (r, FLOW_TABLES)):
            out[r, t][name] = int(n)
    return out


def only_on_one_replica(parts):
    """Of active_parts(): those that no other replica of the same shard has, {(replica, table, part): rows}."""
    out = {}
    for (r, t), names in parts.items():
        i = REPLICAS.index(r)
        others = [parts[o, t] for o in REPLICAS if o != r and REPLICAS.index(o) // 2 == i // 2]
        out.update({(r, t, n): c for n, c in names.items() if not any(n in o for o in others)})
    return out


def keeper_lists(paths):
    """{(replica, table): set of the parts under <replica_path>/parts}. Fails while Keeper does not answer."""
    return {k: {n for n, in rows("SELECT name FROM system.zookeeper WHERE path = '%s/parts'" % p)} for k, p in paths.items()}


def gone_and_detached(parts):
    """Of the (replica, table, part) given: (those no longer Active, those with a copy in detached/)."""
    active = active_parts()
    detached = {(r, t): [n for n, in rows(
        "SELECT name FROM remote('%s', system.detached_parts) WHERE database = 'sanzu' AND table = '%s'" % (r, t))]
        for r, t in {k[:2] for k in parts}}
    return ({k for k in parts if k[2] not in active[k[:2]]},
            {k for k in parts if any(d == k[2] or d.endswith("_" + k[2]) for d in detached[k[:2]])})


class PartWatch:
    """Every second from Keeper's return: which of the parts (replica, table, part) are still Active and not under
    <replica_path>/parts, and how each one ended: listed in Keeper, or detached (with ClickHouse's reason)."""

    def __init__(self, parts, paths, back):
        self.left, self.back, self.ended = set(parts), back, {}
        self.paths = {k: p for k, p in paths.items() if k in {x[:2] for x in parts}}
        self.done = threading.Event()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def look(self):
        listed, active = keeper_lists(self.paths), active_parts()
        for k in sorted(self.left):
            how = "listed" if k[2] in listed[k[:2]] else None if k[2] in active[k[:2]] else "gone"
            if how:
                self.left.discard(k)
                self.ended[k] = (round(time.time() - self.back, 1), how)
                log("part %s %s %s: %s %.0f s after Keeper's start" % (k + (
                    "listed in Keeper" if how == "listed" else "no longer Active", time.time() - self.back)))

    def _loop(self):
        while self.left and not self.done.wait(1):
            try:
                self.look()
            except (Fail, OSError, subprocess.SubprocessError):  # asked again in a second
                pass

    def stop(self):
        self.done.set()
        self.thread.join(60)


def detached_reason(k):
    """The reason in system.detached_parts for the part (replica, table, part), or None."""
    got = rows("SELECT name, reason FROM remote('%s', system.detached_parts) WHERE database = 'sanzu' AND table = '%s'" % k[:2])
    return next((r or "no reason given" for n, r in got if n == k[2] or n.endswith("_" + k[2])), None)


UNKNOWN_STATUS = "Unknown status of part"


def rows_of(parts):
    """{(replica, table, part): (partition, unit index)} of raw parts, from their rows: for a part that no log names."""
    out = {}
    for r in {k[0] for k in parts}:
        names = tuple(k[2] for k in parts if k[0] == r and k[1] == "flows_local")
        for n, p, u in rows("SELECT _part, any(kafka_partition), max(bitAnd(sanzu_unit, 4294967295)) FROM remote('%s', "
                            "sanzu.flows_local) WHERE _part IN (%s) GROUP BY _part" % (
                                r, ", ".join("'%s'" % n for n in names))) if names else ():
            out[r, "flows_local", n] = (int(p), int(u) - 1)  # the rows carry the token's unit index + 1
    return out


def insert_of(parts, since, cells=None):
    """{(replica, table, part): its INSERT as ClickHouse logged it: query id, token, error code, and whether the server
    wrote UNKNOWN_STATUS for the part; a raw part that no log names is given, by cells = rows_of(), to the first INSERT on its
    replica for its partition and unit}; and all the lines with UNKNOWN_STATUS since `since`: [replica, time, part, query id]."""
    lines, out, inserts = [], {}, {}
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH LOGS")
        lines += [[r] + x for x in rows(
            "SELECT toString(min(event_time_microseconds)), extract(message, '%s ([0-9_]+)') AS part, query_id FROM "
            "remote('%s', system.text_log) WHERE event_date >= toDate(toDateTime(%d)) AND event_time >= toDateTime(%d) AND "
            "message LIKE '%%%s%%' AND query_id != '' AND logger_name != 'TCPHandler' AND NOT message LIKE '%%text_log%%' "
            "GROUP BY part, query_id ORDER BY 1" % (UNKNOWN_STATUS, r, since, since, UNKNOWN_STATUS))]
        for qid, init, token, code, ms, at in rows(
                "SELECT query_id, initial_query_id, Settings['insert_deduplication_token'], exception_code, query_duration_ms, "
                "toUnixTimestamp64Micro(query_start_time_microseconds) FROM "
                "remote('%s', system.query_log) WHERE event_time >= toDateTime(%d) AND query_kind = 'Insert' AND type != "
                "'QueryStart' AND (user = 'sanzu_ingest' OR initial_user = 'sanzu_ingest')" % (r, since)):
            # by server too: an INSERT whose connection breaks goes to the next server under the same id
            inserts[r, qid] = dict(query=init or qid, token=token, code=int(code), ms=int(ms), start=int(at) / 1e6)
    for k in parts:
        of = [q for q, in rows("SELECT DISTINCT query_id FROM remote('%s', system.part_log) WHERE event_type = 'NewPart' AND "
                               "database = 'sanzu' AND table = '%s' AND part_name = '%s' AND event_time >= toDateTime(%d) AND "
                               "query_id != ''" % (k + (since,)))]
        said = [q for r, _, part, q in lines if r == k[0] and part == k[2] and (not of or q in of)]
        q = next(iter(of + said), None)
        i = dict(inserts.get((k[0], q)) or {"query": q, "token": None, "code": None, "ms": None})
        if q is None and k in (cells or {}):
            cell = re.compile(r":%d:d\d+:g\d+:u%d:" % cells[k])
            i = dict(min((x for (r, _), x in inserts.items() if r == k[0] and cell.search(x["token"] or "")),
                         key=lambda x: x["start"], default=i))
        i["token"] = i["token"] or next((x["token"] for (_, n), x in inserts.items() if n == i["query"] and x["token"]), None)
        out[k] = dict(i, unknown_status_logged=bool(said))
    return out, lines


def lasting(look, times=4, every=10):
    """The rows (table, hour, raw flows, rollup flows) of rollup_diff that every one of `times` looks shows with the same sign:
    live traffic is always short for a moment, between the raw part and the rollup parts of one INSERT."""
    seen = []
    for n in range(times):
        if n:
            time.sleep(every)
        seen.append({x[:2]: x for x in look()})
        if not seen[-1]:
            return []
    return [x for k, x in sorted(seen[-1].items()) if all(k in s and (s[k][2] > s[k][3]) == (x[2] > x[3]) for s in seen)]


def way(i):
    """Which of the two ways left the part behind: by the server's error for its INSERT."""
    return ("319: the server gave up with an unknown status" if i["code"] == 319 else
            "159: the INSERT's time limit ended it" + (", after the server had logged an unknown status" if
                                                       i["unknown_status_logged"] else "") if i["code"] == 159 else
            "the INSERT is not in the log" if i["code"] is None else "another: error code %d" % i["code"])


def unverified_lines(log_text):
    """The sink's WARN lines that count rollups as possibly short, whatever the reason: [{reason, detail, partition, day,
    token, rows}]; token "" and rows None where the sink could not say (it writes rows=0 then). Connect puts the fields
    unquoted into msg and detail is free text, so partition and day are the last ones named together."""
    out = []
    for l in log_text.splitlines():
        cell = re.findall(r"\bpartition=(\d+) day=(\d+)", l) if alert_watch.counter_of(l) == alert_watch.COUNTER else None
        if not cell:
            continue
        head, _, rest = l.rpartition(" partition=%s day=%s" % cell[-1])
        detail = re.search(r"\bdetail=(.*)$", head)
        token, n = re.search(r"\btoken=\"?([^\s\"]+)", rest), re.search(r"\brows=(\d+)", rest)
        out.append(dict(reason=(re.search(r"\breason=(\S+)", head) or [0, "none"])[1], detail=detail.group(1).strip('"') if detail
                        else "", partition=cell[-1][0], day=cell[-1][1], token=token.group(1) if token else "",
                        rows=int(n.group(1)) or None if n else None))
    return out


def counted_cells(log_text):
    """{(partition, day): (rows, reasons)} of the INSERTs whose rollups the sink counted as possibly short; rows None: one of
    the counts does not say how many."""
    out = {}
    for u in unverified_lines(log_text):
        n, why = out.get((u["partition"], u["day"]), (0, ()))
        out[u["partition"], u["day"]] = (None if None in (n, u["rows"]) else n + u["rows"], tuple(sorted(set(why) | {u["reason"]})))
    return out


def uncounted_shortfall(short, starved, counted):
    """Problems: short = [(table, hour, raw flows, rollup flows)]; starved = {(partition, day)} with a raw part whose INSERTs
    left a rollup without a part; counted = counted_cells(). Short is allowed only as far as the sink counted it there."""
    bad = ["%s hour %s holds %d flows more than raw" % (t, h, b - a) for t, h, a, b in short if b > a]
    worst = max([a - b for _, _, a, b in short if a > b] or [0])
    if not worst:
        return bad
    silent = sorted(c for c in starved if c not in counted or "none" in counted[c][1])
    if silent or not starved:
        bad.append("a rollup is short by %d flows and the sink has not counted it for (partition, day) %s" % (
            worst, silent or "unknown: no INSERT without its rollup parts was found in the logs"))
    known = [counted[c][0] for c in starved if c in counted]
    n = None if None in known else sum(known)
    if n is not None and worst > n:
        bad.append("a rollup is short by %d flows, the sink has counted %d rows for those cells" % (worst, n))
    return bad


def started_at(service):
    return run(["docker", "inspect", "-f", "{{.State.StartedAt}}", container(service)]).decode().strip()


def parts_wanted(waited):
    """How many INSERTs must wait in their commit before Keeper is stopped, after `waited` s: fewer when they do not come."""
    return KEEPER_OUTAGE_PARTS if waited < 60 else min(3, KEEPER_OUTAGE_PARTS) if waited < 90 else 1


def fault_keeper_outage(ds, info, meter):
    """See the module docstring. The failpoint holds each INSERT for 5 s between writing its part and the Keeper commit,
    so that stopping Keeper finds INSERTs exactly there; it is off again long before Keeper is back."""
    since, log_since = server_time() - 2, utc_now()
    start_backlog(ds)
    info["stored_at_fault"] = wait_part_stored(ds)
    still_inserting(ds, info, "before_the_outage")
    keeper, connect = container("clickhouse-keeper"), started_at("connect")
    paths = {(r, t): p for r in REPLICAS for t, p in rows(
        "SELECT table, replica_path FROM remote('%s', system.replicas) WHERE database = 'sanzu' AND table IN %r" % (r, FLOW_TABLES))}
    try:
        try:
            for r in REPLICAS:
                eo_lib.failpoint(system_on, r, "rmt_delay_commit_part")
            seen, armed = {}, time.time()  # part -> when first seen

            def committing():
                """New raw parts on clickhouse-01 that have waited for half a second (not a fetch or a merge) and have more than a
                second left of their 5: enough of them to stop Keeper, or none. Each becomes a part that Keeper does not know. On
                2026-12-16 the first one was enough, and five INSERTs came one second too late."""
                now = time.time()
                names = {n for n, in rows("SELECT name FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' "
                                          "AND _state = 'PreActive' AND level = 0")}
                waiting = [n for n in names if 0.5 <= now - seen.setdefault(n, now) <= 3.5]
                return waiting if len(waiting) >= parts_wanted(now - armed) else []
            try:
                waiting = wait("no INSERT was seen waiting in its Keeper commit", committing, 120, every=0.1)
            except Fail as e:
                raise Miss(str(e))
            info["window"].update(parts_waiting_at_the_stop=len(waiting), waited_for_them_s=round(time.time() - armed, 1))
            asked = time.time()
            run(["docker", "stop", "-t", "1", keeper])  # less than the 5 s the INSERTs wait
            stopped = time.time()
            info["window"]["keeper_stop_took_s"] = round(stopped - asked, 1)
            info["hold_watch"] = HoldWatch()
            time.sleep(40)  # the server ends those INSERTs after 30 s (max_execution_time) and keeps their parts
            if not any(t == "flows_local" for _, t, _ in only_on_one_replica(active_parts())):
                raise Miss("Keeper stopped in %.1f s, but no raw part is Active on one replica only: no INSERT was cut off in "
                           "its commit" % (stopped - asked))
        finally:
            for r in REPLICAS:
                eo_lib.failpoint(system_on, r, "rmt_delay_commit_part", on=False)
        time.sleep(max(0, stopped + KEEPER_OUTAGE_S - time.time()))
        alone = only_on_one_replica(active_parts())
        cells = rows_of(alone)  # now: ClickHouse takes the parts out seconds after Keeper is back
    finally:
        run(["docker", "start", keeper])
        back = time.time()
    listed = wait("Keeper does not answer after its start", lambda: keeper_lists(paths), 180, every=0.5)
    unlisted = {k: n for k, n in alone.items() if k[2] not in listed[k[:2]]}
    gone, _ = gone_and_detached(unlisted)
    raw = [k for k in unlisted if k[1] == "flows_local"]
    info["window"].update(keeper_away_s=round(back - stopped), keeper_answers_after_s=round(time.time() - back, 1),
                          raw_parts_not_in_keeper=len(raw), raw_rows_not_in_keeper=sum(unlisted[k] for k in raw),
                          of_them_still_active=len([k for k in raw if k not in gone]),
                          rollup_parts_not_in_keeper=len(unlisted) - len(raw))
    for k in sorted(unlisted):
        log("part not in Keeper, Active at its start: %s %s %s, %d rows%s" % (
            k + (unlisted[k], ", gone when first looked at" if k in gone else "")))
    watch = info["part_watch"] = PartWatch(unlisted, paths, back)
    deadline = time.time() + 120  # the drain starts when they are gone, or then; the watch goes on
    while watch.left and time.time() < deadline:
        time.sleep(1)
    before_drain = time.time() - back
    info["violations"] = []

    def after_drain():
        """Runs after drain() and settle(), before anything is repaired."""
        bad, w = [], info["window"]
        if "drain_seconds" in info:
            w["keeper_back_to_drained_s"] = round(before_drain + info["drain_seconds"])
        else:  # it has failed already: go on only to give the figure
            try:
                wait("not drained", lambda: all(committed_offsets().get(p, 0) >= n for p, n in ds.next_offset.items()), 1800, every=5)
                w["keeper_back_to_drained_s"] = round(time.time() - back)
            except Fail:
                w["keeper_back_to_drained_s"] = "over %d" % (time.time() - back)
        if not isinstance(w["keeper_back_to_drained_s"], int) or w["keeper_back_to_drained_s"] > DRAIN_MAX_S:
            bad.append("keeper-outage: drained %s s after Keeper's start, more than DRAIN_MAX_S (%d)"
                       % (w["keeper_back_to_drained_s"], DRAIN_MAX_S))
        try:  # a part that is still to be detached would be counted in raw or a rollup now and be missing later
            wait("", lambda: not watch.left, 400, every=2)
        except Fail:
            bad.append("keeper-outage: parts that Keeper does not list are still Active: %s" % sorted(watch.left))
        watch.stop()
        detached = gone_and_detached(unlisted)[1]
        w["raw_parts_detached"] = len([k for k in raw if k in detached])
        w["rollup_parts_detached"] = len(detached) - w["raw_parts_detached"]
        try:
            wait("", lambda: max([v for k, v in eo_lib.parse_metrics(urllib.request.urlopen(
                CONNECT_URL + "/metrics", timeout=5).read().decode()).items()
                if k.startswith("sanzu_sink_partition_blocked_seconds")] or [0]) < 5, 120, every=1)
        except Fail:
            bad.append("keeper-outage: a partition is still held 120 s after the drain")
        samples = info["hold_watch"].stop()
        # per part left behind: by which error, how it ended, and what the sink did about its partition
        inserts, lines = insert_of(unlisted, since, cells)
        connect_log = waiting_lines(log_since, message="")
        w["unknown_status_lines"] = len(lines)
        for r, at, part, q in lines[:20]:
            log("keeper-outage: %s logged '%s %s' at %s, query %s" % (r, UNKNOWN_STATUS, part, at, q))
        w["parts"] = []
        for k in sorted(unlisted):
            i = inserts[k]
            p = int(i["token"].split(":")[1]) if i["token"] else None
            held = {}  # reason -> last second after Keeper's return at which the partition was shown held for it
            for t, blocked, _ in samples:
                if t >= back and blocked and p in blocked:
                    held[blocked[p][0]] = round(t - back)
            end = watch.ended.get(k, (None, "still Active"))
            why = detached_reason(k) if end[1] == "gone" else None
            x = dict(replica=k[0], table=k[1], part=k[2], rows=unlisted[k], way=way(i), insert=i, partition=p,
                     active_when_keeper_answered=k not in gone, ended_after_s=end[0],
                     ended=end[1] if why is None else "detached (%s)" % why, partition_held_until_s=held,
                     named_in_connects_log=sum(k[2] in l for l in connect_log))
            w["parts"].append(x)
            log("keeper-outage: part %s %s %s: left by %s; %s %s s after Keeper's return; partition %s held after it until (s) "
                "%s; %d lines of Connect's log name the part" % (k + (x["way"], x["ended"], end[0], p, held or "not held",
                                                                     x["named_in_connects_log"])))
        kind2 = [x for x in w["parts"] if x["table"] == "flows_local"]
        w["ways"] = dict(collections.Counter(x["way"] for x in kind2))
        # a rollup may be short only where the sink counted it (docs/delivery.md), and by no more
        queries, parts, _ = insert_overlaps.collect(rows, system_on, REPLICAS, since, int(time.time()))
        starved = {tuple(re.match(r"[^:]+:(\d+):d(\d+):", t).groups()) for t in insert_overlaps.starved(queries, parts, time.time() - 60)}
        counted = counted_cells("\n".join(connect_log))
        short = lasting(lambda: [(t,) + tuple(x) for t in ROLLUPS for x in rollup_diff(t, 12)])
        w["rollups_short"], w["starved_cells"], w["counted_cells"] = short, sorted(starved), {"%s d%s" % c: v for c, v in counted.items()}
        unnamed = eo_lib.summarize(*meter.snapshot())["rollups_unverified"] - sum(
            1 for _ in unverified_lines("\n".join(connect_log)))
        bad += ["keeper-outage: " + x + (" (by a log line; its metric counted %d without one)" % unnamed if unnamed > 0 else "")
                for x in uncounted_shortfall(short, starved, counted)]
        log("keeper-outage: rollups against raw %s; cells whose INSERT left a rollup without a part %s; counted by the sink %s" % (
            short or "equal", sorted(starved) or "none", counted or "none"))
        for when, part in (("during_the_outage", [s for s in samples if s[0] < back]),
                           ("after_the_outage", [s for s in samples if s[0] >= back])):
            longest, fired, problems = judge_alerts(part)
            w["held_over_120_s_" + when] = longest
            w["alert_fired_" + when] = fired
            bad += ["keeper-outage: %s: %s" % (when.replace("_", " "), p) for p in problems]
            log("keeper-outage: %s: longest stretch over 120 s per reason %s, alert fired for %s%s" % (
                when.replace("_", " "), longest or "none", fired or "none",
                "" if any(v >= ALERT_HOLD_S for v in longest.values()) else " (no stretch long enough to demand it)"))
        if KEEPER_OUTAGE_S >= 600 and not w["alert_fired_during_the_outage"]:
            # no stretch long enough under ONE reason would be no excuse here: nothing was stored for ten minutes
            bad.append("keeper-outage: %s never fired during %d s without Keeper" % (ALERT, KEEPER_OUTAGE_S))
        if started_at("connect") != connect:
            bad.append("keeper-outage: Connect was restarted: the holds did not end by themselves")
        holds = {}
        for k, v in meter.snapshot()[1].items():
            m = re.search(r'partition="(\d+)".*reason="([^"]+)"', k)
            if m and v >= 1:
                holds.setdefault(int(m.group(1)), {})[m.group(2)] = round(v)
        w["holds_s_by_partition_and_last_reason"] = {p: holds[p] for p in sorted(holds)}
        log("keeper-outage: holds (s without progress, under the last reason): %s" % w["holds_s_by_partition_and_last_reason"])
        return bad
    info["after_drain"] = after_drain


def freeze_kill_connect():
    """Freeze Connect mid-stream (docker pause), so that it can neither insert nor commit any more, then SIGKILL it:
    the rows it stored after its last offset commit stay stored and uncommitted. (Pausing Kafka instead guarantees
    nothing: the kernel still accepts the commits Connect sends meanwhile, and Kafka applies them at the unpause.)"""
    connect = container("connect")
    run(["docker", "pause", connect])
    time.sleep(3)  # what Connect had sent before the freeze lands: INSERTs finish, a commit in flight is applied
    run(["docker", "kill", "--signal", "KILL", connect])  # a paused container is killed without running again
    return connect


def fault_connect_kill(ds, info):
    start_backlog(ds)
    info["stored_at_fault"] = wait_part_stored(ds)
    connect = freeze_kill_connect()
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH ASYNC INSERT QUEUE")
    committed = wait("cannot read committed offsets", committed_offsets, 60)
    ends = end_offsets("flows-raw")
    if state(connect)[0] == "running":
        raise Fail("Connect restarted before the committed offsets were read")
    stored = ds.stored_ids()
    uncommitted = {i for i, (p, o) in ds.offset.items() if o >= committed.get(p, 0)}
    info["committed_at_kill"] = committed
    info["window"] = {
        "stored_before_restart": len(stored),
        "redelivered_records_all": sum(ends[p] - committed.get(p, 0) for p in ds.partitions),
        "redelivered_records_ours": len(uncommitted),
        "stored_but_uncommitted": len(stored & uncommitted),
    }
    info["stored_uncommitted_ids"] = stored & uncommitted
    run(["docker", "start", connect])
    wait_healthy("connect")
    if not stored & uncommitted:  # after the restart, so that this attempt drains and is judged
        raise Miss("connect-kill missed its window: no stored record with an uncommitted offset "
                   "(%s)" % info["window"])


def fault_connect_kill_ch_down(ds, info):
    """Kill Connect while ClickHouse has answered none of its INSERTs and Kafka is up."""
    connect, server = container("connect"), container("clickhouse-01")
    run(["docker", "stop", "-t", "60", connect])
    ds.produce()
    run(["docker", "pause", server])
    try:
        run(["docker", "start", connect])
        # On a loaded host Connect's HTTP server can take a while after a start (connection
        # resets meanwhile); /ready itself may stay false while ClickHouse is paused, so wait
        # for its metrics endpoint to answer, then give the fetch its own time.
        wait("Connect's HTTP endpoint not up after start",
             lambda: connect_metric("input_received", "flows_raw") >= 0, 120, every=0.5)
        wait("Connect fetched nothing with ClickHouse paused",
             lambda: connect_metric("input_received", "flows_raw") >= min(ds.n, 10000), 120, every=0.2)
        time.sleep(COMMIT_WAIT_S)  # a commit that does not wait for the ack happens here
        window = {"fetched_at_kill": connect_metric("input_received", "flows_raw"),
                  "inserts_acked_at_kill": connect_metric("output_sent", "clickhouse"),
                  "insert_connections_at_kill": insert_connections()}
        run(["docker", "kill", "--signal", "KILL", connect])
    finally:
        run(["docker", "unpause", server])
    wait_healthy("clickhouse-01")
    time.sleep(3)  # requests the paused server had received are executed now
    settle()
    committed = wait("cannot read committed offsets", committed_offsets, 60)
    if state(connect)[0] == "running":
        raise Fail("Connect restarted before the committed offsets were read")
    stored = ds.stored_ids()
    done = {i for i, (p, o) in ds.offset.items() if o < committed.get(p, 0)}
    window.update(stored_while_connect_dead=len(stored),
                  not_stored_while_connect_dead=ds.n - len(stored),
                  committed_but_not_stored=len(done - stored))
    info["window"] = window
    info["stored_at_fault"] = len(stored)
    if (window["inserts_acked_at_kill"] or not window["insert_connections_at_kill"]
            or window["fetched_at_kill"] <= len(stored)):
        missed = window
    else:
        missed = None
    run(["docker", "start", connect])
    wait_healthy("connect")
    if missed:  # after the restart, so that this attempt drains and is judged
        raise Miss("connect-kill-ch-down missed its window: it needs records fetched and not "
                   "stored, a connection to ClickHouse and no INSERT answered (%s)" % missed)


NO_PROGRESS_S = int(os.environ.get("NO_PROGRESS_S", "120"))
DRAIN_MAX_S = int(os.environ.get("DRAIN_MAX_S", "900"))
DRAIN_COUNTERS = ("sanzu_sink_inserts_total", "sanzu_sink_detail_lookups_total")


def sink_work():
    """{(source, counter): value} of every running Connect that answers: the sink's INSERTs and detail lookups."""
    out = {}
    for source, url in [("connect", CONNECT_URL)] + [(n, "http://localhost:%d" % p) for n, p in CLONES.items()]:
        try:
            with urllib.request.urlopen(url + "/metrics", timeout=5) as r:
                series = eo_lib.parse_metrics(r.read().decode())
        except Exception:  # stopped, starting or killed: no sign of work from it
            continue
        for name in DRAIN_COUNTERS:
            out[source, name] = eo_lib.metric_sum(series, name)
    return out


def drain(ds):
    """Wait until sanzu-connect has committed past the produced records; returns the seconds it took. A slow
    drain is not a failure (midnight: one claim, so one INSERT, per day run, for minutes): eo_lib.DrainJudge
    fails it after NO_PROGRESS_S without progress, or after DRAIN_MAX_S in any case."""
    start, error = time.time(), None
    judge = eo_lib.DrainJudge(ds.next_offset, NO_PROGRESS_S, DRAIN_MAX_S)
    work = {}  # (source, counter) -> the last value it answered: a scrape that fails changes nothing
    while True:
        try:
            committed = committed_offsets()
        except (Fail, OSError, subprocess.TimeoutExpired) as e:
            committed, error = {}, e
        work.update(sink_work())
        state, why = judge.sample(time.time(), committed, *(
            sum(v for (_, name), v in work.items() if name == counter) for counter in DRAIN_COUNTERS))
        if state == "ok":
            return round(time.time() - start, 1)
        if state == "fail":
            behind = ", ".join("%d: committed %s, next %d" % (p, judge.committed.get(p, "none"), ds.next_offset[p])
                               for p in judge.behind())
            raise Fail("sanzu-connect did not commit past the produced records: %s after %d s; partitions behind: "
                       "%s%s" % (why, time.time() - start, behind, "; last error: %s" % error if error else ""))
        time.sleep(2)


def settle():
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH ASYNC INSERT QUEUE")
    # a request Connect gave up on (timeout) may still be running on the server
    wait("an old INSERT is still running", lambda: all(
        int(rows("SELECT count() FROM remote('%s', system.processes) WHERE user = 'sanzu_ingest' "
                 "AND elapsed > 5" % r)[0][0]) == 0 for r in REPLICAS), 90)
    time.sleep(3)
    sync_replicas()


def retry_blocks(ds):
    """The dataset as 4 JSONEachRow INSERT bodies."""
    size = ds.n // 4
    blocks = []
    for b in range(4):
        lines = []
        for i in range(b * size, (b + 1) * size):
            lines.append(json.dumps({
                "time_received": ds.time_of(i), "exporter_address": ds.exp_text[i % EXPORTERS],
                "src_addr": ipv6_text(ds.src(i)), "sampling_rate": 1000,
                "bytes": ds.bytes_of(i), "packets": ds.packets_of(i)}))
        blocks.append(("\n".join(lines) + "\n").encode())
    return blocks


def send_on(replica, body, params=""):
    """INSERT body into sanzu.flows as sanzu_ingest, through the given replica's own server."""
    run(COMPOSE + ["exec", "-T", replica, "sh", "-c",
                   "cat >/tmp/retry-block && wget -q -O - --header 'X-ClickHouse-User: sanzu_ingest' "
                   "--post-file=/tmp/retry-block 'http://localhost:8123/?query="
                   "INSERT%%20INTO%%20sanzu.flows%%20FORMAT%%20JSONEachRow%s' && rm /tmp/retry-block"
                   % ("&" + params if params else "")],
        data=body)


def fault_retry_block(ds, info):
    """The same 4 blocks: sent together, sent together again, then once more to clickhouse-02."""
    blocks = retry_blocks(ds)
    sql = "INSERT INTO sanzu.flows FORMAT JSONEachRow"
    before = dedup_blocks()
    for attempt in range(2):
        errors = []

        def send(body):
            try:
                ch(sql, data=body, user="sanzu_ingest")
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=send, args=(b,)) for b in blocks]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise Fail("retry-block INSERT failed: %s" % errors[0])
    for b in blocks:
        send_on("clickhouse-02", b)
    info["inserts_sent"] = 12
    info["dedup_before"] = before


# ---------------------------------------------------------------- exactly-once faults (design 7)

TOXI = None  # eo_lib.Toxi, started by the faults that need it
SLOWINS = None  # eo_lib.InsertDelay, zombie-late's proxy
CLONES = {}  # name -> published host port of an extra Connect container
CONNECT_OVERRIDDEN = False  # Connect runs with env other than the stack's default
TABLES = ("flows",) + ROLLUPS
LOCAL = ["%s_local" % t for t in TABLES]


def prefix():
    return ENV.get("COMPOSE_PROJECT_NAME", "docker")


def set_connect(env=None):
    """`up` of the stack's Connect with extra environment (and the run's delivery mode), then verified: compose drops
    a variable its files do not pass on, without a word. compose.2shard.yaml sets CLICKHOUSE_URLS as a literal, so
    that one goes into an override file of its own (never into the shipped files)."""
    compose = COMPOSE
    if env and "CLICKHOUSE_URLS" in env:
        os.makedirs(LOG_DIR, exist_ok=True)
        path = os.path.join(LOG_DIR, "connect-env.override.yaml")
        with open(path, "w") as f:
            f.write("services:\n  connect:\n    environment:\n      CLICKHOUSE_URLS: %s\n"
                    % json.dumps(env["CLICKHOUSE_URLS"]))
        compose = COMPOSE + ["-f", path]
    eo_lib.set_mode(run, compose, MODE, env)
    require_environment(dict(env or {}, SANZU_DELIVERY=MODE))


def require_environment(env):
    """Fail if the stack's Connect was not created with what was asked."""
    cfg = json.loads(run(["docker", "inspect", container("connect")]))[0]["Config"]
    have, cmd = cfg["Env"] or [], cfg["Cmd"] or []
    for k, v in env.items():
        # the one variable compose puts into the command, not into the environment
        ok = ("input.kafka_franz.rebalance_timeout=%s" % v in cmd) if k == "EO_REBALANCE_TIMEOUT" \
            else "%s=%s" % (k, v) in have
        if not ok:
            raise Fail("Connect was not created with %s=%s: %s" % (k, v, sorted(
                e for e in have if e.split("=")[0] == k) or cmd))


def recreate_connect(env=None):
    """Recreate the stack's Connect with extra environment (and the run's delivery mode)."""
    global CONNECT_OVERRIDDEN
    CONNECT_OVERRIDDEN = bool(env)
    set_connect(env)
    wait_healthy("connect")
    wait("Connect /ready false", lambda: urllib.request.urlopen(CONNECT_URL + "/ready", timeout=5).status == 200,
         180, every=2)


def start_clone(meter, name, env=None, mounts=None):
    """A second Connect in the same consumer group. Its metrics join the meter."""
    full = "%s-%s" % (prefix(), name)
    CONNECT_WATCH.remove(full)
    eo_lib.clone_connect(run, container("connect"), full, env, mounts)
    port = wait("no port for %s" % full, lambda: eo_lib.host_port(run, full), 30, every=0.5)
    CLONES[full] = port
    url = "http://localhost:%d" % port
    meter.add_source(full, lambda: urllib.request.urlopen(url + "/metrics", timeout=4).read().decode())
    return full, url


def require_shipped_connect():
    """Before each fault: the stack's Connect runs with the shipped rebalance_timeout, whatever the last fault left
    (zombie-late shortens it). Recreated once if not, then a Fail."""
    want = "input.kafka_franz.rebalance_timeout=45s"
    for recreate in (True, False):
        cmd = json.loads(run(["docker", "inspect", container("connect")]))[0]["Config"]["Cmd"] or []
        if want in cmd:
            return
        if recreate:
            log("Connect does not run with %s: recreating it" % want)
            recreate_connect()
    raise Fail("Connect still does not run with %s: %s" % (want, cmd))


def clone_metric(url, name, label):
    with urllib.request.urlopen(url + "/metrics", timeout=5) as r:
        text = r.read().decode()
    return int(sum(float(l.split()[-1]) for l in text.splitlines()
                   if l.startswith('%s{label="%s"' % (name, label))))


def wait_clone_consuming(url, what="the second Connect never fetched a record"):
    wait(what, lambda: clone_metric(url, "input_received", "flows_raw") > 0, 180, every=1)


def inserts_from(ip):
    """INSERTs of the Connect with this address that run now, on every replica."""
    return sum(int(rows("SELECT count() FROM remote('%s', system.processes) WHERE query_kind = 'Insert' AND user = 'sanzu_ingest' "
                         "AND endsWith(toString(address), ':%s')" % (r, ip))[0][0]) for r in REPLICAS)


def wait_first_insert(url, ip, timeout=60):
    """Seconds until that Connect has sent an INSERT: one runs, or the sink has counted one (it counts
    an INSERT that has ended). None after `timeout`: then the fault goes on and is judged as a miss."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        if inserts_from(ip):
            return round(time.time() - t0, 1)
        with urllib.request.urlopen(url + "/metrics", timeout=5) as r:
            if eo_lib.metric_sum(eo_lib.parse_metrics(r.read().decode()), "sanzu_sink_inserts_total") > 0:
                return round(time.time() - t0, 1)
        time.sleep(0.1)
    return None


CLONE_STOP_OFFSETS = {}  # flows-raw end offsets when clones were stopped: heal_rollups waits for their commit


def stop_clones(meter):
    """Stop the extra Connects like the main one (SIGTERM, so an INSERT in flight finishes with its MV push,
    instead of a SIGKILL that can cut it between the raw commit and the MVs), then remove them; and note the
    topic's end offsets, which the main Connect must have committed (healed or counted what the clones left)
    before heal_rollups compares. A kill that is the fault itself happens inside the fault, not here."""
    if CLONES:
        for p, o in end_offsets("flows-raw").items():
            CLONE_STOP_OFFSETS[p] = max(o, CLONE_STOP_OFFSETS.get(p, 0))
    for full in list(CLONES):
        try:
            if state(full)[0] == "paused":
                run(["docker", "unpause", full])
            run(["docker", "stop", "-t", "60", full], timeout=120)
        except Exception as e:
            log("stop_clones: %s did not stop gracefully: %s" % (full, e))
        CONNECT_WATCH.remove(full)
        meter.drop_source(full)
        CLONES.pop(full)


def toxi():
    global TOXI
    if TOXI is None:
        TOXI = eo_lib.Toxi(run, NETWORK, prefix())
    return TOXI.up()


def slow_inserts():
    global SLOWINS
    if SLOWINS is None:
        SLOWINS = eo_lib.InsertDelay(run, NETWORK, prefix())
    return SLOWINS.up()


def proxies_down():
    if SLOWINS and SLOWINS.running:
        try:  # what it held and what it could not pass on: the only record once the container is gone
            with open(os.path.join(LOG_DIR, "%s.insert-delay-proxy.log" % LOG_LABEL), "w") as f:
                f.write(SLOWINS.log())
        except Exception as e:
            log("the proxy's log could not be saved: %s" % e)
    for p in (TOXI, SLOWINS):
        if p:
            p.down()


def clear_proxy():
    """after_fault: the proxies' toxics and holds removed, verified. If they cannot be, the proxy goes and Connect is
    put back on its own URLs at once, so the heal never waits on a Connect whose replies are still cut."""
    for p in (TOXI, SLOWINS):
        if p is None or not p.running:
            continue
        try:
            p.clear()
        except Exception:
            p.down()
            if CONNECT_OVERRIDDEN:
                ensure_connect_default()
            raise


def via_proxy(t):
    """Connect inserts through the proxy to clickhouse-01 (clickhouse-02 gets the parts by replication)."""
    # only the proxy: with a second URL the sink sends part of its INSERTs straight to clickhouse-02, past the toxic
    return {"CLICKHOUSE_URLS": t.url}


def server_time():
    return int(float(ch("SELECT toUnixTimestamp(now())")))


def exceptions_seen(code, since, replica="clickhouse-01"):
    """INSERTs into the flow tables that ended with exception `code` on `replica` since `since`."""
    system_on(replica, "SYSTEM FLUSH LOGS")
    return int(rows(
        "SELECT count() FROM remote('%s', system.query_log) WHERE exception_code = %d "
        "AND event_time >= toDateTime(%d) AND query_kind = 'Insert'" % (replica, code, since))[0][0])


def wait_lag_low(limit=5000):
    """Precondition: Connect has caught up (a fault starts a catch-up of its own records only: exactly-once
    Connect holds blocks in memory, and a leftover lag from an earlier fault OOM-killed it)."""
    def lag():
        ends, committed = end_offsets("flows-raw"), committed_offsets()
        return sum(max(0, e - committed.get(p, 0)) for p, e in ends.items())

    got = wait("consumer lag stays above %d" % limit, lambda: (
        lambda l: str(l) if l < limit else None)(lag()), 900, every=5)  # str: a lag of 0 is an answer too
    log("consumer lag before the fault: %s" % got)


def start_backlog(ds, after_start=None, on_ready=None, before_start=None, produce=None):  # noqa: F811 (replaces the T2 version: a hook after Connect is up)
    """Produce with Connect stopped, so the fault hits a Connect that is inserting flat out."""
    wait_lag_low()
    cid = container("connect")
    run(["docker", "stop", "-t", "60", cid])
    (produce or ds.produce)()
    if before_start:  # armed before Connect exists: its first INSERT is the one that hangs
        before_start()
    run(["docker", "start", cid])
    wait_healthy("connect")
    wait("Connect /ready false", lambda: urllib.request.urlopen(CONNECT_URL + "/ready", timeout=5).status == 200,
         180, every=2)
    if on_ready:  # before the first fetch: nothing has been inserted yet
        on_ready()
    # /ready is true before the group has assigned partitions (a previous member's session may
    # have to expire first): wait for the first fetched record
    assert_sink_image()
    wait_group_stable(1)
    wait("Connect fetched nothing after its start", lambda: connect_metric("input_received", "flows_raw") > 0,
         300, every=2)
    if after_start:
        after_start()


def fault_lost_reply(ds, info):
    """INSERTs commit but their replies never reach Connect (toxiproxy cuts the response)."""
    t = toxi()
    recreate_connect(via_proxy(t))
    # a 50k backlog drains in seconds: cut the replies as soon as Connect starts fetching, not after 15% is stored
    since = server_time() - 2
    # replies are slowed (3 s) from /ready on and cut when the first INSERT of the backlog is on the server: the
    # sink's lookups before an INSERT also use this URL, so a cut from the start would stop it before any INSERT
    start_backlog(ds, on_ready=lambda: t.toxic("latency", "downstream", latency=3000))
    wait("no INSERT reached clickhouse-01", lambda: int(rows(
        "SELECT count() FROM remote('clickhouse-01', system.processes) WHERE query LIKE 'INSERT INTO sanzu.flows%'"
    )[0][0]) > 0, 120, every=0.2)
    t.toxic("limit_data", "downstream", bytes=0)
    cut_at = time.time()
    info["stored_at_fault"] = wait_part_stored(ds)
    time.sleep(LOST_REPLY_S)
    clear_s = t.clear()  # verified: raises ToxicsStuck rather than leave the replies cut
    info["reply_cut_s"] = round(time.time() - cut_at)
    log("lost-reply: replies cut for %d s (clearing the toxics took %.1f s)" % (info["reply_cut_s"], clear_s))
    wait_healthy("connect")
    # the replies were lost, the server finished fine: the proof is the resend that ClickHouse deduplicated. Counted on
    # every replica: on two shards it shows on the replica of shard 2 that took the write, and the cut may meet only those
    info["evidence"] = lambda: dict(server_inserts(since), deduplicated_resends=deduplicated_since(info["dedup_before"]))


def deduplicated_since(before):
    """Parts deduplicated on all replicas since `before` (dedup_blocks()); a restarted server counts from 0."""
    now = dedup_blocks()
    return sum(now[r] - before[r] if now[r] >= before[r] else now[r] for r in now)


def fault_keeper_unknown(ds, info):
    """The part commits in Keeper but the INSERT's outcome is unknown to the server: Code 319.
    Failpoints (ClickHouse 26.8, ReplicatedMergeTree): replicated_merge_tree_commit_zk_fail_after_op
    (once: Keeper has the block, the call reports a failure) + ..._when_recovering_from_hw_fault
    (regular: the recovery check fails too) = UNKNOWN_STATUS_OF_INSERT. The smt_* failpoints are
    SharedMergeTree's and do nothing here."""
    # armed as soon as Connect fetches: a 50k backlog drains in seconds. The INSERT that hits it hangs ~145 s
    # (Keeper operation timeout, measured) before the server answers 319.
    fps = ("replicated_merge_tree_commit_zk_fail_after_op",
           "replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault")
    since = server_time() - 2
    try:
        # armed when Connect is ready, before its first fetch: the next replicated commit is its INSERT
        start_backlog(ds, on_ready=lambda: [eo_lib.failpoint(system_on, "clickhouse-01", f) for f in fps])
        info["stored_at_fault"] = wait_part_stored(ds)
        # the sink's INSERT carries max_execution_time=30 s (ch_http.go InsertTimeout), so the server kills the
        # hung INSERT with Code 159 (TIMEOUT_EXCEEDED) at 30 s, before the Keeper timeout would give 319
        armed = [time.time()]

        def seen():
            n = exceptions_seen(319, since) + exceptions_seen(159, since)
            if not n and time.time() - armed[0] > 25 and not int(rows(
                    "SELECT count() FROM remote('clickhouse-01', system.processes) WHERE query LIKE "
                    "'INSERT INTO sanzu.flows%' AND elapsed > 3")[0][0]):
                # the 'once' failpoint may have been taken by another replicated commit (a periodic check, a
                # rollup): arm it again until an INSERT of the sink hangs on it
                for f in fps:
                    eo_lib.failpoint(system_on, "clickhouse-01", f, on=False)
                    eo_lib.failpoint(system_on, "clickhouse-01", f)
                armed[0] = time.time()
            return n

        got = wait("no INSERT ended with Code 319 or 159", seen, 420, every=5)
    finally:
        for f in fps:
            eo_lib.failpoint(system_on, "clickhouse-01", f, on=False)
    # reported, not judged: did the part of the 319 / 159 INSERT really commit (NewPart in
    # part_log under the same query id, on the replica that answered)
    system_on("clickhouse-01", "SYSTEM FLUSH LOGS")
    committed = int(rows(
        "SELECT count() FROM remote('clickhouse-01', system.query_log) q WHERE q.exception_code IN (319, 159) "
        "AND q.event_time >= toDateTime(%d) AND q.query_kind = 'Insert' AND q.query_id IN "
        "(SELECT query_id FROM remote('clickhouse-01', system.part_log) WHERE event_type = 'NewPart' "
        "AND event_time >= toDateTime(%d))" % (since, since))[0][0])
    info["window"] = {"unknown_status_inserts": got, "code_319": exceptions_seen(319, since),
                      "code_159": exceptions_seen(159, since), "unknown_inserts_with_committed_part": committed}
    info["committed_part_required"] = True
    info["evidence"] = lambda: {"inserts_with_code_319": exceptions_seen(319, since),
                                "inserts_with_code_159": exceptions_seen(159, since)}


def fault_catch_up(ds, info, meter):
    """The production outage case: Connect starts on the shipped defaults (memory limit CONNECT_MEMORY_LIMIT, 1G)
    with a backlog of CATCHUP_RECORDS (900,000) records over 24 partitions, which it must drain with 0 missing, 0
    duplicates and no OOM kill. Records the container's OOMKilled flag, restart count, cgroup memory.peak and
    the drain time (Connect's start to the committed end)."""
    cid = container("connect")
    start_backlog(ds)
    still_inserting(ds, info, "at_the_start")
    started = time.time()
    t_start = json.loads(run(["docker", "inspect", cid]))[0]["State"]["StartedAt"]

    def done():
        c = committed_offsets()
        return all(c.get(p, 0) >= ds.next_offset[p] for p in ds.partitions)

    wait("Connect did not drain the backlog", done, 3600, every=5)
    drained = time.time() - started
    st = json.loads(run(["docker", "inspect", cid]))[0]
    info["stored_at_fault"] = ds.n
    info["window"].update({
        "records": ds.n, "drain_seconds_from_first_fetch": round(drained), "oom_killed": st["State"]["OOMKilled"],
        "restart_count": st["RestartCount"], "started_at": t_start, "memory_limit_bytes": st["HostConfig"]["Memory"],
        "peak_rss_mib": connect_peak_mib(),
        "rows_per_second": round(ds.n / drained) if drained else None})
    if st["State"]["OOMKilled"] or st["RestartCount"]:
        raise Fail("catch-up: Connect was OOM-killed or restarted (%s)" % info["window"])


def fault_sigterm_unknown(ds, info, meter):
    """Connect stops (SIGTERM, or SIGKILL with SIGTERM_FAULT_KILL=1) while an INSERT hangs on the Keeper failpoint
    (raw committed in Keeper, the INSERT's outcome unknown), then restarts and drains. The INSERT's retry
    dies with the process: the next owner's lookup finds the rows in raw and may settle them without an
    INSERT, leaving the rollups short. Expected once the sink keeps its retry on a graceful stop or
    heals/counts it on the next start: 0 short, or short == sanzu_sink_rollups_unverified_total."""
    fps = ("replicated_merge_tree_commit_zk_fail_after_op",
           "replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault")
    hard = os.environ.get("SIGTERM_FAULT_KILL") == "1"
    since = server_time() - 2
    try:
        start_backlog(ds, before_start=lambda: [eo_lib.failpoint(system_on, "clickhouse-01", f) for f in fps])
        wait("no INSERT is hung on the failpoint", lambda: int(rows(
            "SELECT count() FROM remote('clickhouse-01', system.processes) WHERE query LIKE 'INSERT INTO sanzu.flows%' "
            "AND elapsed > 3")[0][0]) > 0, 120, every=0.5)
        info["stored_at_fault"] = wait_part_stored(ds)
        hung = int(rows("SELECT count() FROM remote('clickhouse-01', system.processes) WHERE query LIKE "
                        "'INSERT INTO sanzu.flows%' AND elapsed > 3")[0][0])
        if not hung:  # it may have ended while the 15 % were waited for
            raise Miss("sigterm-during-unknown-insert: the hung INSERT had ended before Connect was stopped")
        t0 = time.time()
        if hard:
            run(["docker", "kill", "--signal", "KILL", container("connect")])
        else:
            run(["docker", "stop", "-t", "60", container("connect")], timeout=120)
        info["window"] = {"stop": "SIGKILL" if hard else "SIGTERM", "stop_seconds": round(time.time() - t0, 1)}
    finally:
        for f in fps:
            eo_lib.failpoint(system_on, "clickhouse-01", f, on=False)
    # the hung INSERT ends by itself (30 s): wait for it, then restart Connect and drain
    wait("an INSERT is still running", lambda: int(rows(
        "SELECT count() FROM remote('clickhouse-01', system.processes) WHERE query LIKE 'INSERT INTO sanzu.flows%'"
    )[0][0]) == 0, 120, every=1)
    run(["docker", "start", container("connect")])
    wait_healthy("connect")
    # with SIGKILL the server logs no 159/319 for the hung INSERT, so the evidence is the count just before the stop
    info["evidence"] = lambda: {"insert_hung_at_stop": hung,
                                "inserts_with_code_159": exceptions_seen(159, since),
                                "inserts_with_code_319": exceptions_seen(319, since)}


def fault_mv_fail(ds, info, kind):
    """A rollup push fails after the raw part committed. transient: TOO_MANY_PARTS (252) on
    flows_5m_local (parts_to_throw_insert = 1); data: a CHECK constraint on it (469)."""
    start_backlog(ds)
    since = server_time() - 2
    info["stored_at_fault"] = wait_part_stored(ds)
    code = 252 if kind == "transient" else 469
    try:
        if kind == "transient":
            ch("ALTER TABLE sanzu.flows_5m_local ON CLUSTER sanzu MODIFY SETTING parts_to_throw_insert = 1")
        else:
            ch("ALTER TABLE sanzu.flows_5m_local ON CLUSTER sanzu ADD CONSTRAINT eo_mv_fail CHECK flow_count < 0")
        wait("no INSERT failed with Code %d on flows_5m_local" % code,
             lambda: exceptions_seen(code, since) or exceptions_seen(code, since, "clickhouse-02"), 120, every=3)
        time.sleep(MV_FAIL_S)
    finally:
        if kind == "transient":
            ch("ALTER TABLE sanzu.flows_5m_local ON CLUSTER sanzu RESET SETTING parts_to_throw_insert")
        else:
            ch("ALTER TABLE sanzu.flows_5m_local ON CLUSTER sanzu DROP CONSTRAINT IF EXISTS eo_mv_fail")
    info["evidence"] = lambda: {"inserts_failed_with_code_%d" % code: exceptions_seen(code, since)
                                + exceptions_seen(code, since, "clickhouse-02")}


# mv-fail-handover needs the push to fail after raw committed. parts_to_throw_insert (252) does not give that: the
# view's sink checks it when it starts, mostly before raw's part is committed (gate row S3 on 20aee7a: in all 3
# attempts none of the second Connect's failed INSERTs left a raw part). A CHECK is evaluated on the block that raw's
# sink has passed on; throwIf raises 395, which the sink takes as transient like 252 (a plain CHECK: 469, data)
MV_PUSH_CODE = 395
MV_PUSH_FAILS = "ADD CONSTRAINT eo_mv_fail CHECK throwIf(flow_count > 0, 'eo_mv_fail') = 0"


def unpushed_tokens(address, since):
    """{token: raw part} of the INSERTs from `address` that failed with Code MV_PUSH_CODE since `since`, left a raw part and
    neither logged a flows_5m part nor succeeded in a retry: raw holds their rows, flows_5m does not."""
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH LOGS")
    new_part = ("SELECT query_id%s FROM clusterAllReplicas('sanzu', system.part_log) WHERE event_type = 'NewPart' AND error = 0 "
                "AND database = 'sanzu' AND table = '%s' AND event_time >= toDateTime(%d)")
    ins = ("SELECT Settings['insert_deduplication_token'] AS token%s FROM clusterAllReplicas('sanzu', system.query_log) WHERE "
           "user = 'sanzu_ingest' AND query_kind = 'Insert' AND event_time >= toDateTime(%d) AND %s")
    return dict(rows(
        "SELECT token, any(part_name) FROM (%s) AS q INNER JOIN (%s) AS p USING (query_id) WHERE query_id NOT IN (%s) "
        "AND token != '' AND token NOT IN (%s) GROUP BY token" % (
            ins % (", query_id", since, "exception_code = %d AND endsWith(toString(address), ':%s')" % (MV_PUSH_CODE, address)),
            new_part % (", part_name", "flows_local", since), new_part % ("", "flows_5m_local", since),
            ins % ("", since, "type = 'QueryFinish'"))))


def what_became_of(tokens, log_text, resent):
    """How the new owner dealt with each token of unpushed_tokens: counted (its log says the rollups could not be healed),
    healed (it re-sent that INSERT to heal, and did not count it after), resent (an INSERT of its own with the same
    token succeeded), or nothing. A count for a merged part names no token: it stands for its partition and day."""
    healing = {m.group(1) for l in log_text.splitlines() if "healing rollups" in l for m in [re.search(r'token="?([^\s"]+)', l)] if m}
    lines = unverified_lines(log_text)
    counted = {u["token"] for u in lines}
    cells = {":%s:d%s:" % (u["partition"], u["day"]) for u in lines if not u["token"]}
    out = {"counted": 0, "healed": 0, "resent": 0, "nothing": 0}
    for t in tokens:
        out["counted" if t in counted else "healed" if t in healing else "resent" if t in resent
            else "counted" if any(c in t for c in cells) else "nothing"] += 1
    return {"unpushed_" + k: v for k, v in out.items()}


def fault_mv_fail_handover(ds, info, meter):
    """A rollup push fails while the partition moves: the second Connect stores rows in raw, its push to flows_5m fails
    (MV_PUSH_FAILS), and it is killed before a retry can succeed. The first Connect, alive all
    the time, takes its partitions over, finds rows stored that it did not send, and must heal their rollups or count
    them."""
    start_backlog(ds)
    info["stored_at_fault"] = wait_part_stored(ds)
    name, url = start_clone(meter, "leaver")
    wait_clone_consuming(url)
    still_inserting(ds, info, "before_the_failure")
    address, since = container_ip(name), server_time() - 2
    try:
        ch("ALTER TABLE sanzu.flows_5m_local ON CLUSTER sanzu " + MV_PUSH_FAILS)
        try:
            wait("no INSERT of the second Connect left raw rows without their rollup",
                 lambda: unpushed_tokens(address, since), 60, every=1)
        except Fail as e:
            raise Miss(str(e))
        run(["docker", "kill", "--signal", "KILL", name])
        killed = server_time()
        time.sleep(3)  # its INSERTs on the server end, while the push still fails
        left_behind = unpushed_tokens(address, since)
    finally:
        ch("ALTER TABLE sanzu.flows_5m_local ON CLUSTER sanzu DROP CONSTRAINT IF EXISTS eo_mv_fail")
    info["window"]["raw_parts_without_rollup_at_the_handover"] = len(left_behind)
    log_since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(killed))

    def evidence():
        for r in REPLICAS:
            system_on(r, "SYSTEM FLUSH LOGS")
        resent = {r[0] for r in rows(
            "SELECT DISTINCT Settings['insert_deduplication_token'] FROM clusterAllReplicas('sanzu', system.query_log) WHERE "
            "user = 'sanzu_ingest' AND query_kind = 'Insert' AND type = 'QueryFinish' AND event_time >= toDateTime(%d)" % killed)}
        p = subprocess.run(["docker", "logs", "--since", log_since, container("connect")], capture_output=True, text=True,
                           timeout=limit(60))
        return what_became_of(left_behind, p.stdout + p.stderr, resent)
    info["evidence"] = evidence


def fault_midnight(ds, info, meter):
    """Records straddle a day boundary inside one block; Connect is killed mid-run and the next one
    cuts its blocks differently (other CONNECT_INPUT_BATCH_COUNT), so the replay's blocks and claims
    differ from the first run's."""
    recreate_connect({"CONNECT_INPUT_BATCH_COUNT": "7777"})
    # start_backlog's waits (/ready, the group, the first fetch; every 2 s) let Connect store all 150,000 before
    # the first poll (3 of 3 misses, both runs of 2026-12-15): produce with Connect stopped, then poll from its start
    wait_lag_low()
    cid = container("connect")
    run(["docker", "stop", "-t", "60", cid])
    ds.produce()
    run(["docker", "start", cid])
    info["stored_at_fault"] = wait_part_stored(ds)
    run(["docker", "kill", "--signal", "KILL", cid])
    time.sleep(2)
    stored = ds.stored()
    info["window"] = {"stored_at_kill": stored, "stored_but_uncommitted": stored_uncommitted(ds)}
    recreate_connect({"CONNECT_INPUT_BATCH_COUNT": "3331", "CONNECT_INPUT_BATCH_PERIOD": "2s"})
    if not 0 < stored < ds.n and not ds.alternate:  # the 200-row case is a correctness check: no kill window needed
        raise Miss("midnight missed its window: %d of %d records stored at the kill" % (stored, ds.n))
    if not info["window"]["stored_but_uncommitted"]:
        raise Miss("%s: no stored record was uncommitted at the kill: nothing is replayed in other blocks" % info["fault"])
    def days_in_raw():
        # after the drain: at the kill only the first ~15 % (by offset, so all of the first day) may be stored
        days = int(ch("SELECT uniqExact(toYYYYMMDD(time_received)) FROM %s WHERE %s" % (RAW, ds.where)))
        info["window"]["day_partitions_in_raw"] = days
        return [] if days == 2 or os.environ.get("SABOTAGE") else [
            "%s: the records fell in %d day partition(s), need 2" % (info["fault"], days)]
    info.setdefault("violations", [])
    info["after_drain"] = days_in_raw


REBALANCE_FAULTS = ("rebalance-join", "rebalance-leave-kill", "rebalance-leave-graceful", "rebalance-stall", "zombie-late")


def still_inserting(ds, info, when):
    """Precondition of the rebalance faults: a tenth of the records at least is not stored yet, so that the fault meets
    INSERTs. (With 150,000 records 83 to 100 % were stored before it in every matrix run up to 2026-12-15.)"""
    n = ds.stored()
    info.setdefault("window", {})["stored_" + when] = n
    if n > ds.n * 0.9:
        raise Miss("%d of %d records were stored %s: nothing left for the fault to hit" % (n, ds.n, when.replace("_", " ")))


def fault_rebalance(ds, info, meter, leave=None):
    """A second Connect joins the consumer group under steady ingest; `leave` = kill | graceful: it
    then leaves again (SIGKILL / docker stop)."""
    start_backlog(ds)
    info["stored_at_fault"] = wait_part_stored(ds)
    name, url = start_clone(meter, "join")
    wait_clone_consuming(url)
    info["window"] = {"second_connect_fetched": clone_metric(url, "input_received", "flows_raw"),
                      "second_connect_ip": container_ip(name)}
    still_inserting(ds, info, "at_the_join")
    if leave:
        wait("not 30% stored before the leave", lambda: ds.stored() >= ds.n * 0.3, 120, every=0.5)
        still_inserting(ds, info, "before_the_leave")
        if leave == "kill":
            # fetching is not writing: twice on 2026-12-16 it had 12000 and more records and had not sent an INSERT
            info["window"]["second_connect_sent_after_s"] = wait_first_insert(url, info["window"]["second_connect_ip"])
            still_inserting(ds, info, "before_the_leave")
            run(["docker", "kill", "--signal", "KILL", name])
        else:
            run(["docker", "stop", "-t", "60", name], timeout=90)
        info["window"]["stored_at_leave"] = ds.stored()


def fault_rebalance_stall(ds, info, meter):
    """ClickHouse (both replicas) paused across a rebalance: the first Connect's INSERTs are
    unanswered while a second one joins and takes partitions, so zombie INSERTs land after the new
    owner's."""
    start_backlog(ds)
    info["stored_at_fault"] = wait_part_stored(ds)
    still_inserting(ds, info, "before_the_pause")
    cids = [container(r) for r in REPLICAS]
    wait_insert_running()
    for c in cids:
        run(["docker", "pause", c])
    paused = time.time()
    try:
        name, url = start_clone(meter, "join")
        try:
            wait_clone_consuming(url)
        except Fail as e:  # no rebalance under the stall: nothing to test (the clone stays: after_fault stops it)
            raise Miss("the second Connect fetched nothing while ClickHouse was paused, so no rebalance happened: %s"
                       % e)
        time.sleep(REBALANCE_STALL_S)
    finally:
        unpaused = time.time()
        for c in cids:
            run(["docker", "unpause", c])
    wait_healthy(*REPLICAS)
    time.sleep(3)  # the INSERTs that were in flight end
    info["window"]["inserts_in_flight_during_the_pause"] = inserts_across(paused, unpaused)
    info["window"]["second_connect_fetched"] = clone_metric(url, "input_received", "flows_raw")


def late_inserts(proxy_ip, clone_ip, since, joined, delay_s):
    """The delayed Connect's INSERTs that reached clickhouse-01 after the second one had joined (and were sent before
    it, so as the old owner), and how many of them after an INSERT of the second one for the same partition had ended
    (the true zombies; each is printed), and how many of those after one of the same cell (partition, day, shard). Only INSERTs that succeeded count, on both sides; one that ClickHouse
    deduplicated has succeeded. The printed rows are read_rows: the block once per rollup view too, so equal blocks
    show equal numbers (written_rows does not: the rollups aggregate)."""
    system_on("clickhouse-01", "SYSTEM FLUSH LOGS")
    got = rows("SELECT splitByChar(':', Settings['insert_deduplication_token'])[2] AS p, endsWith(toString(address), '%s') "
               "AS late, toUnixTimestamp64Micro(query_start_time_microseconds) AS t, t + query_duration_ms * 1000 AS done, "
               "Settings['insert_deduplication_token'], read_rows, ProfileEvents['DuplicatedInsertedBlocks'] FROM "
               "remote('clickhouse-01', system.query_log) WHERE user = 'sanzu_ingest' AND query_kind = 'Insert' AND type = 'QueryFinish' AND "
               "event_time >= toDateTime(%d) AND (late OR endsWith(toString(address), '%s')) ORDER BY t"
               % (proxy_ip, since, clone_ip))
    def clock(us):
        return time.strftime("%H:%M:%S", time.gmtime(int(us) / 1e6)) + ".%03d" % (int(us) // 1000 % 1000)

    def cell(token):  # topic:partition:d<day>:g<generation>:u<unit>:s<shard>of<shards>
        t = token.split(":")
        return tuple(t[1:3] + t[5:])

    written, late, zombies, same_cell = {}, 0, 0, 0  # partition, and cell -> the second Connect's first INSERT there
    for p, is_late, at, done, token, n, dup in got:
        if is_late == "0":
            for key in (p, cell(token)):
                written.setdefault(key, (int(done), token, n))
        elif joined * 1e6 < int(at) < (joined + delay_s) * 1e6:
            late += 1
            if p in written and written[p][0] < int(at):
                zombies += 1
                b = written.get(cell(token))
                same = b is not None and b[0] < int(at)
                same_cell += same
                b = b if same else written[p]
                log("late INSERT, partition %s, %s cell: new owner %s, %s rows read, ended %s; old owner %s, %s rows read, "
                    "sent %s, arrived %s, %s (%s blocks)" % (
                        p, "same" if same else "ANOTHER", b[1], b[2], clock(b[0]), token, n, clock(int(at) - delay_s * 1e6),
                        clock(at), "deduplicated" if int(dup) else "not deduplicated", dup))
    return {"delayed_inserts_after_the_join": late, "of_them_for_a_partition_the_second_had_written": zombies,
            "of_those_in_the_same_cell": same_cell}


def fault_zombie_late(ds, info, meter):
    """The first Connect's INSERTs, and nothing else it sends, are held (eo_lib.InsertDelay) until the second one has
    taken its partitions and written to them: they land late, from an owner that lost them. The hold stays below the
    sink's own limit for an INSERT (30 s, plus 5 s for the reply), so the handover is shortened instead of the hold made
    long: the first Connect does not rejoin while its INSERTs hang, and Kafka waits rebalance_timeout for it (the second
    Connect is a copy with the same one, as the group uses its members' highest)."""
    t = slow_inserts()
    recreate_connect(dict(via_proxy(t), EO_REBALANCE_TIMEOUT=ZOMBIE_REBALANCE_TIMEOUT))
    start_backlog(ds)
    info["stored_at_fault"] = wait_part_stored(ds)
    still_inserting(ds, info, "before_the_delay")
    # only INSERTs are held: a delay of every request (toxiproxy latency) met the lookups first, which then timed out,
    # and no INSERT followed them (not hit in 3 attempts, 2026-12-22)
    t.hold(ZOMBIE_DELAY_MS)
    since = time.time()
    try:
        wait("no INSERT was held", t.held, 60, every=0.2)
    except Fail as e:
        raise Miss(str(e))
    time.sleep(2)  # more partitions send theirs
    # straight to ClickHouse: through the proxy its own INSERTs would be as late as the zombie's
    name, url = start_clone(meter, "late", env={"CLICKHOUSE_URLS": "http://clickhouse-01:8123"})
    wait_clone_consuming(url)
    joined = time.time()
    time.sleep(ZOMBIE_DELAY_MS / 1000.0 + 5)
    info["window"].update(late_inserts(container_ip(t.name), container_ip(name), since, joined,
                                       ZOMBIE_DELAY_MS / 1000.0))
    info["window"]["inserts_held"] = t.held()
    t.clear()
    info["window"]["second_connect_fetched"] = clone_metric(url, "input_received", "flows_raw")


def sync_stop_fetches(on):
    for t in LOCAL:
        system_on("clickhouse-02", "SYSTEM %s FETCHES sanzu.%s" % ("STOP" if on else "START", t))


REPLICA_DOWN_FREEZES = 12


def uncommitted_only_on_01():
    """(number of (part, partition) pairs in raw on clickhouse-01 that clickhouse-02 lacks and that hold rows at or above
    the committed offset, the committed offsets). For a frozen Connect: neither figure moves."""
    committed = wait("cannot read committed offsets", committed_offsets, 60)
    on02 = {r[0] for r in rows("SELECT name FROM remote('clickhouse-02', system.parts) WHERE database = 'sanzu' "
                               "AND table = 'flows_local'")}
    return sum(part not in on02 and int(top) >= committed.get(int(p), 0) for part, p, top in rows(
        "SELECT _part, kafka_partition, max(kafka_offset) FROM remote('clickhouse-01', sanzu.flows_local) "
        "WHERE kafka_partition != 65535 GROUP BY _part, kafka_partition")), committed


def fault_replica_down(ds, info, meter, timeout):
    """A claim's winner part exists only on clickhouse-01 (fetches stopped on clickhouse-02), then
    clickhouse-01 goes down and Connect restarts: it cannot see the rows, and Keeper drops its
    identical INSERT as a duplicate of the winner. The partition must hold (reason=visibility);
    when clickhouse-01 is back and fetches resume it continues with no duplicate. timeout: the sink
    runs with CONNECT_SINK_VISIBILITY_TIMEOUT=20s; the hold must outlast it (a part committed in Keeper
    that no answering replica covers has no timeout: never stored again). wait: the stack's Connect holds (the clone of timeout is not scraped by
    Prometheus), and SanzuSinkPartitionBlocked must fire before clickhouse-01 comes back."""
    server = container("clickhouse-01")
    # every replica, as the shipped setting of this layout names them
    both = {"CLICKHOUSE_URLS": ",".join("http://%s:8123" % r for r in REPLICAS)}
    sync_stop_fetches(True)
    try:
        # The first Connect inserts into clickhouse-01 only, so every winner part is there alone (with both URLs
        # the sink moves to clickhouse-02 after any transport error to clickhouse-01, and then its parts are on
        # clickhouse-02 too and nothing holds).
        recreate_connect({"CLICKHOUSE_URLS": "http://clickhouse-01:8123"})
        start_backlog(ds)
        info["stored_at_fault"] = wait_part_stored(ds)
        # A partition holds only for rows that are stored but not committed in Kafka (the restarted Connect
        # replays them): freeze Connect mid-stream, then kill it (as connect-kill does). A freeze between two waves of
        # INSERTs finds every stored row committed (gate row S3 on 047decb: three attempts of three): let Connect run
        # on for a moment and freeze it again, while enough of the run is unstored.
        connect, freezes = container("connect"), 0
        while True:
            run(["docker", "pause", connect])
            freezes += 1
            time.sleep(3)  # as in freeze_kill_connect: what Connect had sent before the freeze lands
            pending, committed = uncommitted_only_on_01()
            stored = ds.stored()
            if pending or freezes >= REPLICA_DOWN_FREEZES or stored > ds.n * 0.7:
                break
            run(["docker", "unpause", connect])
            time.sleep(0.3 + 0.17 * (freezes % 5))  # not in step with the waves
        run(["docker", "kill", "--signal", "KILL", connect])
        # precondition: rows stored on clickhouse-01 alone (fetches on clickhouse-02 stopped) above the committed
        # offset of their partition; else nothing can hold, and the fault says so instead of waiting
        info["window"] = {"uncommitted_parts_only_on_clickhouse_01": pending, "stored_at_kill": stored,
                          "committed_at_kill": committed, "freezes": freezes}
        if not pending:
            # restart Connect (both replicas, clickhouse-01 up) so that this attempt's records drain and are judged
            set_connect(both)
            raise Miss("precondition not met: no row stored on clickhouse-01 alone is above its committed offset "
                       "(%d of %d records stored at the kill; committed %s), so the restarted Connect has nothing "
                       "to wait for" % (stored, ds.n, committed))
        run(["docker", "stop", "-t", "30", server])
        # the restarted Connect has both replicas: it finds clickhouse-01 down and cannot see the rows on clickhouse-02
        if timeout:
            name, url = start_clone(meter, "vis", env=dict(both, CONNECT_SINK_VISIBILITY_TIMEOUT="20s"))
        else:
            set_connect(both)  # still overridden: ensure_connect_default restores it
            name, url = None, CONNECT_URL
        meter_wait = REPLICA_DOWN_HOLD_S
        last = {}

        def held():
            try:
                m = eo_lib.parse_metrics(urllib.request.urlopen(url + "/metrics", timeout=5).read().decode())
            except Exception as e:  # Connect starting (reset, refused, incomplete read): not an answer yet
                last["error"] = str(e)
                return False
            last.pop("error", None)
            last["blocked"] = {k: v for k, v in m.items() if k.startswith("sanzu_sink_partition_blocked_seconds")}
            return eo_lib.metric_sum(m, "sanzu_sink_partition_blocked_seconds", reason="visibility") > 0

        try:
            wait("no partition held for visibility", held, 300, every=2)
        except Fail:
            try:
                cid = name or container("connect")
                st = run(["docker", "inspect", "-f", "{{.State.Status}} restarts={{.RestartCount}} exit={{.State.ExitCode}} "
                          "started={{.State.StartedAt}}", cid]).decode().strip()
            except Exception as e:
                st = "state unknown (%s)" % str(e)[-120:]
            raise Fail("no partition held for visibility within 300 s (%d uncommitted parts only on clickhouse-01); "
                       "Connect %s; last /metrics: %s" % (pending, st, last))
        time.sleep(meter_wait)
        if timeout:
            # three visibility_timeouts (20 s) on: the partition still holds, and has all that time
            time.sleep(60)
            m = eo_lib.parse_metrics(urllib.request.urlopen(url + "/metrics", timeout=5).read().decode())
            info["timeout_check"] = {
                "held_for_s": 60 + meter_wait,
                "blocked_visibility_s": eo_lib.metric_sum(m, "sanzu_sink_partition_blocked_seconds", reason="visibility")}
            if info["timeout_check"]["blocked_visibility_s"] < 60:
                raise Fail("replica-down-timeout: the partition must still hold, for longer than three "
                           "visibility_timeouts (60 s): %s" % info["timeout_check"])
        else:
            # the alert fires while the stack's Connect holds (warning: blocked > 120 s for 1 m)
            info["alert_states"] = wait("SanzuSinkPartitionBlocked did not fire while the partition held", lambda: (
                lambda st: st if "firing" in st else None)(blocked_alert("visibility")), 420, every=10)
    finally:
        run(["docker", "start", server])
        wait_healthy("clickhouse-01")
        sync_stop_fetches(False)
    if timeout:
        # the short-visibility Connect stays until the end of the fault: it stores what is left
        info["clone"] = name
    else:
        wait("Connect /ready false", lambda: urllib.request.urlopen(CONNECT_URL + "/ready", timeout=5).status == 200,
             180, every=2)


def set_group_offsets(offsets):
    """Reset the stopped consumer group to {partition: offset}; the other partitions keep theirs. Fails if Kafka did
    not take an offset (the tool moves one that retention has deleted)."""
    csv = "\n".join("flows-raw,%d,%d" % (p, o) for p, o in sorted(offsets.items()))
    run(COMPOSE + ["exec", "-T", "kafka", "sh", "-c",
                   "printf '%s\\n' > /tmp/reset.csv && KAFKA_HEAP_OPTS=-Xmx64m "
                   "/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group sanzu-connect "
                   "--reset-offsets --from-file /tmp/reset.csv --execute" % csv], timeout=60)
    got = committed_offsets()
    wrong = {p: (o, got.get(p)) for p, o in offsets.items() if got.get(p) != o}
    if wrong:
        raise Fail("the group's offsets were not reset as asked, {partition: (wanted, committed)}: %s" % wrong)


def reset_group(ds, to="start"):
    """Stop Connect, reset the group's offsets (to the first record of the test, per partition;
    to='earliest': to the start of the topic), start Connect."""
    run(["docker", "stop", "-t", "60", container("connect")])
    if to == "earliest":
        kafka_tool("kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group sanzu-connect "
                   "--topic flows-raw --reset-offsets --to-earliest --execute")
    else:
        set_group_offsets({p: min(o for q, o in ds.offset.values() if q == p) for p in ds.partitions})
    run(["docker", "start", container("connect")])
    wait_healthy("connect")


def fault_group_reset(ds, info, meter):
    """Everything is stored; the group is reset while the records are still in raw and Kafka: every
    replayed row must be already_stored, raw and rollups unchanged."""
    start_backlog(ds)
    drain(ds)
    settle()
    before = {r: stored_by_id(ds, r) for r in REPLICAS}
    sink0 = meter.snapshot()[0]
    reset_group(ds, os.environ.get("GROUP_RESET_TO", "start"))
    def replayed():
        c = committed_offsets()
        stored_now = eo_lib.metric_sum(meter.snapshot()[0], "sanzu_sink_rows_total", result="already_stored")
        again = eo_lib.metric_sum(sink0, "sanzu_sink_rows_total", result="already_stored")
        return all(c.get(p, 0) >= ds.next_offset[p] for p in ds.partitions) and stored_now - again >= ds.n

    def raw():
        """The restarted Connect's own counters: it started at the reset, so they hold exactly the replay."""
        m = eo_lib.parse_metrics(urllib.request.urlopen(CONNECT_URL + "/metrics", timeout=5).read().decode())
        return {r: int(eo_lib.metric_sum(m, "sanzu_sink_rows_total", result=r)) for r in ("inserted", "already_stored", "dlq")}

    try:
        wait("the replay did not run to the end of the test records", replayed,
             int(os.environ.get("GROUP_RESET_WAIT_S", "900")), every=3)
    except Fail as e:
        c = committed_offsets()
        raise Fail("%s; the restarted Connect's own sanzu_sink_rows_total: %s; committed %d of %d records past the start, already_stored delta %d of %d (partitions "
                   "behind: %s)" % (e, raw(), sum(min(c.get(p, 0), ds.next_offset[p]) - min(o for q, o in ds.offset.values() if q == p)
                                           for p in ds.partitions), ds.n,
                                    int(eo_lib.metric_sum(meter.snapshot()[0], "sanzu_sink_rows_total", result="already_stored")
                                        - eo_lib.metric_sum(sink0, "sanzu_sink_rows_total", result="already_stored")), ds.n,
                                    sorted(p for p in ds.partitions if c.get(p, 0) < ds.next_offset[p])))
    time.sleep(10)
    info["stored_at_fault"] = ds.n
    info["window"] = {"rows_identical_to_before_reset": all(stored_by_id(ds, r) == before[r] for r in REPLICAS),
                      "connect_own_rows_total": raw()}


def container_ip(cid):
    return run(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                cid]).decode().strip()


def assigned_partitions(ip):
    """flows-raw partitions of the group member(s) connected from `ip`, from `--members --verbose`."""
    out = kafka_tool("kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sanzu-connect "
                     "--members --verbose")
    got = set()
    for line in out.splitlines():
        if "/%s " % ip in line:
            for nums in re.findall(r"flows-raw(?:\(|:)([\d,\s]+)", line):
                got |= {int(n) for n in re.findall(r"\d+", nums)}
    if not got:
        raise Fail("no flows-raw assignment for the member at %s:\n%s" % (ip, out))
    return got


def inserts_unanswered(ip, since_us):
    """INSERTs from `ip` that no reply can have reached before `since_us` (server time, microseconds): still
    running, or finished after it."""
    n = 0
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH LOGS")
        n += int(rows(
            "SELECT (SELECT count() FROM remote('%(r)s', system.processes) WHERE query_kind = 'Insert' AND "
            "endsWith(toString(address), '%(ip)s')) + (SELECT count() FROM remote('%(r)s', system.query_log) WHERE "
            "query_kind = 'Insert' AND type != 'QueryStart' AND endsWith(toString(address), '%(ip)s') AND "
            "event_time >= toDateTime(intDiv(%(t)d, 1000000) - 5) AND "
            "toUnixTimestamp64Micro(event_time_microseconds) >= %(t)d)" % {"r": r, "ip": ip, "t": since_us})[0][0])
    return n


FREEZE_TRIES = 6  # all within the group's session timeout: the frozen member keeps its partitions


def fault_replay_late(ds, info, meter):
    """A replay after the dedup window: two Connects share the partitions; both are frozen (docker pause),
    the window is forced to 0 (INSERTs then ignore the deduplication records Keeper still holds), the stack's Connect is SIGKILLed, and the
    second one, unfrozen, takes its partitions and re-reads blocks whose tokens no longer exist. (Pausing
    Kafka to block the commits does not work: see freeze_kill_connect. The sink asserts the window at
    start, so no Connect is started while it is low.)

    The second Connect must be frozen with no INSERT unanswered: the sink re-sends such an INSERT
    identically when it runs again, and with the block ids gone that stores it twice, which is the window
    violation itself and not what a replay does."""
    start_backlog(ds)
    name, url = start_clone(meter, "second")
    wait_clone_consuming(url)
    wait_group_stable(2)
    victim = container("connect")
    owned = assigned_partitions(container_ip(victim))
    clone_ip = container_ip(name)
    wait("not 30% stored", lambda: ds.stored() >= ds.n * 0.3, 300, every=1)
    # nothing left uncommitted means nothing to replay (cheap check before anything is frozen)
    committed = committed_offsets()
    if all(committed.get(p, 0) >= ds.next_offset[p] for p in owned if p in ds.next_offset):
        raise Miss("replay-late missed its window: every record of the first Connect's partitions was committed "
                   "before the freeze")
    try:
        run(["docker", "pause", victim])
        tries = []
        while True:
            since_us = int(ch("SELECT toUnixTimestamp64Micro(now64(6))"))
            run(["docker", "pause", name])
            time.sleep(3)  # what was sent before the freeze lands: INSERTs finish, a commit in flight is applied
            tries.append(inserts_unanswered(clone_ip, since_us))
            if not tries[-1]:
                break
            run(["docker", "unpause", name])
            if len(tries) == FREEZE_TRIES:
                run(["docker", "unpause", victim])
                raise Miss("replay-late: the second Connect had an INSERT unanswered at each of %d freezes (%s)"
                           % (len(tries), tries))
            time.sleep(0.5)
        # window 0: INSERTs ignore the deduplication records Keeper still holds (measured on 26.8: a token stored
        # once is stored again; the record stays in deduplication_hashes), as if every token had expired
        set_window(0)
        run(["docker", "kill", "--signal", "KILL", victim])  # a paused container is killed without running again
        # precondition, while the second Connect cannot commit: rows stored on the dead one's partitions above
        # their committed offset, which the second one must read again
        committed = wait("cannot read committed offsets", committed_offsets, 60)
        stored = ds.stored_ids()
        pending = sum(1 for i in stored if ds.offset[i][0] in owned and ds.offset[i][1] >= committed.get(ds.offset[i][0], 0))
        info["stored_at_fault"] = len(stored)
        info["window"] = {"keeper_dedup_records_at_kill": keeper_blocks(), "killed_connect_partitions": sorted(owned),
                          "committed_at_kill": {p: committed.get(p, 0) for p in sorted(owned)},
                          "stored_but_uncommitted_on_them": pending, "second_connect_freeze_inserts_unanswered": tries}
        log("replay-late precondition: %s" % json.dumps(info["window"]))
        if not pending:
            set_window(ORIGINAL_WINDOW)
            run(["docker", "unpause", name])
            raise Miss("replay-late: no stored row on the killed Connect's partitions %s is at or above its committed "
                       "offset (%d rows stored; committed %s), so there is nothing to replay"
                       % (sorted(owned), len(stored), info["window"]["committed_at_kill"]))
        run(["docker", "unpause", name])
    finally:  # a failure above must not leave either one frozen under the heal (both are no-ops otherwise)
        for cid in (name, victim):
            subprocess.run(["docker", "unpause", cid], capture_output=True)
    # the stack's Connect is restarted only after the window is restored (it refuses to start below 250000)
    time.sleep(REPLAY_LATE_S)


def keeper_blocks():
    """Deduplication records Keeper holds for flows_local (shard 1): on 26.8 under deduplication_hashes
    (/blocks stays empty). Evidence only: with the window at 0 the cleanup thread removes every one within one
    cleanup period (46 s measured), and an INSERT at window 0 writes none."""
    return int(ch("SELECT count() FROM system.zookeeper WHERE path IN ("
                  "'/clickhouse/tables/01/sanzu/flows_local/deduplication_hashes', "
                  "'/clickhouse/tables/01/sanzu/flows_local/blocks')"))


def fault_data_error_bisect(ds, info):
    """One record in the block violates a CHECK constraint (a data error): it goes to the DLQ at the
    insert stage, the rest is stored once. The sink bisects; the INSERT count is in the sink counters
    (sanzu_sink_inserts_total) and in note.server_inserts."""
    info["constraint_present_after_s"] = set_constraint("flows_local", "eo_bad_port", "src_port != %d" % BAD_PORT)
    since = server_time() - 2
    start_backlog(ds)
    info["stored_at_fault"] = ds.n - len(ds.bad)
    drain(ds)
    settle()
    system_on("clickhouse-01", "SYSTEM FLUSH LOGS")
    ok, failed = rows(
        "SELECT countIf(type = 'QueryFinish'), countIf(type != 'QueryFinish') FROM system.query_log "
        "WHERE user = 'sanzu_ingest' AND query_kind = 'Insert' AND type != 'QueryStart' "
        "AND query_start_time >= toDateTime(%d) AND has(tables, 'sanzu.flows_local')" % since)[0]
    info["window"] = {"server_inserts_ok_clickhouse_01": int(ok), "server_inserts_failed_clickhouse_01": int(failed)}
    info["constraint_absent_after_s"] = set_constraint("flows_local", "eo_bad_port")
    info["evidence"] = lambda: {"data_errors_seen": exceptions_seen(469, since)}


def replay_dlq(group, since, idle=15):
    """connect/dlq/replay.sh in the Connect image with the stack's delivery mode (what `make dlq-replay`
    runs)."""
    img = json.loads(run(["docker", "inspect", container("connect")]))[0]["Config"]["Image"]
    envs = [x for k, v in (("SANZU_DELIVERY", MODE), ("CLICKHOUSE_URL", "http://clickhouse-01:8123"),
                           ("CLICKHOUSE_URLS", ",".join("http://%s:8123" % r for r in REPLICAS)),
                           ("KAFKA_BROKERS", "kafka:9092")) for x in ("-e", "%s=%s" % (k, v))]
    out = run(["docker", "run", "--rm", "--network", NETWORK] + envs +
              ["-v", "%s:/connect:ro" % os.path.join(ROOT, "connect"), "--entrypoint", "sh", img,
               "/connect/dlq/replay.sh", "--from", str(since), "--idle", str(idle), "--group", group,
               "--class", "insert"], timeout=300).decode()
    return out


def fault_dlq_replay_twice(ds, info):
    """One bad row goes to the DLQ (insert stage); the cause is fixed; the DLQ is replayed (group 1)
    and again from the start (a fresh group): the second replay stores nothing."""
    since = int(time.time()) - 5
    info["constraint_present_after_s"] = set_constraint("flows_local", "eo_bad_port", "src_port != %d" % BAD_PORT)
    start_backlog(ds)
    info["stored_at_fault"] = ds.n - 1
    drain(ds)
    settle()
    info["constraint_absent_after_s"] = set_constraint("flows_local", "eo_bad_port")
    out1 = replay_dlq("eo-replay-1-%d" % since, since)
    settle()
    after1 = ds.stored()
    out2 = replay_dlq("eo-replay-2-%d" % since, since)
    settle()
    after2 = ds.stored()
    info["window"] = {"stored_after_replay_1": after1, "stored_after_replay_2": after2,
                      "replay_1": [l for l in out1.splitlines() if l.startswith("total=")],
                      "replay_2": [l for l in out2.splitlines() if l.startswith("total=")]}
    info["replay_stored"] = (after1, after2)
    # the row this fault dead-letters is back in raw (with its own offset) once replay 1 stored it: not absent
    info["dead_lettered_back_in_raw"] = max(0, after1 - (ds.n - 1))
    ds.set_bad(())  # the row is stored now: measure() expects every record, once



# ---------------------------------------------------------------- generation faults (no unit index is used twice)

HOLD_S = int(os.environ.get("HOLD_S", "300"))  # raise-forgotten: how long the cell is watched holding
HOLD_START_S = 180  # a restarted Connect must show the hold within this
BLOCKED = "sanzu_sink_partition_blocked_seconds"
# the sink's hold reasons (enrichers/sink/types.go)
REASON_UNIT_MISSING = "unit_missing"  # a used unit is not in raw; the first 30 s, and until Keeper vouches: visibility
REASON_NOT_USABLE = "generation"  # before usable_from
REASON_SHARD_SILENT = "visibility"  # a replica, or a whole shard, does not answer
MISSING_LOG = "a unit that INSERTs used is not in raw"  # the sink's ERROR, once per claim, when it turns unit_missing


def blocked_now():
    """{partition: (reason, seconds)} of the stack's Connect, its longest wait per partition; None: no answer."""
    try:
        with urllib.request.urlopen(CONNECT_URL + "/metrics", timeout=5) as r:
            series = eo_lib.parse_metrics(r.read().decode())
    except Exception:  # starting, or stopped
        return None
    out = {}
    for key, v in series.items():
        if key.partition("{")[0] == BLOCKED and v > 0:
            p, reason = (re.search(r'[{,]%s="([^"]*)"' % k, key) for k in ("partition", "reason"))
            if p and reason and v > out.get(int(p.group(1)), ("", 0))[1]:
                out[int(p.group(1))] = (reason.group(1), v)
    return out


def waiting_lines(since, reason=None, message="claim is waiting"):
    """Connect's log lines with `message` (default: the WARN of a hold) since `since` (with this reason, if given)."""
    p = subprocess.run(["docker", "logs", "--since", since, container("connect")], capture_output=True, text=True,
                       timeout=limit(60))
    return [l for l in (p.stdout + p.stderr).splitlines() if message in l
            and (reason is None or re.search(r"""\breason["']?[=:]\s*["']?%s\b""" % re.escape(reason), l))]


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def flush_logs():
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH LOGS")


def stop_generators():
    """Stop the stack's own flow generators; returns the containers to start again."""
    ids = run(COMPOSE + ["ps", "-q", "generator", "flowgen"]).decode().split()
    if ids:
        run(["docker", "stop", "-t", "10"] + ids)
    return ids


def all_rows(where, tables=DEDUP_TABLES):
    """{table: rows matching `where`, summed over every replica}."""
    return {t: int(ch("SELECT count() FROM clusterAllReplicas(sanzu, sanzu.%s_local) WHERE %s" % (t, where)))
            for t in tables}


def cell_units(partition, day, mine):
    """Per shard, the units of the newest generation in a cell, ascending: [unit, rows, rows matching `mine`]
    (unit: the index + 1)."""
    out = {}
    for r in LEADERS:
        got = [[int(x) for x in row] for row in rows(
            "SELECT toUInt64(sanzu_unit) AS u, count(), countIf(%s) FROM %s WHERE kafka_partition = %d "
            "AND toYYYYMMDD(time_received) = %d AND sanzu_unit > 0 GROUP BY u ORDER BY u"
            % (mine, on(r, "flows"), partition, day))]
        newest = max([u >> 32 for u, _, _ in got] or [0])
        out[r] = [[u & 0xFFFFFFFF, n, m] for u, n, m in got if u >> 32 == newest]
    return out


def fault_raise_forgotten(ds, info):
    """The operator deletes a whole unit and replays it, and forgets the raise. Records of 11 exporters, then (once
    they are stored) those of the 12th, all to one partition with no live traffic: the 12th's are then the cell's
    top unit and share no rollup or sketch row with another, so that they can be deleted exactly everywhere."""
    bad = info.setdefault("violations", [])
    last = EXPORTERS - 1
    top = "exporter_address = toIPv6('%s')" % ds.exp_text[last]
    part = ds.exp_base[7] % len(end_offsets("flows-raw"))  # byte 7 is the fault's id: any partition does
    stopped = stop_generators()
    try:
        wait_lag_low(1)
        start_backlog(ds, produce=lambda: ds.produce([i for i in range(ds.n) if i % EXPORTERS != last], part))
        drain(ds)
        settle()
        base_rows = all_rows(ds.where, ("flows",))["flows"]
        start_backlog(ds, produce=lambda: ds.produce(range(last, ds.n, EXPORTERS), part))
        drain(ds)
        settle()
        info["stored_at_fault"] = ds.n
        day = int(ch("SELECT any(toYYYYMMDD(time_received)) FROM %s WHERE %s" % (RAW, ds.where)))
        cell = "kafka_partition = %d AND toYYYYMMDD(time_received) = %d" % (part, day)
        units = cell_units(part, day, top)
        deleted = {r: [u for u, _, m in got if m] for r, got in units.items()}
        note = info["window"] = {"partition": part, "day": day, "units": units, "deleted_units": deleted}
        for r, got in units.items():
            if [u for u, _, _ in got] != list(range(1, len(got) + 1)):
                bad.append("raise-forgotten: the committed units of partition %d day %d on %s are not 1..N: %s"
                           % (part, day, r, [u for u, _, _ in got]))
            k = len(deleted[r])
            if not k or k == len(got) or any(n != m for _, n, m in got[-k:]):
                raise Miss("raise-forgotten: on %s the replayed records are not exactly the top unit(s) above at "
                           "least one other: [unit, rows, of them replayed] %s" % (r, got))

        stop_connect()
        wait("INSERTs by sanzu_ingest still running", lambda: not ingest_inserts(), 120, every=2)
        for t in DEDUP_TABLES:
            delete_where("%s_local" % t, top)
        sync_replicas()
        left = all_rows(top)
        if any(left.values()) or all_rows(ds.where, ("flows",))["flows"] != base_rows:
            raise Fail("raise-forgotten: the deletes left %s, or removed rows of other units" % left)
        cell_rows = all_rows(cell, ("flows",))["flows"]
        first = min(ds.offset[i][1] for i in range(last, ds.n, EXPORTERS))
        set_group_offsets({part: first})
        flush_logs()  # a new process knows the used indexes from query_log only
        since = utc_now()
        run(["docker", "start", container("connect")])

        # no raise: the cell must hold
        t0, held_at, answered, other, seen = time.time(), None, 0, {}, {}
        while True:
            now_rows = all_rows(cell, ("flows",))["flows"]
            if now_rows != cell_rows:
                bad.append("raise-forgotten: the cell took rows with no raise after its top unit was deleted (%d rows "
                           "over all replicas, %d before) %d s after Connect's start"
                           % (now_rows, cell_rows, time.time() - t0))
                break
            blocked = blocked_now()
            if blocked is not None:
                answered += 1
                reason, sec = blocked.get(part, (None, 0))
                if reason:
                    seen[reason] = max(sec, seen.get(reason, 0))
                if reason == REASON_UNIT_MISSING:
                    held_at = held_at or time.time()
                elif held_at:  # it must stay unit_missing from then on
                    other[str(reason)] = other.get(str(reason), 0) + 1
            if held_at and time.time() - held_at >= HOLD_S:
                if other or blocked is None:
                    bad.append("raise-forgotten: partition %d did not show reason=%s all through the %d s: polls with "
                               "another reason %s, last answer %s" % (part, REASON_UNIT_MISSING, HOLD_S, other, blocked))
                break
            if not held_at and time.time() - t0 > HOLD_START_S:
                bad.append("raise-forgotten: no %s{partition=\"%d\",reason=\"%s\"} within %d s of Connect's start "
                           "(reasons seen for it: %s; scrapes answered: %d)"
                           % (BLOCKED, part, REASON_UNIT_MISSING, HOLD_START_S, seen or "none", answered))
                break
            time.sleep(5)
        committed = committed_offsets().get(part, 0)
        if committed > first:
            bad.append("raise-forgotten: offset %d of partition %d was committed past the held record %d"
                       % (committed, part, first))
        # the WARN comes at 30 s, when the reason may still be visibility, and then every 5 min; the ERROR names it
        warn, error = waiting_lines(since), waiting_lines(since, REASON_UNIT_MISSING, MISSING_LOG)
        if not warn:
            bad.append("raise-forgotten: no WARN 'claim is waiting' in Connect's log")
        if not error:
            bad.append("raise-forgotten: no ERROR '%s' with reason %s in Connect's log" % (MISSING_LOG, REASON_UNIT_MISSING))
        view_rows = all_rows(top, DEDUP_TABLES[1:])
        if any(view_rows.values()):
            bad.append("raise-forgotten: rows reached the view targets during the hold: %s" % view_rows)
        note.update(replayed_from_offset=first, held_s=round(time.time() - held_at) if held_at else 0,
                    blocked_max_s_by_reason=seen, warn_sample=warn[:2], error_sample=error[:1])
        if held_at:  # Connect still holds: the alert needs 120 s and `for: 1m`, so it fires by now or soon
            try:
                note["alert_states"] = wait("raise-forgotten: %s did not fire for partition %d while it was held with reason %s"
                                            % (ALERT, part, REASON_UNIT_MISSING), lambda: (
                    lambda st: st if "firing" in st else None)(blocked_alert(REASON_UNIT_MISSING, part)), 180, every=10)
            except (Fail, OSError) as e:
                bad.append(str(e))

        stop_connect()
        wait("INSERTs by sanzu_ingest still running", lambda: not ingest_inserts(), 120, every=2)
        note["raised_to"] = raise_generation("insert_faults raise-forgotten: the raise that was forgotten")
        ensure_connect_default()
        # run_one drains, settles and judges: raw and every rollup exact, no duplicate
    finally:
        if stopped:
            run(["docker", "start"] + stopped)


def operator_call(cmd, timeout):
    """Runs an operator script and keeps the call, its exit status, stdout and stderr, whole, in
    LOG_DIR/operator-scripts.log, also when it does not end in time."""
    def text(x):
        return x.decode(errors="replace") if isinstance(x, bytes) else x or ""
    t0, status, out, err, timeout = time.time(), "not started", "", "", limit(timeout)
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        status, out, err = p.returncode, p.stdout, p.stderr
        return p
    except subprocess.TimeoutExpired as e:
        status, out, err = "none: stopped after %d s" % timeout, text(e.stdout), text(e.stderr)
        raise
    finally:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(os.path.join(LOG_DIR, "operator-scripts.log"), "a") as fh:
            fh.write("##### %s %s\n$ %s\nexit %s after %.1f s\n--- stdout\n%s\n--- stderr\n%s\n" % (
                utc_now(), LOG_LABEL, shlex.join(cmd), status, time.time() - t0, out, err))


VERIFY = os.path.join(ROOT, "clickhouse", "verify_rollups.sh")  # read-only; the operator's last step
VERIFY_RETRY_S = 30


def server_hour(t):
    """The hour that starts at `t` (unix time) as the operator scripts take it, in the server's time zone."""
    return ch("SELECT formatDateTime(toDateTime(%d), '%%Y-%%m-%%d %%H:00')" % t).strip()


def verify_command(hour, start=None):
    """VERIFY for the hour that starts at `hour` (unix time), or from the hour `start` to the end of that one."""
    return [VERIFY, "--docker", "--project", prefix(), "--from", server_hour(hour if start is None else start),
            "--to", server_hour(hour + 3600)]


def verify_rollups(hour, start=None):
    """Step 5 of the operator procedure with the shipped command: exit 0 for the hour. Exit 5 (could not check: a
    replica down, no rows, the hour still changing) is tried once more and is then an error, never a pass. Returns
    (what it printed, problems)."""
    cmd = verify_command(hour, start)
    for attempt in (1, 2):
        try:
            p = operator_call(cmd, 600)
        except (OSError, subprocess.TimeoutExpired) as e:
            return None, ["delete-and-replay: ERROR: verify_rollups.sh did not run: %s" % e]
        out = (p.stdout + p.stderr).strip()[-900:]
        if p.returncode != 5 or attempt == 2:
            break
        log("delete-and-replay: verify_rollups.sh could not check the hour, once more in %d s: %s" % (VERIFY_RETRY_S, out))
        time.sleep(VERIFY_RETRY_S)
    if p.returncode == 0:
        return out, []
    what = {1: "the rollups differ from raw", 4: "an hour of the range holds no row in any table", 5: "ERROR: it could not check the hour, twice"}.get(p.returncode, "ERROR")
    return out, ["delete-and-replay: verify_rollups.sh exit %d (%s): %s" % (p.returncode, what, out)]


EMPTY_SERVER = "clickhouse-02"
REBUILD = os.path.join(ROOT, "clickhouse", "rebuild_tables.sh")
SEVEN = tuple("%s_local" % t for t in DEDUP_TABLES) + ("sink_generation",)  # the replicated tables the scripts speak of


def why_not_destroy(project, allowed, tree, labels, volumes):
    """Why EMPTY_SERVER and its volumes may not be destroyed, or None. The harness does not start the stack, so whoever did
    must name it (allowed: DESTROY_SERVER_OF), and the container must have been started from this source tree. labels: the
    container's; volumes: {name: labels} of all its named volumes."""
    key = "com.docker.compose."
    if not project or project == "docker":
        return "the project must have a name of its own (COMPOSE_PROJECT_NAME in the env file), not %r" % project
    if allowed != project:
        return "DESTROY_SERVER_OF must name the project %r, it is %r" % (project, allowed)
    if (labels.get(key + "project"), labels.get(key + "service")) != (project, EMPTY_SERVER):
        return "the container is %s of project %s" % (labels.get(key + "service"), labels.get(key + "project"))
    if os.path.realpath(labels.get(key + "project.working_dir") or "/") != os.path.realpath(os.path.join(tree, "deploy/docker")):
        return "the stack was started from %s, not from this tree" % labels.get(key + "project.working_dir")
    want = {"%s_%s-%s" % (project, EMPTY_SERVER, v) for v in ("data", "cold")}
    if set(volumes) != want or any((l or {}).get(key + "project") != project for l in volumes.values()):
        return "its volumes are %s, want %s of this project" % (sorted(volumes), sorted(want))


def server_to_destroy():
    """(container, volumes) of EMPTY_SERVER, or Fail: asked before the first record and again right before the kill."""
    project, cid, labels, volumes = ENV.get("COMPOSE_PROJECT_NAME"), None, {}, {}
    if project and project != "docker" and os.environ.get("DESTROY_SERVER_OF") == project:
        cid = container(EMPTY_SERVER)
        c = json.loads(run(["docker", "inspect", cid]))[0]
        labels = c["Config"]["Labels"] or {}
        volumes = {v["Name"]: v["Labels"] for m in c["Mounts"] if m["Type"] == "volume"
                   for v in json.loads(run(["docker", "volume", "inspect", m["Name"]]))}
    why = why_not_destroy(project, os.environ.get("DESTROY_SERVER_OF"), ROOT, labels, volumes)
    if why:
        raise Fail("empty-server: refused, nothing done: %s" % why)
    return cid, sorted(volumes)


def drop_commands(text):
    """[(server to run it on, replica name, table)] of the SYSTEM DROP REPLICA lines that raise_generation.sh prints."""
    return re.findall(r"^\s*on (\S+): SYSTEM DROP REPLICA '([^']+)' FROM TABLE sanzu\.(\w+)\s*$", text, re.M)


def judge_drop_commands(got, shard):
    """Problems: exactly one command per table of SEVEN, under the name the table has in Keeper, not on the empty server."""
    want = {t: "%s-%s" % (shard, EMPTY_SERVER) if t == "sink_generation" else EMPTY_SERVER for t in SEVEN}
    bad = ["%d commands for %s, want 1" % (n, t) for t in sorted(set(want) | {t for _, _, t in got})
           for n in [sum(x[2] == t for x in got)] if n != (t in want)]
    return bad + ["wrong command: on %s, '%s', %s" % x for x in got if x[0] == EMPTY_SERVER or want.get(x[2], x[1]) != x[1]]


def fault_empty_server(ds, info):
    """clickhouse-02 comes back EMPTY while Keeper still lists it. The generators rest and both servers are in step when it is
    killed, so no row was only there: every later loss is the procedure's or the sink's. (The loss of an only copy is
    another case and not tested here.) It is started empty BEFORE any DROP REPLICA."""
    if SHARDS != 1:
        raise Fail("empty-server is written for one shard")
    bad = info.setdefault("violations", [])
    note = info["window"] = {}
    third = [range(k * ds.n // 3, (k + 1) * ds.n // 3) for k in range(3)]

    def script(want, *args):
        p = operator_call([args[0], "--docker", "--project", prefix()] + list(args[1:]), 600)
        said = (p.stdout + p.stderr).strip()
        log("empty-server: %s: exit %d" % (" ".join((os.path.basename(args[0]),) + args[1:]), p.returncode))
        if p.returncode != want:
            raise Fail("empty-server: %s: exit %d, want %d: %s" % (" ".join(args), p.returncode, want, said[-900:]))
        return said

    def tables():
        return {x[0] for x in rows("SELECT name FROM remote('%s', system.tables) WHERE database = 'sanzu'" % EMPTY_SERVER)}
    stopped = stop_generators()
    try:
        wait_lag_low(1)
        start_backlog(ds, produce=lambda: ds.produce(third[0]))
        drain(ds)
        settle()
        sync_replicas()
        info["stored_at_fault"] = ds.stored()
        shard = ch("SELECT getMacro('shard')").strip()
        before = int(ch("SELECT count() FROM sanzu.flows_local"))
        cid, volumes = server_to_destroy()
        run(["docker", "kill", cid])
        run(["docker", "rm", "-f", cid])
        run(["docker", "volume", "rm"] + volumes)
        run(COMPOSE + ["up", "-d", "--no-deps", "--no-build", EMPTY_SERVER], timeout=180)
        wait_healthy(EMPTY_SERVER)
        left = sorted(tables() & set(SEVEN))
        if left:
            raise Fail("empty-server: %s is not empty: %s" % (EMPTY_SERVER, left))
        # what the sink does meanwhile is recorded, not judged: the rows are judged at the end
        if stopped:
            run(["docker", "start"] + stopped)
        ds.produce(third[1])
        seen, t0 = {}, time.time()
        while time.time() - t0 < 60:
            for _, (reason, sec) in (blocked_now() or {}).items():
                seen[reason] = max(sec, seen.get(reason, 0))
            time.sleep(5)
        note.update(blocked_max_s_by_reason=seen, stored_while_it_was_empty=ds.stored() - info["stored_at_fault"])
        stop_connect()
        wait("INSERTs by sanzu_ingest still running", lambda: not ingest_inserts(), 120, every=2)

        flag = ("--check", "--dropped-replica", EMPTY_SERVER)
        script(5, RAISE, "--check")  # without the flag: a server lacks the table
        got = drop_commands(script(5, RAISE, *flag))
        note["drop_commands"] = ["on %s: '%s' %s" % x for x in got]
        wrong = judge_drop_commands(got, shard)
        if wrong:
            raise Fail("empty-server: raise_generation.sh printed other commands than one per missing table: %s; it printed %s" % (
                wrong, note["drop_commands"]))
        for server, name, table in got:
            system_on(server, "SYSTEM DROP REPLICA '%s' FROM TABLE sanzu.%s" % (name, table))
        said = script(5, RAISE, *flag)  # still refused: the server answers and lacks the tables
        if drop_commands(said) or "no longer lists it" not in said:
            bad.append("empty-server: after the commands raise_generation.sh does not say that Keeper no longer lists it: %s" % said[-600:])
        script(0, REBUILD, "--server", EMPTY_SERVER)
        missing = sorted(set(SEVEN) - tables())
        if missing:
            raise Fail("empty-server: rebuild_tables.sh ended with 0, but %s lacks %s" % (EMPTY_SERVER, missing))
        sync_replicas()
        here, there = (int(rows("SELECT count() FROM remote('%s', sanzu.flows_local)" % r)[0][0]) for r in REPLICAS)
        note.update(raw_rows_before=before, raw_rows_after_the_rebuild=there)
        if here != there or here < before:
            bad.append("empty-server: raw rows: %d before the kill, after the rebuild %d on %s and %d on %s" % (
                before, here, REPLICAS[0], there, REPLICAS[1]))
        note["raised_to"] = raise_generation("insert_faults empty-server: %s rebuilt" % EMPTY_SERVER)
        script(0, RAISE, "--check")
        ds.produce(third[2])
        ensure_connect_default()
    finally:
        if stopped:
            run(["docker", "start"] + stopped)

    def compared():
        said, problems = verify_rollups(HOUR)
        note["verify_rollups"] = said
        return [x.replace("delete-and-replay: ", "empty-server: ") for x in problems]
    info["after_drain"] = compared


REPLAY = os.path.join(ROOT, "clickhouse", "replay_offsets.sh")  # sets the group back for a replay
LAGGING = 5  # delete-and-replay: the partition of flows-raw that lags


def replay_offsets(hour, *options, ok=(0,)):
    """REPLAY for the hour that starts at `hour`: (exit status, {partition: {column: number, None for "-", or text}},
    its messages). A status not in `ok` is a Fail."""
    if not os.path.exists(REPLAY):
        raise Fail("%s is missing: this tree has no script for the replay" % REPLAY)
    cmd = [REPLAY, "--docker", "--project", prefix(), "--from", server_hour(hour)] + list(options)
    p = operator_call(cmd, 600)
    if p.returncode not in ok:
        raise Fail("replay_offsets.sh %s: exit %d: %s" % (" ".join(options), p.returncode, p.stderr.strip()[-900:]))
    return p.returncode, replay_table(p.stdout), p.stderr.strip()


def replay_table(text):
    """Its tab-separated table, by the names in the header."""
    lines = [l.split("\t") for l in text.splitlines() if l.strip()]
    if not lines or lines[0][0] != "partition":
        raise Fail("replay_offsets.sh printed no table: %r" % text[:200])
    value = lambda x: int(x) if x.isdigit() else None if x == "-" else x  # noqa: E731
    return {int(l[0]): dict(zip(lines[0][1:], map(value, l[1:]))) for l in lines[1:]}


def plan_problems(plan, lag_from, first):
    """What is wrong with the planned targets. lag_from: the lagging partition's committed offset; first: {partition:
    first offset of the deleted hour}."""
    bad = []
    for p, o in sorted(first.items()):
        x = plan.get(p)
        if not x or x.get("target") is None:
            bad.append("partition %d has no target" % p)
        elif x["target"] > o or x["committed"] is not None and x["target"] > x["committed"]:
            bad.append("partition %d goes to %s: past the hour's first record (%d) or past the committed offset (%s)"
                       % (p, x["target"], o, x["committed"]))
    x = plan.get(LAGGING) or {}
    if x.get("target") != lag_from or x.get("committed") != lag_from:
        bad.append("the lagging partition %d must stay at its committed offset %d: %s" % (LAGGING, lag_from, x))
    return bad


def trim_topic():
    """Delete every record of flows-raw (Connect has read them all). The harness stamps its records with the hour of the
    test, hours ago; behind newer records, a search by time would find those first, as it never does on a real topic."""
    n = len(end_offsets("flows-raw"))
    what = json.dumps({"version": 1, "partitions": [{"topic": "flows-raw", "partition": p, "offset": -1} for p in range(n)]})
    run(COMPOSE + ["exec", "-T", "kafka", "sh", "-c",
                   "cat > /tmp/trim.json && KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-delete-records.sh "
                   "--bootstrap-server kafka:9092 --offset-json-file /tmp/trim.json"], data=what.encode(), timeout=60)
    starts = {int(l.split(":")[1]): int(l.split(":")[2]) for l in kafka_tool(
        "kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flows-raw --time -2").split() if l.count(":") == 2}
    if starts != end_offsets("flows-raw"):
        raise Fail("flows-raw is not empty after kafka-delete-records: first offsets %s" % starts)


def delete_hour(where):
    """Steps 1 and 2 of the procedure: Connect at 0, no INSERT by sanzu_ingest, the hour deleted from raw and all five
    view targets."""
    global RAISE_PENDING
    if state(container("connect"))[0] == "running":
        stop_connect()
    wait("INSERTs by sanzu_ingest still running", lambda: not ingest_inserts(), 120, every=2)
    RAISE_PENDING = True
    for t in DEDUP_TABLES:
        delete_where("%s_local" % t, where)
    left = all_rows(where)
    if any(left.values()):
        raise Fail("delete-and-replay: rows left after the deletes: %s" % left)


def start_connect():
    run(["docker", "start", container("connect")])
    wait_healthy("connect")


def reset_by_hand(ds, hour, where, lag_from, note, bad):
    """The control: the same scenario with the reset the runbook had, --to-datetime to a time before the bad data (which
    begins at ds.boundary). It must lose records in two ways, and the checks at the end must show it. Afterwards the
    test puts everything back: the hour is deleted again by the caller, the lagging partition set back here."""
    at = ds.boundary - 60
    raise_generation("insert_faults delete-and-replay: control, reset by hand", 0)
    said = kafka_tool("kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group sanzu-connect --topic flows-raw "
                      "--reset-offsets --to-datetime %s --execute 2>&1" % time.strftime("%Y-%m-%dT%H:%M:%S.000", time.gmtime(at)))
    if "Error" in said:  # the tool ends with 0 all the same
        raise Fail("delete-and-replay: the reset by hand failed: %s" % said.strip()[-400:])
    moved = committed_offsets().get(LAGGING, 0)
    start_connect()
    wait_lag_low(1)
    settle()
    skipped = {i for i in range(ds.n) if ds.kafka_ms(i) < at * 1000}
    want = {"of_the_deleted_hour": {i for i in skipped if ds.time_of(i) >= hour and not ds.lags(i)},
            "of_the_lagging_partition": {i for i in skipped if ds.lags(i)}}
    lost = set(range(ds.n)) - ds.stored_ids()
    out, differs = verify_rollups(hour, hour - 3600)
    found = audit("delete-and-replay, reset by hand", ds, 0)
    note["reset_by_hand"] = {
        "lost": len(lost), "lagging_partition_moved": [lag_from, moved], "audit": found[0], "audit_says": found[1][:2],
        "verify_rollups_says": differs or "no difference",  # both sides lack the rows: it cannot see this
        **{"lost_" + k: len(lost & v) for k, v in want.items()}}
    log("delete-and-replay: control, reset by hand to %s: %s" % (at, json.dumps(note["reset_by_hand"])))
    if lost != want["of_the_deleted_hour"] | want["of_the_lagging_partition"] or not all(want.values()):
        bad.append("delete-and-replay: the reset by hand lost %d records, expected %s" % (
            len(lost), {k: len(v) for k, v in want.items()}))
    if moved <= lag_from:
        bad.append("delete-and-replay: the reset by hand did not move the lagging partition forward (%d to %d)" % (lag_from, moved))
    if found[0]["unexplained"] != len(lost):
        bad.append("delete-and-replay: after a reset by hand that lost %d records the provenance audit names %s as "
                   "unexplained" % (len(lost), found[0]["unexplained"]))
    stop_connect()
    set_group_offsets({LAGGING: lag_from})


def fault_delete_and_replay(ds, info):
    """The operator procedure of docs/operations-runbook.md with its scripts, on a whole hour that holds the dataset's
    records and no other (see empty_hour). One partition lags: Connect has not read it since before the hour. First the
    control (reset_by_hand), then the same again with replay_offsets.sh."""
    bad = info.setdefault("violations", [])
    hour = ds.hour
    where = "time_received >= toDateTime(%d) AND time_received < toDateTime(%d)" % (hour, hour + 3600)
    if not os.path.exists(REPLAY):
        raise Fail("%s is missing: this tree has no script for the replay" % REPLAY)
    stopped = stop_generators()
    try:
        wait_lag_low(1)

        def produce():
            trim_topic()
            ds.produce_dated([i for i in range(ds.n) if not ds.lags(i)])
        start_backlog(ds, produce=produce)
        drain(ds)
        settle()
        info["stored_at_fault"] = ds.stored()
        stop_connect()
        lag_from = committed_offsets()[LAGGING]
        ds.produce_dated([i for i in range(ds.n) if ds.lags(i)])
        in_hour = [i for i in range(ds.n) if ds.time_of(i) >= hour]
        stored = sum(not ds.lags(i) for i in in_hour)
        total, mine, unknown = (int(x) for x in rows("SELECT count(), countIf(%s), countIf(kafka_partition = 65535) FROM "
                                                     "sanzu.flows WHERE %s" % (ds.where, where))[0])
        if (total, mine, unknown) != (stored, stored, 0):
            raise Fail("delete-and-replay: nothing deleted: the hour must hold %d test rows and no other: %d rows, %d of "
                       "the test, %d without a Kafka position" % (stored, total, mine, unknown))
        first = {}
        for i in in_hour:
            p, o = ds.offset[i]
            first[p] = min(o, first.get(p, o))
        behind = sum(ds.lags(i) for i in range(ds.n))
        if lag_from != min(ds.offset[i][1] for i in range(ds.n) if ds.lags(i)):
            raise Fail("delete-and-replay: partition %d is committed at %d, not before its unread records" % (LAGGING, lag_from))
        note = info["window"] = {"hour": hour, "replayed_from": first, "lagging_partition": LAGGING, "unread_in_it": behind}

        delete_hour(where)
        reset_by_hand(ds, hour, where, lag_from, note, bad)

        # the procedure. The plan comes before the delete: Kafka must still have the records
        _, plan, _ = replay_offsets(hour)
        bad += ["delete-and-replay: plan: " + x for x in plan_problems(plan, lag_from, first)]
        delete_hour(where)
        # 3. raise, with the script's default wait
        gen = raise_generation("insert_faults delete-and-replay: one hour deleted, to be replayed", None)
        usable, wait_s = (int(x) for x in rows("SELECT toUnixTimestamp(usable_from), usable_from - at FROM "
                                               "sanzu.sink_generation WHERE gen = %d" % gen)[0])
        note.update(gen=gen, usable_from=usable, wait_s=wait_s)
        if wait_s != 900:
            bad.append("delete-and-replay: usable_from is %d s after the raise, the documented default is 900" % wait_s)
        # 4. the consumer group, then Connect
        _, plan, _ = replay_offsets(hour, "--apply")
        bad += ["delete-and-replay: --apply: " + x for x in plan_problems(plan, lag_from, first)]
        got = committed_offsets()
        wrong = {p: (x["target"], got.get(p)) for p, x in plan.items() if x["target"] is not None and got.get(p) != x["target"]}
        if wrong:
            raise Fail("delete-and-replay: the group is not where the script says, {partition: (target, committed)}: %s" % wrong)
        note["targets"] = {p: x["target"] for p, x in plan.items()}
        # the script starts some minutes before the hour: these are in raw and must not be stored twice
        note["read_again_although_stored"] = sum(ds.time_of(i) < hour and not ds.lags(i) and o >= note["targets"].get(p, o + 1)
                                                 for i, (p, o) in ds.offset.items())
        if not note["read_again_although_stored"]:
            bad.append("delete-and-replay: no record before the hour is read again: the script's margin was not tested")
        since, started = utc_now(), server_time()
        if started > usable - 600:
            raise Fail("delete-and-replay: only %d s left until usable_from: the hold cannot be shown" % (usable - started))
        run(["docker", "start", container("connect")])
        reasons, early, alerts = {}, None, set()
        while True:
            got = all_rows(where)
            now = server_time()  # read after the rows: rows seen here were there before usable_from
            if now >= usable:
                break
            if any(got.values()) and not early:
                early = "%s rows %d s before usable_from" % (got, usable - now)
            for p, (reason, sec) in (blocked_now() or {}).items():
                if p in first:
                    reasons[reason] = max(sec, reasons.get(reason, 0))
            try:
                alerts |= set(blocked_alert(REASON_NOT_USABLE))
            except Exception as e:
                log("delete-and-replay: Prometheus did not answer: %s" % str(e)[:100])
            time.sleep(10)
        if early:
            bad.append("delete-and-replay: the hour took rows before usable_from: %s" % early)
        flush_logs()
        sent = {r: int(rows("SELECT uniqExact(query_id) FROM remote('%s', system.query_log) WHERE query_kind = 'Insert' AND "
                            "initial_user = 'sanzu_ingest' AND query_start_time >= toDateTime(%d) AND query_start_time < "
                            "toDateTime(%d) AND startsWith(Settings['insert_deduplication_token'], 'flows-raw:')"
                            % (r, started, usable))[0][0]) for r in REPLICAS}
        if any(sent.values()):
            bad.append("delete-and-replay: the sink sent INSERTs before usable_from: %s" % sent)
        if REASON_NOT_USABLE not in reasons:
            bad.append("delete-and-replay: the hold before usable_from was not visible: want %s with reason %s, seen: %s"
                       % (BLOCKED, REASON_NOT_USABLE, reasons or "none"))
        if "firing" not in alerts:
            bad.append("delete-and-replay: %s did not fire for a partition held with reason %s (states seen: %s)" % (
                ALERT, REASON_NOT_USABLE, sorted(alerts) or "none"))
        warn = waiting_lines(since, REASON_NOT_USABLE)
        if not warn:
            bad.append("delete-and-replay: no WARN 'claim is waiting' with reason %s in Connect's log" % REASON_NOT_USABLE)
        note.update(inserts_before_usable_from=sent, blocked_max_s_by_reason=reasons, warn_sample=warn[:2])
        # 5. wait for the replay: lag 0, and the script agrees. Its margin: 30 min after the end of the hour
        wait_lag_low(1)
        deadline = time.time() + 1800
        while True:
            status, table, says = replay_offsets(hour, "--caught-up", "--to", server_hour(hour + 3600), ok=(0, 1))
            if status == 0:
                break
            if time.time() > deadline:
                bad.append("delete-and-replay: lag 0, but --caught-up still says not yet: %s" % says[-400:])
                break
            time.sleep(30)
    finally:
        if stopped:
            run(["docker", "start"] + stopped)

    def replayed():
        """After the drain: the two checks of the procedure. (run_one then compares every record, the rollups and the
        sketches with what was produced.)"""
        note["verify_output"], problems = verify_rollups(hour, hour - 3600)
        note["audit_after_the_replay"], found = audit("delete-and-replay", ds, 0)
        return problems + found

    info["after_drain"] = replayed


SHARD_DOWN_STEPS = 12  # the records of shard-down are produced in this many steps, spread over the outage


def dedup_window_seconds():
    """replicated_deduplication_window_seconds of the six tables (0216 sets it; they must agree)."""
    got = {m.group(1) if m else None for m in (
        re.search(r"replicated_deduplication_window_seconds = (\d+)", e) for _, _, e in table_definitions())}
    if len(got) != 1 or None in got:
        raise Fail("replicated_deduplication_window_seconds is not set, or differs between tables: %s" % got)
    return int(got.pop())


def fault_shard_down(ds, info):
    """Both replicas of shard 2 stopped for longer than the deduplication records live (and than visibility_timeout,
    60 min), while records for both shards keep coming. A sink that gave up waiting, or that took an old record for
    an expired one, would commit past shard 2's records or store them twice afterwards.
    Shard 1 may stand still meanwhile, and that is no violation: "not stored" needs a complete view of EVERY shard, because
    after a change of the layout a row can lie on another shard than its own. So with shard 2 silent the sink cannot say of
    shard 1's records either that they are missing, and stores none. What is asked of shard 1 is that it answers during the
    whole outage (the hold comes from shard 2, not from a dead stack) and that it, like shard 2, grows afterwards."""
    bad = info.setdefault("violations", [])
    window = dedup_window_seconds()
    down_s = int(os.environ.get("SHARD_DOWN_S") or window + 300)
    if down_s < 300:
        raise Fail("SHARD_DOWN_S=%d is too short to tell a hold that ended from one that started late: use at least 300" % down_s)
    if down_s <= window:
        log("shard-down: MECHANICS CHECK ONLY: SHARD_DOWN_S=%d is not above the record window (%d s): every assertion "
            "runs, but a sink that gives up by time would not show" % (down_s, window))
    steps = [range(k * ds.n // SHARD_DOWN_STEPS, (k + 1) * ds.n // SHARD_DOWN_STEPS) for k in range(SHARD_DOWN_STEPS)]
    start_backlog(ds, produce=lambda: ds.produce(steps[0]))  # both shards have units in the cells
    drain(ds)
    settle()
    info["stored_at_fault"] = ds.stored()
    on_shard_1 = "SELECT count() FROM sanzu.flows_local WHERE %s" % ds.where  # on clickhouse-01: needs no other server
    shard_1 = [[0, int(ch(on_shard_1))]]
    waiting = {}  # partition -> its first record of shard 2 produced during the outage: no commit may pass it
    note = info["window"] = {"record_window_s": window, "down_s": down_s, "outlasts_record_window": down_s > window,
                             "shard_1_rows": shard_1}
    reasons, longest, passed = {}, {}, {}
    cids = [container(r) for r in REPLICAS[2:]]
    silent = []  # seconds into the outage at which shard 1 did not answer, asked twice
    watch = info["hold_watch"] = HoldWatch()
    try:
        run(["docker", "stop", "-t", "60"] + cids, timeout=180)
        t0, step = time.time(), 1
        while time.time() - t0 < down_s or step < SHARD_DOWN_STEPS:
            if step < SHARD_DOWN_STEPS and time.time() - t0 >= (step - 1) * down_s / SHARD_DOWN_STEPS:
                ds.produce(steps[step])
                for p, o in (ds.offset[i] for i in steps[step]):
                    if (p + o) % 2:  # the sharding key is kafka_partition + kafka_offset, both weights 1
                        waiting[p] = min(o, waiting.get(p, o))
                step += 1
            n = None
            for _ in range(2):
                try:
                    n = int(ch(on_shard_1))
                    break
                except (Fail, OSError, ValueError, subprocess.SubprocessError):
                    time.sleep(2)
            if n is None:
                silent.append(round(time.time() - t0))
            elif n != shard_1[-1][1]:
                shard_1.append([round(time.time() - t0), n])
            blocked = blocked_now()
            if blocked is not None:  # None: no answer, the last one stands
                longest = {p: sec for p, (_, sec) in blocked.items() if p in waiting}
                for p, (reason, sec) in blocked.items():
                    if p in waiting:
                        reasons[reason] = max(sec, reasons.get(reason, 0))
            try:
                committed = committed_offsets()
            except (Fail, OSError, subprocess.TimeoutExpired):  # one failed read must not end an hour's fault
                committed = {}
            for p, o in waiting.items():
                if committed.get(p, 0) > o:
                    passed.setdefault(p, "offset %d committed, past %d, after %d s" % (committed[p], o, time.time() - t0))
            time.sleep(15)
        note["down_for_s"] = round(time.time() - t0)
        at_return = {1: int(ch(on_shard_1))}
        samples = watch.stop()
    finally:
        watch.stop()
        run(["docker", "start"] + cids, timeout=120)
        wait_healthy(*REPLICAS[2:])
    wait("a replica of shard 2 is still read-only", lambda: not any(int(rows(
        "SELECT countIf(is_readonly) FROM remote('%s', system.replicas)" % r)[0][0]) for r in REPLICAS[2:]), 180, every=3)
    note.update(partitions_with_shard_2_records=len(waiting), blocked_max_s_by_reason=reasons,
                blocked_s_at_the_end=longest)
    if passed:
        bad.append("shard-down: the group committed past records only shard 2 could store, while it was down: %s" % passed)
    if REASON_SHARD_SILENT not in reasons:
        bad.append("shard-down: no partition held with reason %s; seen: %s"
                   % (REASON_SHARD_SILENT, reasons or "none"))
    # the first records came right after the stop, so their hold is as long as the outage unless something ended it;
    # allowed: producing and fetching them, and the last poll before the end (at 300 s the hold must reach 180 s)
    if max(longest.values() or [0]) < down_s - min(240, 0.4 * down_s):
        bad.append("shard-down: the longest hold at the end of the outage was %d s, the outage %d s: a hold ended, or Connect "
                   "restarted" % (max(longest.values() or [0]), note["down_for_s"]))
    if silent:
        bad.append("shard-down: shard 1 did not answer its count query %s s into the outage: the hold may not come from shard 2"
                   % silent)
    held, fired, problems = judge_alerts(samples)
    note.update(held_over_120_s=held, alert_fired=fired)
    bad += ["shard-down: " + x for x in problems]
    if REASON_SHARD_SILENT not in fired:
        bad.append("shard-down: %s never fired for reason %s while shard 2 was silent" % (ALERT, REASON_SHARD_SILENT))
    # what each shard held when shard 2 went down and came back, and what belongs there
    on_shard_2 = "SELECT count() FROM remote('%s', sanzu.flows_local) WHERE %s" % (REPLICAS[2], ds.where)
    at_return[2] = int(rows(on_shard_2)[0][0])
    belongs = {1: sum((p + o) % 2 == 0 for p, o in ds.offset.values()), 2: sum((p + o) % 2 for p, o in ds.offset.values())}

    def both_grew():
        after = {1: int(ch(on_shard_1)), 2: int(rows(on_shard_2)[0][0])}
        note["rows_per_shard"] = {"at_return": at_return, "after_the_drain": after, "belong": belongs}
        return not_grown(at_return, after, belongs)
    info["after_drain"] = both_grew


def not_grown(before, after, belongs):
    """Problems: a shard that stored nothing after shard 2 was back, unless it held all its records already."""
    return ["shard-down: shard %d stored nothing after shard 2 was back (%d of %d records)" % (s, after[s], belongs[s])
            for s in sorted(belongs) if after[s] <= before[s] and before[s] < belongs[s]]


MV_MIGRATION = os.environ.get(
    "MV_MIGRATION", os.path.join(ROOT, "clickhouse", "migrations", "0303_enrich_rollups.sql"))
RESENDS = 3


def fault_retry_block_restart(ds, info):
    """The rollup migration applied again (its ALTER ... MODIFY QUERY on the views), then the same
    4 blocks, each with its own insert_deduplication_token, sent and re-sent RESENDS times through
    each replica after each of: nothing, a restart of clickhouse-01 only (re-sent first through
    clickhouse-02, which was not restarted), a restart of clickhouse-02, the migration applied
    once more. An ALTER on a
    view changes how the server names it in the deduplication token of the view's pushes until
    the next restart (docs/benchmarks/enricher-rollups.md#mv-dedup-after-alter): without the
    migration's rename, the re-sends after a restart are counted again in every rollup."""
    blocks = retry_blocks(ds)
    tokens = ["insert-faults-%s-%d" % (ds.exp_base.hex(), b) for b in range(len(blocks))]
    sent = [0]

    steps = {}

    def resend(step, order, rounds=RESENDS):
        for _ in range(rounds):
            for replica in order:
                for b, tok in zip(blocks, tokens):
                    send_on(replica, b, "insert_deduplication_token=" + tok)
                    sent[0] += 1
        sync_replicas()
        # flows in raw and flows_1m per replica after this step (want ds.n everywhere)
        steps[step] = {r: [int(rows("SELECT count() FROM %s WHERE %s" % (on(r, "flows"), ds.where))[0][0]),
                           int(rows("SELECT sum(flow_count) FROM %s WHERE %s"
                                    % (on(r, "flows_1m"), ds.where))[0][0] or 0)]
                       for r in REPLICAS}

    def migrate():
        with open(MV_MIGRATION, "rb") as f:
            run(COMPOSE + ["exec", "-T", "clickhouse-01", "clickhouse-client", "--multiquery"],
                data=f.read(), timeout=300)

    migrate()  # the state the migration leaves the views in, whatever the stack had before
    resend("sent", REPLICAS, 1)
    resend("resent", REPLICAS)
    # clickhouse-01 restarted, clickhouse-02 not: the re-sends fail over between the two states,
    # first to the replica that was not restarted, then to the one that was (measured apart)
    run(COMPOSE + ["restart", "clickhouse-01"], timeout=180)
    wait_healthy("clickhouse-01")
    resend("after-restart-01, via clickhouse-02", ("clickhouse-02",))
    resend("after-restart-01, via clickhouse-01", ("clickhouse-01",))
    run(COMPOSE + ["restart", "clickhouse-02"], timeout=180)
    wait_healthy("clickhouse-02")
    resend("after-restart-02", REPLICAS)
    migrate()  # a re-send that spans the migration
    resend("after-migration-again", REPLICAS)
    info["window"] = {"raw_and_1m_flows_per_step": steps}
    info["inserts_sent"] = sent[0]
    # both replicas restarted: their counters count from the restart, so report those
    info["dedup_before"] = {r: 0 for r in REPLICAS}


# ---------------------------------------------------------------- deduplication window

def table_definitions():
    return rows("SELECT hostName(), name, engine_full FROM clusterAllReplicas(sanzu, system.tables) "
                "WHERE database = 'sanzu' AND name IN (%s) ORDER BY 1, 2"
                % ",".join("'%s_local'" % t for t in DEDUP_TABLES))


def alter_window(clause):
    for t in DEDUP_TABLES:
        ch("ALTER TABLE sanzu.%s_local ON CLUSTER sanzu %s" % (t, clause))


def windows():
    """replicated_deduplication_window set on each table definition: {(host, table): int | None}."""
    out = {}
    for host, name, engine in table_definitions():
        m = re.search(r"replicated_deduplication_window = (\d+)", engine)
        out[host, name] = int(m.group(1)) if m else None
    return out


def check_windows():
    """The start-up check: replicated_deduplication_window is DEDUP_WINDOW on raw and all five view targets, on
    every replica. Returns it."""
    got = windows()
    if len(got) != len(DEDUP_TABLES) * len(REPLICAS) or set(got.values()) != {DEDUP_WINDOW}:
        raise Fail("replicated_deduplication_window must be %d on %d tables of %d replicas (left over from a killed "
                   "run?): %s" % (DEDUP_WINDOW, len(DEDUP_TABLES), len(REPLICAS), got))
    return DEDUP_WINDOW


def set_window(value):
    """Set (or, None, remove) the window on flows_local and the rollups, every replica."""
    alter_window("RESET SETTING replicated_deduplication_window" if value is None
                 else "MODIFY SETTING replicated_deduplication_window = %d" % value)
    got = set(windows().values())
    if value is not None and got != {value}:
        raise Fail("replicated_deduplication_window = %s not applied everywhere: %s" % (value, windows()))


def delete_where(table, where):
    """Delete rows with a mutation: a lightweight DELETE is refused on flows_local since migration
    0203 (projection prov_units), the procedure tests/provenance.py uses."""
    ch("ALTER TABLE sanzu.%s ON CLUSTER sanzu DELETE WHERE %s SETTINGS mutations_sync = 2" % (table, where))


# ---------------------------------------------------------------- rollup reconciliation

def reconcile():
    """Refresh sanzu.rollup_reconcile_mv on each replica; return its newest check of HOUR:
    {replica: {rollup: {"raw": (flows, bytes, packets), "rollup": (...), "differs": 0|1, "exporters": how many
    differ (0219)}}};
    {} when HOUR is not among the hours it checks (hour_checked)."""
    if not hour_checked():
        return {}
    out = {}
    columns = ("raw_flows", "raw_bytes", "raw_packets", "rollup_flows", "rollup_bytes",
               "rollup_packets", "differs", "differing_exporters")
    for r in REPLICAS:
        since = ch("SELECT toUnixTimestamp64Milli(now64(3))").strip()
        system_on(r, "SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv",
                  "SYSTEM WAIT VIEW sanzu.rollup_reconcile_mv")

        def newest(r=r, since=since):
            got = rows("SELECT `rollup`, %s FROM remote('%s', sanzu.rollup_reconcile) "
                       "WHERE hour = toDateTime(%d) AND check_time >= fromUnixTimestamp64Milli(%s) "
                       "GROUP BY `rollup`"
                       % (", ".join("argMax(%s, check_time)" % c for c in columns), r, HOUR, since))
            return got if len(got) == len(ROLLUPS) else None

        got = wait("no new reconciliation of the test hour on %s" % r, newest, 90)
        out[r] = {}
        for k, *v in got:
            v = [int(x) for x in v]
            out[r][k] = {"raw": v[0:3], "rollup": v[3:6], "differs": v[6], "exporters": v[7]}
    return out


def gap(check):
    """raw minus rollup (flows, bytes, packets) in one reconciliation row."""
    return [a - b for a, b in zip(check["raw"], check["rollup"])]


def reconcile_check(fault, before, part):
    """Compare each rollup with raw, and the reconciliation with both.

    The reconciliation must have counted this fault's rows, and the change it records in
    raw - rollup, per replica and rollup, must equal what the tables show. A rollup that differs
    from raw fails, except after ch-kill when the reconciliation reports exactly that difference:
    an INSERT and its materialized views are not crash-durable together (ClickHouse issue 104661).
    """
    after = reconcile()
    by = {(r["replica"], r["table"]): r for r in part}
    problems, divergence = [], []
    for replica in REPLICAS:
        raw = by[replica, "flows"]
        grew = after[replica]["1m"]["raw"][0] - before[replica]["1m"]["raw"][0]
        if grew != raw["rows"]:
            problems.append("%s: rollup_reconcile raw_flows on %s grew by %d, the fault stored %d"
                            % (fault, replica, grew, raw["rows"]))
        for table in ROLLUPS:
            name = table[len("flows_"):]
            row = by[replica, table]
            # raw minus rollup. One shard: both are against what was produced. Several: a rollup's extra is already
            # against its own shard's raw, and raw's against what was produced over all shards (measure)
            measured = [raw[k] - row[k] if SHARDS == 1 else -row[k] for k in ("extra_flows", "extra_bytes", "extra_packets")]
            check = after[replica][name]
            grew = check["rollup"][0] - before[replica][name]["rollup"][0]
            if grew != row["rows"]:
                problems.append("%s: rollup_reconcile rollup_flows (%s) on %s grew by %d, %s holds %d"
                                % (fault, name, replica, grew, table, row["rows"]))
            recorded = [a - b for a, b in zip(gap(check), gap(before[replica][name]))]
            if check["exporters"] and not any(gap(check)):  # one short, another over by the same (0219)
                problems.append("%s: rollup_reconcile on %s: %s: exporters differ, sums agree (%d differing exporters)"
                                % (fault, replica, table, check["exporters"]))
            reported = recorded == measured and check["differs"] == int(any(gap(check)) or check["exporters"] > 0)
            if not reported:
                problems.append("%s: rollup_reconcile on %s records raw - %s = %s (differs=%d), the "
                                "tables show %s (flows, bytes, packets)"
                                % (fault, replica, table, recorded, check["differs"], measured))
            if row["equals_raw"]:
                continue
            short_ok = (fault in ("mv-fail-data", "sigterm-during-unknown-insert") and not STRICT_EO)
            if short_ok and reported and any(measured):
                over = [row[k] for k in ("extra_flows", "extra_bytes", "extra_packets")]
                if max(over) > 0 or min(measured) < 0:
                    problems.append("%s: %s on %s is not short: minus produced %s, raw minus rollup %s"
                                    % (fault, table, replica, over, measured))
                else:
                    divergence.append({"replica": replica, "table": table, "raw_minus_rollup": measured})
                continue
            # keeper-stall-nodedup sets the dedup window to 0: raw may hold a record twice and the rollups once. The
            # heal rebuilds that away only on shard 1 (rollup_diff reads clickhouse-01), so on shard 2 it is seen here
            raw_extra_ok = fault == "ch-kill" or fault == "keeper-stall-nodedup" and SHARDS > 1 and not STRICT_EO
            if raw_extra_ok and reported and any(measured):
                # tolerated only when the rollup is right and raw holds the extra rows
                # rollup minus produced; on several shards, minus the records this shard holds
                over = row.get("over_produced") or [row[k] for k in ("extra_flows", "extra_bytes", "extra_packets")]
                what = ("ROLLUP SHORT" if min(over) < 0 else
                        "raw below rollup" if min(measured) < 0 else
                        "rollup above what was produced" if any(over) else
                        "rollup buckets differ, totals do not" if not any(measured) else None)
                if what is None:
                    divergence.append({"replica": replica, "table": table, "raw_minus_rollup": measured})
                    continue
                problems.append("%s: %s: %s on %s: minus produced %s, raw minus rollup %s "
                                "(flows, bytes, packets)" % (fault, what, table, replica, over, measured))
            else:
                problems.append("%s: %s on %s differs from flows_local on %s (rollup %d flows, raw %d)"
                                % (fault, table, replica, replica, row["rows"], raw["rows"]))
    note = {"differing": sum(c["differs"] for rep in after.values() for c in rep.values())}
    if divergence:
        note["divergence"] = divergence
        log("%s: rollup divergence, detected by reconciliation: %s" % (fault, "; ".join(
            "%s on %s: raw - rollup = %+d flows, %+d bytes, %+d packets"
            % (d["table"], d["replica"], *d["raw_minus_rollup"]) for d in divergence)))
    return after, note, problems


def cleanup(definitions):
    """Put the table settings back and delete every dataset from raw and the rollups; verify
    both, and report both even when one fails."""
    problems = []
    if table_definitions() != definitions:
        set_window(ORIGINAL_WINDOW)
    if table_definitions() != definitions:
        problems.append("table definitions differ from the start of the run: %s" % windows())
    else:
        log("cleanup: deduplication settings of flows_local and the rollups as before, on every replica")
    if not KEEP and DATASETS:
        try:
            problems += delete_datasets()
        except (Fail, OSError, subprocess.TimeoutExpired) as e:
            problems.append(str(e))
    if RAISE_PENDING:
        problems.append("Connect is left stopped: rows were deleted and the generation was not raised. Run "
                        "clickhouse/raise_generation.sh --docker --project %s --reason ..., then start Connect" % prefix())
    if problems:
        raise Fail("cleanup: " + "; ".join(problems))


DEDUP_NODES = ("deduplication_hashes", "blocks", "async_blocks")  # 26.8 keeps them in deduplication_hashes


def dedup_records():
    """Deduplication records Keeper holds for flows_local and every view target (DEDUP_TABLES), every shard:
    {zookeeper_path: number of records under it} (restore_window_symmetric)."""
    tables = DEDUP_TABLES
    paths = sorted({zp for (zp,) in rows("SELECT DISTINCT zookeeper_path FROM clusterAllReplicas(sanzu, system.replicas) "
                                         "WHERE database = 'sanzu' AND table IN (%s)"
                                         % ", ".join("'%s_local'" % t for t in tables))})
    if len(paths) != len(tables) * SHARDS:
        raise Fail("dedup_records: expected %d replicated tables (%d per shard), Keeper paths %s"
                   % (len(tables) * SHARDS, len(tables), paths))
    return {zp: int(ch("SELECT count() FROM system.zookeeper WHERE path IN (%s)"
                       % ", ".join("'%s/%s'" % (zp, n) for n in DEDUP_NODES))) for zp in paths}


def stop_connect():
    """The stack's Connect stopped gracefully. A clone still running would defeat the point: Fail."""
    if CLONES:
        raise Fail("extra Connects still running, they would insert while the stack's is stopped: %s" % sorted(CLONES))
    run(["docker", "stop", "-t", "60", container("connect")], timeout=120)


def ingest_inserts():
    """INSERTs by sanzu_ingest running on every replica (system.processes): [replica, query_id, seconds]."""
    return [[r] + x for r in REPLICAS for x in rows(
        "SELECT query_id, round(elapsed) FROM remote('%s', system.processes) "
        "WHERE (user = 'sanzu_ingest' OR initial_user = 'sanzu_ingest') AND query_kind = 'Insert'" % r)]


RAISE_EXIT = {2: "usage, or a tool is missing", 3: "Connect or a DLQ replay is up", 4: "an INSERT by sanzu_ingest is running",
              5: "a check could not be made", 6: "sent, but not confirmed on every replica: Connect must not be started"}


def raise_generation(reason, wait_minutes=0):
    """clickhouse/raise_generation.sh on this stack, Connect stopped (it refuses otherwise); returns the new
    generation. wait_minutes None: the script's own default, as an operator runs it. Any non-zero exit is a Fail."""
    global RAISE_PENDING
    if not os.path.exists(RAISE):
        raise Fail("%s is missing: this tree has no migration 0217 (sanzu.sink_generation)" % RAISE)
    cmd = [RAISE, "--docker", "--project", prefix(), "--reason", reason] + (
        [] if wait_minutes is None else ["--wait-minutes", str(wait_minutes)])
    p = operator_call(cmd, 300)
    out = p.stdout.strip()
    if p.returncode or not out.isdigit():
        raise Fail("raise_generation.sh exit %d (%s): %s" % (
            p.returncode, RAISE_EXIT.get(p.returncode, "no generation on stdout: %r" % out[-100:]), p.stderr.strip()[-900:]))
    RAISE_PENDING = False
    RAISES.append({"fault": LOG_LABEL, "reason": reason, "gen": int(out),
                   "wait_minutes": "default" if wait_minutes is None else wait_minutes})
    log("generation raised to %s (%s)" % (out, reason))
    return int(out)


def drain_datasets():
    """Wait for every dataset's records; returns what did not drain (an aborted fault may have left some in flight)."""
    late = []
    for ds in DATASETS:
        if hasattr(ds, "next_offset"):
            try:
                drain(ds)
            except Fail as e:
                late.append(str(e))
    return late


def delete_datasets():
    """Delete this run's rows from raw and every view target; returns problems. Exactly-once: Connect is stopped
    from before the deletes until the generation is raised (the deleted rows' unit indexes are used up: without a
    raise the cells they were in hold for ever). A Fail leaves Connect stopped and RAISE_PENDING set; calling this
    again deletes what is left and raises again, which does no harm."""
    global RAISE_PENDING
    exactly_once = MODE == "exactly-once"
    if not RAISE_PENDING:  # else Connect is stopped on purpose, and nothing can drain
        late = drain_datasets()
        if late and exactly_once:
            # an aborted fault may have left deleted units behind, whose cells hold until a raise: records still
            # in Kafka would be stored again after the deletes below
            log("cleanup: %s; raising the generation, then waiting once more" % "; ".join(late))
            stop_connect()
            RAISE_PENDING = True
            wait("INSERTs by sanzu_ingest still running", lambda: not ingest_inserts(), 120, every=2)
            raise_generation("insert_faults %s: records left behind" % LOG_LABEL)
            ensure_connect_default()
            late = drain_datasets()
        for e in late:
            log("cleanup: %s" % e)
    if exactly_once:
        stop_connect()
        wait("INSERTs by sanzu_ingest still running", lambda: not ingest_inserts(), 120, every=2)
        RAISE_PENDING = True
    where = "(%s)" % " OR ".join(ds.where for ds in DATASETS)
    for t in DEDUP_TABLES:
        delete_where("%s_local" % t, where)
    sync_replicas()
    if exactly_once:
        raise_generation("insert_faults %s" % LOG_LABEL)
        ensure_connect_default()
    left = {t: int(ch("SELECT count() FROM clusterAllReplicas(sanzu, sanzu.%s_local) WHERE %s"
                      % (t, where))) for t in DEDUP_TABLES}
    after = reconcile()
    differing = sum(c["differs"] for rep in after.values() for c in rep.values())
    if any(left.values()) or differing:
        return ["rows left %s, reconciliation %s" % (left, after)]
    log("cleanup: test rows left in raw, rollups and sketches: %d; rollup_reconcile differences for the test "
        "hour: %s" % (sum(left.values()), "0 (%s)" % ", ".join("%s raw=%d" % (r, after[r]["1m"]["raw"][0])
                                                                 for r in REPLICAS)
                      if after else "n/a (the test hour is not among the 3 hours it checks)"))
    return []


# ---------------------------------------------------------------- one fault: run, measure, judge

LOST_REPLY_S = int(os.environ.get("LOST_REPLY_S", "25"))  # replies cut for this long (> Connect's 30 s timeout is not needed)
MV_FAIL_S = int(os.environ.get("MV_FAIL_S", "8"))
REBALANCE_STALL_S = int(os.environ.get("REBALANCE_STALL_S", "20"))
ZOMBIE_DELAY_MS = int(os.environ.get("ZOMBIE_DELAY_MS", "25000"))  # below the sink's insert_timeout (30 s)
ZOMBIE_REBALANCE_TIMEOUT = os.environ.get("ZOMBIE_REBALANCE_TIMEOUT", "5s")
REPLICA_DOWN_HOLD_S = int(os.environ.get("REPLICA_DOWN_HOLD_S", "20"))
REPLAY_LATE_S = int(os.environ.get("REPLAY_LATE_S", "30"))
STRICT_EO = os.environ.get("STRICT_EO") == "1"  # proof that the exactly-once checks fail: no fault is excused
BAD_FAULTS = ("data-error-bisect", "dlq-replay-twice")
WINDOW_FAULTS = ("keeper-stall-nodedup", "replay-late")  # lower the dedup window while Connect runs

# what a fault may do besides the strict default (duplicates 0, rollups_unverified 0)
ALLOW = {
    "ch-kill": {"rollups_unverified"},  # a crash between the raw and the MV commit (#104661)
    "mv-fail-data": {"rollups_unverified", "rollup_short:all"},
    # short only when counted, as below; over only by what the sink counted as other_insert (over_as_counted)
    "mv-fail-handover": {"rollups_unverified", "rollup_short:all", "rollup_over:counted"},
    # the commit that Keeper missed can be a rollup's, with raw committed: after 12 minutes the sink may count instead
    # of heal (docs/delivery.md). Short only when counted
    "keeper-outage": {"rollups_unverified", "rollup_short:all"},
    # a hard stop during an unknown INSERT may leave the rollups short: allowed only when counted
    # (judge_exactly_once requires rollups_unverified > 0 for any short rollup)
    "sigterm-during-unknown-insert": {"rollups_unverified", "rollup_short:all"},
    # replicated_deduplication_window = 0 while Connect runs breaks a documented condition (at least 250000,
    # checked at start-up only): a first INSERT that commits after its retry was sent is stored twice and the
    # sink cannot see it. Outside the guarantee: reported, never failed on; a missing row still fails.
    "keeper-stall-nodedup": {"dups"},
}


def provenance_check():
    """sanzu.provenance_check (migration 0204): refresh it on each replica; the newest check of HOUR:
    {replica: duplicate_rows}, or None when the table does not exist (no migration 0204)."""
    if not int(ch("SELECT count() FROM system.tables WHERE database = 'sanzu' AND name = 'provenance_check'")):
        return None
    out = {}
    for r in REPLICAS:
        since = ch("SELECT toUnixTimestamp64Milli(now64(3))").strip()
        system_on(r, "SYSTEM REFRESH VIEW sanzu.provenance_check_mv", "SYSTEM WAIT VIEW sanzu.provenance_check_mv")

        def newest(r=r, since=since):
            got = rows("SELECT argMax(raw_rows - distinct_offsets, check_time) FROM remote('%s', sanzu.provenance_check) "
                       "WHERE hour = toDateTime(%d) AND check_time >= fromUnixTimestamp64Milli(%s)" % (r, HOUR, since))
            return got[0][0] if got and got[0][0] != "" else None

        out[r] = int(wait("no new provenance check of the test hour on %s" % r, newest, 90))
    return out


def sink_table(report):
    head = "%-13s %-24s %8s %8s %8s %6s %6s %6s %8s %7s %7s %6s %s"
    out = [head % ("mode", "fault", "inserted", "stored", "dlq", "lost", "rollU", "detail",
                   "inserts", "settles", "visWait", "waits", "errors")]
    for f, v in report["faults"].items():
        sk = v["note"].get("sink")
        if sk:
            out.append(head % (MODE, f, sk["inserted"], sk["already_stored"], sk["dlq"], sk["claims_lost"],
                               sk["rollups_unverified"], sk["detail_lookups"],
                               sk["inserts"], sk["settles"], sk["blocked_visibility_max_s"],
                               v["note"].get("claim_waiting_warnings", "-"), sk["errors"] or "-"))
    return "\n".join(out)


DUPLICATE_COUNTS = []  # every whole-table count: {"fault", "seconds", "rows"}, for the report
DUPLICATE_COUNT_SLOW_S = 10


def hit_line(fault, ds, info, note):
    """(did the fault hit live work, what shows it): the fault's evidence line. False is a Miss. Pure: from what the
    fault measured, so a green fault says what its green is worth."""
    w = dict(info.get("window") or {})
    left = lambda n: "?% unstored" if n is None else "%d%% unstored" % round(100 * (1 - n / ds.n))  # noqa: E731
    unstored = lambda n: n is not None and n <= ds.n * 0.9  # noqa: E731  (the limit of still_inserting)
    at = left(info.get("stored_at_fault"))
    dedup = sum((note.get("deduplicated_parts") or {}).values())
    get = lambda k: w.get(k) or 0  # noqa: E731
    failed = lambda: note.get("server_inserts_failed", 0) + note.get("server_inserts_finished_after_30s", 0)  # noqa: E731
    if fault in ("retry-block", "retry-block-restart"):
        return dedup > 0, "%d INSERTs of the same 4 blocks, %d parts deduplicated" % (info["inserts_sent"], dedup)
    if fault == "ch-kill":
        parts, errors = note.get("unfinished_insert_parts", 0), note.get("connect_failed_batches", 0)
        again = note.get("inserts_sent_again", 0)
        return parts + errors + again > 0, "%d unfinished INSERT parts on the killed server, %d INSERTs failed in Connect, " \
            "%d INSERTs running at the kill finished by a server afterwards, %s at 15%% mark, %d kill(s)" % (
                parts, errors, again, at, len(w.get("kill_attempts", ())))
    if fault == "connect-kill":
        return get("stored_but_uncommitted") > 0, "%d records stored but not committed at the kill, %s" % (
            get("stored_but_uncommitted"), at)
    if fault == "connect-kill-ch-down":
        return get("fetched_at_kill") > 0 and not get("inserts_acked_at_kill"), "%d records fetched and none answered at " \
            "the kill, %s" % (get("fetched_at_kill"), at)
    if fault in ("stall", "keeper-stall", "keeper-stall-nodedup"):
        n = failed() + note.get("connect_failed_batches", 0)
        return n > 0, "%d INSERTs failed or took over 30 s in the pause, %s before it" % (n, at)
    if fault == "lost-reply":
        return note.get("deduplicated_resends", 0) > 0, "%d parts of re-sent INSERTs deduplicated after lost replies, %s" % (
            note.get("deduplicated_resends", 0), at)
    if fault == "keeper-unknown":
        return get("unknown_status_inserts") > 0, "%d INSERT(s) ended with an unknown outcome (319: %d, 159: %d), part " \
            "committed in %d, %d parts deduplicated" % (get("unknown_status_inserts"), get("code_319"), get("code_159"),
                                                       get("unknown_inserts_with_committed_part"), dedup)
    if fault == "sigterm-during-unknown-insert":
        return note.get("insert_hung_at_stop", 0) > 0, "%d INSERT(s) hung when Connect stopped, %s" % (
            note.get("insert_hung_at_stop", 0), at)
    if fault == "catch-up":
        return unstored(w.get("stored_at_the_start")), "%s of %d records after Connect's first fetch" % (
            left(w.get("stored_at_the_start")), ds.n)
    if fault == "keeper-outage":
        n = get("of_them_still_active")
        # a part that was Active at Keeper's start is a hit, also if ClickHouse took it out before the first look: the sink
        # may have read it in between (2026-12-16: it did)
        return get("raw_parts_not_in_keeper") > 0, "%d raw parts (%d rows) not in Keeper after %s s without it, %d still Active when it answered (left by: " \
            "%s), %d detached later; %d rollup parts, %d detached; %s before it" % (
                get("raw_parts_not_in_keeper"), get("raw_rows_not_in_keeper"), get("keeper_away_s"), n,
                json.dumps(w.get("ways")), get("raw_parts_detached"), get("rollup_parts_not_in_keeper"),
                get("rollup_parts_detached"), left(w.get("stored_before_the_outage")))
    if fault == "mv-fail-handover":
        n = get("raw_parts_without_rollup_at_the_handover")
        return n > 0, "%d raw parts of the killed Connect had no flows_5m part at the handover: %s; %s before it" % (
            n, ", ".join("%d %s" % (note.get("unpushed_" + k, 0), k) for k in ("healed", "counted", "resent", "nothing")),
            left(w.get("stored_before_the_failure")))
    if fault.startswith("mv-fail-"):
        n = sum(v for k, v in note.items() if k.startswith("inserts_failed_with_code_"))
        return n > 0, "%d INSERTs failed on flows_5m, %s before it" % (n, at)
    if fault in ("midnight", "midnight-alt"):
        return get("stored_but_uncommitted") > 0, "%d records stored but not committed at the kill, %s" % (
            get("stored_but_uncommitted"), left(w.get("stored_at_kill")))
    if fault == "rebalance-stall":
        n = get("inserts_in_flight_during_the_pause")
        return n > 0, "%d INSERTs in flight during the pause, %s before it, second Connect fetched %d" % (
            n, left(w.get("stored_before_the_pause")), get("second_connect_fetched"))
    if fault == "zombie-late":
        n = get("of_them_for_a_partition_the_second_had_written")
        return n > 0, "%d delayed INSERTs landed after the join, %d of them for a partition the second Connect had " \
            "written (%d in the same cell), %s before the delay" % (
                get("delayed_inserts_after_the_join"), n, get("of_those_in_the_same_cell"),
                left(w.get("stored_before_the_delay")))
    if fault in REBALANCE_FAULTS:
        when = "before_the_leave" if "stored_before_the_leave" in w else "at_the_join"
        # INSERTs of the second Connect, by its address (a change of process alone proves nothing: start_backlog restarts
        # the first one). None: the logs could not be read; then what the second one fetched has to do
        by, ip = (note.get("overlaps") or {}).get("inserts_by_address"), w.get("second_connect_ip")
        met = None if by is None or not ip else sum(n for a, n in by.items() if a.endswith(":" + ip) or a == ip)
        return (unstored(w.get("stored_" + when)) and get("second_connect_fetched") > 0 and met != 0,
                "%s %s, second Connect fetched %d and sent %s INSERTs" % (
                    left(w.get("stored_" + when)), when.replace("_", " "), get("second_connect_fetched"),
                    "an unknown number of" if met is None else met))
    if fault in ("replica-down-wait", "replica-down-timeout"):
        n = get("uncommitted_parts_only_on_clickhouse_01")
        return n > 0, "%d uncommitted (part, partition) pairs only on the stopped replica, %s at the kill%s" % (
            n, left(w.get("stored_at_kill")), ", held %d s" % info["timeout_check"]["blocked_visibility_s"]
            if "timeout_check" in info else ", alert fired" if "firing" in info.get("alert_states", ()) else "")
    if fault == "group-reset":
        n = get("connect_own_rows_total") and w["connect_own_rows_total"].get("already_stored", 0)
        return n >= ds.n, "%d rows replayed and found stored, of %d records" % (n, ds.n)
    if fault == "replay-late":
        n = get("stored_but_uncommitted_on_them")
        return n > 0, "%d records of the killed Connect stored but not committed, deduplication window 0, %s" % (n, at)
    if fault == "data-error-bisect":
        return note.get("data_errors_seen", 0) > 0, "%d INSERTs failed with the data error" % note.get("data_errors_seen", 0)
    if fault == "dlq-replay-twice":
        n = [sum(int(x) for l in w.get(k, ()) for x in re.findall(r"\breplayed=(\d+)", l)) for k in ("replay_1", "replay_2")]
        return min(n) > 0, "DLQ rows sent by replay 1 / 2: %d / %d" % tuple(n)
    if fault == "raise-forgotten":
        return bool(w.get("deleted_units")), "deleted unit(s) %s replayed without a raise, held %d s" % (
            json.dumps(w.get("deleted_units")), get("held_s"))
    if fault == "delete-and-replay":
        control = w.get("reset_by_hand") or {}
        return bool(w.get("targets")) and get("unread_in_it") > 0, "the hour deleted and replayed from %d partitions, " \
            "partition %s lagging by %d records, held: %s; a reset by hand lost %s records (%s of the hour, %s of the lagging " \
            "partition)" % (len(w.get("replayed_from") or ()), w.get("lagging_partition"), get("unread_in_it"),
                            json.dumps(w.get("blocked_max_s_by_reason")), control.get("lost"),
                            control.get("lost_of_the_deleted_hour"), control.get("lost_of_the_lagging_partition"))
    if fault == "empty-server":
        return len(w.get("drop_commands") or ()) > 0, "%s came back empty, %d tables still listed by Keeper, %s rows fetched again" % (
            EMPTY_SERVER, len(w.get("drop_commands") or ()), w.get("raw_rows_after_the_rebuild"))
    if fault == "shard-down":
        return get("partitions_with_shard_2_records") > 0, "%d partitions had records for the stopped shard, %s at the " \
            "stop, down %d s, held: %s" % (get("partitions_with_shard_2_records"), at, get("down_for_s"),
                                          json.dumps(w.get("blocked_max_s_by_reason")))
    return False, "no evidence defined for this fault"


def duplicate_positions():
    """Rows of the whole raw table, live traffic included, beyond the first of their Kafka position (one replica per
    shard; rows without a position do not count)."""
    t0 = time.time()
    n, total = (int(x) for x in ch("SELECT count() - uniqExact(kafka_partition, kafka_offset), count() FROM sanzu.flows "
                                   "WHERE kafka_partition != 65535 FORMAT TSV", timeout=300).split())
    took = round(time.time() - t0, 2)
    DUPLICATE_COUNTS.append({"fault": LOG_LABEL, "seconds": took, "rows": total})
    if took > DUPLICATE_COUNT_SLOW_S:
        log("SLOW: counting the duplicates of the whole raw table took %.1f s for %d rows" % (took, total))
    return n


def new_duplicates(before):
    """duplicate_positions above `before`, if they are still there 30 s later (a part an unknown INSERT left on one
    replica only is dropped by then)."""
    if duplicate_positions() <= before:
        return 0
    time.sleep(30)
    sync_replicas()
    return max(0, duplicate_positions() - before)


def counted_before_the_fault(note, count):
    """True if every counted rollup (`count` of them) is reason=old_generation for a part of a generation older than the
    one this fault started with: an earlier fault wrote it, and the sink counts such a part for 10 minutes after the
    raise if its pushes failed (docs/delivery.md). Gate row S4 on 047decb: midnight met two parts of mv-fail-data."""
    start, seen = note.get("generation_at_start"), note.get("heal_tokens") or []
    gens = [re.search(r":g(\d+):", token) for _, token in seen]
    return bool(start and seen and len(seen) == count and all(k == "old_generation" for k, _ in seen)
                and all(g and int(g.group(1)) < start for g in gens))


def over_as_counted(note, table, over):
    """True if a rollup's or sketch's excess over raw (`over` flows in all hours; None: a sketch, whose excess is not in
    flows) is exactly two writers' INSERTs with one token and different rows, a documented limit (docs/delivery.md, case
    2 of the rollups), and the sink counted each such token as other_insert. The logs must name every token."""
    o = note.get("overlaps") or {}
    split, listed = o.get("split_flows", {}).get(table + "_local", 0), o.get("split_tokens", [])
    if split <= 0 or o.get("not_decidable") or o.get("split") != len(listed) or over not in (None, split):
        return False
    wrong = {e["token"] for e in listed if any(r.get("flows_against_raw") or r.get("other_rows") for r in e["rollups"].values())}
    return bool(wrong) and wrong <= {t for k, t in note.get("heal_tokens") or [] if k == "other_insert"}


def judge_exactly_once(fault, ds, part, note, info):
    """Assertions that hold in exactly-once mode only. Returns problems."""
    bad = []
    allow = set() if STRICT_EO else ALLOW.get(fault, set())
    sk = note.get("sink", {})
    for r in part:
        if r["table"] == "flows":
            if r["duplicates"] and "dups" not in allow:
                bad.append("%s: exactly-once: %d duplicate rows in raw on %s" % (fault, r["duplicates"], r["replica"]))
            if r["extra_flows"] and "dups" not in allow:
                bad.append("%s: exactly-once: raw on %s holds %+d flows against what was produced"
                           % (fault, r["replica"], r["extra_flows"]))
        elif r["extra_flows"] > 0 or r["extra_bytes"] > 0 or r["extra_packets"] > 0:
            if "dups" not in allow:
                bad.append("%s: exactly-once: %s on %s counts more than was produced (%+d flows)"
                           % (fault, r["table"], r["replica"], r["extra_flows"]))
    # everything the sink wrote meanwhile, not only this fault's records: what the sink is not sure of it must hold,
    # it has no counter for a block stored on a guess
    note["new_duplicates_whole_table"] = new_duplicates(info["duplicates_before"])
    if note["new_duplicates_whole_table"] and "dups" not in allow:
        bad.append("%s: exactly-once: %d more duplicate (partition, offset) rows in raw than before the fault, live "
                   "traffic included" % (fault, note["new_duplicates_whole_table"]))
    if sk.get("rollups_unverified") and "rollups_unverified" not in allow:
        since = note.get("since_ch_crash_s")
        short = [d for d in note.get("reconcile", {}).get("divergence", ()) if max(d["raw_minus_rollup"]) > 0]
        short = short or note.get("rollup_findings")  # the reconcile runs after the heal's rebuild
        reasons = note.get("heal_reasons") or {}
        only_no_log = set(reasons) == {"no_log"} and reasons["no_log"] == sk["rollups_unverified"]
        if since is not None and since < CH_CRASH_SHADOW_S and not short and not STRICT_EO:
            # counted, never silent: heals of parts from the crash's minutes cannot be proved (lost part_log
            # rows, re-fetched parts); the rollups agree with raw, so this is the conservative count
            note["rollups_unverified_after_ch_crash"] = {"count": sk["rollups_unverified"], "crash_s_before_fault": since}
            NOTED.append((fault, note.get("attempt"), "after a ClickHouse crash", sk["rollups_unverified"],
                          note.get("heal_details")))
        elif not short and only_no_log and not STRICT_EO:
            # every counted heal is reason=no_log: the heal could not prove a merge chain's sources older than its
            # window (the harness's own cleanup, ALTER DELETE with mutations_sync, rewrites every part of the day as
            # young after each fault) and counted rather than assumed. Pre-existing (rebalance-leave-graceful failed
            # on it on d70c9eb). The rollups agreed with raw before any rebuild, so this is a conservative
            # over-count: noted, not failed (accepted by the lead, reported to the orchestrator)
            note["rollups_unverified_no_log_only"] = {"count": sk["rollups_unverified"], "reasons": reasons,
                                                      "details": note.get("heal_details")}
            NOTED.append((fault, note.get("attempt"), "no_log only", sk["rollups_unverified"], note.get("heal_details")))
        elif not note.get("rollup_findings") and not short and not STRICT_EO and counted_before_the_fault(note, sk["rollups_unverified"]):
            note["rollups_unverified_of_earlier_faults"] = sk["rollups_unverified"]
            NOTED.append((fault, note.get("attempt"), "parts of an earlier fault", sk["rollups_unverified"], note.get("heal_details")))
        else:
            bad.append("%s: sanzu_sink_rollups_unverified_total = %d" % (fault, sk["rollups_unverified"]))
    # rollups against raw as heal_rollups found them, before its rebuild (all hours, live traffic included):
    # more than raw only where a fault may leave it and the sink counted exactly that (over_as_counted); short only
    # where the fault may leave a counted shortfall and the sink counted
    over_ok = "rollup_over:counted" in allow
    net = {}
    for f in note.get("rollup_findings", ()):
        net[f["table"]] = net.get(f["table"], 0) + f["rollup_flows"] - f["raw_flows"]
    for f in note.get("rollup_findings", ()):
        d = f["raw_flows"] - f["rollup_flows"]
        if d < 0 and over_ok and over_as_counted(note, f["table"], net[f["table"]]):
            note.setdefault("rollup_over_counted", []).append({"table": f["table"], "hour": f["hour"], "over": -d})
        elif d < 0:
            bad.append("%s: %s hour %d holds %d flows more than raw (before the heal's rebuild)"
                       % (fault, f["table"], f["hour"], -d))
        elif "dups" in allow and d <= note["new_duplicates_whole_table"]:
            # the fault that sets the dedup window to 0 (outside the guarantee, reported only): a re-sent INSERT is
            # stored in raw a second time, and a rollup that missed the first one's push holds those rows once. The
            # rollup is short of raw by no more than raw's duplicates, so it is not short of the records produced
            # (gate row S3 on 1219ed4: raw 633000 with 33000 duplicates, rollups 600000 to 613000)
            note.setdefault("rollup_short_within_raw_duplicates", []).append(
                {"table": f["table"], "hour": f["hour"], "short": d, "raw_duplicates": note["new_duplicates_whole_table"]})
        elif STRICT_EO or "rollups_unverified" not in allow or not sk.get("rollups_unverified"):
            bad.append("%s: %s hour %d is %d flows short of raw (before the heal's rebuild), not a counted case"
                       % (fault, f["table"], f["hour"], d))
    # the distinct-address sketches against raw, for this fault's own rows (the heal neither checks nor rebuilds
    # them): more than raw is never right; short only where a counted rollup shortfall is allowed and counted
    try:
        sketches = sketch_findings(ds)
    except Exception as e:
        sketches = []
        bad.append("%s: the sketches could not be compared with raw: %s" % (fault, e))
    note["sketch_findings"] = sketches
    for t, h, col, r, k in sketches:
        if k > r and over_ok and over_as_counted(note, t, None):
            note.setdefault("sketch_over_counted", []).append({"table": t, "hour": h, "column": col, "over": k - r})
        elif k > r:
            bad.append("%s: %s hour %d estimates %d distinct %s, raw %d: rows not in raw reached the sketch"
                       % (fault, t, h, k, col, r))
        elif STRICT_EO or "rollups_unverified" not in allow or not sk.get("rollups_unverified"):
            bad.append("%s: %s hour %d estimates %d distinct %s, raw %d: a push to the sketch was lost, not a counted case"
                       % (fault, t, h, k, col, r))
    need = []  # (condition, message): the fault must have produced this evidence
    if fault == "mv-fail-data":
        need.append((sk.get("rollups_unverified", 0) > 0, "no sanzu_sink_rollups_unverified_total: the data-class MV failure was not counted"))
    if fault == "sigterm-during-unknown-insert":
        # a short rollup is tolerated only when the sink counted it (docstring of fault_sigterm_unknown:
        # 0 short, or short == counted): an uncounted shortfall is the silent case the heal must never leave
        short = [d for d in note.get("reconcile", {}).get("divergence", ()) if max(d["raw_minus_rollup"]) > 0]
        need.append((not short or sk.get("rollups_unverified", 0) > 0,
                     "a rollup is short (%s) and sanzu_sink_rollups_unverified_total is 0: the shortfall was neither "
                     "healed nor counted" % ", ".join("%s on %s" % (d["table"], d["replica"]) for d in short)))
    if fault == "mv-fail-handover":
        short = [d for d in note.get("reconcile", {}).get("divergence", ()) if max(d["raw_minus_rollup"]) > 0]
        need.append((not (short or note.get("rollup_findings")) or not note.get("unpushed_nothing"),
                     "a rollup is short and the new owner neither healed, counted nor re-sent %s of the killed Connect's "
                     "INSERTs" % note.get("unpushed_nothing")))
    if fault == "mv-fail-transient":
        need.append((sk.get("rollups_unverified", 0) == 0, "transient MV failure left rollups_unverified > 0"))
    if fault == "replica-down-wait":
        need.append((sk.get("blocked_visibility_max_s", 0) > 0 and "firing" in info.get("alert_states", []),
                     "no partition was held with reason=visibility, or SanzuSinkPartitionBlocked did not fire"))
    if fault == "replica-down-timeout":
        need.append((sk.get("blocked_visibility_max_s", 0) > 0 and "timeout_check" in info,
                     "no visibility hold past visibility_timeout"))
    if fault in ("group-reset", "replay-late"):
        need.append((sk.get("already_stored", 0) >= 1, "replay found no row already stored"))
    if fault == "group-reset":
        need.append((sk.get("already_stored", 0) >= ds.n and info["window"]["rows_identical_to_before_reset"],
                     "group-reset: already_stored %s < %d records or rows changed" % (sk.get("already_stored"), ds.n)))
    if fault == "lost-reply":
        need.append((any(note["deduplicated_parts"].values()), "lost-reply: no deduplicated resend"))  # on any shard
    if fault == "keeper-unknown":
        # the part really committed: the sink's retry of the unknown-status block found it stored (already_stored)
        # or ClickHouse deduplicated the resend
        need.append((sk.get("already_stored", 0) > 0 or any(note["deduplicated_parts"].values()),
                     "keeper-unknown: no sign that the unknown-status INSERT had committed (no already_stored, no deduplicated part)"))
    if fault == "data-error-bisect":
        need.append((sk.get("dlq", 0) == 1, "data-error-bisect: sanzu_sink_rows_total{result=dlq} = %s, want 1" % sk.get("dlq")))
    if fault == "dlq-replay-twice":
        a1, a2 = info["replay_stored"]
        need.append((a1 == ds.n - 0 and a2 == a1, "dlq-replay-twice: rows stored after replay 1 / 2 = %s / %s, want %d / %d"
                     % (a1, a2, ds.n, ds.n)))
    if note.get("missed"):  # the fault did not take effect: its evidence is absent by definition (see Miss)
        need = []
    for ok, msg in need:
        if not ok:
            bad.append("%s: %s" % (fault, msg))
    return bad


def keeper_reading(last=False):
    """Keeper's counters (loadtest/keeper.py, which does not raise), or None where that file is not there yet."""
    try:
        import keeper
    except ImportError:
        return None
    return keeper.read(COMPOSE + ["exec", "-T"], REPLICAS, last=last)


def keeper_load(before):
    """What Keeper did since `before`, as figures; a reading that fails never fails a fault."""
    if before is None:
        return None
    try:
        import keeper
        d = keeper.between(before, keeper_reading(last=True))
        for line in keeper.text(d).splitlines():
            log("Keeper: " + line)
        return {k: d.get(k) for k in ("operations", "parts_end", "mem", "errors")}
    except Exception as e:
        log("Keeper's load could not be read: %s" % e)
        return {"error": str(e)[:300]}


def run_one(fid, fault, nonce, meter, reconciled, result, problems, report, attempt=1, last=True):
    """Run one attempt of a fault and judge it. Returns (the new reconciliation baseline, or None to stop the run;
    why the attempt missed, or None). A miss is a problem only on the last attempt; a violation always is."""
    global LOG_LABEL
    LOG_LABEL = fault if attempt == 1 else "%s#%d" % (fault, attempt)
    if fault == "mv-race":
        if not hour_checked():  # it tests rollup_reconcile itself
            problems.append("mv-race: not run: the test hour left the 3 hours rollup_reconcile checks")
            return reconciled, None
        try:
            return run_mv_race(fid, nonce, meter, reconciled, result, problems, report), None
        except (Fail, OSError, subprocess.TimeoutExpired) as e:  # stop here, as the other faults do
            problems.append("%s: %s" % (fault, e))
            return None, None
        finally:
            save_fault_logs()
    try:
        require_shipped_connect()
    except (Fail, OSError, subprocess.SubprocessError) as e:
        problems.append("%s: not run: %s" % (fault, e))
        return None, None
    missed = miss_load = None
    t0 = time.time()
    since_ch_crash = round(t0 - CH_CRASHED_AT) if CH_CRASHED_AT else None
    n = (int(os.environ.get("CATCHUP_RECORDS", "900000")) if fault == "catch-up"
         else 24000 if fault in ("raise-forgotten", "shard-down", "empty-server")
         else 20000 if fault in RB else 10000 if fault in BAD_FAULTS else 200 if fault == "midnight-alt"
         # exactly-once drains ~10k rows/s: a kill at 15 % stored needs a backlog long enough to hit an INSERT; ch-kill's
         # three kills did not fit into 600k (the first or second one missed in 3 of 7 attempts up to 2026-12-15)
         # keeper-stall, mv-fail: 150k were all stored at the fault, which then hit live traffic only, or nothing
         # stall: enough backlog left for another pause when the first one falls between two INSERTs
         # replica-down: stored rows must still be uncommitted at the kill; 150k drain before it on a warm stack
         # replay-late: the unit-token sink drains 600k before the second Connect has joined and the group is
         # stable (3 of 3 misses, 2026-12-15), so the victim's partitions are all committed by the freeze
         else 1500000 if "RECORDS" not in os.environ and (
             fault == "replay-late" or fault in REBALANCE_FAULTS + ("ch-kill", "mv-fail-handover") and MODE == "exactly-once")
         else 600000 if "RECORDS" not in os.environ and (
             (fault in ("stall", "keeper-stall", "keeper-stall-nodedup", "mv-fail-transient", "mv-fail-data", "replica-down-wait", "replica-down-timeout", "keeper-outage") and MODE == "exactly-once")
             # connect-kill freezes Connect while it is still inserting: at-least-once stores 150k before that too
             # replay-late too, after a second Connect has joined: 150k are all committed by then
             or fault in ("connect-kill", "replay-late")
             # at-least-once stores 150k before Keeper is paused (2026-12-19): the replay then duplicates live traffic only
             or fault == "keeper-stall-nodedup")
         else RECORDS)
    try:
        hour = empty_hour() if fault == "delete-and-replay" else None
    except Fail as e:
        problems.append("%s: not run: %s" % (fault, e))
        return None, None
    ds = Dataset(nonce, fid, n, midnight=fault in ("midnight", "midnight-alt"), alternate=fault == "midnight-alt",
                 bad=(5000,) if fault in BAD_FAULTS else (), hour=hour, dated=fault == "delete-and-replay")
    info = {"fault": fault, "generation_at_start": RAISES[-1]["gen"] if RAISES else None}
    if MODE == "exactly-once":
        info["duplicates_before"] = duplicate_positions()
    info["load_before"], keeper_before = host_load(), keeper_reading()
    sink_before = meter.begin_fault()
    dlq_before = sum(end_offsets("flows-dlq").values())
    committed_before = read_offsets() if MODE == "exactly-once" else None
    log_since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    del FAULT_FINDINGS[:]
    stop = False
    try:
        try:
            if fault in RB:
                {"retry-block": fault_retry_block, "retry-block-restart": fault_retry_block_restart}[fault](ds, info)
            else:
                info["dedup_before"] = dedup_blocks()
                {"ch-kill": lambda: fault_ch_kill(ds, info),
                 "connect-kill": lambda: fault_connect_kill(ds, info),
                 "connect-kill-ch-down": lambda: fault_connect_kill_ch_down(ds, info),
                 "stall": lambda: fault_stall(ds, info),
                 "keeper-stall": lambda: fault_keeper_stall(ds, info),
                 "keeper-stall-nodedup": lambda: pause_mid_stream(ds, info, "clickhouse-keeper", lambda: set_window(0)),
                 "lost-reply": lambda: fault_lost_reply(ds, info),
                 "keeper-unknown": lambda: fault_keeper_unknown(ds, info),
                 "sigterm-during-unknown-insert": lambda: fault_sigterm_unknown(ds, info, meter),
                 "catch-up": lambda: fault_catch_up(ds, info, meter),
                 "keeper-outage": lambda: fault_keeper_outage(ds, info, meter),
                 "mv-fail-handover": lambda: fault_mv_fail_handover(ds, info, meter),
                 "mv-fail-transient": lambda: fault_mv_fail(ds, info, "transient"),
                 "mv-fail-data": lambda: fault_mv_fail(ds, info, "data"),
                 "midnight": lambda: fault_midnight(ds, info, meter),
                 "midnight-alt": lambda: fault_midnight(ds, info, meter),
                 "rebalance-join": lambda: fault_rebalance(ds, info, meter),
                 "rebalance-leave-kill": lambda: fault_rebalance(ds, info, meter, "kill"),
                 "rebalance-leave-graceful": lambda: fault_rebalance(ds, info, meter, "graceful"),
                 "rebalance-stall": lambda: fault_rebalance_stall(ds, info, meter),
                 "zombie-late": lambda: fault_zombie_late(ds, info, meter),
                 "replica-down-wait": lambda: fault_replica_down(ds, info, meter, False),
                 "replica-down-timeout": lambda: fault_replica_down(ds, info, meter, True),
                 "group-reset": lambda: fault_group_reset(ds, info, meter),
                 "replay-late": lambda: fault_replay_late(ds, info, meter),
                 "data-error-bisect": lambda: fault_data_error_bisect(ds, info),
                 "dlq-replay-twice": lambda: fault_dlq_replay_twice(ds, info),
                 "raise-forgotten": lambda: fault_raise_forgotten(ds, info),
                 "delete-and-replay": lambda: fault_delete_and_replay(ds, info),
                 "shard-down": lambda: fault_shard_down(ds, info),
                 "empty-server": lambda: fault_empty_server(ds, info)}[fault]()
        except Miss as e:  # judged as usual (drain, count); re-armed by main
            missed, miss_load = str(e), host_load()
        except (Fail, OSError, subprocess.TimeoutExpired) as e:
            # stop here, but still report what the earlier faults found
            problems.append("%s: %s [%s]" % (fault, e, host_load()))  # some of these are a missed moment too
            problems += info.get("violations", [])
            stop = True
            # a server that the fault left killed, stopped or paused; after_fault() and the recovery need it. Connect is theirs
            restore([s for s in SERVICES if s != "connect"])
        if not stop and fault not in RB:
            try:
                info["drain_seconds"] = drain(ds)
            except Fail as e:  # still count: the table shows what is missing
                problems.append("%s: %s" % (fault, e))
        if not stop:
            settle()
            if MODE == "exactly-once" and fault not in RB:
                try:  # a figure, not a check: it never fails the fault
                    info["overlaps"] = insert_overlaps.evaluate(rows, system_on, REPLICAS, t0, time.time(),
                                                                os.path.join(LOG_DIR, "%s.overlaps" % LOG_LABEL))
                    for line in insert_overlaps.text(info["overlaps"]):
                        log("%s: overlaps: %s" % (fault, line))
                except Exception as e:
                    info["overlaps"] = {"error": str(e)[:300]}
                    log("%s: overlaps: could not be counted: %s" % (fault, e))
            info["keeper"] = keeper_load(keeper_before)
            if "after_drain" in info:  # before after_fault, which would rebuild a wrong rollup
                info["violations"] += info["after_drain"]()
        info["claim_waiting"] = claim_waiting_warnings(log_since)
        info["heal_reasons"] = heal_reasons(log_since)
        info["connect_peak_mib"] = connect_peak_mib()
    finally:
        for watch in ("hold_watch", "part_watch"):
            if watch in info:
                info[watch].stop()
        after_fault(fault, meter)
    if stop:
        return None, None
    after = dedup_blocks()
    # the counter restarts with the server
    # parts ClickHouse dropped as duplicates: one deduplicated INSERT counts raw + 3 rollups
    note = {"deduplicated_parts": {
        r: after[r] - info["dedup_before"][r] if after[r] >= info["dedup_before"][r] else after[r]
        for r in REPLICAS if r in info.get("dedup_before", {})}}
    if fault not in RB:
        note["partitions"] = len(ds.partitions)
        note["stored_at_fault"] = info.get("stored_at_fault")
    if "evidence" in info:
        evidence = info["evidence"]()
        note.update(evidence)
        if not any(evidence.values()) and not missed:
            missed, miss_load = "no INSERT failed or outlasted Connect's timeout, so the fault hit nothing", host_load()
    bad = list(info.get("violations", ()))  # what the fault itself saw go wrong
    sabotage(ds)
    part, found, stored = measure(fault, ds)
    bad += found
    first = stored[REPLICAS[0]]
    duplicates = sum(r["duplicates"] for r in part if r["table"] == "flows" and r["replica"] in LEADERS)
    if getattr(ds, "shard_notes", None):
        note["shards"] = ds.shard_notes
    if "window" in info:
        note.update(info["window"])
    note.update((k, info[k]) for k in ("constraint_present_after_s", "constraint_absent_after_s") if k in info)
    if fault in RB:
        note["inserts_sent"] = info["inserts_sent"]
        bad += ["retry-block: %d duplicates on %s: a re-sent block was not deduplicated"
                % (r["duplicates"], r["replica"]) for r in part if r.get("duplicates")]
    else:  # retry-block inserts rows without provenance
        note.update(attribute(ds, first, info))
        note["audit"], audit_bad = audit(fault, ds, duplicates)
        bad += audit_bad
        if MODE == "exactly-once":
            note["committed_offsets"], offsets_bad = judge_committed(
                fault, committed_before,
                sum(end_offsets("flows-dlq").values()) - dlq_before - info.get("dead_lettered_back_in_raw", 0))
            bad += offsets_bad
        checked = provenance_check() if ds.reconciles and reconciled and hour_checked() else None
        if checked is not None:
            note["provenance_check_duplicates"] = checked
            if MODE == "exactly-once" and not STRICT_EO and "dups" not in ALLOW.get(fault, ()):
                if any(checked[r] != note["audit"]["duplicate_rows_other_traffic"] for r in REPLICAS):
                    bad.append("%s: provenance_check (0204) duplicate_rows %s, want only other traffic (%d)"
                               % (fault, checked, note["audit"]["duplicate_rows_other_traffic"]))
    growth = sum(end_offsets("flows-dlq").values()) - dlq_before
    want_dlq = 1 if fault in BAD_FAULTS else 0
    note["dlq_growth"] = growth
    if growth != want_dlq:
        bad.append("%s: flows-dlq grew by %d, want %d" % (fault, growth, want_dlq))
    if fault == "connect-kill-ch-down" and info["window"]["committed_but_not_stored"]:
        bad.append("%s: offsets were committed for %d records ClickHouse did not have: a commit "
                   "before the ack" % (fault, info["window"]["committed_but_not_stored"]))
    if fault == "keeper-stall" and MODE != "exactly-once" and not (note.get("server_inserts_finished_after_30s")
                                        and note["deduplicated_parts"]["clickhouse-01"]):
        bad.append("%s: no lost reply: needs an INSERT ClickHouse finished after Connect's 30 s "
                   "timeout and its resend deduplicated (late %s, deduplicated parts %d)"
                   % (fault, note.get("server_inserts_finished_after_30s"),
                      note["deduplicated_parts"]["clickhouse-01"]))
    if fault == "keeper-stall-nodedup" and MODE == "at-least-once" and not duplicates:
        bad.append("%s: no duplicate: the replay without deduplication did not happen" % fault)
    if ds.reconciles and reconciled and hour_checked():
        reconciled, note["reconcile"], reconcile_bad = reconcile_check(fault, reconciled, part)
        bad += reconcile_bad
    else:  # midnight's records, or a test hour older than the 3 hours rollup_reconcile checks
        note["reconcile"] = {"differing": "n/a (records outside the hours rollup_reconcile checks)"}
        bad += ["%s: %s on %s differs from raw" % (fault, r["table"], r["replica"])
                for r in part if r.get("equals_raw") is False]
    note["seconds"] = round(time.time() - t0)
    note["host_load"] = {"before": info["load_before"], "after": host_load()}
    note["keeper"] = info.get("keeper")
    if "drain_seconds" in info:
        note["drain_seconds"] = info["drain_seconds"]
    if since_ch_crash is not None:
        note["since_ch_crash_s"] = since_ch_crash
    note["rollup_findings"] = list(FAULT_FINDINGS)
    if "overlaps" in info:
        note["overlaps"] = info["overlaps"]
    note["heal_reasons"] = info.get("heal_reasons")
    note["heal_details"] = HEAL_DETAILS.get(log_since)
    note["heal_tokens"] = HEAL_TOKENS.get(log_since, [])
    note["generation_at_start"] = info["generation_at_start"]
    note["attempt"] = attempt
    note["connect_peak_rss_mib"] = info.get("connect_peak_mib")
    note["claim_waiting_warnings"] = info.get("claim_waiting", {}).get("count")
    if info.get("claim_waiting", {}).get("sample"):
        note["claim_waiting_sample"] = info["claim_waiting"]["sample"]
    if MODE == "exactly-once":
        note["sink"] = sink_delta(meter, sink_before)
        if fault == "keeper-stall" and not missed and not sum((note["sink"].get("errors") or {}).values()):
            # the sink's INSERT carries max_execution_time = 30 s: the server kills the stalled INSERT (Code 159)
            # instead of finishing it late, so there is no lost reply here (lost-reply covers it); the evidence is
            # the sink's counted failed INSERTs
            missed, miss_load = "the sink counted no failed INSERT (sanzu_sink_errors_total): the stall hit nothing", host_load()
    if MODE == "exactly-once":
        bad += ["%s: %s" % (fault, b) for b in alerts_of(note, meter, t0)]
    if not missed:
        hit, note["hit"] = hit_line(fault, ds, info, note)
        if not hit:
            missed, miss_load = "the fault hit no live work: " + note["hit"], host_load()
    if missed:
        note["hit"] = "NOT HIT: " + missed
    if MODE == "exactly-once":
        if missed:
            note["missed"] = missed  # the judge skips the fault's own evidence, not the violations
        bad += judge_exactly_once(fault, ds, part, note, info)
    note["attempt"] = attempt
    if missed:
        note["missed"], note["missed_at_load"] = missed, miss_load
        report["misses"].append({"fault": fault, "attempt": attempt, "load": miss_load, "why": missed})
        log("%s: attempt %d missed at %s" % (fault, attempt, miss_load))
        if last:
            problems.append("%s: %s (attempt %d of %d; %s)" % (fault, missed, attempt, FAULT_ATTEMPTS, miss_load))
    label = fault if attempt == 1 else "%s#%d" % (fault, attempt)
    log("%s: %s" % (label, json.dumps(note, default=str)))
    log("%s: %s%s" % (label, "" if missed else "hit: ", note["hit"]))
    report["faults"][label] = {"note": note, "rows": part}
    result += [dict(r, fault=label) for r in part]
    problems += bad
    return reconciled, (missed if not bad else None)


def connect_peak_mib():
    """Peak memory of the stack's Connect container since it was (re)created (cgroup memory.peak)."""
    try:
        full = run(["docker", "inspect", "-f", "{{.Id}}", container("connect")]).decode().strip()
        return round(int(open("/sys/fs/cgroup/system.slice/docker-%s.scope/memory.peak" % full).read()) / 2**20)
    except Exception:
        return None


def claim_waiting_warnings(since):
    """WARN lines 'claim is waiting' (a hold of more than 30 s) in every Connect's log since `since`, and
    the first lines, so a hold can be shown to the lead."""
    names = [container("connect")] + [c for c in CLONES]
    count, sample = 0, []
    for n in names:
        try:
            out = subprocess.run(["docker", "logs", "--since", since, n], capture_output=True, text=True,
                                 timeout=limit(60))
            lines = [l for l in (out.stdout + out.stderr).splitlines() if "claim is waiting" in l]
        except Exception:
            continue
        count += len(lines)
        sample += lines[:3]
    return {"count": count, "sample": sample[:3]}


def restore_window_symmetric():
    """After a fault that held the window at 0: wait until the cleanup thread has removed every deduplication
    record of flows_local AND each rollup (at window 0 it removes them all within one cleanup period, 46 s seen,
    and an INSERT writes none), then restore the window. Restored earlier, one table could keep records another
    has lost, and an identical re-send of an unresolved INSERT would be stored in one and dropped in the other."""
    try:
        wait("deduplication records left at window 0: %s" % dedup_records(), lambda: not any(dedup_records().values()),
             600, every=10)
    finally:
        set_window(ORIGINAL_WINDOW)


HEAL_TOKENS = {}  # log_since -> [(reason, token)] of the same lines
HEAL_DETAILS = {}  # log_since -> {"reason: detail": count}: the branch each counted heal names
NOTED = []  # every counted rollups_unverified the judge noted instead of failing, for the run summary


HEAL_EXAMPLES = {}  # "reason: branches" -> the first full detail seen (truncated), for the logs


def heal_branches(reason, detail):
    """The branch names of a heal detail: the sink writes "<reason>: <branch>: specifics", several causes
    joined by "; " (each "<branch>: specifics", at most 3, then "..."). Returns the distinct branches, sorted."""
    if detail.startswith(reason + ": "):
        detail = detail[len(reason) + 2:]
    out = set()
    for cause in detail.split("; "):
        cause = cause.strip()
        if not cause or cause == "...":
            continue
        out.add(cause.split(": ", 1)[0])
    return " | ".join(sorted(out)) or "?"


def heal_reasons(since):
    """Counts by reason of the sink's WARN lines that rollups may be short (unverified_lines) in every
    Connect's log since `since` (None if a log could not be read)."""
    out = {}
    for n in [container("connect")] + [c for c in CLONES]:
        try:
            p = subprocess.run(["docker", "logs", "--since", since, n], capture_output=True, text=True, timeout=limit(60))
        except Exception:
            return None
        for u in unverified_lines(p.stdout + p.stderr):
            k = u["reason"]
            out[k] = out.get(k, 0) + 1
            HEAL_TOKENS.setdefault(since, []).append((k, u["token"]))
            key = "%s: %s" % (k, heal_branches(k, u["detail"]) if u["detail"] else "?")
            HEAL_DETAILS.setdefault(since, {})
            HEAL_DETAILS[since][key] = HEAL_DETAILS[since].get(key, 0) + 1
            if u["detail"] and key not in HEAL_EXAMPLES:
                HEAL_EXAMPLES[key] = u["detail"][:400]
    return out


def after_fault(fault, meter):
    """Put the stack back, whatever the fault did: undo hooks, the window, extra Connects, Connect
    itself. Never raises."""
    save_fault_logs()  # before the steps below recreate the container and remove the clones
    steps = [
        ("window", lambda: restore_window_symmetric() if fault in WINDOW_FAULTS else None),
        ("constraint", lambda: set_constraint("flows_local", "eo_bad_port") if fault in BAD_FAULTS else None),
        ("clones", lambda: stop_clones(meter)),
        # the toxics go first, verified, and the proxy only after Connect is back on its own URLs:
        # deleting the proxy here left Connect pointed at a host that no longer exists for the whole
        # heal (900 s of "lag stays above 2000", every later fault starting from that backlog)
        ("toxics", clear_proxy),
        ("rollups", lambda: heal_rollups(fault, meter)),
        ("connect", ensure_connect_default),
        ("proxy", proxies_down),
    ]
    for what, fn in steps:
        try:
            fn()
        except Exception as e:
            log("after %s: restoring %s: %s" % (fault, what, e))


def localize_shortfall(table, hour):
    """Evidence for one hour of one rollup that disagrees with raw: the minutes that differ, the raw parts
    of those minutes (part_log NewPart + the INSERT's query_log row: exception code, dedup token) and
    every INSERT that used the same token."""
    hour = int(hour)
    out = {"table": table, "hour": hour}
    mins = rows(
        "SELECT toUnixTimestamp(m), raw, roll FROM (SELECT toStartOfMinute(time_received) m, count() raw FROM "
        "sanzu.flows_local WHERE time_received >= toDateTime(%d) AND time_received < toDateTime(%d) GROUP BY m) a "
        "LEFT JOIN (SELECT toStartOfMinute(time_received) m, sum(flow_count) roll FROM sanzu.%s_local WHERE "
        "time_received >= toDateTime(%d) AND time_received < toDateTime(%d) GROUP BY m) b USING m "
        "WHERE raw != roll ORDER BY m LIMIT 20" % (hour, hour + 3600, table, hour, hour + 3600))
    out["minutes_raw_vs_rollup"] = [[int(a), int(b), int(c or 0)] for a, b, c in mins]
    parts = []
    for m, _, _ in mins[:5]:
        m = int(m)
        system_on("clickhouse-01", "SYSTEM FLUSH LOGS")
        parts += rows(
            "SELECT p.event_time, p.part_name, p.rows, p.query_id, q.exception_code, q.type, "
            "q.Settings['insert_deduplication_token'] FROM system.part_log p LEFT JOIN system.query_log q "
            "ON q.query_id = p.query_id AND q.type != 'QueryStart' WHERE p.table = 'flows_local' AND "
            "p.event_type = 'NewPart' AND p.event_time >= toDateTime(%d) - 3600*3 "
            "AND p.partition_id >= '' AND p.query_id != '' AND p.rows > 0 AND p.event_time >= now() - INTERVAL 8 HOUR "
            "AND toStartOfMinute(p.event_time) >= toDateTime(%d) - 600 AND toStartOfMinute(p.event_time) <= "
            "toDateTime(%d) + 3600 ORDER BY p.event_time LIMIT 40" % (m, m, m))
    out["raw_parts_near"] = parts[:40]
    # the short minutes' raw rows by Kafka partition and part, to tie a shortfall to the parts a heal counted
    out["short_minutes_by_partition_part"] = [
        rows("SELECT %d, kafka_partition, _part, count() FROM sanzu.flows_local WHERE toStartOfMinute(time_received) "
             "= toDateTime(%d) GROUP BY kafka_partition, _part ORDER BY kafka_partition, _part LIMIT 60"
             % (int(m), int(m))) for m, _, _ in mins[:5]]
    tokens = sorted({r[6] for r in parts if len(r) > 6 and r[6]})[:10]
    out["inserts_by_token"] = {}
    for tok in tokens:
        out["inserts_by_token"][tok] = rows(
            "SELECT event_time, type, exception_code, written_rows, substring(exception, 1, 120) FROM system.query_log "
            "WHERE query_kind = 'Insert' AND Settings['insert_deduplication_token'] = '%s' AND type != 'QueryStart' "
            "ORDER BY event_time" % tok.replace("'", ""))
    return out


ROLLUP_FINDINGS = []
FAULT_FINDINGS = []  # this fault's findings (heal_rollups runs in after_fault, before the judge): judged


def rollup_diff(table, hours):
    """(hour, raw flows, rollup flows) for every whole hour of the last `hours` in which `table` disagrees
    with raw on clickhouse-01. Both sides are cut at the same whole hour (a cut at now() - N h would split the
    oldest hour differently for raw rows and for rollup buckets), and a full join also finds rollup flows
    with no raw row at all."""
    lo = "toStartOfHour(now() - INTERVAL %d HOUR) + INTERVAL 1 HOUR" % hours
    return [(int(h), int(a or 0), int(b or 0)) for h, a, b in rows(
        "SELECT toUnixTimestamp(h), a.c, b.c FROM (SELECT toStartOfHour(time_received) h, count() c FROM "
        "sanzu.flows_local WHERE time_received >= %s GROUP BY h) a FULL OUTER JOIN (SELECT "
        "toStartOfHour(time_received) h, sum(flow_count) c FROM sanzu.%s_local WHERE time_received >= %s "
        "GROUP BY h) b USING h WHERE a.c != b.c" % (lo, table, lo))]


def sketch_diff(where):
    """(sketch, hour, column, raw estimate, sketch estimate) for every hour of the rows matching `where` (a
    dataset's own exporters) in which a distinct-address sketch disagrees with raw on the first replica of a shard
    (each shard's views fill its own sketches; the name carries the replica when there are two). Merging the
    sketch's states gives exactly uniqCombined64(14) of raw over the same rows (checked on a live stack:
    equal for every exporter), so any difference is a lost (or foreign) push. A push repeated into a sketch
    changes nothing, so this finds only shortfalls."""
    out = []
    for leader in LEADERS:
        for t in SKETCHES:
            for h, rs, ss, rd, sd in rows(
                    "SELECT toUnixTimestamp(h), a.s, b.s, a.d, b.d FROM (SELECT toStartOfHour(time_received) h, "
                    "uniqCombined64(14)(src_addr) s, uniqCombined64(14)(dst_addr) d FROM %s WHERE %s GROUP BY h) a "
                    "FULL OUTER JOIN (SELECT toStartOfHour(time_received) h, uniqCombined64Merge(14)(src_addrs) s, "
                    "uniqCombined64Merge(14)(dst_addrs) d FROM %s WHERE %s GROUP BY h) b USING h "
                    "WHERE a.s != b.s OR a.d != b.d" % (on(leader, "flows"), where, on(leader, t), where)):
                for col, r, k in (("src_addr", rs, ss), ("dst_addr", rd, sd)):
                    if int(r or 0) != int(k or 0):
                        out.append((t if SHARDS == 1 else "%s on %s" % (t, leader), int(h), col, int(r or 0), int(k or 0)))
    return out


def sketch_findings(ds):
    """sketch_diff for a dataset, kept only if it is still there after every replica synced and 30 s more."""
    try:
        sync_replicas()
    except Exception as e:
        log("sketches: SYNC REPLICA: %s" % e)
    first = sketch_diff(ds.where)
    if not first:
        return []
    time.sleep(30)
    try:
        sync_replicas()
    except Exception as e:
        log("sketches: SYNC REPLICA: %s" % e)
    again = sketch_diff(ds.where)
    keep = {(t, h, c) for t, h, c, _, _ in first}
    return [f for f in again if (f[0], f[1], f[2]) in keep]


def heal_rollups(fault="", meter=None, hours=6):
    """A rollup short of raw for any hour is a FINDING, never silent: it is recorded (per hour and rollup, the
    minutes, the parts and INSERTs involved, the sink counters) in rollup-findings.jsonl in LOG_DIR (and
    in the final output), and only then healed with the documented rebuild-from-raw of docs/rollups.md, so
    the next fault starts from agreeing tables."""
    global RAISE_PENDING
    found = []
    # what stopped clones left uncommitted must be processed by the main Connect first: a commit follows the
    # claim's resolve, which heals or counts the rollups of rows found stored, so committed >= the end offsets
    # at the stop means every such row has been healed or counted
    if CLONE_STOP_OFFSETS:
        try:
            cid = container("connect")
            st = state(cid)[0]
            if st == "paused":
                run(["docker", "unpause", cid])
            elif st != "running":
                run(["docker", "start", cid])
            want = dict(CLONE_STOP_OFFSETS)
            wait("the main Connect has not committed what the stopped clones left (%s)" % want,
                 lambda: (lambda c: all(c.get(p, 0) >= o for p, o in want.items()))(committed_offsets()),
                 600, every=5)
        except Fail as e:
            log("heal: %s" % e)
        finally:
            CLONE_STOP_OFFSETS.clear()
    # Connect must not be stopped under an INSERT of the live traffic that is still running or unknown (the
    # failpoint of keeper-unknown can land on it): a SIGTERM cancels the retry and the next owner's lookup
    # settles the block from raw alone, leaving the rollups short (measured, reported to the lead)
    try:
        wait("INSERTs still running", lambda: all(int(rows(
            "SELECT count() FROM remote('%s', system.processes) WHERE query LIKE 'INSERT INTO sanzu.flows%%'" % r
        )[0][0]) == 0 for r in REPLICAS), 120, every=1)
        if not RAISE_PENDING:  # else Connect is stopped on purpose: nothing would drain
            wait_lag_low(2000)
    except Fail as e:
        log("heal: %s" % e)
    # live traffic moves the current hour between two reads: Connect stops first (the generator's records
    # wait in Kafka), so that raw and the rollups are compared at rest, and the rebuild cannot race an INSERT
    try:
        run(["docker", "stop", "-t", "60", container("connect")], timeout=120)
    except Exception as e:
        log("heal: Connect did not stop: %s" % e)
    time.sleep(3)
    # every replica holds every part before raw and the rollups are compared: a replica that has just come back
    # fetches each table's parts separately, and a raw part fetched before its rollup parts reads as a shortfall
    try:
        sync_replicas()
    except Exception as e:
        log("heal: SYNC REPLICA: %s" % e)
    first = {(t, h): (raw, roll) for t in ("flows_1m", "flows_5m", "flows_1h") for h, raw, roll in rollup_diff(t, hours)}
    if first:
        # a mismatch counts only if it is still there after every replica has synced again: a part fetched
        # late, or a merge, must not read as a shortfall
        time.sleep(30)
        try:
            sync_replicas()
        except Exception as e:
            log("heal: SYNC REPLICA: %s" % e)
    again = {(t, h): (raw, roll) for t in sorted({t for t, _ in first}) for h, raw, roll in rollup_diff(t, hours)}
    for (table, h), (raw, roll) in sorted(first.items()):
        if (table, h) not in again:
            log("heal: %s hour %d differed from raw once (raw %d, rollup %d) and agreed 30 s later: not a finding"
                % (table, h, raw, roll))
    for (table, h), (raw, roll) in sorted(again.items()):
        if (table, h) in first:
            f = {"fault": fault, "table": table, "hour": int(h), "raw_flows": int(raw), "rollup_flows": int(roll or 0)}
            try:
                f["evidence"] = localize_shortfall(table, h)
            except Exception as e:
                f["evidence_error"] = str(e)[:200]
            found.append(f)
    FAULT_FINDINGS.extend({k: f[k] for k in ("table", "hour", "raw_flows", "rollup_flows")} for f in found)
    if found:
        if meter is not None:
            try:
                f0 = eo_lib.summarize(*meter.snapshot())
                for f in found:
                    f["sink_counters_since_meter_start"] = f0
            except Exception:
                pass
        ROLLUP_FINDINGS.extend(found)
        for f in found:
            d = f["raw_flows"] - f["rollup_flows"]
            log("FINDING: after %s, %s hour %d is %d flows %s raw (raw %d, rollup %d)"
                % (fault, f["table"], f["hour"], abs(d), "short of" if d > 0 else "OVER", f["raw_flows"], f["rollup_flows"]))
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(os.path.join(LOG_DIR, "rollup-findings.jsonl"), "a") as fh:
            for f in found:
                fh.write(json.dumps(f, default=str) + "\n")
    if found and MODE == "exactly-once":  # a rollup changed by hand: raise before Connect starts, as an operator must
        wait("INSERTs by sanzu_ingest still running", lambda: not ingest_inserts(), 120, every=2)
        RAISE_PENDING = True
    for f in found:
        log("healing %s for hour %d from raw (documented rebuild)" % (f["table"], f["hour"]))
        rebuild_rollup(f["table"], f["hour"])
    if RAISE_PENDING:
        raise_generation("insert_faults %s: rollups rebuilt from raw" % LOG_LABEL)


def ensure_connect_default():
    """Connect running with the stack's default environment in MODE."""
    global CONNECT_OVERRIDDEN
    if RAISE_PENDING:
        raise Fail("Connect not started: rows were deleted and the generation is not raised yet")
    if CONNECT_OVERRIDDEN:
        recreate_connect()
        CONNECT_OVERRIDDEN = False
        return
    cid = container("connect")
    st = state(cid)[0]
    if st == "paused":
        run(["docker", "unpause", cid])
    elif st != "running":
        run(["docker", "start", cid])
    wait_healthy("connect")



# ---------------------------------------------------------------- mv-race (design U1a finding 1)

PROM_URL = "http://localhost:%s" % ENV.get("PROMETHEUS_PORT", "9090")
MVRACE_WAIT = int(os.environ.get("MVRACE_WAIT", "1500"))  # how long to wait for the natural alert path


ALERT = "SanzuSinkPartitionBlocked"
ALERT_HOLD_S = 120  # a partition whose gauge stays above 120 s for this long, for whatever reasons, must have the alert firing:
# `for: 1m`, one scrape and one evaluation (15 s each) and some room


class HoldWatch:
    """Every 5 s: which partitions the stack's Connect holds, for which reason, and for which partitions the alert fires."""

    def __init__(self):
        self.samples = []  # (time, {partition: (reason, seconds)} or None, partitions firing or None)
        self.done = threading.Event()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def _loop(self):
        while not self.done.wait(5):
            try:
                firing = {int(s["metric"].get("partition", -1)) for s in prom('ALERTS{alertname="%s",alertstate="firing"}' % ALERT)}
            except Exception:  # no answer is not "does not fire"
                firing = None
            self.samples.append((time.time(), blocked_now(), firing))

    def stop(self):
        self.done.set()
        self.thread.join(30)
        return list(self.samples)


def blocked_alert(reason, partition=None):
    """States of SanzuSinkPartitionBlocked for the partitions that the gauge shows held for `reason` now."""
    held = [p for p, (why, _) in (blocked_now() or {}).items() if why == reason and partition in (None, p)]
    return sorted({st for p in held for st in alert_state(ALERT, partition=p)})


def judge_alerts(samples):
    """From HoldWatch samples: ({reason: longest stretch in s of one partition shown under it with the gauge above
    120 s; "any": the same, whatever the reasons}, reasons of partitions the alert fired for, problems). The alert follows
    the partition and has no reason label: the reason is the one the gauge shows at that moment, as in the alert's text.
    A partition held for ALERT_HOLD_S without the alert firing is a problem, also when its reason changed meanwhile; a
    shorter stretch cannot show it. A sample without an answer neither ends a stretch nor proves that nothing fired."""
    longest, fired, bad, since = {}, set(), {}, {}
    for t, blocked, firing in samples:
        if blocked is None:
            continue
        fired |= {blocked[p][0] for p in firing or () if p in blocked}
        held = {p: reason for p, (reason, sec) in blocked.items() if sec > 120}
        since = {k: since.get(k, t) for k in list(held.items()) + [(p, "any") for p in held]}
        for (p, reason), t0 in since.items():
            longest[reason] = max(longest.get(reason, 0), round(t - t0))
            if reason == "any" and t - t0 >= ALERT_HOLD_S and firing is not None and p not in firing:
                bad.setdefault(held[p], "%s did not fire for partition %d although it had been held for %d s (reason now %s)" % (
                    ALERT, p, t - t0, held[p]))
    return longest, sorted(fired), [bad[r] for r in sorted(bad)]


def prom(query):
    url = PROM_URL + "/api/v1/query?" + urllib.parse.urlencode({"query": query})
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read())["data"]["result"]


def mismatch_hours(rollup):
    """sanzu_rollup_mismatch_hours for `rollup`, per replica (Prometheus' latest sample)."""
    return {s["metric"]["replica"]: float(s["value"][1])
            for s in prom('sanzu_rollup_mismatch_hours{rollup="%s"}' % rollup)}


def alert_state(name, **labels):
    """States (pending, firing) of the alert's series that carry all of `labels`. Always name the series the fault
    causes: SanzuRollupMismatch also covers the sketches (rollup distinct_5m / distinct_1h, migration 0218).
    SanzuSinkPartitionBlocked has one per partition and no reason: use blocked_alert()."""
    sel = "".join(',%s="%s"' % kv for kv in sorted(labels.items()))
    return sorted({s["metric"].get("alertstate") for s in prom('ALERTS{alertname="%s"%s}' % (name, sel))} - {None})


def rollup_counts(ds):
    """flow_count held for the dataset by raw and each rollup, per replica."""
    out = {}
    for r in REPLICAS:
        out[r] = {"raw": int(rows("SELECT count() FROM %s WHERE %s" % (on(r, "flows"), ds.where))[0][0])}
        for t in ROLLUPS:
            out[r][t] = int(rows("SELECT sum(flow_count) FROM %s WHERE %s" % (on(r, t), ds.where))[0][0] or 0)
    return out


def rebuild_rollup(table, hour):
    """The rebuild-from-raw procedure of docs/rollups.md for one rollup, one whole hour."""
    bucket = {"flows_1m": "toStartOfMinute", "flows_5m": "toStartOfFiveMinute", "flows_1h": "toStartOfHour"}[table]
    system_on("clickhouse-01",
              "SET deduplicate_insert = 'disable'",
              "ALTER TABLE sanzu.%s_local DELETE WHERE time_received >= toDateTime(%d) AND "
              "time_received < toDateTime(%d) SETTINGS mutations_sync = 2" % (table, hour, hour + 3600),
              "INSERT INTO sanzu.%s_local (time_received, sampling_rate, flow_type, exporter_address, exporter_name, exporter_site, exporter_role, in_if_index, out_if_index, in_if_name, in_if_description, in_if_boundary, out_if_name, out_if_description, out_if_boundary, in_if_speed, out_if_speed, src_as, dst_as, src_country, dst_country, src_net_name, src_net_site, src_net_role, src_net_tenant, dst_net_name, dst_net_site, dst_net_role, dst_net_tenant, ip_version, proto, tcp_flags, ip_tos, forwarding_status, bytes, packets, flow_count) SELECT %s(time_received) AS time_received, "
              "sampling_rate, flow_type, exporter_address, exporter_name, exporter_site, exporter_role, "
              "in_if_index, out_if_index, in_if_name, in_if_description, in_if_boundary, out_if_name, "
              "out_if_description, out_if_boundary, in_if_speed, out_if_speed, src_as, dst_as, src_country, "
              "dst_country, src_net_name, src_net_site, src_net_role, src_net_tenant, dst_net_name, "
              "dst_net_site, dst_net_role, dst_net_tenant, ip_version, proto, tcp_flags, ip_tos, "
              "forwarding_status, sum(bytes) AS bytes, sum(packets) AS packets, count() AS flow_count "
              "FROM (SELECT * FROM sanzu.flows_local WHERE time_received >= toDateTime(%d) AND "
              "time_received < toDateTime(%d)) GROUP BY ALL" % (table, bucket, hour, hour + 3600))
    sync_replicas()


CONSTRAINT_WAIT_S = 60


def wait_constraint(table, name, present, since):
    """Wait until every replica's definition of `table` has (or no longer has) constraint `name`; returns
    {replica: seconds after `since` at which it was first seen so}. Fail names the replica that never was."""
    seen = {}
    for r in REPLICAS:
        wait("constraint %s still %s on %s" % (name, "missing" if present else "present", r), lambda r=r: (
            name in rows("SELECT create_table_query FROM remote('%s', system.tables) WHERE database = 'sanzu' "
                         "AND name = '%s'" % (r, table))[0][0]) == present, CONSTRAINT_WAIT_S, every=0.2)
        seen[r] = round(time.time() - since, 2)
    return seen


def set_constraint(table, name, check=None):
    """ADD (with `check`) or DROP IF EXISTS constraint `name` on every replica's `table`; returns wait_constraint's
    {replica: seconds}. A Replicated table's ALTER runs on one replica per shard and the others apply it from the
    replication log: alter_sync = 2 waits for all of them, and each is then asked."""
    t0 = time.time()
    ch("ALTER TABLE sanzu.%s ON CLUSTER sanzu %s SETTINGS alter_sync = 2" % (
        table, "ADD CONSTRAINT %s CHECK %s" % (name, check) if check else "DROP CONSTRAINT IF EXISTS %s" % name))
    return wait_constraint(table, name, check is not None, t0)


def run_mv_race(fid, nonce, meter, reconciled, result, problems, report):
    """Writer A's INSERT (token T) commits raw, a rollup's MV push fails (data error) and is never
    healed; writer B then sends T again with longer, different content: raw and the other rollups
    drop it, but flows_5m has no block under T and takes B's rows; B's remainder follows under a new
    token. flows_5m is then over by the remainder. Direct HTTP INSERTs with the sink's token format;
    the sink is not involved (its counters stay 0)."""
    t0 = time.time()
    ds = Dataset(nonce, fid, 2000)
    split = ds.n // 2
    note, bad = {"sink_involved": False}, []
    sink_before = meter.begin_fault()
    first_offset = nonce % 10**9  # a made-up position: no real flows-raw record has it (no provenance columns)
    token = "flows-raw:%d:%d:%d:s1" % (900 + fid, first_offset, ds.time_of(0))
    token2 = "flows-raw:%d:%d:%d:s1" % (900 + fid, first_offset + split, ds.time_of(split))

    def body(lo, hi):
        return ("\n".join(json.dumps({
            "time_received": ds.time_of(i), "exporter_address": ds.exp_text[i % EXPORTERS],
            "src_addr": ipv6_text(ds.src(i)), "sampling_rate": 1000, "bytes": ds.bytes_of(i),
            "packets": ds.packets_of(i)}) for i in range(lo, hi)) + "\n").encode()

    def send(lo, hi, tok):
        ch("INSERT INTO sanzu.flows FORMAT JSONEachRow", data=body(lo, hi), user="sanzu_ingest",
           params="insert_deduplication_token=" + urllib.parse.quote(tok))

    steps = {}
    try:
        note["constraint_present_after_s"] = set_constraint("flows_5m_local", "eo_mv_race", "flow_count < 0")
        try:
            send(0, split, token)  # A
            steps["A_error"] = None
        except Fail as e:
            steps["A_error"] = str(e)[:200]
    finally:
        note["constraint_absent_after_s"] = set_constraint("flows_5m_local", "eo_mv_race")
    sync_replicas()
    steps["after_A"] = rollup_counts(ds)
    if "469" not in (steps["A_error"] or ""):
        bad.append("mv-race: writer A's INSERT did not fail with the constraint error (469): %s" % steps["A_error"])
    send(0, ds.n, token)  # B, same token, longer content
    sync_replicas()
    steps["after_B"] = rollup_counts(ds)
    send(split, ds.n, token2)  # B's remainder under a new token
    settle()
    steps["after_remainder"] = rollup_counts(ds)
    t_done = time.time()
    final = steps["after_remainder"]["clickhouse-01"]
    note["steps"] = steps
    if steps["after_A"]["clickhouse-01"]["raw"] != split:
        bad.append("mv-race: the failed INSERT left %d raw rows, want %d (an aborted INSERT proves nothing)"
                   % (steps["after_A"]["clickhouse-01"]["raw"], split))
    # Measured on 26.8.55.16: the failing push (469 on flows_5m) aborts the other rollups' pushes of the
    # same INSERT too, so after A raw holds the block and NO rollup does; B then fills every rollup.
    over = {t: final[t] - final["raw"] for t in ROLLUPS}
    note["rollup_over_raw_by"] = over
    if final["raw"] != ds.n:
        bad.append("mv-race: raw holds %d rows, want %d" % (final["raw"], ds.n))
    if any(v < 0 for v in over.values()) or over["flows_5m"] != ds.n - split:
        bad.append("mv-race: rollups over raw by %s, expected flows_5m by the remainder (%d): the residual "
                   "did not reproduce" % (over, ds.n - split))
    part, found, _stored = measure("mv-race", ds)
    bad += [b for b in found if "flows_5m" not in b]
    # reconciliation: the natural path first (nothing forced), then forced
    base = mismatch_hours("5m")  # (all three rollups are over: the natural path is watched on 5m)
    nat = None
    end = t_done + MVRACE_WAIT
    while time.time() < end:
        got = mismatch_hours("5m")
        if got and max(got.values()) > 0:
            nat = round(time.time() - t_done)
            break
        time.sleep(15)
    note["reconcile_mismatch_hours_before"] = base
    note["natural_reconcile_seen_in_prometheus_after_s"] = nat
    if nat is not None:
        for _ in range(40):  # the alert has `for: 5m`
            states = alert_state("SanzuRollupMismatch", rollup="5m")
            if "firing" in states:
                note["alert_firing_after_s"] = round(time.time() - t_done)
                break
            time.sleep(15)
        note["alert_states"] = alert_state("SanzuRollupMismatch", rollup="5m")
    t1 = time.time()
    after = reconcile()
    note["forced_reconcile_seconds"] = round(time.time() - t1, 1)
    gaps = {r: {k: gap(c) for k, c in after[r].items()} for r in REPLICAS}
    note["rollup_reconcile_raw_minus_rollup"] = gaps
    if not all(after[r]["5m"]["differs"] and gaps[r]["5m"][0] < 0 for r in REPLICAS):
        bad.append("mv-race: rollup_reconcile does not report flows_5m as over raw on every replica: %s" % gaps)
    if nat is None:
        note["natural_reconcile_note"] = ("no mismatch in Prometheus within %d s of the last INSERT; the scheduled "
                                          "refresh runs every 15 min" % MVRACE_WAIT)
    note["sink"] = sink_delta(meter, sink_before)
    # rebuild from raw
    for t in ROLLUPS:
        if any(after[r][t[len("flows_"):]]["differs"] for r in REPLICAS):
            rebuild_rollup(t, HOUR)
    fixed = rollup_counts(ds)
    note["after_rebuild"] = fixed
    after2 = reconcile()
    if any(fixed[r][t] != fixed[r]["raw"] for r in REPLICAS for t in ROLLUPS) or any(
            c["differs"] for r in REPLICAS for c in after2[r].values()):
        bad.append("mv-race: after the rebuild flows_5m still differs from raw: %s / %s" % (fixed, after2))
    note["seconds"] = round(time.time() - t0)
    note["hit"] = "writer A's INSERT failed on flows_5m: %s; rollups over raw by %s (direct INSERTs, not the sink)" % (
        "469" in (steps["A_error"] or ""), json.dumps(over))
    log("mv-race: %s" % json.dumps(note, default=str))
    log("mv-race: hit: %s" % note["hit"])
    report["faults"]["mv-race"] = {"note": note, "rows": part}
    result += part
    problems += ["mv-race: " + b if not b.startswith("mv-race") else b for b in bad]
    for t in DEDUP_TABLES:  # no raise: direct INSERTs have no kafka_partition, so no cell of the sink holds them
        delete_where("%s_local" % t, ds.where)
    sync_replicas()
    return reconcile()



# ---------------------------------------------------------------- measure

def sabotage(ds):
    exp = ds.exp_text[0]
    if SABOTAGE == "lose-raw":
        delete_where("flows_local", "%s AND cityHash64(src_addr) %% 1000 = 0" % ds.where)
    elif SABOTAGE == "swap-raw":  # one ID lost, another stored twice: every total still matches
        # 21000 = lcm(12 exporters, 1000 byte values, 7 packet values); needs RECORDS > 22000
        lost, twice = ds.src(1000), ds.src(22000)
        delete_where("flows_local", "%s AND src_addr = toIPv6('%s')" % (ds.where, ipv6_text(lost)))
        ch("INSERT INTO sanzu.flows_local SELECT * FROM sanzu.flows_local WHERE %s AND "
           "src_addr = toIPv6('%s') LIMIT 1 SETTINGS deduplicate_insert_select = 'disable'"
           % (ds.where, ipv6_text(twice)))
    elif SABOTAGE == "wrong-offset":
        ch("ALTER TABLE sanzu.flows_local UPDATE kafka_offset = kafka_offset + 1000000000 WHERE %s "
           "AND cityHash64(src_addr) %% 1000 = 0 SETTINGS mutations_sync = 2" % ds.where)
    elif SABOTAGE == "lose-rollup":
        delete_where("flows_5m_local", "exporter_address = toIPv6('%s')" % exp)
    elif SABOTAGE == "shift-rollup":  # a rollup row in the wrong minute: every total still matches
        where = ("exporter_address = toIPv6('%s') AND time_received = toDateTime(%d)"
                 % (exp, ds.boundary - 120))
        ch("INSERT INTO sanzu.flows_1m_local SELECT * REPLACE (time_received - 60 AS time_received) "
           "FROM sanzu.flows_1m_local WHERE %s SETTINGS deduplicate_insert_select = 'disable'" % where)
        delete_where("flows_1m_local", where)
    elif SABOTAGE == "dup-raw":  # 5000 records twice in raw only: what a crashed server can leave
        views = ["sanzu.%s_mv" % t for t in ROLLUPS]
        connect = container("connect")
        run(["docker", "stop", "-t", "60", connect])  # nothing may be inserted while the views are detached
        try:
            for v in views:
                ch("DETACH TABLE %s" % v)
            ch("INSERT INTO sanzu.flows_local SELECT * FROM sanzu.flows_local WHERE %s AND "
               "src_addr <= toIPv6('%s') SETTINGS deduplicate_insert_select = 'disable'"
               % (ds.where, ipv6_text(ds.src(4999))))
        finally:
            for v in views:
                ch("ATTACH TABLE %s" % v)
            run(["docker", "start", connect])
            wait_healthy("connect")
    elif SABOTAGE == "extra-rollup":
        ch("INSERT INTO sanzu.flows_1m_local (time_received, exporter_address, sampling_rate, "
           "bytes, packets, flow_count) VALUES (toStartOfMinute(toDateTime(%d)), toIPv6('%s'), 1000, 1, 1, 1)"
           % (ds.boundary, exp))
    elif SABOTAGE == "alter-raw":
        ch("ALTER TABLE sanzu.flows_local UPDATE bytes = bytes + 1 WHERE %s AND "
           "cityHash64(src_addr) %% 1000 = 0 SETTINGS mutations_sync = 2" % ds.where)
    elif SABOTAGE:
        raise Fail("unknown SABOTAGE=%s" % SABOTAGE)
    if SABOTAGE:
        log("SABOTAGE=%s applied" % SABOTAGE)
        sync_replicas()


def stored_by_id(ds, replica):
    """sequence number -> what flows_local on `replica` holds for it."""
    got = {}
    for r in rows(
            "SELECT hex(src_addr), count(), sum(bytes), sum(packets), min(bytes), max(bytes), "
            "min(packets), max(packets), min(kafka_partition), max(kafka_partition), "
            "min(kafka_offset), max(kafka_offset), toUnixTimestamp(min(time_received)), "
            "toUnixTimestamp(max(time_received)) FROM %s WHERE %s GROUP BY src_addr"
            % (on(replica, "flows"), ds.where)):
        got[ds.seq_of_hex(r[0])] = [int(x) for x in r[1:]]
    return got


def measure(fault, ds):
    result, problems, stored, notes = [], [], {}, []
    want = [sum(v[j] for v in ds.per_exporter.values()) for j in range(3)]  # flows, bytes, packets

    def extra(totals, against=None):
        """totals minus what was produced (one shard) or minus `against` (several shards: a replica
        holds only its shard; raw is compared with the sum over the shards, a rollup with its own raw)."""
        got = [sum(v[j] for v in totals.values()) for j in range(3)]
        ref = against if against is not None else want
        return dict(extra_flows=got[0] - ref[0], extra_bytes=got[1] - ref[1], extra_packets=got[2] - ref[2])

    acked = set(range(ds.n)) - ds.bad  # all read back from Kafka (retry-block: all INSERTs succeeded)
    for r in REPLICAS:
        stored[r] = stored_by_id(ds, r)
    # every shard's first replica together hold each record once; the replicas of a shard are equal
    leaders = [stored[r] for r in LEADERS]
    everywhere = set().union(*(g.keys() for g in leaders))
    cross = {i for i in everywhere if sum(i in g for g in leaders) > 1}  # on two shards
    for a, b in zip(REPLICAS[::2], REPLICAS[1::2]):
        if stored[a] != stored[b]:
            problems.append("%s: %s and %s (one shard) hold different rows" % (fault, a, b))
    if SHARDS > 1:
        sizes = [sum(g[0] for g in d.values()) for d in leaders]
        balance = max(abs(x - sum(sizes) / len(sizes)) for x in sizes) / max(1, sum(sizes) / len(sizes))
        notes.append(dict(shard_rows=sizes, imbalance=round(balance, 4)))
        if sum(sizes) >= 150000 * 0.99 and balance > 0.05:
            problems.append("%s: shard imbalance %.1f %% (rows per shard %s), limit 5 %%" % (fault, balance * 100, sizes))
    shard_sum = [sum(g[j] for d in leaders for g in d.values()) for j in range(3)]  # flows, bytes, packets
    for r in REPLICAS:
        got = stored[r]
        missing, unknown = acked - everywhere, got.keys() - acked
        duplicates = sum(g[0] - 1 for g in got.values())
        if cross and r in REPLICAS[2:]:
            duplicates += len(cross)  # the same record on both shards
            problems.append("%s: %d records stored on both shards (seen on %s)" % (fault, len(cross), r))
        times = collections.Counter(g[0] for g in got.values() if g[0] > 1)
        wrong_values = wrong_offsets = 0
        raw = collections.defaultdict(lambda: [0, 0, 0])  # (exporter, time) -> rows, bytes, packets
        for i, g in got.items():
            c, sb, sp, bmin, bmax, pmin, pmax, kp0, kp1, ko0, ko1, t0, t1 = g
            t = raw[ipv6_norm(ds.exp_text[i % EXPORTERS]), ds.time_of(i)]
            t[0] += c
            t[1] += sb
            t[2] += sp
            wrong_values += (bmin, bmax, pmin, pmax, t0, t1) != (
                ds.bytes_of(i), ds.bytes_of(i), ds.packets_of(i), ds.packets_of(i),
                ds.time_of(i), ds.time_of(i))
            if i in ds.offset:
                wrong_offsets += ((kp0, ko0), (kp1, ko1)) != (ds.offset[i], ds.offset[i])
        result.append(dict(fault=fault, table="flows", replica=r, acked=len(acked),
                           rows=sum(g[0] for g in got.values()), missing=len(missing),
                           duplicates=duplicates, times_stored=dict(times),
                           **(extra(raw) if SHARDS == 1 else extra({None: shard_sum}))))
        for n, what in ((len(missing), "acknowledged IDs missing from"),
                        (len(unknown), "IDs never produced in"),
                        (wrong_values, "IDs with other bytes/packets/time_received than their record in"),
                        (wrong_offsets, "IDs whose kafka_partition/kafka_offset is not their record's in")):
            if n:
                problems.append("%s: %d %s flows_local on %s" % (fault, n, what, r))
        for t in ROLLUPS:
            have = {(ipv6_norm(e), int(at)): [int(f), int(b), int(p)] for e, at, f, b, p in rows(
                "SELECT toString(exporter_address), toUnixTimestamp(time_received), sum(flow_count), "
                "sum(bytes), sum(packets) FROM %s WHERE %s GROUP BY exporter_address, time_received"
                % (on(r, t), ds.where))}
            expected = collections.defaultdict(lambda: [0, 0, 0])  # raw in this rollup's buckets
            for (e, at), v in raw.items():
                x = expected[e, at - at % BUCKET_SIZE[t]]
                for k in range(3):
                    x[k] += v[k]
            differs = have != dict(expected)
            total = sum(v[0] for v in have.values())
            result.append(dict(fault=fault, table=t, replica=r, acked=len(acked), rows=total,
                               equals_raw=not differs,
                               **(extra(have) if SHARDS == 1 else extra(have, [sum(v[j] for v in raw.values()) for j in range(3)]))))
            if SHARDS > 1:
                produced = [len(got), sum(map(ds.bytes_of, got)), sum(map(ds.packets_of, got))]
                result[-1]["over_produced"] = list(extra(have, produced).values())
    ds.shard_notes = notes
    return result, problems, stored


def attribute(ds, stored, info):
    """Which Kafka records the duplicate rows (clickhouse-01) came from, by their provenance."""
    dup = {i: g for i, g in stored.items() if g[0] > 1}
    pairs = {i: (g[7], g[9]) for i, g in dup.items()}  # kafka_partition, kafka_offset
    out = {"duplicated_ids": len(dup),
           "duplicated_ids_same_offset_on_every_row": sum(
               1 for i, g in dup.items() if (g[7], g[9]) == (g[8], g[10]) == ds.offset.get(i))}
    if "committed_at_kill" in info:
        c = info["committed_at_kill"]
        out["duplicated_offsets_not_committed_at_kill"] = sum(1 for p, o in pairs.values() if o >= c.get(p, 0))
        out["duplicated_ids_stored_before_restart"] = len(dup.keys() & info["stored_uncommitted_ids"])
    return out


OFFSETS_MUST_BE_READ = ("keeper-outage", "empty-server", "shard-down")
COMMITTED_BUT_ABSENT = """
SELECT kafka_partition, sum(n), groupArray((a, n)) FROM
(SELECT kafka_partition, lagInFrame(o, 1, f - 1) OVER (PARTITION BY kafka_partition ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING
        AND CURRENT ROW) + 1 AS a, o - a AS n FROM
 (SELECT DISTINCT kafka_partition, toInt64(kafka_offset) AS o, bound.1 AS f, bound.2 AS e, %(bounds)s[toString(kafka_partition)] AS bound
  FROM %(table)s WHERE mapContains(%(bounds)s, toString(kafka_partition)) AND o >= f AND o < e
  UNION ALL SELECT toUInt16(tupleElement(x, 1)), tupleElement(x, 3), tupleElement(x, 2), tupleElement(x, 3),
        (tupleElement(x, 2), tupleElement(x, 3)) FROM (SELECT arrayJoin(%(list)s) AS x)))
WHERE n > 0 GROUP BY kafka_partition ORDER BY kafka_partition"""


def every_committed_offset():
    """{partition: committed offset, 0 where Kafka shows none} of every partition; Fail if Kafka does not show them all."""
    out = kafka_tool("kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sanzu-connect")
    got = {}
    for f in map(str.split, out.splitlines()):
        if len(f) > 4 and f[1] == "flows-raw" and (f[3].isdigit() or f[3] == "-"):
            got[int(f[2])] = int(f[3]) if f[3] != "-" else 0
    if len(got) != PARTITIONS:
        raise Fail("Kafka shows the committed offsets of %d of %d partitions" % (len(got), PARTITIONS))
    return got


def read_offsets():
    """every_committed_offset(), or why they cannot be read."""
    try:
        return wait("committed offsets", every_committed_offset, 30, every=3)
    except (Fail, OSError, subprocess.SubprocessError) as e:
        return str(e)


def judge_committed(fault, before, dead):
    """(note, problems): is every offset that the group committed during the fault in raw? All partitions, the live traffic too,
    which audit() leaves out. dead: records dead-lettered meanwhile; they are committed and not in raw."""
    after = read_offsets()  # before raw is read: what is stored later cannot be blamed
    note = {"before": before, "after": after, "dead_lettered": dead}
    why = ("the fault deletes rows on purpose" if fault == "raise-forgotten" else
           "before the fault: %s" % before if isinstance(before, str) else "after it: %s" % after if isinstance(after, str) else None)
    if why is None:
        try:
            sync_replicas()  # rows are committed as soon as one replica has them, and the read may ask the other
            note["absent"] = committed_but_absent(before, after)
        except (Fail, OSError, ValueError, subprocess.SubprocessError) as e:
            why = "raw could not be read: %s" % e
    if why:
        note["not_decidable"] = why
        log("%s: committed offsets against raw: NOT DECIDABLE: %s" % (fault, why))
        # these faults exist for this check, so they do not pass without it
        return note, ["%s: committed offsets against raw: not decidable: %s" % (fault, why)] if fault in OFFSETS_MUST_BE_READ else []
    n = sum(v[0] for v in note["absent"].values())
    note["checked"] = sum(max(0, after[p] - before[p]) for p in after)
    said = "%d of %d rows committed to Kafka during the fault are not in raw, %d were dead-lettered" % (n, note["checked"], dead)
    log("%s: %s %s" % (fault, said, note["absent"] or ""))
    return note, ["%s: %s: {partition: [rows, [(first offset, rows)]]} %s" % (fault, said, note["absent"])] if n != dead else []


def committed_but_absent(start, end, table=None):
    """{partition: [rows, "[(first offset, how many), ...]"]} of the offsets from `start` to `end` that raw does not hold."""
    span = {p: (start[p], e) for p, e in end.items() if e > start[p]}
    if not span:
        return {}
    q = COMMITTED_BUT_ABSENT % {
        "table": table or "sanzu.flows", "list": "[%s]" % ", ".join("(%d, toInt64(%d), toInt64(%d))" % ((p,) + s) for p, s in span.items()),
        "bounds": "map(%s)" % ", ".join("'%d', (toInt64(%d), toInt64(%d))" % ((p,) + s) for p, s in span.items())}
    return {int(p): [int(n), gaps] for p, n, gaps in rows(" ".join(q.split()))}


def audit(fault, ds, duplicates):
    """clickhouse/audit/provenance.py over the minutes that hold the fault's records."""
    p = subprocess.run([sys.executable, AUDIT, "--docker", "--json", "--from", str(ds.window[0]),
                        "--to", str(ds.window[1])], capture_output=True, text=True, timeout=limit(300),
                       env=dict(os.environ, ENV_FILE=ENV_PATH or ""), cwd=ROOT)
    if p.returncode not in (0, 1):
        raise Fail("provenance audit exit %d: %s" % (p.returncode, p.stderr[-400:]))
    result = json.loads(p.stdout)
    t = result["totals"]
    # Gaps: only this fault's partitions. The audit also follows every other partition's newest
    # row up to the committed offset, so an older gap there would be blamed on this fault.
    mine = [g for k, g in result["partitions"].items() if int(k) in ds.partitions]
    for key in ("missing", "unexplained", "pending", "dead_lettered"):
        t[key] = sum(g[key] for g in mine)
    # the window may also hold other flows of those minutes
    others = int(ch("SELECT count() - uniqExact(kafka_partition, kafka_offset) FROM sanzu.flows "
                    "WHERE time_received >= toDateTime(%d) AND time_received < toDateTime(%d) "
                    "AND kafka_partition != 65535 AND NOT (%s)" % (ds.window + (ds.where,))))
    note = {k: t[k] for k in ("duplicate_rows", "missing", "unexplained", "pending", "dead_lettered")}
    note["duplicate_rows_other_traffic"] = others
    problems = []
    if ds.midnight:
        # the records' time_received is a day boundary hours back, the generator's traffic between their
        # offsets is dated now and outside the audit window: its gaps cannot be judged here (the ID
        # comparison of the run is the check for these faults)
        note["gaps_not_judged"] = {k: t[k] for k in ("missing", "unexplained")}
        t["missing"] = t["unexplained"] = 0
    # 'missing' counts the dead-lettered records too (they are in the DLQ, not in raw): only the rest is a loss
    if t["missing"] > t["dead_lettered"] or t["unexplained"] or t["conflicting_pairs"] or t["reused_offsets"]:
        problems.append("%s: provenance audit: %s" % (fault, t))
    if t["duplicate_rows"] != duplicates + others:
        problems.append("%s: provenance audit counts %d duplicate rows, the ID comparison %d (+%d of "
                        "other traffic)" % (fault, t["duplicate_rows"], duplicates, others))
    return note, problems


def ipv6_norm(text):
    return socket.inet_ntop(socket.AF_INET6, socket.inet_pton(socket.AF_INET6, text))


def table(result):
    head = "%-13s %-24s %-9s %-14s %7s %7s %7s %5s %7s %9s %8s %s"
    out = [head % ("mode", "fault", "table", "replica", "acked", "rows", "missing", "dups", "+flows",
                   "+bytes", "+packets", "=raw")]
    for r in result:
        out.append(head % (
            MODE, r["fault"], r["table"], r["replica"], r["acked"], r["rows"], r.get("missing", "-"),
            r.get("duplicates", "-"), r["extra_flows"], r["extra_bytes"], r["extra_packets"],
            {True: "yes", False: "NO", None: "-"}[r.get("equals_raw")]))
    return "\n".join(out)


def ensure_image():
    """Build the private Sanzu Connect image if this stack's tag is missing."""
    tag = os.environ["SANZU_VERSION"]
    have = subprocess.run(["docker", "image", "inspect", "sanzu-connect:%s" % tag], capture_output=True).returncode == 0
    if not have:
        log("building sanzu-connect:%s" % tag)
        run(["make", "-C", ROOT, "connect-image", "SANZU_VERSION=%s" % tag], timeout=1800)


def assert_sink_image(cid=None):
    """The running Connect must list the sink components: a foreign image under the tag would run no sink."""
    cid = cid or container("connect")
    img = json.loads(run(["docker", "inspect", cid]))[0]["Config"]["Image"]
    out = run(["docker", "exec", cid, "/redpanda-connect", "list", "outputs"]).decode()
    out += run(["docker", "exec", cid, "/redpanda-connect", "list", "processors"]).decode()
    if "sanzu_clickhouse" not in out or "sanzu_block" not in out:
        raise Fail("Connect image %s has no sanzu_clickhouse / sanzu_block: not the Sanzu build" % img)
    return img


def group_state():
    """(state, members) of the consumer group, from kafka-consumer-groups."""
    out = kafka_tool("kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sanzu-connect --state")
    lines = [l.split() for l in out.splitlines() if l.startswith("sanzu-connect")]
    return (lines[0][-2], int(lines[0][-1])) if lines else ("Unknown", 0)


def wait_group_stable(members=1, timeout=300):
    """Precondition of every fault: the group is Stable with `members` members (a killed Connect leaves a
    ghost member until its session expires). Prints the state."""
    def ok():
        st = group_state()
        return st if st == ("Stable", members) else None

    try:
        st = wait("consumer group not Stable with %d member(s): %s" % (members, group_state()), ok, timeout, every=3)
    except Fail:
        log("consumer group state: %s" % (group_state(),))
        raise
    log("consumer group sanzu-connect: %s, %d member(s)" % st)


def connect_mode():
    env = json.loads(run(["docker", "inspect", container("connect")]))[0]["Config"]["Env"]
    return dict(e.partition("=")[::2] for e in env).get("SANZU_DELIVERY", "at-least-once")


def ensure_mode():
    """Run Connect in MODE (recreate it if it runs the other one)."""
    # always recreate: applies the test memory override (compose.eo-test.yaml) and the mode
    log("recreating Connect with SANZU_DELIVERY=%s (memory limit %s)" % (MODE, os.environ.get("EO_TEST_CONNECT_MEMORY") or os.environ.get("CONNECT_MEMORY_LIMIT", "1G")))
    ensure_image()
    eo_lib.set_mode(run, COMPOSE, MODE)
    wait_healthy("connect")
    log("Connect image %s lists sanzu_clickhouse and sanzu_block" % assert_sink_image())
    wait("Connect's /ready is false", lambda: urllib.request.urlopen(CONNECT_URL + "/ready", timeout=5).status == 200, 180, every=2)
    log("Connect delivery mode: %s" % MODE)


def saved_logs():
    """[(who, text)] of every Connect log that this run has saved; "connect" is the stack's own, the others have the name
    that start_clone gave them, as in the meter."""
    out = []
    for name in sorted({n for names in LOG_FILES.values() for n in names}):
        with open(os.path.join(LOG_DIR, name), errors="replace") as fh:
            out.append(("connect" if ".connect." in name else "%s-%s" % (prefix(), name.rsplit(".", 2)[-2]), fh.read()))
    return out


def alerts_of(note, meter, t0, judged=True):
    """Writes into `note` the alerts and the rollup counts since t0; returns the problems of SanzuSinkUnverified."""
    try:
        note["alerts"], bad = alert_watch.look(PROM_URL, saved_logs(), meter, CONNECT_WATCH.ends(), t0, judged)
    except Exception as e:  # nothing is proven then, so a judged fault does not pass
        note["alerts"] = {"error": str(e)[:300]}
        return ["the alerts could not be read: %s" % e] if judged else []
    for line in alert_watch.text(note["alerts"]):
        log("alerts: " + line)
    return bad


def sink_delta(meter, before):
    total, gauge = meter.snapshot()
    return eo_lib.summarize(eo_lib.delta(total, before), gauge)


STACK_UP_CMD = os.environ.get("STACK_UP_CMD", "make up")  # how a full reset brings the stack back up


def recover_stack(fault, rest):
    """After a fault that stopped the matrix: first in place (delete its records with Connect stopped, raise
    the generation, Connect back to default, lag low), then, if that fails, a fresh stack (make down, then
    STACK_UP_CMD; its generation is 0, with no rows to clash with). Returns the new reconciliation baseline, or None if neither worked."""
    global HOUR, ORIGINAL_WINDOW, CH_CRASHED_AT, RAISE_PENDING
    log("%s stopped the matrix; recovering the stack for %d more fault(s): %s" % (fault, len(rest), " ".join(rest)))
    try:
        if DATASETS:
            for p in delete_datasets():
                log("recover: %s" % p)
            DATASETS.clear()
        ensure_connect_default()
        wait_lag_low()
        log("recover: in place, done")
        return reconcile()
    except Exception as e:
        log("recover: in place failed (%s); resetting the stack" % e)
    try:
        DATASETS.clear()
        CONNECT_WATCH.note_command(["docker", "compose", "down", "connect"])  # the reset's exits are ours
        run(["make", "-C", ROOT, "down"], timeout=600)
        CONNECT_WATCH.note_command(["docker", "compose", "up", "connect"])
        run(["sh", "-c", "cd %s && %s" % (ROOT, STACK_UP_CMD)], timeout=3600)
        RAISE_PENDING = False  # the rows and their generation are gone with the volumes
        wait_healthy(*(s for s in SERVICES if s != "connect"))
        ensure_mode()
        ORIGINAL_WINDOW = check_windows()
        CH_CRASHED_AT = 0.0
        HOUR = choose_hour(1, "mv-race" in rest)
        wait_lag_low()
        log("recover: fresh stack, window %s, test hour %s" % (ORIGINAL_WINDOW, HOUR))
        return reconcile()
    except Exception as e:
        log("recover: the stack reset failed: %s" % e)
        return None


def write_report():
    """REPORT_JSON, with every generation raised under its fault. Called again after the final cleanup, which raises
    the last one."""
    if "problems" not in REPORT or not os.environ.get("REPORT_JSON"):  # no problems: the run did not get to its end
        return
    REPORT["generations"] = RAISES
    REPORT["duplicate_counts"] = DUPLICATE_COUNTS
    for label, v in REPORT["faults"].items():
        v["note"]["generations"] = [x["gen"] for x in RAISES if x["fault"] == label]
    with open(os.environ["REPORT_JSON"], "w") as f:
        json.dump(REPORT, f, indent=1)


def main(definitions):
    global HOUR, ORIGINAL_WINDOW
    log("Connect logs of this run: %s" % LOG_DIR)
    unknown = [f for f in FAULTS if f not in ALL_FAULTS]
    if unknown:
        raise Fail("unknown FAULTS %s (known: %s)" % (unknown, " ".join(ALL_FAULTS)))
    if SHARDS == 1 and set(FAULTS) == {"shard-down"}:
        raise Fail("shard-down needs 2 shards and is the only fault asked for: run `make test-eo-shard-down`")
    if "empty-server" in FAULTS:
        server_to_destroy()
    wait_healthy(*(s for s in SERVICES if s != "connect"))
    ensure_mode()
    CONNECT_WATCH.start()
    names = ("async_insert", "wait_for_async_insert", "deduplicate_insert",
             "deduplicate_blocks_in_dependent_materialized_views", "distributed_foreground_insert")
    settings = dict(zip(names, ch("SELECT %s FORMAT TSV" % ", ".join(
        "toString(getSetting('%s'))" % n for n in names), user="sanzu_ingest").split()))
    log("sanzu_ingest: " + " ".join("%s=%s" % kv for kv in settings.items()))
    definitions.extend(table_definitions())
    ORIGINAL_WINDOW = check_windows()
    log("replicated_deduplication_window at start: %s" % ORIGINAL_WINDOW)
    nonce = int(time.time())
    # The test records go into the newest closed hour with enough 5-minute windows without any other row (the
    # hours rollup_reconcile checks are the last 3 closed ones; an older hour is compared directly). A fresh stack
    # has the hour before its start empty; the generator's records fill every window of the hours it ran in
    # (EO_KEEP_GENERATOR=1: start 2 hours back); rows that other targets on the same stack left are skipped, never
    # deleted. Between faults (and attempts) a run deletes its records, so it needs one window at a time.
    planned = [f for f in FAULTS if f not in ("midnight", "midnight-alt")]  # those use the last day boundary
    HOUR = choose_hour(len(planned) if (KEEP or SABOTAGE) else min(1, len(planned)), "mv-race" in FAULTS)
    reconciled = reconcile()
    meter = eo_lib.Meter()
    meter.add_source("connect", lambda: urllib.request.urlopen(CONNECT_URL + "/metrics", timeout=4).read().decode())
    meter.start()
    dlq_before = sum(end_offsets("flows-dlq").values())
    report = REPORT
    report.update({"mode": MODE, "shards": SHARDS, "settings": settings, "records": RECORDS,
                   "load_start": os.getloadavg(), "faults": {}, "attempts": {}, "skipped": {}, "misses": []})
    result, problems = [], []
    t_start = time.time()
    try:
        for fid, fault in enumerate(ALL_FAULTS, 1):
            if fault not in FAULTS:
                continue
            if fault == "shard-down" and SHARDS == 1:
                report["skipped"][fault] = "needs 2 shards: run `make test-eo-shard-down`"
                log("%s: SKIPPED: %s" % (fault, report["skipped"][fault]))
                continue
            for attempt in range(1, FAULT_ATTEMPTS + 1):
                # a fault that missed is re-armed with a fresh backlog (its own record IDs: fid + 64 per attempt)
                reconciled, missed = run_one(fid + 64 * (attempt - 1), fault, nonce, meter, reconciled, result,
                                             problems, report, attempt, attempt == FAULT_ATTEMPTS)
                if reconciled is None:
                    break
                if missed:
                    report["attempts"][fault] = attempt
                if not KEEP and not SABOTAGE and DATASETS and (len(FAULTS) > 1 or missed):
                    # one process runs many faults but a test hour has only 11 free 5-minute windows: delete this
                    # attempt's rows (raw and rollups) now, so its windows are free again for the next one
                    try:
                        problems += ["%s: %s" % (fault, p) for p in delete_datasets()]
                    except (Fail, OSError, subprocess.TimeoutExpired) as e:
                        # no raise, no next fault: recover_stack deletes and raises again, or resets the stack
                        problems.append("%s: cleanup: %s" % (fault, e))
                        reconciled = None
                        break
                    DATASETS.clear()
                    reconciled = reconcile()  # the baseline of the next fault's "grew by" check
                if not missed:
                    if attempt > 1:
                        report["attempts"][fault] = attempt
                        log("%s: took effect on attempt %d of %d" % (fault, attempt, FAULT_ATTEMPTS))
                    break
                if attempt < FAULT_ATTEMPTS:
                    log("%s: attempt %d missed (%s): re-armed with a fresh backlog" % (fault, attempt, missed))
            if reconciled is None:
                rest = [f for f in ALL_FAULTS[fid:] if f in FAULTS]
                if not rest:
                    break
                # the run fails already (the fault's problem is recorded); put the stack back so one failure
                # does not hide the faults after it
                reconciled = recover_stack(fault, rest)
                if reconciled is None:
                    problems.append("matrix stopped after %s: the stack could not be recovered; not run: %s"
                                    % (fault, " ".join(rest)))
                    break
    finally:
        if MODE == "exactly-once":
            # the whole run: also the hand-overs between the faults, when the extra Connects are stopped
            try:
                report["overlaps"] = insert_overlaps.evaluate(rows, system_on, REPLICAS, t_start, time.time(),
                                                              os.path.join(LOG_DIR, "run.overlaps"))
                for line in insert_overlaps.text(report["overlaps"]):
                    log("whole run: overlaps: " + line)
            except Exception as e:
                log("whole run: overlaps: could not be counted: %s" % e)
            # also what a fault that stopped had; the faults that ran to their end are judged one by one
            alerts_of(report, meter, t_start, judged=False)
        meter.close()
        report["connect_exits"] = CONNECT_WATCH.report()
    report.update(load_end=os.getloadavg(), seconds=round(time.time() - t_start), problems=problems)
    print(table(result))
    print(sink_table(report))
    log("what each fault hit:" + "".join("\n  %-30s %s" % (label, v["note"].get("hit", "?"))
                                        for label, v in report["faults"].items()))
    log("attempts of re-armed faults: %s" % (", ".join("%s %d" % kv for kv in report["attempts"].items()) or "none"))
    # counted heals the judge noted instead of failing (rollups exact before any rebuild): every one, with its branch
    report["noted_rollups_unverified"] = [
        {"fault": f, "attempt": a, "why": w, "count": c, "branches": d} for f, a, w, c, d in NOTED]
    log("noted rollups_unverified (counted, rollups exact): %d in %d fault run(s)%s" % (
        sum(c for _, _, _, c, _ in NOTED), len(NOTED),
        "".join("\n  %s (attempt %s): %d, %s; branches %s" % (f, a, c, w, d) for f, a, w, c, d in NOTED)))
    if DUPLICATE_COUNTS:
        slowest = max(DUPLICATE_COUNTS, key=lambda c: c["seconds"])
        log("whole-table duplicate counts: %d, %.1f s in all, slowest %.1f s (%d rows, %s)" % (
            len(DUPLICATE_COUNTS), sum(c["seconds"] for c in DUPLICATE_COUNTS), slowest["seconds"], slowest["rows"],
            slowest["fault"]))
    if MODE == "exactly-once":
        for line in alert_watch.summary([f["note"].get("alerts") or {} for f in report["faults"].values()]):
            log("alerts: " + line)
    report["heal_examples"] = HEAL_EXAMPLES
    for k, ex in sorted(HEAL_EXAMPLES.items()):
        log("heal branch %s, e.g.: %s" % (k, ex))
    log("%d s, load %.1f -> %.1f; logs in %s" % (report["seconds"], report["load_start"][0], report["load_end"][0],
                                               LOG_DIR))
    write_report()
    if problems:
        raise Fail("\n  " + "\n  ".join(map(with_logs, problems)) + "\n  Connect logs: %s" % LOG_DIR)
    diverged = sorted({d["table"] for f in report["faults"].values()
                       for d in f["note"].get("reconcile", {}).get("divergence", ())})
    log("OK (%s, %d shard(s)): no acknowledged ID missing, " % (MODE, SHARDS)
        + rollups_at_the_end({k: f["note"] for k, f in report["faults"].items()}, diverged)
        + "".join("; NOT RUN: %s (%s)" % kv for kv in report["skipped"].items()) + "; logs in %s" % LOG_DIR)


def rollups_at_the_end(notes, diverged):
    """What the last line says of the rollups. notes: {fault: its note}. A shortfall that the fault allows, because the sink
    counted it, is named even though the harness has rebuilt the hour since."""
    short = {}
    for fault, n in notes.items():
        rowsets = [[r["raw_flows"], r["rollup_flows"]] for r in n.get("rollup_findings") or ()] + [
            x[2:] for x in n.get("rollups_short") or ()]
        worst = max([a - b for a, b in rowsets] or [0])
        if worst > 0:
            short[fault] = worst
    if short:
        return "ROLLUPS WERE SHORT by up to %s; all counted by the sink, rebuilt by the harness" % ", ".join(
            "%d flows in one hour (%s)" % (n, fault) for fault, n in sorted(short.items()))
    return "every rollup equals raw" if not diverged else (
        "rollups equal raw except %s after ch-kill, reported by the reconciliation" % ", ".join(diverged))


def on_signal(*_):
    """Ends the run, with the stack put back. No Fail: wait() and others catch that and go on (2026-12-16: a run went on
    for two minutes after its SIGTERM). A second signal does not cut off the clean-up."""
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    raise KeyboardInterrupt("SIGTERM")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, on_signal)
    definitions, status = [], 0
    try:
        main(definitions)
    except (Fail, OSError, subprocess.TimeoutExpired, KeyboardInterrupt) as e:
        print("insert_faults: FAIL: %s\ninsert_faults: FAIL: logs in %s" % (e, LOG_DIR), file=sys.stderr)
        status = 1
    finally:
        restore()
        if definitions:
            try:
                cleanup(definitions)
            except (Fail, OSError, subprocess.TimeoutExpired) as e:
                print("insert_faults: FAIL: %s" % e, file=sys.stderr)
                status = 1
        write_report()
    sys.exit(status)
