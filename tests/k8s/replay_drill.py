#!/usr/bin/env python3
"""Test D: delete whole hours of raw (and the five tables filled from it) on a live cluster, and replay them from Kafka.

Usage:
  tests/k8s/replay-drill.sh --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'      dry run (default): the plan and the gates
                                                                                   below, all read-only; no backup, nothing written
  tests/k8s/replay-drill.sh --from ... --to ... --yes-delete-raw                                  the real run

--from / --to: whole hours that have ended (--to exclusive), two at most, in the ClickHouse server's time zone.
The real run needs --yes-delete-raw and refuses to start when clickhouse/raise_generation.sh, verify_rollups.sh or
replay_offsets.sh is not in the tree (--scripts-dir). The dry run says what is missing and goes on.
The group reset is the sink's clickhouse/replay_offsets.sh (texts and exit codes of am/lead-sink-handoff-race at 148658c):
it takes an hour, not offsets. This script follows the runbook's order and never passes --accept-deleted.

Nothing is changed unless all of these gates hold; each is printed:
  1 every exporter_address in the hours, in raw, is in --own-exporters (default 192.168.1.219): else exit 4, named
    (raw rows of other exporters cannot be replayed from this lab's traffic; also no row without a Kafka offset)
  2 Kafka still holds every offset of the range: per partition the oldest offset is at or below the smallest
    kafka_offset of those hours, and at least 6 h of retention are left for the oldest hour
  3 verify_rollups.sh --helm for those hours gives 0
  4 no HPA on Connect, all Connect replicas Ready, replication queues empty, no read-only replica, every node's disk < 85 %
  also: the group's lag at or below --lag-ok (within 60 s; asked again directly before the scale to 0) and, unless
    --no-stop-hours, docs/rollups.md has the sketch-rebuild-sql block (exit 5; the dry run only says so)
  5 raise_generation.sh --helm with Connect running gives exit 3 and raises nothing (the dry run uses --check)
The real run then makes the BACKUP, with proof that it can be read (not in the dry run: it creates two databases and an S3 copy): per shard, raw and the five targets for those hours are copied into a
new plain-MergeTree database drill_<stamp>, BACKUP DATABASE to the named collection sanzu_backup, RESTORE under a second
name drill_<stamp>_r, and row count and a checksum of the source, the copy and the restored copy are compared
(sketch states by their finalized values). Any difference: exit 6, nothing deleted. The two databases are dropped
only after a fully passed run; the S3 copy stays and its name is printed.
The run (real only): Connect to 0 and no sanzu_ingest INSERT on any replica; DELETE the hours from raw and the five
targets (mutations_sync = 2), 0 rows left on every replica; raise_generation.sh --helm --reason (default wait) and
--check; replay_offsets.sh --apply; Connect back; wait for the end offsets of the start; compare. BEFORE the delete, with
Connect at 0, replay_offsets.sh (without --apply) prints its plan: only exit 0 goes on, and every target must be at or below
the first offset of the hours and never above the committed offset; any other exit leaves nothing deleted and Connect back.
After --apply the group is read back and must equal the script's targets. Then:
  the same (partition, offset) set in those hours as before, each once, on every replica; their sanzu_unit >> 32 is
  the new generation; rows outside the hours unchanged; no INSERT of sanzu_ingest finished between the raise and
  usable_from; verify_rollups.sh --helm gives 0; clickhouse/audit/provenance.py 0 missing, 0 duplicates;
  replay_offsets.sh --caught-up (a check of its own: run once the wait is over and 30 minutes have passed since --to; exit 0).
If anything fails after the first DELETE, Connect STAYS at 0: the script prints what is done, what is left, and the
backup's name; Connect is never started without a completed raise.
Last step (unless --no-stop-hours): the hours around the stop of Connect (the hour before it up to the end of its hour;
earlier if Connect was behind): wait until the hour of the stop has ended + 30 minutes (one wait with --caught-up of --to),
replay_offsets.sh --caught-up until 0 (20 more minutes at most), then verify_rollups.sh for them. A rollup below raw is
"rebuild needed": named, the commands are printed, nothing is rebuilt, exit 3. A rollup above raw is a failure (exit 1).
The expected end is printed at the start; start so that the stop falls at about minute 40.
Exit status: 0 all passed; 1 a comparison failed after the replay; 3 all passed but a rebuild is needed (hours around the stop); 2 refused to start or the run itself failed before
anything changed (also: another run holds the lock); 4 a foreign exporter; 5 another gate failed; 6 the backup could not
be proved readable (nothing deleted); 7 failed after the delete (Connect at 0, state printed).
Only touches --namespace; no PVC, no uninstall; passwords never on a command line. One run at a time (ConfigMap
sanzu-test-lock, shared with chaos.py and restore_drill.py).
"""
import base64
import calendar
import importlib.util
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)  # python3 -I does not add the script directory
import keeper_hit  # noqa: E402

TARGETS = ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local", "flows_distinct_5m_local",
           "flows_distinct_1h_local")
NO_PARTITION = 65535
CAUGHT_UP_MARGIN = 1800   # replay_offsets.sh --caught-up looks 30 minutes past --to
EXIT = {"ok": 0, "compare": 1, "refused": 2, "rebuild": keeper_hit.STOP_HOURS_EXIT, "foreign": 4, "gate": 5, "backup": 6, "after_delete": 7}


class Stop(Exception):
    """A gate or step failed; .code is the exit status, .after_delete says Connect must stay at 0."""

    def __init__(self, msg, code):
        super().__init__(msg)
        self.code = code


# ----------------------------------------------------------------------------------------------------------
# Pure helpers
# ----------------------------------------------------------------------------------------------------------
def parse_hour(text):
    """'YYYY-MM-DD HH:00' -> epoch seconds (UTC), or None."""
    if not re.match(r"^\d{4}-\d\d-\d\d \d\d:00$", text or ""):
        return None
    return calendar.timegm(time.strptime(text, "%Y-%m-%d %H:%M"))


def check_range(frm, to, now_ts):
    """-> error text or None. Whole hours, ended, two at most."""
    f, t = parse_hour(frm), parse_hour(to)
    if f is None or t is None:
        return "--from and --to must be whole hours, 'YYYY-MM-DD HH:00'"
    if t <= f:
        return "--to must be after --from"
    if (t - f) > 2 * 3600:
        return "at most two hours: --to is more than 2 h after --from"
    if t > now_ts - now_ts % 3600:
        return "the hours must have ended: --to is later than the start of the current hour"
    return None


def check_args(a, scripts_present, now_ts):
    """Refusals before anything is contacted. -> list of messages (empty = go on)."""
    errs = []
    e = check_range(a.frm, a.to, now_ts)
    if e:
        errs.append(e)
    if a.yes_delete_raw:
        if scripts_present:
            errs.append(f"the real run needs {', '.join(scripts_present)} (--scripts-dir): not in the tree")
    return errs


def norm_addr(text):
    """'::ffff:192.168.1.219' -> '192.168.1.219'."""
    t = text.strip()
    return t[7:] if t.lower().startswith("::ffff:") else t


def foreign_exporters(addrs, own):
    own = {norm_addr(o) for o in own}
    return sorted({norm_addr(a) for a in addrs} - own)


def kafka_gate(oldest, minoff, retention_h, from_ts, now_ts, min_left_h=6):
    """-> (ok, [problem text]). Kafka must still hold the first offset of every partition of the range, with
    retention left for the oldest hour (its records are no older than the hour's start)."""
    bad = []
    if retention_h is None:
        bad.append("the topic's retention.ms cannot be read (KafkaTopic spec.config): not guessed")
        retention_h = 0
    for p, m in sorted(minoff.items()):
        if p not in oldest:
            bad.append(f"partition {p}: no oldest offset from Kafka")
        elif oldest[p] > m:
            bad.append(f"partition {p}: oldest offset in Kafka {oldest[p]} is above the first offset of the hours {m}")
    left = (from_ts + retention_h * 3600 - now_ts) / 3600.0
    if left < min_left_h:
        bad.append(f"only {left:.1f} h of retention left for the first hour (retention {retention_h} h): needs {min_left_h} h")
    return not bad, bad


def reset_shown(committed, before, targets):
    """After replay_offsets.sh --apply: every partition the script set (all with a target, also those outside the range:
    the script moves a partition that has nothing to replay back too) holds exactly its target; a missing committed offset
    is a failure; every partition without a target is unchanged."""
    if any(committed.get(p) != t for p, t in targets.items()):
        return False
    return all(committed.get(p) == o for p, o in before.items() if p not in targets)


def disk_pct(summary):
    """kubelet stats/summary of a node -> used percent of its filesystem."""
    fs = summary["node"]["fs"]
    return 100.0 * fs["usedBytes"] / fs["capacityBytes"]


REPLAY_HEADER = ["partition", "committed", "log_start", "log_end", "target", "read_again"]


def parse_replay_table(out):
    """The table replay_offsets.sh prints on stdout (plan and --apply): a header, then a line per partition, tab
    separated, '-' = none. -> {partition: {committed, log_start, log_end, target, read_again}} (None for '-').
    Anything else raises ValueError."""
    lines = [l for l in out.splitlines() if l.strip()]
    if not lines or lines[0].split("\t") != REPLAY_HEADER:
        raise ValueError(f"not the table of replay_offsets.sh (header {lines[0]!r})" if lines else "no table on stdout")
    rows = {}
    for l in lines[1:]:
        f = l.split("\t")
        if len(f) != len(REPLAY_HEADER) or not all(x == "-" or x.isdigit() for x in f):
            raise ValueError(f"bad line in the table: {l!r}")
        v = [None if x == "-" else int(x) for x in f]
        if v[0] is None or v[0] in rows:
            raise ValueError(f"bad or repeated partition in: {l!r}")
        rows[v[0]] = dict(zip(REPLAY_HEADER[1:], v[1:]))
    return rows


def check_replay_plan(rows, minoff):
    """The plan of replay_offsets.sh against what raw shows. For every partition of the range: a target, at or below the
    first offset of the hours (the script may go earlier: its margin; those rows are found stored), never above the
    committed offset, and with no committed offset the oldest record. -> list of problems."""
    bad = []
    for p, first in sorted(minoff.items()):
        r = rows.get(p)
        if r is None:
            bad.append(f"partition {p}: not in the plan")
        elif r["target"] is None:
            bad.append(f"partition {p}: the plan gives no target, but raw holds rows of the hours there")
        elif r["target"] > first:
            bad.append(f"partition {p}: target {r['target']} is above the first offset of the hours {first}: rows would not be read again")
        elif r["committed"] is not None and r["target"] > r["committed"]:
            bad.append(f"partition {p}: target {r['target']} is above the committed offset {r['committed']}")
        elif r["committed"] is None and r["target"] != r["log_start"]:
            bad.append(f"partition {p}: no committed offset, so the target must be the oldest record {r['log_start']}, not {r['target']}")
    return bad


def plan_targets(rows):
    """{partition: target} of every partition the script will set (every one with a target)."""
    return {p: r["target"] for p, r in rows.items() if r["target"] is not None}


def backup_proof(results):
    """results: {(shard, table): {"src": (n, sum), "copy": (n, sum), "restored": (n, sum)}} -> list of differences."""
    bad = []
    for (shard, table), r in sorted(results.items()):
        if not (r["src"] == r["copy"] == r["restored"]):
            bad.append(f"shard {shard} {table}: source {r['src']}, copy {r['copy']}, restored {r['restored']}")
    return bad


# ----------------------------------------------------------------------------------------------------------
# The cluster (I/O). Everything the Drill does to the outside world goes through this class, so the self-test can
# replace it.
# ----------------------------------------------------------------------------------------------------------
class Backend:
    def __init__(self, a, chaos):
        self.a, self.chaos = a, chaos
        self.lab = chaos.Lab(a)
        self.cl = self.lab.cl
        self.cluster = a.ch_cluster
        self.scripts = []

    # -- helpers
    def pred(self, frm, to):
        return f"time_received >= toDateTime('{frm}:00') AND time_received < toDateTime('{to}:00')"

    def prepare(self):
        """Lab.preflight reads the shard/replica grid (shards, replicas) that every later call needs, and checks nodes."""
        if self.lab.shards is None:
            self.lab.preflight()

    def pods(self):
        self.prepare()
        ready = self.lab.ch_ready_pods()
        if len(ready) != self.lab.expected_replicas:
            raise self.chaos.RunError(f"ClickHouse pods ready {sorted(ready)}, expected {self.lab.expected_replicas}")
        return ready  # (shard, replica) -> pod

    def admin(self, pod, sql, timeout=3600):
        """sanzu_admin without the password in any argv: the first stdin line, read by sh into the environment."""
        pw = base64.b64decode(self.cl.k("-n", self.cl.ns, "get", "secret", self.a.users_secret, "-o",
                                        "jsonpath={.data.admin-password}").strip()).decode()
        cmd = ["-n", self.cl.ns, "exec", "-i", pod, "-c", "clickhouse", "--", "sh", "-c",
               'IFS= read -r CLICKHOUSE_PASSWORD; export CLICKHOUSE_PASSWORD; '
               'exec clickhouse-client --user sanzu_admin --multiquery --format TSV']
        out = self.cl.k(*cmd, timeout=timeout, input=pw + "\n" + sql + "\n")
        return [line.split("\t") for line in out.splitlines() if line]

    def first(self):
        pods = self.pods()
        return pods[min(pods)]

    def run_script(self, name, args):
        path = os.path.join(self.a.scripts_dir, name)
        base = ["--helm", "--namespace", self.a.namespace, "--release", self.a.release]
        if self.a.chi:
            base += ["--chi", self.a.chi]
        if self.a.secret:
            base += ["--secret", self.a.secret]
        p = subprocess.run([path] + base + args, capture_output=True, text=True, timeout=7200)
        return p.returncode, p.stdout.strip(), p.stderr.strip()

    # -- facts for the gates
    def exporters(self, frm, to):
        rows = self.cl.ch(self.first(), "SELECT DISTINCT IPv6NumToString(exporter_address) FROM sanzu.flows "
                                        f"WHERE {self.pred(frm, to)}", timeout=600)
        return [r[0] for r in rows]

    def rows_without_offset(self, frm, to):
        return int(self.cl.ch(self.first(), f"SELECT count() FROM sanzu.flows WHERE {self.pred(frm, to)} AND "
                                            f"kafka_partition = {NO_PARTITION}", timeout=600)[0][0])

    def min_offsets(self, frm, to):
        return {int(p): int(o) for p, o in self.cl.ch(
            self.first(), "SELECT kafka_partition, min(kafka_offset) FROM sanzu.flows WHERE "
                          f"{self.pred(frm, to)} AND kafka_partition != {NO_PARTITION} GROUP BY kafka_partition",
            timeout=900)}

    def kafka(self):
        k = self.lab.kafka.read()
        return {"oldest": k["oldest"], "committed": k["committed"], "end": k["hw"],
                "lag": sum(max(0, v) for v in k["pending"].values())}

    def retention_hours(self):
        """retention.ms of the KafkaTopic (spec.config) in hours; inf for -1; None when it cannot be read. No guess."""
        try:
            for t in self.cl.jget("-n", self.cl.ns, "get", "kafkatopic")["items"]:
                if t["spec"].get("topicName", t["metadata"]["name"]) == self.a.topic:
                    ms = (t["spec"].get("config") or {}).get("retention.ms")
                    if ms is None:
                        return None
                    return float("inf") if float(ms) < 0 else float(ms) / 3600000.0
        except Exception:  # noqa: BLE001
            return None
        return None

    def cluster_state(self):
        self.prepare()
        deploy = self.cl.jget("-n", self.cl.ns, "get", "deploy", self.a.connect_deploy)
        hpa = [h["metadata"]["name"] for h in self.cl.jget("-n", self.cl.ns, "get", "hpa")["items"]
               if h["spec"]["scaleTargetRef"]["name"] == self.a.connect_deploy]
        rs = self.lab.replica_state()
        disks = {}
        for n in self.cl.jget("get", "nodes")["items"]:
            name = n["metadata"]["name"]
            disks[name] = disk_pct(json.loads(self.cl.raw(f"/api/v1/nodes/{name}/proxy/stats/summary")))
        want = deploy["spec"]["replicas"]
        return {"hpa": hpa, "replicas": want, "ready": deploy["status"].get("readyReplicas", 0) or 0,
                "queues_empty": len(rs) == self.lab.expected_replicas and all(
                    not v.get("error") and not v["readonly"] and v["queue"] == 0 for v in rs.values()),
                "disks": disks}

    def verify_rollups(self, frm, to):
        return self.run_script("verify_rollups.sh", ["--from", frm, "--to", to])[0]

    def raise_generation(self, reason, check=False):
        args = ["--check"] if check else ["--reason", reason]
        return self.run_script("raise_generation.sh", args)

    def replay_offsets(self, mode, frm, to):
        """clickhouse/replay_offsets.sh: mode 'plan' (no --apply), 'apply' or 'caught_up'. -> (rc, stdout, stderr).
        Never --accept-deleted."""
        args = {"plan": ["--from", frm], "apply": ["--from", frm, "--apply"],
                "caught_up": ["--caught-up", "--from", frm, "--to", to]}[mode]
        return self.run_script("replay_offsets.sh", args)

    # -- backup
    def columns(self, pod, table):
        rows = self.cl.ch(pod, "SELECT name, type FROM system.columns WHERE database = 'sanzu' AND table = "
                               f"'{table}' AND default_kind NOT IN ('MATERIALIZED', 'ALIAS', 'EPHEMERAL') ORDER BY position")
        return [f"finalizeAggregation(`{n}`)" if t.startswith("AggregateFunction") else f"`{n}`" for n, t in rows]

    def checksum(self, pod, source, cols, where=""):
        r = self.cl.ch(pod, f"SELECT count(), sum(cityHash64({', '.join(cols)})) FROM {source} {where}", timeout=1800)[0]
        return int(r[0]), int(r[1] or 0)

    def backup_shard(self, shard, stamp, frm, to):
        """Copy, BACKUP, RESTORE, checksums of one shard (replica 0). -> {(shard, table): {src, copy, restored}}"""
        pod = self.pods()[(shard, 0)]
        db, rdb = f"drill_{stamp}", f"drill_{stamp}_r"
        where = f"WHERE {self.pred(frm, to)}"
        res = {}
        # The rollup and sketch tables merge rows in the background: both the copy and the source checksum read them
        # FINAL, so a merge between the two reads changes nothing. Raw does not merge rows.
        final = lambda t: "" if t == "flows_local" else " FINAL"
        self.admin(pod, f"CREATE DATABASE IF NOT EXISTS {db}")
        cols = {}
        for t in TARGETS:
            cols[t] = self.columns(pod, t)
            self.admin(pod, f"CREATE TABLE {db}.{t} ENGINE = MergeTree ORDER BY tuple() AS "
                            f"SELECT * FROM sanzu.{t}{final(t)} {where}")
        path = f"drill_{stamp}/shard{shard}/"
        self.admin(pod, f"BACKUP DATABASE {db} TO S3(sanzu_backup, '{path}')")
        self.admin(pod, f"RESTORE DATABASE {db} AS {rdb} FROM S3(sanzu_backup, '{path}')")
        for t in TARGETS:
            res[(shard, t)] = {"src": self.checksum(pod, f"sanzu.{t}{final(t)}", cols[t], where),
                               "copy": self.checksum(pod, f"{db}.{t}", cols[t]),
                               "restored": self.checksum(pod, f"{rdb}.{t}", cols[t])}
        return res, f"sanzu_backup/{path}"

    def oldest_recent_raw(self, since):
        """Epoch of time_received of the oldest raw row in a part written since `since` (Connect behind: old rows that
        arrived lately), over the shards; None if there is none. Only inserted parts count (level = 0), not merged ones:
        a row that a merge has already rewritten is not seen, so this can under-read. Read before Connect is stopped."""
        best = None
        for shard in self.shards():
            r = self.cl.ch(self.pods()[(shard, 0)],
                           "SELECT count(), toUnixTimestamp(min(time_received)) FROM sanzu.flows_local WHERE _part IN "
                           "(SELECT name FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active AND level = 0 "
                           f"AND modification_time >= toDateTime({int(since)}))", timeout=600)[0]
            if int(r[0]) > 0:
                best = int(r[1]) if best is None else min(best, int(r[1]))
        return best

    def rollups_doc(self):
        with open(os.path.join(ROOT, "docs", "rollups.md")) as f:
            return f.read()

    def source_checksums(self, frm, to):
        """The checksums backup_shard took of the sources, again: {(shard, table): (rows, sum)}."""
        where = f"WHERE {self.pred(frm, to)}"
        out = {}
        for shard in self.shards():
            pod = self.pods()[(shard, 0)]
            for t in TARGETS:
                final = "" if t == "flows_local" else " FINAL"
                out[(shard, t)] = self.checksum(pod, f"sanzu.{t}{final}", self.columns(pod, t), where)
        return out

    def drop_drill_databases(self, stamp):
        for (shard, rep), pod in sorted(self.pods().items()):
            if rep == 0:
                for db in (f"drill_{stamp}", f"drill_{stamp}_r"):
                    self.admin(pod, f"DROP DATABASE IF EXISTS {db} SYNC")

    # -- the run
    def shards(self):
        return sorted({s for s, _ in self.pods()})

    def connect_replicas(self):
        return int(self.cl.k("-n", self.cl.ns, "get", "deploy", self.a.connect_deploy, "-o",
                             "jsonpath={.spec.replicas}").strip() or 0)

    def scale_connect(self, n):
        self.cl.k("-n", self.cl.ns, "scale", f"deploy/{self.a.connect_deploy}", f"--replicas={n}")

    def wait_connect_gone(self, timeout=300):
        t = time.time()
        while time.time() - t < timeout:
            if not self.cl.pods(self.a.connect_selector):
                return True
            time.sleep(3)
        return False

    def ingest_running(self):
        """sanzu_ingest queries running now, summed over all replicas."""
        n = 0
        for pod in self.pods().values():
            n += int(self.cl.ch(pod, "SELECT count() FROM system.processes WHERE user = 'sanzu_ingest'")[0][0])
        return n

    def delete_hours(self, frm, to):
        sql = ";\n".join(f"ALTER TABLE sanzu.{t} ON CLUSTER '{self.cluster}' DELETE WHERE {self.pred(frm, to)} "
                         "SETTINGS mutations_sync = 2" for t in TARGETS)
        self.admin(self.first(), sql, timeout=7200)

    def rows_left(self, frm, to):
        out = {}
        for (s, r), pod in sorted(self.pods().items()):
            out[f"{s}-{r}"] = {t: int(self.cl.ch(pod, f"SELECT count() FROM sanzu.{t} WHERE {self.pred(frm, to)}")[0][0])
                               for t in TARGETS}
        return out

    def signature(self, frm, to):
        """Per replica: (rows, distinct (partition, offset), sum of their hashes) in the hours."""
        out = {}
        for (s, r), pod in sorted(self.pods().items()):
            row = self.cl.ch(pod, "SELECT count(), uniqExact(kafka_partition, kafka_offset), "
                                  f"sum(cityHash64(kafka_partition, kafka_offset)) FROM sanzu.flows_local WHERE "
                                  f"{self.pred(frm, to)} AND kafka_partition != {NO_PARTITION}", timeout=900)[0]
            out[f"{s}-{r}"] = tuple(int(x) for x in row)
        return out

    def generations(self, frm, to):
        out = {}
        for (s, r), pod in sorted(self.pods().items()):
            out[f"{s}-{r}"] = sorted(int(x[0]) for x in self.cl.ch(
                pod, f"SELECT DISTINCT bitShiftRight(sanzu_unit, 32) FROM sanzu.flows_local WHERE {self.pred(frm, to)} "
                     f"AND kafka_partition != {NO_PARTITION}"))
        return out

    def outside_rows(self, frm, to, cutoff):
        """Rows in the 24 hours before the range, and from its end up to `cutoff` (epoch): all already stored, so not
        replayed. Older rows are left out: the raw TTL may delete them during the run."""
        out = {}
        for (s, r), pod in sorted(self.pods().items()):
            out[f"{s}-{r}"] = int(self.cl.ch(
                pod, f"SELECT count() FROM sanzu.flows_local WHERE (time_received >= toDateTime('{frm}:00') - INTERVAL 24 HOUR "
                f"AND time_received < toDateTime('{frm}:00')) OR "
                     f"(time_received >= toDateTime('{to}:00') AND time_received < toDateTime({int(cutoff)}))",
                timeout=900)[0][0])
        return out

    def sink_generation(self):
        row = self.cl.ch(self.first(), "SELECT gen, toUnixTimestamp(usable_from) FROM sanzu.sink_generation "
                                       "ORDER BY gen DESC LIMIT 1")[0]
        return int(row[0]), int(row[1])

    def ingest_finished_between(self, t0, t1):
        n = 0
        for pod in self.pods().values():
            n += int(self.cl.ch(
                pod, "SELECT count() FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND "
                     f"user = 'sanzu_ingest' AND event_time >= toDateTime({int(t0)}) AND event_time < "
                     f"toDateTime({int(t1)})", timeout=300)[0][0])
        return n

    def provenance(self, frm, to):
        k = self.lab.kafka.read()
        f = parse_hour(frm)
        r = self.chaos.run_provenance(self.lab, {"time": f - 300}, parse_hour(to) + 300, k["committed"])
        return bool(r.get("ok")), r.get("detail", "")


# ----------------------------------------------------------------------------------------------------------
# The drill
# ----------------------------------------------------------------------------------------------------------
class Drill:
    def __init__(self, a, b, log, now=time.time, sleep=time.sleep):
        self.a, self.b, self.log, self.now, self.sleep = a, b, log, now, sleep
        self.checks, self.state = [], {"done": [], "left": [], "backup": None, "connect_before": None}
        self.deleted = False
        self.stamp = time.strftime("%Y%m%dt%H%M%S", time.gmtime(now()))

    def add(self, name, ok, detail):
        self.checks.append((name, bool(ok), detail))
        self.log(f"  {'PASS' if ok else 'FAIL'}  {name}")
        self.log(f"        {detail}")
        return bool(ok)

    def done(self, step):
        self.state["done"].append(step)
        self.state["left"] = [s for s in self.state["left"] if s != step]

    def plan(self):
        a = self.a
        self.log("PLAN" + ("" if a.yes_delete_raw else " (dry run: only the gates below run, all read-only)"))
        last = [] if a.no_stop_hours else [
            "last: the hours around the stop of Connect (wait to the end of its hour + 30 minutes, replay_offsets.sh --caught-up, "
            "verify_rollups.sh; a short rollup: exit 3, commands printed)"]
        for step in [
            f"gates 1-5 for {a.frm} .. {a.to} (exporters, Kafka offsets and retention, verify_rollups, cluster state, raise refused)",
            f"backup: copy the hours of raw and the five targets into drill_{self.stamp} per shard, BACKUP to S3 "
            f"sanzu_backup/drill_{self.stamp}/, RESTORE as drill_{self.stamp}_r, compare count and checksum",
            f"scale deploy/{a.connect_deploy} to 0, wait for the pods, no sanzu_ingest INSERT; read everything again; "
            "replay_offsets.sh plan (exit 0 only, targets checked)",
            "ALTER TABLE ... DELETE the hours from raw and the five targets (mutations_sync = 2), 0 rows left on every replica",
            "raise_generation.sh --helm --reason (default wait), --check",
            "replay_offsets.sh --apply (after the raise; its plan was checked before the delete, only exit 0 goes on)",
            "scale Connect back, wait for the end offsets of the start, then 30 minutes after --to: replay_offsets.sh --caught-up",
            "compare: (partition, offset) set, new generation, rows outside, no INSERT before usable_from, verify_rollups, provenance",
        ] + last:
            self.log("  " + step)

    # -- gates --------------------------------------------------------------------------------------
    def gates(self):
        a, b = self.a, self.b
        self.log("GATES (nothing is changed unless all hold)")
        addrs = b.exporters(a.frm, a.to)
        foreign = foreign_exporters(addrs, a.own_exporters)
        nooff = b.rows_without_offset(a.frm, a.to)
        if not self.add("1 only own exporters in these hours, every row has a Kafka offset", not foreign and not nooff,
                        f"exporters {sorted(norm_addr(x) for x in addrs)}, own {a.own_exporters}; foreign {foreign or 'none'}; "
                        f"rows without a Kafka offset {nooff}"):
            raise Stop(f"foreign exporter(s) {foreign} in the hours" if foreign else
                       f"{nooff} rows in the hours have no Kafka offset and cannot be replayed",
                       EXIT["foreign"])
        minoff = b.min_offsets(a.frm, a.to)
        k = b.kafka()
        self.retention_h = b.retention_hours()
        ok, bad = kafka_gate(k["oldest"], minoff, self.retention_h, parse_hour(a.frm), self.now())
        if not self.add("2 Kafka holds every offset of the range, 6 h of retention left", ok and bool(minoff),
                        f"first offsets of the hours {dict(sorted(minoff.items()))}, oldest in Kafka "
                        f"{dict(sorted(k['oldest'].items()))}" + (f"; {bad}" if bad else "")):
            raise Stop("Kafka no longer holds the range: " + "; ".join(bad or ["no rows in the hours"]), EXIT["gate"])
        self.minoff, self.committed = minoff, k["committed"]
        skipped = getattr(a, "scripts_missing", [])
        if "verify_rollups.sh" in skipped:
            self.log("  SKIP  3 verify_rollups.sh is not in the tree (dry run only): not checked")
        else:
            rc = b.verify_rollups(a.frm, a.to)
            if not self.add("3 verify_rollups.sh --helm gives 0 for these hours", rc == 0, f"exit {rc}"):
                raise Stop(f"verify_rollups.sh exit {rc}: the lab already differs", EXIT["gate"])
        st = b.cluster_state()
        hot = {n: round(p, 1) for n, p in st["disks"].items() if p >= 85}
        if not self.add("4 no HPA on Connect, all replicas Ready, queues empty, disks below 85 %",
                        not st["hpa"] and st["replicas"] >= 1 and st["ready"] == st["replicas"] and st["queues_empty"]
                        and not hot and bool(st["disks"]),
                        f"HPA {st['hpa'] or 'none'}, Connect {st['ready']}/{st['replicas']} Ready, queues empty "
                        f"{st['queues_empty']}, disks {{{', '.join(f'{n}: {p:.0f}%' for n, p in sorted(st['disks'].items()))}}}"):
            raise Stop("cluster not quiet", EXIT["gate"])
        self.state["connect_before"] = st["replicas"]
        self.ready_to_stop()
        if "raise_generation.sh" in skipped:
            self.log("  SKIP  5 raise_generation.sh is not in the tree (dry run only): not checked")
            return
        if not a.yes_delete_raw:
            # the dry run and --backup-only write nothing: --check raises nothing whatever Connect does
            rc, out, err = b.raise_generation("", check=True)
            how = "--check"
        else:
            if b.cluster_state()["replicas"] < 1:
                raise Stop("Connect is at 0 just before gate 5: a real call would raise", EXIT["gate"])
            rc, out, err = b.raise_generation("replay drill gate: Connect is running, expect exit 3")
            how = "without --check"
        if not self.add(f"5 raise_generation.sh --helm {how} with Connect running gives exit 3 and raises nothing",
                        rc == 3 and not out, f"exit {rc}, stdout {out!r}" + ("" if rc == 3 else f", stderr {err[-300:]}")):
            raise Stop(f"raise_generation.sh gave exit {rc} with Connect running (3 expected)"
                       + (f"; IT PRINTED {out!r}: a generation may have been raised" if out else ""), EXIT["gate"])

    def ready_to_stop(self):
        """In the gates: Connect has caught up and, for the real run, the last step can print every rebuild. The dry run and
        --backup-only only say so: they stop nothing."""
        a = self.a
        ok, lag = self.lag_state()
        refuse = None if a.no_stop_hours else keeper_hit.sketch_refusal(self.b.rollups_doc())
        if not a.yes_delete_raw:
            self.log(f"  note  Connect's lag {lag} (limit {a.lag_ok}){'' if ok else ': the real run would refuse to start'}")
            if refuse:
                self.log(f"  note  the real run would refuse to start: {refuse}")
            return
        if not ok:
            raise Stop(keeper_hit.lag_text(lag, a.lag_ok), EXIT["gate"])
        if refuse:
            raise Stop(refuse, EXIT["gate"])

    def lag_state(self):
        return keeper_hit.lag_gate(lambda: self.b.kafka()["lag"], self.a.lag_ok, self.now, self.sleep)

    # -- backup -------------------------------------------------------------------------------------
    def backup(self):
        a, b = self.a, self.b
        self.log(f"BACKUP of the hours into drill_{self.stamp}, BACKUP to S3, RESTORE into drill_{self.stamp}_r, compare")
        results, names = {}, []
        for shard in b.shards():
            r, name = b.backup_shard(shard, self.stamp, a.frm, a.to)
            results.update(r)
            names.append(name)
        self.state["backup"] = names
        self.backup_src = {k: v["src"] for k, v in results.items()}
        bad = backup_proof(results)
        rows = {t: sum(v["src"][0] for (s, tt), v in results.items() if tt == t) for t in TARGETS}
        if not self.add("the backup can be read: restored rows and checksum equal the source", not bad,
                        f"rows per table (all shards) {rows}; S3 copy {names}" + (f"; DIFFER: {bad}" if bad else "")):
            raise Stop("the backup is not proved readable: " + "; ".join(bad), EXIT["backup"])

    # -- the run ------------------------------------------------------------------------------------
    def before_snapshot(self):
        a, b = self.a, self.b
        self.before = {"sig": b.signature(a.frm, a.to), "gens": b.generations(a.frm, a.to)}
        self.cutoff = self.now() - 600
        self.before["outside"] = b.outside_rows(a.frm, a.to, self.cutoff)
        sigs = self.before["sig"]
        self.log(f"before: per replica (rows, distinct offsets, hash) {sigs}; generations {self.before['gens']}")
        if any(r != d for r, d, _ in sigs.values()):
            raise Stop("raw already holds an offset twice in these hours", EXIT["gate"])

    def recheck(self):
        """Connect is gone and nothing inserts: read everything again. A row stored after the first reading would be
        deleted without being in the backup, and could lie below minoff. Nothing is deleted yet: any difference stops."""
        a, b = self.a, self.b
        addrs = b.exporters(a.frm, a.to)
        foreign = foreign_exporters(addrs, a.own_exporters)
        nooff = b.rows_without_offset(a.frm, a.to)
        if foreign or nooff:
            raise Stop(f"after Connect stopped: foreign exporters {foreign}, rows without an offset {nooff}", EXIT["gate"])
        minoff = b.min_offsets(a.frm, a.to)
        k = b.kafka()
        ok, bad = kafka_gate(k["oldest"], minoff, self.retention_h, parse_hour(a.frm), self.now())
        if not ok or not minoff:
            raise Stop("after Connect stopped Kafka no longer holds the range: " + "; ".join(bad or ["no rows"]), EXIT["gate"])
        if minoff != self.minoff:
            self.log(f"first offsets of the hours changed after Connect stopped: {self.minoff} -> {minoff} (the new ones are used)")
        self.minoff = minoff
        now_sums = b.source_checksums(a.frm, a.to)
        diff = {k_: (self.backup_src.get(k_), v) for k_, v in now_sums.items() if self.backup_src.get(k_) != v}
        if not self.add("the sources still equal the backup after Connect stopped", not diff,
                        f"{len(now_sums)} (shard, table) checksums compared" + (f"; DIFFER (backup, now): {diff}" if diff else "")):
            raise Stop("the sources changed between the backup and the stop of Connect: nothing deleted, Connect is "
                       "started again. Run again.", EXIT["gate"])

    def run(self):
        """The real run. Raises Stop; the caller prints the state."""
        a, b = self.a, self.b
        self.state["left"] = ["scale Connect to 0", "plan the group reset", "delete the hours", "raise the generation",
                              "reset the group", "start Connect", "wait for the end offsets", "compare"]
        if not a.no_stop_hours:
            self.state["left"].append("hours around the stop")
        ok, lag = self.lag_state()   # again: the backup proof may have taken half an hour
        if not ok:
            raise Stop(keeper_hit.lag_text(lag, a.lag_ok), EXIT["gate"])
        self.stop_oldest = None if a.no_stop_hours else b.oldest_recent_raw(self.now() - keeper_hit.BEHIND_WINDOW)
        self.stop_ts = self.now()
        self.log("Connect to 0")
        b.scale_connect(0)
        try:
            if not b.wait_connect_gone():
                raise Stop("Connect pods are still there after scale to 0", EXIT["gate"])
            for _ in range(24):
                if b.ingest_running() == 0:
                    break
                self.sleep(5)
            else:
                raise Stop("a sanzu_ingest INSERT is still running on a replica after 2 minutes", EXIT["gate"])
            self.done("scale Connect to 0")
            self.gone_ts = self.now()   # pods gone and no INSERT running: an INSERT cut off can be this late
            self.recheck()
            self.before_snapshot()
            self.plan_reset()
            self.done("plan the group reset")
            self.log("delete the hours from raw and the five targets (mutations_sync = 2)")
            self.deleted = True
            b.delete_hours(a.frm, a.to)
            left = b.rows_left(a.frm, a.to)
            if not self.add("0 rows left in the hours on every replica, in raw and the five targets",
                            all(n == 0 for r in left.values() for n in r.values()), f"{left}"):
                raise Stop("rows are left after the DELETE", EXIT["after_delete"])
            self.done("delete the hours")
            t_raise = self.now()
            rc, out, err = b.raise_generation("replay drill: raw hours deleted")
            if rc != 0 or not out.isdigit():
                raise Stop(f"raise_generation.sh exit {rc}: {err[-300:]}. Do NOT start Connect", EXIT["after_delete"])
            self.new_gen = int(out)
            rc, _, err = b.raise_generation("", check=True)
            if rc != 0:
                raise Stop(f"raise_generation.sh --check exit {rc}: {err[-300:]}. Do NOT start Connect", EXIT["after_delete"])
            gen, usable = b.sink_generation()
            self.log(f"generation {self.new_gen} raised and shown on all replicas; usable from {usable}")
            self.t_raise, self.usable_from = t_raise, usable
            self.done("raise the generation")
            self.reset_group()
            self.done("reset the group")
            self.log(f"Connect back to {self.state['connect_before']}")
            b.scale_connect(self.state["connect_before"])
            self.done("start Connect")
            self.wait_lag()
            self.done("wait for the end offsets")
        except Stop as s:
            if self.deleted and s.code != EXIT["after_delete"]:
                s.code = EXIT["after_delete"]
            raise
        except BaseException as e:
            if self.deleted:
                raise Stop(f"{type(e).__name__}: {e}" if str(e) else type(e).__name__, EXIT["after_delete"]) from e
            raise
        finally:
            if not self.deleted:  # nothing was deleted: leave Connect as it was found
                try:
                    b.scale_connect(self.state["connect_before"])
                except Exception as e:  # noqa: BLE001
                    self.log(f"!! Connect could not be scaled back to {self.state['connect_before']}: {e}")

    def plan_reset(self):
        """BEFORE the delete, Connect at 0: the plan of replay_offsets.sh. Only exit 0 goes on; 3 (the group still has a
        member: a killed Connect leaves one for about a minute) is tried again for a few minutes; 4 means Kafka can no
        longer give the rows back. Nothing is deleted yet, so any stop here puts Connect back."""
        a, b = self.a, self.b
        for _ in range(10):
            rc, out, err = b.replay_offsets("plan", a.frm, a.to)
            if rc != 3:
                break
            self.log(f"replay_offsets.sh plan: exit 3 (a member of the group is still there): {err[-200:]}; trying again")
            self.sleep(20)
        if rc != 0:
            raise Stop(f"replay_offsets.sh plan exit {rc} (4: Kafka cannot give the rows back; 3: the group has a member; "
                       f"5: it could not check): {err[-400:]}. Nothing deleted", EXIT["gate"])
        try:
            rows = parse_replay_table(out)
        except ValueError as e:
            raise Stop(f"replay_offsets.sh plan: {e}", EXIT["gate"])
        bad = check_replay_plan(rows, self.minoff)
        self.add("replay_offsets.sh plan exits 0; every target is at or below the first offset of the hours and never above "
                 "the committed offset", not bad, f"first offsets of the hours {dict(sorted(self.minoff.items()))}; plan {rows}"
                 + (f"; {bad}" if bad else ""))
        if bad:
            raise Stop("the plan of replay_offsets.sh does not fit the rows: " + "; ".join(bad) + ". Nothing deleted", EXIT["gate"])
        self.plan_rows = rows

    def reset_group(self):
        """After the raise: replay_offsets.sh --apply. Exit 6 or anything else but 0 leaves Connect at 0. The group is
        then read back and compared with the script's own targets (partitions outside the range can move back too)."""
        a, b = self.a, self.b
        before = b.kafka()["committed"]
        rc, out, err = b.replay_offsets("apply", a.frm, a.to)
        if rc != 0:
            raise Stop(f"replay_offsets.sh --apply exit {rc}: {err[-300:]}. Do NOT start Connect: the group may be half set "
                       "(6: run it again)", EXIT["after_delete"])
        try:
            rows = parse_replay_table(out)
        except ValueError as e:
            raise Stop(f"replay_offsets.sh --apply: {e}. Do NOT start Connect", EXIT["after_delete"])
        targets = plan_targets(rows)
        if targets != plan_targets(self.plan_rows):
            raise Stop(f"the targets of --apply {targets} differ from those of the plan {plan_targets(self.plan_rows)}. "
                       "Do NOT start Connect", EXIT["after_delete"])
        for _ in range(12):
            committed = b.kafka()["committed"]
            if reset_shown(committed, before, targets):
                break
            self.sleep(5)
        else:
            raise Stop(f"after --apply the group does not hold the script's targets: committed {committed}, targets "
                       f"{targets}, others before {before}. Do NOT start Connect", EXIT["after_delete"])
        self.log(f"group reset to {targets}")

    def wait_lag(self):
        """Until the committed offset of every partition has reached the end offset read when Connect was started: the
        lag may never be 0 while traffic runs."""
        t = self.now()
        k0 = self.b.kafka()
        end = {p: e for p, e in k0["end"].items() if k0["oldest"].get(p, 0) < e}
        self.log(f"waiting until the group has reached {dict(sorted(end.items()))}")
        c = {}
        while self.now() - t < self.a.replay_timeout:
            c = self.b.kafka()["committed"]
            behind = {p: e - c.get(p, -1) for p, e in end.items() if c.get(p, -1) < e}
            self.log(f"   behind the start offsets: {behind or 'none'}")
            if not behind:
                return
            self.sleep(15)
        raise Stop(f"the group did not reach the end offsets of the start in {self.a.replay_timeout}s "
                   f"(committed {c}, wanted {end})", EXIT["after_delete"])

    # -- compare ------------------------------------------------------------------------------------
    def compare(self):
        a, b = self.a, self.b
        self.log("COMPARE")
        after = {"sig": b.signature(a.frm, a.to), "gens": b.generations(a.frm, a.to),
                 "outside": b.outside_rows(a.frm, a.to, self.cutoff)}
        once = all(r == d for r, d, _ in after["sig"].values())
        self.add("the same (partition, offset) set in the hours as before, each once, on every replica",
                 after["sig"] == self.before["sig"] and once, f"before {self.before['sig']}, after {after['sig']}")
        self.add("the rows of the hours carry the new generation (sanzu_unit >> 32)",
                 all(g == [self.new_gen] for g in after["gens"].values()),
                 f"sanzu_unit >> 32 per replica {after['gens']}; before {self.before['gens']}; raised {self.new_gen}")
        self.add("rows outside the hours unchanged (also those read again because of the script's 10 minute margin)",
                 after["outside"] == self.before["outside"],
                 f"before {self.before['outside']}, after {after['outside']}")
        n = b.ingest_finished_between(self.t_raise, self.usable_from)
        self.add("no sanzu_ingest INSERT finished between the raise and usable_from", n == 0,
                 f"{n} finished between {int(self.t_raise)} and {self.usable_from}")
        rc = b.verify_rollups(a.frm, a.to)
        self.add("verify_rollups.sh --helm gives 0", rc == 0, f"exit {rc}")
        ok, detail = b.provenance(a.frm, a.to)
        self.add("provenance.py: 0 missing, 0 duplicates", ok, detail)
        self.caught_up()
        self.done("compare")
        self.stop_hours()
        return all(c[1] for c in self.checks)

    def stop_hours(self):
        """The last step: the hours around the stop of Connect (shared code in keeper_hit.py)."""
        a, b = self.a, self.b
        self.rebuild_needed = False
        if a.no_stop_hours:
            self.log(keeper_hit.skipped_text(a.namespace, a.release, self.stop_ts, self.stop_oldest, self.now(), self.gone_ts))
            self.skipped_stop_hours = True
            return
        status = keeper_hit.stop_hours_step(
            self.stop_ts, self.stop_oldest, self.now, self.sleep, lambda n, args: b.run_script(n, args), self.add,
            self.log, a.namespace, a.release, gone_ts=self.gone_ts,
            doc=b.rollups_doc())
        self.done("hours around the stop")
        self.rebuild_needed = status == "rebuild"

    def caught_up(self):
        """replay_offsets.sh --caught-up is a check of its own, with Connect running: once our wait for the end offsets
        is over and 30 minutes have passed since --to (its margin: a record of the last hour can carry a later Kafka
        time), it must exit 0. If the 30 minutes are not over we wait for them. Test D is its only lab run."""
        a, b = self.a, self.b
        due = parse_hour(a.to) + CAUGHT_UP_MARGIN
        if not a.no_stop_hours:   # one wait, for the later of the two
            due = max(due, keeper_hit.stop_due(self.gone_ts))
        while self.now() < due:
            self.log(f"   --caught-up needs 30 minutes after --to: {int(due - self.now())} s to wait")
            self.sleep(min(60, max(1, due - self.now())))
        rc, out, err = b.replay_offsets("caught_up", a.frm, a.to)
        self.add("replay_offsets.sh --caught-up gives 0 (every partition is past the hours)", rc == 0,
                 f"exit {rc}; {out.strip()[-400:]}" + ("" if rc == 0 else f" {err[-200:]}"))

    # -- state --------------------------------------------------------------------------------------
    def print_state(self, msg):
        self.log(f"STOPPED: {msg}")
        self.log("done: " + (", ".join(self.state["done"]) or "nothing"))
        self.log("left: " + (", ".join(self.state["left"]) or "nothing"))
        self.log(f"backup (S3, stays): {self.state['backup']}; databases drill_{self.stamp} and drill_{self.stamp}_r stay "
                 f"on replica 0 of each shard")
        if self.deleted:
            try:
                n = self.b.connect_replicas()
            except Exception as e:  # noqa: BLE001
                n = None
                self.log(f"(Connect's replica count could not be read: {e})")
            want = self.state["connect_before"]
            cmd = (f"kubectl -n {self.a.namespace} scale deploy/{self.a.connect_deploy} --replicas={want}")
            if n == 0 or (n is None and "start Connect" not in self.state["done"]):
                self.log("Connect IS AT 0 and stays there. Do not start it before a raise has completed "
                         f"(raise_generation.sh --helm --namespace {self.a.namespace} --release {self.a.release} --check), "
                         f"then replay_offsets.sh --helm --namespace {self.a.namespace} --release {self.a.release} --from '{self.a.frm}' "
                         f"(plan, then --apply), then {cmd}. The records are still in Kafka; the deleted rows are also in "
                         "the drill database.")
            else:
                self.log(f"Connect is RUNNING with {n} replica(s): the raise and the group reset were done and it was started; "
                         f"the run stopped at: {', '.join(self.state['left']) or 'nothing'}.")

    def execute(self):
        """-> exit status."""
        a = self.a
        try:
            self.plan()
            self.gates()
            if not a.yes_delete_raw:
                if a.backup_only:
                    self.backup()
                    self.b.drop_drill_databases(self.stamp)
                    self.log(f"backup only: the backup was read back and equals the sources; databases dropped; the S3 "
                             f"copy stays: {self.state['backup']}. Nothing was deleted.")
                    return EXIT["ok"]
                self.log("dry run: the gates passed; nothing was written (no backup, no scale, no delete; gate 5 used "
                         "--check). --backup-only adds the backup proof; the real run needs --yes-delete-raw and "
                         "replay_offsets.sh in --scripts-dir.")
                return EXIT["ok"]
            self.backup()
            self.run()
        except Stop as s:
            self.print_state(str(s))
            return s.code
        ok = self.compare()
        if ok and getattr(self, "rebuild_needed", False):
            self.log(f"everything passed, but a REBUILD IS NEEDED (hours around the stop, above): exit {EXIT['rebuild']}; "
                     f"databases kept; S3 copy {self.state['backup']}")
            return EXIT["rebuild"]
        if ok:
            self.b.drop_drill_databases(self.stamp)
            self.log(f"full pass: drill databases dropped; the S3 copy stays: {self.state['backup']}")
            if getattr(self, "skipped_stop_hours", False):
                self.log("NOTE: the hours around the stop were not checked (--no-stop-hours): see SKIPPED above")
        else:
            self.log(f"a comparison failed: databases kept; S3 copy {self.state['backup']}")
        return EXIT["ok"] if ok else EXIT["compare"]


# ----------------------------------------------------------------------------------------------------------
def install_sigterm():
    """SIGTERM ends the run like Ctrl-C: the finally blocks run (Connect, state, lock). chaos.py does the same."""
    import signal

    def handler(*_):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, handler)
    return handler


def load_chaos():
    spec = importlib.util.spec_from_file_location("chaos", os.path.join(HERE, "chaos.py"))
    chaos = importlib.util.module_from_spec(spec)
    sys.modules["chaos"] = chaos
    spec.loader.exec_module(chaos)
    return chaos


def build_parser(chaos):
    ap = chaos.build_parser(positional=False)
    ap.add_argument("--from", dest="frm", required=True, help="first hour, 'YYYY-MM-DD HH:00' (server time zone)")
    ap.add_argument("--to", required=True, help="end of the range, exclusive, a whole hour that has ended; two hours at most")
    ap.add_argument("--yes-delete-raw", action="store_true", help="the real run: DELETE the hours from raw and five tables")
    ap.add_argument("--own-exporters", default="192.168.1.219", help="comma list of exporter addresses that may be in the hours")
    ap.add_argument("--release", default="sanzu", help="Helm release name (for the sink's scripts)")
    ap.add_argument("--chi", default="", help="ClickHouseInstallation name, if not the release's")
    ap.add_argument("--secret", default="", help="Secret with admin-password, if not <release>-clickhouse-users")
    ap.add_argument("--ch-cluster", default="sanzu", help="ClickHouse cluster name (ON CLUSTER)")
    ap.add_argument("--scripts-dir", default=os.path.join(ROOT, "clickhouse"),
                    help="where raise_generation.sh, verify_rollups.sh and replay_offsets.sh are")
    ap.add_argument("--no-stop-hours", action="store_true",
                    help="skip the last step (the hours around the stop of Connect: --caught-up wait and verify_rollups.sh); "
                         "the summary says so, with the commands to run later")
    ap.add_argument("--lag-ok", type=int, default=keeper_hit.LAG_OK,
                    help="records of lag that count as caught up: the real run does not stop Connect above it")
    ap.add_argument("--backup-only", action="store_true",
                    help="the gates and the backup proof, without a delete (writes drill_<stamp> and an S3 copy)")
    ap.add_argument("--replay-timeout", type=int, default=7200, help="seconds to wait for lag 0 after Connect is back")
    return ap


def missing_scripts(a):
    return [n for n in ("raise_generation.sh", "verify_rollups.sh", "replay_offsets.sh") if not os.access(os.path.join(a.scripts_dir, n), os.X_OK)]


def main(argv=None, make_backend=None, kube=None, now=time.time, sleep=time.sleep):
    chaos = load_chaos()
    install_sigterm()
    ap = build_parser(chaos)
    a = ap.parse_args(argv)
    a.gen = ""
    a.own_exporters = [x for x in a.own_exporters.split(",") if x]
    a.tmpdir = os.environ.get("TMPDIR", "/tmp")
    if a.context and make_backend is None:
        cur = subprocess.run(["kubectl", "config", "current-context"], capture_output=True, text=True).stdout.strip()
        why = keeper_hit.context_refusal(a.context, cur)
        if why:
            print(f"REFUSED: {why}", file=sys.stderr)
            return EXIT["refused"]
    miss = missing_scripts(a)
    a.scripts_missing = miss
    errs = check_args(a, miss, now())
    if errs:
        print("REFUSED: " + "\n         ".join(errs), file=sys.stderr)
        return EXIT["refused"]
    if miss:
        print(f"note (dry run): {', '.join(miss)} not found in {a.scripts_dir}: gates 3 and 5 and the compare cannot run "
              f"here; the real run refuses to start without them", file=sys.stderr)
    log = chaos.log
    os.makedirs(a.results, exist_ok=True)
    kube = kube or chaos.Cluster(a).k
    lock = keeper_hit.TestLock(kube, a.namespace, f"replay_drill.py pid {os.getpid()}")
    try:
        lock.acquire()
    except (keeper_hit.LockBusy, chaos.RunError) as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return EXIT["refused"]
    mode = "drill" if a.yes_delete_raw else "dry-run"
    prefix = os.path.join(a.results, f"k8s-replay-drill-{chaos.stamp()}-{mode}")
    d = None
    try:
        b = make_backend(a) if make_backend else Backend(a, chaos)
        d = Drill(a, b, log, now, sleep)
        log(f"===== replay drill ({mode}) {a.frm} .. {a.to} =====")
        if a.yes_delete_raw and not a.no_stop_hours:
            for l in keeper_hit.stop_hours_announcement(now(), 1800):   # a guess: the backup proof comes first
                log(l)
        try:
            rc = d.execute()
        except (chaos.RunError, KeyboardInterrupt) as e:
            d.print_state(f"the run failed: {e}")
            rc = EXIT["after_delete"] if d.deleted else EXIT["refused"]
    except (chaos.RunError, OSError) as e:
        print(f"RUN FAILED before anything was changed: {e}", file=sys.stderr)
        rc = EXIT["refused"]
    finally:
        lock.release()
    log("")
    log("RESULTS " + mode)
    for n, ok, _ in (d.checks if d else []):
        log(f"  {'PASS' if ok else 'FAIL'}  {n}")
    log(f"exit {rc}")
    if make_backend is None and d:
        with open(prefix + ".txt", "w") as f:
            f.write("\n".join(chaos.REPORT.lines) + "\n")
        with open(prefix + ".json", "w") as f:
            json.dump({"mode": mode, "exit": rc, "state": d.state,
                       "checks": [{"name": n, "ok": ok, "detail": x} for n, ok, x in d.checks]}, f, indent=1, default=str)
    return rc


if __name__ == "__main__":
    sys.exit(main())
