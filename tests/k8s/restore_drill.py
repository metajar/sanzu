#!/usr/bin/env python3
"""Disaster-recovery drill for the rollups of a live Sanzu cluster: backup, TRUNCATE + RESTORE, rebuild from raw, audit.

Usage:
  tests/k8s/restore-drill.sh                       # --dry-run: the plan and the READ-ONLY checks only (default)
  tests/k8s/restore-drill.sh --yes-destroy-rollups # the real drill: TRUNCATEs and restores flows_5m_local/flows_1h_local

Without --yes-destroy-rollups nothing is written: no backup job, no scale-down, no TRUNCATE. It prints the plan,
checks that the procedures exist and fit this cluster (the backup CronJob; the rebuild block of docs/rollups.md
produces exactly the columns of flows_5m_local and flows_1h_local), then runs the audit on the live system:
rollups = raw for every complete bucket on every replica, provenance 0 missing / 0 duplicates, no waiting claims,
ingestion advancing.

The real drill (--yes-destroy-rollups), in this order, following deploy/helm/README.md "Backups / Real restore" and
docs/rollups.md "Rebuild a rollup from raw" (no invented procedure):
  1. run the backup CronJob on demand (kubectl create job --from=cronjob/...) and wait for it;
  2. record flow counts per 5-minute and per hour bucket for flows_5m, flows_1h and raw, on every replica;
  3. scale Connect to 0 (Kafka keeps the traffic; docs/rollups.md: "nothing is writing into the range"), then
     TRUNCATE TABLE sanzu.flows_5m_local / flows_1h_local ON CLUSTER ... SYNC and RESTORE them FROM S3(sanzu_backup, ...);
  4. close the gap: buckets newer than the backup are missing from the restored rollups, so rebuild whole hours
     (the hour of the backup up to the hour of now) from raw with the rebuild block of docs/rollups.md, for flows_5m
     and flows_1h, on one replica per shard after SYSTEM SYNC REPLICA;
  5. raise the sink's generation (clickhouse/raise_generation.sh): rollup rows of days that Connect writes were deleted,
     and the rebuilt hours had not ended, so the rule for a rebuild without a raise does not hold. Only if it ends with 0,
     scale Connect back to its replica count. From the TRUNCATE on this is also the order after a failure; if the
     raise fails, Connect stays at 0 and the commands to run are printed;
  6. Connect holds for 15 minutes after the raise; wait for that and the backlog, then check: restored
     buckets equal what they were before, rollups = raw for every complete bucket on every replica, provenance 0/0,
     no "claim is waiting", ingestion advancing.
flows_1m (7-day TTL) is not in the backup and is not touched. Raw is not touched and is not in the backup.
Exit status: 0 every check passed, 1 a check failed, 2 the drill itself failed (the state is printed).
Results: docs/benchmarks/results/k8s-restore-drill-<UTC time>-{dry-run,drill}.{txt,json}
"""
import calendar
import importlib.util
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
_spec = importlib.util.spec_from_file_location("chaos", os.path.join(HERE, "chaos.py"))
chaos = importlib.util.module_from_spec(_spec)
sys.modules["chaos"] = chaos
_spec.loader.exec_module(chaos)
log, now, ts, RunError = chaos.log, chaos.now, chaos.ts, chaos.RunError

TABLES = {  # rollup -> (period seconds, server function of its bucket)
    "flows_5m": (300, "toStartOfFiveMinute"),
    "flows_1h": (3600, "toStartOfHour"),
}
RAISE = os.path.join(ROOT, "clickhouse", "raise_generation.sh")
RAISE_HOLD = 900  # its default --wait-minutes: Connect inserts nothing for so long


def rebuild_blocks():
    """The rebuild block of docs/rollups.md, once per backed-up rollup: (delete statement, select text, insert head)."""
    text = open(os.path.join(ROOT, "docs", "rollups.md")).read()
    m = re.search(r"<!-- rebuild-sql[^>]*-->\s*```sql\n(.*?)```", text, re.S)
    if not m:
        raise RunError("the rebuild-sql block of docs/rollups.md was not found: the supported procedure moved")
    block = m.group(1)
    out = {}
    for t, (_, fn) in TABLES.items():
        b = block.replace("flows_1m_local", f"{t}_local").replace("toStartOfMinute(", f"{fn}(")
        sel = b[b.index("SELECT"):].rstrip().rstrip(";")
        out[t] = {"sql": b, "select": sel}
    return out


def after_raise(line):
    """Is this WARN the hold that every raise causes (reason generation), and not a fault?"""
    return re.search(r"""\breason["']?[=:]\s*["']?generation\b""", line) is not None


class Drill:
    def __init__(self, a):
        self.a = a
        self.lab = chaos.Lab(a)
        self.cl = self.lab.cl
        self.checks = []
        self.info = {}
        self.t0 = now()
        self.scaled_down = False
        self.raise_due = False   # rollup rows were deleted and the generation not raised yet
        self.raised_at = None

    def add(self, name, ok, detail):
        self.checks.append((name, bool(ok), detail))
        log(f"  {'PASS' if ok else 'FAIL'}  {name}")
        log(f"        {detail}")

    # -- clickhouse helpers ------------------------------------------------------------------------
    def pod(self, shard, replica):
        return f"chi-sanzu-sanzu-{shard}-{replica}-0" if not self.a.ch_pod_format else \
            self.a.ch_pod_format.format(shard=shard, replica=replica)

    def ch(self, pod, sql, params=None, timeout=600):
        args = ["-n", self.cl.ns, "exec", pod, "-c", "clickhouse", "--", "clickhouse-client", "--format", "TSV"]
        for k, v in (params or {}).items():
            args.append(f"--param_{k}={v}")
        args += ["--multiquery", "-q", sql]
        out = self.cl.k(*args, timeout=timeout)
        return [line.split("\t") for line in out.splitlines() if line]

    def admin(self, pod, sql, params=None, timeout=3600):
        """sanzu_admin without the password in any argv: it is the first stdin line, read by sh into the environment."""
        import base64
        pw = base64.b64decode(self.cl.k("-n", self.cl.ns, "get", "secret", self.a.users_secret, "-o",
                                        "jsonpath={.data.admin-password}").strip()).decode()
        cmd = ["-n", self.cl.ns, "exec", "-i", pod, "-c", "clickhouse", "--", "sh", "-c",
               'read -r CLICKHOUSE_PASSWORD; export CLICKHOUSE_PASSWORD; exec clickhouse-client --user sanzu_admin '
               '--multiquery ' + " ".join(f"--param_{k}='{v}'" for k, v in (params or {}).items())]
        return self.cl.k(*cmd, timeout=timeout, input=pw + "\n" + sql + "\n")

    # -- facts -------------------------------------------------------------------------------------
    def replicas(self):
        ready = self.lab.ch_ready_pods()
        if len(ready) != self.lab.expected_replicas:
            raise RunError(f"ClickHouse pods ready: {sorted(ready)}; expected {self.lab.expected_replicas}")
        return ready  # (shard, replica) -> pod

    def buckets(self):
        """Per replica: rollup counts and raw counts per bucket, for flows_5m and flows_1h."""
        snap = {"time": now(), "replicas": {}}
        for (s, r), pod in sorted(self.replicas().items()):
            d = {}
            for t, (_, fn) in TABLES.items():
                d[t] = {int(b): int(c) for b, c in self.ch(
                    pod, f"SELECT toUnixTimestamp(time_received), sum(flow_count) FROM sanzu.{t}_local "
                         f"GROUP BY time_received")}
                d[t + "_raw"] = {int(b): int(c) for b, c in self.ch(
                    pod, f"SELECT toUnixTimestamp({fn}(time_received)), count() FROM sanzu.flows_local GROUP BY 1")}
            snap["replicas"][f"{s}-{r}"] = d
        return snap

    def compare_raw(self, snap, cutoff):
        """Every complete bucket (end <= cutoff) of every replica: rollup == raw. The oldest raw bucket may be
        cut by the raw TTL, so it is left out; buckets before the raw table starts have nothing to compare to."""
        bad, n = [], 0
        for rep, d in snap["replicas"].items():
            for t, (period, _) in TABLES.items():
                raw, roll = d[t + "_raw"], d[t]
                if not raw:
                    continue
                first = min(raw) + period
                for b in sorted(set(raw) | set(roll)):
                    if b < first or b + period > cutoff:
                        continue
                    n += 1
                    if raw.get(b, 0) != roll.get(b, 0):
                        bad.append(f"{rep} {t} {chaos.stamp(b)}: rollup {roll.get(b, 0)} raw {raw.get(b, 0)}")
        return n, bad

    def compare_before(self, pre, post, cutoff):
        """Buckets complete at the backup: the restored rollup must hold what it held before the TRUNCATE."""
        bad, n = [], 0
        for rep, d in pre["replicas"].items():
            for t, (period, _) in TABLES.items():
                for b, c in d[t].items():
                    if b + period > cutoff:
                        continue
                    n += 1
                    got = post["replicas"][rep][t].get(b, 0)
                    if got != c:
                        bad.append(f"{rep} {t} {chaos.stamp(b)}: before {c} after {got}")
        return n, bad

    def kafka_and_raw(self):
        k = self.lab.kafka.read()
        pod = self.replicas()[min(self.replicas())]
        raw = int(self.ch(pod, "SELECT count() FROM sanzu.flows")[0][0])
        return k, raw

    # -- audits ------------------------------------------------------------------------------------
    def audit(self, label, pre=None, cutoff_before=None, cutoff_now=None):
        log(f"AUDIT ({label})")
        post = self.buckets()
        n, bad = self.compare_raw(post, cutoff_now)
        self.add("rollups = raw for every complete bucket on every replica", n > 0 and not bad,
                 f"{n} (replica, rollup, bucket) cells compared up to {chaos.stamp(cutoff_now)}; "
                 f"{len(bad)} differ: {bad[:6]}")
        if pre is not None:
            n2, bad2 = self.compare_before(pre, post, cutoff_before)
            self.add("restored buckets hold what they held before the TRUNCATE", n2 > 0 and not bad2,
                     f"{n2} cells compared up to {chaos.stamp(cutoff_before)}; {len(bad2)} differ: {bad2[:6]}")
        k = self.lab.kafka.read()
        prov = chaos.run_provenance(self.lab, {"time": self.t0 - 1800}, now(), k["committed"])
        self.add("provenance.py: 0 duplicates, 0 missing, 0 unexplained", prov.get("ok", False),
                 prov.get("detail", ""))
        rs = self.lab.replica_state()
        self.add("replication: no read-only replica, queues empty",
                 len(rs) == self.lab.expected_replicas and
                 all(not v.get("error") and not v["readonly"] and v["queue"] == 0 for v in rs.values()), f"{rs}")
        self.ingestion_advancing()
        return post

    def ingestion_advancing(self):
        k0, raw0 = self.kafka_and_raw()
        time.sleep(self.a.advance_wait)
        k1, raw1 = self.kafka_and_raw()
        produced = k1["total"] - k0["total"]
        committed = sum(max(0, v) for v in k1["committed"].values()) - sum(max(0, v) for v in k0["committed"].values())
        self.add("ingestion advancing", produced > 0 and committed > 0 and raw1 > raw0,
                 f"in {self.a.advance_wait}s: Kafka +{produced}, committed +{committed}, raw rows +{raw1 - raw0} "
                 f"(lag now {sum(max(0, v) for v in k1['pending'].values())}); needs the traffic generators running")

    def claims(self, logs):
        waits = []
        for f in logs:
            with open(f, errors="replace") as fh:
                waits += [l.strip() for l in fh if "claim is waiting" in l and not (self.raised_at and after_raise(l))]
        blocked = self.cl.prom("max(sanzu_sink_partition_blocked_seconds)")
        bv = float(blocked[0]["value"][1]) if blocked else 0.0
        self.add("no waiting claims", not waits and bv == 0,
                 f"{len(waits)} 'claim is waiting' lines in the Connect logs of the drill; "
                 f"sanzu_sink_partition_blocked_seconds max {bv}" + (f": {waits[:2]}" if waits else ""))

    # -- preflight (read only) ---------------------------------------------------------------------
    def preflight(self):
        self.lab.preflight()
        cj = self.cl.jget("-n", self.cl.ns, "get", "cronjob", self.a.backup_cronjob)
        env = {e["name"]: e.get("value") for c in cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"]
               for e in c.get("env", [])}
        self.cluster = self.a.ch_cluster or env.get("CLUSTER")
        if not self.cluster:
            raise RunError("ClickHouse cluster name unknown: pass --ch-cluster")
        self.info["backup_cronjob"] = self.a.backup_cronjob
        self.info["clickhouse_cluster"] = self.cluster
        hpa = self.cl.jget("-n", self.cl.ns, "get", "hpa")["items"]
        deploy = self.cl.jget("-n", self.cl.ns, "get", "deploy", self.a.connect_deploy)
        self.connect_replicas = deploy["spec"]["replicas"]
        self.add("backup CronJob exists, Connect has no autoscaler", not hpa,
                 f"cronjob {self.a.backup_cronjob} schedule {cj['spec']['schedule']}; ClickHouse cluster {self.cluster}; "
                 f"Connect replicas {self.connect_replicas}; HPAs {[h['metadata']['name'] for h in hpa]}")
        # the supported rebuild block must yield exactly the columns of each rollup
        pod = self.replicas()[min(self.replicas())]
        blocks = rebuild_blocks()
        for t, b in blocks.items():
            want = [r[0] for r in self.ch(pod, f"SELECT name FROM system.columns WHERE database = 'sanzu' AND "
                                               f"table = '{t}_local' ORDER BY position")]
            got = [r[0] for r in self.ch(pod, "DESCRIBE (" + b["select"] + ")",
                                         params={"from": "2026-01-01 00:00:00", "to": "2026-01-01 01:00:00"})]
            self.add(f"docs/rollups.md rebuild block fits {t}_local", want == got,
                     f"{len(got)} columns from the block, {len(want)} in the table" +
                     ("" if want == got else f"; differ: {set(want) ^ set(got)}"))
        self.blocks = blocks

    def plan(self):
        log("PLAN" + (" (dry run: only the read-only checks below run)" if self.a.dry_run else ""))
        steps = [
            f"1. kubectl create job --from=cronjob/{self.a.backup_cronjob}, wait up to {self.a.backup_timeout}s, take the backup id from its log",
            "2. record flows_5m / flows_1h / raw counts per bucket on every replica",
            f"3. kubectl scale deploy/{self.a.connect_deploy} --replicas=0; TRUNCATE TABLE sanzu.flows_5m_local, flows_1h_local ON CLUSTER '{getattr(self, 'cluster', '?')}' SYNC; "
            "RESTORE TABLE ... FROM S3(sanzu_backup, '<backup id>/')",
            "4. rebuild whole hours (hour of the backup .. hour of now) of flows_5m and flows_1h from raw: docs/rollups.md rebuild block, "
            "on one replica per shard after SYSTEM SYNC REPLICA sanzu.flows_local",
            f"5. clickhouse/raise_generation.sh --helm --namespace {self.a.namespace} --release {self.a.release} (Connect stays at 0 if it fails)",
            f"6. kubectl scale deploy/{self.a.connect_deploy} --replicas=<original>, wait {RAISE_HOLD // 60} minutes (the hold after a raise) and for the backlog, audit (rollups = raw, restored buckets unchanged, provenance, claims, ingestion)",
        ]
        for s in steps:
            log("  " + s)

    # -- the destructive part ----------------------------------------------------------------------
    def drill(self, streamer):
        a, cl = self.a, self.cl
        # 1. backup
        job = f"restore-drill-{chaos.stamp().lower()}"
        t_backup = now()
        log(f"1. backup: create job {job}")
        cl.k("-n", cl.ns, "create", "job", job, f"--from=cronjob/{a.backup_cronjob}")
        cl.k("-n", cl.ns, "wait", "--for=condition=complete", f"job/{job}", f"--timeout={a.backup_timeout}s",
             timeout=a.backup_timeout + 30)
        jlog = cl.k("-n", cl.ns, "logs", f"job/{job}")
        m = re.search(r"-> sanzu_backup/(\d{8}T\d{6}Z)/", jlog)
        if not m or "BACKUP_CREATED" not in jlog:
            raise RunError(f"the backup job's log has no BACKUP_CREATED / backup id:\n{jlog[-600:]}")
        backup_id = m.group(1)
        t_bk = calendar.timegm(time.strptime(backup_id, "%Y%m%dT%H%M%SZ"))
        self.info.update({"backup_job": job, "backup_id": backup_id, "backup_start_epoch": t_bk})
        log(f"   backup {backup_id} created (job log: {jlog.strip().splitlines()[-2:]})")
        # 2. counts
        log("2. counts per bucket (before)")
        pre = self.buckets()
        cutoff_bk = t_bk - a.margin
        n, bad = self.compare_raw(pre, cutoff_bk)
        self.add("before: rollups = raw for every complete bucket", n > 0 and not bad,
                 f"{n} cells, {len(bad)} differ: {bad[:6]}")
        if bad:
            raise RunError("the rollups already differ from raw before the drill: stop here (docs/rollups.md reconciliation)")
        # 3. stop writers, truncate, restore
        log(f"3. scale {a.connect_deploy} to 0, TRUNCATE + RESTORE")
        cl.k("-n", cl.ns, "scale", f"deploy/{a.connect_deploy}", "--replicas=0")
        self.scaled_down = True
        self.wait_no_connect()
        self.wait_queues()
        sql = (f"TRUNCATE TABLE sanzu.flows_5m_local ON CLUSTER '{self.cluster}' SYNC;\n"
               f"TRUNCATE TABLE sanzu.flows_1h_local ON CLUSTER '{self.cluster}' SYNC;\n"
               f"RESTORE TABLE sanzu.flows_5m_local, TABLE sanzu.flows_1h_local ON CLUSTER '{self.cluster}' "
               f"FROM S3(sanzu_backup, '{backup_id}/')")
        t_trunc = now()
        self.raise_due = True  # before the first delete: also if the TRUNCATE fails half-way
        out = self.admin(self.replicas()[(0, 0)], sql)
        log(f"   TRUNCATE + RESTORE done in {now() - t_trunc:.0f}s: {out.strip()[:300]}")
        self.wait_queues()
        mid = self.buckets()
        n, bad = self.compare_before(pre, mid, cutoff_bk)
        self.add("after RESTORE: buckets complete at the backup are back", n > 0 and not bad,
                 f"{n} cells, {len(bad)} differ: {bad[:6]}")
        # 4. rebuild the gap from raw
        hour = lambda t: t - t % 3600
        t_from, t_to = hour(t_bk), hour(int(now())) + 3600
        log(f"4. rebuild {chaos.stamp(t_from)} .. {chaos.stamp(t_to)} (whole hours) of flows_5m and flows_1h from raw")
        params = {"from": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t_from)),
                  "to": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t_to))}
        for (s, r), pod in sorted(self.replicas().items()):
            if r != 0:
                continue
            self.ch(pod, "SYSTEM SYNC REPLICA sanzu.flows_local", timeout=900)
            for t, b in self.blocks.items():
                self.admin(pod, b["sql"], params=params)
                log(f"   rebuilt sanzu.{t}_local on {pod}")
        self.wait_queues()
        # 5. raise, resume
        log(f"5. raise the generation, scale {a.connect_deploy} back to {self.connect_replicas}")
        self.resume_connect()
        self.wait_backlog()
        cutoff_now = int(now()) - a.margin
        post = self.audit("after the drill", pre=pre, cutoff_before=cutoff_bk, cutoff_now=cutoff_now)
        self.info.update({"before": {"cells": sum(len(d[t]) for d in pre["replicas"].values() for t in TABLES)},
                          "rebuild_range": params})
        return post

    def wait_no_connect(self):
        t = now()
        while now() - t < 300:
            if not self.cl.pods(self.a.connect_selector):
                return
            time.sleep(3)
        raise RunError("Connect pods still present 300s after scale to 0")

    def wait_queues(self):
        t = now()
        while now() - t < 900:
            rs = self.lab.replica_state()
            if len(rs) == self.lab.expected_replicas and all(not v.get("error") and v["queue"] == 0 for v in rs.values()):
                return
            time.sleep(5)
        raise RunError("replication queues did not empty in 900s")

    def raise_command(self):
        a = self.a
        return [RAISE, "--helm", "--namespace", a.namespace, "--release", a.release, "--secret", a.users_secret,
                "--reason", "restore drill: flows_5m and flows_1h truncated, restored and rebuilt"]

    def raise_generation(self):
        """The script uses kubectl's current context: for --context it gets a kubeconfig of its own, removed afterwards."""
        env, cfg = dict(os.environ), None
        try:
            if self.a.context:
                fd, cfg = tempfile.mkstemp(prefix="restore-drill-", dir=self.a.tmpdir)  # mode 0600
                with os.fdopen(fd, "w") as f:
                    f.write(chaos.run(["kubectl", "--context", self.a.context, "config", "view", "--raw", "--minify", "--flatten"]))
                env["KUBECONFIG"] = cfg
            p = subprocess.run(self.raise_command(), capture_output=True, text=True, env=env, timeout=600)
        finally:
            if cfg:
                os.unlink(cfg)
        if p.returncode != 0:
            raise RunError(f"raise_generation.sh ended with {p.returncode}: {p.stderr.strip()[-600:]}")
        self.raise_due, self.raised_at = False, now()
        self.info["generation"] = p.stdout.strip()
        log(f"   generation {p.stdout.strip()}: Connect holds for {RAISE_HOLD // 60} minutes")

    def resume_connect(self):
        """Never starts Connect while a raise is due and has not been made: raises RunError instead."""
        if getattr(self, "scaled_down", False):
            if self.raise_due:
                self.wait_no_connect()
                self.raise_generation()
            self.cl.k("-n", self.cl.ns, "scale", f"deploy/{self.a.connect_deploy}", f"--replicas={self.connect_replicas}")
            self.scaled_down = False
            log(f"Connect scaled to {self.connect_replicas}")

    def wait_backlog(self):
        t = now()
        hold = int(max(0, self.raised_at + RAISE_HOLD - t)) if self.raised_at else 0
        self.cl.k("-n", self.cl.ns, "rollout", "status", f"deploy/{self.a.connect_deploy}", f"--timeout={hold + 600}s",
                  timeout=hold + 630)
        while now() - t < hold + self.a.settle_timeout:
            k = self.lab.kafka.read()
            lag = sum(max(0, v) for v in k["pending"].values())
            log(f"   backlog: lag {lag} records")
            if lag <= self.a.lag_ok:
                return
            time.sleep(10)
        raise RunError(f"Connect did not catch up in {hold + self.a.settle_timeout:.0f}s")


def main():
    ap = chaos.build_parser(positional=False)
    ap.add_argument("--dry-run", action="store_true", help="default: the plan and the read-only checks only")
    ap.add_argument("--yes-destroy-rollups", action="store_true",
                    help="run the real drill: TRUNCATE + RESTORE of flows_5m_local / flows_1h_local")
    ap.add_argument("--release", default="sanzu", help="Helm release, for clickhouse/raise_generation.sh")
    ap.add_argument("--backup-cronjob", default="sanzu-clickhouse-backup")
    ap.add_argument("--backup-timeout", type=int, default=900)
    ap.add_argument("--ch-cluster", default="", help="ClickHouse cluster name (default: from the backup CronJob)")
    ap.add_argument("--ch-pod-format", default="", help="e.g. chi-x-y-{shard}-{replica}-0 if the CHI is not 'sanzu'")
    ap.add_argument("--margin", type=int, default=300, help="seconds before a bucket's end that count as late rows")
    ap.add_argument("--advance-wait", type=int, default=60, help="seconds to watch that ingestion advances")
    ap.add_argument("--lag-ok", type=int, default=3000, help="records of lag that count as caught up")
    a = ap.parse_args()
    a.gen = ""
    a.dry_run = not a.yes_destroy_rollups
    a.tmpdir = os.environ.get("TMPDIR", "/tmp")
    os.makedirs(a.results, exist_ok=True)
    mode = "dry-run" if a.dry_run else "drill"
    prefix = os.path.join(a.results, f"k8s-restore-drill-{chaos.stamp()}-{mode}")
    d = Drill(a)
    streamer = None
    rc = 0
    try:
        log(f"===== restore drill ({mode}) =====")
        streamer = chaos.LogStreamer(d.cl, prefix + "-connect", a.connect_selector)
        streamer.start()
        d.preflight()
        d.plan()
        if a.dry_run:
            cutoff = int(now()) - a.margin
            d.audit("dry run: the live system, read only", cutoff_now=cutoff)
        else:
            d.drill(streamer)
        logs = streamer.stop()
        streamer = None
        d.claims(logs)
    except (RunError, KeyboardInterrupt) as e:
        log(f"DRILL FAILED: {e}")
        rc = 2
    finally:
        try:
            d.resume_connect()  # never leave Connect scaled down, unless the raise fails
        except Exception as e:
            if d.raise_due:
                log(f"!! Connect stays at 0: the generation must be raised first, and it was not. Run: {shlex.join(d.raise_command())}")
                log("!! and only when that ends with status 0, the next command.")
            log(f"!! could not scale Connect back: {e}: run kubectl -n {a.namespace} scale deploy/{a.connect_deploy} --replicas={getattr(d, 'connect_replicas', '?')}")
            rc = 2
        if streamer:
            streamer.stop()
    log("")
    log("RESULTS " + mode)
    for n, ok, detail in d.checks:
        log(f"  {'PASS' if ok else 'FAIL'}  {n}")
    if rc == 0 and not all(ok for _, ok, _ in d.checks):
        rc = 1
    with open(prefix + ".txt", "w") as f:
        f.write("\n".join(chaos.REPORT.lines) + "\n")
    with open(prefix + ".json", "w") as f:
        json.dump({"mode": mode, "info": d.info, "exit": rc,
                   "checks": [{"name": n, "ok": ok, "detail": x} for n, ok, x in d.checks]}, f, indent=1, default=str)
    log(f"exit {rc}; results: {os.path.relpath(prefix, ROOT)}.txt/.json")
    return rc


if __name__ == "__main__":
    sys.exit(main())
