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
  Before that, in the preflight and again directly before step 3: the group's lag at or below --lag-ok (within 60 s);
  and, unless --no-stop-hours, docs/rollups.md has the sketch-rebuild-sql block (the dry run only says so).
  3. scale Connect to 0 (Kafka keeps the traffic; docs/rollups.md: "nothing is writing into the range"), then
     TRUNCATE TABLE sanzu.flows_5m_local / flows_1h_local ON CLUSTER ... SYNC and RESTORE them FROM S3(sanzu_backup, ...);
  4. close the gap: buckets newer than the backup are missing from the restored rollups, so rebuild whole hours
     (the hour of the backup up to the hour of now) from raw with the rebuild block of docs/rollups.md, for flows_5m
     and flows_1h, on one replica per shard after SYSTEM SYNC REPLICA;
  4b. RAISE THE GENERATION of the exactly-once sink: clickhouse/raise_generation.sh --helm --namespace NS --release R
     --reason "rollup restore drill", with the default wait (15 minutes: Connect, once started, holds until the new
     generation is usable). The script is the sink's (clickhouse/raise_generation.sh, --scripts-dir); if it is not in the
     tree the real drill REFUSES TO START, and the dry run says so and goes on. It prints the new generation (stored in the
     result) and --check must pass. If the raise fails Connect is NOT started: it stays at 0 and the script prints the
     commands to repair and go on (exit 2);
  5. scale Connect back to its replica count (always, also on failure, EXCEPT after a failed raise), wait for the backlog
     (the 15-minute hold included), then check: restored
     buckets equal what they were before, rollups = raw for every complete bucket on every replica, provenance 0/0,
     no "claim is waiting", ingestion advancing.
  6. last step (unless --no-stop-hours): the hours around the stop of Connect (the hour before it up to the end of its
     hour; earlier if Connect was behind; never before 6 days ago): wait until the hour of the stop has ended + 30 minutes,
     replay_offsets.sh --caught-up until 0 (20 more minutes at most), then verify_rollups.sh for them. A rollup below raw
     is "rebuild needed": named, commands printed, nothing rebuilt here, exit 3. A rollup above raw fails the drill.
     The real drill needs replay_offsets.sh and verify_rollups.sh in --scripts-dir (else it refuses to start) unless
     --no-stop-hours; the expected end is printed at the start: start so that the stop falls at about minute 40.
flows_1m (7-day TTL) is not in the backup and is not touched. Raw is not touched and is not in the backup.
"claim is waiting" lines from the start of Connect until 5 minutes after the hold are expected (the sink holds until the
raised generation is usable) and are counted apart; later ones fail the check.
Exit status: 0 every check passed, 1 a check failed, 3 every check passed but a rebuild is needed (hours around the stop),
2 the drill itself failed (the state is printed) or another run holds
the lock ConfigMap sanzu-test-lock (shared with chaos.py and replay_drill.py).
Results: docs/benchmarks/results/k8s-restore-drill-<UTC time>-{dry-run,drill}.{txt,json}
"""
import calendar
import importlib.util
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)  # python3 -I does not add the script directory
import keeper_hit  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(HERE))
_spec = importlib.util.spec_from_file_location("chaos", os.path.join(HERE, "chaos.py"))
chaos = importlib.util.module_from_spec(_spec)
sys.modules["chaos"] = chaos
_spec.loader.exec_module(chaos)
log, now, ts, RunError = chaos.log, chaos.now, chaos.ts, chaos.RunError

RAISE_WAIT_MIN = 15   # raise_generation.sh --wait-minutes default: Connect holds this long after the raise
RAISE_SCRIPT = "raise_generation.sh"

TABLES = {  # rollup -> (period seconds, server function of its bucket)
    "flows_5m": (300, "toStartOfFiveMinute"),
    "flows_1h": (3600, "toStartOfHour"),
}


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


class Drill:
    def __init__(self, a):
        self.a = a
        self.lab = chaos.Lab(a)
        self.cl = self.lab.cl
        self.checks = []
        self.info = {}
        self.t0 = now()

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

    # -- the generation raise (step 4b) -----------------------------------------------------------
    def raise_script(self):
        return os.path.join(self.a.scripts_dir, RAISE_SCRIPT)

    def raise_args(self, check=False):
        args = [self.raise_script(), "--helm", "--namespace", self.cl.ns, "--release", self.a.release]
        if self.a.chi:
            args += ["--chi", self.a.chi]
        if self.a.secret:
            args += ["--secret", self.a.secret]
        return args + (["--check"] if check else ["--reason", "rollup restore drill"])

    def run_script(self, name, args, run=subprocess.run):
        """A script of the sink in --scripts-dir with the usual arguments. -> (rc, stdout, stderr)."""
        cmd = [os.path.join(self.a.scripts_dir, name), "--helm", "--namespace", self.cl.ns, "--release", self.a.release]
        if self.a.chi:
            cmd += ["--chi", self.a.chi]
        if self.a.secret:
            cmd += ["--secret", self.a.secret]
        p = run(cmd + args, capture_output=True, text=True, timeout=7200)
        return p.returncode, p.stdout.strip(), p.stderr.strip()

    def oldest_recent_raw(self, since):
        """Epoch of time_received of the oldest raw row in a part written since `since` (Connect behind), over the shards;
        None if there is none. Only inserted parts count (level = 0), not merged ones: a row that a merge has already
        rewritten is not seen, so this can under-read. Read before the stop."""
        best = None
        for (shard, replica), pod in sorted(self.lab.ch_ready_pods().items()):
            if replica != min(r for (sh, r) in self.lab.ch_ready_pods() if sh == shard):
                continue
            r = self.ch(pod, "SELECT count(), toUnixTimestamp(min(time_received)) FROM sanzu.flows_local WHERE _part IN "
                             "(SELECT name FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active AND level = 0 "
                             f"AND modification_time >= toDateTime({int(since)}))")[0]
            if int(r[0]) > 0:
                best = int(r[1]) if best is None else min(best, int(r[1]))
        return best

    def stop_hours(self):
        """The last step (shared code in keeper_hit.py): the hours around the stop of Connect."""
        a = self.a
        self.rebuild_needed = False
        if a.no_stop_hours:
            self.skipped = keeper_hit.skipped_text(self.cl.ns, a.release, self.stop_ts, self.stop_oldest, now(), getattr(self, "gone_ts", None))
            log(self.skipped)
            self.info["stop_hours"] = "skipped (--no-stop-hours)"
            return
        status = keeper_hit.stop_hours_step(self.stop_ts, self.stop_oldest, now, time.sleep, self.run_script, self.add,
                                            log, self.cl.ns, a.release,
                                            gone_ts=getattr(self, "gone_ts", None), doc=self.rollups_doc())
        self.rebuild_needed = status == "rebuild"
        self.info["stop_hours"] = status

    def raise_generation(self, run=subprocess.run):
        """Step 4b. Connect is at 0 and the rollups are rebuilt. On any failure Connect must not start:
        self.hold_connect is set before the script runs and cleared only when the raise and --check succeeded."""
        self.hold_connect = True
        self.step = "4b raise the generation"
        t = now()
        p = run(self.raise_args(), capture_output=True, text=True, timeout=3600)
        if p.returncode != 0 or not p.stdout.strip().isdigit():
            raise RunError(f"raise_generation.sh exit {p.returncode}: {p.stderr.strip()[-400:]}")
        self.info["raised_generation"] = int(p.stdout.strip())
        self.info["raise_time"] = t
        c = run(self.raise_args(check=True), capture_output=True, text=True, timeout=1800)
        if c.returncode != 0:
            raise RunError(f"raise_generation.sh --check exit {c.returncode}: {c.stderr.strip()[-400:]}")
        self.hold_connect = False
        self.add("generation raised and shown on every replica", True,
                 f"generation {self.info['raised_generation']}, default wait {RAISE_WAIT_MIN} min; --check passed")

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
        """After a raise the sink holds until the generation is usable: lines up to 5 min after that are expected."""
        waits, late = [], []
        until = (self.info["raise_time"] + RAISE_WAIT_MIN * 60 + 300) if "raise_time" in self.info else None
        for f in logs:
            with open(f, errors="replace") as fh:
                for l in fh:
                    if "claim is waiting" in l:
                        waits.append(l.strip())
                        t = chaos.log_line_time(l)
                        # only the hold of the raise is expected, and only until it ends; another reason
                        # (unit_missing, visibility, ...) that clears by itself is still reported
                        if until is None or t is None or t > until or not hold_reason_generation(l):
                            late.append(l.strip())
        blocked = self.cl.prom("max(sanzu_sink_partition_blocked_seconds)")
        bv = float(blocked[0]["value"][1]) if blocked else 0.0
        self.add("no waiting claims after the hold", not late and bv == 0,
                 f"{len(waits)} 'claim is waiting' lines in the Connect logs of the drill, {len(late)} after the hold "
                 f"(raise + {RAISE_WAIT_MIN} min + 5 min); sanzu_sink_partition_blocked_seconds max {bv}"
                 + (f": {late[:2]}" if late else ""))

    # -- preflight (read only) ---------------------------------------------------------------------
    def preflight(self):
        self.lab.preflight()
        cj = self.cl.jget("-n", self.cl.ns, "get", "cronjob", self.a.backup_cronjob)
        env = {e["name"]: e.get("value") for c in cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"]
               for e in c.get("env", [])}
        self.cluster = self.a.ch_cluster or env.get("CLUSTER")
        if not self.cluster:
            raise RunError("ClickHouse cluster name unknown: pass --ch-cluster")
        self.have_raise = os.access(self.raise_script(), os.X_OK)
        self.add(f"{RAISE_SCRIPT} is in the tree", self.have_raise or self.a.dry_run,
                 f"{self.raise_script()}" + ("" if self.have_raise else
                                              ": NOT FOUND. The real drill refuses to start; this dry run goes on"))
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
        self.ready_to_stop()

    def rollups_doc(self):
        with open(os.path.join(ROOT, "docs", "rollups.md")) as f:
            return f.read()

    def lag_state(self):
        return keeper_hit.lag_gate(
            lambda: sum(max(0, v) for v in self.lab.kafka.read()["pending"].values()), self.a.lag_ok, now, time.sleep)

    def ready_to_stop(self):
        """In the preflight: Connect has caught up and the last step can print every rebuild. The dry run only says so."""
        ok, lag = self.lag_state()
        refuse = None if self.a.no_stop_hours else keeper_hit.sketch_refusal(self.rollups_doc())
        if self.a.dry_run:
            log(f"  note  Connect's lag {lag} (limit {self.a.lag_ok}){'' if ok else ': the real drill would refuse to start'}")
            if refuse:
                log(f"  note  the real drill would refuse to start: {refuse}")
            return
        if not ok:
            raise RunError(keeper_hit.lag_text(lag, self.a.lag_ok))
        if refuse:
            raise RunError(refuse)

    def plan(self):
        log("PLAN" + (" (dry run: only the read-only checks below run)" if self.a.dry_run else ""))
        if not self.a.no_stop_hours:
            log("   last step: the hours around the stop of Connect (wait to the end of its hour + 30 minutes, replay_offsets.sh "
                "--caught-up, verify_rollups.sh; a short rollup: exit 3, commands printed)")
        steps = [
            f"1. kubectl create job --from=cronjob/{self.a.backup_cronjob}, wait up to {self.a.backup_timeout}s, take the backup id from its log",
            "2. record flows_5m / flows_1h / raw counts per bucket on every replica",
            f"3. kubectl scale deploy/{self.a.connect_deploy} --replicas=0; TRUNCATE TABLE sanzu.flows_5m_local, flows_1h_local ON CLUSTER '{getattr(self, 'cluster', '?')}' SYNC; "
            "RESTORE TABLE ... FROM S3(sanzu_backup, '<backup id>/')",
            "4. rebuild whole hours (hour of the backup .. hour of now) of flows_5m and flows_1h from raw: docs/rollups.md rebuild block, "
            "on one replica per shard after SYSTEM SYNC REPLICA sanzu.flows_local",
            f"4b. {RAISE_SCRIPT} --helm --namespace {self.cl.ns} --release {self.a.release} --reason 'rollup restore drill' "
            f"(default wait {RAISE_WAIT_MIN} min), then --check; if it fails Connect stays at 0",
            f"5. kubectl scale deploy/{self.a.connect_deploy} --replicas=<original>, wait for the backlog, audit (rollups = raw, restored buckets unchanged, provenance, claims, ingestion)",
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
        ok, lag = self.lag_state()   # again, after the backup: directly before the stop
        if not ok:
            raise RunError(keeper_hit.lag_text(lag, a.lag_ok))
        self.stop_oldest = None if a.no_stop_hours else self.oldest_recent_raw(now() - keeper_hit.BEHIND_WINDOW)
        self.stop_ts = now()
        log(f"3. scale {a.connect_deploy} to 0, TRUNCATE + RESTORE")
        cl.k("-n", cl.ns, "scale", f"deploy/{a.connect_deploy}", "--replicas=0")
        self.scaled_down = True
        self.wait_stopped()
        self.wait_queues()
        # From here on the rollups are incomplete: Connect starts only after a completed raise (step 4b). hold_connect is
        # cleared by raise_generation() alone.
        self.hold_connect = True
        self.step = "3 TRUNCATE + RESTORE"
        sql = (f"TRUNCATE TABLE sanzu.flows_5m_local ON CLUSTER '{self.cluster}' SYNC;\n"
               f"TRUNCATE TABLE sanzu.flows_1h_local ON CLUSTER '{self.cluster}' SYNC;\n"
               f"RESTORE TABLE sanzu.flows_5m_local, TABLE sanzu.flows_1h_local ON CLUSTER '{self.cluster}' "
               f"FROM S3(sanzu_backup, '{backup_id}/')")
        t_trunc = now()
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
        self.step = "4 rebuild from raw"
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
        # 4b. raise the generation: Connect starts only after this succeeded
        log("4b. raise the generation (raise_generation.sh --helm, default wait)")
        self.raise_generation()
        # 5. resume
        log(f"5. scale {a.connect_deploy} back to {self.connect_replicas}")
        self.resume_connect()
        self.wait_backlog()
        cutoff_now = int(now()) - a.margin
        post = self.audit("after the drill", pre=pre, cutoff_before=cutoff_bk, cutoff_now=cutoff_now)
        log("6. the hours around the stop of Connect")
        self.stop_hours()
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

    def wait_stopped(self):
        """Until the last Connect pod is gone and no sanzu_ingest INSERT runs on any replica. Sets gone_ts: the stop is an
        interval, and an INSERT that was cut off can belong to the hour in which it ends."""
        self.wait_no_connect()
        t = now()
        while any(int(self.ch(pod, "SELECT count() FROM system.processes WHERE user = 'sanzu_ingest'")[0][0])
                  for pod in self.lab.ch_ready_pods().values()):
            if now() - t >= 120:
                raise RunError("a sanzu_ingest INSERT is still running on a replica 120s after Connect was gone")
            time.sleep(5)
        self.gone_ts = now()

    def wait_queues(self):
        t = now()
        while now() - t < 900:
            rs = self.lab.replica_state()
            if len(rs) == self.lab.expected_replicas and all(not v.get("error") and v["queue"] == 0 for v in rs.values()):
                return
            time.sleep(5)
        raise RunError("replication queues did not empty in 900s")

    def resume_connect(self):
        if getattr(self, "hold_connect", False):
            if getattr(self, "scaled_down", False):
                log(f"CONNECT STAYS AT 0: the drill failed in step {getattr(self, 'step', '?')} and the rollups "
                    f"flows_5m / flows_1h are INCOMPLETE (truncated, restored or rebuilt only in part); no generation was "
                    f"raised for it. Repair, run "
                    f"{' '.join(self.raise_args(check=True))} until it passes (or raise again), then "
                    f"kubectl -n {self.cl.ns} scale deploy/{self.a.connect_deploy} --replicas={self.connect_replicas}")
            return
        if getattr(self, "scaled_down", False):
            self.cl.k("-n", self.cl.ns, "scale", f"deploy/{self.a.connect_deploy}", f"--replicas={self.connect_replicas}")
            self.scaled_down = False
            log(f"Connect scaled to {self.connect_replicas}")

    def wait_backlog(self):
        t = now()
        self.cl.k("-n", self.cl.ns, "rollout", "status", f"deploy/{self.a.connect_deploy}", "--timeout=600s", timeout=630)
        # Connect holds until the raised generation is usable (RAISE_WAIT_MIN), then catches up
        while now() - t < self.a.settle_timeout + RAISE_WAIT_MIN * 60 + 300:
            k = self.lab.kafka.read()
            lag = sum(max(0, v) for v in k["pending"].values())
            log(f"   backlog: lag {lag} records")
            if lag <= self.a.lag_ok:
                return
            time.sleep(10)
        raise RunError(f"Connect did not catch up in {self.a.settle_timeout + RAISE_WAIT_MIN * 60 + 300}s")


def install_sigterm():
    """SIGTERM ends the drill like Ctrl-C, so that the finally blocks run (Connect, lock, results). chaos.py does the same."""
    import signal

    def handler(*_):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, handler)
    return handler


def hold_reason_generation(line):
    """Is this 'claim is waiting' line the hold that every raise causes (reason generation), not another hold?"""
    return re.search(r"""\breason["']?[=:]\s*["']?generation\b""", line) is not None


def finish(rc, checks, d):
    """The exit status and the last lines: a failed run or check wins; then "rebuild needed"; the skip is said always.
    -> (rc, [line])"""
    lines = []
    if rc == 0 and not all(ok for _, ok, _ in checks):
        rc = 1
    if getattr(d, "rebuild_needed", False):
        if rc == 0:
            rc = keeper_hit.STOP_HOURS_EXIT
        lines.append(f"REBUILD NEEDED (hours around the stop, commands above): exit {rc}")
    if getattr(d, "skipped", ""):
        lines.append("NOTE: " + d.skipped)
    return rc, lines


def refusal(a, script):
    """The real drill raises the generation, and checks the hours around the stop with replay_offsets.sh and
    verify_rollups.sh: without the sink's scripts it does not start (nothing is contacted)."""
    if not a.dry_run and not os.access(script, os.X_OK):
        return (f"the real drill raises the generation and {script} is not in the tree (--scripts-dir): "
                "not in the tree. Nothing was changed.")
    if not a.dry_run and not getattr(a, "no_stop_hours", False):
        gone = [n for n in ("replay_offsets.sh", "verify_rollups.sh") if not os.access(os.path.join(os.path.dirname(script), n), os.X_OK)]
        if gone:
            return (f"the last step (hours around the stop) needs {', '.join(gone)} in --scripts-dir: not in the tree "
                    "(or give --no-stop-hours). Nothing was changed.")
    return None


def main(argv=None, make_drill=None, make_streamer=None):
    ap = chaos.build_parser(positional=False)
    ap.add_argument("--dry-run", action="store_true", help="default: the plan and the read-only checks only")
    ap.add_argument("--yes-destroy-rollups", action="store_true",
                    help="run the real drill: TRUNCATE + RESTORE of flows_5m_local / flows_1h_local")
    ap.add_argument("--backup-cronjob", default="sanzu-clickhouse-backup")
    ap.add_argument("--backup-timeout", type=int, default=900)
    ap.add_argument("--ch-cluster", default="", help="ClickHouse cluster name (default: from the backup CronJob)")
    ap.add_argument("--ch-pod-format", default="", help="e.g. chi-x-y-{shard}-{replica}-0 if the CHI is not 'sanzu'")
    ap.add_argument("--release", default="sanzu", help="Helm release name (for raise_generation.sh)")
    ap.add_argument("--chi", default="", help="ClickHouseInstallation name for raise_generation.sh, if not the release's")
    ap.add_argument("--secret", default="", help="Secret with admin-password for raise_generation.sh, if not the default")
    ap.add_argument("--scripts-dir", default=os.path.join(ROOT, "clickhouse"), help="where raise_generation.sh is")
    ap.add_argument("--no-stop-hours", action="store_true",
                    help="skip the last step (hours around the stop of Connect); the summary says so, with the commands to run later")
    ap.add_argument("--margin", type=int, default=300, help="seconds before a bucket's end that count as late rows")
    ap.add_argument("--advance-wait", type=int, default=60, help="seconds to watch that ingestion advances")
    ap.add_argument("--lag-ok", type=int, default=keeper_hit.LAG_OK,
                    help="records of lag that count as caught up (also: the real drill does not stop Connect above it)")
    a = ap.parse_args(argv)
    a.gen = ""
    a.dry_run = not a.yes_destroy_rollups
    a.tmpdir = os.environ.get("TMPDIR", "/tmp")
    os.makedirs(a.results, exist_ok=True)
    mode = "dry-run" if a.dry_run else "drill"
    prefix = os.path.join(a.results, f"k8s-restore-drill-{chaos.stamp()}-{mode}")
    d = (make_drill or Drill)(a)
    d.scaled_down = False
    d.hold_connect = False
    d.step = "-"
    install_sigterm()
    current = subprocess.run(["kubectl", "config", "current-context"], capture_output=True, text=True).stdout.strip() \
        if (a.context and not a.dry_run) else ""
    refused = refusal(a, d.raise_script()) or (keeper_hit.context_refusal(a.context, current) if not a.dry_run else None)
    if refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    lock = keeper_hit.TestLock(d.cl.k, a.namespace, f"restore_drill.py {mode} pid {os.getpid()}")
    try:
        lock.acquire()
    except (keeper_hit.LockBusy, RunError) as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return 2
    streamer = None
    rc = 0
    try:
        log(f"===== restore drill ({mode}) =====")
        streamer = (make_streamer or chaos.LogStreamer)(d.cl, prefix + "-connect", a.connect_selector)
        streamer.start()
        d.preflight()
        d.plan()
        if not a.dry_run and not a.no_stop_hours:
            for l in keeper_hit.stop_hours_announcement(now(), 900):   # a guess: the backup job and the counts come first
                log(l)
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
            d.resume_connect()  # never leave Connect scaled down
        except Exception as e:
            log(f"!! could not scale Connect back: {e}: run kubectl -n {a.namespace} scale deploy/{a.connect_deploy} --replicas={getattr(d, 'connect_replicas', '?')}")
            rc = 2
        if streamer:
            streamer.stop()
        lock.release()
    log("")
    log("RESULTS " + mode)
    for n, ok, detail in d.checks:
        log(f"  {'PASS' if ok else 'FAIL'}  {n}")
    rc, last = finish(rc, d.checks, d)
    for line in last:
        log(line)
    with open(prefix + ".txt", "w") as f:
        f.write("\n".join(chaos.REPORT.lines) + "\n")
    with open(prefix + ".json", "w") as f:
        json.dump({"mode": mode, "info": d.info, "exit": rc,
                   "checks": [{"name": n, "ok": ok, "detail": x} for n, ok, x in d.checks]}, f, indent=1, default=str)
    log(f"exit {rc}; results: {os.path.relpath(prefix, ROOT)}.txt/.json")
    return rc


if __name__ == "__main__":
    sys.exit(main())
