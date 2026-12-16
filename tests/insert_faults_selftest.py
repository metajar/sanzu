#!/usr/bin/env python3
"""Selftest of insert_faults' generation handling (no Docker): raise_generation's exit codes, the order of
delete_datasets, Connect never started while a raise is due, and how Connect's metrics and log are read."""
import io
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import insert_faults as f  # noqa: E402

f.log = lambda msg: None
fails = []


def check(cond, msg):
    if not cond:
        fails.append(msg)


def failure(fn):
    try:
        fn()
    except f.Fail as e:
        return str(e)
    return None


# 1. raise_generation against a stand-in script: the arguments, the generation, every exit code
with tempfile.TemporaryDirectory() as tmp:
    f.RAISE = os.path.join(tmp, "raise.sh")
    check("missing" in (failure(lambda: f.raise_generation("r")) or ""), "a missing script is a Fail")
    with open(f.RAISE, "w") as fh:
        fh.write('#!/bin/sh\nfor a; do echo "$a"; done > "%s/args"\necho why >&2\n'
                 '[ "${RC:-0}" = 0 ] && echo "${OUT-1800000000}"\nexit "${RC:-0}"\n' % tmp)
    os.chmod(f.RAISE, 0o755)
    args = lambda: open(tmp + "/args").read().splitlines()  # noqa: E731
    f.RAISE_PENDING = True
    check(f.raise_generation("a reason") == 1800000000 and not f.RAISE_PENDING, "a raise returns the generation")
    check(args() == ["--docker", "--project", f.prefix(), "--reason", "a reason", "--wait-minutes", "0"], "args %r" % args())
    f.raise_generation("r", None)
    check("--wait-minutes" not in args(), "None leaves the script's default wait")
    check([r["gen"] for r in f.RAISES] == [1800000000] * 2, "RAISES: %r" % f.RAISES)
    for rc in (2, 3, 4, 5, 6):
        os.environ["RC"], f.RAISE_PENDING = str(rc), True
        e = failure(lambda: f.raise_generation("r")) or ""
        check("exit %d" % rc in e and "why" in e and f.RAISE_PENDING, "exit %d: %r, pending %s" % (rc, e, f.RAISE_PENDING))
    del os.environ["RC"]
    os.environ["OUT"] = ""
    check(failure(lambda: f.raise_generation("r")) is not None, "exit 0 without a generation is a Fail")
    del os.environ["OUT"]

# 2. while a raise is due Connect is not started
check("not started" in (failure(f.ensure_connect_default) or ""), "ensure_connect_default refuses while a raise is due")

# 3. delete_datasets: stop, delete all six, raise, start; a failed raise leaves it pending, a second call completes it
steps, fail_raise = [], [False]


def fake_raise(reason, wait_minutes=0):
    steps.append("raise")
    if fail_raise[0]:
        raise f.Fail("exit 6")
    f.RAISE_PENDING = False


real = {k: getattr(f, k) for k in ("raise_generation", "ensure_connect_default", "stop_connect", "delete_where", "ch",
                                   "ingest_inserts", "sync_replicas", "reconcile", "drain", "rows")}
f.raise_generation = fake_raise
f.ensure_connect_default = lambda: steps.append("start")
f.stop_connect = lambda: steps.append("stop")
f.delete_where = lambda t, w: steps.append(t)
f.ch = lambda *a, **k: "0"
f.ingest_inserts = lambda: []
f.sync_replicas = lambda: None
f.reconcile = lambda: {}
f.drain = lambda ds: steps.append("drain")
f.DATASETS[:] = [type("D", (), {"where": "1", "next_offset": {}})()]
f.MODE, f.RAISE_PENDING = "exactly-once", False
tables = ["%s_local" % t for t in f.DEDUP_TABLES]
check(len(tables) == 6, "six tables")
check(f.delete_datasets() == [] and steps == ["drain", "stop"] + tables + ["raise", "start"], "order: %r" % steps)
del steps[:]
fail_raise[0] = True
check(failure(f.delete_datasets) and f.RAISE_PENDING and "start" not in steps, "a failed raise starts nothing: %r" % steps)
del steps[:]
fail_raise[0] = False
check(f.delete_datasets() == [] and steps == ["stop"] + tables + ["raise", "start"], "second call: %r" % steps)
del steps[:]
f.MODE = "at-least-once"
check(f.delete_datasets() == [] and steps == ["drain"] + tables, "at-least-once: no stop, no raise: %r" % steps)
for k, v in real.items():
    setattr(f, k, v)
f.DATASETS[:] = []

# 4. a lag of 0 is low
f.end_offsets, f.committed_offsets = (lambda t: {0: 5}), (lambda: {0: 5})
f.time.sleep, sleep = (lambda s: (_ for _ in ()).throw(AssertionError("waited at lag 0"))), f.time.sleep
try:
    f.wait_lag_low(1)
except AssertionError as e:
    check(False, str(e))
f.time.sleep = sleep

# the shipped verify command: its arguments, agreement, a difference, "could not check" once and twice, missing
f.ch = lambda sql, *a, **k: "2026-12-15 %s:00\n" % ("07" if "(0)" in sql else "08")
check(f.verify_command(0)[1:] == ["--docker", "--project", f.prefix(), "--from", "2026-12-15 07:00", "--to",
                                  "2026-12-15 08:00"], "verify arguments: %r" % f.verify_command(0))
f.VERIFY_RETRY_S = 0
with tempfile.TemporaryDirectory() as tmp:
    for script, want in (("exit 0", None), ("echo row; exit 1", "differ"), ("exit 2", "ERROR"), ("exit 5", "twice"),
                         ("[ -e %s/seen ] || { touch %s/seen; exit 5; }" % (tmp, tmp), None), (None, "did not run")):
        f.VERIFY = os.path.join(tmp, "verify.sh" if script else "missing.sh")
        if script:
            with open(f.VERIFY, "w") as fh:
                fh.write("#!/bin/sh\n%s\n" % script)
            os.chmod(f.VERIFY, 0o755)
        got = f.verify_rollups(0)[1]
        check(got == [] if want is None else len(got) == 1 and want in got[0], "verify %r: %r" % (script, got))
f.ch = real["ch"]

# the evidence line: a fault that hit nothing is not a hit, and every fault has a rule
ds1 = type("D", (), {"n": 1000})()
for fault, window, note, want in (
        ("ch-kill", {}, {"unfinished_insert_parts": 2}, True), ("ch-kill", {}, {"connect_failed_batches": 0}, False),
        ("midnight-alt", {"stored_but_uncommitted": 0, "stored_at_kill": 1000}, {}, False),
        ("rebalance-stall", {"inserts_in_flight_during_the_pause": 0}, {}, False),
        ("zombie-late", {"delayed_inserts_after_the_join": 3, "of_them_for_a_partition_the_second_had_written": 0}, {}, False),
        ("zombie-late", {"delayed_inserts_after_the_join": 3, "of_them_for_a_partition_the_second_had_written": 1}, {}, True),
        ("dlq-replay-twice", {"replay_1": ["total=2 replayed=1"], "replay_2": ["total=2 replayed=0"]}, {}, False),
        ("dlq-replay-twice", {"replay_1": ["total=2 replayed=1"], "replay_2": ["total=2 replayed=1"]}, {}, True),
        ("catch-up", {"stored_at_the_start": 1000}, {}, False), ("catch-up", {"stored_at_the_start": 950}, {}, False),
        ("catch-up", {"stored_at_the_start": 100}, {}, True),
        ("rebalance-join", {"stored_at_the_join": 1000, "second_connect_fetched": 5}, {}, False),
        ("rebalance-join", {"stored_at_the_join": 500, "second_connect_fetched": 0}, {}, False),
        ("rebalance-join", {"stored_at_the_join": 500, "second_connect_fetched": 5}, {}, True),
        ("rebalance-join", {"stored_at_the_join": 500, "second_connect_fetched": 5}, {"overlaps": {"error": "x"}}, True),
        ("rebalance-join", {"stored_at_the_join": 500, "second_connect_fetched": 5}, {"overlaps": {"handovers": {"n": 0}}}, False),
        # unstored at the join, all stored before the leave
        ("rebalance-leave-kill", {"stored_at_the_join": 500, "stored_before_the_leave": 1000, "second_connect_fetched": 5},
         {"overlaps": {"handovers": {"n": 9}}}, False),
        ("rebalance-leave-graceful", {"stored_at_the_join": 100, "stored_before_the_leave": 400, "second_connect_fetched": 5},
         {"overlaps": {"handovers": {"n": 9}}}, True),
        ("group-reset", {"connect_own_rows_total": {"already_stored": 999}}, {}, False)):
    got = f.hit_line(fault, ds1, {"window": window, "stored_at_fault": 600}, note)
    check(got[0] is want, "hit_line %s: %r" % (fault, got))
for fault in f.ALL_FAULTS:
    got = f.hit_line(fault, ds1, {"inserts_sent": 0}, {})
    check(fault == "mv-race" or "no evidence defined" not in got[1] and not got[0], "hit_line without evidence, %s: %r" % (fault, got))

# zombie-late: joined at 100 s, delay 25 s; the second Connect's INSERT for partition 1 ended at 105 s
real_rows, real_on = f.rows, f.system_on
f.system_on = lambda *a, **k: None
for p, at, tok, want in (("1", 110, "t:1:d20261215:g7:u4:s1of1", (1, 1, 1)), ("1", 110, "t:1:d20261214:g7:u5:s1of1", (1, 1, 0)),
                         ("1", 110, "t:1:d20261215:g7:u5:s2of2", (1, 1, 0)), ("2", 110, "t:2:d20261215:g7:u5:s1of1", (1, 0, 0)),
                         ("1", 104, "t:1:d20261215:g7:u5:s1of1", (1, 0, 0)), ("1", 99, "t:1:d20261215:g7:u5:s1of1", (0, 0, 0)),
                         ("1", 126, "t:1:d20261215:g7:u5:s1of1", (0, 0, 0))):
    f.rows = lambda sql: sorted([["1", "0", "103000000", "105000000", "t:1:d20261215:g7:u5:s1of1", "60", "0"],
                                 [p, "1", str(at * 10 ** 6), str(at * 10 ** 6 + 1), tok, "60", "6"]],
                                key=lambda r: int(r[2]))
    got = tuple(f.late_inserts("proxy", "clone", 90, 100, 25).values())
    check(got == want, "late_inserts partition %s at %d s: %r, want %r" % (p, at, got, want))
f.rows, f.system_on = real_rows, real_on

# before a fault: a Connect that still has zombie-late's setting is recreated once, then refused
real_run, real_container, real_recreate = f.run, f.container, f.recreate_connect
f.container = lambda s: "cid"
for after, want_fail in (("45s", False), ("5s", True)):
    state, made = ["5s"], []
    f.run = lambda cmd, **k: ('[{"Config": {"Cmd": ["--set", "input.kafka_franz.rebalance_timeout=%s"]}}]' % state[0]).encode()
    f.recreate_connect = lambda env=None: (made.append(1), state.__setitem__(0, after))
    e = failure(f.require_shipped_connect)
    check(len(made) == 1 and (e is not None) == want_fail, "require_shipped_connect, %s after: %r, %d recreated" % (after, e, len(made)))
f.run, f.container, f.recreate_connect = real_run, real_container, real_recreate

# mv-fail-handover: what the new owner did with each INSERT whose rollup push had failed
got = f.what_became_of(["a:u1", "a:u2", "a:u3", "a:u4", "a:7:d20261215:g1:u5:s1of1"], "\n".join((
    'level=info msg="healing rollups: re-sending the identical INSERT of a stored part" part=x token=a:u1',
    'level=info msg="healing rollups: re-sending the identical INSERT of a stored part" part=y token="a:u2"',
    'level=warn msg="rows found stored; their rollups may be short and could not be healed" reason=failed token="a:u2"',
    'level=warn msg="rows found stored; their rollups may be short and could not be healed reason=no_log detail=x '
    'partition=7 day=20261215 part=z rows=0 token=" @service=benthos')),
    {"a:u1", "a:u3"})
check(got == {"unpushed_counted": 2, "unpushed_healed": 1, "unpushed_resent": 1, "unpushed_nothing": 1}, "what_became_of: %r" % got)
for n, want in ((0, False), (2, True)):
    got = f.hit_line("mv-fail-handover", ds1, {"window": {"raw_parts_without_rollup_at_the_handover": n}, "stored_at_fault": 600},
                     {"unpushed_healed": n})
    check(got[0] is want, "hit_line mv-fail-handover: %r" % (got,))

# keeper-outage: which parts are evidence
real_replicas, f.REPLICAS = f.REPLICAS, ("ch1", "ch2", "ch3", "ch4")  # two shards: ch1/ch2 and ch3/ch4
parts = {(r, t): {} for r in f.REPLICAS for t in f.FLOW_TABLES}
parts["ch1", "flows_local"] = {"d_1_1_0": 10, "d_2_2_0": 20, "d_3_3_0": 30}
parts["ch2", "flows_local"] = {"d_1_1_0": 10}
parts["ch3", "flows_local"] = {"d_2_2_0": 5}  # the same name on the other shard is another part
alone = f.only_on_one_replica(parts)
check(alone == {("ch1", "flows_local", "d_2_2_0"): 20, ("ch1", "flows_local", "d_3_3_0"): 30, ("ch3", "flows_local", "d_2_2_0"): 5},
      "only_on_one_replica: %r" % alone)
real_rows = f.rows
f.rows = lambda sql: ([["unexpected_d_2_2_0"], ["ignored_d_13_3_0"]] if "detached_parts" in sql and "'ch1'" in sql
                      else [["flows_local", "d_3_3_0", "30"]] if "system.parts" in sql and "'ch1'" in sql else [])
got = f.gone_and_detached({("ch1", "flows_local", "d_2_2_0"), ("ch1", "flows_local", "d_3_3_0")})
check(got == ({("ch1", "flows_local", "d_2_2_0")},) * 2, "gone_and_detached: %r" % (got,))
f.rows, f.REPLICAS = real_rows, real_replicas
for w, want in (({"raw_parts_not_in_keeper": 0, "rollup_parts_not_in_keeper": 3, "rollup_parts_detached": 3}, False),
                ({"raw_parts_not_in_keeper": 2, "raw_parts_detached": 0}, False),
                ({"raw_parts_not_in_keeper": 2, "raw_parts_detached": 2}, True)):
    got = f.hit_line("keeper-outage", ds1, {"window": w, "stored_at_fault": 600}, {})
    check(got[0] is want, "hit_line keeper-outage %r: %r" % (w, got))

# the alert during a hold: demanded only after a stretch under one reason that is long enough
def holds(reasons, firing, start=130):
    return [(5 * k, {3: (r, start + 5 * k)} if r else {}, firing(5 * k)) for k, r in enumerate(reasons)]


never, late = (lambda t: set()), (lambda t: {"visibility"} if t >= 90 else set())
for samples, want in ((holds(["visibility"] * 40, late), ({"visibility": 195}, ["visibility"], 0)),
                      (holds(["visibility"] * 40, never), ({"visibility": 195}, [], 1)),
                      (holds(["visibility"] * 20, never), ({"visibility": 95}, [], 0)),
                      (holds((["visibility"] * 10 + ["transient"] * 10) * 4, never), ({"visibility": 45, "transient": 45}, [], 0)),
                      (holds(["visibility"] * 40, lambda t: None), ({"visibility": 195}, [], 0)),
                      (holds(["transient"] * 40, lambda t: {"visibility"}), ({"transient": 195}, ["visibility"], 1)),
                      (holds(["visibility"] * 20, never, start=0), ({}, [], 0)), ([], ({}, [], 0))):
    got = f.judge_alerts(samples)
    check((got[0], got[1], len(got[2])) == want, "judge_alerts: %r, want %r" % (got, want))

# duplicates anywhere in raw: none, lasting ones, and ones that go away
f.ch = lambda *a, **k: "3\t10\n"
check(f.duplicate_positions() == 3 and f.DUPLICATE_COUNTS[-1]["rows"] == 10, "the whole-table count and its record")
f.ch = real["ch"]
real_sleep, f.time.sleep, f.sync_replicas = f.time.sleep, lambda s: None, lambda: None
for answers, want in (([4], 0), ([7, 7], 3), ([7, 4], 0)):
    f.duplicate_positions = lambda a=answers: a.pop(0)
    check(f.new_duplicates(4) == want, "new_duplicates: want %d" % want)
f.time.sleep, f.sync_replicas = real_sleep, real["sync_replicas"]

# reconcile_check: exporters that cancel out in the sums (0219) are a problem, and the only one
f.REPLICAS, f.ROLLUPS = ("r",), ("flows_1m",)


def reconciled(raw, rollup, differs, exporters):
    return {"r": {"1m": {"raw": [raw] * 3, "rollup": [rollup] * 3, "differs": differs, "exporters": exporters}}}


part = [dict(replica="r", table=t, rows=5, extra_flows=0, extra_bytes=0, extra_packets=0, equals_raw=True)
        for t in ("flows", "flows_1m")]
for exporters, want in ((0, 0), (2, 1)):
    f.reconcile = lambda n=exporters: reconciled(5, 5, int(n > 0), n)
    got = f.reconcile_check("x", reconciled(0, 0, 0, 0), part)[2]
    check(len(got) == want and all("exporters differ, sums agree (2" in g for g in got), "exporters %d: %r" % (exporters, got))

# 5. the longest wait per partition, and its reason
text = ('sanzu_sink_partition_blocked_seconds{label="",partition="7",reason="unit_missing"} 41\n'
        'sanzu_sink_partition_blocked_seconds{partition="7",reason="visibility"} 0\n'
        'sanzu_sink_partition_blocked_seconds{partition="8",reason="predecessor"} 3\n'
        'sanzu_sink_rows_total{result="inserted"} 5\n')
f.urllib.request.urlopen = lambda *a, **k: io.BytesIO(text.encode())
check(f.blocked_now() == {7: ("unit_missing", 41.0), 8: ("predecessor", 3.0)}, "blocked: %r" % f.blocked_now())

# 6. the WARN lines, by reason, in logfmt and JSON
out = ('level=warning msg="claim is waiting" reason=unit_missing partition=7\n'
       '{"msg":"claim is waiting","reason":"unit_missing","partition":7}\n'
       'level=warning msg="claim is waiting" reason=visibility partition=7\n'
       'level=info msg="other" reason=unit_missing\n')
f.container = lambda s: "cid"
f.subprocess.run = lambda *a, **k: subprocess.CompletedProcess(a, 0, out, "")
check(len(f.waiting_lines("x", "unit_missing")) == 2 and len(f.waiting_lines("x")) == 3, "waiting_lines")

# 7. the exporters of raise-forgotten's two steps and of shard-down's cover every record once
check(sorted([i for i in range(24000) if i % 12 != 11] + list(range(11, 24000, 12))) == list(range(24000)), "steps of raise-forgotten")

for m in fails:
    print("insert_faults_selftest: FAIL: %s" % m, file=sys.stderr)
print("insert_faults_selftest: %s" % ("FAIL" if fails else "OK"))
sys.exit(1 if fails else 0)
