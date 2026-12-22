#!/usr/bin/env python3
"""Selftest of insert_faults' generation handling (no Docker): raise_generation's exit codes, the order of
delete_datasets, Connect never started while a raise is due, and how Connect's metrics and log are read."""
import http.client
import http.server
import io
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import insert_faults as f  # noqa: E402
import insert_delay_proxy  # noqa: E402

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
        ("ch-kill", {}, {"unfinished_insert_parts": 2}, True), ("ch-kill", {}, {"inserts_sent_again": 1}, True), ("ch-kill", {}, {"connect_failed_batches": 0}, False),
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
        ("rebalance-join", {"stored_at_the_join": 500, "second_connect_fetched": 5, "second_connect_ip": "10.0.0.9"},
         {"overlaps": {"inserts_by_address": {"::ffff:10.0.0.4": 7, "::ffff:110.0.0.9": 1}}}, False),
        # unstored at the join, all stored before the leave
        ("rebalance-leave-kill", {"stored_at_the_join": 500, "stored_before_the_leave": 1000, "second_connect_fetched": 5},
         {}, False),
        ("rebalance-leave-graceful", {"stored_at_the_join": 100, "stored_before_the_leave": 400, "second_connect_fetched": 5,
          "second_connect_ip": "10.0.0.9"}, {"overlaps": {"inserts_by_address": {"::ffff:10.0.0.4": 7, "::ffff:10.0.0.9": 1}}}, True),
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
    'level=warn msg="rows found stored; their rollups may be short and could not be healed reason=failed detail=a b '
    'partition=7 day=20261216 shard=1 token=a:u2 verify_rollups=--from \'2026-12-16 05:00\' --to \'2026-12-16 06:00\' part=z rows=5" @service=benthos',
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
                ({"raw_parts_not_in_keeper": 2, "of_them_still_active": 0, "raw_parts_detached": 2}, True),
                ({"raw_parts_not_in_keeper": 2, "of_them_still_active": 2}, True)):
    got = f.hit_line("keeper-outage", ds1, {"window": w, "stored_at_fault": 600}, {})
    check(got[0] is want, "hit_line keeper-outage %r: %r" % (w, got))

# empty-server: the commands that raise_generation.sh prints (the format of clickhouse/operator_lib.sh)
said = "raise_generation: ERROR: clickhouse-02 answers, but lacks these tables:\n" + "\n".join(
    "  on clickhouse-01: SYSTEM DROP REPLICA '%s' FROM TABLE sanzu.%s" % ("01-clickhouse-02" if t == "sink_generation" else "clickhouse-02", t)
    for t in f.SEVEN) + "\nRun each command on the server named"
got = f.drop_commands(said)
check(len(got) == 7 and f.judge_drop_commands(got, "01") == [], "drop_commands: %r" % got)
for wrong in (got[:-1], got + got[:1], got + [("clickhouse-01", "clickhouse-02", "schema_migrations")], [("clickhouse-02",) + got[0][1:]] + got[1:],
              got[:-1] + [("clickhouse-01", "clickhouse-02", "sink_generation")]):
    check(len(f.judge_drop_commands(wrong, "01")) == 1, "judge_drop_commands accepts %r" % (wrong,))
def label(project="p1", service="clickhouse-02", tree="/t"):
    return {"com.docker.compose.project": project, "com.docker.compose.service": service,
            "com.docker.compose.project.working_dir": tree + "/deploy/docker"}
mine = {"p1_clickhouse-02-data": label(), "p1_clickhouse-02-cold": label()}
check(f.why_not_destroy("p1", "p1", "/t", label(), mine) is None, "why_not_destroy refuses the own stack")
for args in (("docker", "docker", "/t", label("docker"), mine), ("", "", "/t", label(""), mine), (None, None, "/t", label(), mine),
             ("p1", None, "/t", label(), mine), ("p1", "p2", "/t", label(), mine), ("p1", "p1", "/t", label("p2"), mine),
             ("p1", "p1", "/t", label(service="clickhouse-01"), mine), ("p1", "p1", "/t", label(tree="/other"), mine),
             ("p1", "p1", "/t", {}, mine), ("p1", "p1", "/t", label(), {}), ("p1", "p1", "/t", label(), dict(mine, other=label())),
             ("p1", "p1", "/t", label(), dict(mine, **{"p1_clickhouse-02-data": label("p2")}))):
    check(f.why_not_destroy(*args), "why_not_destroy accepts %r" % (args,))
real_env, f.ENV, real_run, calls = f.ENV, {}, f.run, []
f.run = lambda *a, **k: calls.append(a)
for env in ({}, {"COMPOSE_PROJECT_NAME": ""}, {"COMPOSE_PROJECT_NAME": "docker"}, {"COMPOSE_PROJECT_NAME": "p1"}):
    f.ENV = env
    try:
        f.server_to_destroy()
        check(False, "server_to_destroy accepts %r" % env)
    except f.Fail as e:
        check("nothing done" in str(e) and not calls, "server_to_destroy: %s, commands %r" % (e, calls))
f.ENV, f.run = real_env, real_run
check("empty-server" not in f.FAULTS and "empty-server" in f.ALL_FAULTS, "empty-server is not in the default matrix")
check("keeper-outage" not in f.FAULTS and "keeper-outage" in f.ALL_FAULTS, "keeper-outage is not in the default matrix")
line = ('level=warning msg="rows found stored that this process did not send; their rollups may be short and could not be healed" '
        'reason=window_short detail="x=1 rows=9" partition=%d day=20261216 part=p rows=%d token="flows-raw:3:d20261216:g0:u7:s1of1"')
cells = f.counted_cells("\n".join([line % (3, 100), line % (3, 50), "other"]))
check(cells == {("3", "20261216"): (150, ("window_short",))}, "counted_cells: %r" % cells)
# a line of the hand-over run of 2026-12-16 (the sink before 0.2.0's query ids), and the two other counts of the sink
real_line = ('time="2026-12-16T05:23:09Z" level=warning msg="rows found stored that this process did not send; their rollups may be short and could not be '
             'healed reason=no_log detail=no_log: source without event, young-overlap: its blocks 1225..1225 overlap blocks 1225..1225 an INSERT '
        'committed in the period (part 20261216_1225_1225_0, no part_log event in the last 737 s) partition=12 day=20261216 '
        'part=20261216_1221_1225_1,20261216_1224_1224_0 rows=0 token=" @service=benthos label=clickhouse path=root.output.retry.output.fallback.0')
gave = ('level=warning msg="rows of an INSERT whose outcome stayed unknown are stored; its rollups may be short reason=gave_up detail=the INSERT '
        'was not repeated until it returned OK partition=3 day=20261216 shard=1 token=flows-raw:3:d20261216:g0:u7:s1of1 verify_rollups=--from '
        '\'2026-12-16 05:00\' --to \'2026-12-16 06:00\' rows=77" @service=benthos')
got = f.unverified_lines(real_line + "\n" + gave + "\nrollups may be short, no fields")
check([(u["reason"], u["partition"], u["token"], u["rows"]) for u in got] == [("no_log", "12", "", None), (
    "gave_up", "3", "flows-raw:3:d20261216:g0:u7:s1of1", 77)] and "young-overlap" in got[0]["detail"], "unverified_lines: %r" % got)
check(f.counted_cells(real_line + "\n" + gave) == {("12", "20261216"): (None, ("no_log",)), ("3", "20261216"): (77, ("gave_up",))}, "counted_cells")
check(f.uncounted_shortfall([("t", 1, 500, 400)], {("12", "20261216")}, f.counted_cells(real_line)) == [], "a count without a number has no limit")
c3, c4 = ("3", "20261216"), ("4", "20261216")
for short, starved, want in (([], {c3}, 0), ([("t", 1, 500, 400)], {c3}, 0), ([("t", 1, 500, 340)], {c3}, 1),
                             ([("t", 1, 500, 400)], {c3, c4}, 1), ([("t", 1, 500, 400)], set(), 2), ([("t", 1, 400, 500)], {c3}, 1)):
    got = f.uncounted_shortfall(short, starved, cells)
    check(len(got) == want, "uncounted_shortfall %r %r: %r" % (short, starved, got))
import os, signal, threading  # noqa: E401,E402
before = signal.signal(signal.SIGTERM, f.on_signal)
threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGTERM)).start()
try:
    f.wait("nothing", lambda: __import__("time").sleep(0.05), 3, every=0.05)
except KeyboardInterrupt:
    ended = True
except f.Fail:
    ended = False
signal.signal(signal.SIGTERM, before)
check(ended, "SIGTERM ends a run that waits")
check([f.parts_wanted(t) for t in (0, 59, 61, 95)] == [6, 6, 3, 1], "parts_wanted")
keep = f.read_offsets, f.committed_but_absent, f.sync_replicas
f.sync_replicas = lambda: None
f.read_offsets, f.committed_but_absent = lambda: {1: 1016, 2: 50}, lambda a, b: {1: [8, "[(1000,8)]"]}
note, bad = f.judge_committed("ch-kill", {1: 900, 2: 50}, 0)
check(len(bad) == 1 and "8 of 116 rows" in bad[0] and note["after"] == {1: 1016, 2: 50}, "judge_committed: rows lost: %r" % bad)
check(f.judge_committed("data-error-bisect", {1: 900, 2: 50}, 8)[1] == [], "judge_committed: all of them dead-lettered")
f.committed_but_absent = lambda a, b: {}
check(len(f.judge_committed("data-error-bisect", {1: 900, 2: 50}, 1)[1]) == 1, "judge_committed: a dead-lettered row is also in raw")
check(f.judge_committed("dlq-replay-twice", {1: 900, 2: 50}, 1 - 1)[1] == [], "judge_committed: dead-lettered, replayed into raw")
check(f.judge_committed("ch-kill", "no answer", 0)[1] == [] and len(f.judge_committed("keeper-outage", "no answer", 0)[1]) == 1
      and "not_decidable" in f.judge_committed("ch-kill", "no answer", 0)[0], "judge_committed: not decidable")
f.read_offsets, f.committed_but_absent, f.sync_replicas = keep
real_tool, f.kafka_tool = f.kafka_tool, lambda a: "GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG\n" + "\n".join(
    "sanzu-connect flows-raw %d %s 9 0 c h i" % (p, "-" if p else 5) for p in range(f.PARTITIONS))
check(f.every_committed_offset() == {p: 0 if p else 5 for p in range(f.PARTITIONS)}, "every_committed_offset")
f.kafka_tool = real_tool
looks = iter([[("t", 1, 50, 40), ("t", 2, 9, 5)], [("t", 2, 9, 5)], [("t", 2, 9, 5), ("t", 1, 60, 50)], [("t", 2, 9, 5)]])
check(f.lasting(lambda: next(looks), every=0) == [("t", 2, 9, 5)], "lasting: only what every look shows")
check(f.lasting(lambda: [], every=0) == [], "lasting: nothing")
check(f.rollups_at_the_end({"a": {"rollup_findings": []}}, []) == "every rollup equals raw"
      and "40 flows in one hour (b)" in f.rollups_at_the_end({"a": {}, "b": {"rollups_short": [("flows_1m", 1, 90, 50)]}}, [])
      and "7 flows in one hour (a)" in f.rollups_at_the_end({"a": {"rollup_findings": [{"raw_flows": 9, "rollup_flows": 2}]}}, ["t"]), "rollups_at_the_end")
check([f.way(dict(code=c, unknown_status_logged=u))[:3] for c, u in ((319, True), (159, False), (None, False), (210, False))]
      == ["319", "159", "the", "ano"], "way")

for before, after, want in (({1: 5, 2: 5}, {1: 10, 2: 10}, 0), ({1: 5, 2: 5}, {1: 5, 2: 10}, 1), ({1: 10, 2: 5}, {1: 10, 2: 10}, 0),
                            ({1: 5, 2: 5}, {1: 5, 2: 5}, 2)):
    check(len(f.not_grown(before, after, {1: 10, 2: 10})) == want, "not_grown %r %r" % (before, after))

# the alert during a hold: demanded only after a stretch that is long enough; it follows the partition, not the reason
def holds(reasons, firing, start=130):
    return [(5 * k, {3: (r, start + 5 * k)} if r else {}, firing(5 * k)) for k, r in enumerate(reasons)]


never, late = (lambda t: set()), (lambda t: {3} if t >= 90 else set())
for samples, want in ((holds(["visibility"] * 40, late), ({"visibility": 195, "any": 195}, ["visibility"], 0)),
                      (holds(["visibility"] * 40, never), ({"visibility": 195, "any": 195}, [], 1)),
                      (holds(["visibility"] * 20, never), ({"visibility": 95, "any": 95}, [], 0)),
                      (holds((["visibility"] * 10 + ["transient"] * 10) * 4, never), ({"visibility": 45, "transient": 45, "any": 395}, [], 2)),
                      (holds(["visibility"] * 40, lambda t: None), ({"visibility": 195, "any": 195}, [], 0)),
                      (holds(["transient"] * 40, lambda t: {4}), ({"transient": 195, "any": 195}, [], 1)),
                      (holds(["visibility"] * 20, never, start=0), ({}, [], 0)), ([], ({}, [], 0))):
    got = f.judge_alerts(samples)
    check((got[0], got[1], len(got[2])) == want, "judge_alerts: %r, want %r" % (got, want))

# delete-and-replay: the records as laid out in Kafka, and what each kind of reset reads again
HOUR0 = 1765800000 - 1765800000 % 3600
free, f.free_boundary = f.free_boundary, lambda hour: hour + 300
ds2 = f.Dataset(1, 30, 12 * 24 * 40, hour=HOUR0, dated=True)
f.free_boundary = free
f.DATASETS.remove(ds2)
log_of = {p: [] for p in range(f.PARTITIONS)}  # in the order they are produced: the lagging ones last
for i in [i for i in range(ds2.n) if not ds2.lags(i)] + [i for i in range(ds2.n) if ds2.lags(i)]:
    log_of[ds2.part_of(i)].append(i)
check(all(log_of.values()) and all(ds2.kafka_ms(a) <= ds2.kafka_ms(b) for l in log_of.values() for a, b in zip(l, l[1:])),
      "dated: every partition has records, their Kafka times rise")
check(all(ds2.window[0] <= ds2.time_of(i) < ds2.window[1] and ds2.time_of(i) < HOUR0 + 3600 for i in range(ds2.n)), "dated: the window")
first_at = lambda p, ms: next((o for o, i in enumerate(log_of[p]) if ds2.kafka_ms(i) >= ms), len(log_of[p]))  # noqa: E731
committed = {p: len(l) for p, l in log_of.items()}
committed[f.LAGGING] = sum(not ds2.lags(i) for i in log_of[f.LAGGING])
in_raw = {i for i in range(ds2.n) if not ds2.lags(i) and ds2.time_of(i) < HOUR0}  # what the delete leaves


def after(reset):
    return set(range(ds2.n)) - in_raw - {i for p, l in log_of.items() for i in l[reset[p]:]}


target = {p: min(committed[p], first_at(p, (HOUR0 - 600) * 1000)) for p in log_of}
check(any(ds2.time_of(i) < HOUR0 and not ds2.lags(i) for p, l in log_of.items() for i in l[target[p]:]),
      "delete-and-replay: the margin reads rows again that raw still holds")
check(not after(target), "delete-and-replay: the script's reset reads everything again")
check(all(first_at(p, (HOUR0 - 600) * 1000) > 0 for p in log_of), "no partition starts at the wanted time (exit 4)")
hand = {p: first_at(p, (ds2.boundary - 60) * 1000) for p in log_of}
gone = after(hand)
check({i for i in gone if ds2.lags(i)} and {i for i in gone if not ds2.lags(i)} and hand[f.LAGGING] > committed[f.LAGGING],
      "delete-and-replay: a reset by hand loses records of both kinds")
check(gone == {i for i in range(ds2.n) if ds2.kafka_ms(i) < (ds2.boundary - 60) * 1000 and (ds2.lags(i) or ds2.time_of(i) >= HOUR0)},
      "delete-and-replay: the records expected to be lost")
# the audit sees a gap only behind a stored record of the same partition
check(all(log_of[p][0] in in_raw for p in log_of), "delete-and-replay: every partition starts with a stored record")
hour_first = {p: next(o for o, i in enumerate(l) if ds2.time_of(i) >= HOUR0) for p, l in log_of.items()}
table = "partition\tcommitted\tlog_start\tlog_end\ttarget\tread_again\n" + "".join(
    "%d\t%d\t0\t%d\t%d\t%d\n" % (p, committed[p], len(log_of[p]), t, committed[p] - t) for p, t in target.items())
check(f.plan_problems(f.replay_table(table), committed[f.LAGGING], hour_first) == [], "the script's plan is right")
for change, want in (({f.LAGGING: hand[f.LAGGING]}, "lagging partition"), ({0: hour_first[0] + 1}, "partition 0 goes")):
    plan = f.replay_table(table)
    for p, o in change.items():
        plan[p]["target"] = o
    check(want in " ".join(f.plan_problems(plan, committed[f.LAGGING], hour_first)), "plan_problems: %s" % change)
check(f.replay_table("partition\tcommitted\tneeded\tpast\n3\t-\t5\tno\n") == {3: {"committed": None, "needed": 5, "past": "no"}},
      "replay_table: none and text")
check("no table" in (failure(lambda: f.replay_table("")) or ""), "replay_table: nothing printed")
for code, want in ((0, None), (4, "exit 4")):
    with tempfile.TemporaryDirectory() as tmp:
        real_replay, f.REPLAY, real_hour, f.server_hour = f.REPLAY, tmp + "/r.sh", f.server_hour, lambda t: "2026-12-16 12:00"
        with open(f.REPLAY, "w") as fh:
            fh.write("#!/bin/sh\necho \"$*\" >%s/args\necho partition\nexit %d\n" % (tmp, code))
        os.chmod(f.REPLAY, 0o755)
        got = failure(lambda: f.replay_offsets(0, "--apply"))
        check(got is None if want is None else want in (got or ""), "replay_offsets exit %d: %r" % (code, got))
        check(open(tmp + "/args").read() == "--docker --project %s --from 2026-12-16 12:00 --apply\n" % f.prefix(), "its arguments")
        f.REPLAY, f.server_hour = real_replay, real_hour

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

# several shards: a rollup's extra is against its own raw, raw's against the sum over the shards (here 7 duplicates on
# the other shard). The tables agree, so no problem; after ch-kill, raw holding extra rows is not a short rollup
two = [dict(part[0], extra_flows=7, extra_bytes=7, extra_packets=7), dict(part[1])]
f.SHARDS, f.reconcile = 2, lambda: reconciled(5, 5, 0, 0)
got = f.reconcile_check("x", reconciled(0, 0, 0, 0), two)[2]
check(got == [], "several shards, tables agree: %r" % got)
dup = [two[0], dict(part[1], extra_flows=-1, extra_bytes=-1, extra_packets=-1, over_produced=[0, 0, 0], equals_raw=False)]
f.reconcile = lambda: reconciled(5, 4, 1, 1)
got = f.reconcile_check("ch-kill", reconciled(0, 0, 0, 0), [dict(dup[0], rows=5), dict(dup[1], rows=4)])
check(not any("SHORT" in g or "records raw" in g for g in got[2]) and got[1].get("divergence"), "several shards, raw extra: %r" % (got[1:],))
# keeper-stall-nodedup on several shards: the same state passes; a rollup short of what was produced does not
for over, want in (([0, 0, 0], True), ([-1, -1, -1], False)):
    got = f.reconcile_check("keeper-stall-nodedup", reconciled(0, 0, 0, 0),
                            [dict(dup[0], rows=5), dict(dup[1], rows=4, over_produced=over)])[2]
    check((not any("flows_1m on r" in g for g in got)) is want, "nodedup, rollup minus produced %s: %r" % (over, got))
f.SHARDS = 1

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

# 8. a busy host: the helpers' limits are longer, the others are not; the names of unfinished parts; a server left down
check([f.limit(x) for x in (10, 120, 300, 600, 3600)] == [50, 600, 1500, 1800, 3600], "limit")
seen = []
f.subprocess.run = lambda cmd, **k: seen.append((cmd, k["timeout"])) or subprocess.CompletedProcess(cmd, 0, (
    "img" if cmd[1] == "inspect" else "/s/a/u1/tmp_insert_x\n/s/a/u1/tmp_insert_y\n/s/b/u9/tmp_insert_z\n").encode(), b"")
check(f.unfinished_parts("c1", ["u1", "u2"]) == 2, "unfinished parts: two of the tables asked for")
check("c1:ro" in seen[1][0] and "cp" not in seen[1][0] and "img" in seen[1][0] and seen[1][1] == 600, "unfinished parts: %r" % seen[1:])
did, states = [], {"a": "exited", "b": "paused", "c": "running", "connect": "exited"}
f.container, f.state, f.wait_healthy = lambda s: s, lambda c: [states[c]], lambda *a: None
f.run = lambda cmd, *a, **k: did.append(cmd[1:])
f.restore(["a", "b", "c"])
check(did == [["start", "a"], ["unpause", "b"]], "restore: %r" % did)

# 9. ch-kill: the INSERTs that ran at the kill and that a server finished afterwards
asked = []
f.system_on = lambda *a: None
f.rows = lambda sql: asked.append(sql) or [["2"]]
check(f.finished_after([], 5) == 0 and not asked, "finished_after: nothing running, nothing asked")
check(f.finished_after(["q1", "q2"], 1.5) == 2 and "'q1','q2'" in asked[0] and "fromUnixTimestamp64Micro(1500000)" in asked[0]
      and "!= 'QueryStart'" in asked[0], "finished_after: %r" % asked)

# 10. ch-kill: the replica that runs an INSERT now, and when the killed one died
f.rows = lambda sql: [["q9"]] if "'clickhouse-02'" in sql else []
check(f.wait_insert_running(0, ("clickhouse-01", "clickhouse-02")) == ("clickhouse-02", ["q9"]), "the replica that inserts")
check(f.wait_insert_running(0) == ("clickhouse-01", []), "no INSERT running")
f.run = lambda cmd, *a, **k: b"1970-01-01T00:00:01.500000123Z\n"
check(f.died_at("c") == 1.5, "died_at: %r" % f.died_at("c"))

# 11. the environment asked for must be the one Connect was created with
f.container = lambda s: "cid"
f.run = lambda cmd, *a, **k: (b'[{"Config": {"Env": ["CLICKHOUSE_URLS=http://a:8123,http://b:8123"], '
                              b'"Cmd": ["input.kafka_franz.rebalance_timeout=5s"]}}]')
check(failure(lambda: f.require_environment({"CLICKHOUSE_URLS": "http://a:8123,http://b:8123",
                                             "EO_REBALANCE_TIMEOUT": "5s"})) is None, "environment as asked")
for bad in ({"CLICKHOUSE_URLS": "http://a:8123"}, {"EO_REBALANCE_TIMEOUT": "45s"}):
    check(failure(lambda: f.require_environment(bad)) is not None, "environment not as asked: %r" % bad)

# 12. zombie-late's proxy: on one connection an INSERT is held, a lookup is not, and both reach the server whole
got_up = []


class Up(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        got_up.append(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        self.send_header("X-ClickHouse-Exception-Code", "7")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


up = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Up)
threading.Thread(target=up.serve_forever, daemon=True).start()
with tempfile.TemporaryDirectory() as d:
    flag = os.path.join(d, "hold")
    open(flag, "w").write("600\n")
    proxy = insert_delay_proxy.server(0, "127.0.0.1:%d" % up.server_address[1], flag)
    threading.Thread(target=proxy.serve_forever, daemon=True).start()
    conn = http.client.HTTPConnection("127.0.0.1", proxy.server_address[1], timeout=10)
    for query, held in (("SELECT 1 FROM sanzu.flows", False), ("INSERT INTO sanzu.flows FORMAT JSONEachRow", True),
                        ("SELECT 'INSERT INTO sanzu.flows '", False)):
        t0 = time.time()
        conn.request("POST", "/?" + urllib.parse.urlencode({"query": query}), body=query.encode())
        reply = conn.getresponse()
        data, took = reply.read(), time.time() - t0
        check(data == b"ok" and reply.getheader("X-ClickHouse-Exception-Code") == "7" and got_up[-1] == query.encode(),
              "proxy passes %r: %r" % (query, data))
        check((took >= 0.6) == held, "proxy holds %r: %.2f s" % (query, took))
    proxy.shutdown()
up.shutdown()

# 13. lost-reply: a deduplicated re-send counts on whichever replica took the write
f.dedup_blocks = lambda: {"clickhouse-01": 5, "clickhouse-03": 18, "clickhouse-04": 2}
got = f.deduplicated_since({"clickhouse-01": 5, "clickhouse-03": 0, "clickhouse-04": 9})
check(got == 20, "deduplicated_since: %r" % got)

# 14. counted rollups: parts of an earlier fault, and an excess that is exactly what the sink counted (figures of gate row
# S4 on 047decb); anything beside them still fails
old = {"generation_at_start": 1797941705, "heal_tokens": [("old_generation", "flows-raw:13:d20261222:g1797941463:u%d:s1of2" % u) for u in (6, 7)]}
check(f.counted_before_the_fault(old, 2), "two parts of the fault before are excused")
for change, count, why in (({}, 3, "a count without a line"), ({"generation_at_start": 1797941463}, 2, "this fault's own generation"),
                           ({"generation_at_start": None}, 2, "no known generation"), ({"heal_tokens": []}, 0, "no line"),
                           ({"heal_tokens": [("old_generation", ""), old["heal_tokens"][0]]}, 2, "a line without a token"),
                           ({"heal_tokens": [("no_log", old["heal_tokens"][0][1]), old["heal_tokens"][1]]}, 2, "another reason")):
    check(not f.counted_before_the_fault({**old, **change}, count), "not excused: " + why)
raced = "flows-raw:12:d20261222:g1797952374:u5:s1of2"
split = {"split": 2, "not_decidable": 0, "split_flows": {"flows_1h_local": 2323, "flows_distinct_1h_local": 2323}, "split_tokens": [
    {"token": raced, "rollups": {"flows_1h_local": {"flows_against_raw": 2323}}},
    {"token": "flows-raw:13:d20261222:g1797952374:u9:s1of2", "rollups": {"flows_1h_local": {"flows_against_raw": 0}}}]}
over = {"overlaps": split, "heal_tokens": [("not_in_claim", "x"), ("other_insert", raced)]}
check(f.over_as_counted(over, "flows_1h", 2323) and f.over_as_counted(over, "flows_distinct_1h", None), "a counted excess is accepted")
check(not f.over_as_counted(over, "flows_1h", 2324), "one flow more than counted fails")
check(not f.over_as_counted(over, "flows_1m", 2323), "a table without a split INSERT fails")
check(not f.over_as_counted({**over, "heal_tokens": [("not_in_claim", raced)]}, "flows_1h", 2323), "an uncounted token fails")
for change in ({"split": 3}, {"not_decidable": 1}):
    check(not f.over_as_counted({**over, "overlaps": {**split, **change}}, "flows_1h", 2323), "incomplete evidence fails: %r" % change)
check(not f.over_as_counted({"overlaps": {"error": "x"}, "heal_tokens": over["heal_tokens"]}, "flows_1h", 2323), "no evidence fails")
check([k for k, v in f.ALLOW.items() if "rollup_over:counted" in v] == ["mv-fail-handover"], "one fault may leave a counted excess")

for m in fails:
    print("insert_faults_selftest: FAIL: %s" % m, file=sys.stderr)
print("insert_faults_selftest: %s" % ("FAIL" if fails else "OK"))
sys.exit(1 if fails else 0)
