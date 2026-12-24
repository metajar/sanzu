#!/usr/bin/env python3
"""Self-test of the rc2 test scripts (keeper_hit.py, chaos.py keeper-insert, replay_drill.py, restore_drill.py).

    python3 tests/k8s/selftest.py            run every test, then every mutant
    python3 tests/k8s/selftest.py -v         list each test

No network, no kubectl, no Docker: invented and recorded rows, and fake runners. A "mutant" is a copy of a module
with one rule removed; the test(s) that guard that rule must FAIL on it, otherwise the test shows nothing. Exit 0 =
all tests pass and every mutant is caught; 1 otherwise.
"""
import os
import sys
import tempfile
import time
import types
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.dont_write_bytecode = True

TESTS = []      # (name, fn)
MUTANTS = []    # (name, module file, [(old, new)], [test names that must fail])


def test(fn):
    TESTS.append((fn.__name__, fn))
    return fn


def mutant(name, module, replacements, tests):
    MUTANTS.append((name, module, replacements, tests))


class Env:
    """Gives tests their modules: the real ones, or copies with replacements applied."""

    def __init__(self, mutation=None):
        self.mutation = mutation  # (module file, replacements)
        self.cache = {}
        self.path_override = None
        if mutation and mutation[0].endswith(".sh"):   # a shell file: a mutated copy in a temp directory
            src = open(STORAGE_CHECK).read()
            for old, new in mutation[1]:
                assert src.count(old) == 1, f"mutant: {old!r} occurs {src.count(old)} times"
                src = src.replace(old, new)
            self._tmp = tempfile.NamedTemporaryFile("w", suffix=".sh", delete=False)
            self._tmp.write(src)
            self._tmp.close()
            self.path_override = self._tmp.name

    def mod(self, name):
        if name in self.cache:
            return self.cache[name]
        path = os.path.join(HERE, name + ".py")
        src = open(path).read()
        if self.mutation and self.mutation[0] == name:
            for old, new in self.mutation[1]:
                assert src.count(old) == 1, f"mutant: {old!r} occurs {src.count(old)} times in {name}"
                src = src.replace(old, new)
        m = types.ModuleType(name)
        m.__file__ = path
        m.__source__ = src
        sys.modules[name + "__selftest"] = m
        # a mutated keeper_hit must also be the one other modules import
        saved = sys.modules.get("keeper_hit")
        if name == "keeper_hit":
            sys.modules["keeper_hit"] = m
        try:
            exec(compile(src, path, "exec"), m.__dict__)
        finally:
            if name == "keeper_hit" and saved is not None and not self.mutation:
                sys.modules["keeper_hit"] = saved
        self.cache[name] = m
        return m

    @property
    def kh(self):
        return self.mod("keeper_hit")


def eq(a, b, msg=""):
    if a != b:
        raise AssertionError(f"{msg}: {a!r} != {b!r}")


def ok(cond, msg=""):
    if not cond:
        raise AssertionError(msg)


# ----------------------------------------------------------------------------------------------------------
# keeper_hit: tokens, samples
# ----------------------------------------------------------------------------------------------------------
TOK = "flows-raw:3:d20261216:g2:u17:s1of2"
UNIT = (2 << 32) | 18
K1 = (1, 3, 20261216, UNIT)   # (shard from 1, partition, day, unit) of TOK
# one loss: last good sample at 1000.0, first bad at 1000.4, first good again at 1046.0
IV = [{"last_ok": 1000.0, "first_bad": 1000.4, "back": 1046.0}]


def ins(qid, start, end, code=0, token=TOK):
    return {"qid": qid, "start_us": int(start * 1e6), "end_us": int(end * 1e6), "code": code, "token": token}


@test
def token_and_unit(env):
    kh = env.kh
    t = kh.parse_token(TOK)
    eq((t["gen"], t["n"], t["shard"], t["shards"], t["partition"]), (2, 17, 1, 2, 3))
    eq(kh.token_unit(TOK), UNIT, "unit = gen << 32 | n + 1")
    eq(kh.token_unit("garbage"), None)


@test
def samples_to_intervals(env):
    kh = env.kh
    lines = ["999.0 none", "1000.0 follower", "1000.2 follower", "1000.4 none", "1020.0 none", "1046.0 follower",
             "1046.2 follower", "junk", "1100.0 follower", "1100.2 none", "1101.0 leader"]
    iv = kh.quorum_intervals(kh.parse_samples(lines))
    eq(iv, [{"last_ok": 1000.2, "first_bad": 1000.4, "back": 1046.0},
            {"last_ok": 1100.0, "first_bad": 1100.2, "back": 1101.0}], "two losses in one round")


@test
def clock_gap_widths(env):
    kh = env.kh
    # survivor reads 1000.0 between local 1000.0 and 1000.1; the ClickHouse pod runs 0.4 s ahead
    w, d = kh.clock_difference((1000.05, 1000.0, 1000.1), {"ch-0": (1000.45, 1000.0, 1000.1)})
    ok(abs(w - 0.5) < 1e-9, f"0.4 + two half round trips of 0.05 = 0.5, got {w}")


# ---- classes ----------------------------------------------------------------------------------------------
def classify(kh, inserts, parts=None, units=None, iv=IV, skew=0.0):
    return kh.classify(inserts, parts or {}, units or {}, iv, skew)


@test
def class_a_cut(env):
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=999)])
    eq(env.kh.counts(r), {"a": 1, "b": 0, "c": 0, "d": 0, "unclear": 0})
    ok(env.kh.hit(r))


@test
def class_b_by_part_log(env):
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=999)], parts={"q1": 1})
    eq(env.kh.counts(r)["b"], 1)
    eq(r["b"][0]["proof"], "part_log")


@test
def class_b_by_raw_unit_without_part(env):
    # error 319: no part_log row, but the commit reached Keeper: raw holds the rows of the token's unit
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=319)], units={K1: 500})
    eq(env.kh.counts(r)["b"], 1)
    eq(r["b"][0]["proof"], "raw_unit")
    ok("raw on shard 1: 500 rows" in env.kh.format_result(r, {K1: 500}, True)[0])


@test
def raw_unit_of_another_shard_is_no_proof(env):
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=319)], units={(2, 3, 20261216, UNIT): 500})
    eq(env.kh.counts(r), {"a": 1, "b": 0, "c": 0, "d": 0, "unclear": 0})


@test
def raw_unit_of_another_partition_or_day_is_no_proof(env):
    for other in [(1, 4, 20261216, UNIT), (1, 3, 20261215, UNIT)]:
        r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=319)], units={other: 500})
        eq(env.kh.counts(r)["b"], 0, f"units are per cell: {other} is not the unit of {TOK}")
        eq(env.kh.counts(r)["a"], 1)


@test
def raw_proof_counts_a_token_once(env):
    # one stored unit cannot prove two failed sends of the same token: the first is the b, the second is an a
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=319), ins("q2", 999.5, 1001.5, code=319)], units={K1: 500})
    eq(env.kh.counts(r), {"a": 1, "b": 1, "c": 0, "d": 0, "unclear": 0})
    # a refused retry of it after first_bad is a d, not a second b
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=319), ins("q3", 1010.0, 1010.1, code=242)], units={K1: 500})
    eq(env.kh.counts(r), {"a": 0, "b": 1, "c": 0, "d": 1, "unclear": 0})


@test
def own_part_log_row_proves_b_even_after_first_bad(env):
    r = classify(env.kh, [ins("q1", 1010.0, 1012.0, code=999)], parts={"q1": 1})
    eq(env.kh.counts(r)["b"], 1)
    eq(env.kh.counts(r)["d"], 0)


@test
def successful_retry_voids_raw_unit_proof(env):
    # the sink retried the same token and that INSERT created a part: the rows in raw are the retry's, not proof
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=319), ins("q2", 1050.0, 1050.5)],
                 parts={"q2": 1}, units={K1: 500})
    eq(env.kh.counts(r)["b"], 0)
    eq(env.kh.counts(r)["a"], 1)


@test
def class_c_late(env):
    r = classify(env.kh, [ins("q1", 999.0, 1047.0)])
    eq(env.kh.counts(r)["c"], 1)
    ok(not env.kh.hit(r), "c is reported apart, not a hit")


@test
def class_d_refused(env):
    r = classify(env.kh, [ins("q1", 1010.0, 1010.01, code=242)])
    eq(env.kh.counts(r), {"a": 0, "b": 0, "c": 0, "d": 1, "unclear": 0})
    ok(not env.kh.hit(r))


@test
def class_unclear_inside_gap(env):
    r = classify(env.kh, [ins("q1", 1000.2, 1000.3, code=999)])
    eq(env.kh.counts(r), {"a": 0, "b": 0, "c": 0, "d": 0, "unclear": 1})
    ok(not env.kh.hit(r))


@test
def only_d_is_a_miss_with_exit_3(env):
    kh = env.kh
    r = classify(kh, [ins(f"q{i}", 1005.0 + i, 1005.1 + i, code=242) for i in range(5)])
    eq(kh.exit_status(r, True), 3)
    lines = kh.format_result(r, {}, True)
    ok(any(l.startswith("MISS:") for l in lines), lines)
    ok(not any(l.startswith("hit:") for l in lines))
    ok("INSERT with unknown outcome: not shown" in lines)
    ok(not any("PASS" in l for l in lines), "3 is never printed as PASS")


@test
def exit_codes(env):
    kh = env.kh
    hit_r = classify(kh, [ins("q1", 999.0, 1001.0, code=999)])
    eq(kh.exit_status(hit_r, True), 0)
    eq(kh.exit_status(hit_r, False), 1, "a failed check")
    miss = classify(kh, [])
    eq(kh.exit_status(miss, False), 1, "wrong data is reported before a missing hit")
    eq(kh.exit_status(miss, True), 3)


@test
def b_zero_prints_unknown_outcome(env):
    lines = env.kh.format_result(classify(env.kh, [ins("q1", 999.0, 1001.0, code=999)]), {}, True)
    ok("INSERT with unknown outcome: not shown" in lines, "an a without a b still says the b case is not shown")
    ok(any(l.startswith("hit:") for l in lines))


@test
def two_losses_in_one_round(env):
    iv = [{"last_ok": 1000.0, "first_bad": 1000.4, "back": 1010.0},
          {"last_ok": 1020.0, "first_bad": 1020.3, "back": 1030.0}]
    r = classify(env.kh, [ins("q1", 999.0, 1001.0, code=999, token=TOK),
                          ins("q2", 1019.0, 1021.0, code=999, token="flows-raw:3:d20261216:g2:u18:s1of2"),
                          ins("q3", 1025.0, 1025.1, code=242)], iv=iv)
    eq(env.kh.counts(r), {"a": 2, "b": 0, "c": 0, "d": 1, "unclear": 0})
    eq([e["loss"] for e in r["a"]], [0, 1], "each cut belongs to its own loss")
    eq(r["d"][0]["loss"], 1)


@test
def clock_difference_turns_a_into_unclear(env):
    insert = [ins("q1", 999.9, 1001.0, code=999)]
    eq(env.kh.counts(classify(env.kh, insert, skew=0.0))["a"], 1)
    r = classify(env.kh, insert, skew=0.5)
    eq(env.kh.counts(r), {"a": 0, "b": 0, "c": 0, "d": 0, "unclear": 1})


@test
def unrelated_exception_is_other(env):
    r = classify(env.kh, [ins("q1", 500.0, 500.1, code=60), ins("q2", 2000.0, 2000.1, code=60)])
    eq(env.kh.counts(r), {"a": 0, "b": 0, "c": 0, "d": 0, "unclear": 0})
    eq(len(r["other"]), 2)


# ---- last_ok from three pods (H1.1b) ---------------------------------------------------------------------
def grid(t0, t1, state, step=0.2):
    n = int(round((t1 - t0) / step))
    return [f"{t0 + i * step:.1f} {state}" for i in range(n + 1)]


def three_pods(kh, leader_stops=10.0, survivor_follows_until=11.5, back=40.0):
    """The leader (pod L) stops at leader_stops, the other victim (V) too; the survivor (S) says follower until
    survivor_follows_until, then none until `back`."""
    states = {
        "L": kh.parse_states(grid(0, leader_stops, "leader")),
        "V": kh.parse_states(grid(0, leader_stops, "follower")),
        "S": kh.parse_states(grid(0, survivor_follows_until, "follower") + grid(survivor_follows_until + 0.2, back - 0.2, "none")
                             + grid(back, back + 2, "follower")),
    }
    return states


def refined_interval(kh, states):
    iv = kh.quorum_intervals([(t, st in ("leader", "follower")) for t, st in states["S"]])
    return kh.refine_last_ok(iv, kh.working_timeline(states, "S", {}))


@test
def last_ok_comes_from_a_working_quorum_not_the_survivor_alone(env):
    kh = env.kh
    st = three_pods(kh)
    naive = kh.quorum_intervals([(t, x in ("leader", "follower")) for t, x in st["S"]])
    iv = refined_interval(kh, st)
    ok(naive[0]["last_ok"] > 11.3, "the survivor alone says about 11.5")
    ok(iv[0]["last_ok"] < 10.6, f"the leader's last answer was at 10.0, valid 0.5 s: last_ok {iv[0]['last_ok']}")
    # an INSERT that starts at 10.8 started without a quorum: not a hit
    r = classify(kh, [ins("q1", 10.8, 12.0, code=999)], iv=iv)
    ok(not kh.hit(r), kh.counts(r))
    eq(kh.counts(r)["unclear"], 1)
    # one that starts at 9.7 and fails at 12 is a real cut
    r = classify(kh, [ins("q2", 9.7, 12.0, code=999)], iv=iv)
    eq(kh.counts(r)["a"], 1)


@test
def a_follower_victim_stopping_first_keeps_the_quorum_working(env):
    kh = env.kh
    st = {"L": kh.parse_states(grid(0, 10, "leader")), "V": kh.parse_states(grid(0, 5, "follower")),
          "S": kh.parse_states(grid(0, 11.0, "follower"))}
    tl = dict(kh.working_timeline(st, "S", {}))
    ok(tl[6.0], "the leader and the survivor are two pods and one is the leader")
    ok(not tl[10.8], "after the leader's answer expired nobody leads")


@test
def a_leader_alone_is_no_quorum(env):
    kh = env.kh
    st = {"L": kh.parse_states(grid(0, 5, "leader")), "S": kh.parse_states(grid(0, 5, "none"))}
    ok(not any(o for _, o in kh.working_timeline(st, "S", {})), "one answering pod is not two")


@test
def two_followers_without_a_leader_are_no_quorum(env):
    kh = env.kh
    st = {"L": kh.parse_states(grid(0, 5, "follower")), "S": kh.parse_states(grid(0, 5, "follower"))}
    ok(not any(o for _, o in kh.working_timeline(st, "S", {})))


@test
def clock_offsets_move_the_other_pods(env):
    kh = env.kh
    # L's clock runs 3 s ahead: its sample "13.0 leader" is the survivor's 10.0
    st = {"L": kh.parse_states(grid(3, 13, "leader")), "S": kh.parse_states(grid(0, 20, "follower"))}
    tl = kh.working_timeline(st, "S", {"L": 3.0})
    last = max(t for t, o in tl if o)
    ok(abs(last - 10.4) < 0.25, last)


@test
def a_second_loss_uses_the_delete_time(env):
    kh = env.kh
    iv = [{"last_ok": 10.4, "first_bad": 10.6, "back": 20.0}, {"last_ok": 30.6, "first_bad": 31.0, "back": 40.0}]
    out = kh.apply_delete_times(iv, [10.0, 30.0])
    eq(out[0]["last_ok"], 10.4, "the first loss never uses the delete time")
    eq(out[1]["last_ok"], 30.0)
    out = kh.apply_delete_times([iv[0], dict(iv[1], last_ok=29.0)], [10.0, 30.0])
    eq(out[1]["last_ok"], 29.0, "only if it is earlier than the sampled one")


@test
def samples_without_a_usable_time_stop_before_the_delete(env):
    kh = env.kh
    bad = {pod: kh.parse_states(["1797380000.%N follower"]) for pod in ("L", "V", "S")}
    ok_, msg = kh.prefault_check(bad, "S", {})
    ok(not ok_, "date without %N must stop the run")
    good = {"L": kh.parse_states(grid(0, 2, "leader")), "S": kh.parse_states(grid(0, 2, "follower"))}
    eq(kh.prefault_check(good, "S", {})[0], True)
    ok_, msg = kh.prefault_check({"L": [], "S": kh.parse_states(grid(0, 2, "follower"))}, "S", {})
    ok(not ok_ and "first parsed sample" in msg, msg)


@test
def insert_rate_line_for_the_minute_before(env):
    kh = env.kh
    rows = [ins(f"q{i}", 940 + i * 2.0, 940 + i * 2.0 + 0.2) for i in range(30)] + [ins("late", 1005.0, 1006.0)]
    line = kh.insert_rate_line(rows, 1000.0)
    ok("0.50/s" in line and "30 INSERTs" in line and "median duration 200 ms" in line, line)


# ---- special checks of K ----------------------------------------------------------------------------------
@test
def waiting_claims_window(env):
    kh = env.kh
    eq(kh.waiting_claims_ok([1010.0, 1100.0], 1000.0, 1046.0)[0], True)
    eq(kh.waiting_claims_ok([1046.0 + 301], 1000.0, 1046.0)[0], False, "after 5 minutes: forbidden")
    eq(kh.waiting_claims_ok([900.0], 1000.0, 1046.0)[0], False, "before the fault: forbidden")


@test
def rollup_short_is_a_finding_even_when_counted(env):
    kh = env.kh
    eq(kh.rollup_verdict(True, 0, 0)[:2], ("pass", True))
    v, good, text = kh.rollup_verdict(False, 0, 2)
    eq((v, good), ("short_counted", False))
    ok("raw exact, rollup short and counted" in text)
    v, good, _ = kh.rollup_verdict(False, 3, 3)
    eq((v, good), ("short_uncounted", False))


@test
def keeper_memory_limit(env):
    kh = env.kh
    eq(kh.memory_stop({"k0": 120.0, "k1": 401.0}, 400), ("k1", 401.0))
    eq(kh.memory_stop({"k0": 120.0}, 400), None)
    eq(round(kh.parse_mem("1Gi")), 1024)


@test
def keeper_insert_refuses_without_sanzu_unit(env):
    ch = env.mod("chaos")
    src = ch.__source__
    lab = types.SimpleNamespace(ch_ready_pods=lambda: {(0, 0): "p0", (0, 1): "p1"},
                                cl=types.SimpleNamespace(ch=lambda pod, sql: [["1" if pod == "p0" else "0"]]))
    try:
        ch.require_sanzu_unit(lab)
    except ch.RunError as e:
        ok("p1" in str(e) and "not starting" in str(e), str(e))
    else:
        raise AssertionError("started without sanzu_unit")
    lab.cl.ch = lambda pod, sql: [["1"]]
    ch.require_sanzu_unit(lab)
    # it runs before the fault: the call stands before the Keeper memory guard and the fault in experiment()
    i = src.index("require_sanzu_unit(lab)\n            lab.kmem")
    ok(i < src.index("fault_info = FAULTS[name](lab, mon)"), "checked before the fault")


@test
def chaos_log_time_and_parser(env):
    import importlib.util
    spec = importlib.util.spec_from_file_location("chaos_selftest", os.path.join(HERE, "chaos.py"))
    ch = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ch)
    eq(ch.log_line_time("2026-12-16T00:00:01.5Z claim is waiting"), 1797379201.5, "RFC 3339 prefix of kubectl logs")
    eq(ch.log_line_time("2026-12-15T17:00:01.5-07:00 claim is waiting"), 1797379201.5, "a node that is not in UTC")
    eq(ch.log_line_time("2026-12-16T05:30:01.5+05:30 claim is waiting"), 1797379201.5, "a node east of UTC")
    eq(ch.log_line_time("2026-12-16T00:00:01.5 claim is waiting"), None, "no zone: no time")
    eq(ch.log_line_time("no time here"), None)
    a = ch.build_parser().parse_args(["keeper-insert"])
    eq((a.quorum_down, a.rounds, a.backlog_cmd, a.keeper_max_mib), (45, 1, "", 400))
    ok("keeper-insert" in ch.FAULTS and "keeper-insert" not in ["drain", "kafka-broker", "keeper"],
       "keeper-insert is a fault but not part of `all`")


@test
def drain_alert_is_excused_only_when_everything_else_is_right(env):
    ch = env.mod("chaos")
    U = ["SanzuSinkUnverified"]
    eq(ch.drain_alert_expected(U, True, ["no_log", "no_log"])[0], True)
    eq(ch.drain_alert_expected(U, True, ["not_in_claim"])[0], True)
    eq(ch.drain_alert_expected(U, False, ["no_log"])[0], False, "another check failed")
    eq(ch.drain_alert_expected(U, True, [])[0], False, "no line explains the alert")
    for r in ("gave_up", "data_error", "other_insert", "?"):
        eq(ch.drain_alert_expected(U, True, ["no_log", r])[0], False, r)
    eq(ch.drain_alert_expected(["SanzuRollupMismatch"], True, ["no_log"])[0], False)
    eq(ch.drain_alert_expected(["SanzuRollupMismatch"] + U, True, ["no_log"])[0], False, "a second alert")
    ok('if integrity and "drain_started" in fault_info:' in ch.__source__, "for the experiment drain alone")
    with tempfile.NamedTemporaryFile("w", suffix=".log") as f:
        f.write('t level=warning msg="rows found stored; x reason=no_log detail=no_log: a verify_rollups=--from 1"\n'
                't level=warning msg="rows are stored reason=gave_up detail=b verify_rollups=--from 1"\n'
                't level=warning msg="unknown verify_rollups=--from 1"\n'
                't level=warning msg="the server logs do not say reason=x compare=--from 1"\n')
        f.flush()
        eq(ch.unverified_reasons([f.name]), ["no_log", "gave_up", "?"])


@test
def an_older_integrity_alert_must_clear_first(env):
    ch = env.mod("chaos")
    clock, answers = [0.0], [["SanzuSinkUnverified"], ["SanzuSinkUnverified", "SanzuUnknownExporter"], ["SanzuUnknownExporter"]]
    ch.now, ch.log = lambda: clock[0], lambda *_: None
    old, ch.time = ch.time, types.SimpleNamespace(sleep=lambda n: clock.__setitem__(0, clock[0] + n))
    try:
        lab = types.SimpleNamespace(cl=types.SimpleNamespace(prom=lambda q: [{"metric": {"alertname": x}} for x in answers.pop(0)]))
        ch.wait_no_integrity_alert(lab)
        eq((clock[0], answers), (120.0, []))
        lab.cl.prom = lambda q: [{"metric": {"alertname": "SanzuSinkUnverified"}}]
        try:
            ch.wait_no_integrity_alert(lab)
        except ch.RunError as e:
            ok("SanzuSinkUnverified" in str(e))
        else:
            raise AssertionError("started although the alert never cleared")
    finally:
        ch.time = old


# ---- the lock ---------------------------------------------------------------------------------------------
class FakeKube:
    """kubectl for the lock only: one namespace, ConfigMaps in a dict."""

    def __init__(self):
        self.cms = {}

    def __call__(self, *args, check=True, **kw):
        a = [x for x in args if not x.startswith("--from") and x != "--ignore-not-found"]
        verb = a[2]
        name = a[4]
        if verb == "create":
            if name in self.cms:
                raise RuntimeError("AlreadyExists")
            self.cms[name] = dict(x.split("=", 1) for x in (y[len("--from-literal="):] for y in args
                                                          if y.startswith("--from-literal=")))
            return ""
        if verb == "get":
            import json
            return json.dumps({"data": self.cms[name]}) if name in self.cms else ""
        if verb == "delete":
            self.cms.pop(name, None)
            return ""
        raise AssertionError(args)


@test
def lock_refuses_second_run(env):
    kh = env.kh
    kube = FakeKube()
    first = kh.TestLock(kube, "sanzu", "chaos.py keeper-insert")
    first.acquire()
    second = kh.TestLock(kube, "sanzu", "replay_drill.py")
    try:
        second.acquire()
    except kh.LockBusy as e:
        ok("chaos.py keeper-insert" in str(e), "the message names the owner")
    else:
        raise AssertionError("the second run was not refused")
    first.release()
    ok(kube.cms == {}, "the lock is removed again")
    second.acquire()  # now it works
    second.release()


@test
def lock_is_released_by_the_with_block(env):
    kube = FakeKube()
    try:
        with env.kh.TestLock(kube, "sanzu", "x"):
            ok("sanzu-test-lock" in kube.cms)
            raise KeyError("run failed")
    except KeyError:
        pass
    eq(kube.cms, {})


# ----------------------------------------------------------------------------------------------------------
# replay_drill.py (test D) on a fake cluster
# ----------------------------------------------------------------------------------------------------------
import calendar
import contextlib
import io
import tempfile

NOW = calendar.timegm((2026, 12, 16, 12, 30, 0))


def doc_block(marker, table, fn):
    """A piece of docs/rollups.md of its own, so that the test does not depend on what this tree's document holds."""
    return (f"<!-- {marker} (test) -->\n```sql\nALTER TABLE sanzu.{table} DELETE WHERE 1;\nINSERT INTO sanzu.{table}\n"
            f"SELECT {fn}(time_received) FROM sanzu.flows_local GROUP BY ALL;\n```\n")


ROLLUP_BLOCK = doc_block("rebuild-sql", "flows_1m_local", "toStartOfMinute")
BOTH_BLOCKS = ROLLUP_BLOCK + doc_block("sketch-rebuild-sql", "flows_distinct_5m_local", "toStartOfFiveMinutes")


class FakeBackend:
    """Everything Drill does to the cluster, recorded in .calls. Knobs are plain attributes."""

    def __init__(self):
        self.calls = []
        self.connect = 2
        self.exporters_ = ["::ffff:192.168.1.219"]
        self.no_offset = 0
        self.minoff = {0: 1000, 1: 2000}
        self.oldest = {0: 10, 1: 20, 2: 5}
        self.committed = {0: 9000, 1: 9500, 2: 700}     # partition 2 holds no rows of the hours
        self.end = {0: 9500, 1: 9800, 2: 800}
        self.time_first = {0: 900, 1: 1900, 2: 500}     # first record at/after --from, less the script's margin
        self.plan_rc = 0
        self.plan_rc_seq = []
        self.apply_rc = 0
        self.apply_time_first = None
        self.caught_rc = 0
        self.raised = False
        self.doc = BOTH_BLOCKS
        self.lag_seq = []
        self.behind_ts = None
        self.stop_caught_seq = []
        self.stop_verify_rc = 0
        self.stop_verify_out = ""
        self.src_now = (10, 99)
        self.minoff_after_stop = None
        self.stuck = False
        self.reset_drops = None
        self._minoff_calls = 0
        self.retention = 48.0
        self.verify_rc = 0
        self.state = {"hpa": [], "replicas": 2, "ready": 2, "queues_empty": True, "disks": {"n1": 60.0, "n2": 70.0}}
        self.bad_backup = False
        self.raise_rc = 0
        self.check_rc = 0
        self.replayed = False
        self.sig_before = {"0-0": (100, 100, 555), "0-1": (100, 100, 555)}
        self.sig_after = None
        self.lag = 0

    def rec(self, *c):
        self.calls.append(c)

    def names(self):
        return [c[0] for c in self.calls]

    def exporters(self, frm, to): return self.exporters_
    def rows_without_offset(self, frm, to): return self.no_offset
    def min_offsets(self, frm, to):
        self._minoff_calls += 1
        if self.minoff_after_stop and self.connect == 0:
            return dict(self.minoff_after_stop)
        return dict(self.minoff)

    def kafka(self):
        if self.lag_seq:
            self.lag = self.lag_seq.pop(0)
        return {"oldest": dict(self.oldest), "committed": dict(self.committed), "end": dict(self.end), "lag": self.lag}

    def source_checksums(self, frm, to):
        self.rec("source_checksums")
        return {(0, "flows_local"): self.src_now}

    def connect_replicas(self): return self.connect

    def rollups_doc(self): return self.doc

    def oldest_recent_raw(self, since):
        self.rec("oldest_recent_raw", self.connect)
        return self.behind_ts

    def run_script(self, name, args):
        """The scripts of the last step (the --caught-up of the hours around the stop, verify_rollups.sh)."""
        self.rec("stop_script", name, tuple(args))
        if name == "replay_offsets.sh":
            rc = self.stop_caught_seq.pop(0) if self.stop_caught_seq else 0
            return rc, "", "not yet" if rc else PAST
        return self.stop_verify_rc, self.stop_verify_out, ""
    def retention_hours(self): return self.retention
    def cluster_state(self): return dict(self.state)
    def shards(self): return [0]

    def verify_rollups(self, frm, to):
        self.rec("verify", self.verify_rc)
        return self.verify_rc

    def backup_shard(self, shard, stamp, frm, to):
        self.rec("backup")
        good = (10, 99)
        return {(0, "flows_local"): {"src": good, "copy": good, "restored": (10, 98) if self.bad_backup else good}}, \
            f"sanzu_backup/drill_{stamp}/shard0/"

    def drop_drill_databases(self, stamp): self.rec("drop_dbs")
    def scale_connect(self, n):
        self.rec("scale", n)
        self.connect = n
        if n > 0 and self.replayed and not self.stuck:   # Connect catches up with what was in Kafka at its start
            self.committed = dict(self.end)
    def wait_connect_gone(self, timeout=300): return True
    def ingest_running(self): return 0

    def delete_hours(self, frm, to):
        self.rec("delete")
        self.deleted = True

    def rows_left(self, frm, to): return {"0-0": {"flows_local": 0}}

    def raise_generation(self, reason, check=False):
        self.rec("raise_check" if check else "raise", self.connect)
        if self.connect > 0:
            return 3, "", "Connect is not at 0"
        if check:
            return self.check_rc, "", "check failed" if self.check_rc else ""
        if self.raise_rc:
            return self.raise_rc, "", "a replica does not show it"
        self.raised = True
        return 0, "1797380000", ""

    def sink_generation(self): return 1797380000, NOW + 900

    def table(self):
        """The table of replay_offsets.sh: target = the earlier of the committed offset and the first record at/after
        --from less the margin; no committed offset: the oldest record."""
        rows = ["\t".join(["partition", "committed", "log_start", "log_end", "target", "read_again"])]
        for p in sorted(self.oldest):
            c = self.committed.get(p)
            t = self.oldest[p] if c is None else min(c, self.time_first[p])
            rows.append("\t".join([str(p), "-" if c is None else str(c), str(self.oldest[p]), str(self.end[p]), str(t),
                                    "-" if c is None else str(c - t)]))
        return "\n".join(rows) + "\n"

    def replay_offsets(self, mode, frm, to):
        """clickhouse/replay_offsets.sh as documented: 3 while Connect or another member of the group runs, 4 Kafka cannot
        give the rows back, 5 could not check, 6 the reset was sent but the read-back differs."""
        self.rec({"plan": "plan", "apply": "apply", "caught_up": "caught_up"}[mode],
                 self.raised if mode == "apply" else self.connect)
        if mode == "caught_up":
            return self.caught_rc, self.table(), "" if self.caught_rc == 0 else "not yet"
        if self.connect > 0:
            return 3, "", "Connect is running"
        rc = self.plan_rc_seq.pop(0) if (mode == "plan" and self.plan_rc_seq) else (self.plan_rc if mode == "plan" else 0)
        if rc:   # the script prints its table before it refuses (4) or before the read-back fails (6)
            return rc, (self.table() if rc == 4 else ""), f"replay_offsets: ERROR status {rc}"
        saved = self.time_first
        if mode == "apply" and self.apply_time_first:
            self.time_first = self.apply_time_first
        out = self.table()
        self.time_first = saved
        if mode == "apply":
            self.replayed = True
            for l in out.splitlines()[1:]:
                f = l.split("\t")
                self.committed[int(f[0])] = int(f[4])
            for p in (self.reset_drops or []):
                self.committed.pop(p, None)
            if self.apply_rc:
                return self.apply_rc, out, "the offsets read back differ"
        return 0, out, ""

    def signature(self, frm, to):
        return dict(self.sig_after or self.sig_before) if self.replayed else dict(self.sig_before)

    def generations(self, frm, to):
        return {k: ([1797380000] if self.replayed else [1]) for k in self.sig_before}

    def outside_rows(self, frm, to, cutoff): return {k: 5000 for k in self.sig_before}
    def ingest_finished_between(self, t0, t1): return 0
    def provenance(self, frm, to): return True, "0 missing, 0 duplicates"


def drill_args(rd, *extra):
    chaos = rd.load_chaos()
    a = rd.build_parser(chaos).parse_args(["--from", "2026-12-16 08:00", "--to", "2026-12-16 10:00", *extra])
    a.own_exporters = [x for x in a.own_exporters.split(",") if x]
    return a


def fake_clock(start, limit=2000):
    """(now, sleep): sleep moves the clock, nothing really waits. More than `limit` sleeps means a wait that never ends:
    the test fails instead of spinning and filling the memory with log lines."""
    t, n = [start], [0]

    def sleep(s):
        n[0] += 1
        if n[0] > limit:
            raise AssertionError("a wait does not end (too many sleeps)")
        t[0] += s
    return (lambda: t[0]), sleep


def make_drill(env, fake=None, real=True):
    rd = env.mod("replay_drill")
    fake = fake or FakeBackend()
    a = drill_args(rd, *(["--yes-delete-raw"] if real else []))
    lines = []
    now_, sleep_ = fake_clock(NOW)
    d = rd.Drill(a, fake, lines.append, now=now_, sleep=sleep_)
    d.log_lines = lines
    return rd, d, fake, a


@test
def d_happy_path_order(env):
    rd, d, f, a = make_drill(env)
    eq(d.execute(), 0, "\n".join(x for x in [str(f.calls)]))
    n, c = f.names(), f.calls
    real_raise = c.index(("raise", 0))
    ok(n.index("backup") < c.index(("scale", 0)) < n.index("plan") < n.index("delete") < real_raise < n.index("apply"), n)
    ok(n.index("apply") < c.index(("scale", 2)), "Connect started after the reset")
    eq(c[n.index("plan")], ("plan", 0), "the plan ran with Connect at 0")
    eq(c[n.index("apply")], ("apply", True), "--apply ran after the raise")
    ok(n.index("caught_up") > c.index(("scale", 2)), "--caught-up ran after Connect was back")
    ok(n.index("raise_check") < n.index("apply"), "--check before --apply")
    eq(f.connect, 2, "Connect back at its count")
    ok("drop_dbs" in n, "drill databases dropped after a full pass")
    eq(c[n.index("raise")], ("raise", 2), "gate 5: the first raise call ran with Connect running")
    ok(("raise", 0) in f.calls, "the real raise ran with Connect at 0")


@test
def d_dry_run_changes_nothing(env):
    rd, d, f, a = make_drill(env, real=False)
    eq(d.execute(), 0)
    n = f.names()
    ok("delete" not in n and "plan" not in n and "apply" not in n and "scale" not in n and "backup" not in n
       and "drop_dbs" not in n, n)
    ok(("raise", 0) not in f.calls and ("raise", 2) not in f.calls, "no real raise call at all: gate 5 used --check")
    ok(("raise_check", 2) in f.calls, "gate 5 ran with --check")
    ok(any(l.startswith("PLAN") or "PLAN" in l for l in d.log_lines), "the plan is printed")
    eq(f.connect, 2)


@test
def d_foreign_exporter_stops_with_4(env):
    rd, d, f, a = make_drill(env)
    f.exporters_ = ["::ffff:192.168.1.219", "::ffff:10.9.8.7"]
    eq(d.execute(), 4)
    ok(any("10.9.8.7" in str(l) for l in d.log_lines), "the foreign address is named")
    n = f.names()
    ok("backup" not in n and "delete" not in n and "scale" not in n, n)
    ok(rd.foreign_exporters(f.exporters_, ["192.168.1.219"]) == ["10.9.8.7"], "named")


@test
def d_missing_kafka_offset_stops(env):
    rd, d, f, a = make_drill(env)
    f.oldest = {0: 10, 1: 2500}   # Kafka's oldest offset of partition 1 is above the first offset of the hours (2000)
    eq(d.execute(), 5)
    ok("delete" not in f.names() and "scale" not in f.names())


@test
def d_too_little_retention_stops(env):
    rd, d, f, a = make_drill(env)
    f.retention = 10.0   # the first hour is 4.5 h old: 5.5 h left
    eq(d.execute(), 5)
    ok("delete" not in f.names())


@test
def d_backup_checksum_differs_stops_before_delete(env):
    rd, d, f, a = make_drill(env)
    f.bad_backup = True
    eq(d.execute(), 6)
    n = f.names()
    ok("delete" not in n and "scale" not in n and "raise" in n and ("raise", 0) not in f.calls, n)
    ok("drop_dbs" not in n, "the databases stay for a look")


@test
def d_real_run_needs_replay_offsets_in_the_tree(env):
    rd = env.mod("replay_drill")
    a = drill_args(rd, "--yes-delete-raw")
    ok(rd.check_args(a, ["replay_offsets.sh"], NOW), "the real run refuses without the script")
    eq(rd.check_args(a, [], NOW), [])
    eq(rd.check_args(drill_args(rd), ["raise_generation.sh", "replay_offsets.sh"], NOW), [], "the dry run goes on")
    with tempfile.TemporaryDirectory() as sd, tempfile.TemporaryDirectory() as d:
        for n in ("raise_generation.sh", "verify_rollups.sh"):
            open(os.path.join(sd, n), "w").close()
            os.chmod(os.path.join(sd, n), 0o755)
        with contextlib.redirect_stderr(io.StringIO()) as err:   # main() end to end: exit 2, nothing contacted
            rc = rd.main(["--from", "2026-12-16 08:00", "--to", "2026-12-16 10:00", "--yes-delete-raw", "--results", d,
                          "--scripts-dir", sd],
                         make_backend=lambda a: (_ for _ in ()).throw(AssertionError("contacted the cluster")),
                         kube=FakeKube(), now=lambda: NOW)
    eq(rc, 2)
    ok("replay_offsets.sh" in err.getvalue(), err.getvalue())
    ok(not any(x.dest in ("reset_script",) for x in rd.build_parser(rd.load_chaos())._actions), "no --reset-script any more")


@test
def d_range_rules(env):
    rd = env.mod("replay_drill")
    eq(rd.check_range("2026-12-16 08:00", "2026-12-16 10:00", NOW), None)
    ok(rd.check_range("2026-12-16 08:00", "2026-12-16 11:00", NOW), "three hours")
    ok(rd.check_range("2026-12-16 11:00", "2026-12-16 13:00", NOW), "the hour of 12:30 has not ended")
    ok(rd.check_range("2026-12-16 08:30", "2026-12-16 10:00", NOW), "whole hours")


@test
def d_failure_after_delete_leaves_connect_at_0(env):
    rd, d, f, a = make_drill(env)
    f.raise_rc = 6
    eq(d.execute(), 7)
    eq(f.connect, 0, "Connect stays at 0")
    n = f.names()
    ok("delete" in n and "apply" not in n, n)
    eq([c for c in f.calls if c[0] == "scale"], [("scale", 0)], "never scaled up again")
    ok(any("Connect IS AT 0" in l for l in d.log_lines), "the state is printed")


@test
def d_apply_exit_6_leaves_connect_at_0(env):
    for rc in (6, 5, 3):
        rd, d, f, a = make_drill(env)
        f.apply_rc = rc    # the fake has set the right offsets all the same: only the exit status says no
        eq(d.execute(), 7, f"apply exit {rc}")
        eq(f.connect, 0, f"apply exit {rc}")
        ok(("scale", 2) not in f.calls)


@test
def d_failure_before_delete_puts_connect_back(env):
    rd, d, f, a = make_drill(env)
    f.wait_connect_gone = lambda timeout=300: False
    eq(d.execute(), 5)
    eq(f.connect, 2)
    ok("delete" not in f.names())


@test
def d_plan_must_fit_the_rows(env):
    rd = env.mod("replay_drill")
    T = "partition\tcommitted\tlog_start\tlog_end\ttarget\tread_again\n"
    rows = rd.parse_replay_table(T + "0\t9000\t10\t9500\t900\t8100\n1\t-\t20\t9800\t20\t-\n2\t700\t5\t800\t-\t-\n")
    eq(rows[1]["committed"], None)
    eq(rows[0]["target"], 900)
    eq(rows[2]["target"], None)
    eq(rd.check_replay_plan(rows, {0: 1000, 1: 2000}), [], "earlier than our first offset is right")
    ok(rd.check_replay_plan(rows, {0: 800}), "target 900 above the first offset 800")
    ok(rd.check_replay_plan(rows, {2: 5}), "no target for a partition of the range")
    ok(rd.check_replay_plan(rows, {7: 5}), "partition missing from the plan")
    ok(rd.check_replay_plan({0: dict(committed=500, log_start=10, log_end=900, target=600, read_again=0)}, {0: 1000}),
       "target above the committed offset")
    ok(rd.check_replay_plan({0: dict(committed=None, log_start=10, log_end=900, target=15, read_again=None)}, {0: 1000}),
       "no committed offset: the target is the oldest record")
    for bad in ("", "x\ty\n", T + "0\t1\t2\n", T + "0\tx\t1\t2\t3\t4\n", T + "0\t1\t1\t2\t1\t0\n0\t1\t1\t2\t1\t0\n"):
        try:
            rd.parse_replay_table(bad)
        except ValueError:
            continue
        raise AssertionError(f"accepted {bad!r}")


@test
def d_plan_stops_before_the_delete(env):
    for rc in (3, 4, 5):
        rd, d, f, a = make_drill(env)
        f.plan_rc = rc
        eq(d.execute(), 5, f"plan exit {rc}")
        n = f.names()
        ok("delete" not in n and "apply" not in n and ("raise", 0) not in f.calls, n)
        eq(f.connect, 2, f"plan exit {rc}: Connect is put back")
        eq(n.count("plan"), 10 if rc == 3 else 1, "only exit 3 is tried again")


@test
def d_apply_with_other_targets_than_the_plan_stops(env):
    rd, d, f, a = make_drill(env)
    f.apply_time_first = {0: 800, 1: 1900, 2: 500}   # the script plans something else the second time
    eq(d.execute(), 7)
    eq(f.connect, 0)


@test
def d_plan_exit_3_is_tried_again(env):
    rd, d, f, a = make_drill(env)
    f.plan_rc_seq = [3, 3]     # a killed Connect leaves a member of the group for about a minute
    eq(d.execute(), 0)
    eq(f.names().count("plan"), 3)


@test
def d_target_above_the_first_offset_stops(env):
    rd, d, f, a = make_drill(env)
    f.time_first = {0: 1500, 1: 1900, 2: 500}   # partition 0: target 1500, first offset of the hours 1000
    eq(d.execute(), 5)
    ok("delete" not in f.names() and f.connect == 2)


@test
def d_outside_partition_moving_back_is_part_of_the_reset(env):
    rd, d, f, a = make_drill(env)
    eq(d.execute(), 0)       # partition 2 (not in the range) went from 700 back to 500: the script's target, not "unchanged"
    eq(f.committed[2] <= 800, True)
    rd2 = env.mod("replay_drill")
    ok(rd2.reset_shown({0: 900, 1: 1900, 2: 500}, {0: 9000, 1: 9500, 2: 700}, {0: 900, 1: 1900, 2: 500}))
    ok(not rd2.reset_shown({0: 900, 1: 1900, 2: 700}, {0: 9000, 1: 9500, 2: 700}, {0: 900, 1: 1900, 2: 500}),
       "the script's target for an outside partition must be what the group holds")


@test
def d_caught_up_is_a_check_of_its_own(env):
    rd, d, f, a = make_drill(env)
    f.caught_rc = 1
    eq(d.execute(), 1)
    ok(any("--caught-up" in n and not ok_ for n, ok_, _ in d.checks), d.checks)
    ok("drop_dbs" not in f.names(), "databases kept")


@test
def d_caught_up_waits_for_30_minutes_after_to(env):
    rd, d, f, a = make_drill(env)
    t = [rd.parse_hour("2026-12-16 10:00") + 600]      # the replay was over 10 minutes after --to
    slept = []
    d.now = lambda: t[0]
    d.sleep = lambda s: (slept.append(s), t.__setitem__(0, t[0] + s))
    a.no_stop_hours = True     # only the wait for --to is left
    eq(d.execute(), 0)
    ok(sum(slept) >= 1200, f"waited {sum(slept)} s")
    ok(t[0] >= rd.parse_hour("2026-12-16 10:00") + 1800, "--caught-up was run after the 30 minutes")


@test
def d_compare_catches_a_changed_offset_set(env):
    rd, d, f, a = make_drill(env)
    f.sig_after = {"0-0": (100, 100, 555), "0-1": (100, 100, 556)}
    eq(d.execute(), 1)
    ok("drop_dbs" not in f.names())


@test
def d_real_backend_runs_the_preflight_and_builds_its_sql(env):
    rd = env.mod("replay_drill")
    chaos = rd.load_chaos()
    a = drill_args(rd)
    b = rd.Backend(a, chaos)
    def pre():
        b.lab.shards, b.lab.replicas = 1, 2
    b.lab.preflight = pre
    b.lab.ch_ready_pods = lambda: {(0, 0): "p0", (0, 1): "p1"}
    sqls = []
    answers = iter([[["0", "1000"], ["1", "2000"]], [["3"]], [["::ffff:192.168.1.219"]], [["100", "100", "55"]],
                    [["100", "100", "55"]]])
    b.cl.ch = lambda pod, sql, timeout=0: sqls.append(sql) or next(answers)
    eq(b.min_offsets("2026-12-16 08:00", "2026-12-16 10:00"), {0: 1000, 1: 2000})
    eq(b.rows_without_offset("2026-12-16 08:00", "2026-12-16 10:00"), 3)
    eq(b.exporters("2026-12-16 08:00", "2026-12-16 10:00"), ["::ffff:192.168.1.219"])
    eq(b.signature("2026-12-16 08:00", "2026-12-16 10:00"), {"0-0": (100, 100, 55), "0-1": (100, 100, 55)})
    ok(all("time_received >= toDateTime('2026-12-16 08:00:00')" in q and "< toDateTime('2026-12-16 10:00:00')" in q
           for q in sqls), sqls)
    ok(not any("{" in q for q in sqls), "no unformatted placeholder in the SQL")
    eq((b.lab.shards, b.lab.replicas), (1, 2), "the grid was read before pods() was used")


@test
def d_real_run_gate_5_is_a_real_refused_call(env):
    rd, d, f, a = make_drill(env)
    eq(d.execute(), 0)
    ok(("raise", 2) in f.calls, f.calls)


@test
def d_backup_only_backs_up_and_deletes_nothing(env):
    rd, d, f, a = make_drill(env, real=False)
    a.backup_only = True
    eq(d.execute(), 0)
    n = f.names()
    ok("backup" in n and "drop_dbs" in n, n)
    ok("delete" not in n and "scale" not in n and ("raise", 0) not in f.calls, n)


@test
def d_sources_changed_after_connect_stopped_stops_before_the_delete(env):
    rd, d, f, a = make_drill(env)
    f.src_now = (11, 100)      # a late row was stored after the backup was taken
    eq(d.execute(), 5)
    n = f.names()
    ok("delete" not in n and ("raise", 0) not in f.calls, n)
    eq(f.connect, 2, "Connect is started again")


@test
def d_offsets_are_read_again_after_connect_stopped(env):
    rd, d, f, a = make_drill(env)
    f.minoff_after_stop = {0: 500, 1: 2000}   # a late row with a smaller offset
    f.time_first = {0: 700, 1: 1900, 2: 500}  # fits the old first offset (1000), not the new one (500)
    eq(d.execute(), 5, "the plan is checked against the offsets read after Connect stopped")
    ok("delete" not in f.names())


@test
def d_reset_without_a_committed_offset_stops(env):
    rd, d, f, a = make_drill(env)
    f.reset_drops = [1]
    eq(d.execute(), 7)
    eq(f.connect, 0)
    rd2 = env.mod("replay_drill")
    ok(not rd2.reset_shown({0: 500}, {0: 9000, 1: 9500}, {0: 500, 1: 2000}), "a missing committed offset is not a reset")
    ok(not rd2.reset_shown({0: 500, 1: 2000, 2: 7}, {0: 9000, 1: 9500, 2: 5}, {0: 500, 1: 2000}), "another partition moved")
    ok(rd2.reset_shown({0: 500, 1: 2000, 2: 5}, {0: 9000, 1: 9500, 2: 5}, {0: 500, 1: 2000}))


@test
def d_retention_unreadable_stops(env):
    rd, d, f, a = make_drill(env)
    f.retention = None
    eq(d.execute(), 5)
    ok("backup" not in f.names())


@test
def d_lag_wait_uses_the_end_offsets_of_the_start(env):
    rd = env.mod("replay_drill")
    rd2, d, f, a = make_drill(env)
    f.stuck = True       # Connect starts but never reaches the offsets that were in Kafka when it started
    a.replay_timeout = 100
    tick = [NOW]

    def clock():
        tick[0] += 20
        return tick[0]
    d.now = clock
    eq(d.execute(), 7)
    ok(any("RUNNING with 2 replica" in l for l in d.log_lines), "Connect was started: the text must not say it stays at 0")
    ok(not any("IS AT 0" in l for l in d.log_lines), d.log_lines[-4:])


@test
def d_failure_before_connect_start_says_it_is_at_0(env):
    rd, d, f, a = make_drill(env)
    f.raise_rc = 6
    eq(d.execute(), 7)
    ok(any("Connect IS AT 0" in l for l in d.log_lines))


@test
def d_the_real_error_is_kept(env):
    rd, d, f, a = make_drill(env)
    def boom(frm, to):
        raise ValueError("boom: replica gone")
    f.delete_hours = boom
    eq(d.execute(), 7)
    ok(any("ValueError: boom: replica gone" in l for l in d.log_lines), d.log_lines[-6:])
    eq(f.connect, 0)


@test
def d_sigterm_is_handled_like_ctrl_c(env):
    import signal
    rd, d, f, a = make_drill(env)
    old = signal.getsignal(signal.SIGTERM)
    try:
        handler = rd.install_sigterm()
        try:
            handler()
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("the handler did not raise KeyboardInterrupt")
    finally:
        signal.signal(signal.SIGTERM, old)
    # a Ctrl-C/SIGTERM after the delete: state kept, Connect at 0; before it: Connect put back
    rd, d, f, a = make_drill(env)
    f.delete_hours = lambda frm, to: (_ for _ in ()).throw(KeyboardInterrupt())
    eq(d.execute(), 7)
    eq(f.connect, 0)
    rd, d, f, a = make_drill(env)
    f.ingest_running = lambda: (_ for _ in ()).throw(KeyboardInterrupt())
    try:
        d.execute()
    except KeyboardInterrupt:
        pass
    eq(f.connect, 2, "interrupted before the delete: Connect is back")


@test
def d_real_backend_retention_outside_rows_and_usable_from(env):
    rd = env.mod("replay_drill")
    chaos = rd.load_chaos()
    b = rd.Backend(drill_args(rd), chaos)
    topic = lambda cfg: {"items": [{"metadata": {"name": "flows-raw"}, "spec": {"config": cfg}}]}
    b.cl.jget = lambda *a, **k: topic({"retention.ms": "172800000"})
    eq(b.retention_hours(), 48.0)
    b.cl.jget = lambda *a, **k: topic({})
    eq(b.retention_hours(), None, "no retention.ms: not guessed")
    b.cl.jget = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("no access"))
    eq(b.retention_hours(), None)
    sqls = []
    b.lab.shards, b.lab.replicas = 1, 1
    b.lab.ch_ready_pods = lambda: {(0, 0): "p0"}
    b.cl.ch = lambda pod, sql, timeout=0: sqls.append(sql) or [["0"]]
    b.outside_rows("2026-12-16 08:00", "2026-12-16 10:00", NOW - 600)
    b.ingest_finished_between(1000, 2000)
    ok("INTERVAL 24 HOUR" in sqls[0], sqls[0])
    ok("event_time < toDateTime(2000)" in sqls[1] and "<=" not in sqls[1], sqls[1])


@test
def d_lock_refuses_second_run(env):
    rd = env.mod("replay_drill")
    kube = FakeKube()
    kube.cms["sanzu-test-lock"] = {"owner": "chaos.py keeper-insert", "since": "1"}
    with tempfile.TemporaryDirectory() as d:
        reset = os.path.join(d, "reset")
        open(reset, "w").close()
        os.chmod(reset, 0o755)
        with contextlib.redirect_stderr(io.StringIO()):
          rc = rd.main(["--from", "2026-12-16 08:00", "--to", "2026-12-16 10:00", "--results", d],
                     make_backend=lambda a: (_ for _ in ()).throw(AssertionError("contacted the cluster")),
                     kube=kube, now=lambda: NOW)
    eq(rc, 2)
    ok("sanzu-test-lock" in kube.cms, "the other run's lock is left alone")


# ----------------------------------------------------------------------------------------------------------
# restore_drill.py: the raise before Connect starts. These tests never call main(): no cluster is contacted.
# ----------------------------------------------------------------------------------------------------------
class Done:
    def __init__(self, rc, out="", err=""):
        self.returncode, self.stdout, self.stderr = rc, out, err


def restore_drill_obj(env):
    rdl = env.mod("restore_drill")
    a = rdl.chaos.build_parser(positional=False).parse_args([])
    for k, v in dict(release="sanzu", chi="", secret="", scripts_dir="/x", dry_run=False, connect_deploy="sanzu-connect").items():
        setattr(a, k, v)
    d = rdl.Drill(a)
    calls = []
    d.cl.k = lambda *args, **kw: calls.append(args) or ""
    d.connect_replicas, d.scaled_down, d.hold_connect = 2, True, False
    return rdl, d, calls


@test
def r_failed_raise_keeps_connect_at_0(env):
    rdl, d, calls = restore_drill_obj(env)
    try:
        d.raise_generation(run=lambda *a, **k: Done(6, "", "a replica does not show it"))
    except rdl.RunError:
        pass
    else:
        raise AssertionError("a failed raise did not stop the drill")
    d.resume_connect()          # what main()'s finally does on every path
    ok(not any("scale" in c for c in calls), f"Connect was started: {calls}")
    ok(d.scaled_down, "still scaled down")


@test
def r_failed_check_keeps_connect_at_0(env):
    rdl, d, calls = restore_drill_obj(env)
    seq = [Done(0, "1797380000\n"), Done(5, "", "replicas differ")]
    try:
        d.raise_generation(run=lambda *a, **k: seq.pop(0))
    except rdl.RunError:
        pass
    d.resume_connect()
    ok(not any("scale" in c for c in calls), calls)


@test
def r_raise_then_connect_starts(env):
    rdl, d, calls = restore_drill_obj(env)
    seq = [Done(0, "1797380000\n"), Done(0)]
    argv = []
    d.raise_generation(run=lambda *a, **k: argv.append(a[0]) or seq.pop(0))
    eq(d.info["raised_generation"], 1797380000)
    ok("--reason" in argv[0] and "rollup restore drill" in argv[0] and "--wait-minutes" not in argv[0],
       f"default wait, reason given: {argv[0]}")
    ok("--check" in argv[1])
    d.resume_connect()
    ok(any("scale" in c for c in calls) and not d.scaled_down, calls)


@test
def r_a_small_lag_during_the_hold_is_not_caught_up(env):
    rdl, d, calls = restore_drill_obj(env)
    clock = [1000.0]
    rdl.now = lambda: clock[0]
    rdl.log = lambda *a: None
    rdl.time = types.SimpleNamespace(sleep=lambda s: clock.__setitem__(0, clock[0] + s))
    lag = lambda: 2048 if clock[0] < 1100 else 9000 if clock[0] < 2100 else 0      # small at first, grows in the hold, then gone
    d.lab.kafka = types.SimpleNamespace(read=lambda: {"pending": {0: lag()}})
    d.info["raise_time"], d.a.lag_ok = 990.0, 3000
    d.wait_backlog()
    ok(2100 <= clock[0] < 2200, f"returned at {clock[0]}: only after the hold and the backlog")
    d.info.pop("raise_time")
    clock[0] = 1000.0
    d.wait_backlog()
    eq(clock[0], 1000.0, "without a raise the lag alone decides")


@test
def r_failure_after_truncate_keeps_connect_at_0(env):
    rdl, d, calls = restore_drill_obj(env)
    # what drill() does just before the TRUNCATE: the hold; then the RESTORE fails and main()'s finally runs
    src = rdl.__source__
    ok(src.index("self.hold_connect = True\n        self.step = \"3 TRUNCATE + RESTORE\"") < src.index("sql = (f\"TRUNCATE TABLE"),
       "hold_connect is set before the TRUNCATE statement is built")
    d.hold_connect = True
    d.step = "3 TRUNCATE + RESTORE"
    lines = []
    rdl.log = lines.append
    d.resume_connect()
    ok(not any("scale" in c for c in calls), calls)
    ok(any("step 3 TRUNCATE + RESTORE" in l and "INCOMPLETE" in l for l in lines), lines)


@test
def r_nothing_truncated_connect_comes_back(env):
    rdl, d, calls = restore_drill_obj(env)
    d.resume_connect()   # a failure before the TRUNCATE: hold_connect is False
    ok(any("scale" in c for c in calls), calls)


@test
def r_sigterm_is_handled_like_ctrl_c(env):
    import signal
    rdl = env.mod("restore_drill")
    old = signal.getsignal(signal.SIGTERM)
    try:
        h = rdl.install_sigterm()
        try:
            h()
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("no KeyboardInterrupt")
    finally:
        signal.signal(signal.SIGTERM, old)


@test
def context_must_be_the_current_one(env):
    kh = env.kh
    ok(kh.context_refusal("lab", "other"), "different context refused")
    ok("replay_offsets.sh" in kh.context_refusal("lab", "other"), "the message names every script that uses the current one")
    eq(kh.context_refusal("lab", "lab"), None)
    eq(kh.context_refusal("", "other"), None, "no --context: the current one is used everywhere")


@test
def r_only_the_hold_of_the_raise_is_excused(env):
    rdl = env.mod("restore_drill")
    ok(rdl.hold_reason_generation('WARN claim is waiting reason="generation" partition=3'))
    ok(rdl.hold_reason_generation("claim is waiting reason=generation"))
    ok(not rdl.hold_reason_generation('claim is waiting reason="unit_missing"'))
    ok(not rdl.hold_reason_generation("claim is waiting"))
    src = rdl.__source__
    ok("or not hold_reason_generation(l)" in src, "claims() uses it")



PAST = "replay_offsets: PAST: every partition has passed."
VHDR = "hour\treplica\ttable\texporter\traw_minus_table_1\traw_minus_table_2\traw_minus_table_3\n"
SHORT = VHDR + "2026-12-16 10:00\t0-0\tflows_1m\t192.168.1.219\t3\t300\t4\n2026-12-16 10:00\t0-0\tflows_distinct_5m\t192.168.1.219\t2\t1\t0\n"
DOUBLE = VHDR + "2026-12-16 10:00\t0-0\tflows_5m\t192.168.1.219\t-3\t-300\t-4\n"


@test
def stop_range_includes_the_hour_of_the_stop(env):
    kh = env.kh
    t = calendar.timegm((2026, 12, 16, 10, 40, 0))
    f, to, note = kh.stop_range(t, None, t + 60)
    eq((kh.hour_text(f), kh.hour_text(to)), ("2026-12-16 09:00", "2026-12-16 11:00"), "the hour before and the hour of the stop")
    f, to, note = kh.stop_range(t, calendar.timegm((2026, 12, 16, 5, 20, 0)), t + 60)
    eq(kh.hour_text(f), "2026-12-16 05:00", "Connect was behind: from the oldest hour")
    ok("behind" in note, note)
    f, to, note = kh.stop_range(t, calendar.timegm((2026, 12, 1, 5, 20, 0)), t + 60)
    ok(f >= t + 60 - 6 * 86400, "never before 6 days ago")
    ok("6 days" in note, note)
    eq(kh.stop_due(t), calendar.timegm((2026, 12, 16, 11, 30, 0)), "the hour of the stop ended + 30 minutes")


@test
def stop_verify_is_judged_by_sign(env):
    kh = env.kh
    eq(kh.judge_verify(0, "")["status"], "pass")
    j = kh.judge_verify(1, SHORT)
    eq(j["status"], "rebuild")
    eq(len(j["short"]), 2)
    eq(kh.judge_verify(1, DOUBLE)["status"], "fail", "a rollup above raw: rows counted twice")
    eq(kh.judge_verify(1, SHORT + DOUBLE.split("\n", 1)[1])["status"], "fail", "one double among shortfalls")
    for rc in (2, 4, 5):
        eq(kh.judge_verify(rc, "")["status"], "fail", f"exit {rc}: not checked")
    eq(kh.judge_verify(1, "garbage")["status"], "fail")
    txt = "\n".join(kh.rebuild_text(j, "2026-12-16 09:00", "2026-12-16 11:00", "sanzu", "rel"))
    ok("flows_1m" in txt and "flows_distinct_5m" in txt and "2026-12-16 10:00" in txt and "verify_rollups.sh" in txt, txt)
    at = [txt.find(x) for x in ("scale deploy/rel-connect --replicas=0", "table flows_1m", "raise_generation.sh", "verify_rollups.sh")]
    ok(-1 not in at and at == sorted(at), f"stop Connect, rebuild, raise, check, in this order: {at}")


def run_stop_step(kh, t_stop, now0, verify_rc=0, verify_out="", caught=(0,), behind=None):
    clock = [now0]
    slept = []
    calls = []
    checks = []
    logs = []

    def script(name, args):
        if len(calls) > 200:
            raise AssertionError("--caught-up is asked for without end")
        calls.append((name, clock[0]))
        if name == "replay_offsets.sh":
            rc = caught[min(len([c for c in calls if c[0] == name]) - 1, len(caught) - 1)]
            return rc, "", "not yet" if rc else "after 11:40"
        return verify_rc, verify_out, ""
    def nap(s_):
        if len(slept) > 2000:
            raise AssertionError("a wait does not end (too many sleeps)")
        slept.append(s_)
        clock[0] += s_
    st = kh.stop_hours_step(t_stop, behind, lambda: clock[0], nap,
                            script, lambda n, o, d: checks.append((n, o, d)), logs.append, "sanzu", "sanzu")
    return st, calls, checks, logs, slept, clock


@test
def stop_step_waits_for_the_hour_and_30_minutes(env):
    kh = env.kh
    t = calendar.timegm((2026, 12, 16, 10, 40, 0))
    st, calls, checks, logs, slept, clock = run_stop_step(kh, t, t + 120)
    eq(st, "pass")
    ok(sum(slept) >= 3600 - 40 * 60 + 1800 - 120 - 60, f"waited {sum(slept)} s")
    ok(all(when >= kh.stop_due(t) for _, when in calls), "no script ran before the end of the hour of the stop + 30 minutes")
    eq([c[0] for c in calls], ["replay_offsets.sh", "verify_rollups.sh"], "--caught-up first, then verify_rollups.sh")


@test
def stop_step_caught_up_has_a_limit(env):
    kh = env.kh
    t = calendar.timegm((2026, 12, 16, 10, 40, 0))
    st, calls, checks, logs, slept, clock = run_stop_step(kh, t, kh.stop_due(t), caught=(1,))
    eq(st, "fail")
    ok(not checks[-1][1] and "--caught-up" in checks[-1][0], checks)
    ok(all(c[0] == "replay_offsets.sh" for c in calls), "verify_rollups.sh is not run before Connect is past the hours")
    ok(1100 <= clock[0] - kh.stop_due(t) <= 1400, "about 20 minutes")
    st, calls, checks, *_ = run_stop_step(kh, t, kh.stop_due(t), caught=(1, 1, 0))
    eq(st, "pass")


@test
def stop_step_names_shortfalls_and_does_not_fail_on_them(env):
    kh = env.kh
    t = calendar.timegm((2026, 12, 16, 10, 40, 0))
    st, calls, checks, logs, slept, clock = run_stop_step(kh, t, kh.stop_due(t), verify_rc=1, verify_out=SHORT)
    eq(st, "rebuild")
    ok(not any(not o for _, o, _ in checks), "a shortfall is not a failed check by itself")
    txt = "\n".join(logs)
    ok("REBUILD NEEDED" in txt and "flows_1m" in txt and "flows_distinct_5m" in txt, txt)
    ok("3" in txt and "300" in txt, "every difference is printed with its sign")
    st, calls, checks, logs, *_ = run_stop_step(kh, t, kh.stop_due(t), verify_rc=1, verify_out=DOUBLE)
    eq(st, "fail")
    ok(any(not o for _, o, _ in checks))
    st, calls, checks, logs, *_ = run_stop_step(kh, t, kh.stop_due(t), verify_rc=4)
    eq(st, "fail", "exit 4: nothing compared there")


@test
def stop_step_announcement_recommends_minute_40(env):
    kh = env.kh
    t = calendar.timegm((2026, 12, 16, 10, 0, 0))
    lines = "\n".join(kh.stop_hours_announcement(t, 1800))      # the stop at 10:30
    ok("at the earliest" in lines and "11:30" in lines, lines)
    ok("a start at" not in lines, "a stop at minute 30 needs no other start")
    late = "\n".join(kh.stop_hours_announcement(calendar.timegm((2026, 12, 16, 10, 50, 0)), 1800))   # the stop at 11:20
    ok("a start at 11:10" in late, late)


@test
def d_stop_hours_pass_rebuild_fail(env):
    rd, d, f, a = make_drill(env)
    eq(d.execute(), 0)
    ok(any(c[0] == "stop_script" and c[1] == "verify_rollups.sh" for c in f.calls), "verify_rollups.sh ran for the hours around the stop")
    args = [c for c in f.calls if c[0] == "stop_script" and c[1] == "replay_offsets.sh"][0][2]
    ok(rd.keeper_hit.hour_text(NOW) is not None)
    ok("--caught-up" in args and "--from" in args, args)
    rd, d, f, a = make_drill(env)
    f.stop_verify_rc, f.stop_verify_out = 1, SHORT
    eq(d.execute(), 3, "a shortfall: exit 3, not a pass and not a failure")
    ok("drop_dbs" not in f.names(), "databases kept")
    ok(any("REBUILD NEEDED" in l for l in d.log_lines))
    rd, d, f, a = make_drill(env)
    f.stop_verify_rc, f.stop_verify_out = 1, DOUBLE
    eq(d.execute(), 1)
    rd, d, f, a = make_drill(env)
    f.stop_verify_rc = 4
    eq(d.execute(), 1)
    # another check failing wins over "rebuild needed"
    rd, d, f, a = make_drill(env)
    f.stop_verify_rc, f.stop_verify_out = 1, SHORT
    f.caught_rc = 1
    eq(d.execute(), 1)


@test
def d_stop_range_uses_the_oldest_recent_row(env):
    rd, d, f, a = make_drill(env)
    f.behind_ts = calendar.timegm((2026, 12, 14, 3, 10, 0))
    eq(d.execute(), 0)
    args = [c for c in f.calls if c[0] == "stop_script" and c[1] == "verify_rollups.sh"][0][2]
    ok("2026-12-14 03:00" in args, args)
    n = f.names()
    ok(n.index("oldest_recent_raw") < f.calls.index(("scale", 0)), "read before Connect is stopped")


@test
def d_no_stop_hours_is_said(env):
    rd, d, f, a = make_drill(env)
    a.no_stop_hours = True
    eq(d.execute(), 0)
    ok("stop_script" not in f.names(), "nothing of the last step ran")
    txt = "\n".join(d.log_lines)
    ok("SKIPPED (--no-stop-hours)" in txt and "--caught-up" in txt and "verify_rollups.sh" in txt, txt)
    ok("NOT checked" in txt)


@test
def d_stop_hours_share_the_wait_with_to(env):
    rd, d, f, a = make_drill(env)
    t = [rd.parse_hour("2026-12-16 10:00") + 600]       # stop at 10:10: its hour ends at 11:00, +30 min = 11:30
    slept = []
    d.now = lambda: t[0]
    d.sleep = lambda s_: (slept.append(s_), t.__setitem__(0, t[0] + s_))
    asked = []
    real = f.replay_offsets

    def watch(mode, frm, to):
        if mode == "caught_up":
            asked.append(t[0])
        return real(mode, frm, to)
    f.replay_offsets = watch
    eq(d.execute(), 0)
    ok(asked and asked[0] >= rd.keeper_hit.stop_due(d.stop_ts),
       "one wait, for the later of the two: --caught-up of --to is not asked before the hour of the stop + 30 minutes")
    ok(4800 <= sum(slept) < 7200, f"waited up to 11:30 once: {sum(slept)}")


@test
def stop_rebuild_prints_the_documented_statements(env):
    kh = env.kh
    doc = open(os.path.join(os.path.dirname(os.path.dirname(HERE)), "docs", "rollups.md")).read()
    j = kh.judge_verify(1, SHORT)
    txt = "\n".join(kh.rebuild_text(j, "a", "b", "ns", "r", doc))
    ok("INSERT INTO sanzu.flows_1m_local" in txt and "--param_from='2026-12-16 10:00:00' --param_to='2026-12-16 11:00:00'" in txt, txt[:600])
    sql = kh.rebuild_sql(doc, "flows_1h")
    ok("flows_1h_local" in sql and "toStartOfHour(" in sql and "flows_1m_local" not in sql, sql[:300])


@test
def stop_rebuild_of_the_sketch_tables(env):
    kh = env.kh
    rows = VHDR + "".join(f"2026-12-16 10:00\t0-0\t{t}\t192.168.1.219\t2\t1\t0\n" for t in ("flows_distinct_5m", "flows_distinct_1h"))
    j = kh.judge_verify(1, rows)
    rollups, both = ROLLUP_BLOCK, BOTH_BLOCKS
    txt = "\n".join(kh.rebuild_text(j, "a", "b", "ns", "r", both))
    ok("no rebuild block" not in txt, txt)
    ok("INSERT INTO sanzu.flows_distinct_5m_local" in txt and "INSERT INTO sanzu.flows_distinct_1h_local" in txt, txt)
    hour = kh.rebuild_sql(both, "flows_distinct_1h")
    ok("toStartOfHour(" in hour and "FiveMinutes" not in hour and "distinct_5m" not in hour, hour)
    ok("toStartOfFiveMinutes(" in kh.rebuild_sql(both, "flows_distinct_5m"), "the 5m table as written")
    ok("distinct_reconcile_mv" in txt, "the refresh the document asks for")
    ok("flows_distinct" not in kh.rebuild_sql(both, "flows_1h"), "the rollups still come from their own block")
    txt = "\n".join(kh.rebuild_text(j, "a", "b", "ns", "r", rollups))     # no sketch block in the document
    ok("no rebuild block for flows_distinct_5m" in txt and "no rebuild block for flows_distinct_1h" in txt, txt)
    ok("INSERT INTO" not in txt and "distinct_reconcile_mv" not in txt, txt)


@test
def stop_range_ends_after_the_pods_are_gone(env):
    kh = env.kh
    t = calendar.timegm((2026, 12, 16, 10, 59, 30))
    f, to, _ = kh.stop_range(t, None, t + 600, t + 60)
    eq((kh.hour_text(f), kh.hour_text(to)), ("2026-12-16 09:00", "2026-12-16 12:00"), "the pods lived into the next hour")


@test
def stop_oldest_recent_raw_counts_inserted_parts_only(env):
    rd = env.mod("replay_drill")
    b = rd.Backend(drill_args(rd), rd.load_chaos())
    b.lab.shards, b.lab.replicas = 1, 1
    b.lab.ch_ready_pods = lambda: {(0, 0): "p0"}
    sqls = []
    b.cl.ch = lambda pod, sql, timeout=0: sqls.append(sql) or [["0", "0"]]
    eq(b.oldest_recent_raw(1000), None, "no part: none")
    rdl, d, calls = restore_drill_obj(env)
    d.lab.ch_ready_pods = lambda: {(0, 0): "p0"}
    d.ch = lambda pod, sql, *a, **k: sqls.append(sql) or [["2", "900"]]
    eq(d.oldest_recent_raw(1000), 900)
    for q in sqls:
        ok("level = 0" in q and "modification_time >= toDateTime(1000)" in q, q)


@test
def r_exit_status_and_last_lines(env):
    rdl = env.mod("restore_drill")
    good, bad = [("a", True, "")], [("a", False, "")]
    need = types.SimpleNamespace(rebuild_needed=True)
    rc, lines = rdl.finish(0, good, need)
    eq(rc, 3)
    ok(any("REBUILD NEEDED" in l for l in lines), lines)
    eq(rdl.finish(0, bad, need)[0], 1, "a failed check wins")
    eq(rdl.finish(2, good, need)[0], 2, "a failed run wins")
    rc, lines = rdl.finish(0, good, types.SimpleNamespace(skipped="SKIPPED (--no-stop-hours): x"))
    eq(rc, 0)
    ok(any("SKIPPED" in l for l in lines), "the skip is in the last lines")


@test
def d_stop_across_a_full_hour(env):
    rd, d, f, a = make_drill(env)
    d.now, d.sleep = fake_clock(rd.parse_hour("2026-12-16 10:00") + 3590)       # told to stop at 10:59:50
    gone = f.wait_connect_gone
    running = [1, 1, 0]
    f.wait_connect_gone = lambda timeout=300: (d.sleep(20), gone())[1]
    f.ingest_running = lambda: running.pop(0) if running else 0               # the last INSERT ends at 11:00:20
    eq(d.execute(), 0)
    eq((rd.keeper_hit.hour_text(d.stop_ts), d.gone_ts - d.stop_ts), ("2026-12-16 10:00", 30))
    args = [c for c in f.calls if c[0] == "stop_script" and c[1] == "verify_rollups.sh"][0][2]
    ok("2026-12-16 09:00" in args and "2026-12-16 12:00" in args, f"from the hour before 10:59:50, to the end of 11:00: {args}")
    ok(d.now() >= rd.parse_hour("2026-12-16 12:00") + 1800, "waits for the hour in which the stop ended")


@test
def r_stop_across_a_full_hour(env):
    rdl, d, calls = restore_drill_obj(env)
    clock, nap = fake_clock(calendar.timegm((2026, 12, 16, 10, 59, 50)))
    old = rdl.now, rdl.time
    running = [1, 1, 0]
    try:
        rdl.now, rdl.time = clock, types.SimpleNamespace(sleep=nap)
        d.wait_no_connect = lambda: nap(20)
        d.lab.ch_ready_pods = lambda: {(0, 0): "p0"}
        d.ch = lambda pod, sql, *a, **k: [[str(running.pop(0) if running else 0)]]
        d.wait_stopped()
        eq(d.gone_ts, calendar.timegm((2026, 12, 16, 11, 0, 20)), "after the pods AND the last INSERT")
    finally:
        rdl.now, rdl.time = old


def run_restore_main(env, audit):
    """restore_drill.main() as a DRY RUN (no --yes-destroy-rollups) on a fake Drill: nothing is contacted."""
    import signal
    rdl = env.mod("restore_drill")

    class FakeDrill:
        def __init__(self, a):
            assert a.dry_run, "this test never asks for the real drill"
            self.a, self.checks, self.info = a, [("x", True, "")], {}
            self.cl = types.SimpleNamespace(k=FakeKube(), ns=a.namespace)

        def raise_script(self): return "/nonexistent/raise_generation.sh"
        def preflight(self): pass
        def plan(self): pass
        def audit(self, *a, **k): audit(self)
        def claims(self, logs): pass
        def resume_connect(self): pass

    stream = types.SimpleNamespace(start=lambda: None, stop=lambda: [])
    old = signal.getsignal(signal.SIGTERM)
    out = io.StringIO()
    old_log, rdl.log = rdl.log, rdl.chaos.log      # an earlier test may have replaced it; the report file needs the real one
    try:
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out):
            rc = rdl.main(["--results", tmp], make_drill=FakeDrill, make_streamer=lambda *a: stream)
            text = "".join(open(os.path.join(tmp, n)).read() for n in os.listdir(tmp) if n.endswith(".txt"))
    finally:
        rdl.log = old_log
        signal.signal(signal.SIGTERM, old)
    return rc, text


@test
def r_main_exits_3_when_a_rebuild_is_needed(env):
    rc, text = run_restore_main(env, lambda d: setattr(d, "rebuild_needed", True))
    eq(rc, 3)
    ok("REBUILD NEEDED" in text, text[-400:])


@test
def r_main_says_the_skip(env):
    rc, text = run_restore_main(env, lambda d: setattr(d, "skipped", "SKIPPED (--no-stop-hours): run later"))
    eq(rc, 0)
    ok("SKIPPED (--no-stop-hours): run later" in text, text[-400:])


@test
def stop_gates_of_both_drills(env):
    kh = env.kh
    clock, nap = fake_clock(NOW)
    eq(kh.lag_gate(lambda: 3000, 3000, clock, nap), (True, 3000), "at the limit is caught up")
    clock, nap = fake_clock(NOW)
    eq(kh.lag_gate(lambda: 9999, 3000, clock, nap), (False, 9999))
    ok(clock() - NOW >= 60, "asked for 60 seconds")


class ReachedTheStop(Exception):
    pass


def restore_stop_obj(env, lags):
    """A restore drill on stubs, its real drill() up to the stop: the first thing after the gate raises ReachedTheStop, so
    no test ever gets to the scale, the TRUNCATE or anything else."""
    rdl, d, calls = restore_drill_obj(env)
    d.a.dry_run, d.a.no_stop_hours, d.a.lag_ok = False, False, 3000
    d.a.backup_cronjob, d.a.backup_timeout, d.a.margin = "c", 1, 300
    d.cl.k = lambda *args, **kw: calls.append(args) or "-> sanzu_backup/20261216T100000Z/ BACKUP_CREATED"
    d.buckets = lambda: {}
    d.compare_raw = lambda *a: (1, [])
    seq = list(lags)
    d.lab.kafka = types.SimpleNamespace(read=lambda: {"pending": {0: seq.pop(0) if len(seq) > 1 else seq[0], 1: -5}})

    def reached(*a, **k):
        raise ReachedTheStop()
    d.oldest_recent_raw = reached
    d.ch = d.admin = reached
    return rdl, d, calls


def with_fake_time(rdl, fn):
    clock, nap = fake_clock(NOW)
    old = rdl.now, rdl.time
    try:
        rdl.now = clock
        rdl.time = types.SimpleNamespace(sleep=nap, gmtime=time.gmtime, strptime=time.strptime, strftime=time.strftime)
        return fn()
    finally:
        rdl.now, rdl.time = old


@test
def r_lag_stops_the_drill_before_the_scale(env):
    rdl, d, calls = restore_stop_obj(env, [9999])
    try:
        with_fake_time(rdl, lambda: d.drill(None))
    except rdl.RunError as e:
        ok("Connect is behind (lag 9999, limit 3000)" in str(e), str(e))
    else:
        raise AssertionError("did not stop")
    ok(not any("scale" in c for c in calls), calls)


@test
def r_lag_that_falls_within_60_s_goes_on(env):
    rdl, d, calls = restore_stop_obj(env, [9999, 9000, 100])
    try:
        with_fake_time(rdl, lambda: d.drill(None))
    except ReachedTheStop:
        return
    raise AssertionError("did not reach the stop")


@test
def r_preflight_gate(env):
    rdl, d, calls = restore_stop_obj(env, [9999])
    d.lab.preflight = lambda: None
    d.replicas = lambda: {(0, 0): "p0"}
    d.ch = lambda pod, sql, params=None, timeout=600: [["a"]]
    cj = {"spec": {"schedule": "x", "jobTemplate": {"spec": {"template": {"spec": {"containers": [
        {"env": [{"name": "CLUSTER", "value": "sanzu"}]}]}}}}}}
    d.cl.jget = lambda *a, **k: cj if "cronjob" in a else {"items": []} if "hpa" in a else {"spec": {"replicas": 2}}
    d.a.ch_cluster = ""

    def refused(text):
        try:
            with_fake_time(rdl, d.preflight)
        except rdl.RunError as e:
            ok(text in str(e), str(e))
        else:
            raise AssertionError("the preflight did not refuse: " + text)
    refused("Connect is behind")
    d.lab.kafka = types.SimpleNamespace(read=lambda: {"pending": {0: 0}})
    with_fake_time(rdl, d.preflight)
    d.a.dry_run = True      # the dry run only says it
    d.lab.kafka = types.SimpleNamespace(read=lambda: {"pending": {0: 9999}})
    with_fake_time(rdl, d.preflight)


@test
def d_lag_in_the_preflight_stops_before_anything(env):
    rd, d, f, a = make_drill(env)
    f.lag = 9999
    eq(d.execute(), 5)
    n = f.names()
    ok("backup" not in n and "scale" not in n and "delete" not in n, n)
    ok(any("Connect is behind (lag 9999, limit 3000)" in l for l in d.log_lines))


@test
def d_lag_after_the_backup_stops_before_the_scale(env):
    rd, d, f, a = make_drill(env)
    real = f.backup_shard

    def backup(*args):
        f.lag = 9999       # half an hour later Connect is behind
        return real(*args)
    f.backup_shard = backup
    eq(d.execute(), 5)
    n = f.names()
    ok("backup" in n and "scale" not in n and "delete" not in n, n)


@test
def d_lag_that_falls_within_60_s_goes_on(env):
    rd, d, f, a = make_drill(env)
    f.lag_seq = [9999, 9999, 10]
    eq(d.execute(), 0)


@test
def d_dry_run_only_says_the_lag(env):
    rd, d, f, a = make_drill(env, real=False)
    f.lag = 9999
    eq(d.execute(), 0)
    txt = "\n".join(d.log_lines)
    ok("would refuse" in txt, txt[-600:])


@test
def r_real_drill_needs_the_scripts_of_the_last_step(env):
    rdl = env.mod("restore_drill")
    a = types.SimpleNamespace(dry_run=False, no_stop_hours=False)
    with tempfile.TemporaryDirectory() as sd:
        raise_ = os.path.join(sd, "raise_generation.sh")
        open(raise_, "w").close()
        os.chmod(raise_, 0o755)
        msg = rdl.refusal(a, raise_)
        ok(msg and "replay_offsets.sh" in msg and "verify_rollups.sh" in msg, msg)
        eq(rdl.refusal(types.SimpleNamespace(dry_run=False, no_stop_hours=True), raise_), None, "--no-stop-hours needs neither")
        eq(rdl.refusal(types.SimpleNamespace(dry_run=True, no_stop_hours=False), raise_), None, "the dry run goes on")
        for n in ("replay_offsets.sh", "verify_rollups.sh"):
            open(os.path.join(sd, n), "w").close()
            os.chmod(os.path.join(sd, n), 0o755)
        eq(rdl.refusal(a, raise_), None)


@test
def r_stop_hours_step_in_the_restore_drill(env):
    rdl, d, calls = restore_drill_obj(env)
    d.a.no_stop_hours = False
    d.stop_ts = time.time() - 7200       # the due time has passed: no waiting
    d.stop_oldest = None
    answers = {"replay_offsets.sh": (0, "", "ok"), "verify_rollups.sh": (1, SHORT, "")}
    d.run_script = lambda n, args: answers[n]
    d.stop_hours()
    eq(d.rebuild_needed, True)
    eq(d.info["stop_hours"], "rebuild")
    answers["verify_rollups.sh"] = (0, "", "")
    d.stop_hours()
    eq(d.rebuild_needed, False)
    d.a.no_stop_hours = True
    d.stop_hours()
    ok("SKIPPED (--no-stop-hours)" in d.skipped, d.skipped)


@test
def r_real_drill_refuses_without_the_script(env):
    rdl, d, calls = restore_drill_obj(env)
    d.a.no_stop_hours = True     # only the raise script is asked for here
    ok(rdl.refusal(d.a, "/nonexistent/raise_generation.sh"), "the real drill must refuse")
    d.a.dry_run = True
    eq(rdl.refusal(d.a, "/nonexistent/raise_generation.sh"), None, "the dry run goes on")


# ----------------------------------------------------------------------------------------------------------
# tests/helm/kind/storage_check.sh: the sink schema checks, run with stubbed kubectl/ClickHouse
# ----------------------------------------------------------------------------------------------------------
import subprocess

STORAGE_CHECK = os.path.join(os.path.dirname(os.path.dirname(HERE)), "tests", "helm", "kind", "storage_check.sh")


def sink_block(env):
    """The lines between the two marker comments of storage_check.sh (the file itself runs a whole kind test)."""
    src = open(env.path_override or STORAGE_CHECK).read().splitlines()
    a = next(i for i, l in enumerate(src) if l.startswith("# --- sink schema checks begin"))
    b = next(i for i, l in enumerate(src) if l.startswith("# --- sink schema checks end"))
    return "\n".join(src[a:b + 1])


def run_sink_checks(env, answers, with_migration=True, raise_out=None, raise_rc=0):
    """answers: {substring of the SQL: output}. -> (rc, stderr)."""
    block = sink_block(env)
    with tempfile.TemporaryDirectory() as d:
        os.makedirs(os.path.join(d, "clickhouse", "migrations"))
        if with_migration:
            open(os.path.join(d, "clickhouse", "migrations", "0216_dedup_windows.sql"), "w").close()
        script = os.path.join(d, "clickhouse", "raise_generation.sh")
        out = raise_out if raise_out is not None else \
            "raise_generation: 2 of 2 replica(s) answer (replica, generation, usable from):\\nraise_generation: all replicas show generation 0; the highest in raw is 0."
        with open(script, "w") as f:
            f.write(f"#!/bin/sh\nprintf '{out}\\n' >&2\nexit {raise_rc}\n")
        os.chmod(script, 0o755)
        lines = ["chi_pods() { printf 'chi-0\\nchi-1\\n'; }", "NS=sanzu REL=sanzu", "note() { echo \"NOTE $*\" >&2; }",
                 "phase() { :; }", "die() { echo \"DIE $*\" >&2; exit 1; }",
                 "wait_for() { shift 2; \"$@\" || die \"timed out: $*\"; }"]
        cases = "\n".join(f"        *{k!r}*) printf '%b\\n' {v!r} ;;" for k, v in answers.items())
        lines.append("chq() { local q=${2:-$1}; case \"$q\" in\n" + cases + "\n        *) echo \"UNEXPECTED QUERY $q\" >&2; return 1 ;; esac; }")
        lines.append(block)
        lines.append("sink_checks")
        p = subprocess.run(["bash", "-c", "\n".join(lines)], cwd=d, capture_output=True, text=True, timeout=60)
        return p.returncode, p.stderr


GOOD = {
    "name = 'sanzu_unit'": "flows:UInt64\nflows_local:UInt64",
    "PROJECTION prov_units": "1\t0",
    "system.mutations": "0",
    "system.parts WHERE database": "0",
    "replicated_deduplication_window = 250000": "6",
}


@test
def h4_sink_checks_pass_and_skip(env):
    rc, err = run_sink_checks(env, GOOD)
    eq(rc, 0, err)
    ok("generation 0 on all 2 replicas" in err, err)
    rc, err = run_sink_checks(env, {}, with_migration=False)
    eq(rc, 0, err)
    ok("skipped: migration 0216 is not in this tree" in err, err)


@test
def h4_sink_checks_fail_on_each_defect(env):
    for name, patch, want in [
        ("sanzu_unit UInt32", {"name = 'sanzu_unit'": "flows:UInt32\nflows_local:UInt64"}, "sanzu_unit is not UInt64"),
        ("prov_bm still there", {"PROJECTION prov_units": "1\t1"}, "prov_bm"),
        ("prov_units missing", {"PROJECTION prov_units": "0\t0"}, "prov_bm"),
        ("a part without prov_units", {"system.parts WHERE database": "3"}, "units_everywhere"),
        ("windows not 250000", {"replicated_deduplication_window = 250000": "5"}, "of the six tables"),
    ]:
        rc, err = run_sink_checks(env, dict(GOOD, **patch))
        ok(rc == 1 and want in err, f"{name}: rc {rc}: {err}")
    rc, err = run_sink_checks(env, GOOD, raise_out="raise_generation: all replicas show generation 7; x")
    ok(rc == 1 and "not generation 0" in err, err)
    rc, err = run_sink_checks(env, GOOD, raise_rc=5)
    ok(rc == 1 and "--check failed" in err, err)
    rc, err = run_sink_checks(env, GOOD, raise_rc=3)   # Connect is running: the table is printed, then exit 3
    eq(rc, 0, "exit 3 (Connect running) after the table is not a failure: " + err)
    rc, err = run_sink_checks(env, GOOD, raise_out="raise_generation: 1 of 2 replica(s) answer\\nraise_generation: all replicas show generation 0;")
    ok(rc == 1 and "not all 2 replicas answered" in err, err)


# ----------------------------------------------------------------------------------------------------------
# rule removed -> test fails

# ----------------------------------------------------------------------------------------------------------
# Mutants: remove one rule, the named tests must fail
# ----------------------------------------------------------------------------------------------------------
mutant("no clock widening", "keeper_hit",
       [('lo, hi = iv["last_ok"] - skew, iv["first_bad"] + skew', 'lo, hi = iv["last_ok"], iv["first_bad"]')],
       ["clock_difference_turns_a_into_unclear"])
mutant("no second proof of b (raw unit)", "keeper_hit",
       [('if tok and ins["token"] not in successful:', "if False:")],
       ["class_b_by_raw_unit_without_part"])
mutant("a successful retry no longer voids the raw-unit proof", "keeper_hit",
       [('if tok and ins["token"] not in successful:', "if tok:")],
       ["successful_retry_voids_raw_unit_proof"])
mutant("raw rows of another shard count as proof", "keeper_hit",
       [("raw_units.get(raw_key(tok), 0) > 0", "any(k[3] == raw_key(tok)[3] and n > 0 for k, n in raw_units.items())")],
       ["raw_unit_of_another_shard_is_no_proof", "raw_unit_of_another_partition_or_day_is_no_proof"])
mutant("a unit of another partition or day counts as proof", "keeper_hit",
       [("raw_units.get(raw_key(tok), 0) > 0",
         "any(k[0] == tok[\"shard\"] and k[3] == raw_key(tok)[3] and n > 0 for k, n in raw_units.items())")],
       ["raw_unit_of_another_partition_or_day_is_no_proof"])
mutant("the raw proof counts one token twice", "keeper_hit",
       [('allow_raw=ins.get("token") not in credited)', "allow_raw=True)")], ["raw_proof_counts_a_token_once"])
mutant("a part_log row does not prove b after first_bad", "keeper_hit",
       [("proof = stored_proof(ins, parts_by_qid, raw_units, successful, allow_raw=False)  # its own part_log row only",
         "proof = None")], ["own_part_log_row_proves_b_even_after_first_bad"])
mutant("class d counts as a hit", "keeper_hit",
       [('return bool(res["a"] or res["b"])', 'return bool(res["a"] or res["b"] or res["d"])')],
       ["only_d_is_a_miss_with_exit_3", "class_d_refused"])
mutant("a miss exits 0", "keeper_hit",
       [('    if not hit(res):\n        return KEEPER_RETURN_CODES["no_hit"]', "    pass")],
       ["only_d_is_a_miss_with_exit_3", "exit_codes"])
mutant("the gap is not unclear", "keeper_hit",
       [("if lo <= s <= hi:", "if False:")],
       ["class_unclear_inside_gap"])
mutant("lock never refuses", "keeper_hit",
       [("            raise LockBusy(", "            return\n            raise LockBusy(")],
       ["lock_refuses_second_run"])
mutant("waiting claims allowed after the window", "keeper_hit",
       [("t > recovery_end + grace", "False")],
       ["waiting_claims_window"])
mutant("a counted short rollup passes", "keeper_hit",
       [('return "short_counted", False,', 'return "short_counted", True,')],
       ["rollup_short_is_a_finding_even_when_counted"])


mutant("a foreign exporter does not stop D", "replay_drill",
       [("not foreign and not nooff,", "True,")], ["d_foreign_exporter_stops_with_4"])
mutant("a missing Kafka offset does not stop D", "replay_drill",
       [("elif oldest[p] > m:", "elif False:")], ["d_missing_kafka_offset_stops"])
mutant("retention is not checked", "replay_drill",
       [("if left < min_left_h:", "if False:")], ["d_too_little_retention_stops"])
mutant("the backup is not compared", "replay_drill",
       [('if not (r["src"] == r["copy"] == r["restored"]):', "if False:")], ["d_backup_checksum_differs_stops_before_delete"])
mutant("the real run starts without replay_offsets.sh in the tree", "replay_drill",
       [('"verify_rollups.sh", "replay_offsets.sh") if', '"verify_rollups.sh") if')], ["d_real_run_needs_replay_offsets_in_the_tree"])
mutant("Connect is scaled back after a failure after the delete", "replay_drill",
       [("if not self.deleted:  # nothing was deleted", "if True:  # nothing was deleted")],
       ["d_failure_after_delete_leaves_connect_at_0", "d_apply_exit_6_leaves_connect_at_0"])
mutant("a failed raise does not stop Connect from starting", "replay_drill",
       [("if rc != 0 or not out.isdigit():", "if False:"), ("self.new_gen = int(out)", "self.new_gen = int(out or 0)")],
       ["d_failure_after_delete_leaves_connect_at_0"])
mutant("a target above the committed offset goes on", "replay_drill",
       [('elif r["committed"] is not None and r["target"] > r["committed"]:', "elif False:")], ["d_plan_must_fit_the_rows"])
mutant("a target above the first offset goes on", "replay_drill",
       [('elif r["target"] > first:', "elif False:")], ["d_plan_must_fit_the_rows", "d_target_above_the_first_offset_stops"])
mutant("the plan of replay_offsets.sh is skipped", "replay_drill",
       [('            self.plan_reset()\n            self.done("plan the group reset")', '            self.done("plan the group reset")')],
       ["d_happy_path_order", "d_plan_stops_before_the_delete", "d_target_above_the_first_offset_stops"])
mutant("plan exit 4 goes on", "replay_drill",
       [('        if rc != 0:\n            raise Stop(f"replay_offsets.sh plan exit', '        if rc not in (0, 4):\n            raise Stop(f"replay_offsets.sh plan exit')],
       ["d_plan_stops_before_the_delete"])
mutant("plan exit 3 is not tried again", "replay_drill",
       [("            if rc != 3:\n                break", "            break")], ["d_plan_exit_3_is_tried_again", "d_plan_stops_before_the_delete"])
mutant("--apply runs before the raise", "replay_drill",
       [('            t_raise = self.now()\n            rc, out, err = b.raise_generation("replay drill: raw hours deleted")',
         '            self.reset_group()\n            t_raise = self.now()\n            rc, out, err = b.raise_generation("replay drill: raw hours deleted")')],
       ["d_happy_path_order"])
mutant("apply exit 6 starts Connect", "replay_drill",
       [('        if rc != 0:\n            raise Stop(f"replay_offsets.sh --apply exit', '        if rc not in (0, 6):\n            raise Stop(f"replay_offsets.sh --apply exit')],
       ["d_apply_exit_6_leaves_connect_at_0"])
mutant("apply with other targets than the plan goes on", "replay_drill",
       [("        if targets != plan_targets(self.plan_rows):", "        if False:")], ["d_apply_with_other_targets_than_the_plan_stops"])
mutant("the read-back only looks at the partitions of the range", "replay_drill",
       [("        targets = plan_targets(rows)\n        if targets !=", "        targets = {p: t for p, t in plan_targets(rows).items() if p in self.minoff}\n        if False and targets !=")],
       ["d_outside_partition_moving_back_is_part_of_the_reset"])
mutant("--caught-up is not a check", "replay_drill",
       [('is past the hours)", rc == 0,', 'is past the hours)", True,')], ["d_caught_up_is_a_check_of_its_own"])
mutant("--caught-up does not wait for the 30 minutes", "replay_drill",
       [("        while self.now() < due:", "        while False:")], ["d_caught_up_waits_for_30_minutes_after_to"])
mutant("the context message leaves out replay_offsets.sh", "keeper_hit",
       [("verify_rollups.sh, replay_offsets.sh) use", "verify_rollups.sh) use")], ["context_must_be_the_current_one"])
mutant("the replay drill ignores the lock", "replay_drill",
       [("        lock.acquire()\n    except (keeper_hit.LockBusy, chaos.RunError) as e:", "        pass\n    except (keeper_hit.LockBusy, chaos.RunError) as e:")],
       ["d_lock_refuses_second_run"])


mutant("Connect starts after a failed raise", "restore_drill",
       [("self.hold_connect = True\n        t = now()", "self.hold_connect = False\n        t = now()")],
       ["r_failed_raise_keeps_connect_at_0", "r_failed_check_keeps_connect_at_0"])
mutant("the real restore drill starts without raise_generation.sh", "restore_drill",
       [("if not a.dry_run and not os.access(script, os.X_OK):", "if False:")],
       ["r_real_drill_refuses_without_the_script"])


mutant("sink checks: UInt32 is accepted", "storage_check.sh",
       [('[ "$got" = "flows:UInt64 flows_local:UInt64 " ] ||', 'true ||')], ["h4_sink_checks_fail_on_each_defect"])
mutant("sink checks: prov_bm may stay", "storage_check.sh",
       [("[ \"$got\" = $'1\\t0' ] ||", "true ||")], ["h4_sink_checks_fail_on_each_defect"])
mutant("sink checks: parts without prov_units pass", "storage_check.sh",
       [('[ "$got" = 0 ] || die "$p: $got active part(s)', 'true || die "$p: $got active part(s)'),
        ('wait_for "$p: every active part of flows_local has prov_units" 300 units_everywhere "$p"', "true")],
       ["h4_sink_checks_fail_on_each_defect"])
mutant("sink checks: exit 3 of --check (Connect running) fails the upgrade", "storage_check.sh",
       [('{ [ "$rc" = 0 ] || [ "$rc" = 3 ]; } ||', '[ "$rc" = 0 ] ||')], ["h4_sink_checks_pass_and_skip", "h4_sink_checks_fail_on_each_defect"])
mutant("sink checks: generation is not checked", "storage_check.sh",
       [("grep -q 'all replicas show generation 0;'", "grep -q 'replicas show'")], ["h4_sink_checks_fail_on_each_defect"])


mutant("the real backend never reads the ClickHouse grid", "replay_drill",
       [("    def pods(self):\n        self.prepare()", "    def pods(self):\n        pass")],
       ["d_real_backend_runs_the_preflight_and_builds_its_sql"])


mutant("last_ok from the survivor alone", "keeper_hit",
       [("out.append(dict(iv, last_ok=min(iv[\"last_ok\"], max(ok_t)) if ok_t else iv[\"last_ok\"]))", "out.append(dict(iv))")],
       ["last_ok_comes_from_a_working_quorum_not_the_survivor_alone"])
mutant("a quorum needs no leader", "keeper_hit",
       [("out.append((g, answers >= 2 and leader))", "out.append((g, answers >= 2))")],
       ["two_followers_without_a_leader_are_no_quorum", "a_follower_victim_stopping_first_keeps_the_quorum_working"])
mutant("one answering pod is a quorum", "keeper_hit",
       [("out.append((g, answers >= 2 and leader))", "out.append((g, answers >= 1 and leader))")],
       ["a_leader_alone_is_no_quorum"])
mutant("answers never expire", "keeper_hit",
       [("g - lst[i][0] <= valid and", "")], ["last_ok_comes_from_a_working_quorum_not_the_survivor_alone"])
mutant("other pods' clocks are ignored", "keeper_hit",
       [("adj = {pod: [(t - offsets.get(pod, 0.0), st) for t, st in lst] for pod, lst in states_by_pod.items()}",
         "adj = {pod: [(t, st) for t, st in lst] for pod, lst in states_by_pod.items()}")], ["clock_offsets_move_the_other_pods"])
mutant("a second loss ignores the delete time", "keeper_hit",
       [("if idx >= 1:", "if False:")], ["a_second_loss_uses_the_delete_time"])
mutant("the first loss uses the delete time", "keeper_hit",
       [("if idx >= 1:", "if idx >= 0:")], ["a_second_loss_uses_the_delete_time"])
mutant("unparsable samples pass the check before the delete", "keeper_hit",
       [("    if any(ok for _, ok in tl):\n        return True, \"\"", "    if True:\n        return True, \"\"")],
       ["samples_without_a_usable_time_stop_before_the_delete"])


mutant("gate 5 of the dry run makes a real call", "replay_drill",
       [('rc, out, err = b.raise_generation("", check=True)\n            how = "--check"', 'rc, out, err = b.raise_generation("x")\n            how = "--check"')],
       ["d_dry_run_changes_nothing"])
mutant("--backup-only does not back up", "replay_drill",
       [("                if a.backup_only:\n                    self.backup()", "                if a.backup_only:\n                    pass")],
       ["d_backup_only_backs_up_and_deletes_nothing"])
mutant("the sources are not compared after Connect stopped", "replay_drill",
       [("if not self.add(\"the sources still equal the backup after Connect stopped\", not diff,", "if not self.add(\"the sources still equal the backup after Connect stopped\", True,")],
       ["d_sources_changed_after_connect_stopped_stops_before_the_delete"])
mutant("the first offsets are not read again", "replay_drill",
       [("        self.minoff = minoff\n        now_sums", "        now_sums")], ["d_offsets_are_read_again_after_connect_stopped"])
mutant("a missing committed offset passes the reset check", "replay_drill",
       [("if any(committed.get(p) != t for p, t in targets.items()):", "if any(committed.get(p, t) != t for p, t in targets.items()):")],
       ["d_reset_without_a_committed_offset_stops"])
mutant("retention falls back to 48 h", "replay_drill",
       [("        bad.append(\"the topic's retention.ms cannot be read (KafkaTopic spec.config): not guessed\")\n        retention_h = 0",
         "        retention_h = 48")], ["d_retention_unreadable_stops"])
mutant("the lag wait ends at once", "replay_drill",
       [("            if not behind:\n                return", "            if True:\n                return")], ["d_lag_wait_uses_the_end_offsets_of_the_start"])
mutant("the failure text always says Connect is at 0", "replay_drill",
       [('if n == 0 or (n is None and "start Connect" not in self.state["done"]):', "if True:")],
       ["d_lag_wait_uses_the_end_offsets_of_the_start"])
mutant("the real error is replaced", "replay_drill",
       [('raise Stop(f"{type(e).__name__}: {e}" if str(e) else type(e).__name__, EXIT["after_delete"]) from e',
         'raise Stop("the run itself failed after the delete", EXIT["after_delete"]) from e')], ["d_the_real_error_is_kept"])
mutant("SIGTERM is not handled", "replay_drill",
       [("        raise KeyboardInterrupt()\n    signal.signal", "        return\n    signal.signal")], ["d_sigterm_is_handled_like_ctrl_c"])
mutant("outside rows reach back to the raw TTL", "replay_drill",
       [("time_received >= toDateTime('{frm}:00') - INTERVAL 24 HOUR \"\n                f\"AND time_received", "time_received >= toDateTime('2000-01-01 00:00:00') \"\n                f\"AND time_received")],
       ["d_real_backend_retention_outside_rows_and_usable_from"])
mutant("an INSERT ending at usable_from counts", "replay_drill",
       [("AND event_time < \"", "AND event_time <= \"")], ["d_real_backend_retention_outside_rows_and_usable_from"])


mutant("hold_connect is set only in the raise step", "restore_drill",
       [('        self.hold_connect = True\n        self.step = "3 TRUNCATE + RESTORE"\n', '        self.step = "3 TRUNCATE + RESTORE"\n')],
       ["r_failure_after_truncate_keeps_connect_at_0"])
mutant("restore_drill ignores SIGTERM", "restore_drill",
       [("        raise KeyboardInterrupt()\n    signal.signal", "        return\n    signal.signal")], ["r_sigterm_is_handled_like_ctrl_c"])


mutant("keeper-insert starts without sanzu_unit", "chaos",
       [('"AND name = \'sanzu_unit\'")[0][0] == "0"]', '"AND name = \'sanzu_unit\'")[0][0] == "-1"]')],
       ["keeper_insert_refuses_without_sanzu_unit"])
mutant("the sanzu_unit check is not called", "chaos",
       [("            require_sanzu_unit(lab)\n            lab.kmem", "            lab.kmem")], ["keeper_insert_refuses_without_sanzu_unit"])


mutant("drain: the alert is excused although another check failed", "chaos",
       [("    if not others_ok:", "    if False:")], ["drain_alert_is_excused_only_when_everything_else_is_right"])
mutant("drain: the alert is excused for any reason", "chaos",
       [("    if other:", "    if False:")], ["drain_alert_is_excused_only_when_everything_else_is_right"])
mutant("drain: the alert is excused without a line in the log", "chaos",
       [("    if not reasons:", "    if False:")], ["drain_alert_is_excused_only_when_everything_else_is_right"])
mutant("drain: every integrity alert is excused", "chaos",
       [('    if integrity != ["SanzuSinkUnverified"]:', "    if False:")], ["drain_alert_is_excused_only_when_everything_else_is_right"])
mutant("an experiment starts under an older integrity alert", "chaos",
       [("        if not up:\n", "        if True:\n")], ["an_older_integrity_alert_must_clear_first"])


mutant("a different --context is accepted", "keeper_hit",
       [("    if wanted and wanted != current:", "    if False:")], ["context_must_be_the_current_one"])
mutant("any waiting claim in the window is excused", "restore_drill",
       [(" or not hold_reason_generation(l):", ":")], ["r_only_the_hold_of_the_raise_is_excused"])


mutant("the hour of the stop is not in the range", "keeper_hit",
       [("    return frm, hour_start(gone_ts or stop_ts) + 3600, note", "    return frm, hour_start(gone_ts or stop_ts), note")],
       ["stop_range_includes_the_hour_of_the_stop"])
mutant("a double counts as rebuild needed", "keeper_hit",
       [("    high = [r for r in rows if any(v < 0 for v in r[4])]", "    high = []")], ["stop_verify_is_judged_by_sign", "stop_step_names_shortfalls_and_does_not_fail_on_them"])
mutant("exit 4 of verify_rollups.sh is a pass", "keeper_hit",
       [("    if rc == 0:\n        return {\"status\": \"pass\"", "    if rc in (0, 4):\n        return {\"status\": \"pass\"")],
       ["stop_verify_is_judged_by_sign", "stop_step_names_shortfalls_and_does_not_fail_on_them"])
mutant("a shortfall is a pass without a word", "keeper_hit",
       [('return {"status": "rebuild", "short": short', 'return {"status": "pass", "short": short')],
       ["stop_verify_is_judged_by_sign", "stop_step_names_shortfalls_and_does_not_fail_on_them", "d_stop_hours_pass_rebuild_fail"])
mutant("the last step does not wait", "keeper_hit",
       [("    while now() < due:\n        log(f\"   waiting", "    while False:\n        log(f\"   waiting")], ["stop_step_waits_for_the_hour_and_30_minutes"])
mutant("the last step does not wait for --caught-up", "keeper_hit",
       [("        if rc != 1 or now() >= deadline:", "        if True:")], ["stop_step_caught_up_has_a_limit"])
mutant("--no-stop-hours is not mentioned", "replay_drill",
       [("            self.log(keeper_hit.skipped_text(a.namespace, a.release, self.stop_ts, self.stop_oldest, self.now()))", "            pass")],
       ["d_no_stop_hours_is_said"])
mutant("replay_drill does not run the last step", "replay_drill",
       [("        self.caught_up()\n        self.stop_hours()", "        self.caught_up()")], ["d_stop_hours_pass_rebuild_fail", "d_stop_range_uses_the_oldest_recent_row"])
mutant("the replay drill waits twice", "replay_drill",
       [("            due = max(due, keeper_hit.stop_due(self.stop_ts))", "            pass")], ["d_stop_hours_share_the_wait_with_to"])
mutant("restore_drill starts without the scripts of the last step", "restore_drill",
       [('    if not a.dry_run and not getattr(a, "no_stop_hours", False):', "    if False:")], ["r_real_drill_needs_the_scripts_of_the_last_step"])
mutant("a small lag during the hold counts as caught up", "restore_drill",
       [(" and now() >= held:", ":")], ["r_a_small_lag_during_the_hold_is_not_caught_up"])
mutant("a rebuild needed is not remembered by restore_drill", "restore_drill",
       [('        self.rebuild_needed = status == "rebuild"', "        self.rebuild_needed = False")], ["r_stop_hours_step_in_the_restore_drill"])


mutant("restore_drill: a rebuild needed does not give exit 3", "restore_drill",
       [("            rc = keeper_hit.STOP_HOURS_EXIT\n", "            pass\n")], ["r_exit_status_and_last_lines"])
mutant("restore_drill: rebuild needed hides a failed check", "restore_drill",
       [("        if rc == 0:\n            rc = keeper_hit", "        if True:\n            rc = keeper_hit")], ["r_exit_status_and_last_lines"])
mutant("restore_drill: the skip is not mentioned", "restore_drill",
       [('        lines.append("NOTE: " + d.skipped)', "        pass")], ["r_exit_status_and_last_lines"])
mutant("replay: merged parts count as arrivals", "replay_drill",
       [("AND active AND level = 0 ", "AND active ")], ["stop_oldest_recent_raw_counts_inserted_parts_only"])
mutant("restore: merged parts count as arrivals", "restore_drill",
       [("AND active AND level = 0 ", "AND active ")], ["stop_oldest_recent_raw_counts_inserted_parts_only"])
mutant("the range ends at the stop, not when the pods were gone", "keeper_hit",
       [("hour_start(gone_ts or stop_ts) + 3600, note", "hour_start(stop_ts) + 3600, note")], ["stop_range_ends_after_the_pods_are_gone"])
mutant("the announced end is the stop itself", "keeper_hit",
       [("    end = stop_due(stop)\n", "    end = stop\n")], ["stop_step_announcement_recommends_minute_40"])
mutant("the rebuild statements are not printed", "keeper_hit",
       [("        sql = rebuild_sql(doc, t)\n", "        sql = None\n")], ["stop_rebuild_prints_the_documented_statements"])


mutant("replay: the end of the stop is taken when Connect is told to stop", "replay_drill",
       [("self.gone_ts = self.now()", "self.gone_ts = self.stop_ts")], ["d_stop_across_a_full_hour"])
mutant("restore: the end of the stop does not wait for the INSERTs", "restore_drill",
       [("        self.wait_no_connect()\n        t = now()\n", "        self.wait_no_connect()\n        self.gone_ts = now()\n        return\n        t = now()\n")],
       ["r_stop_across_a_full_hour"])
mutant("restore main drops the final status", "restore_drill",
       [("    rc, last = finish(rc, d.checks, d)", "    rc, last = rc, []")], ["r_main_exits_3_when_a_rebuild_is_needed", "r_main_says_the_skip"])


mutant("the sketch block is not used", "keeper_hit",
       [("    elif table in SKETCH_BUCKET:", "    elif False:")], ["stop_rebuild_of_the_sketch_tables"])
mutant("the 1h sketch keeps the five minute bucket", "keeper_hit",
       [('"flows_distinct_1h": "toStartOfHour"}', '"flows_distinct_1h": "toStartOfFiveMinutes"}')], ["stop_rebuild_of_the_sketch_tables"])


mutant("the lag is compared the wrong way round", "keeper_hit",
       [("        if lag <= limit:\n            return True, lag", "        if lag >= limit:\n            return True, lag")],
       ["stop_gates_of_both_drills"])
mutant("replay: no lag gate", "replay_drill",
       [("        ok, lag = self.lag_state()\n        refuse", "        ok, lag = True, 0\n        refuse"),
        ("        ok, lag = self.lag_state()   # again", "        ok, lag = True, 0   # again")],
       ["d_lag_in_the_preflight_stops_before_anything", "d_lag_after_the_backup_stops_before_the_scale"])
mutant("replay: no lag gate before the scale", "replay_drill",
       [("        ok, lag = self.lag_state()   # again", "        ok, lag = True, 0   # again")], ["d_lag_after_the_backup_stops_before_the_scale"])
mutant("restore: no lag gate before the scale", "restore_drill",
       [("        ok, lag = self.lag_state()   # again", "        ok, lag = True, 0   # again")], ["r_lag_stops_the_drill_before_the_scale"])
mutant("restore: no gate in the preflight", "restore_drill",
       [("        self.blocks = blocks\n        self.ready_to_stop()\n", "        self.blocks = blocks\n")], ["r_preflight_gate"])


# ----------------------------------------------------------------------------------------------------------
def run_tests(env, names=None, verbose=False):
    failed = []
    for name, fn in TESTS:
        if names is not None and name not in names:
            continue
        try:
            fn(env)
            if verbose:
                print(f"  ok    {name}")
        except Exception as e:  # noqa: BLE001 - a failing assertion or a crash both fail the test
            failed.append(name)
            if verbose or names is None:
                print(f"  FAIL  {name}: {e if isinstance(e, AssertionError) else traceback.format_exc(limit=3)}")
    return failed


def main(argv):
    verbose = "-v" in argv
    failed = run_tests(Env(), verbose=verbose)
    print(f"{len(TESTS) - len(failed)}/{len(TESTS)} tests pass")
    bad = len(failed)
    for name, module, repl, must_fail in MUTANTS:
        try:
            fails = run_tests(Env((module, repl)), set(must_fail))
        except AssertionError as e:
            print(f"  MUTANT BROKEN {name}: {e}")
            bad += 1
            continue
        caught = bool(set(fails) & set(must_fail))
        print(f"  mutant {'caught' if caught else 'NOT CAUGHT'}: {name} ({', '.join(fails) or 'no test failed'})")
        bad += 0 if caught else 1
    print("selftest: " + ("PASS" if not bad else f"FAIL ({bad})"))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
