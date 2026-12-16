#!/usr/bin/env python3
"""Pure helpers for the Keeper-in-the-middle-of-an-INSERT experiment (chaos.py keeper-insert) and the test lock.

No cluster access here: every function takes rows that the caller read, so tests/k8s/selftest.py can run them on
invented and recorded data. The one exception is TestLock, which takes the kubectl runner as an argument.

Times: seconds since the epoch (float) for quorum samples and intervals, microseconds for query_log columns.

What is classified (see the table in docs and the specification, release-0.2.0-rc2-harness.md):
  a  cut          started before last_ok, ended with an exception after first_bad, rows not stored by it      HIT
  b  stored+error an exception, and proof that this INSERT stored its rows                                    HIT
  c  late         started before last_ok, ended without an exception after the quorum was back        reported apart
  d  refused      started after first_bad (before the quorum was back), exception                             no hit
  unclear         started inside the gap last_ok..first_bad widened by the clock difference                  no hit
Anything else with an exception ("other": before the outage, or long after it) is listed, not counted as a hit.
"""
import calendar
import json
import re
import time

TOKEN_RE = re.compile(r"^(?P<topic>.+):(?P<partition>\d+):d(?P<day>\d{8}):g(?P<gen>\d+):u(?P<n>\d+):"
                      r"s(?P<shard>\d+)of(?P<shards>\d+)$")
LOCK_NAME = "sanzu-test-lock"
KEEPER_RETURN_CODES = {"hit": 0, "check_failed": 1, "run_failed": 2, "no_hit": 3}


# ----------------------------------------------------------------------------------------------------------
# Tokens and units
# ----------------------------------------------------------------------------------------------------------
def parse_token(token):
    """'flows-raw:3:d20261216:g2:u17:s1of2' -> dict, or None for a token of another format."""
    m = TOKEN_RE.match(token or "")
    if not m:
        return None
    d = m.groupdict()
    return {"topic": d["topic"], "partition": int(d["partition"]), "day": int(d["day"]), "gen": int(d["gen"]),
            "n": int(d["n"]), "shard": int(d["shard"]), "shards": int(d["shards"])}


def token_unit(token):
    """The sanzu_unit that rows inserted under this token carry: gen << 32 | n + 1 (None: unknown format)."""
    t = parse_token(token)
    if not t:
        return None
    return (t["gen"] << 32) | (t["n"] + 1)


# ----------------------------------------------------------------------------------------------------------
# Quorum samples
# ----------------------------------------------------------------------------------------------------------
def parse_samples(lines):
    """Lines '<epoch> <state>' printed by the sampler in the surviving Keeper pod -> [(t, ok)].
    ok = the pod reports state leader or follower (mntr answers with zk_server_state)."""
    out = []
    for line in lines:
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            t = float(parts[0])
        except ValueError:
            continue
        out.append((t, parts[1] in ("leader", "follower", "standalone")))
    out.sort()
    return out


def quorum_intervals(samples):
    """-> list of losses [{"last_ok", "first_bad", "back"}] from [(t, ok)]. A loss is a run of bad samples between
    good ones; 'back' is the first good sample after it (None while the quorum is still down at the last sample).
    Samples before the first good one are ignored (the sampler was not yet attached to a working pod)."""
    out, last_ok, bad_from, seen_ok = [], None, None, False
    for t, ok in samples:
        if ok:
            seen_ok = True
            if bad_from is not None:
                out.append({"last_ok": last_ok, "first_bad": bad_from, "back": t})
                bad_from = None
            last_ok = t
        elif seen_ok and bad_from is None:
            bad_from = t
    if bad_from is not None:
        out.append({"last_ok": last_ok, "first_bad": bad_from, "back": None})
    return out


def parse_states(lines):
    """Lines '<epoch> <state>' of one pod -> [(t, state)] sorted; lines without a usable time are dropped."""
    out = []
    for line in lines:
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            out.append((float(parts[0]), parts[1]))
        except ValueError:
            continue
    out.sort()
    return out


VALID_SECONDS = 0.5
SERVING = ("leader", "follower", "standalone")


def working_timeline(states_by_pod, survivor, offsets, valid=VALID_SECONDS):
    """The quorum counts as working at a moment only if at least two pods answered leader or follower at that moment
    AND one of them said leader; an answer is valid for `valid` seconds. Evaluated at every sample time of the survivor.
    states_by_pod {pod: [(t_pod, state)]}; offsets {pod: pod clock - survivor clock}. -> [(t in survivor clock, ok)]"""
    import bisect
    adj = {pod: [(t - offsets.get(pod, 0.0), st) for t, st in lst] for pod, lst in states_by_pod.items()}
    times = {pod: [t for t, _ in lst] for pod, lst in adj.items()}
    out = []
    for g, _ in adj.get(survivor, []):
        answers, leader = 0, False
        for pod, lst in adj.items():
            i = bisect.bisect_right(times[pod], g + 1e-9) - 1
            if i >= 0 and g - lst[i][0] <= valid and lst[i][1] in SERVING:
                answers += 1
                leader = leader or lst[i][1] == "leader"
        out.append((g, answers >= 2 and leader))
    return out


def refine_last_ok(intervals, timeline):
    """last_ok of each loss = the last moment before first_bad at which the quorum worked by working_timeline(); the
    survivor alone (a follower answers until its election timeout) says it too late. Never later than the survivor's."""
    out = []
    for iv in intervals:
        ok_t = [t for t, ok in timeline if ok and t <= iv["first_bad"]]
        out.append(dict(iv, last_ok=min(iv["last_ok"], max(ok_t)) if ok_t else iv["last_ok"]))
    return out


def apply_delete_times(intervals, delete_starts):
    """For the second and later losses of a round (a victim came back and was deleted again) last_ok is the start of
    the latest delete call before the loss, if that is earlier than the sampled one. delete_starts are in the survivor's
    clock. Not for the first loss: an INSERT takes well under a second, so every real cut would become unclear."""
    out = []
    for idx, iv in enumerate(intervals):
        if idx >= 1:
            before = [d for d in delete_starts if d <= iv["first_bad"]]
            if before:
                iv = dict(iv, last_ok=min(iv["last_ok"], max(before)))
        out.append(iv)
    return out


def prefault_check(states_by_pod, survivor, offsets):
    """Before the delete: at least one PARSED sample with a working quorum. -> (ok, message)."""
    tl = working_timeline(states_by_pod, survivor, offsets)
    if any(ok for _, ok in tl):
        return True, ""
    raw = next((f"{pod}: {lst[0]}" for pod, lst in states_by_pod.items() if lst), None)
    return False, f"no parsed sample with a working quorum (first parsed sample: {raw})"


def median(values):
    v = sorted(values)
    if not v:
        return None
    n = len(v)
    return v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2.0


def insert_rate_line(inserts, t_fault, window=60):
    """INSERTs per second of sanzu_ingest in the minute before the fault, and their median duration."""
    lo = t_fault - window
    inwin = [i for i in inserts if lo <= i["start_us"] / 1e6 < t_fault]
    med = median([(i["end_us"] - i["start_us"]) / 1e6 for i in inwin])
    if not inwin:
        return f"sanzu_ingest INSERTs in the minute before the fault: none seen"
    return (f"sanzu_ingest INSERTs in the minute before the fault: {len(inwin) / float(window):.2f}/s "
            f"({len(inwin)} INSERTs), median duration {med * 1000:.0f} ms")


def clock_difference(survivor, others):
    """Largest possible clock difference (seconds) between the Keeper sampler pod and the other pods.
    Each reading is (pod_time, local_before, local_after): the pod's `date` taken between two local readings, so its
    offset to the local clock is pod_time - mid, uncertain by half the round trip. Returns (width, detail)."""
    def off(r):
        t, a, b = r
        return t - (a + b) / 2.0, (b - a) / 2.0
    so, se = off(survivor)
    width, detail = 0.0, {}
    for name, r in others.items():
        oo, oe = off(r)
        w = abs(oo - so) + oe + se
        detail[name] = round(w, 3)
        width = max(width, w)
    return width, detail


# ----------------------------------------------------------------------------------------------------------
# Classification
# ----------------------------------------------------------------------------------------------------------
def raw_key(tok, unit=None):
    """Units are numbered per cell (Kafka partition, day, shard): the key of raw_units is (shard from 1, partition, day,
    unit), so u17 of another partition or another day is not the same unit."""
    return (tok["shard"], tok["partition"], tok["day"], unit if unit is not None else (tok["gen"] << 32) | (tok["n"] + 1))


def stored_proof(ins, parts_by_qid, raw_units, successful, allow_raw=True):
    """Proof that this INSERT stored its rows although it ended with an exception.
    1. a NewPart row under its query id (or one of its query ids, for an INSERT forwarded by a Distributed table);
    2. raw holds the rows of the token's unit (on the token's shard), and no successful INSERT with that token created
       a part. (ClickHouse writes no part_log row for an INSERT that ended with error 319, even if its commit reached
       Keeper.) A successful retry under the same token would explain the rows, so it voids this proof.
    Returns "part_log", "raw_unit" or None."""
    for qid in ins.get("query_ids") or [ins["qid"]]:
        if parts_by_qid.get(qid):
            return "part_log"
    tok = parse_token(ins.get("token"))
    if allow_raw and tok and ins["token"] not in successful:
        if raw_units.get(raw_key(tok), 0) > 0:
            return "raw_unit"
    return None


def classify(inserts, parts_by_qid, raw_units, intervals, skew=0.0):
    """Classify the INSERTs of one run.

    inserts   [{"qid", "query_ids"(optional), "start_us", "end_us", "code" (0 = no exception), "token"}], one per
              initial_query_id, rows of sanzu_ingest INSERTs from all replicas already merged by the caller.
    parts_by_qid  {query_id: number of NewPart rows}
    raw_units {(shard from 1, kafka_partition, day YYYYMMDD, sanzu_unit): rows in raw on that shard} for the units of the
              tokens of failed INSERTs
    intervals quorum_intervals() output ("back" may be None: treated as the end of the run)
    skew      widening of last_ok..first_bad, from clock_difference()
    -> {"a": [...], "b": [...], "c": [...], "d": [...], "unclear": [...], "other": [...]}, each entry a dict with
       the INSERT's fields plus "loss" (index), "proof" (b), and "why".
    """
    res = {k: [] for k in ("a", "b", "c", "d", "unclear", "other")}
    # tokens that a successful INSERT stored: rows of such a unit are not proof of a failed INSERT
    successful = {i["token"] for i in inserts
                  if not i["code"] and any(parts_by_qid.get(q) for q in (i.get("query_ids") or [i["qid"]]))}
    credited = set()  # tokens whose rows are already counted as the proof of one b: the raw proof is per token
    for ins in sorted(inserts, key=lambda i: i["start_us"]):
        s, e = ins["start_us"] / 1e6, ins["end_us"] / 1e6
        failed = bool(ins["code"])
        loss = None
        for idx, iv in enumerate(intervals):
            back = iv["back"] if iv["back"] is not None else float("inf")
            if s < back + skew:
                loss = idx
                break
        entry = dict(ins, loss=loss)
        if loss is None:
            if failed:
                res["other"].append(dict(entry, why="exception outside every outage"))
            continue
        iv = intervals[loss]
        lo, hi = iv["last_ok"] - skew, iv["first_bad"] + skew
        back = iv["back"] if iv["back"] is not None else float("inf")
        if lo <= s <= hi:
            res["unclear"].append(dict(entry, why=f"started inside the gap {lo:.3f}..{hi:.3f} (clock difference "
                                                  f"{skew:.3f}s)"))
        elif s < lo:
            if failed:
                if e < lo:
                    res["other"].append(dict(entry, why="exception before the outage began"))
                elif e <= hi:
                    res["unclear"].append(dict(entry, why="ended with an exception inside the gap"))
                else:
                    proof = stored_proof(ins, parts_by_qid, raw_units, successful,
                                         allow_raw=ins.get("token") not in credited)
                    if proof:
                        if proof == "raw_unit":
                            credited.add(ins.get("token"))
                        res["b"].append(dict(entry, proof=proof, why="exception, but its rows are stored"))
                    else:
                        res["a"].append(dict(entry, why="cut: started before last_ok, exception after first_bad"))
            elif e > back + skew:
                res["c"].append(dict(entry, why="started before last_ok, finished after the quorum was back"))
            elif e >= lo:
                res["unclear"].append(dict(entry, why="no exception, ended inside or near the outage"))
        else:  # s > hi
            if failed:
                proof = stored_proof(ins, parts_by_qid, raw_units, successful, allow_raw=False)  # its own part_log row only
                if proof:
                    res["b"].append(dict(entry, proof=proof, why="exception, but its rows are stored"))
                elif s <= back + skew:
                    res["d"].append(dict(entry, why="started after first_bad: refused"))
                else:
                    res["other"].append(dict(entry, why="exception after the quorum was back"))
    return res


def counts(res):
    return {k: len(res[k]) for k in ("a", "b", "c", "d", "unclear")}


def hit(res):
    return bool(res["a"] or res["b"])


def exit_status(res, checks_ok):
    """0 hit and all checks pass; 1 a check failed; 3 no a and no b. (2, the run itself failed, is the caller's.)
    A failed check wins over a missing hit: wrong data is reported first. 3 is never a pass."""
    if not checks_ok:
        return KEEPER_RETURN_CODES["check_failed"]
    if not hit(res):
        return KEEPER_RETURN_CODES["no_hit"]
    return KEEPER_RETURN_CODES["hit"]


def where_rows_are(entry, raw_units):
    """'raw on shard 1: 5034 rows (unit 8589934609)' for the report lines."""
    tok = parse_token(entry.get("token"))
    if not tok:
        return "token of another format"
    key = raw_key(tok)
    n = raw_units.get(key, 0)
    return f"raw on shard {tok['shard']}: {n} rows of unit {key[3]}" if n else f"not in raw (unit {key[3]})"


def format_result(res, raw_units, checks_ok):
    """Lines to print: one per a and b, the five counts, 'hit:' or 'MISS:' and the b-is-0 sentence."""
    lines = []
    for k in ("a", "b"):
        for e in res[k]:
            lines.append(f"class {k}: token {e.get('token')} query {e['qid']} code {e['code']} "
                         f"{where_rows_are(e, raw_units)}" + (f" (proof: {e['proof']})" if k == "b" else ""))
    c = counts(res)
    lines.append("counts: " + " ".join(f"{k}={v}" for k, v in c.items()) + f" (other exceptions: {len(res['other'])})")
    for e in res["unclear"]:
        lines.append(f"unclear: query {e['qid']} token {e.get('token')} code {e['code']}: {e['why']}")
    if hit(res):
        lines.append(f"hit: {c['a']} cut, {c['b']} stored with an error"
                     + ("" if checks_ok else "; BUT a check failed"))
    else:
        lines.append("MISS: no INSERT was cut and none stored its rows with an error; this run shows nothing about "
                     "an INSERT in progress. Not a pass.")
    if not res["b"]:
        lines.append("INSERT with unknown outcome: not shown")
    return lines


# ----------------------------------------------------------------------------------------------------------
# Checks that depend on the experiment's special rules
# ----------------------------------------------------------------------------------------------------------
def waiting_claims_ok(wait_times, fault_start, recovery_end, grace=300):
    """'claim is waiting' lines (epoch seconds) are allowed from the fault until `grace` s after recovery.
    -> (ok, late_lines)"""
    late = [t for t in wait_times if t < fault_start - 1 or t > recovery_end + grace]
    return not late, late


def rollup_verdict(rollup_equal, unverified_before, unverified_after):
    """A rollup that differs from raw is always a finding. Returns (name, ok, text):
    equal -> pass; differs and sanzu_sink_rollups_unverified_total rose -> not ok (exit 1: a person must look);
    differs and it did not rise -> not ok, uncounted."""
    if rollup_equal:
        return "pass", True, "rollups equal raw"
    rose = (unverified_after or 0) > (unverified_before or 0)
    if rose:
        return "short_counted", False, ("raw exact, rollup short and counted (sanzu_sink_rollups_unverified_total "
                                        f"{unverified_before} -> {unverified_after}); a person must look at it")
    return "short_uncounted", False, ("rollup differs from raw and sanzu_sink_rollups_unverified_total did not "
                                      f"rise ({unverified_before} -> {unverified_after}): not counted")


def memory_stop(samples_mib, limit_mib):
    """-> the first (pod, mib) above the limit, or None. samples_mib: {pod: MiB}."""
    for pod, mib in sorted(samples_mib.items()):
        if mib > limit_mib:
            return pod, mib
    return None


def parse_mem(text):
    """'123Mi', '1Gi', '400000Ki', '5242880' (bytes) -> MiB."""
    m = re.match(r"^(\d+(?:\.\d+)?)([KMG]i?|)$", text.strip())
    if not m:
        return 0.0
    v, u = float(m.group(1)), m.group(2)
    return v * {"": 1 / 1048576, "K": 1 / 1024, "Ki": 1 / 1024, "M": 1, "Mi": 1, "G": 1024, "Gi": 1024}[u]


# ----------------------------------------------------------------------------------------------------------
# --context and the sink's scripts
# ----------------------------------------------------------------------------------------------------------
def context_refusal(wanted, current):
    """raise_generation.sh and verify_rollups.sh always use kubectl's CURRENT context and have no context option, while
    the drills' own kubectl calls use --context: if they differ the drill would change one cluster and raise on another.
    -> message or None."""
    if wanted and wanted != current:
        return (f"--context {wanted} is not kubectl's current context ({current or 'none'}), and the sink's scripts "
                f"(raise_generation.sh, verify_rollups.sh, replay_offsets.sh) use the current one: run `kubectl config use-context {wanted}` "
                f"or drop --context")
    return None


# ----------------------------------------------------------------------------------------------------------
# The last step of restore_drill.py and replay_drill.py: the hours around the stop of Connect
# (deploy/helm/README.md "Real restore" step 9; plan release-0.2.0-rc2-harness-stophours.md)
# An INSERT that the stop of Connect cut off can be in raw but not in every rollup; after a raise the sink no longer
# repairs it. So: wait until Connect is past those hours, verify_rollups.sh, name what is short. Nothing is rebuilt here.
# ----------------------------------------------------------------------------------------------------------
STOP_HOURS_EXIT = 3          # the exit status of both drills for "everything else passed, a rebuild is needed"
STOP_WAIT = 1800             # the hour of the stop has ended plus 30 minutes (replay_offsets.sh --caught-up's margin)
CAUGHT_UP_LIMIT = 1200       # then --caught-up is asked for 20 more minutes
BEHIND_WINDOW = 600          # rows that arrived in the last 10 minutes before the stop
MAX_BACK = 6 * 86400         # verify_rollups.sh refuses older hours (flows_1m keeps 7 days)


def hour_start(ts):
    return int(ts) - int(ts) % 3600


def hour_text(ts):
    return time.strftime("%Y-%m-%d %H:00", time.gmtime(ts))


def stop_range(stop_ts, oldest_ts, now_ts, gone_ts=None):
    """The hours to verify: from the hour before the stop to the end of the hour of the stop (--to exclusive, so it is
    the start of the hour after it). Earlier if Connect was behind at the stop: from the hour of the oldest raw row that
    arrived in the last 10 minutes before it (`oldest_ts`, epoch of its time_received, or None). Never before 6 days ago.
    `stop_ts` is when Connect was told to stop (the start of the range), `gone_ts` when its pods were gone (the end).
    -> (from_ts, to_ts, note)"""
    frm = hour_start(stop_ts) - 3600
    note = ""
    if oldest_ts is not None and hour_start(oldest_ts) < frm:
        frm = hour_start(oldest_ts)
        note = f"Connect was behind at the stop: from the hour of the oldest row that arrived in its last 10 minutes ({hour_text(frm)})"
    floor = hour_start(now_ts - MAX_BACK) + 3600
    if frm < floor:
        frm = floor
        note = f"cut to {hour_text(frm)}: verify_rollups.sh does not look back more than 6 days"
    return frm, hour_start(gone_ts or stop_ts) + 3600, note


def stop_due(stop_ts):
    """The earliest time --caught-up can be 0 for the hours around the stop."""
    return hour_start(stop_ts) + 3600 + STOP_WAIT


def stop_hours_announcement(start_ts, delay_s):
    """Lines for the start of a drill, which stops Connect about `delay_s` seconds after it starts."""
    stop = start_ts + delay_s
    end = stop_due(stop)
    minute = (int(stop) % 3600) // 60
    best = start_ts + ((40 - minute) % 60) * 60       # the start that puts the stop at about minute 40
    lines = [f"last step (hours around the stop): Connect stops at about {hour_text(stop)[:-2]}{minute:02d} UTC; the step ends at "
             f"{time.strftime('%H:%M', time.gmtime(end))} UTC at the earliest ({int((end - start_ts) / 60)} min from the start) "
             "and then needs up to 20 more minutes. --no-stop-hours skips it."]
    if not 30 <= minute <= 50:
        lines.append(f"  the stop falls at minute {minute}: a start at {time.strftime('%H:%M', time.gmtime(best))} UTC puts it at "
                     "about minute 40, which keeps the wait short")
    return lines


def parse_verify(out):
    # output of clickhouse/verify_rollups.sh as at 6325894 (branch am/lead-sink-handoff-race)
    """stdout of verify_rollups.sh: a header, then hour, replica, table, exporter, three numbers (raw minus table; positive:
    the table is short). -> list of (hour, replica, table, exporter, (n1, n2, n3)). ValueError on a bad line."""
    rows = []
    for line in out.splitlines():
        if not line.strip() or line.startswith("hour\t"):
            continue
        f = line.split("\t")
        if len(f) != 7:
            raise ValueError(f"not a line of verify_rollups.sh: {line!r}")
        try:
            vals = tuple(int(float(x)) for x in f[4:])
        except ValueError:
            raise ValueError(f"not numbers: {line!r}") from None
        rows.append((f[0], f[1], f[2], f[3], vals))
    return rows


def judge_verify(rc, out):
    """verify_rollups.sh -> {"status": pass | rebuild | fail, "short": [...], "high": [...], "why": text}.
    0 pass. 1: raw ABOVE a rollup (positive) is "rebuild needed", by itself no failure; a rollup ABOVE raw (negative: rows
    counted twice, or rows deleted from raw alone) is a failure. 2, 4, 5 or anything else: not checked, a failure."""
    if rc == 0:
        return {"status": "pass", "short": [], "high": [], "why": ""}
    if rc != 1:
        return {"status": "fail", "short": [], "high": [],
                "why": f"verify_rollups.sh exit {rc}: not checked (4: an hour has no row anywhere; 5: could not check)"}
    try:
        rows = parse_verify(out)
    except ValueError as e:
        return {"status": "fail", "short": [], "high": [], "why": f"verify_rollups.sh exit 1, output not understood: {e}"}
    if not rows:
        return {"status": "fail", "short": [], "high": [], "why": "verify_rollups.sh exit 1 without a difference on stdout"}
    high = [r for r in rows if any(v < 0 for v in r[4])]
    short = [r for r in rows if r not in high]
    if high:
        return {"status": "fail", "short": short, "high": high,
                "why": f"{len(high)} difference(s) with a rollup ABOVE raw (rows counted twice, or deleted from raw alone)"}
    return {"status": "rebuild", "short": short, "high": [],
            "why": f"{len(short)} difference(s), every rollup below raw: rebuild needed"}


def allowed_from(stderr):
    """The time replay_offsets.sh --caught-up (at 6325894) names at exit 0: "... is allowed from <time> (<tz>), 60 minutes
    from now ...". "" if the text is not there."""
    m = re.search(r"allowed from (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) \(([^)]*)\)", stderr)
    return f"{m.group(1)} {m.group(2)}" if m else ""


REBUILD_BUCKET = {"flows_1m": "toStartOfMinute", "flows_5m": "toStartOfFiveMinute", "flows_1h": "toStartOfHour"}


# the two sketch tables: the document's block is written for the 5m table (am/sink-race-docs, 7995cc5); its text says to
# run it again for the 1h table with toStartOfHour
SKETCH_BUCKET = {"flows_distinct_5m": "toStartOfFiveMinutes", "flows_distinct_1h": "toStartOfHour"}


def rebuild_sql(doc, table):
    """The documented rebuild block of docs/rollups.md for one table, with the table name and the bucket function changed
    as the document says: `rebuild-sql` for the three rollups, `sketch-rebuild-sql` for the two sketch tables. None if the
    document has no block for it."""
    if table in REBUILD_BUCKET:
        marker, base, fn, buckets = "rebuild-sql", "flows_1m_local", "toStartOfMinute(", REBUILD_BUCKET
    elif table in SKETCH_BUCKET:
        marker, base, fn, buckets = "sketch-rebuild-sql", "flows_distinct_5m_local", "toStartOfFiveMinutes(", SKETCH_BUCKET
    else:
        return None
    m = re.search(r"<!-- " + marker + r"[^>]*-->\s*```sql\n(.*?)```", doc, re.S)
    if not m:
        return None
    return m.group(1).replace(base, f"{table}_local").replace(fn, f"{buckets[table]}(").rstrip()


def rebuild_text(judge, frm, to, ns, release, not_before="", doc=""):
    """What to run for the hours and tables that are short. Nothing is run here."""
    per = {}
    for hour, _replica, table, _exp, _vals in judge["short"]:
        per.setdefault(table, set()).add(hour)
    lines = ["REBUILD NEEDED (not run by this script): rebuild from raw, docs/rollups.md#rebuild-a-rollup-from-raw, "
             "deploy/helm/README.md \"Real restore\" step 9" + (f", not before {not_before}" if not_before else "") + ":"]
    for t in sorted(per):
        lines.append(f"  table {t}: hours {', '.join(sorted(per[t]))}")
        sql = rebuild_sql(doc, t)
        if sql is None:
            lines.append(f"    docs/rollups.md has no rebuild block for {t}: not printed")
            continue
        lines.append("    per shard, on one replica, after SYSTEM SYNC REPLICA sanzu.flows_local:")
        for hour in sorted(per[t]):
            start = calendar.timegm(time.strptime(hour[:13], "%Y-%m-%d %H"))
            a, b = (time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(x)) for x in (start, start + 3600))
            lines.append(f"    clickhouse-client --param_from='{a}' --param_to='{b}' --multiquery <<'SQL'")
            lines.extend(sql.splitlines())
            lines.append("SQL")
        if t in SKETCH_BUCKET:
            lines.append("    then, on every replica: SYSTEM REFRESH VIEW sanzu.distinct_reconcile_mv, and check that the newest "
                         "rows no longer differ")
    lines.append(f"  then: clickhouse/verify_rollups.sh --helm --namespace {ns} --release {release} --from '{frm}' --to '{to}'")
    return lines


def skipped_text(ns, release, stop_ts, oldest_ts, now_ts, gone_ts=None):
    """The summary line of --no-stop-hours, with the commands to run later."""
    f, t, _ = stop_range(stop_ts, oldest_ts, now_ts, gone_ts)
    frm, to = hour_text(f), hour_text(t)
    return (f"SKIPPED (--no-stop-hours): the hours around the stop of Connect, {frm} .. {to}, were NOT checked. Run later, "
            f"not before {time.strftime('%Y-%m-%d %H:%M', time.gmtime(stop_due(gone_ts or stop_ts)))} UTC: "
            f"clickhouse/replay_offsets.sh --helm --namespace {ns} --release {release} --caught-up --from '{frm}' --to '{to}' "
            f"until it gives 0, then clickhouse/verify_rollups.sh --helm --namespace {ns} --release {release} "
            f"--from '{frm}' --to '{to}'")


# ----------------------------------------------------------------------------------------------------------
# Gates of both drills before Connect is stopped
# ----------------------------------------------------------------------------------------------------------
LAG_OK = 3000      # --lag-ok: records of lag that count as caught up
LAG_WAIT = 60      # with traffic running the lag is never 0: wait this long for one reading at or below the limit


def lag_gate(read_lag, limit, now, sleep):
    """read_lag() -> the group's lag (sum of pending). -> (ok, last reading). The drills start only when Connect has caught
    up: the query for "behind" cannot see rows that a merge has already rewritten."""
    start = now()
    while True:
        lag = read_lag()
        if lag <= limit:
            return True, lag
        if now() - start >= LAG_WAIT:
            return False, lag
        sleep(5)


def lag_text(lag, limit):
    return f"Connect is behind (lag {lag}, limit {limit}): wait until it has caught up, then start again"


def sketch_refusal(doc):
    """A rebuild named by the last step must be printable for every table: without the sketch block of docs/rollups.md a
    drill does not delete anything. -> message or None."""
    if rebuild_sql(doc, "flows_distinct_5m") is None:
        return ("docs/rollups.md has no `sketch-rebuild-sql` block (it comes with the sink's documents): the last step could "
                "not print the rebuild of flows_distinct_5m / flows_distinct_1h. Merge it, or give --no-stop-hours")
    return None


def stop_hours_step(stop_ts, oldest_ts, now, sleep, script, add, log, ns, release, gone_ts=None, doc=""):
    """The step itself. script(name, args) -> (rc, stdout, stderr) runs a script of the sink; add(name, ok, detail) records
    a check. -> "pass" | "rebuild" | "fail"."""
    f, t, note = stop_range(stop_ts, oldest_ts, now(), gone_ts)
    frm, to = hour_text(f), hour_text(t)
    log(f"HOURS AROUND THE STOP: {frm} .. {to} (stop at {time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(stop_ts))} UTC)"
        + (f"; {note}" if note else ""))
    due = stop_due(gone_ts or stop_ts)
    while now() < due:
        log(f"   waiting for the end of the hour of the stop + 30 minutes: {int(due - now())} s")
        sleep(min(60, max(1, due - now())))
    deadline = now() + CAUGHT_UP_LIMIT
    while True:
        rc, out, err = script("replay_offsets.sh", ["--caught-up", "--from", frm, "--to", to])
        if rc == 0:
            break
        if rc != 1 or now() >= deadline:
            add("hours around the stop: replay_offsets.sh --caught-up gives 0", False,
                f"exit {rc} after {'the limit of 20 minutes' if rc == 1 else 'an error'}: {(err or out).strip()[-300:]}")
            return "fail"
        log(f"   --caught-up: not yet ({err.strip()[-120:]})")
        sleep(60)
    add("hours around the stop: replay_offsets.sh --caught-up gives 0", True, f"{frm} .. {to}")
    not_before = allowed_from(err) or "the time replay_offsets.sh --caught-up printed"
    rc, out, err = script("verify_rollups.sh", ["--from", frm, "--to", to])
    j = judge_verify(rc, out)
    for r in j["short"] + j["high"]:
        log(f"   {r[0]}  {r[1]}  {r[2]}  exporter {r[3]}  raw minus table {r[4]}" + ("   <-- ABOVE raw" if r in j["high"] else ""))
    if j["status"] == "pass":
        add("hours around the stop: verify_rollups.sh gives 0", True, f"{frm} .. {to}")
    elif j["status"] == "rebuild":
        log("  " + j["why"])
        for l in rebuild_text(j, frm, to, ns, release, not_before, doc):
            log("  " + l)
    else:
        add("hours around the stop: verify_rollups.sh gives 0 (or only shortfalls)", False, j["why"] + f" {err.strip()[-200:]}")
    return j["status"]


# ----------------------------------------------------------------------------------------------------------
# The test lock (chaos.py, replay_drill.py, restore_drill.py)
# ----------------------------------------------------------------------------------------------------------
class LockBusy(Exception):
    pass


class TestLock:
    """A ConfigMap `sanzu-test-lock` in --namespace. `k` is a callable k(*kubectl_args, check=True) -> stdout that
    raises on failure when check is true (chaos.Cluster.k fits; so does a fake in the selftest).
    `kubectl create configmap` fails if it exists, which makes creation the atomic acquire. The lock is removed in
    release(); a lock left by a run that died is shown with its owner and age, and removed by hand."""
    __test__ = False  # not a pytest class

    def __init__(self, k, ns, owner, name=LOCK_NAME):
        self.k, self.ns, self.owner, self.name, self.held = k, ns, owner, name, False

    def acquire(self):
        try:
            self.k("-n", self.ns, "create", "configmap", self.name,
                   f"--from-literal=owner={self.owner}", f"--from-literal=since={int(time.time())}")
        except Exception as ex:
            try:
                cur = self.k("-n", self.ns, "get", "configmap", self.name, "-o", "json", check=False)
                data = json.loads(cur).get("data", {}) if cur else {}
            except Exception:
                data = {}
            if not data:
                raise  # not "already exists": a real failure
            age = int(time.time()) - int(data.get("since", "0") or 0)
            raise LockBusy(f"another run holds configmap/{self.name} in namespace {self.ns}: owner "
                           f"{data.get('owner', '?')}, {age} s ago. If that run is gone, delete it yourself: "
                           f"kubectl -n {self.ns} delete configmap {self.name}") from ex
        self.held = True

    def release(self):
        if self.held:
            self.held = False
            try:
                self.k("-n", self.ns, "delete", "configmap", self.name, "--ignore-not-found", check=False)
            except Exception:
                pass

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc):
        self.release()
        return False
