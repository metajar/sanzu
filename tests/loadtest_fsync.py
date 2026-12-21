#!/usr/bin/env python3
"""LOADTEST_FSYNC without a stack: docker is a double on PATH. Quiet on success; exit 1 with the reasons.

  - fsync.py apply: mode 0 changes nothing; 1 and 2 alter all six tables on both replicas and read them back; one
    table of one replica left behind, missing, or on in mode 0 is an error; a wrong value stops before any stack
  - the numbers of summarise() (latency, syncs per INSERT and per part, failed and secondary INSERTs apart)
  - run.sh: checks the value first, applies after `up`, reports after that
  - ab.sh: a name set for one arm never reaches the other; a run without a report never takes the report of the
    run before it; a report of another mode, or without INSERTs, is not valid; AB_MIN_FREE_GB stops the series
"""
import json
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
import fsync  # noqa: E402

errs = []


def check(ok, what):
    if not ok:
        errs.append(what)


# state file: {replica: {table: [a, b, c]}}; STUCK="replica table": its ALTER is accepted and does nothing
DOCKER = r'''#!/usr/bin/env python3
import json, os, re, sys
a = sys.argv[1:]
open(os.environ["LOG"], "a").write(" ".join(a) + "\n")
if a[0] == "info": print("/"); sys.exit()
if "clickhouse-client" not in a: sys.exit()
rep, sql, p = a[a.index("-T") + 1], a[-1], os.environ["STATE"]
st = json.load(open(p))
m = re.match(r"ALTER TABLE sanzu\.(\w+) MODIFY SETTING (.*)", sql)
names = ("fsync_after_insert", "fsync_part_directory", "min_compressed_bytes_to_fsync_after_fetch")
if m:
    if os.environ.get("STUCK") != rep + " " + m.group(1):
        for kv in m.group(2).split(", "):
            k, v = kv.split(" = "); st[rep][m.group(1)][names.index(k)] = int(v)
        json.dump(st, open(p, "w"))
elif "system.tables" in sql:
    for t, v in st[rep].items(): print(json.dumps(dict({"name": t}, **{k: str(x) for k, x in zip(names, v)})))
else: sys.exit("unexpected SQL: " + sql)
'''


def sh(args, env, cwd=ROOT):
    return subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True)


def settings(tmp, env):
    path = env["STATE"]

    def go(m, start=(0, 0, 0), missing=False, **extra):
        st = {r: {t: list(start) for t in fsync.TABLES} for r in fsync.REPLICAS}
        if missing:
            del st["clickhouse-02"]["flows_1h_local"]
        json.dump(st, open(path, "w"))
        open(env["LOG"], "w").close()
        r = sh([sys.executable, "loadtest/fsync.py", "apply"], dict(env, LOADTEST_FSYNC=m, **extra))
        return r, json.load(open(path)), open(env["LOG"]).read()

    r, st, log = go("0")
    check(r.returncode == 0 and "ALTER" not in log, "mode 0 must change nothing: %s" % r.stderr)
    r, _, _ = go("0", start=(1, 1, 0))
    check(r.returncode == 1, "mode 0 with the settings on must fail")
    for m in ("1", "2"):
        r, st, log = go(m)
        check(r.returncode == 0, "mode %s: %s" % (m, r.stderr))
        check(all(tuple(v) == fsync.MODES[m][0] for x in st.values() for v in x.values()), "mode %s: %s" % (m, st))
        check(log.count("ALTER") == 12, "mode %s: %d ALTERs, want 12" % (m, log.count("ALTER")))
        r, _, _ = go(m, STUCK="clickhouse-02 flows_5m_local")
        check(r.returncode == 1 and "clickhouse-02 flows_5m_local" in r.stderr,
              "mode %s: a table left behind on one replica is not reported: %s" % (m, r.stderr))
        r, _, _ = go(m, missing=True, STUCK="clickhouse-02 flows_1h_local")
        check(r.returncode == 1 and "missing" in r.stderr, "mode %s: a missing table is not reported" % m)
    for m, raw in (("3", [1, 1, 0]), ("4", [1, 1, 1])):   # flows_local only
        r, st, log = go(m)
        check(r.returncode == 0 and log.count("ALTER") == 2 and
              all(v == (raw if t == "flows_local" else [0, 0, 0]) for x in st.values() for t, v in x.items()),
              "mode %s must set flows_local only, on both replicas: rc %d %s" % (m, r.returncode, st))
        r, _, _ = go(m, start=(1, 1, 0))
        check(r.returncode == 1 and "clickhouse-01 flows_1m_local" in r.stderr, "mode %s: view targets that sync are not reported" % m)
        r, _, _ = go(m, start=(0, 0, 1))
        check(r.returncode == 1 and "clickhouse-01 flows_1m_local" in r.stderr, "mode %s: view targets with the fetch sync are not reported" % m)
        r, _, _ = go(m, STUCK="clickhouse-02 flows_local")
        check(r.returncode == 1, "mode %s: flows_local left behind on one replica is not reported" % m)
    r, _, log = go("5")
    check(r.returncode == 1 and not log, "LOADTEST_FSYNC=5 must be refused before anything runs")


def numbers():
    tok = iter(range(10 ** 6))

    def q(ms, kind="QueryFinish", initial=1, files=6, dirs=18, start=100.0, token=None, inside=1):
        return {"start": start, "inside": inside, "token": "t%d" % next(tok) if token is None else token, "pvp": "", "type": kind, "initial": initial, "ms": ms, "FileSync": files, "FileSyncElapsedMicroseconds": 1000 * files,
                "DirectorySync": dirs, "DirectorySyncElapsedMicroseconds": 100 * dirs}

    def p(event, table, n, part_rows, files):
        return {"event": event, "table": table, "n": n, "part_rows": part_rows, "FileSync": files, "DirectorySync": 3 * n,
                "FileSyncElapsedMicroseconds": 0, "DirectorySyncElapsedMicroseconds": 0}

    def w(*iv):   # one INSERT: the writes of the six tables as (start, end) in ms
        return {"query_id": "q", "w": [[t, b, b - a] for t, (a, b) in zip(fsync.TABLES, iv)]}

    chain = w((0, 10), (10, 20), (20, 30), (30, 40), (40, 50), (50, 70))
    side = w((0, 10), (10, 20), (10, 20), (10, 20), (10, 20), (10, 20))
    v = fsync.side_by_side([chain, w((0, 1))])
    check(list(v.values()) == [1, 1, 1, 0.0, 20, 70, 70], "side_by_side, one after another: %s" % v)
    v = fsync.side_by_side([side])
    check(list(v.values()) == [1, 0, 5, 66.7, 10, 60, 20], "side_by_side, five at once: %s" % v)

    s = fsync.summarise({
        "clickhouse-01": {"writes": [chain], "queries": [q(i) for i in range(1, 100)] + [q(30000, "ExceptionWhileProcessing", token="again")],
                          "parts": [p("NewPart", "flows_local", 60, 60000, 60), p("NewPart", "flows_1m_local", 60, 9, 60)]},
        "clickhouse-02": {"writes": [], "queries": [q(100, token="again"), q(7, initial=0, files=50), q(9000, inside=0)],
                          "parts": [p("NewPart", "flows_local", 40, 40000, 40), p("DownloadPart", "flows_local", 60, 60000, 0)]}}, 100, 200)
    want = {"n": 100, "failed": 1, "secondary": 1, "sent_again": 1, "without_token": 0, "rows_per_insert": 1000,
            "latency_ms": {"p50": 51, "p95": 95, "p99": 99, "max": 100}, "n_by_replica": {"clickhouse-01": 99, "clickhouse-02": 1}}
    for k, v in want.items():
        check(s[k] == v, "summarise %s: %s, want %s" % (k, s[k], v))
    check(s["per_insert"]["FileSync"] == 6 and s["per_insert"]["DirectorySync"] == 18, "per INSERT: %s" % s["per_insert"])
    check(s["written_parts"]["parts"] == 160 and s["written_parts"]["FileSync_per_part"] == 1, "written: %s" % s["written_parts"])
    check(s["fetched_parts"]["parts"] == 60 and s["fetched_parts"]["FileSync_per_part"] == 0, "fetched: %s" % s["fetched_parts"])
    e = fsync.summarise({r: {"queries": [], "parts": [], "writes": []} for r in fsync.REPLICAS}, 100, 200)
    check(e["n"] == 0 and e["latency_ms"]["p50"] is None and e["rows_per_insert"] is None, "no INSERTs: %s" % e)
    # 0-4 s and 2-6 s overlap, 6-8 s starts as the second ends, the last began before the window and is cut to it
    run = fsync.running([q(4000, start=10), q(4000, start=12), q(2000, start=16), q(5000, start=6)], 10, 20)
    check(run == {"avg": 1.1, "max": 2}, "running at once: %s, want avg 1.1 max 2" % run)
    import report
    def cm(err, hold):
        return {"cm": {"c1": {'sanzu_sink_errors_total{class="transient",label="x"}': err,
                              'sanzu_sink_partition_blocked_seconds{partition="1",reason="transient"}': hold},
                       "c2": {'sanzu_sink_errors_total{class="transient"}': 1.0}}}
    tr = report.sink_trouble([cm(0, 0), cm(2, 12.5), cm(2, 0)])
    check(tr["errors_by_class"] == {"transient": 3} and tr["blocked_max_s"] == 12.5, "sink_trouble: %s" % tr)
    g = report.lag_growth([{"t": t, "lag": 50 + 200 * t} for t in (0, 10, 20)])
    check(abs(g - 200) < 1e-6 and report.lag_growth([]) is None, "lag_growth: %s" % g)


def order():
    s = open(os.path.join(ROOT, "loadtest", "run.sh")).read()
    at = [s.find(x) for x in ("fsync.py check", "up -d --wait", "fsync.py apply", "loadtest/report.py || rc")]
    check(-1 not in at and at == sorted(at), "run.sh: the order must be check, up, apply, report (positions %s)" % at)


RUN = r'''mode=${LOADTEST_FSYNC:-0}; n=$(ls loadtest/results | wc -l)
echo "$ARM_NAME|$mode|${ONLY_ON:-}" >>"$SEEN"
[ "${NO_REPORT:-}" != "$mode" ] || exit 1
d=$(printf 'loadtest/results/2026%04d' "$n"); mkdir -p "$d"; : >"$d/report.txt"
cat >"$d/report.json" <<J
{"result": "PASS", "drain_s": 1, "duplicates": 0, "loss_pct": 0, "connect_containers": [],
 "sustained_rows_per_s": $(case $mode in 1) echo "${RATE_ON:-8000}" ;; 3) echo "${RATE_RAW:-8000}" ;; *) echo 8000 ;; esac), "lag_end": 7,
 "fsync": {"mode": ${REPORTED:-$mode}, "ok": true}, "exact": {"inserts": {"n": ${INSERTS:-5}}}}
J
'''


def pairs(tmp, env):
    def go(name, reps="2", arms=("off", "on"), **extra):
        co = os.path.join(tmp, name)
        os.makedirs(os.path.join(co, "loadtest", "results"))
        open(os.path.join(co, "loadtest", "run.sh"), "w").write(RUN)
        out = os.path.join(co, "out")
        e = dict(env, AB_OUT=out, SEEN=os.path.join(co, "seen"), AB_SHARED_IMAGE="1", AB_MAX_REDO="0", AB_SERIES="t",
                 AB_ENV_off="ARM_NAME=off", AB_ENV_raw="ARM_NAME=raw LOADTEST_FSYNC=3", AB_ENV_on="ARM_NAME=on LOADTEST_FSYNC=1 ONLY_ON=yes", **extra)
        r = sh(["sh", os.path.join(ROOT, "loadtest", "ab.sh"), reps] + ["%s=%s" % (a, co) for a in arms], e)
        seen = open(e["SEEN"]).read().split() if os.path.exists(e["SEEN"]) else []
        return r, seen, sorted(os.listdir(out)) if os.path.isdir(out) else []

    r, seen, files = go("leak")
    check(seen == ["off|0|", "on|1|yes", "on|1|yes", "off|0|"], "ab.sh: what the runs saw: %s" % seen)
    js = [re.sub(r"^\d+-", "", f) for f in files if f.endswith(".json")]
    check(sorted(js) == ["t-off-rep1.json", "t-off-rep2.json", "t-on-rep1.json", "t-on-rep2.json"], "ab.sh saved %s" % files)
    r, _, files = go("noreport", reps="1", NO_REPORT="1")
    check([f for f in files if "-on-" in f] == [] and "wrote no report" in r.stdout,
          "ab.sh: a run without a report took another one's: %s" % files)
    _, _, files = go("othermode", reps="1", REPORTED="0")
    check([f for f in files if "-on-" in f and "INVALID" not in f] == [], "ab.sh: a report of mode 0 counts for arm 1: %s" % files)
    _, _, files = go("noinserts", reps="1", INSERTS="0")
    check([f for f in files if "-on-" in f and "INVALID" not in f] == [], "ab.sh: arm 1 without INSERT numbers is valid: %s" % files)
    r, seen, files = go("three", reps="3", arms=("off", "raw", "on"))
    check([x.split("|")[0] for x in seen] == "off raw on raw on off on off raw".split(), "ab.sh: order of three arms: %s" % seen)
    check([x.split("|")[1] for x in seen] == "0 3 1 3 1 0 1 0 3".split(), "ab.sh: modes of three arms: %s" % seen)
    t = sh([sys.executable, "loadtest/ab_summary.py", "t", "off", "raw", "on", os.path.join(tmp, "three", "out")], env)
    check(t.returncode == 0 and "| raw | 3 | 8000 |" in t.stdout and "| 7 |" in t.stdout, "ab_summary.py with three arms: %s" % (t.stderr or t.stdout)[-400:])
    r, seen, _ = go("drop", reps="3", arms=("off", "raw", "on"), AB_STOP_SLOWER_PCT="20", RATE_ON="6300")
    check(r.returncode == 0 and [x.split("|")[0] for x in seen] == "off raw on raw off off raw".split(),
          "ab.sh: a slow third arm must be left out from rep 2 on (rc %d): %s" % (r.returncode, seen))
    # the first arm a second time, last: a second tag with the same settings
    r, seen, files = go("twice", reps="1", arms=("off", "raw", "on", "off2"), AB_ENV_off2="ARM_NAME=off2")
    check([x.split("|")[:2] for x in seen] == [["off", "0"], ["raw", "3"], ["on", "1"], ["off2", "0"]], "ab.sh: off twice: %s" % seen)
    t = sh([sys.executable, "loadtest/ab_summary.py", "t", "off", "raw", "on", "off2", os.path.join(tmp, "twice", "out")], env)
    check(t.returncode == 0 and "| off | 1 |" in t.stdout and "| off2 | 1 |" in t.stdout, "ab_summary.py: off and off2 are mixed up: %s" % (t.stderr or t.stdout)[-400:])
    slow = dict(reps="3", arms=("off", "raw", "on"), AB_STOP_SLOWER_PCT="20", RATE_ON="6300", RATE_RAW="6000")
    r, seen, _ = go("both", **slow)
    check(r.returncode == 4 and len(seen) == 3, "ab.sh: both arms slow must stop the series (rc %d): %s" % (r.returncode, seen))
    r, seen, _ = go("keep", AB_KEEP="raw", **slow)
    check(r.returncode == 0 and [x.split("|")[0] for x in seen] == "off raw on raw off off raw".split() and
          "from now on: on\n" in r.stdout, "ab.sh: AB_KEEP=raw (rc %d): %s" % (r.returncode, seen))
    r, seen, _ = go("slow", AB_STOP_SLOWER_PCT="20", RATE_ON="6300")
    check(r.returncode == 4 and len(seen) == 2, "ab.sh: no stop at 21 %% fewer rows/s (rc %d, runs %s)" % (r.returncode, seen))
    r, seen, _ = go("notslow", AB_STOP_SLOWER_PCT="20", RATE_ON="6500")
    check(r.returncode == 0 and len(seen) == 4, "ab.sh: stopped at 19 %% fewer rows/s (rc %d, runs %s)" % (r.returncode, seen))
    r, seen, _ = go("disk", AB_MIN_FREE_GB="99999999")
    check(r.returncode == 3 and not seen, "ab.sh: AB_MIN_FREE_GB does not stop (rc %d, runs %s)" % (r.returncode, seen))


with tempfile.TemporaryDirectory() as tmp:
    os.makedirs(os.path.join(tmp, "bin"))
    with open(os.path.join(tmp, "bin", "docker"), "w") as f:
        f.write(DOCKER)
    os.chmod(os.path.join(tmp, "bin", "docker"), 0o755)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("LOADTEST_", "AB_", "COMPOSE_")) and k not in ("SANZU_VERSION", "STUCK")}
    env.update(PATH=os.path.join(tmp, "bin") + os.pathsep + env["PATH"], LOG=os.path.join(tmp, "log"),
               STATE=os.path.join(tmp, "state"), PYTHONDONTWRITEBYTECODE="1", LOADTEST_COMPOSE="docker compose")
    open(env["LOG"], "w").close()
    settings(tmp, env)
    numbers()
    order()
    pairs(tmp, env)
for e in errs:
    print("loadtest_fsync: FAIL: " + e, file=sys.stderr)
sys.exit(1 if errs else 0)
