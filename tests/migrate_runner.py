#!/usr/bin/env python3
"""clickhouse/migrate.sh against a fake clickhouse-client, on clusters of several shards (B3).

The fake keeps state per server, replicates `sanzu.schema_migrations` within a shard only (as
ReplicatedMergeTree does: one Keeper path per shard), runs ON CLUSTER statements on every server the
connected server lists, and answers the Service name from a route the test sets, one server per
connection, in order. Faults are rules: (server or shard, query pattern, nth match, mode).
No Docker, no ClickHouse: `python3 tests/migrate_runner.py` (about a minute, one process per case).

    python3 tests/migrate_runner.py [--keep] [case-substring ...]
    python3 tests/migrate_runner.py --migrate-sh PATH   # run the cases against another runner
"""
import argparse, importlib.util, json, os, re, shutil, subprocess, sys, tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REAL_MIGRATE = os.path.join(ROOT, "clickhouse", "migrate.sh")
REAL_DIR = os.path.join(ROOT, "clickhouse", "migrations")
SVC = "ch-svc"  # the Service name: CLICKHOUSE_HOST in every run
NOW = "2026-12-16 10:00:00"

# ---------------------------------------------------------------------------------------------
# The fake clickhouse-client (also imported by this file for seeding states).
# ---------------------------------------------------------------------------------------------
FAKE = r'''#!/usr/bin/env python3
import fcntl, json, os, re, sys

WIN = "replicated_deduplication_window"
WINS = "replicated_deduplication_window_seconds"


def esc(s):
    return s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n")


def new_table(name, engine, args="", order="", cols=None, as_select="", settings=None):
    return {"name": name, "engine": engine, "args": args, "order": order, "cols": cols or [],
            "as_select": as_select, "settings": settings or {}, "ttl": ""}


def engine_full(t):
    s = t["engine"] + ("(" + t["args"] + ")" if t["args"] else "")
    if t["order"]:
        s += " ORDER BY " + t["order"]
    if t["settings"]:
        s += " SETTINGS " + ", ".join("%s = %s" % kv for kv in t["settings"].items())
    return s


def expand(s, shard, replica, t):
    return (s.replace("{shard}", "%02d" % shard).replace("{replica}", replica)
             .replace("{database}", "sanzu").replace("{table}", t["name"]).replace("{cluster}", "sanzu"))


def create_query(srv, host, t):
    q = "CREATE TABLE sanzu.%s (%s) ENGINE = %s" % (
        t["name"], ", ".join("`%s` %s" % tuple(c) for c in t["cols"]),
        expand(t["engine"] + ("(" + t["args"] + ")" if t["args"] else ""), srv["shard"], host, t))
    if t["order"]:
        q += " ORDER BY " + t["order"]
    if t["ttl"]:
        q += " TTL " + t["ttl"]
    if t["settings"]:
        q += " SETTINGS " + ", ".join("%s = %s" % kv for kv in t["settings"].items())
    return q


def parse_cols(body):
    cols, depth, cur = [], 0, ""
    for ch in body + ",":
        if ch == "," and depth == 0:
            w = cur.strip().split(None, 1)
            if len(w) == 2 and re.match(r"^[A-Za-z_]\w*$", w[0]):
                cols.append([w[0], w[1].strip()])
            cur = ""
            continue
        depth += ch == "("
        depth -= ch == ")"
        cur += ch
    return cols


def parse_create(stmt):
    m = re.match(r"CREATE\s+(OR REPLACE\s+)?(TABLE|MATERIALIZED VIEW)\s+(IF NOT EXISTS\s+)?sanzu\.(\w+)", stmt, re.I)
    if not m:
        return None
    t = new_table(m.group(4), "MaterializedView" if m.group(2).upper().startswith("MAT") else "")
    e = re.search(r"ENGINE\s*=\s*(\w+)(\(([^)]*)\))?", stmt, re.I)
    if e:
        t["engine"], t["args"] = e.group(1), e.group(3) or ""
    o = re.search(r"\bORDER BY\s+(\(?[\w, ]+\)?)", stmt, re.I)
    t["order"] = o.group(1).strip() if o else ""
    p = re.search(r"\(\s*(.*)\)\s*ENGINE", stmt, re.I | re.S)
    t["cols"] = parse_cols(p.group(1)) if p else []
    a = re.search(r"\bAS\s+(SELECT\b.*)$", stmt, re.I | re.S)
    t["as_select"] = " ".join(a.group(1).split()) if (a and t["engine"] == "MaterializedView") else ""
    for k in (WIN, WINS):
        v = re.search(k + r"\s*=\s*(\d+)\b(?!_)", stmt)
        if v:
            t["settings"][k] = int(v.group(1))
    return bool(m.group(1)), bool(m.group(3)), t


class Err(Exception):
    def __init__(self, msg, code=1):
        super().__init__(msg)
        self.code = code


def view(st, srv):
    return srv["view"]  # [[shard, host], ...]: the servers this server lists in the cluster


def ddl_targets(st, target):
    names = [h for _, h in view(st, st["servers"][target])]
    if st.get("ddl_ignores_down"):  # a server that does not wait for the hosts (output mode none)
        return [n for n in names if st["servers"].get(n, {}).get("up")]
    for n in names:
        s = st["servers"].get(n)
        if s is None or not s["up"]:
            raise Err("Code: 159. DB::Exception: Watching task is executing longer than distributed_ddl_task_timeout"
                      " (host %s did not answer) (TIMEOUT_EXCEEDED)" % n)
    return names


def split_stmts(text):
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in text.split(";") if s.strip()]


def apply_stmt(st, target, stmt):
    th = re.search(r"throwIf\(1,\s*'([^']*)'\)", stmt)
    if th:
        if th.group(1) in st.get("failpoints", []):
            raise Err("Code: 395. DB::Exception: Value passed to 'throwIf' function is non-zero: %s" % th.group(1))
        return
    names = ddl_targets(st, target) if re.search(r"\bON CLUSTER\b", stmt, re.I) else [target]
    failshard = None
    for r in st.get("ddl_fail", []):
        if re.search(r["match"], stmt, re.I | re.S):
            failshard = r["shard"]
    stop = False
    for n in names:
        s = st["servers"][n]
        if failshard is not None and s["shard"] == failshard:
            stop = True
            continue
        tables = s["tables"]
        c = parse_create(stmt)
        if c:
            replace, ine, t = c
            if replace or t["name"] not in tables:
                tables[t["name"]] = t
            continue
        m = re.match(r"ALTER TABLE\s+sanzu\.(\w+)\b.*?MODIFY SETTING\s+(.*)$", stmt, re.I | re.S)
        if m:
            t = tables.get(m.group(1))
            if t is None:
                raise Err("Code: 60. DB::Exception: Table sanzu.%s does not exist. (UNKNOWN_TABLE)" % m.group(1))
            for k, v in re.findall(r"(\w+)\s*=\s*(\d+)", m.group(2)):
                t["settings"][k] = int(v)
            continue
        m = re.match(r"DROP TABLE\s+(IF EXISTS\s+)?sanzu\.(\w+)", stmt, re.I)
        if m:
            tables.pop(m.group(2), None)
    if stop:
        raise Err("Code: 999. DB::Exception: statement failed on shard %s" % failshard)


def now(st):
    return st.get("now", "2026-12-16 10:00:00")


def main():
    args = sys.argv[1:]
    o, flags, multi, i = {}, [], False, 0
    while i < len(args):
        a = args[i]
        if a in ("--host", "--port", "--user", "--query", "--format", "--password"):
            o[a] = args[i + 1]
            i += 2
            continue
        if a == "--multiquery":
            multi = True
        else:
            flags.append(a)
        i += 1
    with open(os.environ["FAKE_STATE"], "r+") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        st = json.load(f)
        code, out = 0, ""
        try:
            out = handle(st, o, flags, multi)
        except Err as e:
            sys.stderr.write(str(e) + "\n")
            code = e.code
        f.seek(0)
        f.truncate()
        json.dump(st, f)
    sys.stdout.write(out)
    sys.exit(code)


def handle(st, o, flags, multi):
    host = o.get("--host", "")
    sql = o.get("--query")
    text = sys.stdin.read() if multi else sql
    if "--password" in o:
        st.setdefault("password_on_argv", []).append(host)
    st.setdefault("password_env", []).append(os.environ.get("CLICKHOUSE_PASSWORD"))
    svc = st["service"]
    target = host
    if host == svc["host"]:
        target = svc["route"][svc["i"] % len(svc["route"])]
        svc["i"] += 1
    call = {"host": host, "target": target, "q": " ".join((text or "").split())[:160], "multi": multi,
            "flags": flags}
    st["calls"].append(call)
    srv = st["servers"].get(target)
    if srv is None or not srv["up"]:
        raise Err("Code: 210. DB::Exception: Connection refused (%s:%s)" % (host, o.get("--port")), 210)
    mode = None
    for r in st.get("rules", []):
        if r.get("server") not in (None, "*", target) or r.get("shard") not in (None, srv["shard"]):
            continue
        if not re.search(r["match"], text, re.I | re.S):
            continue
        r["hits"] = r.get("hits", 0) + 1
        if r.get("nth") and r["hits"] != r["nth"]:
            continue
        if r["mode"] == "fail":
            raise Err("Code: 999. DB::Exception: injected failure on %s" % target)
        mode = r["mode"]
    if mode == "garbage":
        return "<html>502 Bad Gateway</html>\n"
    q = " ".join(text.split())
    ql = q.lower()
    shard = st["shards"].setdefault(str(srv["shard"]), {"records": []})
    out = ""
    if multi:
        st.setdefault("executed", []).append(text.strip().split("\n")[0])
        for stmt in split_stmts(text):
            apply_stmt(st, target, stmt)
        return ""
    if ql == "select 1":
        out = "1\n"
    elif "from system.zookeeper" in ql:
        out = "1\n"
    elif "from system.macros" in ql:
        out = "sanzu\n"
    elif "from system.clusters" in ql:
        rows = sorted(view(st, srv), key=lambda r: (r[0], r[1]))
        if "host_name ||" in ql:  # the unchanged runner: host:port
            out = "".join("%s:9000\n" % h for _, h in rows)
        else:
            out = "".join("%d\t%s\t9000\n" % (s, h) for s, h in rows)
    elif ql.startswith("create database"):
        ddl_targets(st, target)
    elif ql.startswith("create table if not exists sanzu.schema_migrations"):
        for n in ddl_targets(st, target):
            st["servers"][n]["has_sm"] = True
    elif "from sanzu.schema_migrations" in ql or ql.startswith("insert into sanzu.schema_migrations"):
        if not srv.get("has_sm"):
            raise Err("Code: 60. DB::Exception: Table sanzu.schema_migrations does not exist. (UNKNOWN_TABLE)")
        if ql.startswith("insert"):
            for v, t in re.findall(r"\('([^']*)',\s*(?:now\(\)|toDateTime\('([^']*)'\))\)", q):
                shard["records"].append([v, t or now(st)])
        elif "select 'end'" in ql:
            rows = sorted(shard["records"], key=lambda r: (r[0], r[1]))
            lines = ["end\t%d\t" % len(rows)] + ["row\t%s\t%s" % (esc(v), t) for v, t in rows]
            if mode == "truncate":
                lines = lines[:-1] if len(lines) > 1 else lines
            if mode == "endlast":  # ORDER BY after UNION ALL does not put the count row first
                lines = lines[1:] + lines[:1]
            out = "".join(l + "\n" for l in lines)
        else:  # the unchanged runner: count() WHERE version = 'x'
            v = re.search(r"version = '([^']*)'", q).group(1)
            out = "%d\n" % sum(1 for r in shard["records"] if r[0] == v)
    elif "from system.tables" in ql:
        for n in sorted(srv["tables"]):
            t = srv["tables"][n]
            out += "\t".join(esc(x) for x in (n, t["engine"], t["order"], engine_full(t), t["as_select"],
                                              create_query(srv, target, t))) + "\n"
    elif "from system.columns" in ql:
        for n in sorted(srv["tables"]):
            for c, ty in sorted(srv["tables"][n]["cols"]):
                out += "%s\t%s\t%s\n" % (n, c, ty)
    else:
        raise Err("fake clickhouse-client: unknown query: %s" % q[:200], 99)
    return out


if __name__ == "__main__":
    main()
'''

# ---------------------------------------------------------------------------------------------
# Synthetic migrations: small, with the names and effects the cases need. The real directory is
# used by the "real_files" case.
# ---------------------------------------------------------------------------------------------
SIX = ["flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local",
       "flows_distinct_5m_local", "flows_distinct_1h_local"]
ENG = "ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}') ORDER BY a"


def synth_files():
    f = {}
    f["0001_flows.sql"] = "-- 0001_flows.sql\n" + "".join(
        "CREATE TABLE IF NOT EXISTS sanzu.%s ON CLUSTER '{cluster}' (a UInt32, b String) %s "
        "SETTINGS replicated_deduplication_window = 1000;\n" % (n, ENG) for n in SIX
    ) + ("CREATE TABLE IF NOT EXISTS sanzu.flows ON CLUSTER '{cluster}' (a UInt32, b String) "
         "ENGINE = Distributed('{cluster}', 'sanzu', 'flows_local', rand());\n"
         "CREATE MATERIALIZED VIEW IF NOT EXISTS sanzu.flows_1m_mv ON CLUSTER '{cluster}' TO sanzu.flows_1m_local "
         "AS SELECT a, b FROM sanzu.flows_local;\n")
    f["0203_exactly_once.sql"] = "-- 0203_exactly_once.sql\n" + "".join(
        "ALTER TABLE sanzu.%s ON CLUSTER '{cluster}' MODIFY SETTING replicated_deduplication_window = 100000;\n" % n
        for n in SIX[:4])
    f["0216_dedup_windows.sql"] = "-- 0216_dedup_windows.sql\n" + "".join(
        "ALTER TABLE sanzu.%s ON CLUSTER '{cluster}'\n    MODIFY SETTING replicated_deduplication_window = 250000, "
        "replicated_deduplication_window_seconds = 3600;\n" % n for n in SIX)
    return f


HALF = ("-- 0300_half.sql\n"
        "CREATE TABLE IF NOT EXISTS sanzu.half_a ON CLUSTER '{cluster}' (a UInt32) " + ENG + ";\n"
        "SELECT throwIf(1, 'half');\n"
        "CREATE TABLE IF NOT EXISTS sanzu.half_b ON CLUSTER '{cluster}' (a UInt32) " + ENG + ";\n")


# ---------------------------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------------------------
fails, passes = [], 0


def check(ok, msg):
    global passes
    if ok:
        passes += 1
    else:
        fails.append(msg)
        print("  FAIL:", msg)
    return ok


class World:
    """One case: a temp dir with the fake, the migrations and the state."""

    def __init__(self, name, migrate_sh, files=None, keep=False, ddl_ignores_down=False):
        self.name, self.keep = name, keep
        self.ddl_ignores_down = ddl_ignores_down
        self.dir = tempfile.mkdtemp(prefix="migrate-runner-")
        self.bin = os.path.join(self.dir, "bin")
        self.mig = os.path.join(self.dir, "migrations")
        os.makedirs(self.bin)
        os.makedirs(self.mig)
        with open(os.path.join(self.bin, "fake.py"), "w") as f:
            f.write(FAKE)
        os.symlink("fake.py", os.path.join(self.bin, "clickhouse-client"))
        os.chmod(os.path.join(self.bin, "fake.py"), 0o755)
        spec = importlib.util.spec_from_file_location("fake_ch", os.path.join(self.bin, "fake.py"))
        self.fake = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.fake)
        self.sh = migrate_sh
        self.state_path = os.path.join(self.dir, "state.json")
        self.files = files if files is not None else synth_files()
        for n, t in self.files.items():
            with open(os.path.join(self.mig, n), "w") as f:
                f.write(t)
        self.st = {"service": {"host": SVC, "route": [], "i": 0}, "servers": {}, "shards": {}, "calls": [],
                   "rules": [], "failpoints": [], "now": NOW, "executed": [],
                   "ddl_ignores_down": ddl_ignores_down}

    # topology -------------------------------------------------------------------------------
    def topology(self, shards=2, reps=2):
        self.st["servers"], self.st["shards"] = {}, {}
        for s in range(1, shards + 1):
            self.st["shards"][str(s)] = {"records": []}
            for r in range(reps):
                self.st["servers"]["s%d%s" % (s, "ab"[r])] = {"shard": s, "up": True, "tables": {}, "has_sm": False,
                                                              "view": []}
        self.relist()
        return self

    def relist(self):
        full = sorted([[s["shard"], n] for n, s in self.st["servers"].items()])
        for s in self.st["servers"].values():
            s["view"] = [list(x) for x in full]

    def route(self, *names):
        self.st["service"]["route"], self.st["service"]["i"] = list(names), 0

    def apply_all(self, names=None):
        """The effect of the files on every server, as if run and recorded on every shard."""
        first = sorted(self.st["servers"])[0]
        for n in sorted(names or self.files):
            for stmt in self.fake.split_stmts(self.files[n]):
                self.fake.apply_stmt(self.st, first, stmt)
        for s in self.st["servers"].values():
            s["has_sm"] = True

    def record(self, shards, names, started=()):
        for s in shards:
            for n in names:
                self.st["shards"][str(s)]["records"].append([n, "2026-12-01 00:00:00"])
            for n in started:
                self.st["shards"][str(s)]["records"].append(["started:" + n, "2026-12-01 00:00:00"])

    def recs(self, shard, started=False):
        return sorted(r[0] for r in self.st["shards"][str(shard)]["records"] if started or not r[0].startswith("started:"))

    def rule(self, **kw):
        self.st["rules"].append(kw)

    def down(self, *names):
        for n in names:
            self.st["servers"][n]["up"] = False

    # run --------------------------------------------------------------------------------------
    def run(self, env=None, expect_timeout=120):
        with open(self.state_path, "w") as f:
            json.dump(self.st, f)
        e = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"], FAKE_STATE=self.state_path,
                 CLICKHOUSE_HOST=SVC, CLICKHOUSE_PORT="9000", CLICKHOUSE_USER="default", CLICKHOUSE_PASSWORD="",
                 MIGRATIONS_DIR=self.mig, CLUSTER="sanzu", WAIT_TIMEOUT="0", TMPDIR=self.dir)
        e.update(env or {})
        p = subprocess.run(["sh", self.sh], env=e, capture_output=True, text=True, timeout=expect_timeout)
        with open(self.state_path) as f:
            self.st = json.load(f)
        self.st["calls_run"] = list(self.st["calls"])
        self.st["calls"] = []
        self.out, self.err, self.rc = p.stdout, p.stderr, p.returncode
        self.all = p.stdout + p.stderr
        ex, self.st["executed"] = self.st["executed"], []
        self.executed = [x.lstrip("- ").split()[0].rstrip(":") for x in ex]
        for r in self.st["rules"]:
            r.pop("hits", None)
        return self

    def done(self):
        if self.keep:
            print("  kept", self.dir)
        else:
            shutil.rmtree(self.dir, ignore_errors=True)


def all_names(w):
    return sorted(w.files)


CASES = []


def case(fn):
    CASES.append(fn)
    return fn


def snapshot_records(w):
    return json.dumps({k: sorted(map(tuple, v["records"])) for k, v in w.st["shards"].items()}, sort_keys=True)


def installed(w, shards=(1, 2), record_on=None, files=None):
    w.apply_all(files)
    w.record(shards if record_on is None else record_on, files or all_names(w))
    return w


# 1 ----------------------------------------------------------------------------------------------
@case
def case01_records_on_one_shard(w):
    """Every file is recorded on shard 1 only; the Service reaches shard 2: nothing runs, shard 2 is repaired."""
    w.topology()
    installed(w, record_on=[1])
    w.route("s2a")
    w.run()
    check(w.rc == 0, "case 1: exit 0, got %d: %s" % (w.rc, w.all))
    check(w.executed == [], "case 1: no file runs, ran %s" % w.executed)
    check(w.recs(2) == all_names(w) and w.recs(1) == all_names(w),
          "case 1: both shards hold every record: %s / %s" % (w.recs(1), w.recs(2)))


# 2 ----------------------------------------------------------------------------------------------
@case
def case02_0203_without_0216(w):
    """0203 recorded on shard 1, 0216 on shard 2, whichever shard the Service reaches: nothing runs."""
    w.topology()
    installed(w, record_on=[])
    w.record([1], ["0001_flows.sql", "0203_exactly_once.sql"])
    w.record([2], ["0001_flows.sql", "0216_dedup_windows.sql"])
    for route in (["s1a"], ["s2b"]):
        w2 = w if route == ["s1a"] else w
        w2.route(*route)
        w2.run()
        check(w2.rc == 0, "case 2 via %s: exit 0, got %d: %s" % (route, w2.rc, w2.all))
        check(w2.executed == [], "case 2 via %s: nothing runs, ran %s" % (route, w2.executed))
        check(w2.recs(1) == all_names(w) and w2.recs(2) == all_names(w),
              "case 2 via %s: both shards end with all three records: %s / %s" % (route, w2.recs(1), w2.recs(2)))
        for t in SIX:
            ws = w2.st["servers"]["s1a"]["tables"][t]["settings"]
            check(ws.get("replicated_deduplication_window") == 250000, "case 2: %s window stays 250000" % t)


# 3 ----------------------------------------------------------------------------------------------
@case
def case03_server_silent(w):
    """One server silent; then one whole shard silent: non-zero, nothing applied, nothing recorded, the server named."""
    for what, down in (("one server", ["s2b"]), ("one whole shard", ["s2a", "s2b"])):
        w.topology()
        w.route("s1a")
        w.down(*down)
        w.st["executed"] = []
        w.run()
        check(w.rc != 0, "case 3 (%s): non-zero exit" % what)
        check(w.executed == [] and snapshot_records(w) == json.dumps({"1": [], "2": []}, sort_keys=True),
              "case 3 (%s): nothing applied or recorded: %s" % (what, w.executed))
        check(down[0] in w.all, "case 3 (%s): names %s: %s" % (what, down[0], w.all))


# 4 ----------------------------------------------------------------------------------------------
@case
def case04_read_fails(w):
    """A server answers SELECT 1 and the cluster list and fails at the read of the records (fails, garbage, cut)."""
    for mode in ("fail", "garbage", "truncate"):
        w.topology()
        installed(w, record_on=[1, 2])
        w.route("s1a")
        w.st["rules"] = []
        w.rule(server="s2a", match=r"SELECT 'end'", mode=mode)
        before = snapshot_records(w)
        w.run()
        check(w.rc != 0, "case 4 (%s): non-zero exit" % mode)
        check(w.executed == [] and snapshot_records(w) == before, "case 4 (%s): nothing applied or recorded" % mode)
        check("s2a" in w.all, "case 4 (%s): names s2a: %s" % (mode, w.all))


# 5 ----------------------------------------------------------------------------------------------
@case
def case05_half_way(w):
    """A file fails half way: started rows on every shard, then the next run reports it with its time and runs it again."""
    w.files["0300_half.sql"] = HALF
    with open(os.path.join(w.mig, "0300_half.sql"), "w") as f:
        f.write(HALF)
    w.topology()
    w.route("s1a")
    w.st["failpoints"] = ["half"]
    w.run()
    check(w.rc != 0, "case 5: first run fails")
    check("0300_half.sql" in w.executed, "case 5: the file ran")
    for s in (1, 2):
        check("started:0300_half.sql" in w.recs(s, started=True) and "0300_half.sql" not in w.recs(s),
              "case 5: shard %d has started: and no applied record: %s" % (s, w.recs(s, started=True)))
    for s in (1, 2):
        for r in w.st["shards"][str(s)]["records"]:
            if r[0].startswith("started:"):
                r[1] = "2026-12-16 09:59:00"
    w.st["failpoints"] = []
    w.route("s2b")
    w.run()
    check(w.rc == 0, "case 5: second run succeeds, got %d: %s" % (w.rc, w.all))
    check("0300_half.sql" in w.all and "2026-12-16 09:59:00" in w.all and "started" in w.all.lower(),
          "case 5: second run reports the unfinished file with its time: %s" % w.all)
    check(w.executed == ["0300_half.sql"], "case 5: only that file runs again, ran %s" % w.executed)
    check("0300_half.sql" in w.recs(1) and "0300_half.sql" in w.recs(2), "case 5: applied on both shards")
    w.run()
    check(w.rc == 0 and w.executed == [] and "2026-12-16 09:59:00" not in w.all,
          "case 5: third run runs and reports nothing: %s" % w.all)


# 6 ----------------------------------------------------------------------------------------------
@case
def case06_record_fails_on_shard2(w):
    """The file ran; the record cannot be written on shard 2: stop naming the shard, the next run repairs it."""
    w.topology()
    installed(w, files=["0001_flows.sql"])
    w.route("s1a")
    w.rule(shard=2, match=r"VALUES \('0203_exactly_once\.sql'", mode="fail")
    w.run()
    check(w.rc != 0 and re.search(r"shard 2|s2a", w.all) is not None, "case 6: stops and names shard 2: %s" % w.all)
    check(w.executed == ["0203_exactly_once.sql"], "case 6: stops after 0203, ran %s" % w.executed)
    check("0203_exactly_once.sql" in w.recs(1) and "0203_exactly_once.sql" not in w.recs(2),
          "case 6: recorded on shard 1 only")
    w.st["rules"] = []
    w.run()
    check(w.rc == 0, "case 6: next run succeeds: %s" % w.all)
    check(w.executed == ["0216_dedup_windows.sql"], "case 6: only 0216 runs, ran %s" % w.executed)
    check(w.recs(1) == all_names(w) and w.recs(2) == all_names(w), "case 6: both shards end with every record")


def add_shard(w, with_tables, with_sm=True):
    w.st["shards"]["3"] = {"records": []}
    for n in "ab":
        s = json.loads(json.dumps(w.st["servers"]["s1a"]))
        s.update(shard=3, tables=s["tables"] if with_tables else {}, has_sm=with_sm)
        w.st["servers"]["s3" + n] = s
    w.relist()


# 7, 8 ---------------------------------------------------------------------------------------------
@case
def case07_new_shard_with_tables(w):
    w.topology()
    installed(w)
    add_shard(w, True)
    w.route("s1a")
    w.run()
    check(w.rc == 0, "case 7: exit 0, got %d: %s" % (w.rc, w.all))
    check(w.executed == [], "case 7: no file runs, ran %s" % w.executed)
    check(w.recs(3) == all_names(w), "case 7: the new shard gets the records: %s" % w.recs(3))
    check("WARN" not in w.all.upper().replace("WARNING: NONE", ""), "case 7: no warning: %s" % w.all)


@case
def case08_new_shard_without_tables(w):
    w.topology()
    installed(w)
    add_shard(w, False, with_sm=False)
    w.route("s1a")
    before = snapshot_records(w)
    w.run()
    check(w.rc == 3, "case 8: exit 3, got %d: %s" % (w.rc, w.all))
    check("s3a" in w.err and "flows_local" in w.err, "case 8: names the server and the table: %s" % w.err)
    check(w.executed == [] and snapshot_records(w) == before, "case 8: nothing runs, nothing recorded")


# 9 ----------------------------------------------------------------------------------------------
@case
def case09_different_cluster_lists(w):
    w.topology()
    w.route("s1a")
    w.st["servers"]["s2b"]["view"] = [v for v in w.st["servers"]["s2b"]["view"] if v[1] != "s1b"]
    w.run()
    check(w.rc != 0 and "s2b" in w.all, "case 9: fails and names s2b: %s" % w.all)
    check(w.executed == [] and snapshot_records(w) == json.dumps({"1": [], "2": []}, sort_keys=True),
          "case 9: nothing applied or recorded")


# 10 --------------------------------------------------------------------------------------------
@case
def case10_windows(w):
    w.topology()
    installed(w)
    w.route("s1a")
    for t in SIX[:4]:
        w.st["servers"]["s1b"]["tables"][t]["settings"]["replicated_deduplication_window"] = 100000
    w.run()
    check(w.rc == 4, "case 10: exit 4, got %d: %s" % (w.rc, w.all))
    for t in SIX[:4]:
        check(re.search(r"s1b.*sanzu\.%s\b|sanzu\.%s\b.*s1b" % (t, t), w.err) is not None, "case 10: names %s on s1b" % t)
        check("ALTER TABLE sanzu.%s ON CLUSTER 'sanzu'" % t in w.err, "case 10: prints the ALTER for %s" % t)
    check(w.executed == [], "case 10: runs nothing")
    w.st["servers"]["s1b"]["tables"] = json.loads(json.dumps(w.st["servers"]["s1a"]["tables"]))
    w.run()
    check(w.rc == 0, "case 10: repaired, exit 0: %s" % w.all)


# 11 --------------------------------------------------------------------------------------------
@case
def case11_view_missing(w):
    w.topology()
    installed(w)
    w.route("s2a")
    del w.st["servers"]["s2b"]["tables"]["flows_1m_mv"]
    w.run()
    check(w.rc == 4 and "flows_1m_mv" in w.err and "s2b" in w.err, "case 11: exit 4 naming view and server: %s" % w.all)


# 12 --------------------------------------------------------------------------------------------
@case
def case12_ttl_differs(w):
    w.topology()
    installed(w)
    w.route("s1a")
    w.st["servers"]["s1b"]["tables"]["flows_local"]["ttl"] = "a + INTERVAL 7 DAY"
    w.st["servers"]["s2a"]["tables"]["extra_tab"] = w.fake.new_table("extra_tab", "Memory")
    w.run()
    check(w.rc == 0, "case 12: warnings only, exit 0, got %d: %s" % (w.rc, w.all))
    check(re.search(r"warn.*flows_local", w.all, re.I) is not None, "case 12: warns about the TTL: %s" % w.all)
    check(re.search(r"warn.*extra_tab", w.all, re.I) is not None, "case 12: warns about the unknown table: %s" % w.all)


# 13 --------------------------------------------------------------------------------------------
@case
def case13_one_shard_two_replicas(w):
    w.topology(1, 2)
    w.route("s1a")
    w.run()
    check(w.rc == 0 and w.executed == all_names(w), "case 13: first install runs every file: %s %s" % (w.executed, w.all))
    check(w.recs(1) == all_names(w), "case 13: all recorded")
    w.route("s1b")
    w.run()
    check(w.rc == 0 and w.executed == [] and "0 applied" in w.out, "case 13: second run does nothing: %s" % w.all)
    check("WARN" not in w.all.upper(), "case 13: no warning: %s" % w.all)


def set_windows(w, which=SIX, win=250000, secs=3600):
    for srv in w.st["servers"].values():
        for t in which:
            srv["tables"][t]["settings"].update(replicated_deduplication_window=win,
                                                replicated_deduplication_window_seconds=secs)


@case
def case19_windows_rule(w):
    """Equal and higher everywhere passes quietly; one table higher, or equal but lower, fails (the ALTER never lowers)."""
    w.topology()
    installed(w)
    w.route("s1a")
    set_windows(w, SIX, 300000, 7200)
    w.run()
    check(w.rc == 0 and "WARN" not in w.all.upper(), "case 19: equal, higher pair passes without a warning: %s" % w.all)
    set_windows(w, SIX, 250000, 3600)
    set_windows(w, ["flows_1h_local"], 300000, 3600)
    w.run()
    check(w.rc == 4, "case 19: one table higher fails: rc %d" % w.rc)
    check("replicated_deduplication_window = 300000" in w.err and "ALTER TABLE sanzu.flows_local ON CLUSTER" in w.err,
          "case 19: the ALTER carries the highest value: %s" % w.err)
    check("= 250000, replicated" not in w.err, "case 19: no ALTER lowers an operator's value")
    set_windows(w, SIX, 200000, 3600)
    w.run()
    check(w.rc == 4 and "250000" in w.err, "case 19: equal but below 0216 fails: rc %d" % w.rc)
    set_windows(w, SIX, 250000, 1800)
    w.run()
    check(w.rc == 4, "case 19: seconds below 0216 fail: rc %d" % w.rc)


@case
def case20_column_missing_on_one_server(w):
    """Every record exists, one server lacks a column a migration added: exit 4 naming server, table, column."""
    w.topology()
    installed(w)
    w.route("s1a")
    w.st["servers"]["s2b"]["tables"]["flows_local"]["cols"] = [c for c in w.st["servers"]["s2b"]["tables"]["flows_local"]["cols"] if c[0] != "b"]
    w.run()
    check(w.rc == 4 and "s2b" in w.err and "flows_local" in w.err and "column b" in w.err,
          "case 20: exit 4 names server, table and column: rc %d %s" % (w.rc, w.err))
    check("Repair:" in w.err and "do not run an old migration" in w.err, "case 20: ends with the repair")
    check(w.executed == [], "case 20: no old file runs")


@case
def case16_count_row_not_first(w):
    """The row count of a records read is found wherever the server sorts it (ORDER BY after UNION ALL)."""
    w.topology()
    installed(w)
    w.route("s1a")
    w.rule(match=r"select 'end'", mode="endlast")
    w.run()
    check(w.rc == 0 and w.executed == [], "case 16: a count row that is not first is read: %s" % w.all)


@case
def case17_file_list_checks(w):
    """An empty or unreadable MIGRATIONS_DIR is an error, not '0 applied'."""
    w.topology()
    w.route("s1a")
    for f in list(w.files):
        os.remove(os.path.join(w.mig, f))
    w.run()
    check(w.rc != 0 and "no migration files" in w.all, "case 17: empty directory is an error: %s" % w.all)
    check(snapshot_records(w) == json.dumps({"1": [], "2": []}, sort_keys=True), "case 17: nothing recorded")
    w.run(env={"MIGRATIONS_DIR": os.path.join(w.dir, "missing")})
    check(w.rc != 0, "case 17: a missing directory is an error")


@case
def case18_three_files_all_applied(w):
    """Three files to apply: all three run and are recorded, and the totals add up."""
    w.topology()
    w.route("s1a")
    w.run()
    check(w.rc == 0 and w.executed == all_names(w) and "3 applied, 0 already" in w.out,
          "case 18: all three applied: %s %s" % (w.executed, w.all))
    check(w.recs(1) == all_names(w) and w.recs(2) == all_names(w), "case 18: all three recorded on both shards")


# discipline -----------------------------------------------------------------------------------------
@case
def case14_calls(w):
    """DDL in throw mode; no password on a command line; statements after the read on one fixed server."""
    w.topology()
    w.route("s1a", "s2b", "s1b")
    w.run(env={"CLICKHOUSE_PASSWORD": "s3cret-pw"})
    check(w.rc == 0, "case 14: first install: %s" % w.all)
    calls = w.st["calls_run"]
    ddl = [c for c in calls if c["multi"] or re.match(r"create ", c["q"], re.I)]
    check(ddl and all("--distributed_ddl_output_mode=throw" in c["flags"] for c in ddl),
          "case 14: every DDL call passes --distributed_ddl_output_mode=throw")
    check(not w.st.get("password_on_argv"), "case 14: no --password on a command line")
    check(set(w.st["password_env"]) == {"s3cret-pw"}, "case 14: the password reaches every call through the environment")
    fixed = {c["target"] for c in calls if c["multi"] or re.match(r"create (database|table)", c["q"], re.I)}
    check(len(fixed) == 1, "case 14: files and ON CLUSTER statements run on one server: %s" % fixed)
    check(all(c["host"] != SVC for c in calls if c["multi"] or re.match(r"(insert|create)", c["q"], re.I)),
          "case 14: files, inserts and creates never go through the Service")
    check(w.recs(1) == all_names(w) and w.recs(2) == all_names(w), "case 14: first install recorded on both shards")


@case
def case15_real_files(w):
    """The real migrations directory on 2 shards x 2 replicas: first install, then a run that does nothing."""
    real = {n: open(os.path.join(REAL_DIR, n)).read() for n in sorted(os.listdir(REAL_DIR)) if n.endswith(".sql")}
    w.files = real
    for n, t in real.items():
        with open(os.path.join(w.mig, n), "w") as f:
            f.write(t)
    w.topology()
    w.route("s1a", "s2a")
    w.run(expect_timeout=300)
    check(w.rc == 0 and len(w.executed) == len(real), "case 15: first install runs %d files: rc %d, %d ran: %s" % (
        len(real), w.rc, len(w.executed), w.all[-400:]))
    w.route("s2b")
    w.run(expect_timeout=300)
    check(w.rc == 0 and w.executed == [], "case 15: second run does nothing: rc %d %s" % (w.rc, w.all[-400:]))
    check(w.recs(1) == sorted(real) and w.recs(2) == sorted(real), "case 15: every file recorded on both shards")
    for t in SIX:
        got = w.st["servers"]["s2b"]["tables"].get(t, {}).get("settings", {})
        check(got.get("replicated_deduplication_window") == 250000 and got.get("replicated_deduplication_window_seconds") == 3600,
              "case 15: %s ends at 250000 / 3600 (0216): %s" % (t, got))


# Rule removal: each mutant is a copy of migrate.sh in which the line tagged `# rule:<tag>` is replaced.
# The case must then FAIL; a mutant that passes means the case does not test its rule.
MUTANTS = [
    ("case02_0203_without_0216", {"union": 'cp "$T/rec.1" "$T/all.rows"'}),
    ("case03_server_silent", {"wait-each": ":", "same-lists": ":",
                              "read-answer": "printf 'end\\t0\\t\\n' > \"$T/raw.$_i\""}),
    ("case05_half_way", {"started": ":"}),
    ("case08_new_shard_without_tables", {"new-shard": ":"}),
    ("case10_windows", {"schema-check": ":"}),
]


def mutate(src, repl):
    out = []
    for tag, new in repl.items():
        hits = [i for i, l in enumerate(src) if re.search(r"# rule:%s$" % re.escape(tag), l)]
        if len(hits) != 1:
            raise RuntimeError("rule tag %r found %d times in migrate.sh" % (tag, len(hits)))
        src[hits[0]] = new
    return src


def run_mutants(only):
    global fails
    lines = open(REAL_MIGRATE).read().split("\n")
    for name, repl in MUTANTS:
        if only and not any(o in name for o in only):
            continue
        fn = next(f for f in CASES if f.__name__ == name)
        d = tempfile.mkdtemp(prefix="migrate-mutant-")
        path = os.path.join(d, "migrate.sh")
        with open(path, "w") as f:
            f.write("\n".join(mutate(list(lines), repl)))
        saved_fails, saved_passes = list(fails), passes
        # A silent server is also caught by the ON CLUSTER statements that wait for it; the mutant
        # runs on a server that does not wait for hosts, so only the three rules above remain.
        w = World(name, path, ddl_ignores_down=(name == "case03_server_silent"))
        sys.stdout, real_out = open(os.devnull, "w"), sys.stdout
        try:
            fn(w)
        finally:
            sys.stdout = real_out
            w.done()
        failed = len(fails) > len(saved_fails)
        del fails[len(saved_fails):]
        print("mutant (%s without %s): %s" % (name, ", ".join(repl), "case fails, as it must" if failed else "SURVIVED"))
        if not failed:
            fails.append("mutant %s survived: the case does not test the rule" % name)
        shutil.rmtree(d, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--migrate-sh", default=REAL_MIGRATE)
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("only", nargs="*")
    a = ap.parse_args()
    for fn in CASES:
        if a.only and not any(o in fn.__name__ for o in a.only):
            continue
        print(fn.__name__)
        before = len(fails)
        w = World(fn.__name__, a.migrate_sh, keep=a.keep)
        try:
            fn(w)
        except Exception as e:  # a harness error is a failure, not a crash
            fails.append("%s: %r" % (fn.__name__, e))
            print("  ERROR:", repr(e))
        finally:
            w.done()
        print("  ok" if len(fails) == before else "  FAILED")
    if a.migrate_sh == REAL_MIGRATE:
        run_mutants(a.only)
    print("%d checks passed, %d failed" % (passes, len(fails)))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
