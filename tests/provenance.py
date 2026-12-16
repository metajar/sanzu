#!/usr/bin/env python3
"""Live check of Kafka provenance and its audit (`make up` first). Ports come from .env.

Known records go to flows-raw partitions 0 and 1 (in two bursts, so generator records sit
between them). All have time_received about 6 h ago, so the audit window holds only them.
  1. every stored row carries exactly the (partition, offset) Kafka gave its record;
  2. one record that cannot be decoded and one ClickHouse rejects: the audit reports their
     offsets as dead_lettered, nothing unexplained, no duplicates;
  3. the rejected row, replayed from flows-dlq, is stored with its original pair;
  4. re-inserted rows, and a real redelivery (Connect stopped, group rewound): the audit
     reports exactly those duplicates;
  5. deleted rows: exactly those offsets are unexplained, exit status 1;
  6. the Pipeline health panel queries, run as user grafana, give the same counts;
  7. audit edge cases on a scratch table: pending and acknowledged-but-not-stored offsets,
     rows without provenance, a gap filled by an older time_received, block boundaries,
     different flows sharing an offset;
  8. Connect newer than the schema (a second Connect on its own topics, with the real
     pipeline plus one field the table lacks): nothing stored, nothing dead-lettered, offsets
     uncommitted; with the column added every held row is stored with it and its offset, and
     a row the constraint rejects goes to the DLQ. The DLQ replay waits the same way.
Without a stack, `--static` checks that no INSERT overrides input_format_skip_unknown_fields
and how pipeline-at-least-once.yaml and replay-at-least-once.yaml classify real ClickHouse errors
(exactly-once classifies in the sink, enrichers/sink).
Step 5 makes raw and rollups differ, so on exit, passed or failed, every row of this run
(it has its own exporter address) is deleted from flows_local and the three rollups, and
the rollup reconciliation (migration 0201) is made to check the hour on both replicas: any
difference left there fails the test.
Quiet on success (VERBOSE=1 shows the audits); non-zero with a reason on failure.
"""
import base64
import ipaddress
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
sys.dont_write_bytecode = True
import flowpb  # noqa: E402

KCAT = os.environ.get("KCAT_IMAGE", "edenhill/kcat:1.7.1")
AUDIT = os.path.join(ROOT, "clickhouse", "audit", "provenance.py")
ENV_FILE = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
NO_P, NO_O = 65535, 18446744073709551615
REJECT_PORT = 31339
SCRATCH = "sanzu.provenance_audit_test"
TABLES = ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local")
REPLICAS = ("clickhouse-01", "clickhouse-02")


class Fail(Exception):
    pass


def env(name, default):
    try:
        with open(ENV_FILE) as f:
            for line in f:
                if line.startswith(name + "="):
                    return line.split("=", 1)[1].strip() or default
    except OSError:
        pass
    return default


URL = f"http://localhost:{env('CLICKHOUSE_HTTP_PORT', '8123')}/"
NET = env("COMPOSE_PROJECT_NAME", "docker") + "_default"
# Compose names the Connect image sanzu-connect:${SANZU_VERSION:-dev}; `make` exports the version, a direct run
# of this script must do the same or a restart of Connect below would use another (stale) image.
try:
    os.environ.setdefault("SANZU_VERSION", open(os.path.join(ROOT, "VERSION")).read().strip())
except OSError:
    pass
COMPOSE = ["docker", "compose"] + (["--env-file", ENV_FILE] if os.path.exists(ENV_FILE) else []) + [
    "-f", os.path.join(ROOT, "deploy", "docker", "compose.yaml")]


def q(sql, user="default", password=""):
    req = urllib.request.Request(URL, data=sql.encode(), headers={
        "X-ClickHouse-User": user, "X-ClickHouse-Key": password})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read().decode().strip()
    except urllib.error.HTTPError as e:
        raise Fail(f"ClickHouse: {e.read().decode()[:500]}\n{sql[:300]}")


def connect_image():
    """The stack's Connect image (the Sanzu build: connect/processors/enrich_plugins.yaml needs it);
    CONNECT_IMAGE overrides."""
    if os.environ.get("CONNECT_IMAGE"):
        return os.environ["CONNECT_IMAGE"]
    cid = sh(COMPOSE + ["ps", "-q", "connect"]).strip()
    if not cid:
        raise Fail("no running connect container to take the image from (set CONNECT_IMAGE)")
    return sh(["docker", "inspect", "-f", "{{.Config.Image}}", cid]).strip()


def sh(cmd, timeout=300):
    # stdin closed: clickhouse-client would wait on an open pipe for more INSERT data
    r = subprocess.run(cmd, capture_output=True, text=True, errors="replace", timeout=timeout, cwd=ROOT,
                       stdin=subprocess.DEVNULL)
    if r.returncode != 0:
        raise Fail(f"{' '.join(cmd)[:200]}: exit {r.returncode}: {(r.stderr or r.stdout)[-600:]}")
    return r.stdout


def kafka(cmd):
    return sh(COMPOSE + ["exec", "-T", "kafka", "sh", "-c", f"KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/{cmd}"])


def delivery():
    """The delivery mode Connect runs in: exactly-once or at-least-once."""
    out = sh(COMPOSE + ["exec", "-T", "connect", "printenv", "SANZU_DELIVERY"]).strip()
    return out or "exactly-once"


def already_stored():
    """sanzu_sink_rows_total{result="already_stored"} of Connect (exactly-once): rows the sink found in raw."""
    out = sh(COMPOSE + ["exec", "-T", "connect", "wget", "-qO-", "http://127.0.0.1:4195/metrics"])
    return sum(int(float(line.rsplit(" ", 1)[1])) for line in out.splitlines()
               if line.startswith("sanzu_sink_rows_total{") and 'result="already_stored"' in line)


def committed(group="sanzu-connect", topic="flows-raw"):
    out = kafka(f"kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group {group} 2>/dev/null")
    return {int(f[2]): int(f[3]) for f in (line.split() for line in out.splitlines())
            if len(f) > 3 and f[1] == topic and f[2].isdigit() and f[3].isdigit()}


def waitfor(what, check, timeout=120):
    end = time.time() + timeout
    while True:
        if check():
            return
        if time.time() > end:
            raise Fail(f"{what} (after {timeout} s)")
        time.sleep(2)


def eq(got, want, what):
    if got != want:
        raise Fail(f"{what}: got {got!r}, want {want!r}")


def audit(t_from, t_to, *extra, rc=0, user=None):
    cmd = [sys.executable, AUDIT, "--from", str(t_from), "--to", str(t_to), "--json", *extra]
    child = dict(os.environ, ENV_FILE=ENV_FILE)
    if user:
        child.update(CLICKHOUSE_USER=user, CLICKHOUSE_PASSWORD=user)
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=600, cwd=ROOT, env=child)
    if r.returncode not in (0, 1):
        raise Fail(f"audit exit {r.returncode}: {r.stderr[-600:]}")
    res = json.loads(r.stdout)
    if os.environ.get("VERBOSE"):
        print(json.dumps(res["totals"]), "rc", r.returncode)
    eq(r.returncode, rc, f"audit exit status (totals {res['totals']})")
    return res


def totals(res, what, **want):
    got = {k: res["totals"][k] for k in want}
    eq(got, want, what)


def produce(tmp, burst, topic="flows-raw"):
    """burst: [(partition, key, bytes)], one record each, in order."""
    script = []
    for part, key, payload in burst:
        with open(os.path.join(tmp, key), "wb") as f:
            f.write(payload)
        script.append(f"kcat -b kafka:9092 -t {topic} -P -p {part} -k {key} /w/{key}")
    os.chmod(tmp, 0o755)
    sh(["docker", "run", "--rm", "--network", NET, "-v", f"{tmp}:/w:ro", "--entrypoint", "sh", KCAT,
        "-ec", "\n".join(script)])


def flow(i, t, src_port, exporter):
    with open(os.path.join(ROOT, "connect", "tests", "fixtures", "flow_v4.json")) as f:
        d = json.load(f)
    d.update(time_received_ns=(t + i) * 10**9 + 1, time_flow_start_ns=(t + i - 10) * 10**9,
             time_flow_end_ns=(t + i) * 10**9, src_port=src_port, dst_port=42000 + i,
             sampler_address=base64.b64encode(ipaddress.ip_address(exporter).packed).decode())
    return flowpb.record(flowpb.encode(d))


def panel_sql(title):
    with open(os.path.join(ROOT, "grafana", "dashboards", "pipeline-health.json")) as f:
        d = json.load(f)
    for row in d["panels"]:
        for p in row.get("panels") or []:
            if p["title"] == title:
                return p["targets"][0]["rawSql"]
    raise Fail(f"no panel {title!r}")


def panel(title, t_from, t_to, table="sanzu.flows"):
    sql = panel_sql(title).replace("FROM sanzu.flows\n", f"FROM {table}\n")
    sql = sql.replace("$__timeFilter(time_received)",
                      f"time_received >= toDateTime({t_from}) AND time_received <= toDateTime({t_to})")
    sql = sql.replace("$__fromTime", f"toDateTime({t_from})").replace("$__toTime", f"toDateTime({t_to})")
    sql = sql.replace("$__interval_s", "60")
    out = q(sql, "grafana", "grafana")
    return sum(int(line.split("\t")[-1]) for line in out.splitlines())


def static_checks():
    """No INSERT overrides input_format_skip_unknown_fields: the sanzu_ingest profile sets it
    to 0, so a row with a column the table lacks is held, never stored without the value."""
    # exactly-once inserts through the sink, which sets its own (pinned) parameters: no URLs in its files
    for name, n in (("pipeline-at-least-once.yaml", 2), (os.path.join("dlq", "replay-at-least-once.yaml"), 1),
                    ("pipeline.yaml", 0), (os.path.join("dlq", "replay.yaml"), 0)):
        with open(os.path.join(ROOT, "connect", name)) as f:
            urls = re.findall(r"url: '[^\n]*INSERT%20INTO[^\n]*", f.read())
        eq(len(urls), n, f"INSERT URLs in connect/{name}")
        for u in urls:
            if "input_format_skip_unknown_fields" in u:
                raise Fail(f"connect/{name}: INSERT sets input_format_skip_unknown_fields: {u[:160]}")


# Error texts as ClickHouse 26.8 returns them through Connect: (DATA error?, text)
PREFIX = ("http://clickhouse-01:8123/?query=xxxxx: HTTP request returned unexpected response code "
          "(400): 400 Bad Request, Error: ")
ERRORS = [
    (False, PREFIX + "Code: 117. DB::Exception: Unknown field found while parsing JSONEachRow format: "
                     "kafka_offset: (at row 1): While executing ParallelParsingBlockInputFormat. (INCORRECT_DATA)"),
    (True, PREFIX + "Code: 117. DB::Exception: Cannot parse JSON object here: : (at row 2). (INCORRECT_DATA)"),
    (True, PREFIX + "Code: 27. DB::Exception: Cannot parse input: expected '\"' before: 'x': (while reading "
                    "the value of key bytes): (at row 1). (CANNOT_PARSE_INPUT_ASSERTION_FAILED)"),
    # a value that quotes the message must not turn a bad row into one that is retried forever
    (True, PREFIX + "Code: 27. DB::Exception: Cannot parse input near 'Unknown field found while parsing'"),
    (True, PREFIX + "Code: 469. DB::Exception: Constraint `prov_reject` for table sanzu.flows_local is violated. "
                    "(VIOLATED_CONSTRAINT)"),
    (False, "Post \"http://clickhouse-01:8123/\": dial tcp: connect: connection refused"),
]


def classification():
    """Run the DATA-error expressions of pipeline-at-least-once.yaml and replay.yaml on ERRORS."""
    def expression(name, marker):
        with open(os.path.join(ROOT, "connect", name)) as f:
            lines = f.read().splitlines()
        i = next(n for n, line in enumerate(lines) if line.strip() == marker)
        out = []
        for line in lines[i + 1:]:
            if line.strip() in ("output:", "processors:"):
                return " ".join(out)
            out.append(line.strip())
        raise Fail(f"connect/{name}: no end of the DATA-error check")

    checks = {
        # exactly-once classifies in the sink (enrichers/sink, its unit tests): this is the stock-image pipeline
        "pipeline-at-least-once.yaml": expression("pipeline-at-least-once.yaml", "- check: &data_error >-").replace(
            '@fallback_error.or("")', "this.e"),
        os.path.join("dlq", "replay-at-least-once.yaml"):
            expression(os.path.join("dlq", "replay-at-least-once.yaml"), "- check: >-").replace(
            "errored() && ", "").replace("error()", "this.e"),
    }
    for name, expr in checks.items():
        r = subprocess.run(["docker", "run", "--rm", "-i", "redpandadata/connect:4.121.0", "blobl",
                            f"root = {expr}"], input="".join(json.dumps({"e": e}) + "\n" for _, e in ERRORS),
                           capture_output=True, text=True, timeout=120)
        got = r.stdout.split()
        if len(got) != len(ERRORS):
            raise Fail(f"connect/{name}: could not evaluate {expr!r}: {r.stderr[-300:]}")
        for (data, text), g in zip(ERRORS, got):
            eq(g == "true", data, f"connect/{name}: DATA error? {text[len(PREFIX):][:90] or text[:90]}")


def column(add):
    """Add or drop the column the 'newer' Connect writes; Distributed last when adding and
    first when dropping, so that it never has a column flows_local lacks."""
    for table in (("flows_local", "flows") if add else ("flows", "flows_local")):
        q(f"ALTER TABLE sanzu.{table} ON CLUSTER sanzu "
          + ("ADD COLUMN IF NOT EXISTS upgrade_probe UInt8 DEFAULT 0" if add
             else "DROP COLUMN IF EXISTS upgrade_probe"))


def newer_schema(tmp, run):
    skip = q("SELECT getSetting('input_format_skip_unknown_fields')", "sanzu_ingest")
    if skip not in ("0", "false"):
        raise Fail(f"user sanzu_ingest has input_format_skip_unknown_fields={skip}: its profile must set 0, "
                   "or a column missing from the table is silently dropped")
    start = int(time.time())
    tag = f"upg{start}"
    t = run["upgrade_time"]
    exporter = run["exporter"].split(":")[-1]
    connect = os.path.join(tmp, "newer")
    shutil.copytree(os.path.join(ROOT, "connect"), connect)
    path = os.path.join(connect, "pipeline-at-least-once.yaml")
    with open(path) as f:
        # a step after the hot path (either form): the row gets the new column
        text, n = re.subn(r"^( +)- resource: flow_\$\{CONNECT_PIPELINE:native\}$",
                          r"\g<0>\n\1- mutation: 'root.upgrade_probe = 1'", f.read(), flags=re.M)
    eq(n, 1, "place to add the new field in pipeline-at-least-once.yaml")
    with open(path, "w") as f:
        f.write(text)
    sh(["chmod", "-R", "a+rX", tmp])
    run["containers"] += [f"{tag}-connect", f"{tag}-replay"]
    run["topics"] += [tag, f"{tag}-dlq"]
    for topic in (tag, f"{tag}-dlq"):
        kafka(f"kafka-topics.sh --bootstrap-server kafka:9092 --create --topic {topic} --partitions 1")
    q(f"ALTER TABLE sanzu.flows_local ON CLUSTER sanzu ADD CONSTRAINT prov_reject CHECK src_port != {REJECT_PORT}")
    records = [(0, f"{tag}-{i}", flow(i, t, REJECT_PORT if i == 3 else 443, exporter)) for i in range(4)]
    produce(tmp, records, tag)
    sh(["docker", "run", "-d", "--name", f"{tag}-connect", "--network", NET, "-v", f"{connect}:/connect:ro",
        "-e", f"KAFKA_TOPIC_RAW={tag}", "-e", f"KAFKA_TOPIC_DLQ={tag}-dlq", "-e", f"KAFKA_CONSUMER_GROUP={tag}",
        connect_image(), "run", "-r", "/connect/processors/*.yaml", "/connect/pipeline-at-least-once.yaml"])

    def logs():
        r = subprocess.run(["docker", "logs", f"{tag}-connect"], capture_output=True, text=True, errors="replace")
        return r.stdout + r.stderr

    def stored():
        has = q("SELECT count() FROM system.columns WHERE database = 'sanzu' AND table = 'flows' "
                "AND name = 'upgrade_probe'") == "1"
        rows = q(f"SELECT dst_port - 42000, {'upgrade_probe' if has else 0}, kafka_partition, kafka_offset "
                 f"FROM sanzu.flows WHERE exporter_address = toIPv6('{run['exporter']}') AND time_received >= "
                 f"toDateTime({t}) AND time_received < toDateTime({t + 60}) ORDER BY dst_port, kafka_offset")
        return [tuple(int(x) for x in line.split("\t")) for line in rows.splitlines()]

    def dead():
        out = kafka(f"kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic {tag}-dlq 2>/dev/null")
        return sum(int(line.split(":")[2]) for line in out.split())

    # held: retried, nothing stored, dead-lettered or committed
    waitfor("the newer Connect never tried to insert", lambda: "Unknown field found" in logs(), 60)
    time.sleep(20)  # several retries
    eq(stored(), [], "rows stored while the table lacks the column")
    eq(dead(), 0, "records in the DLQ while the table lacks the column")
    eq(committed(tag, tag).get(0, 0), 0, "committed offset while the table lacks the column")
    # migrated: the good rows are stored with the value; the bad row is still a bad row
    column(add=True)
    waitfor("held rows not stored after the column was added", lambda: len(stored()) >= 3 and dead() >= 1, 60)
    waitfor("offsets not committed", lambda: committed(tag, tag).get(0, 0) >= 4, 60)
    eq(stored(), [(i, 1, 0, i) for i in range(3)], "(flow, new column, partition, offset) after the migration")
    eq(dead(), 1, "records in the DLQ after the migration")
    sh(["docker", "rm", "-f", f"{tag}-connect"])

    # the DLQ replay of a row with that column, while it is missing again: waits, same way
    column(add=False)
    q("ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT prov_reject")
    log = os.path.join(tmp, "replay.log")
    with open(log, "w") as out:
        replay = subprocess.Popen(
            ["docker", "run", "--rm", "--name", f"{tag}-replay", "--network", NET, "-v",
             f"{os.path.join(ROOT, 'connect')}:/connect:ro", "-e", f"KAFKA_TOPIC_DLQ={tag}-dlq", "--entrypoint",
             "sh", connect_image(), "/connect/dlq/replay.sh", "--group", f"{tag}-replay",
             "--idle", "8"], stdout=out, stderr=subprocess.STDOUT)

    def replay_log():
        with open(log, errors="replace") as f:
            return f.read()

    waitfor("the replay does not report the unknown field", lambda: "Unknown field found" in replay_log(), 60)
    time.sleep(15)  # longer than --idle: a record being retried keeps the run going
    eq((replay.poll(), len(stored()), dead()), (None, 3, 1),
       "(replay exit status, rows stored, DLQ records) while the column is missing")
    column(add=True)
    replay.wait(timeout=90)
    if replay.returncode != 0 or " replayed=1 redlq=0 " not in replay_log():
        raise Fail(f"replay did not store the held row:\n{replay_log()[-800:]}")
    got = stored()
    eq([(r[0], r[2], r[3]) for r in got], [(i, 0, i) for i in range(4)], "after replay: (flow, partition, offset)")
    eq(got[3][1], 1, "new column of the replayed row")


def chx(replica, sql):
    return sh(COMPOSE + ["exec", "-T", replica, "clickhouse-client", "-q", sql]).strip()


def reconciled(hours):
    """Make the reconciliation of migration 0201 check these hours now, on both replicas, and
    fail on any difference. It looks at an older hour only if that hour's newest check
    differed, so such a row is recorded first (as tests/rollups.sh does)."""
    for r in REPLICAS:
        for table in TABLES:
            chx(r, f"SYSTEM SYNC REPLICA sanzu.{table}")
        for _ in range(5):  # a refresh already running may not include the hours: ask again
            for h in hours:
                chx(r, "INSERT INTO sanzu.rollup_reconcile (check_time, replica, hour, `rollup`, raw_flows) "
                       f"VALUES (now64(3), hostName(), toDateTime({h}), '1h', 1)")
            mark = chx(r, "SELECT toUnixTimestamp64Milli(now64(3))")
            chx(r, "SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv")
            chx(r, "SYSTEM WAIT VIEW sanzu.rollup_reconcile_mv")
            new = (f"FROM sanzu.rollup_reconcile WHERE check_time > fromUnixTimestamp64Milli({mark}) "
                   f"AND hour IN ({', '.join(f'toDateTime({h})' for h in hours)})")
            if chx(r, f"SELECT uniqExact(hour, `rollup`) {new}") == str(3 * len(hours)):
                break
            time.sleep(2)
        else:
            raise Fail(f"{r}: the reconciliation did not check the test's hours")
        bad = chx(r, "SELECT hour, `rollup`, raw_flows, rollup_flows, raw_bytes, rollup_bytes "
                     f"{new} AND differs ORDER BY hour, `rollup`")
        if bad:
            raise Fail(f"{r}: raw and rollups differ after the test (hour, rollup, raw/rollup flows, "
                       f"raw/rollup bytes):\n{bad}")


def cleanup(run):
    """Remove every row of this run from raw and the rollups, then prove they agree."""
    for name in run.get("containers", []):
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=60)
    for topic in run.get("topics", []):
        kafka(f"kafka-topics.sh --bootstrap-server kafka:9092 --delete --if-exists --topic {topic}")
    if run.get("containers"):
        column(add=False)
    q("ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT IF EXISTS prov_reject")
    if "exporter" not in run:
        return
    # A record still being inserted could land between the deletes: let Connect finish first.
    sh(COMPOSE + ["up", "-d", "--no-deps", "--wait", "connect"])
    waitfor("cleanup: sanzu-connect did not commit past the test records",
            lambda: all(committed().get(p, 0) >= e for p, e in run["ends"].items()), 60)
    # the sketches too: distinct_reconcile_mv (0218) compares them with raw
    for table in TABLES + ("flows_distinct_5m_local", "flows_distinct_1h_local"):
        # replicated: one replica is enough, and mutations_sync=2 waits for both
        q(f"ALTER TABLE sanzu.{table} DELETE WHERE exporter_address = toIPv6('{run['exporter']}') "
          "SETTINGS mutations_sync = 2")
    reconciled(run["hours"])


def live(tmp, run):
    start = int(time.time())
    # an address of its own (benchmarking range), so that cleanup finds this run's rows
    exporter = f"198.18.{start // 256 % 256}.{start % 256}"
    t = start - 6 * 3600
    # a minute that no earlier run (or anything else) has rows in
    while q(f"SELECT count() FROM sanzu.flows WHERE time_received >= toDateTime({t - 60}) "
            f"AND time_received < toDateTime({t + 180})") != "0":
        t -= 600
    window = (t, t + 60)
    tag = f"prov{start}"
    q(f"ALTER TABLE sanzu.flows_local ON CLUSTER sanzu ADD CONSTRAINT prov_reject CHECK src_port != {REJECT_PORT}")

    def rec(part, i, port=443):
        return part, f"{tag}-{i}", flow(i, t, port, exporter)

    burst1 = [rec(0, i) for i in range(4)] + [
        rec(1, 8), rec(1, 9), (1, f"{tag}-garbage", b"not a goflow2 record"), rec(1, 10, REJECT_PORT)]
    burst2 = [rec(0, i) for i in range(4, 8)] + [rec(1, i) for i in range(11, 16)]
    # step 8 uses the empty minute right after
    run.update(exporter=f"::ffff:{exporter}", ends={}, containers=[], topics=[], upgrade_time=t + 60,
               hours=sorted({x - x % 3600 for x in (t, t + 15, t + 60, t + 75)}))
    produce(tmp, burst1)
    time.sleep(5)  # generator records get offsets between the two bursts
    produce(tmp, burst2)

    # what Kafka assigned
    out = sh(["docker", "run", "--rm", "--network", NET, KCAT, "-b", "kafka:9092", "-t", "flows-raw",
              "-C", "-o", f"s@{(start - 5) * 1000}", "-e", "-q", "-f", "\n@@%k %p %o\n"])
    where_is = {k: (int(p), int(o)) for k, p, o in re.findall(rf"^@@({tag}-\w+) (\d+) (\d+)$", out, re.M)}
    eq(len(where_is), 17, "records found in flows-raw")
    pair = {i: where_is[f"{tag}-{i}"] for i in range(16)}
    ends = {p: max(o for pp, o in where_is.values() if pp == p) + 1 for p in (0, 1)}
    run["ends"] = ends
    waitfor("sanzu-connect did not commit past the test records",
            lambda: all(committed().get(p, 0) >= e for p, e in ends.items()))

    mine = f"time_received >= toDateTime({window[0]}) AND time_received < toDateTime({window[1]})"

    def stored():
        rows = q(f"SELECT dst_port - 42000, kafka_partition, kafka_offset FROM sanzu.flows WHERE {mine} "
                 "AND dst_port BETWEEN 42000 AND 42015 ORDER BY dst_port, kafka_offset")
        return [tuple(int(x) for x in line.split("\t")) for line in rows.splitlines()]

    # 1. exact provenance (record 10 is rejected: not stored)
    want = [(i, *pair[i]) for i in range(16) if i != 10]
    waitfor(f"{len(want)} test rows not stored", lambda: len(stored()) >= len(want))
    eq(stored(), want, "stored (flow, kafka_partition, kafka_offset) against Kafka's")

    # 2. dead-lettered offsets are told from lost ones
    res = audit(*window, "--docker")
    totals(res, "after ingest", duplicate_rows=0, missing=2, dead_lettered=2, unexplained=0)
    eq(res["rows"], 15, "rows in the audit window")

    # 3. a replayed insert record keeps its original pair
    q("ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT prov_reject")
    out = sh(["make", "-s", "dlq-replay",
              f"ARGS=--from {start} --class insert:469 --group {tag}-replay --idle 8"])
    if " replayed=1 " not in out:
        raise Fail(f"DLQ replay did not replay the one rejected row:\n{out[-800:]}")
    waitfor("replayed row not stored", lambda: len(stored()) >= 16)
    want = [(i, *pair[i]) for i in range(16)]
    eq(stored(), want, "after replay: (flow, kafka_partition, kafka_offset)")
    totals(audit(*window, "--docker"), "after replay", duplicate_rows=0, missing=1, dead_lettered=1,
           unexplained=0)

    # 4. duplicates: two rows inserted again ...
    q(f"INSERT INTO sanzu.flows SETTINGS deduplicate_insert = 'disable', async_insert = 0, "
      f"distributed_foreground_insert = 1 SELECT * FROM sanzu.flows WHERE {mine} AND dst_port IN (42009, 42011)")
    res = audit(*window, "--docker", rc=1)
    totals(res, "after re-insert", duplicate_rows=2, duplicate_pairs=2, conflicting_pairs=0, unexplained=0)
    eq([(e["partition"], e["offset"], e["rows"], e["same_record"]) for e in res["duplicate_examples"]],
       [(*pair[9], 2, True), (*pair[11], 2, True)], "duplicated pairs")
    # ... and a real redelivery of the last three records of partition 0
    eo = delivery() == "exactly-once"
    sh(COMPOSE + ["stop", "connect"])
    try:
        def rewound():
            kafka("kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group sanzu-connect "
                  f"--topic flows-raw:0 --reset-offsets --to-offset {pair[5][1]} --execute 2>&1")
            return committed().get(0) == pair[5][1]
        waitfor("could not rewind sanzu-connect on partition 0", rewound)
    finally:
        sh(COMPOSE + ["up", "-d", "--no-deps", "--wait", "connect"])
    waitfor("rewound records not consumed again", lambda: committed().get(0, 0) >= ends[0])
    if eo:
        # exactly-once: the redelivered rows are found in raw and not stored again (the 2 duplicates above
        # were inserted by hand); the sink counts them as already stored
        waitfor("redelivered rows not counted as already stored", lambda: already_stored() >= 3)  # Connect restarted: its counters start at 0
        time.sleep(10)  # a late duplicate would land now
        eq(len(stored()), 18, "rows stored after the redelivery (16 + 2 inserted by hand, none from the redelivery)")
        dup, per_part = 2, {"1": 2}
    else:
        waitfor("redelivered rows not stored", lambda: len(stored()) >= 21)
        dup, per_part = 5, {"0": 3, "1": 2}
    res = audit(*window, "--docker", rc=1)
    totals(res, "after redelivery", duplicate_rows=dup, duplicate_pairs=dup, conflicting_pairs=0, unexplained=0)
    eq({p: d["extra_rows"] for p, d in res["duplicates"].items()}, per_part, "duplicates per partition")

    # 5. gaps: delete two neighbouring rows inside partition 1
    # a lightweight DELETE is refused on a table with a projection (prov_bm, 0203): use a mutation
    q(f"ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DELETE WHERE {mine} AND dst_port IN (42012, 42013) "
      "SETTINGS mutations_sync = 2")
    res = audit(*window, "--docker", rc=1)
    totals(res, "after delete", duplicate_rows=dup, missing=3, dead_lettered=1, unexplained=2)
    eq(res["partitions"]["1"]["examples"], [[pair[12][1], pair[13][1]]], "unexplained offsets")
    eq(res["partitions"]["0"]["missing"], 0, "partition 0 missing (generator records in between)")
    totals(audit(*window, rc=1), "without Kafka", missing=3, dead_lettered=None, unexplained=3)
    totals(audit(*window, "--docker", rc=1, user="grafana"), "as read-only user grafana", unexplained=2)

    # 6. dashboard panels (the gap panel leaves out the first 60 s and last 2 min of its range)
    eq(panel("Duplicate rows by Kafka offset", *window), dup, "duplicate panel")
    eq(panel("Kafka offsets without a stored row", t - 60, t + 180), 3, "gap panel")


def edge_cases(tmp):
    t = int(time.time()) - 7200
    q(f"DROP TABLE IF EXISTS {SCRATCH} SYNC")
    q(f"CREATE TABLE {SCRATCH} AS sanzu.flows_local ENGINE = MergeTree ORDER BY time_received")

    def insert(rows):  # (time offset, partition or None, offset, bytes)
        lines = []
        for dt, p, o, b in rows:
            r = {"time_received": t + dt, "bytes": b}
            if p is not None:
                r.update(kafka_partition=p, kafka_offset=o)
            lines.append(json.dumps(r))
        q(f"INSERT INTO {SCRATCH} FORMAT JSONEachRow\n" + "\n".join(lines))

    def write(name, text):
        path = os.path.join(tmp, name)
        with open(path, "w") as f:
            f.write(text)
        return path

    # rows without provenance get the sentinels and are not audited
    insert([(1, None, None, 1), (1, None, None, 1)])
    eq(q(f"SELECT DISTINCT kafka_partition, kafka_offset FROM {SCRATCH}"), f"{NO_P}\t{NO_O}", "sentinels")
    # partition 2: 999998..1000003 (a block boundary) without 999999 and 1000001; 1000001 is
    # stored with a time_received before the window (a replayed decode record), so only
    # 999999 is missing. Partition 3: 10 and 2000010, more than a whole block missing.
    insert([(10, 2, o, 1) for o in (999998, 1000000, 1000002, 1000003)] + [(-3000, 2, 1000001, 1)]
           + [(10, 3, 10, 1), (10, 3, 2000010, 1)])
    res = audit(t, t + 100, "--table", SCRATCH, rc=1)
    totals(res, "block boundaries", duplicate_rows=0, missing=1 + 1999999, unexplained=2000000,
           reused_offsets=0)
    eq(res["partitions"]["2"]["examples"], [[999999, 999999]], "partition 2 missing")
    eq(res["partitions"]["3"]["examples"], [[11, 2000009]], "partition 3 missing")
    eq(res["rows_without_provenance"], 2, "rows without provenance")

    # pending and acknowledged-but-not-stored: partition 4 stored 100..102 and 105; committed
    # 109. 103 is dead-lettered, 104 and 106..108 were acknowledged and are gone.
    q(f"TRUNCATE TABLE {SCRATCH}")
    insert([(10, 4, o, 1) for o in (100, 101, 102, 105)])
    committed_file = write("committed", "4 109\n")
    dlq_file = write("dlq", "sanzu_stage=decode,sanzu_source=flows-raw:4:103\n"
                            "sanzu_source=other-topic:4:104\n")
    res = audit(t, t + 100, "--table", SCRATCH, "--committed", committed_file, "--dlq-headers", dlq_file, rc=1)
    totals(res, "tail", missing=5, dead_lettered=1, pending=0, unexplained=4)
    eq(res["partitions"]["4"]["examples"], [[104, 104], [106, 108]], "partition 4 unexplained")
    # not yet committed: pending, not unexplained
    res = audit(t, t + 100, "--table", SCRATCH, "--committed", write("committed2", "4 104\n"),
                "--dlq-headers", dlq_file)
    totals(res, "pending", missing=2, dead_lettered=1, pending=1, unexplained=0)
    # a partition without a committed offset excuses nothing as pending
    res = audit(t, t + 100, "--table", SCRATCH, "--committed", write("committed_other", "9 1\n"),
                "--dlq-headers", dlq_file, rc=1)
    totals(res, "partition without a committed offset", missing=2, dead_lettered=1, pending=0, unexplained=1)
    # later rows exist, so the window does not reach the head: no tail
    insert([(500, 4, 109, 1)])
    res = audit(t, t + 100, "--table", SCRATCH, "--committed", write("committed3", "4 110\n"),
                "--dlq-headers", dlq_file, rc=1)
    totals(res, "window before the head", missing=2, dead_lettered=1, unexplained=1)

    # two different flows with one (partition, offset), in the same and in another time chunk
    q(f"TRUNCATE TABLE {SCRATCH}")
    insert([(10, 5, 1, 100), (11, 5, 1, 200), (20, 5, 2, 1), (90, 5, 2, 1)])
    res = audit(t, t + 100, "--table", SCRATCH, "--chunk", "60", rc=1)
    totals(res, "shared offsets", duplicate_rows=1, conflicting_pairs=1, reused_offsets=1)
    eq([e["same_record"] for e in res["duplicate_examples"]], [False], "conflict flagged")

    # every partition counts its offsets from 0: equal offsets there are different records
    q(f"TRUNCATE TABLE {SCRATCH}")
    insert([(10, p, o, 1) for p in (6, 7) for o in (0, 1, 2)] + [(10, 7, 2, 1)])
    eq(panel("Duplicate rows by Kafka offset", t, t + 100, SCRATCH), 1, "duplicate panel, shared offsets")
    eq(panel("Kafka offsets without a stored row", t - 60, t + 400, SCRATCH), 0, "gap panel, two partitions")
    totals(audit(t, t + 100, "--table", SCRATCH, rc=1), "shared offsets across partitions",
           duplicate_rows=1, conflicting_pairs=0, missing=0)


def main():
    if sys.argv[1:] == ["--static"]:
        try:
            static_checks()
            classification()
        except (Fail, OSError, subprocess.TimeoutExpired) as e:
            print(f"provenance: FAIL: {e}", file=sys.stderr)
            return 1
        return 0
    tmp = tempfile.mkdtemp()
    run, rc = {}, 0
    errors = (Fail, OSError, subprocess.TimeoutExpired, ValueError, KeyError)
    # a terminated test still cleans up
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    try:
        static_checks()
        classification()
        edge_cases(tmp)
        live(tmp, run)
        newer_schema(tmp, run)
    except errors as e:
        print(f"provenance: FAIL: {type(e).__name__}: {e}", file=sys.stderr)
        rc = 1
    finally:
        try:
            q(f"DROP TABLE IF EXISTS {SCRATCH} SYNC")
            cleanup(run)
        except errors as e:
            print(f"provenance: FAIL: cleanup (raw and rollups may differ now): {e}", file=sys.stderr)
            rc = 1
        shutil.rmtree(tmp, ignore_errors=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
