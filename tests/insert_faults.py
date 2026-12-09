#!/usr/bin/env python3
"""Insert fault-injection test (`make test-insert-faults`; needs the running Docker stack).

Checks that no record Kafka acknowledged is missing from raw flows under the faults listed
below and that the three rollups agree with raw, and measures duplicates. It says nothing
about other faults. Commit-after-ack ordering is what connect-kill-ch-down tests. Method and
results: docs/benchmarks/insert-faults.md.

Each fault produces its own records into flows-raw: its own exporter addresses, one unique
src_addr per record (the sequence number) and known bytes/packets, so the generator traffic
that keeps running is never counted. The set of acknowledged IDs is read back from Kafka with
each record's partition and offset, and compared with the stored IDs, ID by ID. Faults (FAULTS, default all):

  retry-block   the same INSERT blocks sent again, concurrently, to both replicas, as
                sanzu_ingest: every copy must be deduplicated, raw and rollups (no fault;
                checks the pinned insert settings)
  ch-kill       SIGKILL clickhouse-01, Connect's insert endpoint, part-way through a run
  connect-kill  pause Kafka so offsets cannot be committed, let Connect insert what it has
                fetched, SIGKILL Connect, unpause Kafka; the test checks that rows were
                stored whose offsets were not committed
  stall         `docker pause` clickhouse-01 for STALL_S, longer than Connect's 30 s timeout
  connect-kill-ch-down
                `docker pause` clickhouse-01, start Connect on the backlog, SIGKILL it while
                its INSERTs are unanswered (Kafka up): catches an offset committed before
                ClickHouse acknowledged
  keeper-stall  `docker pause` clickhouse-keeper for STALL_S: clickhouse-01 has the whole
                request but cannot commit it before Connect gives up and sends it again
  keeper-stall-nodedup
                the same, with replicated_deduplication_window=0 on flows_local and the
                rollups while it runs: the resend as it would be after the window expired
  retry-block-restart
                the rollup migration (0303, ALTER ... MODIFY QUERY on the views) applied again,
                then 4 blocks, each with its own insert_deduplication_token, sent as sanzu_ingest
                through sanzu.flows on both replicas and re-sent 3 times through both after each
                of: nothing, a restart of clickhouse-01 only (re-sent first through clickhouse-02),
                a restart of clickhouse-02, the migration applied once more. Raw and rollups
                must count every block once (an ALTER on a view changes its pushes' dedup token
                until a restart unless the migration renames it; docs/benchmarks/enricher-rollups.md)

Records are stamped in a closed hour, so the rollup reconciliation (sanzu.rollup_reconcile)
checks them: it is refreshed after each fault. At the end the test's rows are deleted from raw
and the rollups and the table settings are reset (also after a failure), and both are verified.

  missing     acknowledged IDs with no row
  duplicates  sum over the IDs of (rows - 1)

FAILS when an ID is missing from raw (either replica) or a row has an unknown ID, when a
stored row's bytes, packets, time_received or kafka_partition/kafka_offset differ from its
record's, when a rollup differs from the raw rows of the same replica (totals per exporter
and bucket: rollups keep no IDs; the records span 4 minutes across a 5-minute boundary), when the rollup reconciliation does not see the fault's rows or records another
difference than the tables show, when clickhouse/audit/provenance.py (run after each fault)
reports missing or unexplained offsets or disagrees with the ID count, when something reached
flows-dlq, when connect-kill-ch-down finds a committed offset whose record is not stored, when
keeper-stall shows no late INSERT or no deduplicated resend, when a fault did not take effect, or (retry-block and
retry-block-restart only) on any duplicate.
Duplicates caused by faults are reported, not failed.

One difference between a rollup and raw does not fail: after ch-kill, when the rollup holds
exactly what was produced, raw holds more, and the reconciliation reports exactly that (per
replica and rollup: flows, bytes, packets). A rollup short of what was produced fails. An INSERT and its
materialized views are not crash-durable together (ClickHouse issue 104661). The test prints
"ch-kill: rollup divergence (crash-durability), detected by reconciliation".

Environment: RECORDS (150000 per fault), FAULTS (space separated), STALL_S (40), MV_MIGRATION
(the migration retry-block-restart applies again; default clickhouse/migrations/0303_enrich_rollups.sql),
ENV_FILE (./.env), REPORT_JSON (write the results there), KEEP=1 (leave the test rows in),
SABOTAGE (proof that the checks can fail, applied before counting: lose-raw, alter-raw,
swap-raw (one ID lost, another stored twice: the totals still match), wrong-offset,
lose-rollup, extra-rollup, shift-rollup (a rollup row in the wrong minute), dup-raw (records
twice in raw only, rollups right)). Each must fail the run, except dup-raw with ch-kill,
which is the tolerated divergence.
"""
import collections
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
import flowpb  # noqa: E402

KCAT_IMAGE = os.environ.get("KCAT_IMAGE", "edenhill/kcat:1.7.1")
RECORDS = int(os.environ.get("RECORDS", "150000"))
ALL_FAULTS = ["retry-block", "ch-kill", "connect-kill", "connect-kill-ch-down", "stall",
              "keeper-stall", "keeper-stall-nodedup", "retry-block-restart"]
DIRECT = ("retry-block", "retry-block-restart")  # INSERTs sent by the test, not through Connect
FAULTS = os.environ.get("FAULTS", " ".join(ALL_FAULTS)).split()
STALL_S = int(os.environ.get("STALL_S", "40"))
SABOTAGE = os.environ.get("SABOTAGE", "")
KEEP = os.environ.get("KEEP") == "1"
DATASETS = []  # every dataset produced by this run, for the final cleanup
HOUR = 0  # start of the closed hour the records are stamped in
EXPORTERS = 12
REPLICAS = ("clickhouse-01", "clickhouse-02")
ROLLUPS = ("flows_1m", "flows_5m", "flows_1h")
AUDIT = os.path.join(ROOT, "clickhouse", "audit", "provenance.py")
FAULT_AT = 0.15  # fault once this share of the run is stored
BUCKET_SIZE = {"flows_1m": 60, "flows_5m": 300, "flows_1h": 3600}
COMMIT_WAIT_S = 12  # more than two of Connect's 5 s commit periods, less than its 30 s timeout
SERVICES = ("clickhouse-keeper", "kafka", "clickhouse-01", "clickhouse-02", "connect")


def env_file():
    path = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
    if not os.path.exists(path):
        return None, {}
    pairs = (l.strip().split("=", 1) for l in open(path) if "=" in l and not l.startswith("#"))
    return path, dict(pairs)


ENV_PATH, ENV = env_file()
CH_URL = "http://localhost:%s/" % ENV.get("CLICKHOUSE_HTTP_PORT", "8123")
CONNECT_URL = "http://localhost:%s" % ENV.get("CONNECT_HTTP_PORT", "4195")
NETWORK = ENV.get("COMPOSE_PROJECT_NAME", "docker") + "_default"
COMPOSE = ["docker", "compose"] + (["--env-file", ENV_PATH] if ENV_PATH else []) + [
    "-f", os.path.join(ROOT, "deploy/docker/compose.yaml")]


class Fail(Exception):
    pass


def log(msg):
    print("insert_faults: %s" % msg, flush=True)


def run(cmd, data=None, timeout=120):
    p = subprocess.run(cmd, input=data, capture_output=True, timeout=timeout)
    if p.returncode:
        raise Fail("%s: exit %d: %s" % (" ".join(cmd[:8]), p.returncode,
                                         p.stderr.decode(errors="replace")[-600:]))
    return p.stdout


def ch(sql, data=None, user=None, timeout=120, params=""):
    """Query clickhouse-01 over its published HTTP port."""
    url = CH_URL + "?" + params
    body = sql.encode()
    if data is not None:
        url += "&query=" + urllib.parse.quote(sql)
        body = data
    req = urllib.request.Request(url, data=body)
    if user:
        req.add_header("X-ClickHouse-User", user)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        raise Fail("ClickHouse: %s" % e.read().decode(errors="replace")[:600])


def rows(sql):
    return [l.split("\t") for l in ch(sql + " FORMAT TSV").splitlines()]


def on(replica, table):
    return "remote('%s', sanzu.%s_local)" % (replica, table)


def system_on(replica, *statements):
    """Run SYSTEM statements on one replica (remote() cannot)."""
    run(COMPOSE + ["exec", "-T", replica, "clickhouse-client", "--multiquery", "--query",
                   "; ".join(statements)], timeout=180)


def sync_replicas():
    for r in REPLICAS:
        system_on(r, *("SYSTEM SYNC REPLICA sanzu.%s_local" % t for t in ("flows",) + ROLLUPS))


def container(service):
    ids = run(COMPOSE + ["ps", "-a", "-q", service]).decode().split()
    if not ids:
        raise Fail("no container for service %s (is the stack up? make up)" % service)
    return ids[0]


def state(cid):
    return run(["docker", "inspect", "-f",
                "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}",
                cid]).decode().split()


def wait(what, check, timeout, every=1.0):
    end = time.time() + timeout
    last = None
    while True:
        try:
            got = check()
            if got:
                return got
        except (Fail, OSError, subprocess.TimeoutExpired) as e:
            last = e
        if time.time() > end:
            raise Fail("%s (after %ds)%s" % (what, timeout, ": %s" % last if last else ""))
        time.sleep(every)


def wait_healthy(*services):
    for s in services:
        cid = container(s)
        wait("%s not healthy" % s, lambda: state(cid) == ["running", "healthy"], 120)


def restore():
    """Leave the stack running and unpaused, whatever happened."""
    for s in SERVICES:
        try:
            cid = container(s)
            st = state(cid)[0]
            if st == "paused":
                run(["docker", "unpause", cid])
            elif st != "running":
                run(["docker", "start", cid])
        except Exception as e:  # keep restoring the others
            log("restore %s: %s" % (s, e))
    try:
        wait_healthy(*SERVICES)
    except Fail as e:
        log("restore: %s" % e)


# ---------------------------------------------------------------- Kafka

def kafka_tool(args):
    return run(COMPOSE + ["exec", "-T", "kafka", "sh", "-c",
                          "KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/%s" % args], timeout=60).decode()


def end_offsets(topic):
    out = kafka_tool("kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic %s" % topic)
    return {int(l.split(":")[1]): int(l.split(":")[2]) for l in out.split() if l.count(":") == 2}


def committed_offsets():
    out = kafka_tool("kafka-consumer-groups.sh --bootstrap-server kafka:9092 "
                     "--describe --group sanzu-connect")
    got = {}
    for l in out.splitlines():
        f = l.split()
        if len(f) > 4 and f[1] == "flows-raw" and f[3].isdigit():
            got[int(f[2])] = int(f[3])
    return got


# ---------------------------------------------------------------- records

class Dataset:
    """The records of one fault: identity is (exporter, sequence number)."""

    def __init__(self, nonce, fid, n):
        self.n = n
        # fd5a:<nonce>:<fault>:<kind 1=exporter 2=source>::<number>
        base = bytes([0xFD, 0x5A]) + nonce.to_bytes(4, "big") + bytes([0, fid])
        self.exp_base = base + bytes([0, 1, 0, 0])
        self.src_base = base + bytes([0, 2, 0, 0])
        self.exporters = [self.exp_base + (k + 1).to_bytes(4, "big") for k in range(EXPORTERS)]
        self.exp_text = [ipv6_text(e) for e in self.exporters]
        self.where = "exporter_address IN (%s)" % ",".join("toIPv6('%s')" % e for e in self.exp_text)
        self.per_exporter = collections.defaultdict(lambda: [0, 0, 0])  # flows, bytes, packets
        for i in range(n):
            t = self.per_exporter[self.exp_text[i % EXPORTERS]]
            t[0] += 1
            t[1] += self.bytes_of(i)
            t[2] += self.packets_of(i)
        self.offset = {}  # sequence number -> (partition, offset), filled by produce()
        self.boundary = free_boundary()  # records span 4 minutes around this 5-minute boundary
        self.window = (self.boundary - 120, self.boundary + 120)  # holds every time_of()
        DATASETS.append(self)

    @staticmethod
    def bytes_of(i):
        return 1000 + i % 1000

    @staticmethod
    def packets_of(i):
        return 1 + i % 7

    def time_of(self, i):
        """time_received of record i: one of 4 minutes, 2 on each side of the boundary."""
        return self.boundary - 120 + 60 * (i // EXPORTERS % 4) + 7  # inside self.window

    def src(self, i):
        return self.src_base + i.to_bytes(4, "big")

    def seq_of_hex(self, text):
        return int(text[-8:], 16)

    def produce(self):
        """Produce to flows-raw (key = exporter address) and read back each record's offset."""
        t0 = (int(time.time()) - 5) * 1000  # Kafka record timestamps are wall clock
        keys = [e.encode() for e in self.exp_text]
        parts = []
        for i in range(self.n):
            msg = flowpb.encode({
                "type": "IPFIX", "time_received_ns": self.time_of(i) * 10**9,
                "time_flow_start_ns": (self.time_of(i) - 10) * 10**9,
                "time_flow_end_ns": self.time_of(i) * 10**9,
                "sampler_address": self.exporters[i % EXPORTERS], "sampling_rate": 1000,
                "src_addr": self.src(i), "dst_addr": bytes.fromhex("20010db8000000000000000000000001"),
                "etype": 34525, "proto": 6, "src_port": 443, "dst_port": 51000,
                "bytes": self.bytes_of(i), "packets": self.packets_of(i)})
            parts.append(keys[i % EXPORTERS] + b"|SZK|" + flowpb.record(msg))
        run(["docker", "run", "--rm", "-i", "--network", NETWORK, KCAT_IMAGE, "-b", "kafka:9092",
             "-t", "flows-raw", "-P", "-K", "|SZK|", "-D", "|SZR|", "-X", "acks=all",
             "-X", "topic.partitioner=murmur2_random"], data=b"|SZR|".join(parts))
        out = run(["docker", "run", "--rm", "--network", NETWORK, KCAT_IMAGE, "-b", "kafka:9092",
                   "-t", "flows-raw", "-C", "-e", "-q", "-o", "s@%d" % t0, "-f", "%p %o %S\n%s"],
                  timeout=180)
        pos = 0
        while pos < len(out):
            nl = out.index(b"\n", pos)
            p, o, size = (int(x) for x in out[pos:nl].split())
            value = out[nl + 1:nl + 1 + size]
            pos = nl + 1 + size
            at = value.find(self.src_base)
            if at >= 0:
                self.offset[int.from_bytes(value[at + 12:at + 16], "big")] = (p, o)
        if len(self.offset) != self.n:
            raise Fail("read back %d of %d produced records from flows-raw" % (len(self.offset), self.n))
        self.partitions = sorted({p for p, _ in self.offset.values()})
        self.next_offset = {p: max(o for q, o in self.offset.values() if q == p) + 1
                            for p in self.partitions}

    def stored(self):
        return int(ch("SELECT uniqExact(src_addr) FROM sanzu.flows_local WHERE %s" % self.where,
                      timeout=10))

    def stored_ids(self):
        return {self.seq_of_hex(r[0]) for r in
                rows("SELECT DISTINCT hex(src_addr) FROM sanzu.flows_local WHERE %s" % self.where)}


def free_boundary():
    """A 5-minute boundary of HOUR whose window holds no row and no other dataset's records,
    so the provenance audit over that window sees one fault."""
    taken = {d.boundary for d in DATASETS}
    for b in range(HOUR + 300, HOUR + 3600, 300):
        if b not in taken and not int(ch(
                "SELECT count() FROM sanzu.flows WHERE time_received >= toDateTime(%d) "
                "AND time_received < toDateTime(%d)" % (b - 120, b + 120))):
            return b
    raise Fail("no free 5-minute window left in the test hour (rows from KEEP=1 runs?)")


def ipv6_text(b):
    return ":".join("%x" % int.from_bytes(b[i:i + 2], "big") for i in range(0, 16, 2))


# ---------------------------------------------------------------- observations

def dedup_blocks():
    out = {}
    for r in REPLICAS:
        v = rows("SELECT sum(value) FROM remote('%s', system.events) "
                 "WHERE event = 'DuplicatedInsertedBlocks'" % r)
        out[r] = int(v[0][0] or 0) if v else 0
    return out


def connect_metric(name, label):
    """A Connect counter summed over its paths (resets when Connect restarts)."""
    with urllib.request.urlopen(CONNECT_URL + "/metrics", timeout=5) as r:
        text = r.read().decode()
    return int(sum(float(l.split()[-1]) for l in text.splitlines()
                   if l.startswith('%s{label="%s"' % (name, label))))


def insert_errors():
    """Failed batch INSERT attempts counted by Connect."""
    return connect_metric("output_error", "clickhouse")


def insert_connections():
    """Connect's established TCP connections to ClickHouse's HTTP port (8123 = 0x1FBB)."""
    out = run(["docker", "exec", container("connect"), "cat", "/proc/net/tcp"]).decode()
    return sum(1 for l in out.splitlines()[1:]
               if l.split()[2].endswith(":1FBB") and l.split()[3] == "01")


def table_uuids():
    return [r[0] for r in rows("SELECT toString(uuid) FROM system.tables WHERE database = 'sanzu' "
                               "AND name IN (%s)" % ",".join("'%s_local'" % t for t in ("flows",) + ROLLUPS))]


def unfinished_parts(cid, uuids):
    """tmp_insert_* directories of the flow tables in a stopped server's data: parts an
    INSERT was still writing when the process died."""
    listing = run(["sh", "-c", "docker cp %s:/var/lib/clickhouse/store - | tar -t" % cid],
                  timeout=120).decode()
    return len({m.group(0) for m in re.finditer(
        r"(%s)/tmp_insert_[^/\n]+" % "|".join(uuids), listing)})


def server_inserts(since):
    """What clickhouse-01 logged for Connect's INSERTs started since `since` (server time):
    failed ones, and ones it finished only after Connect's 30 s timeout."""
    system_on("clickhouse-01", "SYSTEM FLUSH LOGS")
    failed, late = rows(
        "SELECT countIf(type != 'QueryFinish'), countIf(type = 'QueryFinish' AND query_duration_ms > 30000) "
        "FROM system.query_log WHERE user = 'sanzu_ingest' AND query_kind = 'Insert' "
        "AND type != 'QueryStart' AND query_start_time >= toDateTime(%d)" % since)[0]
    return {"server_inserts_failed": int(failed), "server_inserts_finished_after_30s": int(late)}


# ---------------------------------------------------------------- faults

def start_backlog(ds):
    """Produce with Connect stopped, so the fault hits a Connect that is inserting flat out."""
    cid = container("connect")
    run(["docker", "stop", cid])
    ds.produce()
    run(["docker", "start", cid])
    wait_healthy("connect")


def wait_part_stored(ds):
    n = wait("Connect never stored %d%% of the run" % (FAULT_AT * 100),
             lambda: (lambda s: s if s >= ds.n * FAULT_AT else 0)(ds.stored()), 90, every=0.1)
    return n


def fault_ch_kill(ds, info):
    start_backlog(ds)
    before = insert_errors()
    uuids = table_uuids()
    cid = container("clickhouse-01")
    info["stored_at_fault"] = wait_part_stored(ds)
    run(["docker", "kill", cid])
    killed = time.time()
    # proof, when present, that the kill landed in the middle of an INSERT
    info["window"] = {"unfinished_insert_parts": unfinished_parts(cid, uuids)}
    time.sleep(max(0, 8 - (time.time() - killed)))
    run(["docker", "start", cid])
    wait_healthy("clickhouse-01")
    # batches Connect gave up on after its own retries; it then retries them forever
    errors = insert_errors() - before
    info["evidence"] = lambda: {"connect_failed_batches": errors or insert_errors() - before}


def pause_mid_stream(ds, info, service):
    start_backlog(ds)
    since = int(float(ch("SELECT toUnixTimestamp(now())"))) - 2
    info["stored_at_fault"] = wait_part_stored(ds)
    cid = container(service)
    run(["docker", "pause", cid])
    time.sleep(STALL_S)
    run(["docker", "unpause", cid])
    wait_healthy(service, "clickhouse-01")
    info["evidence"] = lambda: server_inserts(since)


def fault_stall(ds, info):
    pause_mid_stream(ds, info, "clickhouse-01")


def fault_keeper_stall(ds, info):
    pause_mid_stream(ds, info, "clickhouse-keeper")


def fault_connect_kill(ds, info):
    start_backlog(ds)
    info["stored_at_fault"] = wait_part_stored(ds)
    kafka, connect = container("kafka"), container("connect")
    run(["docker", "pause", kafka])
    # let Connect insert what it has already fetched; nothing can be committed meanwhile
    seen = [-1, time.time()]

    def settled():
        n = ds.stored()
        if n != seen[0]:
            seen[0], seen[1] = n, time.time()
        return time.time() - seen[1] >= 3

    wait("inserts did not stop with Kafka paused", settled, 40, every=0.3)
    run(["docker", "kill", "--signal", "KILL", connect])
    run(["docker", "unpause", kafka])
    wait_healthy("kafka")
    time.sleep(3)  # anything Connect had already sent to ClickHouse or Kafka lands
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH ASYNC INSERT QUEUE")
    committed = wait("cannot read committed offsets", committed_offsets, 60)
    ends = end_offsets("flows-raw")
    if state(connect)[0] == "running":
        raise Fail("Connect restarted before the committed offsets were read")
    stored = ds.stored_ids()
    uncommitted = {i for i, (p, o) in ds.offset.items() if o >= committed.get(p, 0)}
    info["committed_at_kill"] = committed
    info["window"] = {
        "stored_before_restart": len(stored),
        "redelivered_records_all": sum(ends[p] - committed.get(p, 0) for p in ds.partitions),
        "redelivered_records_ours": len(uncommitted),
        "stored_but_uncommitted": len(stored & uncommitted),
    }
    info["stored_uncommitted_ids"] = stored & uncommitted
    if not stored & uncommitted:
        raise Fail("connect-kill missed its window: no stored record with an uncommitted offset "
                   "(%s)" % info["window"])
    run(["docker", "start", connect])
    wait_healthy("connect")


def fault_connect_kill_ch_down(ds, info):
    """Kill Connect while ClickHouse has answered none of its INSERTs and Kafka is up."""
    connect, server = container("connect"), container("clickhouse-01")
    run(["docker", "stop", connect])
    ds.produce()
    run(["docker", "pause", server])
    try:
        run(["docker", "start", connect])
        # On a loaded host Connect's HTTP server can take a while after a start (connection
        # resets meanwhile); /ready itself may stay false while ClickHouse is paused, so wait
        # for its metrics endpoint to answer, then give the fetch its own time.
        wait("Connect's HTTP endpoint not up after start",
             lambda: connect_metric("input_received", "flows_raw") >= 0, 120, every=0.5)
        wait("Connect fetched nothing with ClickHouse paused",
             lambda: connect_metric("input_received", "flows_raw") >= min(ds.n, 10000), 120, every=0.2)
        time.sleep(COMMIT_WAIT_S)  # a commit that does not wait for the ack happens here
        window = {"fetched_at_kill": connect_metric("input_received", "flows_raw"),
                  "inserts_acked_at_kill": connect_metric("output_sent", "clickhouse"),
                  "insert_connections_at_kill": insert_connections()}
        run(["docker", "kill", "--signal", "KILL", connect])
    finally:
        run(["docker", "unpause", server])
    wait_healthy("clickhouse-01")
    time.sleep(3)  # requests the paused server had received are executed now
    settle()
    committed = wait("cannot read committed offsets", committed_offsets, 60)
    if state(connect)[0] == "running":
        raise Fail("Connect restarted before the committed offsets were read")
    stored = ds.stored_ids()
    done = {i for i, (p, o) in ds.offset.items() if o < committed.get(p, 0)}
    window.update(stored_while_connect_dead=len(stored),
                  not_stored_while_connect_dead=ds.n - len(stored),
                  committed_but_not_stored=len(done - stored))
    info["window"] = window
    info["stored_at_fault"] = len(stored)
    if (window["inserts_acked_at_kill"] or not window["insert_connections_at_kill"]
            or window["fetched_at_kill"] <= len(stored)):
        raise Fail("connect-kill-ch-down missed its window: it needs records fetched and not "
                   "stored, an INSERT connection and no INSERT answered (%s)" % window)
    run(["docker", "start", connect])
    wait_healthy("connect")


def drain(ds):
    def done():
        c = committed_offsets()
        return all(c.get(p, 0) >= ds.next_offset[p] for p in ds.partitions)

    wait("sanzu-connect did not commit past the produced records", done, 180, every=2)


def settle():
    for r in REPLICAS:
        system_on(r, "SYSTEM FLUSH ASYNC INSERT QUEUE")
    # a request Connect gave up on (timeout) may still be running on the server
    wait("an old INSERT is still running", lambda: all(
        int(rows("SELECT count() FROM remote('%s', system.processes) WHERE user = 'sanzu_ingest' "
                 "AND elapsed > 5" % r)[0][0]) == 0 for r in REPLICAS), 90)
    time.sleep(3)
    sync_replicas()


def retry_blocks(ds):
    """The dataset as 4 JSONEachRow INSERT bodies."""
    size = ds.n // 4
    blocks = []
    for b in range(4):
        lines = []
        for i in range(b * size, (b + 1) * size):
            lines.append(json.dumps({
                "time_received": ds.time_of(i), "exporter_address": ds.exp_text[i % EXPORTERS],
                "src_addr": ipv6_text(ds.src(i)), "sampling_rate": 1000,
                "bytes": ds.bytes_of(i), "packets": ds.packets_of(i)}))
        blocks.append(("\n".join(lines) + "\n").encode())
    return blocks


def send_on(replica, body, params=""):
    """INSERT body into sanzu.flows as sanzu_ingest, through the given replica's own server."""
    run(COMPOSE + ["exec", "-T", replica, "sh", "-c",
                   "cat >/tmp/retry-block && wget -q -O - --header 'X-ClickHouse-User: sanzu_ingest' "
                   "--post-file=/tmp/retry-block 'http://localhost:8123/?query="
                   "INSERT%%20INTO%%20sanzu.flows%%20FORMAT%%20JSONEachRow%s' && rm /tmp/retry-block"
                   % ("&" + params if params else "")],
        data=body)


def fault_retry_block(ds, info):
    """The same 4 blocks: sent together, sent together again, then once more to clickhouse-02."""
    blocks = retry_blocks(ds)
    sql = "INSERT INTO sanzu.flows FORMAT JSONEachRow"
    before = dedup_blocks()
    for attempt in range(2):
        errors = []

        def send(body):
            try:
                ch(sql, data=body, user="sanzu_ingest")
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=send, args=(b,)) for b in blocks]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise Fail("retry-block INSERT failed: %s" % errors[0])
    for b in blocks:
        send_on("clickhouse-02", b)
    info["inserts_sent"] = 12
    info["dedup_before"] = before


MV_MIGRATION = os.environ.get(
    "MV_MIGRATION", os.path.join(ROOT, "clickhouse", "migrations", "0303_enrich_rollups.sql"))
RESENDS = 3


def fault_retry_block_restart(ds, info):
    """The rollup migration applied again (its ALTER ... MODIFY QUERY on the views), then the same
    4 blocks, each with its own insert_deduplication_token, sent and re-sent RESENDS times through
    each replica after each of: nothing, a restart of clickhouse-01 only (re-sent first through
    clickhouse-02, which was not restarted), a restart of clickhouse-02, the migration applied
    once more. An ALTER on a
    view changes how the server names it in the deduplication token of the view's pushes until
    the next restart (docs/benchmarks/enricher-rollups.md#mv-dedup-after-alter): without the
    migration's rename, the re-sends after a restart are counted again in every rollup."""
    blocks = retry_blocks(ds)
    tokens = ["insert-faults-%s-%d" % (ds.exp_base.hex(), b) for b in range(len(blocks))]
    sent = [0]

    steps = {}

    def resend(step, order, rounds=RESENDS):
        for _ in range(rounds):
            for replica in order:
                for b, tok in zip(blocks, tokens):
                    send_on(replica, b, "insert_deduplication_token=" + tok)
                    sent[0] += 1
        sync_replicas()
        # flows in raw and flows_1m per replica after this step (want ds.n everywhere)
        steps[step] = {r: [int(rows("SELECT count() FROM %s WHERE %s" % (on(r, "flows"), ds.where))[0][0]),
                           int(rows("SELECT sum(flow_count) FROM %s WHERE %s"
                                    % (on(r, "flows_1m"), ds.where))[0][0] or 0)]
                       for r in REPLICAS}

    def migrate():
        with open(MV_MIGRATION, "rb") as f:
            run(COMPOSE + ["exec", "-T", "clickhouse-01", "clickhouse-client", "--multiquery"],
                data=f.read(), timeout=300)

    migrate()  # the state the migration leaves the views in, whatever the stack had before
    resend("sent", REPLICAS, 1)
    resend("resent", REPLICAS)
    # clickhouse-01 restarted, clickhouse-02 not: the re-sends fail over between the two states,
    # first to the replica that was not restarted, then to the one that was (measured apart)
    run(COMPOSE + ["restart", "clickhouse-01"], timeout=180)
    wait_healthy("clickhouse-01")
    resend("after-restart-01, via clickhouse-02", ("clickhouse-02",))
    resend("after-restart-01, via clickhouse-01", ("clickhouse-01",))
    run(COMPOSE + ["restart", "clickhouse-02"], timeout=180)
    wait_healthy("clickhouse-02")
    resend("after-restart-02", REPLICAS)
    migrate()  # a re-send that spans the migration
    resend("after-migration-again", REPLICAS)
    info["window"] = {"raw_and_1m_flows_per_step": steps}
    info["inserts_sent"] = sent[0]
    # both replicas restarted: their counters count from the restart, so report those
    info["dedup_before"] = {r: 0 for r in REPLICAS}


# ---------------------------------------------------------------- deduplication window

def table_definitions():
    return rows("SELECT hostName(), name, engine_full FROM clusterAllReplicas(sanzu, system.tables) "
                "WHERE database = 'sanzu' AND name IN (%s) ORDER BY 1, 2"
                % ",".join("'%s_local'" % t for t in ("flows",) + ROLLUPS))


def alter_window(clause):
    for t in ("flows",) + ROLLUPS:
        ch("ALTER TABLE sanzu.%s_local ON CLUSTER sanzu %s" % (t, clause))


def window_overrides():
    return [r for r in table_definitions() if "replicated_deduplication_window" in r[2]]


# ---------------------------------------------------------------- rollup reconciliation

def reconcile():
    """Refresh sanzu.rollup_reconcile_mv on each replica; return its newest check of HOUR:
    {replica: {rollup: {"raw": (flows, bytes, packets), "rollup": (...), "differs": 0|1}}}."""
    out = {}
    columns = ("raw_flows", "raw_bytes", "raw_packets", "rollup_flows", "rollup_bytes",
               "rollup_packets", "differs")
    for r in REPLICAS:
        since = ch("SELECT toUnixTimestamp64Milli(now64(3))").strip()
        system_on(r, "SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv",
                  "SYSTEM WAIT VIEW sanzu.rollup_reconcile_mv")

        def newest(r=r, since=since):
            got = rows("SELECT `rollup`, %s FROM remote('%s', sanzu.rollup_reconcile) "
                       "WHERE hour = toDateTime(%d) AND check_time >= fromUnixTimestamp64Milli(%s) "
                       "GROUP BY `rollup`"
                       % (", ".join("argMax(%s, check_time)" % c for c in columns), r, HOUR, since))
            return got if len(got) == len(ROLLUPS) else None

        got = wait("no new reconciliation of the test hour on %s" % r, newest, 90)
        out[r] = {}
        for k, *v in got:
            v = [int(x) for x in v]
            out[r][k] = {"raw": v[0:3], "rollup": v[3:6], "differs": v[6]}
    return out


def gap(check):
    """raw minus rollup (flows, bytes, packets) in one reconciliation row."""
    return [a - b for a, b in zip(check["raw"], check["rollup"])]


def reconcile_check(fault, before, part):
    """Compare each rollup with raw, and the reconciliation with both.

    The reconciliation must have counted this fault's rows, and the change it records in
    raw - rollup, per replica and rollup, must equal what the tables show. A rollup that differs
    from raw fails, except after ch-kill when the reconciliation reports exactly that difference:
    an INSERT and its materialized views are not crash-durable together (ClickHouse issue 104661).
    """
    after = reconcile()
    by = {(r["replica"], r["table"]): r for r in part}
    problems, divergence = [], []
    for replica in REPLICAS:
        raw = by[replica, "flows"]
        grew = after[replica]["1m"]["raw"][0] - before[replica]["1m"]["raw"][0]
        if grew != raw["rows"]:
            problems.append("%s: rollup_reconcile raw_flows on %s grew by %d, the fault stored %d"
                            % (fault, replica, grew, raw["rows"]))
        for table in ROLLUPS:
            name = table[len("flows_"):]
            row = by[replica, table]
            measured = [raw[k] - row[k] for k in ("extra_flows", "extra_bytes", "extra_packets")]
            check = after[replica][name]
            grew = check["rollup"][0] - before[replica][name]["rollup"][0]
            if grew != row["rows"]:
                problems.append("%s: rollup_reconcile rollup_flows (%s) on %s grew by %d, %s holds %d"
                                % (fault, name, replica, grew, table, row["rows"]))
            recorded = [a - b for a, b in zip(gap(check), gap(before[replica][name]))]
            reported = recorded == measured and check["differs"] == int(any(gap(check)))
            if not reported:
                problems.append("%s: rollup_reconcile on %s records raw - %s = %s (differs=%d), the "
                                "tables show %s (flows, bytes, packets)"
                                % (fault, replica, table, recorded, check["differs"], measured))
            if row["equals_raw"]:
                continue
            if fault == "ch-kill" and reported and any(measured):
                # tolerated only when the rollup is right and raw holds the extra rows
                over = [row[k] for k in ("extra_flows", "extra_bytes", "extra_packets")]
                what = ("ROLLUP SHORT" if min(over) < 0 else
                        "raw below rollup" if min(measured) < 0 else
                        "rollup above what was produced" if any(over) else
                        "rollup buckets differ, totals do not" if not any(measured) else None)
                if what is None:
                    divergence.append({"replica": replica, "table": table, "raw_minus_rollup": measured})
                    continue
                problems.append("ch-kill: %s: %s on %s: minus produced %s, raw minus rollup %s "
                                "(flows, bytes, packets)" % (what, table, replica, over, measured))
            else:
                problems.append("%s: %s on %s differs from flows_local on %s (rollup %d flows, raw %d)"
                                % (fault, table, replica, replica, row["rows"], raw["rows"]))
    note = {"differing": sum(c["differs"] for rep in after.values() for c in rep.values())}
    if divergence:
        note["divergence"] = divergence
        log("ch-kill: rollup divergence (crash-durability), detected by reconciliation: %s" % "; ".join(
            "%s on %s: raw - rollup = %+d flows, %+d bytes, %+d packets"
            % (d["table"], d["replica"], *d["raw_minus_rollup"]) for d in divergence))
    return after, note, problems


def cleanup(definitions):
    """Put the table settings back and delete every dataset from raw and the rollups; verify
    both, and report both even when one fails."""
    problems = []
    if window_overrides():
        alter_window("RESET SETTING replicated_deduplication_window")
    if table_definitions() != definitions:
        problems.append("table definitions differ from the start of the run: %s"
                        % [r[:2] for r in window_overrides()])
    else:
        log("cleanup: deduplication settings of flows_local and the rollups as before, on both replicas")
    if not KEEP and DATASETS:
        problems += delete_datasets()
    if problems:
        raise Fail("cleanup: " + "; ".join(problems))


def delete_datasets():
    for ds in DATASETS:
        if hasattr(ds, "next_offset"):  # an aborted fault may still have records in flight
            try:
                drain(ds)
            except Fail as e:
                log("cleanup: %s" % e)
    where = "(%s)" % " OR ".join(ds.where for ds in DATASETS)
    for t in ("flows",) + ROLLUPS:
        ch("DELETE FROM sanzu.%s_local WHERE %s SETTINGS lightweight_deletes_sync = 2" % (t, where))
    sync_replicas()
    left = {t: int(ch("SELECT count() FROM clusterAllReplicas(sanzu, sanzu.%s_local) WHERE %s"
                      % (t, where))) for t in ("flows",) + ROLLUPS}
    after = reconcile()
    differing = sum(c["differs"] for rep in after.values() for c in rep.values())
    if any(left.values()) or differing:
        return ["rows left %s, reconciliation %s" % (left, after)]
    log("cleanup: test rows left in raw and rollups: %d; rollup_reconcile differences for the test "
        "hour: 0 (%s)" % (sum(left.values()), ", ".join(
            "%s raw=%d" % (r, after[r]["1m"]["raw"][0]) for r in REPLICAS)))
    return []


# ---------------------------------------------------------------- measure

def sabotage(ds):
    exp = ds.exp_text[0]
    if SABOTAGE == "lose-raw":
        ch("DELETE FROM sanzu.flows_local WHERE %s AND cityHash64(src_addr) %% 1000 = 0 "
           "SETTINGS lightweight_deletes_sync = 2" % ds.where)
    elif SABOTAGE == "swap-raw":  # one ID lost, another stored twice: every total still matches
        # 21000 = lcm(12 exporters, 1000 byte values, 7 packet values); needs RECORDS > 22000
        lost, twice = ds.src(1000), ds.src(22000)
        ch("DELETE FROM sanzu.flows_local WHERE %s AND src_addr = toIPv6('%s') "
           "SETTINGS lightweight_deletes_sync = 2" % (ds.where, ipv6_text(lost)))
        ch("INSERT INTO sanzu.flows_local SELECT * FROM sanzu.flows_local WHERE %s AND "
           "src_addr = toIPv6('%s') LIMIT 1 SETTINGS deduplicate_insert_select = 'disable'"
           % (ds.where, ipv6_text(twice)))
    elif SABOTAGE == "wrong-offset":
        ch("ALTER TABLE sanzu.flows_local UPDATE kafka_offset = kafka_offset + 1000000000 WHERE %s "
           "AND cityHash64(src_addr) %% 1000 = 0 SETTINGS mutations_sync = 2" % ds.where)
    elif SABOTAGE == "lose-rollup":
        ch("DELETE FROM sanzu.flows_5m_local WHERE exporter_address = toIPv6('%s') "
           "SETTINGS lightweight_deletes_sync = 2" % exp)
    elif SABOTAGE == "shift-rollup":  # a rollup row in the wrong minute: every total still matches
        where = ("exporter_address = toIPv6('%s') AND time_received = toDateTime(%d)"
                 % (exp, ds.boundary - 120))
        ch("INSERT INTO sanzu.flows_1m_local SELECT * REPLACE (time_received - 60 AS time_received) "
           "FROM sanzu.flows_1m_local WHERE %s SETTINGS deduplicate_insert_select = 'disable'" % where)
        ch("DELETE FROM sanzu.flows_1m_local WHERE %s SETTINGS lightweight_deletes_sync = 2" % where)
    elif SABOTAGE == "dup-raw":  # 5000 records twice in raw only: what a crashed server can leave
        views = ["sanzu.%s_mv" % t for t in ROLLUPS]
        connect = container("connect")
        run(["docker", "stop", connect])  # nothing may be inserted while the views are detached
        try:
            for v in views:
                ch("DETACH TABLE %s" % v)
            ch("INSERT INTO sanzu.flows_local SELECT * FROM sanzu.flows_local WHERE %s AND "
               "src_addr <= toIPv6('%s') SETTINGS deduplicate_insert_select = 'disable'"
               % (ds.where, ipv6_text(ds.src(4999))))
        finally:
            for v in views:
                ch("ATTACH TABLE %s" % v)
            run(["docker", "start", connect])
            wait_healthy("connect")
    elif SABOTAGE == "extra-rollup":
        ch("INSERT INTO sanzu.flows_1m_local (time_received, exporter_address, sampling_rate, "
           "bytes, packets, flow_count) VALUES (toStartOfMinute(toDateTime(%d)), toIPv6('%s'), 1000, 1, 1, 1)"
           % (ds.boundary, exp))
    elif SABOTAGE == "alter-raw":
        ch("ALTER TABLE sanzu.flows_local UPDATE bytes = bytes + 1 WHERE %s AND "
           "cityHash64(src_addr) %% 1000 = 0 SETTINGS mutations_sync = 2" % ds.where)
    elif SABOTAGE:
        raise Fail("unknown SABOTAGE=%s" % SABOTAGE)
    if SABOTAGE:
        log("SABOTAGE=%s applied" % SABOTAGE)
        sync_replicas()


def stored_by_id(ds, replica):
    """sequence number -> what flows_local on `replica` holds for it."""
    got = {}
    for r in rows(
            "SELECT hex(src_addr), count(), sum(bytes), sum(packets), min(bytes), max(bytes), "
            "min(packets), max(packets), min(kafka_partition), max(kafka_partition), "
            "min(kafka_offset), max(kafka_offset), toUnixTimestamp(min(time_received)), "
            "toUnixTimestamp(max(time_received)) FROM %s WHERE %s GROUP BY src_addr"
            % (on(replica, "flows"), ds.where)):
        got[ds.seq_of_hex(r[0])] = [int(x) for x in r[1:]]
    return got


def measure(fault, ds):
    result, problems, stored = [], [], {}
    want = [sum(v[j] for v in ds.per_exporter.values()) for j in range(3)]  # flows, bytes, packets

    def extra(totals):
        got = [sum(v[j] for v in totals.values()) for j in range(3)]
        return dict(extra_flows=got[0] - want[0], extra_bytes=got[1] - want[1],
                    extra_packets=got[2] - want[2])

    acked = set(range(ds.n))  # all read back from Kafka (retry-block: all INSERTs succeeded)
    for r in REPLICAS:
        got = stored[r] = stored_by_id(ds, r)
        missing, unknown = acked - got.keys(), got.keys() - acked
        duplicates = sum(g[0] - 1 for g in got.values())
        times = collections.Counter(g[0] for g in got.values() if g[0] > 1)
        wrong_values = wrong_offsets = 0
        raw = collections.defaultdict(lambda: [0, 0, 0])  # (exporter, time) -> rows, bytes, packets
        for i, g in got.items():
            c, sb, sp, bmin, bmax, pmin, pmax, kp0, kp1, ko0, ko1, t0, t1 = g
            t = raw[ipv6_norm(ds.exp_text[i % EXPORTERS]), ds.time_of(i)]
            t[0] += c
            t[1] += sb
            t[2] += sp
            wrong_values += (bmin, bmax, pmin, pmax, t0, t1) != (
                ds.bytes_of(i), ds.bytes_of(i), ds.packets_of(i), ds.packets_of(i),
                ds.time_of(i), ds.time_of(i))
            if i in ds.offset:
                wrong_offsets += ((kp0, ko0), (kp1, ko1)) != (ds.offset[i], ds.offset[i])
        result.append(dict(fault=fault, table="flows", replica=r, acked=ds.n,
                           rows=sum(g[0] for g in got.values()), missing=len(missing),
                           duplicates=duplicates, times_stored=dict(times), **extra(raw)))
        for n, what in ((len(missing), "acknowledged IDs missing from"),
                        (len(unknown), "IDs never produced in"),
                        (wrong_values, "IDs with other bytes/packets/time_received than their record in"),
                        (wrong_offsets, "IDs whose kafka_partition/kafka_offset is not their record's in")):
            if n:
                problems.append("%s: %d %s flows_local on %s" % (fault, n, what, r))
        for t in ROLLUPS:
            have = {(ipv6_norm(e), int(at)): [int(f), int(b), int(p)] for e, at, f, b, p in rows(
                "SELECT toString(exporter_address), toUnixTimestamp(time_received), sum(flow_count), "
                "sum(bytes), sum(packets) FROM %s WHERE %s GROUP BY exporter_address, time_received"
                % (on(r, t), ds.where))}
            expected = collections.defaultdict(lambda: [0, 0, 0])  # raw in this rollup's buckets
            for (e, at), v in raw.items():
                x = expected[e, at - at % BUCKET_SIZE[t]]
                for k in range(3):
                    x[k] += v[k]
            differs = have != dict(expected)
            total = sum(v[0] for v in have.values())
            result.append(dict(fault=fault, table=t, replica=r, acked=ds.n, rows=total,
                               equals_raw=not differs, **extra(have)))
    return result, problems, stored


def attribute(ds, stored, info):
    """Which Kafka records the duplicate rows (clickhouse-01) came from, by their provenance."""
    dup = {i: g for i, g in stored.items() if g[0] > 1}
    pairs = {i: (g[7], g[9]) for i, g in dup.items()}  # kafka_partition, kafka_offset
    out = {"duplicated_ids": len(dup),
           "duplicated_ids_same_offset_on_every_row": sum(
               1 for i, g in dup.items() if (g[7], g[9]) == (g[8], g[10]) == ds.offset.get(i))}
    if "committed_at_kill" in info:
        c = info["committed_at_kill"]
        out["duplicated_offsets_not_committed_at_kill"] = sum(1 for p, o in pairs.values() if o >= c.get(p, 0))
        out["duplicated_ids_stored_before_restart"] = len(dup.keys() & info["stored_uncommitted_ids"])
    return out


def audit(fault, ds, duplicates):
    """clickhouse/audit/provenance.py over the minutes that hold the fault's records."""
    p = subprocess.run([sys.executable, AUDIT, "--docker", "--json", "--from", str(ds.window[0]),
                        "--to", str(ds.window[1])], capture_output=True, text=True, timeout=300,
                       env=dict(os.environ, ENV_FILE=ENV_PATH or ""), cwd=ROOT)
    if p.returncode not in (0, 1):
        raise Fail("provenance audit exit %d: %s" % (p.returncode, p.stderr[-400:]))
    result = json.loads(p.stdout)
    t = result["totals"]
    # Gaps: only this fault's partitions. The audit also follows every other partition's newest
    # row up to the committed offset, so an older gap there would be blamed on this fault.
    mine = [g for k, g in result["partitions"].items() if int(k) in ds.partitions]
    for key in ("missing", "unexplained", "pending", "dead_lettered"):
        t[key] = sum(g[key] for g in mine)
    # the window may also hold other flows of those minutes
    others = int(ch("SELECT count() - uniqExact(kafka_partition, kafka_offset) FROM sanzu.flows "
                    "WHERE time_received >= toDateTime(%d) AND time_received < toDateTime(%d) "
                    "AND kafka_partition != 65535 AND NOT (%s)" % (ds.window + (ds.where,))))
    note = {k: t[k] for k in ("duplicate_rows", "missing", "unexplained", "pending", "dead_lettered")}
    note["duplicate_rows_other_traffic"] = others
    problems = []
    if t["missing"] or t["unexplained"] or t["conflicting_pairs"] or t["reused_offsets"]:
        problems.append("%s: provenance audit: %s" % (fault, t))
    if t["duplicate_rows"] != duplicates + others:
        problems.append("%s: provenance audit counts %d duplicate rows, the ID comparison %d (+%d of "
                        "other traffic)" % (fault, t["duplicate_rows"], duplicates, others))
    return note, problems


def ipv6_norm(text):
    return socket.inet_ntop(socket.AF_INET6, socket.inet_pton(socket.AF_INET6, text))


def table(result):
    head = "%-20s %-9s %-14s %7s %7s %7s %5s %7s %9s %8s %s"
    out = [head % ("fault", "table", "replica", "acked", "rows", "missing", "dups", "+flows",
                   "+bytes", "+packets", "=raw")]
    for r in result:
        out.append(head % (
            r["fault"], r["table"], r["replica"], r["acked"], r["rows"], r.get("missing", "-"),
            r.get("duplicates", "-"), r["extra_flows"], r["extra_bytes"], r["extra_packets"],
            {True: "yes", False: "NO", None: "-"}[r.get("equals_raw")]))
    return "\n".join(out)


def main(definitions):
    global HOUR
    unknown = [f for f in FAULTS if f not in ALL_FAULTS]
    if unknown:
        raise Fail("unknown FAULTS %s (known: %s)" % (unknown, " ".join(ALL_FAULTS)))
    wait_healthy(*SERVICES)
    names = ("async_insert", "wait_for_async_insert", "deduplicate_insert",
             "deduplicate_blocks_in_dependent_materialized_views", "distributed_foreground_insert")
    settings = dict(zip(names, ch("SELECT %s FORMAT TSV" % ", ".join(
        "toString(getSetting('%s'))" % n for n in names), user="sanzu_ingest").split()))
    log("sanzu_ingest: " + " ".join("%s=%s" % kv for kv in settings.items()))
    if window_overrides():
        raise Fail("replicated_deduplication_window is overridden on a table (left over from a killed "
                   "run?): ALTER TABLE ... RESET SETTING replicated_deduplication_window")
    definitions.extend(table_definitions())
    nonce = int(time.time())
    # two hours back from the newest closed hour's end: stays among the 3 hours every
    # reconciliation checks, even if an hour boundary passes during the run
    HOUR = int(ch("SELECT toUnixTimestamp(toStartOfHour(now() - INTERVAL 10 MINUTE)) - 7200"))
    reconciled = reconcile()
    dlq_before = sum(end_offsets("flows-dlq").values())
    report = {"settings": settings, "records": RECORDS, "load_start": os.getloadavg(), "faults": {}}
    result, problems = [], []
    t_start = time.time()
    for fid, fault in enumerate(ALL_FAULTS, 1):
        if fault not in FAULTS:
            continue
        t0 = time.time()
        ds = Dataset(nonce, fid, RECORDS if fault not in DIRECT else 20000)
        info = {}
        try:
            if fault == "keeper-stall-nodedup":
                alter_window("MODIFY SETTING replicated_deduplication_window = 0")
                if len(window_overrides()) != 2 * (1 + len(ROLLUPS)):
                    raise Fail("replicated_deduplication_window = 0 not applied everywhere")
            if fault in DIRECT:
                {"retry-block": fault_retry_block,
                 "retry-block-restart": fault_retry_block_restart}[fault](ds, info)
            else:
                info["dedup_before"] = dedup_blocks()
                {"ch-kill": fault_ch_kill, "connect-kill": fault_connect_kill,
                 "connect-kill-ch-down": fault_connect_kill_ch_down,
                 "stall": fault_stall, "keeper-stall": fault_keeper_stall,
                 "keeper-stall-nodedup": fault_keeper_stall}[fault](ds, info)
        except (Fail, OSError, subprocess.TimeoutExpired) as e:
            # stop here, but still report what the earlier faults found
            problems.append("%s: %s" % (fault, e))
            break
        if fault not in DIRECT:
            try:
                drain(ds)
            except Fail as e:  # still count: the table shows what is missing
                problems.append("%s: %s" % (fault, e))
        settle()
        if fault == "keeper-stall-nodedup":
            alter_window("RESET SETTING replicated_deduplication_window")
        after = dedup_blocks()
        # the counter restarts with the server
        # parts ClickHouse dropped as duplicates: one deduplicated INSERT counts raw + 3 rollups
        note = {"deduplicated_parts": {
            r: after[r] - info["dedup_before"][r] if after[r] >= info["dedup_before"][r] else after[r]
            for r in REPLICAS}}
        if fault not in DIRECT:
            note["partitions"] = len(ds.partitions)
            note["stored_at_fault"] = info["stored_at_fault"]
        if "evidence" in info:
            evidence = info["evidence"]()
            note.update(evidence)
            if not any(evidence.values()):
                problems.append("%s: no INSERT failed or outlasted Connect's timeout, so the fault "
                                "hit nothing" % fault)
        sabotage(ds)
        part, bad, stored = measure(fault, ds)
        first = stored[REPLICAS[0]]
        duplicates = sum(g[0] - 1 for g in first.values())
        if "window" in info:
            note.update(info["window"])
        if fault in DIRECT:
            note["inserts_sent"] = info["inserts_sent"]
            bad += ["%s: %d duplicates on %s: a re-sent block was not deduplicated"
                    % (fault, r["duplicates"], r["replica"]) for r in part if r.get("duplicates")]
        else:  # the DIRECT faults insert rows without provenance
            note.update(attribute(ds, first, info))
            note["audit"], audit_bad = audit(fault, ds, duplicates)
            bad += audit_bad
        if fault == "connect-kill-ch-down" and info["window"]["committed_but_not_stored"]:
            bad.append("%s: offsets were committed for %d records ClickHouse did not have: a commit "
                       "before the ack" % (fault, info["window"]["committed_but_not_stored"]))
        if fault == "keeper-stall" and not (note.get("server_inserts_finished_after_30s")
                                            and note["deduplicated_parts"]["clickhouse-01"]):
            bad.append("%s: no lost reply: needs an INSERT ClickHouse finished after Connect's 30 s "
                       "timeout and its resend deduplicated (late %s, deduplicated parts %d)"
                       % (fault, note.get("server_inserts_finished_after_30s"),
                          note["deduplicated_parts"]["clickhouse-01"]))
        if fault == "keeper-stall-nodedup" and not duplicates:
            bad.append("%s: no duplicate: the replay without deduplication did not happen" % fault)
        reconciled, note["reconcile"], reconcile_bad = reconcile_check(fault, reconciled, part)
        bad += reconcile_bad
        note["seconds"] = round(time.time() - t0)
        log("%s: %s" % (fault, json.dumps(note)))
        report["faults"][fault] = {"note": note, "rows": part}
        result += part
        problems += bad
    grown = sum(end_offsets("flows-dlq").values()) - dlq_before
    if grown:
        problems.append("flows-dlq grew by %d during transient faults" % grown)
    report.update(dlq_growth=grown, load_end=os.getloadavg(), seconds=round(time.time() - t_start),
                  problems=problems)
    print(table(result))
    log("flows-dlq growth %d, %d s, load %.1f -> %.1f" % (
        grown, report["seconds"], report["load_start"][0], report["load_end"][0]))
    if os.environ.get("REPORT_JSON"):
        with open(os.environ["REPORT_JSON"], "w") as f:
            json.dump(report, f, indent=1)
    if problems:
        raise Fail("\n  " + "\n  ".join(problems))
    diverged = sorted({d["table"] for f in report["faults"].values()
                       for d in f["note"]["reconcile"].get("divergence", ())})
    log("OK: no acknowledged ID missing, " + (
        "every rollup equals raw" if not diverged else
        "rollups equal raw except %s after ch-kill, reported by the reconciliation" % ", ".join(diverged)))


def on_signal(*_):
    raise Fail("interrupted")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, on_signal)
    definitions, status = [], 0
    try:
        main(definitions)
    except (Fail, OSError, subprocess.TimeoutExpired, KeyboardInterrupt) as e:
        print("insert_faults: FAIL: %s" % e, file=sys.stderr)
        status = 1
    finally:
        restore()
        if definitions:
            try:
                cleanup(definitions)
            except (Fail, OSError, subprocess.TimeoutExpired) as e:
                print("insert_faults: FAIL: %s" % e, file=sys.stderr)
                status = 1
    sys.exit(status)
