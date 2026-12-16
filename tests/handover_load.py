#!/usr/bin/env python3
"""How often do two Connects use one deduplication token with different rows? A steady load while a second Connect
keeps joining and leaving the consumer group; afterwards tests/insert_overlaps.py reads the servers' logs.

`make test-handover-load` runs it on a fresh stack, once with LOADTEST_FSYNC=0 and once with 1 (all six tables of an
INSERT synced: a longer commit widens the gap between the raw part and the rollup parts).

The loader of the load test (loadtest/gen_data.py) writes HANDOVER_RATE (8000) records/s for HANDOVER_S (1500) seconds.
Until it ends, in turn:
  join       a second Connect joins; each Connect then has half of the 24 partitions
  graceful   it leaves with docker stop
  kill       it joins again and leaves with SIGKILL
  stall      both ClickHouse servers are paused under a running INSERT, it joins, they go on: INSERTs of the old owner
             are still open when the new one starts; it then leaves with docker stop
  keeper     Keeper is paused under a running INSERT while it joins, until its first INSERT runs, KEEPER_PAUSE_S at most: the
             old owner stays alive with its INSERTs waiting at their commits, loses the partitions after the
             rebalance_timeout, and the new owner's INSERTs meet them there. It then leaves with docker stop. (A leave
             with Keeper paused met 0 times on 2026-12-16: the leaving Connect could not finish its INSERTs, was
             killed, and the group gave its partitions away 70 s later)
Records wait in Kafka during each change, so the next owner starts with a lag (logged at every event).

Afterwards: the stack drains (more than DRAIN_MAX_S fails, the time is reported); every offset of flows-raw is stored once or
dead-lettered; raw against the rollups and the sketches; the sink's counters; the overlap figures. Nothing is repaired.
Exit 1: rows missing or twice, a rollup that differs from raw, not drained, or a run that did not do what it says
(loader failed, too few joins and leaves, fewer than MIN_HANDOVERS partitions that changed their owner with a backlog). An overlap alone is a figure, not a failure. JSON: REPORT_JSON (the mode is added to
its name), default LOG_DIR."""
import json
import gzip
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import alert_watch  # noqa: E402
import insert_faults as f  # noqa: E402
import insert_overlaps  # noqa: E402
from insert_faults import eo_lib  # noqa: E402

RATE = int(os.environ.get("HANDOVER_RATE", "8000"))
SECONDS = int(os.environ.get("HANDOVER_S", "1500"))
HOLD_S = int(os.environ.get("HANDOVER_HOLD_S", "15"))  # both Connects insert for this long before the next change
KINDS = os.environ.get("HANDOVER_KINDS", "keeper graceful kill stall").split()
KEEPER_PAUSE_S = 22  # below the 30 s after which ClickHouse ends an INSERT
SINK_READY = "Output type sanzu_clickhouse is now active"  # the second Connect has made its start-up checks, which need Keeper
MIN_CHANGES = int(os.environ.get("HANDOVER_MIN_CHANGES", "6"))  # joins and leaves that worked; each moves about 12 partitions. Below it the run says nothing
MIN_HANDOVERS = int(os.environ.get("HANDOVER_MIN_HANDOVERS", "50"))  # partitions that changed their owner while they had a backlog of at least one second of their load
DRAIN_LOOK_S = 3600  # how long to go on after DRAIN_MAX_S, which has failed the run by then, only for the figure
FSYNC = os.environ.get("LOADTEST_FSYNC") or "0"
LOADER = f.COMPOSE + ["-f", os.path.join(f.ROOT, "loadtest/compose.override.yaml"), "--profile", "loadtest"]
events, begins, pauses = [], [], []  # what happened; when each join or leave began; Keeper's pauses, for at_pauses()
# why a new owner did not send at once: what its log says


WAITS = re.compile(r"reading the deduplication record counters|claim is waiting reason=\w+|op=\w+")


class LagWatch:
    """{partition: records not committed}, read as often as Kafka's tools allow (a few seconds)."""

    def __init__(self):
        self.samples, self.done = [], threading.Event()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def _loop(self):
        while not self.done.wait(2):
            at = time.time()  # the reading is dated by its start, so that it is never newer than it says
            try:
                done, ends = f.committed_offsets(), f.end_offsets("flows-raw")
            except (f.Fail, OSError, subprocess.SubprocessError):
                continue
            self.samples.append((at, {p: ends[p] - n for p, n in done.items() if p in ends}))

    def stop(self):
        self.done.set()
        self.thread.join(60)
        return list(self.samples)


def lag():
    ends, done = f.end_offsets("flows-raw"), f.committed_offsets()
    return sum(max(0, e - done.get(p, 0)) for p, e in ends.items())


def event(kind, **more):
    e = dict(kind=kind, at=round(time.time(), 1), **more)
    events.append(e)
    try:
        e["lag"] = lag()
    except (f.Fail, OSError, subprocess.SubprocessError):  # Kafka's tools can fail while the group rebalances
        e["lag"] = None
    f.log("%s: lag %s%s" % (kind, e["lag"], "".join(", %s %s" % kv for kv in more.items())))


def join(meter):
    begins.append((time.time(), "join"))
    name, url = f.start_clone(meter, "join")
    f.wait_clone_consuming(url)
    return name


def leave(meter, name, kill=False):
    meter.scrape()
    begins.append((time.time(), "kill" if kill else "leave"))
    if kill:
        f.run(["docker", "kill", "--signal", "KILL", name])
    else:
        f.run(["docker", "stop", "-t", "60", name], timeout=90)
    text = subprocess.run(["docker", "logs", name], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60).stdout
    if pauses and "log" not in pauses[-1] and begins[-2][1] == "join at Keeper":
        found = WAITS.findall(text)
        pauses[-1]["log"] = {w: found.count(w) for w in sorted(set(found))}
    f.save_log(name, "fsync%s.%d.join.log" % (FSYNC, len(events)))
    meter.drop_source(name)
    f.CONNECT_WATCH.remove(name)
    f.CLONES.pop(name, None)


def join_at_keeper(meter):
    """(name, what happened during the pause). Whether the new owner sends while Keeper is paused is part of the result."""
    keeper = f.container("clickhouse-keeper")
    begins.append((time.time(), "join at Keeper"))
    name, url = f.start_clone(meter, "join")
    ip = f.container_ip(name)
    f.wait("the second Connect's sink did not start", lambda: SINK_READY in subprocess.run(
        ["docker", "logs", name], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=20).stdout, 60, every=0.2)
    f.wait_insert_running()
    sent, t0 = None, time.time()
    pause = {"begun": begins[-1][0], "paused": t0, "back": t0, "ip": ip}
    try:
        f.run(["docker", "pause", keeper])
        while sent is None and time.time() - t0 < KEEPER_PAUSE_S:
            if f.inserts_from(ip):
                sent = round(time.time() - t0, 1)
                time.sleep(1)  # a few more of them
            time.sleep(0.2)
    finally:
        if f.state(keeper)[0] == "paused":
            f.run(["docker", "unpause", keeper])
            pause["back"] = time.time()
    pauses.append(pause)
    paused = round(time.time() - t0, 1)
    f.wait_clone_consuming(url)
    return name, {"keeper_paused_s": paused, "new_owner_sent_after_s": sent}


def so_far(since):
    """The figure the run is for, while it runs: without overlaps in time it tests nothing."""
    try:
        o = insert_overlaps.evaluate(f.rows, f.system_on, f.REPLICAS, since, time.time())
        by = insert_overlaps.by_kind(o, begins)
        f.log("so far: %d tokens of two processes, %d pairs of INSERTs met, split %d, wrong %s; per kind of change [met, with "
              "raw's part there, wrong rollups]: %s" % (o["two_processes"], len(o["met"]), o["split"], o["wrong"] or 0, by or "none"))
        return by
    except Exception as e:  # a figure: it never ends the run
        f.log("so far: could not be counted: %s" % str(e)[:200])


def stalled_join(meter):
    f.wait_insert_running()
    cids = [f.container(r) for r in f.REPLICAS]
    try:
        for c in cids:
            f.run(["docker", "pause", c])
        name = join(meter)
        time.sleep(f.REBALANCE_STALL_S)
    finally:
        for c in cids:
            if f.state(c)[0] == "paused":
                f.run(["docker", "unpause", c])
    f.wait_healthy(*f.REPLICAS)
    return name


def change(meter, how):
    """One join and one leave. A step that does not work is recorded; the next change starts from one Connect again."""
    try:
        f.wait_group_stable(1, 180)
        more = {}
        if how == "keeper":
            name, more = join_at_keeper(meter)
        else:
            name = stalled_join(meter) if how == "stall" else join(meter)
        event({"stall": "stalled join", "keeper": "join at Keeper"}.get(how, "join"), **more)
        f.wait_group_stable(2, 180)
        time.sleep(HOLD_S)
        leave(meter, name, how == "kill")
        event("left: " + ("kill" if how == "kill" else "graceful"))
        time.sleep(HOLD_S)
    except (f.Fail, OSError, subprocess.SubprocessError) as e:
        event("FAILED", step=how, why=str(e)[:300])
        for name in list(f.CLONES):
            leave(meter, name)


def loader():
    """(running, exit code) of the loader container."""
    cid = f.run(LOADER + ["ps", "-a", "-q", "loader"]).decode().split()
    if not cid:
        raise f.Fail("the loader has no container")
    st = json.loads(f.run(["docker", "inspect", cid[0]]))[0]["State"]
    return st["Running"], st["ExitCode"]


def start_load():
    env = dict(os.environ, LOADTEST_RATE=str(RATE), LOADTEST_DURATION=str(SECONDS))
    subprocess.run([sys.executable, "loadtest/gen_data.py"], cwd=f.ROOT, env=env, check=True, stdout=subprocess.DEVNULL)
    before = sum(f.end_offsets("flows-raw").values())
    f.run(LOADER + ["up", "-d", "--no-deps", "loader"], timeout=300)
    f.wait("the loader produced nothing", lambda: sum(f.end_offsets("flows-raw").values()) > before + RATE, 120)
    return before, time.time()


def check_evaluator(since):
    """Before the long part: do the log queries work on this server, and find what the demo traffic has written?"""
    def seen():
        o = insert_overlaps.evaluate(f.rows, f.system_on, f.REPLICAS, since, time.time())
        return o if o["raw_to_last_rollup_ms"]["n"] and o["rows_from"]["part_log"] else None
    for line in insert_overlaps.text(f.wait("insert_overlaps finds no INSERT with its six parts in the logs", seen, 60, every=5)):
        f.log("before the load: " + line)


def drained(ends):
    c = f.committed_offsets()
    return all(c.get(p, 0) >= e for p, e in ends.items())


def buckets_differ(table):
    """[(replica, buckets of one exporter that differ from raw, flows, bytes, packets raw holds more)] of a rollup."""
    out = []
    size = f.BUCKET_SIZE[table]
    for r in f.REPLICAS:
        side = ("SELECT exporter_address e, toUnixTimestamp(time_received) - toUnixTimestamp(time_received) %% %d b, toInt64(%s) f, "
                "toInt64(sum(bytes)) y, toInt64(sum(packets)) p FROM remote('%s', sanzu.%s) GROUP BY e, b")
        got = f.rows("SELECT countIf(d != (0, 0, 0)), sum(d.1), sum(d.2), sum(d.3) FROM (SELECT (a.f - z.f, a.y - z.y, a.p - z.p) d "
                     "FROM (%s) a FULL OUTER JOIN (%s) z USING (e, b))" % (
                         side % (size, "count()", r, "flows_local"), side % (size, "sum(flow_count)", r, table + "_local")))[0]
        if int(got[0]):
            out.append([r] + [int(x) for x in got])
    return out


def compare():
    """Problems of the whole raw table against Kafka and against what was made from it. Connect is idle."""
    bad = []
    f.sync_replicas()
    produced, dead = sum(f.end_offsets("flows-raw").values()), sum(f.end_offsets("flows-dlq").values())
    for r in f.REPLICAS:
        n, distinct = (int(x) for x in f.rows("SELECT count(), uniqExact(kafka_partition, kafka_offset) FROM "
                                              "remote('%s', sanzu.flows_local) WHERE kafka_partition != 65535" % r)[0])
        f.log("%s: %d rows, %d offsets; flows-raw has %d, dead-lettered %d" % (r, n, distinct, produced, dead))
        if n != distinct:
            bad.append("%d duplicate rows on %s" % (n - distinct, r))
        if distinct + dead != produced:
            bad.append("%d offsets neither stored on %s nor dead-lettered" % (produced - dead - distinct, r))

    def differing():
        return ([(t, h, "flows", raw, roll) for t in f.ROLLUPS for h, raw, roll in f.rollup_diff(t, 6)]
                + list(f.sketch_diff("1"))
                + [(t, "all", "buckets, flows, bytes, packets on %s" % d[0], d[1:], "differ") for t in f.ROLLUPS for d in buckets_differ(t)])
    first = differing()
    if first:  # a part still on its way to the replica is there 30 s later
        time.sleep(30)
        f.sync_replicas()
    return bad, differing() if first else []


def unchecked_reasons():
    """{why: lines} from the logs of every Connect of the run that were saved."""
    text = ""
    for name in os.listdir(f.LOG_DIR):
        if name.startswith("fsync%s." % FSYNC) and name.endswith(".log"):
            with open(os.path.join(f.LOG_DIR, name), errors="replace") as fh:
                text += fh.read()
    return alert_watch.unchecked_reasons(text)


def main():
    if f.SHARDS != 1 or f.MODE != "exactly-once":
        raise f.Fail("one shard and SANZU_DELIVERY=exactly-once only")
    compose = " ".join(f.COMPOSE)
    subprocess.run([sys.executable, "loadtest/fsync.py", "apply"], cwd=f.ROOT, check=True,
                   env=dict(os.environ, LOADTEST_FSYNC=FSYNC, LOADTEST_COMPOSE=compose))
    f.log("LOADTEST_FSYNC=%s is set and read back on every replica" % FSYNC)
    f.ensure_mode()
    check_evaluator(time.time() - 600)
    f.stop_generators()
    f.CONNECT_WATCH.start()
    meter = eo_lib.Meter()
    meter.add_source("connect", lambda: urllib.request.urlopen(f.CONNECT_URL + "/metrics", timeout=4).read().decode())
    meter.start()
    bad, report = [], {"fsync": FSYNC, "rate": RATE, "seconds": SECONDS, "load_start": os.getloadavg(), "events": events}
    path, ext = os.path.splitext(os.environ.get("REPORT_JSON") or os.path.join(f.LOG_DIR, "handover-load.json"))
    t0, lags = time.time(), None
    try:
        f.wait_group_stable(1)
        before, t0 = start_load()
        event("loader started")
        lags = LagWatch()
        n = 0
        while time.time() < t0 + SECONDS - 60 and loader()[0]:
            change(meter, KINDS[n % len(KINDS)])
            n += 1
            if n % len(KINDS) == 0:
                so_far(t0 - 10)
        f.wait("the loader does not end", lambda: not loader()[0], SECONDS, every=5)
        ended, code = time.time(), loader()[1]
        ends = f.end_offsets("flows-raw")
        report.update(produced=sum(ends.values()) - before, loader_exit=code)
        if code or report["produced"] < 0.95 * RATE * SECONDS:
            bad.append("the loader ended with %s after %d of %d records" % (code, report["produced"], RATE * SECONDS))
        event("loader ended")
        # raw can be compared only at rest, so a drain over the limit fails the run but is waited for
        f.wait("not drained, nothing compared", lambda: drained(ends), f.DRAIN_MAX_S + DRAIN_LOOK_S, every=5)
        report["drain_s"] = round(time.time() - ended)
        if report["drain_s"] > f.DRAIN_MAX_S:
            bad.append("drained in %d s, more than DRAIN_MAX_S (%d)" % (report["drain_s"], f.DRAIN_MAX_S))
        f.settle()
        report["changes"] = sum("join" in e["kind"] or e["kind"].startswith("left") for e in events)
        if report["changes"] < MIN_CHANGES:
            bad.append("only %d joins and leaves, want at least %d" % (report["changes"], MIN_CHANGES))
        found, report["rollups_differ"] = compare()
        bad += found
        for t, h, col, raw, roll in report["rollups_differ"]:
            bad.append("%s hour %s: %s %s, raw %s" % (t, h, col, roll, raw))
    except (f.Fail, OSError, subprocess.SubprocessError) as e:
        bad.append("stopped: %s" % e)
    finally:
        try:
            report["sink"] = eo_lib.summarize(*meter.snapshot())
            report["overlaps"] = insert_overlaps.evaluate(f.rows, f.system_on, f.REPLICAS, t0 - 10, time.time(),
                                                          os.path.join(f.LOG_DIR, "fsync%s.overlaps" % FSYNC))
            with gzip.open(os.path.join(f.LOG_DIR, "fsync%s.overlaps.rows.json.gz" % FSYNC), "rt") as fh:
                logged = json.load(fh)
            report["pauses"] = [dict(z, **r) for z, r in zip(pauses, insert_overlaps.at_pauses(logged["queries"], logged["parts"], pauses))]
            report["handovers"] = h = insert_overlaps.with_backlog(
                report["overlaps"]["handovers"]["each"], [b for b, _ in begins], lags.stop() if lags else [], RATE / f.PARTITIONS)
            report.update(met_by_kind=so_far(t0 - 10), begins=begins)
            if not report["overlaps"]["met"]:
                bad.append("no two INSERTs with one token met in time: 0 wrong rollups would say nothing")
            if h["with_backlog"] < MIN_HANDOVERS:
                bad.append("only %d hand-overs of a partition with a backlog (%s), want at least %d" % (
                    h["with_backlog"], h, MIN_HANDOVERS))
        except Exception as e:
            bad.append("the overlaps could not be counted: %s" % e)
        bad += f.alerts_of(report, meter, t0)
        for name in list(f.CLONES):
            try:
                leave(meter, name)
            except Exception as e:
                f.log("%s was not removed: %s" % (name, e))
        meter.close()
        report["connect_exits"] = f.CONNECT_WATCH.report()
        try:
            f.save_log(f.container("connect"), "fsync%s.connect.log" % FSYNC)
            report["unchecked_reasons"] = unchecked_reasons()
        except Exception as e:
            f.log("Connect's log was not saved: %s" % e)
        report.update(problems=bad, load_end=os.getloadavg())
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open("%s-fsync%s%s" % (path, FSYNC, ext), "w") as fh:
            json.dump(report, fh, indent=1, default=str)
    f.log("LOADTEST_FSYNC=%s, %d records/s for %d s, %s produced, drained %s s after the end; %s joins and leaves, %d steps failed" % (
        FSYNC, RATE, SECONDS, report.get("produced"), report.get("drain_s"),
        report.get("changes"), sum(e["kind"] == "FAILED" for e in events)))
    for z in report.get("pauses", ()):
        f.log("Keeper paused %s s during a join: %d hand-overs, for %d of them the new owner sent while it was paused, %d pairs met "
              "(in %d the old INSERT ended after Keeper's return); its first INSERT %s s after the pause began; its log: %s" % (
                  z["paused_s"], z["handovers"], z["sent_while_paused"], z["met"], z["old_insert_ended_after_return"],
                  z["first_sent_after_s"], json.dumps(z.get("log"))))
    f.log("hand-overs of a partition: %s (backlog: at least %d records)" % (report.get("handovers"), RATE / f.PARTITIONS))
    for line in insert_overlaps.text(report["overlaps"]) if "overlaps" in report else ():
        f.log("overlaps: " + line)
    f.log("raw against the rollups and sketches: %s" % ("not compared" if "rollups_differ" not in report
                                                       else report["rollups_differ"] or "equal"))
    f.log("the sink counted: %s" % json.dumps(report.get("sink")))
    f.log("rollups_unchecked by reason, all Connects: %s" % json.dumps(report.get("unchecked_reasons")))
    f.log("alerts: " + alert_watch.seen_live([report.get("alerts") or {}]))
    f.log("host load %.1f -> %.1f; report %s-fsync%s%s" % (report["load_start"][0], report["load_end"][0], path, FSYNC, ext))
    if bad:
        raise f.Fail("\n  " + "\n  ".join(bad))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, f.on_signal)  # so that the servers are not left paused
    try:
        main()
    except (f.Fail, OSError, subprocess.SubprocessError) as e:
        sys.exit("handover_load: FAIL: %s" % e)
