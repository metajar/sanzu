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
Records wait in Kafka during each change, so the next owner starts with a lag (logged at every event).

Afterwards: the stack drains (the time is reported, at most DRAIN_MAX_S); every offset of flows-raw is stored once or
dead-lettered; raw against the rollups and the sketches; the sink's counters; the overlap figures. Nothing is repaired.
Exit 1: rows missing or twice, a rollup that differs from raw, not drained, or a run that did not do what it says
(loader failed, too few hand-overs). An overlap alone is a figure, not a failure. JSON: REPORT_JSON (the mode is added to
its name), default LOG_DIR."""
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import insert_faults as f  # noqa: E402
import insert_overlaps  # noqa: E402
from insert_faults import eo_lib  # noqa: E402

RATE = int(os.environ.get("HANDOVER_RATE", "8000"))
SECONDS = int(os.environ.get("HANDOVER_S", "1500"))
HOLD_S = int(os.environ.get("HANDOVER_HOLD_S", "15"))  # both Connects insert for this long before the next change
MIN_HANDOVERS = 30  # below it the run says nothing about how often
FSYNC = os.environ.get("LOADTEST_FSYNC") or "0"
LOADER = f.COMPOSE + ["-f", os.path.join(f.ROOT, "loadtest/compose.override.yaml"), "--profile", "loadtest"]
events = []


def lag():
    ends, done = f.end_offsets("flows-raw"), f.committed_offsets()
    return sum(max(0, e - done.get(p, 0)) for p, e in ends.items())


def event(kind, **more):
    e = dict(kind=kind, at=round(time.time(), 1), lag=lag(), **more)
    events.append(e)
    f.log("%s: lag %d%s" % (kind, e["lag"], "".join(", %s %s" % kv for kv in more.items())))


def join(meter):
    name, url = f.start_clone(meter, "join")
    f.wait_clone_consuming(url)
    return name


def leave(meter, name, kill=False):
    meter.scrape()
    if kill:
        f.run(["docker", "kill", "--signal", "KILL", name])
    else:
        f.run(["docker", "stop", "-t", "60", name], timeout=90)
    f.save_log(name, "fsync%s.%d.join.log" % (FSYNC, len(events)))
    meter.drop_source(name)
    f.CONNECT_WATCH.remove(name)
    f.CLONES.pop(name, None)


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
        name = stalled_join(meter) if how == "stall" else join(meter)
        event("stalled join" if how == "stall" else "join")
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
                + list(f.sketch_diff("1")))
    first = differing()
    if first:  # a part still on its way to the replica is there 30 s later
        time.sleep(30)
        f.sync_replicas()
    return bad, differing() if first else []


def main():
    if f.SHARDS != 1 or f.MODE != "exactly-once":
        raise f.Fail("one shard and SANZU_DELIVERY=exactly-once only")
    compose = " ".join(f.COMPOSE)
    subprocess.run([sys.executable, "loadtest/fsync.py", "apply"], cwd=f.ROOT, check=True,
                   env=dict(os.environ, LOADTEST_FSYNC=FSYNC, LOADTEST_COMPOSE=compose))
    f.log("LOADTEST_FSYNC=%s is set and read back on every replica" % FSYNC)
    f.stop_generators()
    f.ensure_mode()
    f.CONNECT_WATCH.start()
    meter = eo_lib.Meter()
    meter.add_source("connect", lambda: urllib.request.urlopen(f.CONNECT_URL + "/metrics", timeout=4).read().decode())
    meter.start()
    bad, report = [], {"fsync": FSYNC, "rate": RATE, "seconds": SECONDS, "load_start": os.getloadavg(), "events": events}
    path, ext = os.path.splitext(os.environ.get("REPORT_JSON") or os.path.join(f.LOG_DIR, "handover-load.json"))
    try:
        f.wait_group_stable(1)
        before, t0 = start_load()
        event("loader started")
        n = 0
        while time.time() < t0 + SECONDS - 60 and loader()[0]:
            change(meter, ("graceful", "kill", "stall")[n % 3])
            n += 1
        f.wait("the loader does not end", lambda: not loader()[0], SECONDS, every=5)
        ended, code = time.time(), loader()[1]
        ends = f.end_offsets("flows-raw")
        report.update(produced=sum(ends.values()) - before, loader_exit=code)
        if code or report["produced"] < 0.95 * RATE * SECONDS:
            bad.append("the loader ended with %s after %d of %d records" % (code, report["produced"], RATE * SECONDS))
        event("loader ended")
        try:
            f.wait("not drained", lambda: (lambda c: all(c.get(p, 0) >= e for p, e in ends.items()))(f.committed_offsets()),
                   f.DRAIN_MAX_S, every=5)
            report["drain_s"] = round(time.time() - ended)
        except f.Fail as e:
            bad.append("%s; lag %d" % (e, lag()))
        f.settle()
        o = report["overlaps"] = insert_overlaps.evaluate(f.rows, f.system_on, f.REPLICAS, t0 - 10, time.time())
        if o["handovers"]["n"] < MIN_HANDOVERS:
            bad.append("only %d hand-overs, want at least %d" % (o["handovers"]["n"], MIN_HANDOVERS))
        found, report["rollups_differ"] = compare()
        bad += found
        for t, h, col, raw, roll in report["rollups_differ"]:
            bad.append("%s hour %s: %s %s, raw %s" % (t, h, col, roll, raw))
        report["sink"] = eo_lib.summarize(*meter.snapshot())
    except (f.Fail, OSError, subprocess.SubprocessError) as e:
        bad.append("stopped: %s" % e)
    finally:
        for name in list(f.CLONES):
            leave(meter, name)
        meter.close()
        report["connect_exits"] = f.CONNECT_WATCH.report()
        try:
            f.save_log(f.container("connect"), "fsync%s.connect.log" % FSYNC)
        except Exception as e:
            f.log("Connect's log was not saved: %s" % e)
        report.update(problems=bad, load_end=os.getloadavg())
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open("%s-fsync%s%s" % (path, FSYNC, ext), "w") as fh:
            json.dump(report, fh, indent=1, default=str)
    f.log("LOADTEST_FSYNC=%s, %d records/s for %d s, %s produced, drained %s s after the end; %d changes, %d of them failed" % (
        FSYNC, RATE, SECONDS, report.get("produced"), report.get("drain_s"),
        sum(e["kind"].endswith("join") for e in events), sum(e["kind"] == "FAILED" for e in events)))
    for line in insert_overlaps.text(report["overlaps"]) if "overlaps" in report else ():
        f.log("overlaps: " + line)
    f.log("raw against the rollups and sketches: %s" % ("not compared" if "rollups_differ" not in report
                                                       else report["rollups_differ"] or "equal"))
    f.log("the sink counted: %s" % json.dumps(report.get("sink")))
    f.log("host load %.1f -> %.1f; report %s-fsync%s%s" % (report["load_start"][0], report["load_end"][0], path, FSYNC, ext))
    if bad:
        raise f.Fail("\n  " + "\n  ".join(bad))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, f.on_signal)  # so that the servers are not left paused
    try:
        main()
    except (f.Fail, OSError, subprocess.SubprocessError) as e:
        sys.exit("handover_load: FAIL: %s" % e)
