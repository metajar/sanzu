"""Helpers for the exactly-once fault matrix (tests/insert_faults.py).

No test logic lives here, only mechanisms:

  failpoints   SYSTEM ENABLE/DISABLE FAILPOINT on one replica (ClickHouse 26.8, system.fail_points)
  Toxi         a toxiproxy container on the stack's network, in front of clickhouse-01's HTTP port,
               for latency, dropped replies and resets
  sink_metrics Connect's sanzu_sink_* series, summed over label sets
  clone_connect a second Connect container with the first one's image, environment and mounts
               (consumer-group join / leave), no published port
  set_mode     recreate Connect in exactly-once or at-least-once delivery

Findings that fix how the faults are built (ClickHouse 26.8.55.16, measured on the U3 stack):
  * smt_* failpoints are for SharedMergeTree and do nothing on ReplicatedMergeTree.
  * `replicated_merge_tree_commit_zk_fail_after_op` (once) alone: the INSERT is retried inside
    ClickHouse and returns OK.
  * `..._after_op` + `replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault` (regular):
    the part is committed, the recovery check then fails and the client gets Code 319
    UNKNOWN_STATUS_OF_INSERT after the Keeper operation timeout (~minutes of wall time on a loaded
    host). That pair is `keeper-unknown`; the regular one is disabled again by the caller.
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.request


class ToxicsStuck(OSError):
    """A toxic could not be removed: the fault is not over, the run must not judge it as if it were."""


class Toxi:
    """toxiproxy in front of one ClickHouse HTTP port. Connect talks to http://<name>:18123."""

    IMAGE = "ghcr.io/shopify/toxiproxy:2.12.0"

    def __init__(self, run, network, project, upstream="clickhouse-01:8123"):
        self.run, self.network, self.name = run, network, "%s-toxi" % project
        self.upstream = upstream
        self.url = "http://%s:18123" % self.name
        self.running = False  # between up() and down()

    def up(self):
        self.down()
        self.run(["docker", "run", "-d", "--rm", "--name", self.name, "--network", self.network,
                  self.IMAGE])
        end = time.time() + 30
        while time.time() < end:
            try:
                self.cli("list")
                break
            except Exception:
                time.sleep(0.5)
        self.running = True
        self.cli("create", "-l", "0.0.0.0:18123", "-u", self.upstream, "ch")
        return self

    def cli(self, *args):
        return self.run(["docker", "exec", self.name, "/toxiproxy-cli"] + list(args)).decode()

    def toxic(self, kind, stream="downstream", **attrs):
        """Add a toxic: latency (latency=ms), limit_data (bytes=N: closes after N bytes; 0 = the
        reply never arrives), reset_peer (timeout=ms), timeout (timeout=ms; 0 = hold forever)."""
        args = ["toxic", "add", "-t", kind, "-n", "%s-%s" % (kind, stream)]
        args += ["-d"] if stream == "downstream" else ["-u"] if stream == "upstream" else []
        for k, v in attrs.items():
            args += ["-a", "%s=%s" % (k, v)]
        self.cli(*(args + ["ch"]))

    def toxics(self):
        """Names of the toxics active on the proxy (`inspect`: one 'name<TAB>type=...' line each)."""
        return sorted(l.split()[0] for l in self.cli("inspect", "ch").splitlines() if "type=" in l)

    def clear(self, attempts=5):
        """Remove every toxic and check that none is left; returns the seconds it took. A removal that
        fails (an exec timing out on a loaded host) used to be swallowed, leaving the reply cut in place
        until the proxy was deleted: now it is retried, and a toxic still listed after the last attempt
        raises ToxicsStuck."""
        t0, left, err = time.time(), None, None
        for i in range(attempts + 1):  # the last pass only checks
            try:
                left = self.toxics()
            except Exception as e:  # cannot tell: remove every name it could have
                left, err = ["%s-%s" % (k, s) for s in ("downstream", "upstream")
                             for k in ("latency", "limit_data", "reset_peer", "timeout")], e
            else:
                if not left:
                    return round(time.time() - t0, 1)
            if i == attempts:
                break
            for name in left:
                try:
                    self.cli("toxic", "remove", "-n", name, "ch")
                except Exception as e:  # 404 for a name that is not there; checked by the next inspect
                    err = e
        raise ToxicsStuck("toxics still active on %s after %d attempts (%.0f s): %s; last error: %s"
                          % (self.name, attempts, time.time() - t0, left, err))

    def down(self):
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
        self.running = False


class InsertDelay:
    """insert_delay_proxy.py in front of one ClickHouse HTTP port: while a hold is on, each INSERT into the flow table
    waits that long before it is sent on; every other request passes. Connect talks to http://<name>:18123."""

    IMAGE = "python:3.13-alpine"
    SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "insert_delay_proxy.py")
    FLAG = "/tmp/hold_ms"

    def __init__(self, run, network, project, upstream="clickhouse-01:8123"):
        self.run, self.network, self.name = run, network, "%s-slowins" % project
        self.upstream = upstream
        self.url = "http://%s:18123" % self.name
        self.running = False

    def up(self):
        self.down()
        self.run(["docker", "run", "-d", "--name", self.name, "--network", self.network, "-v",
                  "%s:/proxy.py:ro" % self.SCRIPT, self.IMAGE, "python3", "-u", "/proxy.py", "18123", self.upstream,
                  self.FLAG])
        self.running = True
        end = time.time() + 30
        while "listening" not in self.log():
            if time.time() > end:
                raise OSError("%s did not start: %s" % (self.name, self.log()[-500:]))
            time.sleep(0.5)
        return self

    def log(self):
        return self.run(["docker", "logs", self.name]).decode()

    def hold(self, ms):
        self.run(["docker", "exec", self.name, "sh", "-c", "echo %d > %s" % (ms, self.FLAG)])

    def held(self):
        """INSERTs held so far."""
        return sum(line.startswith("held ") for line in self.log().splitlines())

    def clear(self):
        """No new INSERT is held (those already held are sent on when their time is over)."""
        self.run(["docker", "exec", self.name, "rm", "-f", self.FLAG])

    def down(self):
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
        self.running = False


def failpoint(system_on, replica, name, on=True):
    system_on(replica, "SYSTEM %s FAILPOINT %s" % ("ENABLE" if on else "DISABLE", name))


def sink_metrics(url):
    """{series: value} for every sanzu_sink_* line of Connect's /metrics (label sets kept in the key)."""
    with urllib.request.urlopen(url + "/metrics", timeout=5) as r:
        text = r.read().decode()
    out = {}
    for line in text.splitlines():
        if line.startswith("sanzu_sink_"):
            key, _, val = line.rpartition(" ")
            out[key] = float(val)
    return out


def metric_sum(series, name, **labels):
    """Sum of the series `name` whose labels include all of `labels` (exact match on the pair)."""
    total = 0.0
    for key, v in series.items():
        base, _, rest = key.partition("{")
        if base != name:
            continue
        if all(('%s="%s"' % kv) in rest for kv in labels.items()):
            total += v
    return total


def delta(after, before):
    return {k: v - before.get(k, 0.0) for k, v in after.items() if v != before.get(k, 0.0)}


def clone_connect(run, source_cid, name, env=None, mounts=None, publish=True):
    """Start another Connect like `source_cid` (same image, environment, mounts, network, command).
    `env` overrides variables; `mounts` replaces the bind mounts ("host:container[:ro]" strings);
    `publish` maps Connect's HTTP port to a free host port (see host_port). Returns the container id."""
    info = json.loads(run(["docker", "inspect", source_cid]))[0]
    cfg, host = info["Config"], info["HostConfig"]
    envs = dict(e.partition("=")[::2] for e in cfg["Env"])
    envs.update(env or {})
    cmd = ["docker", "run", "-d", "--name", name, "--network", list(info["NetworkSettings"]["Networks"])[0]]
    if publish:
        cmd += ["-p", "127.0.0.1::4195"]
    for e in envs.items():
        cmd += ["-e", "%s=%s" % e]
    for b in (mounts if mounts is not None else host.get("Binds") or []):
        cmd += ["-v", b]
    cmd += [cfg["Image"]] + (cfg.get("Cmd") or [])
    return run(cmd).decode().strip()


def host_port(run, name, port="4195/tcp"):
    out = run(["docker", "port", name, port]).decode().split()[0]
    return int(out.rsplit(":", 1)[1])


def remove_container(name):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)


BEFORE_RECREATE = []  # hooks called while the outgoing Connect container (and its log) still exists


def set_mode(run, compose, mode, env=None):
    """Recreate the stack's Connect in `mode` (exactly-once | at-least-once)."""
    for hook in BEFORE_RECREATE:
        hook()
    e = dict(env or {}, SANZU_DELIVERY=mode)
    run(["env"] + ["%s=%s" % kv for kv in e.items()] + compose +
        ["up", "-d", "--no-deps", "--force-recreate", "connect"], timeout=300)
    return mode


def parse_codes(text):
    return [int(m) for m in re.findall(r"Code: (\d+)", text)]


def parse_metrics(text):
    out = {}
    for line in text.splitlines():
        if line.startswith("sanzu_sink_"):
            key, _, val = line.rpartition(" ")
            try:
                out[key] = float(val)
            except ValueError:
                pass
    return out


def process_start(text):
    """process_start_time_seconds of a /metrics text, or None."""
    for line in text.splitlines():
        if line.startswith("process_start_time_seconds "):
            try:
                return float(line.split()[-1])
            except ValueError:
                return None
    return None


class Meter:
    """Sums Connect's sanzu_sink_* series over time, across restarts and several Connect processes.

    A Connect that restarts or is killed starts its counters at 0 again, so a plain before/after
    difference loses what the old process counted. The meter scrapes every second per source and adds
    each increase. A new process is recognised by its process_start_time_seconds (a decrease alone is not
    enough: a labelled counter only appears once it is first counted, so the new process's first value of
    it can already be above the old process's last, and the old value would be subtracted from the new
    count; it was, in group-reset: already_stored short by the 520 the process before had counted). A
    counter missing from a scrape that succeeded is forgotten too: only a new process drops one. What a process counted in the last
    second before a SIGKILL is lost, so every total is a lower bound. The data checks (missing,
    duplicates, rollups) never depend on these counters; the counter assertion (rollups_unverified = 0)
    can only miss an event in that last second. Gauges
    (partition_blocked_seconds) keep their maximum per label set."""

    def __init__(self, interval=1.0):
        import threading
        self.sources = {}  # name -> callable returning /metrics text
        self.last = {}  # (source, key) -> last value
        self.started = {}  # source -> process_start_time_seconds of the process last scraped
        self.restarts = {}  # source -> new processes seen
        self.total = {}  # key -> accumulated counter increase
        self.log = []  # (time, source, key, increase) of the counters of rollups: see increases()
        self.gauge_max = {}  # key -> max seen
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._loop, args=(interval,), daemon=True)

    def start(self):
        self.thread.start()
        return self

    def add_source(self, name, fetch):
        self.sources[name] = fetch

    def drop_source(self, name):
        self.sources.pop(name, None)

    def _loop(self, interval):
        while not self.stop.wait(interval):
            self.scrape()

    def scrape(self):
        for name, fetch in list(self.sources.items()):
            try:
                text = fetch()
                got = parse_metrics(text)
            except Exception:
                continue
            started = process_start(text)
            with self.lock:
                if started is not None and self.started.get(name) not in (None, started):
                    self.restarts[name] = self.restarts.get(name, 0) + 1
                    for k in [k for k in self.last if k[0] == name]:
                        del self.last[k]  # a new process: each of its counters is new from 0
                if started is not None:
                    self.started[name] = started
                for k in [k for k in self.last if k[0] == name and k[1] not in got]:
                    del self.last[k]  # dropped: a new process that has not counted this one yet
                for key, v in got.items():
                    if key.startswith("sanzu_sink_partition_blocked_seconds"):
                        self.gauge_max[key] = max(self.gauge_max.get(key, 0.0), v)
                        continue
                    if "_seconds" in key.partition("{")[0] and "_total" not in key:
                        continue  # timers: not summed here
                    prev = self.last.get((name, key))
                    inc = v if prev is None or v < prev else v - prev
                    self.last[name, key] = v
                    if inc:
                        self.total[key] = self.total.get(key, 0.0) + inc
                        if key.startswith("sanzu_sink_rollups_"):
                            self.log.append((time.time(), name, key, inc))

    def snapshot(self):
        self.scrape()
        with self.lock:
            return dict(self.total), dict(self.gauge_max)

    def increases(self, names):
        """[(time, source, counter without labels, increase)] of these counters since the meter began, to the second."""
        self.scrape()
        with self.lock:
            return [(t, s, k.partition("{")[0], n) for t, s, k, n in self.log if k.partition("{")[0] in names]

    def begin_fault(self):
        """The counters so far; the gauge maxima start again, so that a hold is reported by its own fault only."""
        self.scrape()
        with self.lock:
            self.gauge_max.clear()
            return dict(self.total)

    def close(self):
        self.stop.set()


def summarize(total, gauge_max):
    """The counters the result table shows, from Meter totals (per fault: difference of two snapshots)."""
    return {
        "inserted": int(metric_sum(total, "sanzu_sink_rows_total", result="inserted")),
        "already_stored": int(metric_sum(total, "sanzu_sink_rows_total", result="already_stored")),
        "dlq": int(metric_sum(total, "sanzu_sink_rows_total", result="dlq")),
        "claims_lost": int(metric_sum(total, "sanzu_sink_claims_lost_total")),
        "foreign_offsets": int(metric_sum(total, "sanzu_sink_foreign_offsets_total")),
        "rollups_unverified": int(metric_sum(total, "sanzu_sink_rollups_unverified_total")),
        "rollups_unchecked": int(metric_sum(total, "sanzu_sink_rollups_unchecked_total")),
        "detail_lookups": int(metric_sum(total, "sanzu_sink_detail_lookups_total")),
        "inserts": int(metric_sum(total, "sanzu_sink_inserts_total")),
        "settles": int(metric_sum(total, "sanzu_sink_settles_total")),
        "rollup_heals": {k.split('result="')[1].rstrip('"}'): int(v) for k, v in total.items()
                         if k.startswith("sanzu_sink_rollup_heals_total") and 'result="' in k},
        "blocked_max_s": {k.split('reason="')[1].split('"')[0]: int(max(
            v for j, v in gauge_max.items() if k.split('reason="')[1].split('"')[0] == j.partition('reason="')[2].split('"')[0]))
            for k in gauge_max if 'reason="' in k},
        "blocked_visibility_max_s": int(max([v for k, v in gauge_max.items() if 'reason="visibility"' in k] or [0])),
        "blocked_predecessor_max_s": int(max([v for k, v in gauge_max.items() if 'reason="predecessor"' in k] or [0])),
        "errors": {k.split('class="')[1].rstrip('"}'): int(v) for k, v in total.items()
                   if k.startswith("sanzu_sink_errors_total")},
    }


class DrainJudge:
    """Is a wait for the sink to commit past the records (next_offset: {partition: offset}) still getting
    somewhere? Fed one sample at a time: the time, the committed offsets read ({} when the read failed) and the
    sink's INSERTs and detail lookups counted so far, over all Connects. Progress is a committed offset of a
    partition still behind advancing, or a counter going up. A counter going down (a restarted Connect counts
    from 0) is not progress; what it counts from there on is."""

    def __init__(self, next_offset, no_progress_s, max_s):
        self.next_offset, self.no_progress_s, self.max_s = next_offset, no_progress_s, max_s
        self.committed = {}
        self.counts = self.start = self.moved = None

    def behind(self):
        return sorted(p for p, n in self.next_offset.items() if self.committed.get(p, 0) < n)

    def sample(self, t, committed, inserts, lookups):
        """("ok" | "waiting" | "fail", why it failed)."""
        if self.start is None:
            self.start = self.moved = t
        progress = any(committed.get(p, 0) > self.committed.get(p, 0) for p in self.behind())
        if self.counts is not None:
            progress = progress or inserts > self.counts[0] or lookups > self.counts[1]
        self.counts = (inserts, lookups)
        for p, o in committed.items():
            self.committed[p] = max(o, self.committed.get(p, 0))
        if not self.behind():
            return "ok", None
        if progress:
            self.moved = t
        if t - self.moved >= self.no_progress_s:
            return "fail", ("no progress for %d s (no committed offset advanced, no INSERT or detail lookup counted)"
                            % (t - self.moved))
        if t - self.start >= self.max_s:
            return "fail", "still behind at the %d s cap (DRAIN_MAX_S), though still making progress" % self.max_s
        return "waiting", None


def _selftest_drain():
    """DrainJudge: it must still fail when the sink truly stalls."""
    def judge(samples):
        """samples(t) -> (committed, inserts, lookups), every 2 s: (state, why, t) of the first verdict."""
        j = DrainJudge({0: 100, 1: 100}, no_progress_s=120, max_s=900)
        for t in range(0, 2000, 2):
            state, why = j.sample(t, *samples(t))
            if state != "waiting":
                return state, why, t
        raise AssertionError("no verdict")

    # (a) counters and offsets frozen
    got = judge(lambda t: ({0: 100, 1: 10}, 50, 50))
    assert got[0] == "fail" and got[1].startswith("no progress") and got[2] == 120, got
    # (b) counters advancing (an INSERT retried for ever), offsets frozen: the cap
    got = judge(lambda t: ({0: 100, 1: 10}, t, 50))
    assert got[0] == "fail" and "cap" in got[1] and got[2] == 900, got
    # (c) slow steady progress beyond 180 s, by each signal alone, then done
    for samples in (lambda t: ({0: 100, 1: 100 if t >= 600 else 10 + t // 100}, 50, 50),
                    lambda t: ({0: 100, 1: 100 if t >= 600 else 10}, t // 60, 50),
                    lambda t: ({0: 100, 1: 100 if t >= 600 else 10}, 50, t // 60)):
        got = judge(samples)
        assert got == ("ok", None, 600), got
    # a partition that is already done does not count, a failed offset read is not progress
    got = judge(lambda t: ({0: 100 + t, 1: 10} if t < 60 else {}, 50, 50))
    assert got[0] == "fail" and got[2] == 120, got
    # (d) a restart takes the counters down: not progress (nothing since t = 0) ...
    got = judge(lambda t: ({0: 100, 1: 10}, 500 if t < 100 else 0, 500 if t < 100 else 0))
    assert got[0] == "fail" and got[2] == 120, got
    # ... nor does it hide the new process's work, or offsets that move
    got = judge(lambda t: ({0: 100, 1: 10}, 500 if t < 100 else min(t - 100, 100), 0))
    assert got[0] == "fail" and got[2] == 320, got  # last increase at t = 200
    got = judge(lambda t: ({0: 100, 1: 100 if t >= 400 else 10 + t // 50}, 500 if t < 100 else 0, 0))
    assert got == ("ok", None, 400), got


def _selftest():
    """The meter across restarts: python3 tests/eo_lib.py --selftest (make test)."""
    def text(start, already=None, inserted=None):
        out = ["process_start_time_seconds %s" % start]
        if already is not None:
            out.append('sanzu_sink_rows_total{result="already_stored"} %s' % already)
        if inserted is not None:
            out.append('sanzu_sink_rows_total{result="inserted"} %s' % inserted)
        return "\n".join(out)

    def total(m, result):
        return metric_sum(m.snapshot()[0], "sanzu_sink_rows_total", result=result)

    feed = []
    m = Meter()
    m.add_source("connect", lambda: feed[-1])
    # group-reset as it failed: the old process counted 520, the new one's first scrape shows 1000
    feed.append(text(1, already=520, inserted=10))
    assert total(m, "already_stored") == 520
    feed.append(text(2, already=1000, inserted=20))
    assert total(m, "already_stored") == 1520, total(m, "already_stored")
    assert total(m, "inserted") == 30 and m.restarts == {"connect": 1}
    feed.append(text(2, already=1500, inserted=25))
    assert total(m, "already_stored") == 2020 and total(m, "inserted") == 35
    # a process without the start time: a counter that vanishes and comes back higher is new
    m2 = Meter()
    m2.add_source("connect", lambda: feed[-1])
    feed.append('sanzu_sink_rows_total{result="already_stored"} 520')
    m2.snapshot()
    feed.append('sanzu_sink_rows_total{result="inserted"} 5')
    m2.snapshot()
    feed.append('sanzu_sink_rows_total{result="already_stored"} 1000\nsanzu_sink_rows_total{result="inserted"} 7')
    assert total(m2, "already_stored") == 1520 and total(m2, "inserted") == 7, m2.snapshot()
    # a failed scrape forgets nothing
    m3 = Meter()
    m3.add_source("connect", lambda: feed[-1])
    feed.append(text(3, already=100))
    m3.snapshot()
    m3.sources["connect"] = lambda: (_ for _ in ()).throw(OSError("down"))
    m3.snapshot()
    m3.sources["connect"] = lambda: feed[-1]
    feed.append(text(3, already=150))
    assert total(m3, "already_stored") == 150
    # a hold belongs to the fault it happened in; the counters go on
    feed.append(text(3, already=150) + '\nsanzu_sink_partition_blocked_seconds{partition="1",reason="visibility"} 220')
    assert summarize(*m3.snapshot())["blocked_visibility_max_s"] == 220
    feed.append(text(3, already=160) + '\nsanzu_sink_partition_blocked_seconds{partition="1",reason="visibility"} 0')
    before = m3.begin_fault()
    assert summarize(*m3.snapshot())["blocked_visibility_max_s"] == 0 and total(m3, "already_stored") == 160, before
    _selftest_toxi()
    _selftest_drain()
    print("eo_lib: selftest OK")


def _selftest_toxi():
    """Toxi.clear against a fake toxiproxy-cli: a removal that times out once (a docker exec on a loaded
    host) must not leave the reply cut in place, and a toxic that never goes must raise."""
    class FakeProxy:
        def __init__(self, stuck=False, fail_first=0):
            self.toxics = {"latency-downstream", "limit_data-downstream"}
            self.stuck, self.fail_first = stuck, fail_first

        def run(self, cmd, data=None, timeout=120):
            args = cmd[cmd.index("/toxiproxy-cli") + 1:]
            if args[0] == "inspect":
                return "".join("%s\ttype=x\tstream=downstream\n" % t for t in sorted(self.toxics)).encode()
            if args[:2] == ["toxic", "remove"]:
                if self.fail_first:
                    self.fail_first -= 1
                    raise subprocess.TimeoutExpired(cmd, timeout)
                name = args[args.index("-n") + 1]
                if name not in self.toxics:
                    raise OSError("HTTP 404: toxic not found")
                if not self.stuck:
                    self.toxics.discard(name)
                return b""
            raise AssertionError(args)

    p = FakeProxy(fail_first=1)
    t = Toxi(p.run, "net", "proj")
    t.clear()
    assert not p.toxics, "clear() returned with toxics still active: %s" % sorted(p.toxics)
    p = FakeProxy(stuck=True)
    try:
        Toxi(p.run, "net", "proj").clear(attempts=2)
    except ToxicsStuck:
        pass
    else:
        raise AssertionError("clear() returned although the toxics could not be removed")


if __name__ == "__main__" and "--selftest" in sys.argv:
    _selftest()
