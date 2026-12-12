#!/usr/bin/env python3
"""NetFlow v9 / IPFIX UDP load sender for the Sanzu collector (goflow2), one pod = one exporter.

Sends RATE flows/s to TARGET:PORT, RECORDS flow records per datagram (default 28: v9 1,088 B,
IPFIX 1,308 B, under 1,400 B), until DURATION seconds have passed (0 = until SIGTERM). Stdlib only;
the encoders are generator/flowgen.py's (the Docker demo's sender): the population, the data and
template sets are built with them at start, then packets are assembled from pre-encoded records.

Flow population (stable, deterministic): POPULATION distinct flows drawn by flowgen.rand_flow /
data_record from random.Random(SEED): source and destination in flowgen's internet and own-network
ranges (198.51.100.0/24, 203.0.113.0/24, 8.8.0.0/16 <-> 192.0.2.0/25, 10.0.0.0/24, 10.0.1.0/24,
10.20.0.0/22), 8 service mixes, ifIndex 1/2, fixed packets/bytes per flow. Every pod uses the same
population, starting at an offset of POD_INDEX x POPULATION / 16 and walking it in order, so the
addresses repeat every POPULATION flows. Only the flow's first/last-switched times change: they are
set per datagram (8 fixed durations, 0-10 s, ending 0-1 s ago) so they are always current.

Formats: FORMAT=mixed (default; alternate datagrams of NetFlow v9 and IPFIX, two sockets = two source
ports), netflow9, ipfix. Templates (data template, options template, options data with
samplingInterval=SAMPLING) go in a datagram of their own at start and every TEMPLATE_INTERVAL
seconds (default 10; PRD C6 wants <= 60); those datagrams carry no flows and are not counted as
flows. Sequence numbers follow flowgen (v9: datagrams sent; IPFIX: data records sent before).

Pacing: ticks every TICK seconds (0.01). At each tick the flows allowed so far are RATE x elapsed;
the sender sends full datagrams until it has caught up (so a late tick sends a bigger burst). A
backlog over MAX_CATCHUP seconds of traffic is forgiven, not sent (counted as `behind`), so a stall
does not become a flood. Sent counts only datagrams sendto() accepted. RATE=0: no pacing, as fast
as possible (to measure the sender's ceiling).

goflow2 takes the exporter (sampler_address) from the UDP source address: each pod is one exporter,
named by its pod IP.

Output: every REPORT seconds (10) one line on stdout (interval flows/s and datagrams/s, totals, CPU),
and at the end `final:` with the total sent. Plain-text counters on http://0.0.0.0:METRICS_PORT/metrics
(0 = off) for measure.sh. Exit 0 at DURATION or SIGTERM.

Env: TARGET (goflow2) PORT (2055) RATE (5000) RECORDS (28, 1-30) FORMAT (mixed) POPULATION (100000)
SEED (1) POD_INDEX (JOB_COMPLETION_INDEX or 0) SAMPLING (100) TEMPLATE_INTERVAL (10) TICK (0.01)
MAX_CATCHUP (2) DURATION (0) REPORT (10) METRICS_PORT (9102) SNDBUF (4194304).
`--selftest` encodes, checks and paces against a loopback socket; nothing leaves the host.
"""
import os
import random
import signal
import socket
import struct
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

_here = os.path.dirname(os.path.abspath(__file__))
for _d in (_here, os.path.join(_here, "..", "..", "..", "generator")):
    if os.path.exists(os.path.join(_d, "flowgen.py")):
        sys.path.insert(0, _d)
        break
import flowgen  # noqa: E402  (generator/flowgen.py: the Docker demo's encoders)

# (end ms ago, duration ms) of the 8 time variants a record can take
TIMES = [(0, 0), (120, 300), (250, 1000), (400, 2500), (550, 5000), (700, 7500), (850, 9000), (990, 10000)]
V9, IPFIX = "netflow9", "ipfix"
MAX_RECORDS = 30  # IPFIX: 16 + 4 + 30 x 46 = 1,400 B


def env(name, default, cast=str):
    v = os.environ.get(name)
    return default if v in (None, "") else cast(v)


class Format:
    """One exporter: socket, sequence counters, and the pool of pre-encoded datagrams."""

    def __init__(self, kind, population, n, sampling, domain=flowgen.DOMAIN_ID):
        self.kind, self.n, self.sampling, self.domain = kind, n, sampling, domain
        self.time_len = 8 if kind == V9 else 16
        fmt = "II" if kind == V9 else "QQ"
        rng = random.Random(population[1])  # same seed -> same flows in both formats
        recs = []
        for _ in range(population[0]):
            r = flowgen.data_record(rng, 0, 0, fmt)
            recs.append(r[: -self.time_len])  # drop the zero times: they are filled per datagram
        self.rec_len = len(recs[0]) + self.time_len
        body = n * self.rec_len
        self.pad = (-body) % 4
        self.set_hdr = struct.pack("!HH", flowgen.DATA_TEMPLATE_ID, 4 + body + self.pad)
        self.msg_len = (20 if kind == V9 else 16) + 4 + body + self.pad
        # pool: floor(population / n) datagrams of n consecutive flows; each a reusable list
        # [header, set header, rec0, time, rec1, time, ..., pad] joined at send time
        self.pool = []
        for p in range(len(recs) // n):
            parts = [b"", self.set_hdr]
            tidx = []
            for j in range(n):
                i = p * n + j
                parts += [recs[i], b""]
                tidx.append((i * 5 + i // 7) % len(TIMES))
            parts.append(b"\0" * self.pad)
            self.pool.append((parts, tidx))
        self.cursor = 0
        self.seq = 0             # v9: datagrams sent; IPFIX: data records sent
        self.last_templates = None
        self.sock = None
        self.variants = []

    def set_cursor(self, offset):
        self.cursor = offset % len(self.pool)

    def tick_times(self, now_wall, uptime_ms):
        """The 8 time blobs of this tick (end/start of a record), shared by its datagrams."""
        if self.kind == V9:
            u = V9_BOOT + uptime_ms
            self.variants = [struct.pack("!II", (u - e - d) & 0xFFFFFFFF, (u - e) & 0xFFFFFFFF) for e, d in TIMES]
        else:
            ms = int(now_wall * 1000)
            self.variants = [struct.pack("!QQ", ms - e - d, ms - e) for e, d in TIMES]

    def template_datagram(self, now_wall, uptime_ms):
        if self.kind == V9:
            sets = flowgen.v9_template_sets(self.sampling)
            self.seq += 1
            return struct.pack("!HHIIII", 9, 3, (V9_BOOT + uptime_ms) & 0xFFFFFFFF, int(now_wall),
                               self.seq & 0xFFFFFFFF, self.domain) + sets
        sets = flowgen.ipfix_template_sets(self.sampling)
        d = struct.pack("!HHIII", 10, 16 + len(sets), int(now_wall), self.seq & 0xFFFFFFFF, self.domain) + sets
        self.seq += 1  # the options data record
        return d

    def data_datagram(self, now_wall, uptime_ms):
        parts, tidx = self.pool[self.cursor]
        self.cursor = (self.cursor + 1) % len(self.pool)
        parts[3::2] = [self.variants[i] for i in tidx]
        if self.kind == V9:
            self.seq += 1
            parts[0] = struct.pack("!HHIIII", 9, self.n, (V9_BOOT + uptime_ms) & 0xFFFFFFFF, int(now_wall),
                                   self.seq & 0xFFFFFFFF, self.domain)
        else:
            parts[0] = struct.pack("!HHIII", 10, self.msg_len, int(now_wall), self.seq & 0xFFFFFFFF, self.domain)
            self.seq += self.n
        return b"".join(parts)


V9_BOOT = flowgen.V9_BOOT_MS


class Counters:
    def __init__(self):
        self.flows = self.packets = self.templates = self.errors = self.behind = 0
        self.start = time.time()
        self.target_rate = 0
        self.running = 1


class Handler(BaseHTTPRequestHandler):
    counters = None

    def do_GET(self):  # noqa: N802
        c = self.counters
        body = (
            "# TYPE sanzu_udpgen_flows_sent_total counter\nsanzu_udpgen_flows_sent_total %d\n"
            "# TYPE sanzu_udpgen_packets_sent_total counter\nsanzu_udpgen_packets_sent_total %d\n"
            "# TYPE sanzu_udpgen_template_packets_sent_total counter\nsanzu_udpgen_template_packets_sent_total %d\n"
            "# TYPE sanzu_udpgen_send_errors_total counter\nsanzu_udpgen_send_errors_total %d\n"
            "# TYPE sanzu_udpgen_flows_behind_total counter\nsanzu_udpgen_flows_behind_total %d\n"
            "# TYPE sanzu_udpgen_target_flows_per_second gauge\nsanzu_udpgen_target_flows_per_second %d\n"
            "# TYPE sanzu_udpgen_cpu_seconds_total counter\nsanzu_udpgen_cpu_seconds_total %.3f\n"
            "# TYPE sanzu_udpgen_running gauge\nsanzu_udpgen_running %d\n"
        ) % (c.flows, c.packets, c.templates, c.errors, c.behind, c.target_rate, time.process_time(), c.running)
        data = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):  # no access log on stdout
        pass


def build_formats(kind, population, n, sampling, pod_index):
    kinds = [V9, IPFIX] if kind == "mixed" else [kind]
    fmts = [Format(k, population, n, sampling) for k in kinds]
    for f in fmts:
        f.set_cursor(pod_index * (len(f.pool) // 16 or 1))
    return fmts


def run(sinks, rate, n, fmts, tick, max_catchup, duration, report, template_interval, c, out=sys.stdout, stop=None):
    """sinks: callable(fmt_index) -> sendto function. Returns when duration is over or stop is set."""
    t0 = time.monotonic()
    cpu0 = time.process_time()   # the pool build before this is start-up, not sending
    wall0 = time.time()
    c.start, c.target_rate = wall0, rate
    nxt = t0
    rep_next, rep_last = t0 + report, (t0, 0, 0, cpu0)
    sent_fmt = 0
    cap = rate * max_catchup
    while True:
        now = time.monotonic()
        el = now - t0
        if (stop and stop.is_set()) or (duration and el >= duration):
            break
        wall = wall0 + el
        up = int(el * 1000)
        for f in fmts:
            if f.last_templates is None or now - f.last_templates >= template_interval:
                try:
                    sinks(fmts.index(f))(f.template_datagram(wall, up))
                    c.templates += 1
                    f.last_templates = now
                except OSError:
                    c.errors += 1
        if rate:
            deficit = int(rate * el) - c.behind - c.flows
            if deficit > cap:
                c.behind += deficit - int(cap)
                deficit = int(cap)
            budget = deficit // n
        else:
            budget = 64  # unpaced: a burst of datagrams per loop
        if budget > 0:
            for f in fmts:     # the 8 time blobs of this tick, only when there is something to send
                f.tick_times(wall, up)
        while budget > 0:
            f = fmts[sent_fmt % len(fmts)]
            try:
                sinks(sent_fmt % len(fmts))(f.data_datagram(wall, up))
            except OSError:
                c.errors += 1
                break
            sent_fmt += 1
            c.flows += n
            c.packets += 1
            budget -= 1
        if report and now >= rep_next:
            lt, lf, lp, lc = rep_last
            dt = now - lt
            cpu = time.process_time()
            out.write("sender t=%ds interval: %.0f flows/s %.0f pkts/s | total: %d flows %d pkts (%d template pkts) "
                      "errors=%d behind=%d cpu=%.0f%%\n" % (
                          round(now - t0), (c.flows - lf) / dt, (c.packets - lp) / dt, c.flows, c.packets, c.templates,
                          c.errors, c.behind, 100 * (cpu - lc) / dt))
            out.flush()
            rep_last, rep_next = (now, c.flows, c.packets, cpu), rep_next + report
        if rate:
            nxt += tick
            slack = nxt - time.monotonic()
            if slack > 0:
                time.sleep(slack)
            elif slack < -max_catchup:
                nxt = time.monotonic()  # badly late: do not spin through missed ticks
    el = time.monotonic() - t0
    cpu_s = time.process_time() - cpu0
    c.running = 0
    out.write("sender final: sent %d flows in %d packets over %.1fs = %.0f flows/s, %.0f pkts/s; errors=%d behind=%d "
              "sending cpu=%.2fs (%.0f flows per cpu-second)\n" % (
                  c.flows, c.packets, el, c.flows / max(el, 1e-9), c.packets / max(el, 1e-9), c.errors, c.behind,
                  cpu_s, c.flows / max(cpu_s, 1e-9)))
    out.flush()


def main():
    if "--selftest" in sys.argv:
        return selftest()
    target = env("TARGET", "goflow2")
    port = env("PORT", 2055, int)
    rate = env("RATE", 5000, int)
    n = env("RECORDS", 28, int)
    kind = env("FORMAT", "mixed")
    if not 1 <= n <= MAX_RECORDS or kind not in ("mixed", V9, IPFIX) or rate < 0:
        sys.exit("sender: RECORDS must be 1-%d, FORMAT mixed|netflow9|ipfix, RATE >= 0" % MAX_RECORDS)
    population = (env("POPULATION", 100000, int), env("SEED", 1, int))
    idx = env("POD_INDEX", env("JOB_COMPLETION_INDEX", 0, int), int)
    fmts = build_formats(kind, population, n, env("SAMPLING", 100, int), idx)
    c = Counters()
    mport = env("METRICS_PORT", 9102, int)
    if mport:
        Handler.counters = c
        srv = HTTPServer(("0.0.0.0", mport), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
    addr = (socket.gethostbyname(target), port)
    socks = []
    for _ in fmts:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, env("SNDBUF", 4194304, int))
        socks.append(s)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *a: stop.set())
    signal.signal(signal.SIGINT, lambda *a: stop.set())
    print("sender: pod %d: %s -> %s:%d (%s), %d flows/s, %d records/datagram, population %d (seed %d), "
          "%d pooled datagrams per format" % (idx, kind, target, port, addr[0], rate, n, population[0], population[1],
                                              len(fmts[0].pool)), flush=True)
    run(lambda i: (lambda d: socks[i].sendto(d, addr)), rate, n, fmts, env("TICK", 0.01, float), env("MAX_CATCHUP", 2, float),
        env("DURATION", 0, float), env("REPORT", 10, float), env("TEMPLATE_INTERVAL", 10, float), c, stop=stop)


# ---------------------------------------------------------------------------------------------
def check(cond, what):
    if not cond:
        sys.exit("sender selftest: " + what)


def selftest():
    n = 28
    for kind in (V9, IPFIX):
        f = Format(kind, (3000, 7), n, 100)
        check(len(f.pool) == 3000 // n, kind + " pool size")
        f.tick_times(1_700_000_000.5, 5000)
        t = f.template_datagram(1_700_000_000.5, 5000)
        if kind == V9:
            ver, cnt, up, secs, seq, dom = struct.unpack_from("!HHIIII", t)
            check((ver, cnt, dom) == (9, 3, flowgen.DOMAIN_ID), "v9 template header")
            sets = flowgen.split_sets(t[20:])
            check([s[0] for s in sets] == [0, 1, flowgen.OPTIONS_TEMPLATE_ID], "v9 template set ids")
        else:
            ver, ln, secs, seq, dom = struct.unpack_from("!HHIII", t)
            check((ver, ln, dom) == (10, len(t), flowgen.DOMAIN_ID), "ipfix template header")
            sets = flowgen.split_sets(t[16:])
            check([s[0] for s in sets] == [2, 3, flowgen.OPTIONS_TEMPLATE_ID], "ipfix template set ids")
        seq0 = f.seq
        prev = None
        for _ in range(len(f.pool) + 2):  # wraps the pool once
            d = f.data_datagram(1_700_000_000.5, 5000)
            check(len(d) <= 1400 and len(d) == f.msg_len, kind + " datagram size %d" % len(d))
            if kind == V9:
                ver, cnt, up, secs, seq, dom = struct.unpack_from("!HHIIII", d)
                check((ver, cnt) == (9, n) and (prev is None or seq == prev + 1), "v9 header/seq")
                body = d[20:]
                fields, ts_max = flowgen.V9_FIELDS, up
            else:
                ver, ln, secs, seq, dom = struct.unpack_from("!HHIII", d)
                check((ver, ln) == (10, len(d)) and (prev is None or seq == prev + n), "ipfix header/seq")
                body = d[16:]
                fields, ts_max = flowgen.IPFIX_FIELDS, 1_700_000_000_500
            prev = seq
            sets = flowgen.split_sets(body)
            check(len(sets) == 1 and sets[0][0] == flowgen.DATA_TEMPLATE_ID, "data set")
            flowgen.check_records(sets[0][1], fields, n, ts_max)
        check(f.seq - seq0 == (len(f.pool) + 2) * (1 if kind == V9 else n), kind + " sequence")
    # same flows in both formats, deterministic across runs
    a, b = Format(V9, (500, 3), n, 1), Format(V9, (500, 3), n, 1)
    check(a.pool[0][0][2] == b.pool[0][0][2] and a.pool[5][0][8] == b.pool[5][0][8], "population not deterministic")
    # pacing against a loopback sink: 2,000 flows/s for 3 s, mixed formats
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
    rx.settimeout(0.5)
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    fmts = build_formats("mixed", (5000, 1), n, 100, 2)
    c = Counters()

    class Sink:
        def write(self, s):
            self.s = getattr(self, "s", "") + s

        def flush(self):
            pass
    out = Sink()
    run(lambda i: (lambda d: tx.sendto(d, rx.getsockname())), 2000, n, fmts, 0.01, 2, 3, 1, 10, c, out=out)
    got = flows = templ = 0
    try:
        while True:
            d = rx.recv(2048)
            got += 1
            if len(d) < 200:
                templ += 1
    except socket.timeout:
        pass
    flows = (got - templ) * n
    check(abs(c.flows - 6000) <= 2 * n and c.behind == 0, "paced %d flows, wanted 6000 (behind %d)" % (c.flows, c.behind))
    check(flows == c.flows and templ == c.templates == 2, "loopback received %d flows, %d template datagrams" % (flows, templ))
    check("final: sent %d flows" % c.flows in out.s and out.s.count("interval:") >= 2, "report lines")
    print("sender selftest ok")


if __name__ == "__main__":
    main()
