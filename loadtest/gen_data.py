#!/usr/bin/env python3
"""Build the load-test fleet: enrichment data + the loader's Connect config.

Writes (all under loadtest/data/, gitignored, deterministic for a fixed --seed):
  src/exporters.csv, src/interfaces.csv, src/prefixes.csv   bench enrichment sources
  gen/                compiled with the repo's connect/data/tools builders; mounted
                      over /connect/data/gen by loadtest/compose.override.yaml
                      (geoip.* copied from connect/data/gen: the synthetic test DB)
  loader.yaml         Redpanda Connect config of the `loader` service
  fleet.json          fleet summary for loadtest/report.py (exporters, Zipf shares)

Fleet: EXPORTERS known exporters (70% IPv4 10.200.x.y, 30% IPv6 fd00:ffff::x:y),
20-50 interfaces each (names, descriptions, speeds, boundaries), ~50 own prefixes
(v4 in 10/8 and 100.64/10, v6 in fd10::/16) and 20 unknown exporters.

Traffic (per flow, generated in the loader's Bloblang):
  exporter   90% known, picked with Zipf(s=ZIPF_S) skew; 10% unknown
  ifindex    each side: 93% a known index of the exporter, 4% 0, 3% unknown
  family     70% IPv4, 30% IPv6
  addresses  45% own->public, 45% public->own, 5% own->own,
             5% private-unmatched->public (prefix miss by design)
             public v4: any public /8 (synthetic GeoIP covers them all);
             public v6: 2a00:1450::/32 (in the synthetic GeoIP DB)
Records are goflow2 `-format bin` (<varint len><flowpb.FlowMessage>), key = the
exporter address as text. They are pre-encoded here (loadtest/flowpb.py) into a pool
of LOADTEST_POOL (20000) records drawn with the mix above, time_received_ns encoded
first; the loader picks a random pool record per flow and splices in the current
time as a 9-byte varint computed once per 10 ms tick, so the length prefix stays
valid. time_flow_start_ns / time_flow_end_ns stay fixed (placeholder - 10 s / - 1 s).

Usage: loadtest/gen_data.py [--rate N] [--duration S] [--seed N] [--pool N]
       (defaults from LOADTEST_RATE / LOADTEST_DURATION / LOADTEST_LOADER_THREADS)
"""
import argparse
import base64
import csv
import ipaddress
import json
import os
import random
import shutil
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "loadtest", "data")
TOOLS = os.path.join(ROOT, "connect", "data", "tools")
EXPORTERS = 240
UNKNOWN = 20
ZIPF_S = 1.0
ZIPF_TABLE = 4096
EPOCH = 1764892800  # fixed build stamp: output is deterministic
PUB4 = [o for o in range(1, 224) if o not in (10, 100, 127, 169, 172, 192, 198, 203)]


def b64(ip):
    return base64.b64encode(ipaddress.ip_address(ip).packed).decode()


def build_fleet(rnd):
    exporters = []
    for i in range(EXPORTERS):
        if i % 10 < 7:
            addr = "10.200.%d.%d" % (i // 250, i % 250 + 1)
        else:
            addr = str(ipaddress.ip_address("fd00:ffff::%x:%x" % (i // 250, i % 250 + 1)))
        n_if = rnd.randint(20, 50)
        # realistic-ish ifindex sets: a dense low block plus some sparse high ones
        idx = sorted(set(list(range(1, n_if - 4)) + [rnd.randint(500, 600000) for _ in range(5)]))
        site = "site-%02d" % (i % 30)
        role = ["edge", "core", "border", "access"][i % 4]
        exporters.append({"address": addr, "name": "rtr-%03d" % i, "site": site,
                          "role": role, "ifindexes": idx})
    unknown = ["10.201.0.%d" % (i + 1) if i % 2 == 0 else "fd00:fffe::%x" % (i + 1)
               for i in range(UNKNOWN)]
    own4 = []  # (cidr, fixed-prefix-hex, random-bytes)
    for n in range(20):
        own4.append(("10.%d.0.0/16" % n, "0a%02x" % n, 2))
        own4.append(("10.%d.%d.0/24" % (n, 1 + n % 7), "0a%02x%02x" % (n, 1 + n % 7), 1))
    for m in range(2):
        own4.append(("100.64.%d.0/24" % m, "6440%02x" % m, 1))
    own6 = []
    for n in range(8):
        own6.append(("fd10:%x:1::/48" % n, "fd10%04x0001" % n, 10))
    return exporters, unknown, own4, own6


def write_csvs(exporters, own4, own6, rnd):
    src = os.path.join(DATA, "src")
    os.makedirs(src, exist_ok=True)
    with open(os.path.join(src, "exporters.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["address", "name", "site", "role"])
        for e in exporters:
            w.writerow([e["address"], e["name"], e["site"], e["role"]])
    with open(os.path.join(src, "interfaces.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["exporter_address", "if_index", "name", "description", "speed", "boundary"])
        for e in exporters:
            for k, ix in enumerate(e["ifindexes"]):
                speed = rnd.choice([1000000000, 10000000000, 10000000000, 100000000000])
                boundary = rnd.choice(["external", "internal", "internal", ""])
                w.writerow([e["address"], ix, "et-0/0/%d" % k,
                            "%s link %d" % (boundary or "unknown", k), speed, boundary])
    with open(os.path.join(src, "prefixes.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["prefix", "name", "site", "role", "tenant"])
        for i, (cidr, _, _) in enumerate(own4 + own6):
            w.writerow([cidr, "net-%02d" % i, "site-%02d" % (i % 30),
                        ["servers", "users", "database", "infra"][i % 4], "tenant-%d" % (i % 5)])


def compile_data():
    gen = os.path.join(DATA, "gen")
    shutil.rmtree(gen, ignore_errors=True)
    os.makedirs(gen)
    src = os.path.join(DATA, "src")
    for name in ("exporters", "interfaces", "prefixes"):
        subprocess.run([sys.executable, os.path.join(TOOLS, "build_%s.py" % name),
                        "--out", gen, "--epoch", str(EPOCH),
                        "--src", os.path.join(src, name + ".csv")], check=True, cwd=ROOT)
    repo_gen = os.path.join(ROOT, "connect", "data", "gen")
    for f in os.listdir(repo_gen):
        if f.startswith("geoip."):
            shutil.copy(os.path.join(repo_gen, f), gen)
    os.chmod(gen, 0o755)
    for f in os.listdir(gen):
        os.chmod(os.path.join(gen, f), 0o644)


def zipf_table(n):
    w = [1.0 / (r + 1) ** ZIPF_S for r in range(n)]
    tot = sum(w)
    shares = [x / tot for x in w]
    table, acc = [], 0.0
    for i, s in enumerate(shares):
        acc += s
        while len(table) < round(acc * ZIPF_TABLE):
            table.append(i)
    while len(table) < ZIPF_TABLE:
        table.append(n - 1)
    return table, shares


PLACEHOLDER_NS = 1700000000123456789  # any current-epoch ns value is a 9-byte varint
DIV = [128 ** i for i in range(9)]


def pool_flow(rnd, exporters, unknown, own4, own6, table, now_ns):
    """One flow dict (proto field names) with the traffic mix of the module docstring."""
    if rnd.random() < 0.9:
        e = exporters[table[rnd.randrange(len(table))]]
        addr, ifs = e["address"], e["ifindexes"]
    else:
        addr, ifs = rnd.choice(unknown), None

    def pick_if():
        r = rnd.random()
        if r < 0.93:  # a known index of a known exporter (any index misses for unknown ones)
            return rnd.choice(ifs) if ifs else rnd.randint(1, 50)
        return 0 if r < 0.97 else 900000 + rnd.randrange(10000)

    six = rnd.random() < 0.3

    def make(kind):
        if kind == "own":
            _, p, n = rnd.choice(own6 if six else own4)
            fixed = bytes.fromhex(p)
        elif kind == "pub":
            fixed, n = (bytes.fromhex("2a001450"), 12) if six else (bytes([rnd.choice(PUB4)]), 3)
        else:  # private, matched by no own prefix
            fixed, n = (bytes.fromhex("fd99"), 14) if six else (bytes.fromhex("ac1f"), 2)
        return fixed + bytes(rnd.randrange(256) for _ in range(n))

    d = rnd.random()
    src, dst = (("own", "pub") if d < 0.45 else ("pub", "own") if d < 0.90
                else ("own", "own") if d < 0.95 else ("priv", "pub"))
    tcp = rnd.random() < 0.75
    return addr, {
        "time_received_ns": now_ns,
        "type": "IPFIX",
        "sequence_num": 1,
        "sampling_rate": 1000,
        "sampler_address": ipaddress.ip_address(addr).packed,
        "time_flow_start_ns": now_ns - 10 * 10 ** 9,
        "time_flow_end_ns": now_ns - 10 ** 9,
        "bytes": 64 + rnd.randrange(1500000),
        "packets": 1 + rnd.randrange(1000),
        "src_addr": make(src), "dst_addr": make(dst),
        "etype": 34525 if six else 2048,
        "proto": 6 if tcp else 17,
        "src_port": 1024 + rnd.randrange(64000),
        "dst_port": rnd.choice([443, 80, 53, 8080, 22, 123, 3306, 25]),
        "in_if": pick_if(), "out_if": pick_if(),
        "tcp_flags": 24 if tcp else 0,
    }


def pool_records(rnd, exporters, unknown, own4, own6, size):
    """Pre-encoded goflow2 records split around time_received_ns.

    Each record is written with time_received_ns (field 110, tag f0 06) FIRST, so
    record = <varint len> f006 <9-byte varint ns> <rest>; the loader stores
    a = <varint len> f006 and b = <rest> (hex) and inserts the current ns.
    """
    import flowpb
    table, _ = zipf_table(len(exporters))
    tag = flowpb.varint(110 << 3)
    ph = flowpb.varint(PLACEHOLDER_NS)
    assert len(ph) == 9
    pool = []
    for _ in range(size):
        key, flow = pool_flow(rnd, exporters, unknown, own4, own6, table, PLACEHOLDER_NS)
        rec = flowpb.record(flowpb.encode(flow, first=("time_received_ns",)))
        lp = len(rec) - len(flowpb.encode(flow))
        assert rec[lp:lp + len(tag) + 9] == tag + ph, "time_received_ns not first"
        cut = lp + len(tag)
        pool.append({"k": key, "a": rec[:cut].hex(), "b": rec[cut + 9:].hex()})
    return pool


def loader_config(exporters, unknown, own4, own6, rate, duration, threads, pool_size, rnd):
    j = lambda x: json.dumps(x, separators=(",", ":"))
    pool = pool_records(rnd, exporters, unknown, own4, own6, pool_size)
    per_msg = max(1, round(rate / 100))  # flows per generate tick; tick every 10 ms
    interval_ms = 1000.0 * per_msg / rate
    count = max(1, round(rate * duration / per_msg))
    cfg = f"""# GENERATED by loadtest/gen_data.py: rate={rate}/s duration={duration}s. Do not edit.
# Each generate tick (every {interval_ms:.2f} ms) computes the varint of now() in ns once
# (@t, 9 bytes as hex) and emits {per_msg} placeholders; unarchive splits them in the
# pipeline threads and each becomes one pre-encoded goflow2 `-format bin` record from
# the pool of {len(pool)} ({{k: key, a: <varint len> f006 (field 110 tag), b: rest}}):
#   record = a + varint(now ns) + b      (time_received_ns is encoded first)
http:
  enabled: true
  address: 0.0.0.0:4195
input:
  generate:
    count: {count}
    interval: "{interval_ms:.3f}ms"
    batch_size: 1
    mapping: |
      let n = timestamp_unix_nano()
      meta t = {j(DIV)}.enumerated().map_each(e -> "%02x".format((($n / e.value).floor().int64() % 128) + (if e.index < 8 {{ 128 }} else {{ 0 }}))).join("")
      root = range(0, {per_msg})
pipeline:
  threads: {threads}
  processors:
    - unarchive:
        format: json_array
    - mapping: |
        let POOL = {j(pool)}
        let p = $POOL.index(random_int(seed: timestamp_unix_nano(), max: {len(pool) - 1}))
        meta key = $p.k
        root = ($p.a + @t + $p.b).decode("hex")
output:
  kafka_franz:
    seed_brokers: [ "kafka:9092" ]
    topic: flows-raw
    key: '${{! @key }}'
    partitioner: murmur2_hash
    max_in_flight: 32
    compression: none
metrics:
  prometheus: {{}}
logger:
  level: WARN
  format: logfmt
"""
    with open(os.path.join(DATA, "loader.yaml"), "w") as f:
        f.write(cfg)
    return per_msg, interval_ms, count, len(pool)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=int(os.environ.get("LOADTEST_RATE", "50000")))
    p.add_argument("--duration", type=int, default=int(os.environ.get("LOADTEST_DURATION", "600")))
    p.add_argument("--threads", type=int, default=int(os.environ.get("LOADTEST_LOADER_THREADS", "0") or 0))
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--pool", type=int, default=int(os.environ.get("LOADTEST_POOL", "20000")))
    a = p.parse_args()
    threads = a.threads or max(1, round(float(os.environ.get("LOADTEST_LOADER_CPUS", "1"))))
    rnd = random.Random(a.seed)
    exporters, unknown, own4, own6 = build_fleet(rnd)
    write_csvs(exporters, own4, own6, rnd)
    compile_data()
    per_msg, interval_ms, count, pool = loader_config(exporters, unknown, own4, own6, a.rate,
                                                      a.duration, threads, a.pool, rnd)
    _, shares = zipf_table(len(exporters))
    fleet = {
        "rate": a.rate, "duration": a.duration, "flows_per_tick": per_msg,
        "tick_ms": interval_ms, "ticks": count, "loader_threads": threads, "pool_records": pool,
        "known_exporters": len(exporters), "unknown_exporters": len(unknown),
        "known_exporter_share": 0.9, "zipf_s": ZIPF_S,
        "interfaces": sum(len(e["ifindexes"]) for e in exporters),
        "own_prefixes": len(own4) + len(own6),
        "top1_exporter_share": round(0.9 * shares[0], 4),
        "top10_exporter_share": round(0.9 * sum(shares[:10]), 4),
        "exporter_addresses": [e["address"] for e in exporters] + unknown,
    }
    with open(os.path.join(DATA, "fleet.json"), "w") as f:
        json.dump(fleet, f, indent=1)
    print("gen_data: %d exporters (+%d unknown), %d interfaces, %d own prefixes; "
          "loader %d flows/s x %ds (%d flows/tick every %.2f ms, %d threads)"
          % (len(exporters), len(unknown), fleet["interfaces"], fleet["own_prefixes"],
             a.rate, a.duration, per_msg, interval_ms, threads))


if __name__ == "__main__":
    main()
