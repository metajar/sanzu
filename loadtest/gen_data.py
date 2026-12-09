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

Two cardinality modes (--cardinality, env LOADTEST_CARDINALITY):
  pool (default)  the addresses, ports and AS numbers below are pre-encoded here
                  into a pool of LOADTEST_POOL (20000) records; the loader replays
                  random pool records (at most 20000 distinct values per field).
  zipf            realistic cardinality (README "Realistic cardinality (zipf mode)"):
                  src/dst addresses, ports and AS pairs are drawn per flow in the
                  loader from Zipf-like rank laws with configurable distinct counts
                  and skew; the record is assembled from a field-less template pool
                  plus the drawn fields at fixed widths.

Records are goflow2 `-format bin` (<varint len><flowpb.FlowMessage>), key = the
exporter address as text. In pool mode they are pre-encoded here (loadtest/flowpb.py)
into a pool of LOADTEST_POOL (20000) records drawn with the mix above, time_received_ns
encoded first; the loader picks a random pool record per flow and splices in the current
time as a 9-byte varint computed once per 10 ms tick, so the length prefix stays
valid. time_flow_start_ns / time_flow_end_ns stay fixed (placeholder - 10 s / - 1 s).
In zipf mode the templates carry only the non-drawn fields and their length prefix
already counts the 34 (IPv4) / 58 (IPv6) bytes the loader appends.

Usage: loadtest/gen_data.py [--rate N] [--duration S] [--seed N] [--pool N]
       [--cardinality pool|zipf] [--src-addrs N ...]
       (defaults from LOADTEST_RATE / LOADTEST_DURATION / LOADTEST_LOADER_THREADS /
       LOADTEST_CARDINALITY / LOADTEST_SRC_ADDRS / ...; see README)
"""
import argparse
import base64
import csv
import ipaddress
import json
import math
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


# ---------------------------------------------------------------------------
# Realistic cardinality (zipf mode). One rank law, in Python here and in the
# loader's Bloblang (loader_config_zipf below); see README "Realistic
# cardinality (zipf mode)" for the derivation and the exact pmf.
#
# With u uniform in [0,1), population N, skew s:
#   s != 1:  r = floor((1 + u*((N+1)**(1-s) - 1))**(1/(1-s)))
#   s == 1:  r = floor((N+1)**u)                (s = 0 is uniform)
# Its pmf is P(r=k) = F(k+1) - F(k), F(x) = (x**(1-s) - 1)/((N+1)**(1-s) - 1)
# (F(x) = ln x / ln(N+1) for s = 1): a discretised bounded Pareto, ~ C*k**-s.

COMMON_DST_PORTS = [443, 80, 53, 8080, 22, 123, 3306, 25]  # ranks 1..8 of dst_port
ZIPF_APPEND_V4 = 34   # bytes the loader appends per IPv4 flow: addresses 6+6,
                      # ports 5+5 (3-byte varints), AS 6+6 (5-byte varints)
ZIPF_APPEND_V6 = 58   # IPv6: addresses 18+18 instead of 6+6
ZIPF_PARAMS = {  # CLI flag / LOADTEST_* env name -> default
    "src_addrs": 100000, "dst_addrs": 100000,
    "src_addr_skew": 1.0, "dst_addr_skew": 1.0,
    "src_ports": 20000, "dst_ports": 500, "port_skew": 1.0,
    "as_pairs": 20000, "as_skew": 1.0,
}


def rank_constants(n, s):
    """The constants the rank law needs; the Bloblang mapping embeds the same
    values, so both compute the identical rank for the same u."""
    if s == 1:
        return {"n": n, "a1": None, "b": None}
    return {"n": n, "a1": (n + 1) ** (1 - s) - 1, "b": 1.0 / (1 - s)}


def rank_from_u(u, n, s):
    """Rank in 1..n for a uniform u in [0,1) (the law above). No clamping:
    identical arithmetic here and in Bloblang (a float boundary flip would need
    u within ~1e-16 of a rank boundary)."""
    if s == 1:
        return int(math.floor((n + 1) ** u))
    c = rank_constants(n, s)
    return int(math.floor((1 + u * c["a1"]) ** c["b"]))


def rank_pmf(n, s):
    """P(rank = k) for k in 1..n: P(k) = F(k+1) - F(k) of the law above."""
    if n <= 1:
        return [1.0]
    if s == 1:
        lg = math.log(n + 1)
        return [(math.log(k + 1) - math.log(k)) / lg for k in range(1, n + 1)]
    d = (n + 1) ** (1 - s) - 1
    return [((k + 1) ** (1 - s) - k ** (1 - s)) / d for k in range(1, n + 1)]


def e_distinct(pmf, m, share=1.0):
    """E[distinct values] after m independent draws of this pmf: sum over ranks
    of 1 - (1 - share*p_k)**m (each rank is one distinct value: rank -> value is
    injective, so the expected distinct count is the expected distinct ranks)."""
    return sum(1.0 - (1.0 - share * p) ** m for p in pmf)


def _odd(rnd, lo, hi):
    while True:
        v = rnd.randrange(lo, hi)
        if v & 1:
            return v


def _coprime(rnd, lo, hi, mod):
    while True:
        v = rnd.randrange(lo, hi)
        if math.gcd(v, mod) == 1:
            return v


def zipf_constants(seed, p):
    """Every rank -> value constant, from the seed alone (never from draw order):
    the same seed always builds the same populations. Mirrored by loader_config_zipf
    (Bloblang) and the zipf_* reference functions below (tests, cardinality_check)."""
    zc = {"seed": seed, "params": dict(p), "pub4": PUB4,
          "common_dst_ports": COMMON_DST_PORTS,
          "draw_seeds": [seed + 1, seed + 2, seed + 3, seed + 4, seed + 5]}
    for fi, field in enumerate(("src", "dst")):
        n, s = p[field + "_addrs"], p[field + "_addr_skew"]
        n4 = round(0.7 * n)
        fams = {}
        for cj, (fam, nf) in enumerate(((4, n4), (6, n - n4))):
            rnd = random.Random(seed * 16 + fi * 2 + cj)
            c = rank_constants(nf, s)
            c["s"] = s
            # class by hash of (seed, field, family, rank): h = (rank*A + C) mod 2^32
            c["ha"] = _odd(rnd, 1 << 31, 1 << 32)
            c["hc"] = rnd.randrange(1 << 32)
            # own / pub / priv with the marginal shares of the pool-mode mix:
            # src 0.50/0.45/0.05 (t2 = the pub upper bound), dst 0.50/0.50 (t2 = None:
            # dst has no private class). Thresholds on h.
            c["t2"] = 4060086220 if field == "src" else None
            if fam == 4:
                c["mo"] = _odd(rnd, 1 << 15, 1 << 16)   # own: host16 in 10.n/16
                c["mp"] = _odd(rnd, 1 << 23, 1 << 24)   # pub: host24 in a PUB4 /8
                c["mx"] = _odd(rnd, 1 << 15, 1 << 16)   # priv: host16 in 172.16/12
            else:
                c["mo"] = _odd(rnd, 1 << 24, 1 << 29)   # own: host40 in fd10:n:1::/48
                c["mp"] = _odd(rnd, 1 << 24, 1 << 29)   # pub: host40 in 2a00:1450::/32
                c["mx"] = _odd(rnd, 1 << 24, 1 << 29)   # priv: host40 in fd99::/16
            fams[str(fam)] = c
        zc[field + "_addr"] = fams
    rnd = random.Random(seed * 16 + 4)
    c = rank_constants(p["src_ports"], p["port_skew"])
    c["s"] = p["port_skew"]
    c["mp"] = _coprime(rnd, 1 << 15, 1 << 21, 64512)   # bijection into 1024..65535
    zc["src_port"] = c
    rnd = random.Random(seed * 16 + 5)
    c = rank_constants(p["dst_ports"], p["port_skew"])
    c["s"] = p["port_skew"]
    c["mp"] = _coprime(rnd, 1 << 15, 1 << 21, 64510)   # into 1024..65535 minus 2
    zc["dst_port"] = c
    rnd = random.Random(seed * 16 + 6)
    c = rank_constants(p["as_pairs"], p["as_skew"])
    c["s"] = p["as_skew"]
    c["m1"] = _coprime(rnd, 1 << 31, 1 << 32, 94967295)  # AS = 4200000000 + rank*mult
    c["m2"] = _coprime(rnd, 1 << 31, 1 << 32, 94967295)  # mod 94967295 (private range)
    zc["as_pair"] = c
    return zc


def zipf_check_spaces(p):
    """Error out if an address/port/AS space is smaller than its population."""
    for field in ("src", "dst"):
        n = p[field + "_addrs"]
        n4 = round(0.7 * n)
        if n < 2:
            sys.exit("gen_data: --%s-addrs must be at least 2" % field)
        if n4 > 2 ** 20:
            sys.exit("gen_data: %s IPv4 population %d exceeds the smallest class space, "
                     "private 172.16/12 (%d addresses): lower --%s-addrs"
                     % (field, n4, 2 ** 20, field))
        if n - n4 > 2 ** 30:
            sys.exit("gen_data: %s IPv6 population %d exceeds the computable v6 space "
                     "(2**30): lower --%s-addrs" % (field, n - n4, field))
        for k in ("src_addr_skew", "dst_addr_skew"):
            if p[k] < 0:
                sys.exit("gen_data: --%s must be >= 0 (0 = uniform)" % k.replace("_", "-"))
    if not 1 <= p["src_ports"] <= 64512:
        sys.exit("gen_data: --src-ports must be in 1..64512 (the 1024..65535 space)")
    if not 1 <= p["dst_ports"] <= 64518:
        sys.exit("gen_data: --dst-ports must be in 1..64518 (8 common + 64510 others)")
    if not 1 <= p["as_pairs"] <= 94967295:
        sys.exit("gen_data: --as-pairs must be in 1..94967295 (the private AS range)")
    if p["port_skew"] < 0 or p["as_skew"] < 0:
        sys.exit("gen_data: --port-skew / --as-skew must be >= 0 (0 = uniform)")


# Python reference of the rank -> value mappings (the Bloblang twins live in the
# generated loader.yaml; tests/loadtest_gen.py asserts both agree). Distinct ranks
# never collide: each class maps ranks injectively into a disjoint address space.

def zipf_class(c, rank):
    """(class, hash) for a rank: class own/pub/priv by hash of (seed, field,
    family, rank) with the marginal shares of the pool-mode mix."""
    h = (rank * c["ha"] + c["hc"]) % 4294967296
    if h < 2147483648:
        return "own", h
    if c["t2"] is None or h < c["t2"]:
        return "pub", h
    return "priv", h


def zipf_addr(c, fam, rank, pub4):
    """Address bytes for `rank` under family constants `c` (see README)."""
    cls, h = zipf_class(c, rank)
    j = rank - 1
    if fam == 4:
        if cls == "own":
            # 10.(j>>16).<bijection of the low 16 bits>: inside the 10.n/16 prefixes
            return (167772160 + (j >> 16) * 65536
                    + ((j & 0xFFFF) * c["mo"]) % 65536).to_bytes(4, "big")
        if cls == "pub":
            return bytes((pub4[h % len(pub4)],)) \
                + ((j * c["mp"]) % 16777216).to_bytes(3, "big")
        # private 172.16/12: 172.(16 + j>>16).<bijection>, matched by no own prefix
        return (2886729728 + (j >> 16) * 65536
                + ((j & 0xFFFF) * c["mx"]) % 65536).to_bytes(4, "big")
    if cls == "own":
        # fd10:(j%8):1::<bijection of j into 40 bits>: inside fd10:n:1::/48
        return bytes.fromhex("fd10%04x0001%010x0000000000"
                             % (j % 8, (j * c["mo"]) % 2 ** 40))
    if cls == "pub":
        return bytes.fromhex("2a001450%010x00000000000000"
                             % ((j * c["mp"]) % 2 ** 40))
    return bytes.fromhex("fd99%010x000000000000000000"
                         % ((j * c["mx"]) % 2 ** 40))


def zipf_src_port(c, rank):
    """1024 + bijection(rank) within 1024..65535."""
    return 1024 + ((rank - 1) * c["mp"]) % 64512


def zipf_dst_port(c, rank, common=COMMON_DST_PORTS):
    """Ranks 1..8 -> the common ports; then a bijection into the other ports
    (1024..65535 minus the common ones that fall in that range)."""
    if rank <= len(common):
        return common[rank - 1]
    v = ((rank - 9) * c["mp"]) % 64510
    return 1024 + v + (2 if v >= 7055 else 1 if v >= 2282 else 0)


def zipf_as_pair(c, rank):
    """(src_as, dst_as) for a pair rank: both in the 32-bit private range
    4200000000+ (non-zero, so the GeoIP processor keeps them), distinct pairs."""
    return (4200000000 + (rank * c["m1"]) % 94967295,
            4200000000 + (rank * c["m2"]) % 94967295)


def e_distinct_zipf(zc, q4, m):
    """E[distinct] of every field for m flows (q4 = IPv4 share of the templates)."""
    f = zc
    exp = {}
    for k in ("src_addr", "dst_addr"):
        exp[k] = (e_distinct(rank_pmf(f[k]["4"]["n"], f[k]["4"]["s"]), m, q4)
                  + e_distinct(rank_pmf(f[k]["6"]["n"], f[k]["6"]["s"]), m, 1.0 - q4))
    for k in ("src_port", "dst_port", "as_pair"):
        exp[k] = e_distinct(rank_pmf(f[k]["n"], f[k]["s"]), m)
    return exp


PLACEHOLDER_NS = 1700000000123456789  # any current-epoch ns value is a 9-byte varint
DIV = [128 ** i for i in range(9)]


def pool_flow(rnd, exporters, unknown, own4, own6, table, now_ns, drawn=True):
    """One flow dict (proto field names) with the traffic mix of the module docstring.

    drawn=False (zipf mode) drops the cardinality-drawn fields (addresses, ports):
    the loader appends them per flow. The mix draws (class d, tcp) are consumed
    either way, so pool-mode output stays byte-identical and the zipf templates
    reuse the same rnd stream as pool records."""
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
    flow = {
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
    if not drawn:
        for k in ("src_addr", "dst_addr", "src_port", "dst_port"):
            del flow[k]
    return addr, flow


def pool_records(rnd, exporters, unknown, own4, own6, size, drawn=True):
    """Pre-encoded goflow2 records split around time_received_ns.

    Each record is written with time_received_ns (field 110, tag f0 06) FIRST, so
    record = <varint len> f006 <9-byte varint ns> <rest>; the loader stores
    a = <varint len> f006 and b = <rest> (hex) and inserts the current ns.
    drawn=False (zipf mode): the record keeps the template fields only and its
    length prefix already counts the fields the loader appends at fixed widths
    (ZIPF_APPEND_V4/6); the entry also carries f (address family 4/6).
    """
    import flowpb
    table, _ = zipf_table(len(exporters))
    tag = flowpb.varint(110 << 3)
    ph = flowpb.varint(PLACEHOLDER_NS)
    assert len(ph) == 9
    pool = []
    for _ in range(size):
        key, flow = pool_flow(rnd, exporters, unknown, own4, own6, table,
                              PLACEHOLDER_NS, drawn)
        six = flow["etype"] == 34525
        extra = 0 if drawn else (ZIPF_APPEND_V6 if six else ZIPF_APPEND_V4)
        rec = flowpb.record(flowpb.encode(flow, first=("time_received_ns",)), extra)
        lp = len(rec) - len(flowpb.encode(flow))
        assert rec[lp:lp + len(tag) + 9] == tag + ph, "time_received_ns not first"
        cut = lp + len(tag)
        entry = {"k": key, "a": rec[:cut].hex(), "b": rec[cut + 9:].hex()}
        if not drawn:
            entry["f"] = 6 if six else 4
        pool.append(entry)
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


def _rk(u, c):
    """Bloblang expression: the rank of uniform `u` under constants `c` (same
    formula as rank_from_u; the constants are embedded as literals)."""
    if c["a1"] is None:
        return "(%d + 1).pow(%s).floor()" % (c["n"], u)
    return "(1 + %s * %r).pow(%r).floor()" % (u, c["a1"], c["b"])


def _addr4(tag, jr, hr, c, npub4):
    """Bloblang: hex of one IPv4 address field (tag + 04 + 8 hex chars)."""
    own = f'{tag}04" + "%08x".format(167772160 + (${jr} / 65536).floor() * 65536 + ((${jr} % 65536) * {c["mo"]}) % 65536)'
    pub = f'{tag}04" + "%08x".format($PUB4.index(${hr} % {npub4}) * 16777216 + (${jr} * {c["mp"]}) % 16777216)'
    priv = f'{tag}04" + "%08x".format(2886729728 + (${jr} / 65536).floor() * 65536 + ((${jr} % 65536) * {c["mx"]}) % 65536)'
    if c["t2"] is None:  # dst: own 0.50, pub 0.50, no private class
        return f'''if ${hr} < 2147483648 {{ {own} }} else {{ {pub} }}'''
    return f'''if ${hr} < 2147483648 {{ {own} }} else if ${hr} < {c["t2"]} {{ {pub} }} else {{ {priv} }}'''


def _addr6(tag, jr, hr, c):
    """Bloblang: hex of one IPv6 address field (tag + 10 + 32 hex chars)."""
    own = (f'{tag}10" + "fd10" + "%04x".format(${jr} % 8) + "0001" '
           f'+ "%010x".format((${jr} * {c["mo"]}) % 1099511627776) + "0000000000"')
    pub = (f'{tag}10" + "2a001450" + "%010x".format((${jr} * {c["mp"]}) % 1099511627776) '
           f'+ "00000000000000"')
    priv = (f'{tag}10" + "fd99" + "%010x".format((${jr} * {c["mx"]}) % 1099511627776) '
            f'+ "000000000000000000"')
    if c["t2"] is None:  # dst: own 0.50, pub 0.50, no private class
        return f'''if ${hr} < 2147483648 {{ {own} }} else {{ {pub} }}'''
    return f'''if ${hr} < 2147483648 {{ {own} }} else if ${hr} < {c["t2"]} {{ {pub} }} else {{ {priv} }}'''


def _v3hex(p):
    """Bloblang: 3-byte padded varint of port expr `$p`, as 6 hex chars.
    The hex string's bytes ARE the varint bytes in order (b0, b1, b2), each with
    the continuation bit except the last, so pack N = b0*65536 + b1*256 + b2."""
    return (f'"%06x".format(((${p} % 128) + 128) * 65536 '
            f'+ (((${p} / 128).floor() % 128) + 128) * 256 + (${p} / 16384).floor() % 128)')


def _v5hex(a):
    """Bloblang: 5-byte padded varint of AS expr `$a`, as 10 hex chars
    (the hex bytes are the varint bytes b0..b4 in order: N = b0*2^32 + ... + b4)."""
    return (f'"%010x".format(((${a} % 128) + 128) * 4294967296 '
            f'+ (((${a} / 128).floor() % 128) + 128) * 16777216 '
            f'+ (((${a} / 16384).floor() % 128) + 128) * 65536 '
            f'+ (((${a} / 2097152).floor() % 128) + 128) * 256 + (${a} / 268435456).floor() % 128)')


def loader_config_zipf(zc, rate, duration, threads, pool_size, rnd,
                       exporters, unknown, own4, own6):
    """Write loader.yaml for zipf mode: the template pool (no drawn fields) plus
    the per-flow Bloblang that draws the ranks, maps them to values and appends
    them at fixed widths, so each template's length prefix stays valid."""
    j = lambda x: json.dumps(x, separators=(",", ":"))
    pool = pool_records(rnd, exporters, unknown, own4, own6, pool_size, drawn=False)
    per_msg = max(1, round(rate / 100))  # flows per generate tick; tick every 10 ms
    interval_ms = 1000.0 * per_msg / rate
    count = max(1, round(rate * duration / per_msg))
    s4, s6 = zc["src_addr"]["4"], zc["src_addr"]["6"]
    d4, d6 = zc["dst_addr"]["4"], zc["dst_addr"]["6"]
    sp, dp, ap = zc["src_port"], zc["dst_port"], zc["as_pair"]
    npub4 = len(PUB4)
    sd = zc["draw_seeds"]

    lines = [
        "let POOL = " + j(pool),
        "let p = $POOL.index(random_int(seed: timestamp_unix_nano(), max: %d))" % (len(pool) - 1),
        "meta key = $p.k",
        "let PUB4 = " + j(PUB4),
        "let CP = " + j(COMMON_DST_PORTS),
        "# uniforms drawn per flow by the single-threaded generate input (seeded)",
        "let us = this.sa / 4294967296.0",
        "let ud = this.da / 4294967296.0",
        "let uq = this.sp / 4294967296.0",
        "let ur = this.dp / 4294967296.0",
        "let ua = this.ap / 4294967296.0",
        "# ranks: the Zipf-like law of the README, within the template's family",
        "let rs = if $p.f == 4 { %s } else { %s }" % (_rk("$us", s4), _rk("$us", s6)),
        "let rd = if $p.f == 4 { %s } else { %s }" % (_rk("$ud", d4), _rk("$ud", d6)),
        "let rq = " + _rk("$uq", sp),
        "let rr = " + _rk("$ur", dp),
        "let ra = " + _rk("$ua", ap),
        "let js = $rs - 1",
        "let jd = $rd - 1",
        "# class by hash of (seed, field, family, rank); address = bijection of the rank",
        "let hs = if $p.f == 4 { ($rs * %d + %d) %% 4294967296 } else { ($rs * %d + %d) %% 4294967296 }"
        % (s4["ha"], s4["hc"], s6["ha"], s6["hc"]),
        "let hd = if $p.f == 4 { ($rd * %d + %d) %% 4294967296 } else { ($rd * %d + %d) %% 4294967296 }"
        % (d4["ha"], d4["hc"], d6["ha"], d6["hc"]),
        "let sa = if $p.f == 4 { %s } else { %s }" % (_addr4('"32', "js", "hs", s4, npub4),
                                                    _addr6('"32', "js", "hs", s6)),
        "let da = if $p.f == 4 { %s } else { %s }" % (_addr4('"3a', "jd", "hd", d4, npub4),
                                                    _addr6('"3a', "jd", "hd", d6)),
        "# ports and AS: bijections of the ranks (see README)",
        "let sp = 1024 + (($rq - 1) * %d) %% 64512" % sp["mp"],
        "let vd = if $rr <= 8 { 0 } else { (($rr - 9) * %d) %% 64510 }" % dp["mp"],
        "let dp = if $rr <= 8 { $CP.index($rr - 1) } else { 1024 + $vd + (if $vd >= 7055 { 2 } else if $vd >= 2282 { 1 } else { 0 }) }",
        "let sas = 4200000000 + ($ra * %d) %% 94967295" % ap["m1"],
        "let das = 4200000000 + ($ra * %d) %% 94967295" % ap["m2"],
        "# padded (non-minimal) varints: fixed widths keep the length prefix valid",
        "let sph = " + _v3hex("sp"),
        "let dph = " + _v3hex("dp"),
        "let sah = " + _v5hex("sas"),
        "let dah = " + _v5hex("das"),
        "root = ($p.a + @t + $p.b + $sa + $da + \"a801\" + $sph + \"b001\" + $dph + \"70\" + $sah + \"78\" + $dah).decode(\"hex\")",
    ]
    mapping = "\n".join(" " * 8 + ln for ln in lines)
    gen_mapping = (" " * 6 + 'let n = timestamp_unix_nano()\n'
                   + " " * 6 + 'meta t = %s.enumerated().map_each(e -> "%%02x".format((($n / e.value).floor().int64() %% 128) + (if e.index < 8 { 128 } else { 0 }))).join("")\n' % j(DIV)
                   + " " * 6 + f'root = range(0, {per_msg}).map_each(i -> {{"sa": random_int(seed: {sd[0]}, min: 0, max: 4294967295), "da": random_int(seed: {sd[1]}, min: 0, max: 4294967295), "sp": random_int(seed: {sd[2]}, min: 0, max: 4294967295), "dp": random_int(seed: {sd[3]}, min: 0, max: 4294967295), "ap": random_int(seed: {sd[4]}, min: 0, max: 4294967295)}})')
    cfg = f"""# GENERATED by loadtest/gen_data.py (cardinality=zipf): rate={rate}/s duration={duration}s. Do not edit.
# Realistic cardinality: the pool below carries the template fields (exporter,
# ifindex, family f, bytes, packets, proto, flags, times) WITHOUT addresses, ports
# and AS; per flow the pipeline draws the ranks (the uniforms come from the seeded,
# single-threaded generate input, so two pipeline threads never repeat a sequence),
# maps them to values and appends them at FIXED widths (addresses 4/16 bytes by
# family, ports as 3-byte and AS as 5-byte padded varints), so the length prefix
# each template already carries stays valid: record = a + varint(now ns) + b + drawn.
http:
  enabled: true
  address: 0.0.0.0:4195
input:
  generate:
    count: {count}
    interval: "{interval_ms:.3f}ms"
    batch_size: 1
    mapping: |
{gen_mapping}
pipeline:
  threads: {threads}
  processors:
    - unarchive:
        format: json_array
    - mapping: |
{mapping}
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
    return per_msg, interval_ms, count, pool


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=int(os.environ.get("LOADTEST_RATE", "50000")))
    p.add_argument("--duration", type=int, default=int(os.environ.get("LOADTEST_DURATION", "600")))
    p.add_argument("--threads", type=int, default=int(os.environ.get("LOADTEST_LOADER_THREADS", "0") or 0))
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--pool", type=int, default=int(os.environ.get("LOADTEST_POOL", "20000")))
    p.add_argument("--cardinality", default=os.environ.get("LOADTEST_CARDINALITY", "pool"),
                   choices=("pool", "zipf"),
                   help="pool: replay pre-encoded records (<= pool distinct values); "
                        "zipf: draw addresses, ports and AS pairs per flow (README)")
    for k, d in ZIPF_PARAMS.items():
        p.add_argument("--" + k.replace("_", "-"), type=type(d),
                       default=type(d)(os.environ.get("LOADTEST_" + k.upper(), str(d))),
                       help="zipf mode only (LOADTEST_%s; default %s)" % (k.upper(), d))
    a = p.parse_args()
    threads = a.threads or max(1, round(float(os.environ.get("LOADTEST_LOADER_CPUS", "1"))))
    params = {k: getattr(a, k) for k in ZIPF_PARAMS}
    if a.cardinality == "zipf":
        zipf_check_spaces(params)
    rnd = random.Random(a.seed)
    exporters, unknown, own4, own6 = build_fleet(rnd)
    write_csvs(exporters, own4, own6, rnd)
    compile_data()
    if a.cardinality == "zipf":
        zc = zipf_constants(a.seed, params)
        per_msg, interval_ms, count, pool = loader_config_zipf(
            zc, a.rate, a.duration, threads, a.pool, rnd, exporters, unknown, own4, own6)
    else:
        zc = None
        per_msg, interval_ms, count, pool = loader_config(exporters, unknown, own4, own6, a.rate,
                                                          a.duration, threads, a.pool, rnd)
    _, shares = zipf_table(len(exporters))
    fleet = {
        "rate": a.rate, "duration": a.duration, "flows_per_tick": per_msg,
        "tick_ms": interval_ms, "ticks": count, "loader_threads": threads,
        "pool_records": pool if zc is None else len(pool),
        "known_exporters": len(exporters), "unknown_exporters": len(unknown),
        "known_exporter_share": 0.9, "zipf_s": ZIPF_S,
        "interfaces": sum(len(e["ifindexes"]) for e in exporters),
        "own_prefixes": len(own4) + len(own6),
        "top1_exporter_share": round(0.9 * shares[0], 4),
        "top10_exporter_share": round(0.9 * sum(shares[:10]), 4),
        "exporter_addresses": [e["address"] for e in exporters] + unknown,
    }
    print("gen_data: %d exporters (+%d unknown), %d interfaces, %d own prefixes; "
          "loader %d flows/s x %ds (%d flows/tick every %.2f ms, %d threads)"
          % (len(exporters), len(unknown), fleet["interfaces"], fleet["own_prefixes"],
             a.rate, a.duration, per_msg, interval_ms, threads))
    if zc is not None:
        # actual family mix of the generated template pool (each flow picks a
        # uniform random template, so this is the exact family share of the run)
        q4 = sum(1 for e in pool if e["f"] == 4) / len(pool)
        m_hour = a.rate * 3600
        m_run = a.rate * min(a.duration, 3600)
        fleet["cardinality"] = "zipf"
        fleet["zipf"] = {
            "seed": a.seed, "params": params, "family_v4_share": q4,
            "fields": zc, "m_per_hour": m_hour, "m_per_run": m_run,
            "e_distinct": {
                "per_hour": e_distinct_zipf(zc, q4, m_hour),
                "per_run": e_distinct_zipf(zc, q4, m_run),
            },
        }
        f = fleet["zipf"]["fields"]
        print("gen_data: zipf cardinality: src/dst addrs %d/%d (v4 %d + v6 %d, s=%s/%s), "
              "src ports %d, dst ports %d (s=%s), AS pairs %d (s=%s)"
              % (params["src_addrs"], params["dst_addrs"], round(0.7 * params["src_addrs"]),
                 params["src_addrs"] - round(0.7 * params["src_addrs"]),
                 params["src_addr_skew"], params["dst_addr_skew"], params["src_ports"],
                 params["dst_ports"], params["port_skew"], params["as_pairs"], params["as_skew"]))
        for label, m in (("hour", m_hour), ("run", m_run)):
            ed = fleet["zipf"]["e_distinct"]["per_" + label]
            print("gen_data: E[distinct] per %s (M=%d): src_addr %.0f, dst_addr %.0f, "
                  "src_port %.0f, dst_port %.0f, as_pairs %.0f"
                  % (label, m, ed["src_addr"], ed["dst_addr"], ed["src_port"],
                     ed["dst_port"], ed["as_pair"]))
    with open(os.path.join(DATA, "fleet.json"), "w") as f:
        json.dump(fleet, f, indent=1)


if __name__ == "__main__":
    main()
