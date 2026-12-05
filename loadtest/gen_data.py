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
exporter address as text, fresh time_received_ns.

Usage: loadtest/gen_data.py [--rate N] [--duration S] [--seed N]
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


def loader_config(exporters, unknown, own4, own6, rate, duration, threads):
    j = lambda x: json.dumps(x, separators=(",", ":"))
    exp = [{"a": b64(e["address"]), "k": e["address"], "i": e["ifindexes"]} for e in exporters]
    unk = [{"a": b64(a), "k": a} for a in unknown]
    table, _ = zipf_table(len(exporters))
    per_msg = max(1, round(rate / 100))  # flows per generate tick; tick every 10 ms
    interval_ms = 1000.0 * per_msg / rate
    count = max(1, round(rate * duration / per_msg))
    o4 = [{"p": p, "n": n} for _, p, n in own4]
    o6 = [{"p": p, "n": n} for _, p, n in own6]
    pub4 = ["%02x" % o for o in PUB4]
    # every random_int call site gets its own seed offset (seeds resolve once per mapping)
    seed = [0]

    def R(mx):
        seed[0] += 1
        return "random_int(seed: timestamp_unix_nano() + %d, max: %d)" % (seed[0] * 7919, mx)

    mapping = f"""
let EXP = {j(exp)}
let UNK = {j(unk)}
let ZIPF = {j(table)}
let OWN4 = {j(o4)}
let OWN6 = {j(o6)}
let PUB4 = {j(pub4)}
let ex = if {R(999)} < 900 {{ $EXP.index($ZIPF.index({R(ZIPF_TABLE - 1)})) }} else {{ $UNK.index({R(len(unk) - 1)}) }}
let ifs = $ex.i.or([1])
let ri = {R(99)}
let in_if = if $ri < 93 {{ $ifs.index({R(999999)} % $ifs.length()) }} else if $ri < 97 {{ 0 }} else {{ 900000 + {R(9999)} }}
let ro = {R(99)}
let out_if = if $ro < 93 {{ $ifs.index({R(999999)} % $ifs.length()) }} else if $ro < 97 {{ 0 }} else {{ 900000 + {R(9999)} }}
let six = {R(99)} < 30
let own = if $six {{ $OWN6.index({R(999999)} % $OWN6.length()) }} else {{ $OWN4.index({R(999999)} % $OWN4.length()) }}
let own2 = if $six {{ $OWN6.index({R(999999)} % $OWN6.length()) }} else {{ $OWN4.index({R(999999)} % $OWN4.length()) }}
let pub = if $six {{ {{"p": "2a001450", "n": 12}} }} else {{ {{"p": $PUB4.index({R(999999)} % $PUB4.length()), "n": 3}} }}
let priv = if $six {{ {{"p": "fd99", "n": 14}} }} else {{ {{"p": "ac1f", "n": 2}} }}
let d = {R(99)}
let pair = if $d < 45 {{ [$own, $pub] }} else if $d < 90 {{ [$pub, $own] }} else if $d < 95 {{ [$own, $own2] }} else {{ [$priv, $pub] }}
let rh = "%08x%08x%08x%08x%08x%08x%08x%08x".format({R(4294967295)}, {R(4294967295)}, {R(4294967295)}, {R(4294967295)}, {R(4294967295)}, {R(4294967295)}, {R(4294967295)}, {R(4294967295)})
let src = ($pair.index(0).p + $rh.slice(0, $pair.index(0).n * 2)).decode("hex").encode("base64")
let dst = ($pair.index(1).p + $rh.slice(32, 32 + $pair.index(1).n * 2)).decode("hex").encode("base64")
let now = timestamp_unix_nano()
let tcp = {R(99)} < 75
meta key = $ex.k
root.flow = {{
  "type": "IPFIX",
  "time_received_ns": $now.string(),
  "sequence_num": 1,
  "sampling_rate": "1000",
  "sampler_address": $ex.a,
  "time_flow_start_ns": ($now - 10000000000).string(),
  "time_flow_end_ns": ($now - 1000000000).string(),
  "bytes": (64 + {R(1499999)}).string(),
  "packets": (1 + {R(999)}).string(),
  "src_addr": $src,
  "dst_addr": $dst,
  "etype": if $six {{ 34525 }} else {{ 2048 }},
  "proto": if $tcp {{ 6 }} else {{ 17 }},
  "src_port": 1024 + {R(64000)},
  "dst_port": [443, 80, 53, 8080, 22, 123, 3306, 25].index({R(7)}),
  "in_if": $in_if,
  "out_if": $out_if,
  "tcp_flags": if $tcp {{ 24 }} else {{ 0 }}
}}
"""
    ind = lambda s, n: "\n".join((" " * n + l) if l else l for l in s.strip("\n").split("\n"))
    cfg = f"""# GENERATED by loadtest/gen_data.py: rate={rate}/s duration={duration}s. Do not edit.
# One generate tick = one message holding {per_msg} placeholders, split by unarchive in
# the pipeline threads; each becomes one goflow2 `-format bin` record.
http:
  enabled: true
  address: 0.0.0.0:4195
input:
  generate:
    count: {count}
    interval: "{interval_ms:.3f}ms"
    batch_size: 1
    mapping: 'root = range(0, {per_msg})'
pipeline:
  threads: {threads}
  processors:
    - unarchive:
        format: json_array
    - mapping: |
{ind(mapping, 8)}
    - protobuf:
        operator: from_json
        message: sanzu.FlowEnvelope
        import_paths: [ /connect/proto ]
    # FlowEnvelope = 0x0A <varint len> <FlowMessage>; drop the tag byte -> goflow2 record
    - mapping: 'root = content().slice(1)'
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
    return per_msg, interval_ms, count


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=int(os.environ.get("LOADTEST_RATE", "50000")))
    p.add_argument("--duration", type=int, default=int(os.environ.get("LOADTEST_DURATION", "600")))
    p.add_argument("--threads", type=int, default=int(os.environ.get("LOADTEST_LOADER_THREADS", "0") or 0))
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    threads = a.threads or max(1, round(float(os.environ.get("LOADTEST_LOADER_CPUS", "4"))))
    rnd = random.Random(a.seed)
    exporters, unknown, own4, own6 = build_fleet(rnd)
    write_csvs(exporters, own4, own6, rnd)
    compile_data()
    per_msg, interval_ms, count = loader_config(exporters, unknown, own4, own6, a.rate, a.duration, threads)
    _, shares = zipf_table(len(exporters))
    fleet = {
        "rate": a.rate, "duration": a.duration, "flows_per_tick": per_msg,
        "tick_ms": interval_ms, "ticks": count, "loader_threads": threads,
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
