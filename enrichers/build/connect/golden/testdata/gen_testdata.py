#!/usr/bin/env python3
"""Regenerate the golden test's committed inputs (deterministic; run from anywhere).

Writes next to this script:
  fleet/gen/*      bench fleet enrichment data (loadtest/gen_data.py's fleet at a fixed seed, 40
                   exporters instead of 240 to stay small) compiled with the repo's builders,
                   plus the shipped synthetic geoip.*; an inventory sampling_rate on some exporters
  flows-raw.jsonl  the input: one JSON object per flows-raw record
                   {"partition","offset","key","hex"}; >= 2000 records from gen_data's traffic mix
                   plus hand-made edge cases (see EDGE below)

After changing this script or the fleet, rerun it, then `go test ./golden/ -update` and
review the golden.jsonl diff. Not run by the test.
"""
import csv
import json
import os
import random
import shutil
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "../../../../.."))
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
import flowpb  # noqa: E402
import gen_data as g  # noqa: E402

SEED = 42
N_EXPORTERS = 40
N_POOL = 2000
PARTITIONS = 6
T0 = 1765000000 * 10**9  # fixed base time (ns); every time field derives from it


def ipb(a):
    import ipaddress
    return ipaddress.ip_address(a).packed


def build_data(tmp):
    g.EXPORTERS = N_EXPORTERS
    g.DATA = tmp
    rnd = random.Random(SEED)
    exporters, unknown, own4, own6 = g.build_fleet(rnd)
    g.write_csvs(exporters, own4, own6, rnd)
    # inventory sampling rates: every 3rd exporter has one (the rest: no rate)
    p = os.path.join(tmp, "src", "exporters.csv")
    rows = list(csv.reader(open(p)))
    out = [rows[0] + ["sampling_rate"]]
    for i, r in enumerate(rows[1:]):
        out.append(r + [str(1000 * (1 + i % 4)) if i % 3 == 0 else ""])
    with open(p, "w", newline="") as f:
        csv.writer(f, lineterminator="\n").writerows(out)
    g.compile_data()
    dst = os.path.join(HERE, "fleet", "gen")
    shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(os.path.join(tmp, "gen"), dst)
    return exporters, unknown, own4, own6, out[1:]


def flow_with(rnd, exporters, unknown, own4, own6, table, i, **over):
    key, flow = g.pool_flow(rnd, exporters, unknown, own4, own6, table, T0 + i * 1000003)
    flow["time_flow_start_ns"] = T0 + i * 1000003 - (i % 40) * 10**9
    flow["time_flow_end_ns"] = T0 + i * 1000003 - (i % 7) * 10**9
    flow["sampling_rate"] = [1000, 1000, 1000, 0, 512, 0][i % 6] if i % 5 == 0 else 1000
    flow["sequence_num"] = i
    flow.update(over)
    return key, flow


def main():
    tmp = tempfile.mkdtemp()
    try:
        exporters, unknown, own4, own6, inv = build_data(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    rnd = random.Random(SEED + 1)
    table, _ = g.zipf_table(len(exporters))
    recs = []  # (key, bytes)
    for i in range(N_POOL):
        key, flow = flow_with(rnd, exporters, unknown, own4, own6, table, i)
        recs.append((key, flowpb.record(flowpb.encode(flow))))

    ex_rate = next(r[0] for r in inv if r[4])        # exporter with an inventory rate
    ex_norate = next(r[0] for r in inv if not r[4])  # exporter without one
    e0 = exporters[0]["address"]
    ifs = exporters[1]["ifindexes"]
    base = dict(type="IPFIX", time_received_ns=T0 + 5 * 10**9, time_flow_start_ns=T0 + 4 * 10**9,
                time_flow_end_ns=T0 + 5 * 10**9, bytes=1500, packets=3, proto=6, src_port=12345,
                dst_port=443, etype=2048, sampling_rate=1000, in_if=ifs[0], out_if=ifs[1])

    def fl(**kw):
        d = dict(base)
        d.update(kw)
        return d

    def add(key, flow):
        recs.append((key, flowpb.record(flowpb.encode(flow))))

    v4 = lambda a: ipb(a)
    own = v4("10.1.2.3")
    # IPv4 / IPv6 own->public, exporter known (v4 exporter and v6 exporter)
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8")))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=ipb("fd10:1:1::7"), dst_addr=ipb("2a00:1450::5"), etype=34525))
    v6exp = next(e["address"] for e in exporters if ":" in e["address"])
    add(v6exp, fl(sampler_address=ipb(v6exp), src_addr=ipb("fd10:2:1::9"), dst_addr=ipb("2a00:1450::6"), etype=34525))
    # IPv4-mapped IPv6 exporter and address (16-byte form of an IPv4 address)
    add(e0, fl(sampler_address=ipb("::ffff:" + e0) if ":" not in e0 else ipb(e0), src_addr=ipb("::ffff:10.1.2.3"), dst_addr=ipb("::ffff:8.8.4.4")))
    # unknown exporter (v4, v6)
    add(unknown[0], fl(sampler_address=ipb(unknown[0]), src_addr=own, dst_addr=v4("1.1.1.1")))
    add(unknown[1], fl(sampler_address=ipb(unknown[1]), src_addr=own, dst_addr=v4("1.1.1.1"), sampling_rate=0))
    # no exporter address at all (-> "::")
    add("", fl(src_addr=own, dst_addr=v4("1.1.1.1")))
    # ifindex 0 / unknown / known, in and out
    for a, b in ((0, 0), (0, ifs[0]), (ifs[0], 0), (999999, 999998), (4294967295, 1)):
        add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"), in_if=a, out_if=b))
    # sampling_rate 0 with / without an inventory rate; non-zero rate untouched
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"), sampling_rate=0))
    add(ex_norate, fl(sampler_address=ipb(ex_norate), src_addr=own, dst_addr=v4("8.8.8.8"), sampling_rate=0))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"), sampling_rate=77))
    add(ex_norate, fl(sampler_address=ipb(ex_norate), src_addr=own, dst_addr=v4("8.8.8.8"), sampling_rate=4294967296))
    # private-unmatched prefix, both sides unmatched, own->own
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=v4("172.31.9.9"), dst_addr=v4("8.8.8.8")))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=ipb("fd99::1"), dst_addr=ipb("fd99::2"), etype=34525))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("10.2.0.5")))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=v4("100.64.1.9"), dst_addr=v4("10.3.0.5")))
    # unspecified / absent addresses, other etype, extreme numbers
    add(ex_rate, fl(sampler_address=ipb(ex_rate)))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=ipb("::"), dst_addr=ipb("0.0.0.0"), etype=2054))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"), bytes=2**64 - 1,
                    packets=2**64 - 1, src_as=4294967295, dst_as=64512, src_port=65535, dst_port=0,
                    tcp_flags=65535, ip_tos=255, forwarding_status=255, proto=255, etype=0))
    # zero / missing fields: all times and counters zero or absent
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"), time_received_ns=0,
                    time_flow_start_ns=0, time_flow_end_ns=0, bytes=0, packets=0, type="FLOWUNKNOWN",
                    sampling_rate=0, in_if=0, out_if=0, src_port=0, dst_port=0, proto=0, tcp_flags=0))
    for ty in ("SFLOW_5", "NETFLOW_V5", "NETFLOW_V9"):
        add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"), type=ty))
    # second-boundary arithmetic of the time conversion
    for ns in (999999999, 1000000000, 1999999999, 1765000000999999999, 1765000001000000000, 2**63 + 1):
        add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"), time_received_ns=ns))
    # empty flow message (only the length prefix 0x00): decodes, every field zero
    recs.append((ex_rate, b"\x00"))
    # --- must error (DLQ path, sanzu_raw restored) ---
    # an address of 7 bytes (not 4 or 16)
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=b"\x01" * 7, dst_addr=v4("8.8.8.8")))
    add(ex_rate, fl(sampler_address=b"\x02" * 7, src_addr=own, dst_addr=v4("8.8.8.8")))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=b"\x03" * 5))
    add(ex_rate, fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=b"\x03" * 20))
    # malformed protobuf: truncated record, garbage, length prefix larger than the body, bad wire type
    good = flowpb.record(flowpb.encode(fl(sampler_address=ipb(ex_rate), src_addr=own, dst_addr=v4("8.8.8.8"))))
    recs.append((ex_rate, good[:len(good) // 2]))
    recs.append((ex_rate, bytes(range(200, 256)) * 2))
    recs.append((ex_rate, b"\x7f" + b"\x08\x01"))
    recs.append((ex_rate, b"\x05\x0b\x01"))
    recs.append((ex_rate, b""))
    recs.append((ex_rate, b"\xff" * 12))

    with open(os.path.join(HERE, "flows-raw.jsonl"), "w") as f:
        offs = [0] * PARTITIONS
        for i, (key, raw) in enumerate(recs):
            p = i % PARTITIONS if i % 11 else (i // 11) % PARTITIONS
            f.write(json.dumps({"partition": p, "offset": offs[p] + 1000 * p, "key": key, "hex": raw.hex()},
                               separators=(",", ":")) + "\n")
            offs[p] += 1
    print("records:", len(recs))


if __name__ == "__main__":
    main()
