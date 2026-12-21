#!/usr/bin/env python3
"""loadtest/keeper.py without a stack: a double stands in for `docker compose exec -T`. Quiet on success; exit 1 with the reasons."""
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
import keeper  # noqa: E402

errs = []


def check(got, want, what):
    if got != want:
        errs.append("%s: %r, expected %r" % (what, got, want))


# <double> SERVICE ARGS: ch1 and ch2 answer, ch3 is down, keeper answers K (counters) with start time START
DOUBLE = r'''#!/usr/bin/env python3
import json, os, sys
svc, sql = sys.argv[1], sys.argv[-1]
open(os.environ["LOG"], "a").write(svc + "\n")
if svc == "keeper":
    if os.environ["K"] == "down": sys.exit("service is not running")
    k = int(os.environ["K"])
    for i, c in enumerate(os.environ["NAMES"].split()): print("ClickHouseProfileEvents_%s %d" % (c, k * (i + 1)))
    print("ClickHouseProfileEvents_KeeperRequestTotal 999999\nstart %s\npeak 300\nlimit max\nanon 200" % os.environ["START"])
elif svc == "ch3": sys.exit("service is not running")
elif svc == "ch4": print(json.dumps({"path": "/clickhouse/tables/01/sanzu/flows_local", "replica": svc, "n": None}))
elif "system.replicas" in sql: print(json.dumps({"path": "/clickhouse/tables/01/sanzu/flows_local", "replica": svc, "n": "7"}))
elif "aggregated_zookeeper_log" in sql:
    p = "sanzu/flows_local/replicas/*/parts"
    for op, c, n in (("Get", "SystemZooKeeperSource::generate", 30), ("Get", "merge", 4), ("Exists", "SystemZooKeeperSource::generate", 2)):
        print(json.dumps({"path": p, "op": op, "component": c, "n": n}))
'''
with tempfile.TemporaryDirectory() as tmp:
    exe, log = os.path.join(tmp, "exec"), os.path.join(tmp, "log")
    open(exe, "w").write(DOUBLE)
    os.chmod(exe, 0o755)
    names = list(keeper.COUNTERS)

    def read(k, start="5", servers=("ch1", "ch2"), last=False):
        open(log, "w").close()
        os.environ.update(K=str(k), START=start, LOG=log, NAMES=" ".join(keeper.COUNTERS.values()))
        r = keeper.read([exe], servers, keeper="keeper", last=last)
        return r, open(log).read().split()

    (a, oa), (b, ob) = read(10), read(30, last=True)
    check((oa[-1], ob[0]), ("keeper", "keeper"), "the part lists are asked outside the two readings")
    b["wall"] = a["wall"] + 10
    d = keeper.between(a, b, 4)
    inc = {n: 20 * (i + 1) for i, n in enumerate(names)}
    reads, writes = sum(inc[k] for k in ("Get", "List", "Exists")), sum(inc[k] for k in ("Create", "Remove", "Set"))
    check((d["operations"]["reads"], d["operations"]["writes"], d["operations"]["checks"]), (reads, writes, inc["Check"]), "split")
    check((d["per_s"]["reads"], d["per_insert"]["writes"]), (reads / 10, writes / 4), "per second and per INSERT")
    check((d["parts_end"], d["parts_end_max"], d["mem"]), ({"01/ch1": 7, "01/ch2": 7}, 7, {"peak": 300, "anon": 200, "limit": None}), "parts, memory")
    p = keeper.by_path([exe], ("ch1", "ch2"), d)
    check((p["total"], p["part_list_gets"], p["part_list_gets_per_insert"]), (72, 60, 15.0), "part-list Gets: Get through system.zookeeper only")
    check("60 of 72" in keeper.text(d, p) and "not read" not in keeper.text(d, p), True, "text")
    check(keeper.by_path([exe], ("ch1", "ch3"), d), None, "a server without its log: no figure for a part of the servers")
    keeper.text(keeper.between(a, b), None)

    for what, args, word in (("restarted", dict(k=40, start="6"), "started again"), ("down", dict(k="down"), "not running")):
        c, _ = read(last=True, servers=("ch1", "ch3"), **args)
        d = keeper.between(a, c, 4)
        check((d["operations"], d["parts_end"]), (None, {"01/ch1": 7, "ch3": None}), what)
        check(keeper.by_path([exe], ("ch1",), d), None, what + ": no split")
        check(word in keeper.text(d) and "operations n/a" in keeper.text(d), True, what + ": the text says why")
    c = keeper.read([os.path.join(tmp, "missing")], ("ch1",))
    check((c["counters"], len(c["errors"])), (None, 2), "no docker at all: no exception")

    c, _ = read(10, servers=("ch4",))
    check((c["parts"], len(c["errors"])), ({"ch4": None}, 1), "no such node: no figure, no exception")

    keeper.TIMEOUT_S = 0.2
    open(exe, "w").write("#!/bin/sh\nexec sleep 5\n")
    c = keeper.read([exe], ("ch1",))
    check((c["counters"], len(c["errors"])), (None, 2), "a frozen server: given up")

if errs:
    sys.exit("loadtest_keeper: " + "\nloadtest_keeper: ".join(errs))
