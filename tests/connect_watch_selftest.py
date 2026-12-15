#!/usr/bin/env python3
"""Selftest of insert_faults.ConnectWatch (no Docker): which exits are the harness's own, and what log block an
exit 2 (Go runtime fatal error / SIGSEGV, printed to stderr only, no sanzu_exit line) reports."""
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import insert_faults as f  # noqa: E402

fails = []


def check(cond, msg):
    if not cond:
        fails.append(msg)


# 1. commands that stop a container mark it as caused
w = f.ConnectWatch()
w.note_command(["docker", "kill", "--signal", "KILL", "abc123"])
w.note_command(["env", "A=b", "docker", "compose", "-p", "x", "up", "-d", "--no-deps", "--force-recreate", "connect"])
now = time.time()
check(w._caused(now, "abc123", "n", "connect"), "docker kill of the id is the harness's own")
check(w._caused(now, "zzz", "n", "connect"), "compose up of connect covers the connect service")
check(not w._caused(now, "zzz", "other", "kafka"), "an unrelated container is not covered")
check(not w._caused(now + 1000, "abc123", "n", "connect"), "a mark expires")
w2 = f.ConnectWatch()
w2.note_command(["docker", "inspect", "abc123"])
check(not w2._caused(now, "abc123", "n", "connect"), "docker inspect does not stop anything")

# 2. exit 2 reports the crash block, not the last 15 lines
log = ["time=x level=info msg=ok"] * 50 + [
    "fatal error: unexpected signal during runtime execution",
    "[signal SIGSEGV: segmentation violation code=0x1 addr=0x0 pc=0x1]",
] + ["goroutine 1 [running]:"] + ["frame %d" % i for i in range(60)] + ["time=y level=info msg=restarted"] * 20


def fake_run(cmd, **kw):
    return subprocess.CompletedProcess(cmd, 0, stdout="\n".join(log), stderr="")


real = subprocess.run
subprocess.run = fake_run
try:
    t2 = f.ConnectWatch._tail("c", time.time(), "2")
    t137 = f.ConnectWatch._tail("c", time.time(), "137")
finally:
    subprocess.run = real
check("fatal error: unexpected signal" in t2 and "SIGSEGV" in t2 and "no sanzu_exit line" in t2, "exit 2 shows the fatal block: %r" % t2[:200])
check("fatal error" not in t137 and "restarted" in t137, "other exits show the last lines")

# 3. a real `docker events` die line (Actor.ID, not a top-level id) is parsed and classified
import json  # noqa: E402
def ev(action, cid, code="137", **labels):
    return json.dumps({"Type": "container", "Action": action, "Actor": {"ID": cid, "Attributes": {
        "name": "p-connect-1", "exitCode": code, "com.docker.compose.service": "connect",
        "com.docker.compose.project": f.prefix(),
        **labels}}, "time": int(time.time())})


BY_COMPOSE = {"com.docker.compose.container-number": "1"}


w3 = f.ConnectWatch()
w3.note_command(["docker", "kill", "--signal", "KILL", "cid1"])
f.subprocess.run = fake_run
try:
    w3.handle(ev("die", "cid1", **BY_COMPOSE))   # ours
    w3.handle(ev("die", "cid2", **BY_COMPOSE))   # not ours
    w3.handle(ev("die", "cid3", "1"))   # a plain `docker run` of the stack's image: not the stack's Connect, whatever its exit code
    w3.handle(ev("oom", "cid2", **BY_COMPOSE))
finally:
    f.subprocess.run = real
check([e["event"] for e in w3.events] == ["die", "die", "oom"], "all events recorded: %r" % w3.events)
check([u["event"] for u in w3.unexpected] == ["die", "oom"] and w3.unexpected[0]["id"] == "cid2", "unexpected: %r" % w3.unexpected)

for m in fails:
    print("connect_watch_selftest: FAIL: %s" % m, file=sys.stderr)
sys.exit(1 if fails else 0)
