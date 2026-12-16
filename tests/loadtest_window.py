#!/usr/bin/env python3
"""loadtest/window.py without a stack. Quiet on success; exit 1 with the reasons."""
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
import window  # noqa: E402

errs = []


def check(got, want, what):
    if got != want:
        errs.append("%s: %r, expected %r" % (what, got, want))


# as Kafka 4.4 prints it; partition 2 has no commit, the other topic does not count
OUT = """
GROUP         TOPIC      PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
sanzu-connect flows-raw  0          90              100             10   c1           /1    c
sanzu-connect flows-raw  1          50              50              0    c1           /1    c
sanzu-connect flows-raw  2          -               30              -    c1           /1    c
sanzu-connect other      0          1               900             899  c1           /1    c
"""
check(window.group_offsets(OUT, "flows-raw", {0: 0, 1: 0, 2: 5}), (180, 145), "offsets")
for what, out, start in (("a partition is missing", OUT, {0: 0, 3: 0}), ("no output", "", {})):
    try:
        errs.append("%s: no error but %r" % (what, window.group_offsets(out, "flows-raw", start)))
    except RuntimeError:
        pass

with tempfile.TemporaryDirectory() as d:
    def files(cpu, periods, throttled, some, full, quota="500000 100000"):
        for n, t in (("cpu.stat", "usage_usec %d\nuser_usec 1\nnr_periods %d\nnr_throttled %d\n" % (cpu * 1e6, periods, throttled)),
                     ("cpu.max", quota + "\n"), ("io.pressure", "some avg10=0.00 avg60=0.00 avg300=0.00 total=%d\n"
                      "full avg10=0.00 avg60=0.00 avg300=0.00 total=%d\n" % (some * 1e6, full * 1e6))):
            open(os.path.join(d, n), "w").write(t)
        return window.cgroup(d)
    a, b = files(10, 100, 10, 1, 1), files(410, 1100, 60, 21, 6)
    free = files(1, 0, 0, 0, 0, "max 100000")
A = {"wall": 1000.0, "rows": 0, "end": 5000, "committed": 4000, "disk_busy_s": 7.0, "containers": {"clickhouse-01-1": a, "kafka-1": free, "connect-1": b}}
B = {"wall": 1100.0, "rows": 780000, "end": 805000, "committed": 799000, "disk_busy_s": 32.0, "containers": {"clickhouse-01-1": b, "kafka-1": free, "connect-1": a}}
w = window.between(A, B)
check([w[k] for k in ("seconds", "produced_per_s", "stored_per_s", "committed_per_s")], [100.0, 8000, 7800, 7950], "rates")
check([w[k] for k in ("lag_start", "lag_end", "lag_growth_rows_per_s", "backlog_growth_rows_per_s")], [1000, 6000, 50, 200], "lag")
check(w["containers"]["clickhouse-01-1"], {"cores": 4.0, "limit_cores": 5.0, "of_limit_pct": 80.0, "throttled_pct": 5.0,
                                           "io_some_pct": 20.0, "io_full_pct": 5.0}, "a container")
check((w["containers"]["kafka-1"]["of_limit_pct"], w["containers"]["kafka-1"]["throttled_pct"]), (None, None), "no limit")
check("connect-1" in w["containers"], False, "a container that started again has no figure")
check(w["disk_busy_pct"], 25.0, "disk")
t = "\n".join(window.text(w))
check("growing 50 rows/s" in t and "4.0 of 5.0 cores (80.0 %)" in t and "disk busy 25.0 %" in t, True, "text: " + t)

if errs:
    sys.exit("loadtest_window: " + "\nloadtest_window: ".join(errs))
