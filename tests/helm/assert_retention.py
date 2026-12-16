#!/usr/bin/env python3
"""Kafka retention of flows-raw, plus one segment, against the exactly-once sink's age limit, max(raw TTL - 48 h, 60 h) (sanzu.connect.validate).

The chart reads the raw TTL from the migrations. Rendered here from temporary chart copies: the longest retention that still
renders, the first that does not and its message, and that the limit follows a migration that changes the TTL.
"""
import os
import re
import shutil
import subprocess
import tempfile

import lib

t = lib.Checks()
MARGIN = 24 + 6  # one segment of flows-raw (segment.ms) on top


def render(chart, hours, delivery="exactly-once"):
    r = subprocess.run(["helm", "template", "sanzu", chart, "--namespace", "sanzu", "--set", "connect.sampleData=true",
                        "--set", f"connect.delivery={delivery}", "--set", f"kafka.topics.flowsRaw.retentionHours={hours}",
                        "-s", "templates/connect/deployment.yaml"], capture_output=True, text=True)
    return r.returncode == 0, r.stderr


def limit(ttl):  # enrichers/sink/expired.go rowAgeLimit
    return max(ttl - 48, 60)


with tempfile.TemporaryDirectory() as tmp:
    chart = os.path.join(tmp, "chart")
    shutil.copytree(os.path.join(lib.ROOT, "deploy/helm/sanzu"), chart, symlinks=False)
    extra = os.path.join(chart, "files/clickhouse/migrations/9999_ttl.sql")
    # (days in a later migration or None = as shipped, TTL in hours that the chart must find)
    for days, ttl in ((None, 360), (8, 192), (4, 96)):
        if days:
            with open(extra, "w") as f:
                f.write("ALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'\n    MODIFY TTL time_received + INTERVAL 1 DAY TO VOLUME 'cold',\n"
                        f"               time_received + INTERVAL {days} DAY DELETE;\n"
                        "ALTER TABLE sanzu.flows_1m_local MODIFY TTL time_received + INTERVAL 77 DAY DELETE;\n"
                        "-- ALTER TABLE sanzu.flows_local MODIFY TTL time_received + INTERVAL 99 DAY DELETE;\n")
        most = limit(ttl) - MARGIN - 1
        ok, err = render(chart, most)
        t.ok(ok, f"raw TTL {ttl} h: retentionHours {most} must render: {err[-300:]}")
        ok, err = render(chart, most + 1)
        t.ok(not ok, f"raw TTL {ttl} h: retentionHours {most + 1} must not render")
        for want in ("kafka.topics.flowsRaw.retentionHours", f"at most {most}", f"after {ttl} h", f"older than {limit(ttl)} h"):
            t.ok(want in err, f"raw TTL {ttl} h: the message must say '{want}': {err[-400:]}")
    ok, err = render(chart, 335, "at-least-once")
    t.ok(ok, f"at-least-once has no age limit, retentionHours 335 must render: {err[-300:]}")

# the sink's own constants, so that the chart's formula cannot drift from them
src = os.path.join(lib.ROOT, "enrichers/sink/expired.go")
if os.path.exists(src):
    got = dict(re.findall(r"^\s*(expiredMargin|expiredFloor) = (\d+) \* time\.Hour", open(src).read(), re.M))
    t.eq(got, {"expiredMargin": "48", "expiredFloor": "60"}, "enrichers/sink/expired.go and _connect.tpl use the same limit")
t.done()
