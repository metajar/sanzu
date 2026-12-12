#!/usr/bin/env python3
"""Connect restarts must be diagnosable (H3): the container's termination message falls back to its
log, start-up has its own probe, and liveness neither starts before start-up is done nor looks at
anything but the process (/ping), so a busy Connect is not killed."""
import lib
from lib import dig

t = lib.Checks()
for case in t.cases():
    docs = t.load(case)
    dep = t.one(docs, "Deployment", "sanzu-connect")
    if not dep:
        continue
    c = next((c for c in dig(dep, "spec", "template", "spec", "containers", default=[]) if c["name"] == "connect"), None)
    if not t.ok(c is not None, f"{case}: connect container"):
        continue
    t.eq(c.get("terminationMessagePolicy"), "FallbackToLogsOnError", f"{case}: termination message falls back to the log")
    sp, lp, rp = c.get("startupProbe"), c.get("livenessProbe"), c.get("readinessProbe")
    if t.ok(sp is not None, f"{case}: startupProbe"):
        t.eq(dig(sp, "httpGet", "path"), "/ping", f"{case}: startupProbe path")
        budget = sp.get("periodSeconds", 10) * sp.get("failureThreshold", 3)
        t.ok(budget >= 240, f"{case}: start-up budget {budget}s covers snapshot/GeoIP load (>= 240 s)")
    if t.ok(lp is not None, f"{case}: livenessProbe"):
        t.eq(dig(lp, "httpGet", "path"), "/ping", f"{case}: liveness checks the process only")
        t.ok("initialDelaySeconds" not in lp, f"{case}: no liveness initialDelay (the startupProbe gates it)")
        t.ok(lp.get("periodSeconds", 10) * lp.get("failureThreshold", 3) >= 60, f"{case}: liveness tolerates >= 60 s without an answer")
    if t.ok(rp is not None, f"{case}: readinessProbe"):
        t.eq(dig(rp, "httpGet", "path"), "/ready", f"{case}: readiness path")
t.done()
