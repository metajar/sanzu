#!/usr/bin/env python3
"""Connect scaling: fixed replicas by default, HPA on CPU when connect.autoscaling.enabled."""
import lib
from lib import dig

t = lib.Checks()
for case in t.cases():
    docs = t.load(case)
    dep = t.one(docs, "Deployment", "sanzu-connect")
    hpas = t.all(docs, "HorizontalPodAutoscaler")
    if case == "connect-autoscaling":
        t.eq(len(hpas), 1, f"{case}: one HPA")
        if not hpas:
            continue
        h = hpas[0]
        t.eq("replicas" in dep["spec"], False, f"{case}: Deployment leaves replicas to the HPA")
        t.eq(dig(h, "spec", "scaleTargetRef", "name"), "sanzu-connect", f"{case}: HPA targets Connect")
        t.eq(dig(h, "spec", "scaleTargetRef", "kind"), "Deployment", f"{case}: HPA target kind")
        t.eq(dig(h, "spec", "minReplicas"), 2, f"{case}: minReplicas")
        t.eq(dig(h, "spec", "maxReplicas"), 24, f"{case}: maxReplicas (= partitions)")
        m = dig(h, "spec", "metrics", default=[{}])[0]
        t.eq(dig(m, "resource", "name"), "cpu", f"{case}: scales on CPU")
        t.eq(dig(m, "resource", "target", "averageUtilization"), 75, f"{case}: CPU target")
    else:
        t.eq(len(hpas), 0, f"{case}: no HPA unless connect.autoscaling.enabled")
        t.eq("replicas" in dep["spec"], True, f"{case}: Deployment sets replicas")
t.done()
