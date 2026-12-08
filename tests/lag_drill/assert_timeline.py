#!/usr/bin/env python3
"""Judge a lag drill recording (samples.jsonl). Exit 1 and list what is wrong.

Usage: assert_timeline.py results/<UTC>/samples.jsonl
"""
import json
import pathlib
import sys

FALLING = "SanzuKafkaConsumerFallingBehind"
LAGTIME = "SanzuKafkaLagTimeHigh"
LOW = "SanzuKafkaRetentionHeadroomLow"
CRITICAL = "SanzuKafkaRetentionHeadroomCritical"
DELETED = "SanzuKafkaFlowsDeletedUnread"


def judge(entries):
    """(failures, summary lines)."""
    failures, notes = [], []
    samples = [e for e in entries if e["kind"] == "sample"]
    first = {}
    for s in samples:
        for name in s["alerts"]:
            first.setdefault(name, s)

    def need(name):
        if name not in first:
            failures.append(f"{name} never fired")
            return None
        notes.append(f"{name} first firing at {first[name]['t']:.0f}s, phase {first[name]['phase']}")
        return first[name]

    falling, lagtime, low, critical, deleted = (need(n) for n in (FALLING, LAGTIME, LOW, CRITICAL, DELETED))

    for name in (FALLING, LAGTIME, LOW, CRITICAL, DELETED):
        if name in first and first[name]["phase"] == "warmup":
            failures.append(f"{name} fired during warmup, before anything was wrong")

    def before(a, b, an, bn):
        if a and b and not a["t"] < b["t"]:
            failures.append(f"{an} ({a['t']:.0f}s) did not fire before {bn} ({b['t']:.0f}s)")

    before(falling, lagtime, FALLING, LAGTIME)
    before(low, critical, LOW, CRITICAL)
    before(critical, deleted, CRITICAL, DELETED)
    for s, name, phases in ((falling, FALLING, {"throttle"}), (lagtime, LAGTIME, {"throttle"}),
                            (critical, CRITICAL, {"stopped"}), (deleted, DELETED, {"stopped"})):
        if s and s["phase"] not in phases:
            failures.append(f"{name} first fired in phase {s['phase']}, expected {'/'.join(sorted(phases))}")

    checks = [e for e in entries if e["kind"] == "deleted_check"]
    if not checks or not (checks[-1]["prom"] or 0) > 0 or not checks[-1]["broker"] > 0:
        failures.append("deleted-unread was not confirmed by both Prometheus and the broker")
    elif checks[-1]["prom"] > checks[-1]["broker"] * 1.01:
        failures.append(f"Prometheus counts more deleted-unread records ({checks[-1]['prom']:.0f}) "
                        f"than the broker ({checks[-1]['broker']})")

    ages = [e for e in entries if e["kind"] == "age"]
    if len(ages) < 4:
        failures.append(f"only {len(ages)} true-age checks (need 4)")
    for a in ages:
        where = f"age check at {a['t']:.0f}s (true {a['true']}s)"
        if a["upper"] is not None and a["true"] > a["upper"] + 2:
            failures.append(f"{where}: upper bound {a['upper']:.1f}s is below the true age")
        if a["lower"] is None or a["true"] < a["lower"] - 2:
            failures.append(f"{where}: lower bound {a['lower']}s is above the true age")
        # production is steady, so the interpolation should be within two scrape intervals
        if a["est"] is None or abs(a["est"] - a["true"]) > 30:
            failures.append(f"{where}: estimate {a['est']}s is off by more than 30s")
    if ages:
        worst = max(abs(a["est"] - a["true"]) for a in ages if a["est"] is not None)
        notes.append(f"{len(ages)} true-age checks, largest estimate error {worst:.1f}s")

    recover = [s for s in samples if s["phase"] == "recover"]
    caught = next((s for s in recover if s["age"] is not None and s["age"] <= 60), None)
    if not caught:
        failures.append("never caught up (lag_seconds:max <= 60) after Connect was restarted")
    else:
        began = next(e["t"] for e in entries if e["kind"] == "phase" and e["phase"] == "recover")
        notes.append(f"caught up {caught['t'] - began:.0f}s after restart")
        shown = None
        for s in recover:
            if s["t"] >= caught["t"] or (shown is not None and s["t"] - shown < 60):
                continue
            shown = s["t"]
            est = "-" if s["catchup"] is None else "inf" if s["catchup"] == float("inf") else f"{s['catchup']:.0f}s"
            notes.append(f"  +{s['t'] - began:4.0f}s  catch-up estimate {est:>8}  actual {caught['t'] - s['t']:4.0f}s")
    if samples:
        last = samples[-1]
        for name in (FALLING, LAGTIME, LOW, CRITICAL):
            if name in last["alerts"]:
                failures.append(f"{name} still firing at the end")
        if (last["deleted"] or 0) != 0:
            failures.append("sanzu:kafka_deleted_unread:messages is not 0 at the end")
        if DELETED in last["alerts"]:
            notes.append(f"{DELETED} still firing at the end (by design: it holds for 1 h)")
    return failures, notes


def main(path, say=print):
    entries = [json.loads(l) for l in pathlib.Path(path).read_text().splitlines()]
    failures, notes = judge(entries)
    for n in notes:
        say(n)
    for f in failures:
        say(f"FAIL: {f}")
    say("lag drill: " + (f"FAILED ({len(failures)})" if failures else "PASSED"))
    return 1 if failures else 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1]))
