"""Which alerts Prometheus had pending or firing during a fault, and whether SanzuSinkUnverified followed the sink's count.

Rule: a count of sanzu_sink_rollups_unverified_total on the stack's Connect must make the alert fire within the rule's own
time, and without a count it must not fire. Other alerts are listed, not judged. Prometheus scrapes only the stack's
Connect: what a second Connect counted is listed too, but it cannot make this alert fire."""
import json
import os
import re
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ALERT = "SanzuSinkUnverified"
COUNTER = "sanzu_sink_rollups_unverified_total"
COUNTERS = (COUNTER, "sanzu_sink_rollups_unchecked_total")  # the second from the sink that checks its own parts on
UNCHECKED = "the server logs do not say whether the rollup tables hold the same rows as raw"
MARGIN_S = 10  # for a scrape or an evaluation that runs late


def seconds(text):
    n, unit = re.fullmatch(r"(\d+)(s|m|h)", text).groups()
    return int(n) * {"s": 1, "m": 60, "h": 3600}[unit]


def timing(rules, config, alert=ALERT):
    """{window_s, within_s} from the texts of sanzu-alerts.yaml and prometheus.yaml: how long a count keeps the alert firing,
    and how soon after a count it must fire: one scrape, one evaluation, the rule's `for` and MARGIN_S."""
    block = re.search(r"- alert: %s\n(.*?)(?=\n\s*- alert: |\Z)" % alert, rules, re.S).group(1)
    wait = re.search(r"^\s*for: (\w+)", block, re.M)
    every = {k: seconds(re.search(r"^  %s_interval: (\w+)" % k, config, re.M).group(1)) for k in ("scrape", "evaluation")}
    return {"window_s": seconds(re.search(r"increase\([^\[]*\[(\w+)\]", block).group(1)),
            "within_s": every["scrape"] + every["evaluation"] + (seconds(wait.group(1)) if wait else 0) + MARGIN_S}


def shipped():
    texts = []
    for name in ("rules/sanzu-alerts.yaml", "prometheus.yaml"):
        with open(os.path.join(ROOT, "prometheus", name)) as fh:
            texts.append(fh.read())
    return timing(*texts)


def spans(series, step):
    """[{alert, state, labels, from, to}] of a range query of ALERTS; a gap of more than a step ends a span."""
    out = []
    for s in series:
        labels = {k: v for k, v in s["metric"].items() if k not in ("__name__", "alertname", "alertstate")}
        begin = last = None
        for t in [float(v[0]) for v in s["values"]] + [None]:
            if begin is not None and (t is None or t - last > 1.5 * step):
                out.append({"alert": s["metric"].get("alertname"), "state": s["metric"].get("alertstate"), "labels": labels,
                            "from": begin, "to": last})
                begin = None
            begin, last = t if begin is None else begin, t
    return sorted(out, key=lambda a: (a["from"], a["alert"], a["state"]))


def judge(found, counts, t0, rule, source="connect"):
    """Problems. found: spans(); counts: [(time, source, counter, increase)] of the whole run; t0: start of the fault."""
    firing = [a for a in found if a["alert"] == ALERT and a["state"] == "firing"]
    mine = [c for c in counts if c[1] == source and c[2] == COUNTER]
    bad = []
    for t, _, _, n in mine:
        if t >= t0 and not any(a["from"] <= t + rule["within_s"] and a["to"] >= t for a in firing):
            bad.append("%s did not fire within %d s of the count of %d at %s" % (ALERT, rule["within_s"], n, clock(t)))
    for a in firing:
        # 2 s: the meter reads the counter once a second
        if not any(t - 2 <= a["from"] <= t + rule["window_s"] + rule["within_s"] for t, _, _, _ in mine):
            bad.append("%s fired from %s although the sink had counted nothing" % (ALERT, clock(a["from"])))
    return bad


def clock(t):
    return time.strftime("%H:%M:%S", time.gmtime(t))


def unchecked_reasons(log_text):
    """{why: lines} of the sink's WARN lines for a token that it could not check. Connect puts the fields unquoted into msg."""
    out = {}
    for l in log_text.splitlines():
        if UNCHECKED in l:
            why = re.search(r"\bwhy=\"?(.*?)\"? partition=", l)
            why = why.group(1) if why else "not given"
            out[why] = out.get(why, 0) + 1
    return out


def read_alerts(url, t0, t1, step=15):
    q = urllib.parse.urlencode({"query": "ALERTS", "start": "%.0f" % t0, "end": "%.0f" % t1, "step": step})
    with urllib.request.urlopen(url + "/api/v1/query_range?" + q, timeout=20) as r:
        return spans(json.loads(r.read())["data"]["result"], step)


def look(url, meter, t0, judged=True):
    """({alerts, counts, within_s}, problems) from t0 until now. Waits for a count's time to fire, never longer."""
    rule = shipped()
    mine = [c[0] for c in meter.increases(COUNTERS) if c[1] == "connect" and c[2] == COUNTER and c[0] >= t0]
    while judged and mine and time.time() < mine[-1] + rule["within_s"] and judge(
            read_alerts(url, t0, time.time()), meter.increases(COUNTERS), t0, rule):
        time.sleep(3)
    counts = meter.increases(COUNTERS)
    found = read_alerts(url, t0, time.time())
    note = {"alerts": [dict(a, **{"from": clock(a["from"]), "to": clock(a["to"])}) for a in found],
            "counts": [{"at": clock(t), "by": by, "counter": c, "n": int(n)} for t, by, c, n in counts if t >= t0],
            "within_s": rule["within_s"]}
    return note, judge(found, counts, t0, rule) if judged else []


def text(note):
    """Lines for the log."""
    out = ["%s %s %s to %s %s" % (a["alert"], a["state"], a["from"], a["to"], json.dumps(a["labels"], sort_keys=True))
           for a in note["alerts"]] or ["no alert was pending or firing"]
    return out + ["%s +%d at %s by %s" % (c["counter"], c["n"], c["at"], c["by"]) for c in note["counts"]]


def seen_live(notes):
    """The summary's sentence on SanzuSinkUnverified. notes: the notes of look() of all faults."""
    n = sum(1 for x in notes if any(a["alert"] == ALERT and a["state"] == "firing" for a in x.get("alerts", ())))
    return "%s fired in %d of %d faults" % (ALERT, n, len(notes)) if n else "%s not seen live" % ALERT
