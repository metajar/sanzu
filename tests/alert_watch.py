"""Which alerts Prometheus had pending or firing during a fault, and whether SanzuSinkUnverified followed the sink's count.

Rule: a count of sanzu_sink_rollups_unverified_total on the stack's Connect must make the alert fire within the rule's own
time, and without a count it must not fire. One exception: a count whose process ended before the next scrape
(count_lost_before_scrape) is listed, not failed; it is a true limit of the alert. Other alerts are listed, not judged. Prometheus scrapes only the stack's
Connect: what a second Connect counted is listed too, but it cannot make this alert fire."""
import calendar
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
NOT_READ = "reason not read"
TOO_MANY = "the rollups of own INSERTs were not compared with raw"  # one line for many INSERTs, without tokens or hours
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


def stamp(line):
    """Epoch seconds of the timestamp that `docker logs -t` puts before a line, or None."""
    m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z ", line)
    return calendar.timegm(time.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S")) + float(m.group(2) or 0) if m else None


def field(line, name):
    """The value of name=... in msg. Connect writes the fields unquoted and why and detail are free text: they end before
    ` partition=`, the others at the next space."""
    m = re.search(r'\b%s="?(.*?)"? partition=\d' % name if name in ("why", "detail") else r'\b%s="?([^\s"]+)' % name, line)
    return m.group(1) if m else None


def counter_of(line):
    """The counter that a WARN line of the sink belongs to, or None. The field that names the hours to compare is in every
    line that counts, whatever the message says."""
    if "rollups may be short" in line or " verify_rollups=--from" in line:
        return COUNTER
    return COUNTERS[1] if UNCHECKED in line or " compare=--from" in line or TOO_MANY in line else None


def counted(texts, increases, source="connect"):
    """[{at, by, counter, n, token, reason}] in order. texts: [(who, log with timestamps)], read once per line; increases:
    Meter.increases(). A count of the metric that no WARN line explains is there too, with token None."""
    out, seen = [], set()
    for by, log_text in texts:
        for l in log_text.splitlines():
            c = counter_of(l)
            t = c and stamp(l)
            if t and (by, l) not in seen:
                seen.add((by, l))
                if TOO_MANY in l:
                    out += [{"at": t, "by": by, "counter": c, "n": 1, "token": None, "reason": "too many wait for the server logs"}
                            for _ in range(int(field(l, "inserts") or 1))]
                    continue
                out.append({"at": t, "by": by, "counter": c, "n": 1, "token": field(l, "token"),
                            "reason": field(l, "reason" if c == COUNTER else "why") or NOT_READ})
    free = list(out)
    for t, by, c, n in sorted(increases):
        for _ in range(int(n)):  # the meter looks once a second, and the sink counts before it writes the line
            line = next((x for x in free if (x["by"], x["counter"]) == (by, c) and t - 5 <= x["at"] <= t + 2), None)
            if line:
                free.remove(line)
            else:
                out.append({"at": t, "by": by, "counter": c, "n": 1, "token": None, "reason": NOT_READ})
    return sorted(out, key=lambda x: x["at"])


def judge(found, counts, t0, rule, ends=(), scrapes=(), source="connect"):
    """(problems, counts lost before a scrape). found: spans(); counts: counted(), of the whole run; t0: start of the fault;
    ends: when the stack's Connect ended; scrapes: when Prometheus read its metrics. A count is lost, and no problem, only if
    the sink wrote its WARN line and the process ended before any scrape that came after the count."""
    firing = [a for a in found if a["alert"] == ALERT and a["state"] == "firing"]
    mine = [c for c in counts if c["by"] == source and c["counter"] == COUNTER]
    bad, lost = [], []
    for c in mine:
        t = c["at"]
        if t < t0 or any(a["from"] <= t + rule["within_s"] and a["to"] >= t for a in firing):
            continue
        end = min((e for e in ends if e >= t), default=None)
        if end is not None and c["token"] and not any(t <= s <= end for s in scrapes):
            lost.append({"at": clock(t), "token": c["token"], "reason": c["reason"], "ended_after_s": round(end - t, 1)})
        else:
            bad.append("%s did not fire within %d s of the count at %s (token %s, reason %s)" % (
                ALERT, rule["within_s"], clock(t), c["token"], c["reason"]))
    for a in firing:
        # 2 s: the meter reads the counter once a second
        if not any(c["at"] - 2 <= a["from"] <= c["at"] + rule["window_s"] + rule["within_s"] for c in mine):
            bad.append("%s fired from %s although the sink had counted nothing" % (ALERT, clock(a["from"])))
    return bad, lost


def clock(t):
    return time.strftime("%H:%M:%S", time.gmtime(t))


def unchecked_reasons(counts):
    """{why: n} of the tokens that the sink could not check, figures left out; NOT_READ: lines or counts without a reason."""
    out = {}
    for c in counts:
        if c["counter"] == COUNTERS[1]:
            why = re.sub(r"\d+", "N", c["reason"])
            out[why] = out.get(why, 0) + c["n"]
    return out


def read_alerts(url, t0, t1, step=15):
    q = urllib.parse.urlencode({"query": "ALERTS", "start": "%.0f" % t0, "end": "%.0f" % t1, "step": step})
    with urllib.request.urlopen(url + "/api/v1/query_range?" + q, timeout=100) as r:
        return spans(json.loads(r.read())["data"]["result"], step)


def read_scrapes(url, t0, t1):
    """When Prometheus read the metrics of the stack's Connect, from its raw samples."""
    q = urllib.parse.urlencode({"query": 'up{job="connect"}[%ds]' % (t1 - t0 + 60), "time": "%.3f" % t1})
    with urllib.request.urlopen(url + "/api/v1/query?" + q, timeout=100) as r:
        return sorted(float(t) for s in json.loads(r.read())["data"]["result"] for t, v in s["values"] if v == "1")


def look(url, texts, meter, ends, t0, judged=True):
    """(note, problems) from t0 until now; texts and ends as in counted() and judge(). Waits for a count's time to fire,
    never longer."""
    rule = shipped()
    while True:
        now, counts = time.time(), counted(texts, meter.increases(COUNTERS))
        found, scrapes = read_alerts(url, t0, now), read_scrapes(url, t0, now)
        bad, lost = judge(found, counts, t0, rule, ends, scrapes)
        last = max((c["at"] for c in counts if c["by"] == "connect" and c["counter"] == COUNTER), default=0)
        if not (judged and bad and t0 <= last and now < last + rule["within_s"]):
            break
        time.sleep(3)
    mine = [c for c in counts if c["at"] >= t0]
    note = {"alerts": [dict(a, **{"from": clock(a["from"]), "to": clock(a["to"])}) for a in found],
            "counts": [dict(c, at=clock(c["at"])) for c in mine], "within_s": rule["within_s"],
            "count_lost_before_scrape": lost, "unchecked_reasons": unchecked_reasons(mine)}
    return note, bad if judged else []


def text(note):
    """Lines for the log."""
    out = ["%s %s %s to %s %s" % (a["alert"], a["state"], a["from"], a["to"], json.dumps(a["labels"], sort_keys=True))
           for a in note["alerts"]] or ["no alert was pending or firing"]
    out += ["%s +%d at %s by %s: %s, token %s" % (c["counter"], c["n"], c["at"], c["by"], c["reason"], c["token"]) for c in note["counts"]]
    return out + ["count_lost_before_scrape: token %s, %s, Connect ended %s s after the count" % (
        c["token"], c["reason"], c["ended_after_s"]) for c in note["count_lost_before_scrape"]]


def summary(notes):
    """The run's lines on the counts and SanzuSinkUnverified. notes: the notes of look() of all faults."""
    n = sum(1 for x in notes if any(a["alert"] == ALERT and a["state"] == "firing" for a in x.get("alerts", ())))
    lost = [c for x in notes for c in x.get("count_lost_before_scrape", ())]
    counts = [c for x in notes for c in x.get("counts", ())]
    why = {}
    for x in notes:
        for k, v in x.get("unchecked_reasons", {}).items():
            why[k] = why.get(k, 0) + v
    per = lambda c: "%d (%d of them by a second Connect, which Prometheus does not scrape here)" % (
        len([x for x in counts if x["counter"] == c]), len([x for x in counts if x["counter"] == c and x["by"] != "connect"]))
    return ["%s fired in %d of %d faults" % (ALERT, n, len(notes)) if n else "%s not seen live" % ALERT,
            "rollups_unverified: %s" % per(COUNTER),
            "count_lost_before_scrape: %d%s" % (len(lost), "".join("; token %s, %s, %s s" % (
                c["token"], c["reason"], c["ended_after_s"]) for c in lost)),
            "rollups_unchecked: %s%s" % (per(COUNTERS[1]), "".join("; %s: %d" % kv for kv in sorted(why.items())))]
