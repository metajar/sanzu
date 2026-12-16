"""Static checks of tests/alert_watch.py: no stack, no Prometheus."""
import alert_watch as a


def check(got, want, what):
    if got != want:
        raise SystemExit("alert_watch_selftest: %s: got %r, want %r" % (what, got, want))


CONFIG = "global:\n  scrape_interval: 15s\n  evaluation_interval: 15s\n"
check(a.timing("      - alert: %s\n        expr: increase(x{job=\"c\"}[30m]) > 0\n        for: 1m\n      - alert: B\n        for: 9m\n" % a.ALERT, CONFIG),
      {"window_s": 1800, "within_s": 100}, "timing with `for`")
check(a.timing("      - alert: %s\n        expr: increase(x[30m]) > 0\n      - alert: B\n        for: 9m\n" % a.ALERT, CONFIG)["within_s"], 40,
      "timing: the next rule's `for` is not this rule's")
check(a.shipped()["window_s"], 1800, "the shipped rule")

series = [{"metric": {"__name__": "ALERTS", "alertname": a.ALERT, "alertstate": "firing", "instance": "i"},
           "values": [[100, "1"], [115, "1"], [160, "1"]]}]
check([(s["from"], s["to"], s["labels"]) for s in a.spans(series, 15)], [(100, 115, {"instance": "i"}), (160, 160, {"instance": "i"})], "spans")

rule = {"window_s": 1800, "within_s": 40}
fire = lambda t, to: {"alert": a.ALERT, "state": "firing", "labels": {}, "from": t, "to": to}
count = lambda t, by="connect", c=a.COUNTER: (t, by, c, 1)
bad = lambda found, counts, t0=1000: len(a.judge(found, counts, t0, rule))
check(bad([fire(1030, 1500)], [count(1005)]), 0, "fires in time")
check(bad([fire(1060, 1500)], [count(1005)]), 1, "fires too late")
check(bad([dict(fire(1030, 1500), state="pending")], [count(1005)]), 1, "pending is not firing")
check(bad([fire(1030, 1500)], [count(1005), count(1300)]), 0, "a second count while it fires")
check(bad([fire(1030, 1500)], []), 1, "fires without a count")
check(bad([fire(1000, 1500)], [count(500)]), 0, "fires for an earlier fault's count")
check(bad([], [count(500)]), 0, "an earlier fault's count demands nothing here")
check(bad([], [count(1005, "x-join")]), 0, "a second Connect is not scraped")
check(bad([fire(1030, 1500)], [count(1005, "x-join")]), 1, "a second Connect's count explains nothing")
check(bad([], [count(1005, c=a.COUNTERS[1])]), 0, "unchecked demands no alert")
check(a.unchecked_reasons('level=warning msg="%s why=no log, or none partition=3 day=20261216 shard=0" x\nother' % a.UNCHECKED),
      {"no log, or none": 1}, "unchecked_reasons")
check(a.seen_live([{"alerts": []}]), a.ALERT + " not seen live", "seen_live")


class Meter:
    def increases(self, names):
        return [count(1005)]


a.read_alerts, clock = lambda *_: [], a.time.time
slept = []
a.time = type("T", (), {"time": staticmethod(lambda: 1010 + sum(slept)), "sleep": staticmethod(slept.append),
                        "strftime": staticmethod(a.time.strftime), "gmtime": staticmethod(a.time.gmtime)})
check((len(a.look("", Meter(), 1000)[1]), 1010 + sum(slept) >= 1045, sum(slept) < 40), (1, True, True), "look waits for the rule's time, no longer")
print("alert_watch_selftest: OK")
