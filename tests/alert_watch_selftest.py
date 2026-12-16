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
count = lambda t, by="connect", c=a.COUNTER, token="T": {"at": t, "by": by, "counter": c, "n": 1, "token": token, "reason": "r"}
run = lambda found, counts, **kw: tuple(map(len, a.judge(found, counts, 1000, rule, **kw)))
check(run([fire(1030, 1500)], [count(1005)]), (0, 0), "fires in time")
check(run([fire(1060, 1500)], [count(1005)]), (1, 0), "fires too late")
check(run([dict(fire(1030, 1500), state="pending")], [count(1005)]), (1, 0), "pending is not firing")
check(run([fire(1030, 1500)], [count(1005), count(1300)]), (0, 0), "a second count while it fires")
check(run([fire(1030, 1500)], []), (1, 0), "fires without a count")
check(run([fire(1000, 1500)], [count(500)]), (0, 0), "fires for an earlier fault's count")
check(run([], [count(500)]), (0, 0), "an earlier fault's count demands nothing here")
check(run([], [count(1005, "x-join")]), (0, 0), "a second Connect is not scraped")
check(run([fire(1030, 1500)], [count(1005, "x-join")]), (1, 0), "a second Connect's count explains nothing")
check(run([], [count(1005, c=a.COUNTERS[1])]), (0, 0), "unchecked demands no alert")
# count_lost_before_scrape, and each part of its condition
check(a.judge([], [count(1005)], 1000, rule, ends=[1008], scrapes=[1000, 1020])[1],
      [{"at": "00:16:45", "token": "T", "reason": "r", "ended_after_s": 3}], "lost: ended before the next scrape")
check(run([], [count(1005)], ends=[1008], scrapes=[1006]), (1, 0), "a scrape came after the count")
check(run([], [count(1005)], ends=[900], scrapes=[]), (1, 0), "the process lived on")
check(run([], [count(1005, token=None)], ends=[1008], scrapes=[]), (1, 0), "no WARN line")

W = '2026-12-16T10:00:0%d.5Z time="x" level=warning msg="%s" @service=benthos label=clickhouse'
WHYS = ["the logs do not show a rollup part of the token, nor that every INSERT with it had the same rows (heal: mv_ok)",
        "no log names the creator of the part, and the logs do not show that every INSERT with the token had the same rows",
        "no log has the creation of a raw part (source without event, x), and the claim does not hold it",
        "the logs of every replica of the shard, with an entry for each table, could not be read for 30m0s"]  # as at 2a65f77
TAIL = " partition=3 day=20261216 shard=0 token=flows-raw:3:d20261216:g0:u1:s1of1 %s=--from '2026-12-16 09:00' --to '2026-12-16 10:00'"
lines = [W % (i, a.UNCHECKED + " why=" + w + TAIL % "compare") for i, w in enumerate(WHYS)]
lines += [W % (5, "two INSERTs with one token and different rows: rollup tables hold the rows of another INSERT than raw reason=other_insert "
                  "detail=nothing repairs this: compare the hours" + TAIL % "verify_rollups"), W % (6, "something new" + TAIL % "compare")]
got = a.counted([("connect", "\n".join(lines)), ("connect", lines[0])], [])
check([c["reason"] for c in got], WHYS + ["other_insert", a.NOT_READ], "counted: the reasons")
check({c["token"] for c in got}, {"flows-raw:3:d20261216:g0:u1:s1of1"}, "counted: the token")
check(sum(a.unchecked_reasons(got).values()), 5, "unchecked_reasons")
t = got[4]["at"]
check(t, 1797415205.5, "stamp")
check([c["token"] for c in a.counted([("connect", lines[4])], [(t + 1, "connect", a.COUNTER, 2.0)])][1:], [None], "a count that no line explains")
check(a.unchecked_reasons(a.counted([], [(t, "connect", a.COUNTERS[1], 3.0)])), {a.NOT_READ: 3}, "unchecked without a line")
many = a.counted([("connect", W % (5, a.TOO_MANY + ": too many wait for the server logs inserts=3"))], [(t, "connect", a.COUNTERS[1], 3.0)])
check(a.unchecked_reasons(many), {"too many wait for the server logs": 3}, "one line for many INSERTs")
check(a.counted([("connect", W % (5, "stopping: the rollups of the newest own INSERTs were not compared with raw inserts=3"))], []), [], "a stop does not count")
check(a.summary([{"alerts": [], "counts": [count(1, "j")]}])[:2], [a.ALERT + " not seen live",
      "rollups_unverified: 1 (1 of them by a second Connect, which Prometheus does not scrape here)"], "summary")


class Meter:
    def increases(self, names):
        return [(1005, "connect", a.COUNTER, 1.0)]


a.read_alerts = a.read_scrapes = lambda *_: []
slept = []
a.time = type("T", (), {"time": staticmethod(lambda: 1010 + sum(slept)), "sleep": staticmethod(slept.append),
                        "strftime": staticmethod(a.time.strftime), "gmtime": staticmethod(a.time.gmtime)})
check((len(a.look("", [], Meter(), [], 1000)[1]), 1010 + sum(slept) >= 1045, sum(slept) < 40), (1, True, True), "look waits for the rule's time, no longer")
print("alert_watch_selftest: OK")
