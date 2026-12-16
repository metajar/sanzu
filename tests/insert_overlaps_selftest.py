#!/usr/bin/env python3
"""Selftest of insert_overlaps (no Docker): which tokens count, from made-up log rows. Quiet on success."""
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import insert_overlaps as o  # noqa: E402

fails = []
A, B = "sanzu-sink-aaaaaaaaaaaa-1", "sanzu-sink-bbbbbbbbbbbb-1"
TOKEN = "flows-raw:3:d20261216:g0:u7:s1of1"


def check(got, want, what):
    if got != want:
        fails.append("%s: got %r, want %r" % (what, got, want))


def q(qid, start, rows=0, token=TOKEN, init=None, type="QueryFinish", host="ch1", ms=100):
    return dict(host=host, qid=qid, init=init or qid, token=token, type=type, start=start, ms=ms, read_rows=rows * 6,
                address="::1")


def p(qid, at, rows, tables=o.TABLES, error=0, host="ch1"):
    return [dict(host=host, table=t, qid=qid, error=error, rows=rows, at=at + k / 1000) for k, t in enumerate(tables)]


def nested(queries, parts, **kw):
    r = o.classify(queries, parts, **kw)
    return (r["two_processes"], r["different_rows"], r["split"]), r


late = o.ROLLUPS[2:]
early = (o.RAW,) + o.ROLLUPS[:2]
# A creates raw and two rollups, B the other three: the case this is for
split = (p(A, 10.05, 21, early) + p(A, 10.2, 21, late, 389) + p(B, 10.06, 16, early, 389) + p(B, 10.1, 16, late))
got, r = nested([q(A, 10, 21), q(B, 10.01, 16)], split)
check(got, (1, 1, 1), "split")
check(r["split_flows"], {t: -5 for t in late}, "split: flows against raw")
check(r["wrong"], {t: {"short": 1, "over": 0, "other rows": 0, "without a part": 0} for t in late}, "split: wrong rollups")
check(o.with_backlog([[1, 10], [1, 11], [2, 12], [3, 13], [1, 60], [4, 5], [2, 99]], [8, 50], [(9, {1: 400, 2: 0, 3: 400}), (55, {1: 400})],
                     333), {"n": 5, "with_backlog": 3, "backlog_unknown": 1}, "with_backlog")
check(sorted(r["split_tokens"][0]["rollups"]), sorted(late), "split: the rollups named")
check((r["handovers"]["n"], r["handovers"]["at_the_same_time"]), (1, 1), "split: one hand-over, both at the same time")
check(sum("SPLIT" in l for l in o.text(dict(r, restarted=[]))), 1, "split: printed")
# the same on two servers, B's INSERT forwarded: its parts carry the forwarded query's id
fwd = [dict(x, qid="1234-abcd", host="ch3") if x["qid"] == B else x for x in split]
got, r = nested([q(A, 10, 21), q(B, 10.01, 16), q("1234-abcd", 10.02, 16, token="", init=B, host="ch3")], fwd)
check(got, (1, 1, 1), "split, forwarded")
check(r["raw_parts_of_unlogged_queries"], 0, "split, forwarded: every part has its query")
# a process that sends its own token again
got, r = nested([q(A, 10, 21, type="ExceptionWhileProcessing"), q(A[:-1] + "2", 11, 21)],
                p(A, 10.05, 21) + p(A[:-1] + "2", 11.05, 21, error=389))
check((got, r["sent_again_by_the_same_process"], r["handovers"]["n"]), ((0, 0, 0), 1, 0), "same process")
# a heal: raw by A, whose rollup pushes failed; B sends the same rows again
got, r = nested([q(A, 10, 21, type="ExceptionWhileProcessing"), q(B, 20, 21)],
                p(A, 10.05, 21, (o.RAW,)) + p(B, 20.05, 21, (o.RAW,), 389) + p(B, 20.06, 21, o.ROLLUPS))
check((got, r["equal_rows_split"]), ((1, 0, 0), 1), "heal")
# other rows, but one INSERT created all six
got, r = nested([q(A, 10, 21), q(B, 20, 16)], p(A, 10.05, 21) + p(B, 20.05, 16, error=389))
check((got, r["not_decidable"], r["other_tokens"]), ((1, 1, 0), 0, []), "different rows, not split")
check(r["raw_to_last_rollup_ms"]["n"], 1, "only an INSERT that created all six counts for the delay")
# the dropped INSERT has no part_log row: read_rows / 6
got, r = nested([q(A, 10, 21), q(B, 20, 16)], p(A, 10.05, 21))
check((got, r["rows_from"]), ((1, 1, 0), {"part_log": 1, "query_id": 0, "read_rows": 1, "unknown": 0}), "rows from read_rows")
# nothing is known of the INSERT that created raw (a killed server lost its log)
got, r = nested([q(A, 10, 0, type="QueryStart"), q(B, 20, 16)], p(B, 20.05, 16, error=389))
check((got, r["not_decidable"]), ((1, 0, 0), 1), "log lost")
got, r = nested([q(B, 20, 16)], p(A, 10.05, 21) + p(B, 20.05, 16, error=389))
check(r["raw_parts_of_unlogged_queries"], 1, "a raw part whose query is not logged")
check(o.starved([q(A, 10, 21)], p(A, 10.05, 21, early)), [TOKEN], "starved")
check(o.starved([q(A, 10, 21)], p(A, 10.05, 21, early), before=9), [], "starved: may still be writing")
check(o.starved([q(A, 10, 21), q(B, 20, 21)], p(A, 10.05, 21, early) + p(B, 20, 21, late)), [], "starved: the other INSERT filled it")
def met(b_start, first=p(A, 10.05, 21, early) + p(A, 10.9, 21, late)):
    return [m[2:] for m in o.classify([q(A, 10, 21, ms=1000), q(B, b_start, 16)], first)["met"]]


check((met(10.5), met(10.01), met(10.95), met(30)), ([[402.0, True, True]], [[892.0, False, True]], [], []), "met")
cut = p(A, 10.05, 21, early) + p(A, 20, 21, early + late[:1], error=o.DEDUPLICATED) + p(A, 20, 21, late[1:])
r = o.classify([q(A, 10, 21)], cut)
check((r["rollup_without_a_part"], r["maker_not_logged"], r["wrong"], o.starved([q(A, 10, 21)], cut)), (0, 0, {}, []), "one INSERT: nothing")
cut = p(A, 10.05, 21, early) + p(B, 20, 21, early + late[:1], error=o.DEDUPLICATED) + p(B, 20, 21, late[1:])
r = o.classify([q(A, 10, 21), q(B, 20, 21)], cut)
check((r["rollup_without_a_part"], r["maker_not_logged"], r["wrong"], o.starved([q(A, 10, 21), q(B, 20, 21)], cut)), (0, 1, {}, []),
      "a part whose NewPart is not logged, but which dropped a later block")
check(o.by_kind({"met": [[1, 5, 9, True], [1, 15, 9, False]], "wrong_at": [[1, 15, "t", "short"]]}, [(1, "join"), (10, "kill")]),
      {"join": [1, 1, 0], "kill": [1, 0, 1]}, "by_kind")
check(len(met(10.5, [])), 1, "met: the first one wrote nothing, its end counts")
# query ids of 0.2.0: the rows are compared by their hash. The example is the one of enrichers/sink/queryid_test.go's form
NA, NB = ("sanzu-sink-%s-7-l1.3-r%dx%s" % (c * 12, 21, h * 16) for c, h in (("a", "1"), ("b", "2")))
r = o.classify([q(NA, 10, 21), q(NB, 10.2, 21)], p(NA, 10.05, 21, early) + p(NB, 10.6, 21, late))
check((r["two_processes"], r["different_rows"], r["split"], r["rows_by_hash"], r["layouts"]), (1, 1, 1, 2, ["1.3"]), "hash: equal counts, other rows")
check(r["wrong"], {t: {"short": 0, "over": 0, "other rows": 1, "without a part": 0} for t in late}, "hash: wrong rollups")
NB = NB.replace("2" * 16, "1" * 16)
r = o.classify([q(NA, 10, 21), q(NB, 10.2, 21)], p(NA, 10.05, 21, early) + p(NB, 10.6, 21, late))
check((r["different_rows"], r["equal_rows_split"], r["wrong"]), (0, 1, {}), "hash: the same rows")
r = o.classify([q(NA, 10, 0, type="ExceptionWhileProcessing")], [])
check((r["inserts"], r["rows_from"]["query_id"], r["rows_from"]["unknown"]), (1, 1, 0), "hash: a failed INSERT says its rows too")
go = open(os.path.join(os.path.dirname(os.path.abspath(o.__file__)), "..", "enrichers", "sink", "queryid.go")).read()
check(all(x in go for x in ('"sanzu-sink-%s-%d-l%s-r%dx%s"', "[0-9a-f]{16}")), True, "queryid.go still writes the form that QID reads")
pause = [{"begun": 5, "paused": 9, "back": 12, "ip": "1.2.3.4"}]
old, new = q(A, 8.9, 21, ms=4000), dict(q(B, 11, 16), address="::ffff:1.2.3.4")
r = o.at_pauses([old, new], p(A, 12.1, 21), pause)
check(r, [{"handovers": 1, "sent_while_paused": 1, "first_sent_after_s": 2, "paused_s": 3, "met": 1, "old_insert_ended_after_return": 1}], "at_pauses")
r = o.at_pauses([old, dict(new, start=14)], p(A, 12.1, 21), pause)[0]
check((r["handovers"], r["sent_while_paused"], r["met"]), (1, 0, 0), "at_pauses: sent after Keeper was back")
# raw was created, a rollup by nobody; the same token on another shard is another token
got, r = nested([q(A, 10, 21), q(B, 20, 16), q(A[:-1] + "2", 10, 5, token=TOKEN.replace("s1of1", "s2of2"))],
                p(A, 10.05, 21, early) + p(B, 20.05, 16, (o.RAW,), 389))
check((got, r["rollup_without_a_part"], r["tokens"]), ((1, 1, 0), 1, 2), "a rollup without a part")
# INSERTs of the harness itself, and tokens outside the window
got, r = nested([q("x", 10, 21), q("y", 11, 16)], p("x", 10.05, 21))
check((got, r["not_the_sinks"], r["inserts"]), ((0, 0, 0), 2, 0), "not the sink's")
check(nested([q(A, 10, 21), q(B, 10.01, 16)], split, since=100)[0], (0, 0, 0), "outside the window")
# QueryStart and QueryFinish of one INSERT are one INSERT
got, r = nested([q(A, 10, 0, type="QueryStart"), q(A, 10, 21)], p(A, 10.05, 21))
check((r["inserts"], r["rows_sources_differ"]), (1, 0), "start and finish")
# hand-overs: A, B, A on one partition; another partition stays with A
seq = [q("sanzu-sink-%s-%d" % (c * 12, n), n, 6, token="flows-raw:%d:d1:g0:u%d:s1of1" % (part, n))
       for n, (c, part) in enumerate([("a", 1), ("b", 1), ("a", 1), ("a", 2), ("a", 2)], 1)]
check(o.classify(seq, [])["handovers"]["n"], 2, "hand-overs")
check(o.classify([], [])["inserts"], 0, "no rows")
o.text(dict(o.classify([], []), restarted=["ch1"]))


# collect: every replica is flushed first, columns end up in their places
def rows(sql):
    if "uptime()" in sql:
        return [["50" if "'ch2'" in sql else "5"]]
    if "query_log" in sql:
        return [[A, "", TOKEN, "QueryFinish", "10000000", "100", "126", "::1"]] if "'ch1'" in sql else []
    return [["flows_local", A, "0", "21", "10050000"]] if "'ch1'" in sql else []


flushed = []
r = o.evaluate(rows, lambda host, s: flushed.append((host, s)), ("ch1", "ch2"), 9, 60)
check(flushed, [("ch1", "SYSTEM FLUSH LOGS"), ("ch2", "SYSTEM FLUSH LOGS")], "flush")
check((r["inserts"], r["rows_from"]["part_log"], r["rows_sources_differ"], r["restarted"]), (1, 1, 0, ["ch2"]), "collect")

# what is saved: the rows, which give the same figures again, and every token with several INSERTs
check(o.classify([q("x", 10, 21)], [])["sink_tokens_under_other_ids"], 1, "a sink token under another query id")
with tempfile.TemporaryDirectory() as tmp:
    o.collect = lambda *a: ([q(A, 10, 21), q(B, 10.01, 16)], split, [])
    first = o.evaluate(None, None, (), 9, 60, tmp + "/x")
    with o.gzip.open(tmp + "/x.rows.json.gz", "rt") as fh:
        check(o.judge(**json.load(fh)), first, "judged again from the saved rows")
    saved = [json.loads(l) for l in open(tmp + "/x.tokens.jsonl")]
    check([(s["token"], len(s["inserts"]), sorted(s["inserts"][0]["dropped"])) for s in saved], [(TOKEN, 2, sorted(late))],
          "the token list")

if fails:
    sys.exit("insert_overlaps_selftest: FAIL\n  " + "\n  ".join(fails))
print("insert_overlaps_selftest: OK")
