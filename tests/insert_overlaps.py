#!/usr/bin/env python3
"""Tokens that more than one INSERT of the sink used, from query_log and part_log of every replica (read-only).

While a partition changes hands two Connects can send one deduplication token with different rows. Raw keeps one
of the INSERTs, but each rollup deduplicates for itself and can keep the other one's rows: the rollup is then
wrong although no INSERT failed. This counts how often that happened:

  1. tokens used by INSERTs of two different processes;
  2. of those, the ones whose INSERTs had different row counts;
  3. of those, the ones where raw and a rollup were created by different INSERTs (each is printed).

tests/insert_faults.py prints it for every fault (note "overlaps"), tests/handover_load.py for its run. By hand,
over the logs of a running stack (this checkout's .env; SANZU_SHARDS=2 for two shards):

  python3 tests/insert_overlaps.py [--since EPOCH] [--until EPOCH] [--json FILE]     (default: the last 24 h)

How it decides:
  process   the random part of the sink's query id, sanzu-sink-<process>-<n>-l<weights>-r<rows>x<hash of the rows>; a sink
            before 0.2.0 wrote only the first two
  created   the INSERT's NewPart row in part_log has error 0 (389: ClickHouse dropped the part as a duplicate). An
            INSERT forwarded to another server has another query id there: initial_query_id leads back
  rows      of the raw part the INSERT wrote, dropped or not; without one read_rows / 6 (the block is read once for
            raw and once per rollup), only for an INSERT that finished and was not forwarded
Equal row counts are taken as equal rows; the logs cannot prove that. A server that was killed has lost the last
seconds of its logs: such tokens are under "not decidable", or not seen at all ("restarted" names the server).
"""
import argparse
import gzip
import json
import os
import re
import sys
import time

RAW = "flows_local"
ROLLUPS = ("flows_1m_local", "flows_5m_local", "flows_1h_local", "flows_distinct_5m_local", "flows_distinct_1h_local")
TABLES = (RAW,) + ROLLUPS
DEDUPLICATED = 389  # INSERT_WAS_DEDUPLICATED
SINK_TOKEN = re.compile(r"^[^:]+:\d+:d\d{8}:g\d+:u\d+:s\d+of\d+$")
QID = re.compile(r"^sanzu-sink-([0-9a-f]+)-\d+(?:-l(\d+(?:\.\d+)*)-r(\d+)x([0-9a-f]{16}))?$")  # enrichers/sink/queryid.go
LISTED = 50  # tokens listed per kind


def collect(rows, system_on, replicas, since, until):
    """(queries, parts, servers started inside the window) from every replica; fails if one does not answer.
    rows(sql): TSV rows through clickhouse-01; system_on(replica, statement): a SYSTEM statement there."""
    queries, parts, restarted = [], [], []
    for r in replicas:
        system_on(r, "SYSTEM FLUSH LOGS")
        if int(rows("SELECT toUnixTimestamp(now()) - uptime() FROM remote('%s', system.one)" % r)[0][0]) > since:
            restarted.append(r)
        # one minute of margin on both sides: a part or a query of the window can be logged just outside it
        when = ("event_date >= toDate(toDateTime(%d)) AND event_time >= toDateTime(%d) AND event_time <= toDateTime(%d)"
                % (since - 60, since - 60, until + 60))
        for qid, init, tok, typ, start, ms, read, addr in rows(
                "SELECT query_id, initial_query_id, Settings['insert_deduplication_token'], toString(type), "
                "toUnixTimestamp64Micro(query_start_time_microseconds), query_duration_ms, read_rows, toString(address) "
                "FROM remote('%s', system.query_log) WHERE %s AND query_kind = 'Insert' AND "
                "(user = 'sanzu_ingest' OR initial_user = 'sanzu_ingest')" % (r, when)):
            queries.append(dict(host=r, qid=qid, init=init or qid, token=tok, type=typ, start=int(start) / 1e6, ms=int(ms),
                                read_rows=int(read), address=addr))
        for table, qid, error, n, at in rows(
                "SELECT table, query_id, error, rows, toUnixTimestamp64Micro(event_time_microseconds) "
                "FROM remote('%s', system.part_log) WHERE %s AND database = 'sanzu' AND event_type = 'NewPart' AND "
                "query_id != '' AND table IN (%s)" % (r, when, ", ".join("'%s'" % t for t in TABLES))):
            parts.append(dict(host=r, table=table, qid=qid, error=int(error), rows=int(n), at=int(at) / 1e6))
    return queries, parts, restarted


def pct(values, p):
    v = sorted(values)
    return round(v[min(len(v) - 1, int(round(p / 100.0 * (len(v) - 1))))], 1) if v else None


def spread(values):
    return {"n": len(values), "p50": pct(values, 50), "p99": pct(values, 99), "max": pct(values, 100)}


def merge(queries, parts):
    """{initial query id: one INSERT as its client sent it}, and the raw parts created by a query that is not logged."""
    inserts, root = {}, {}
    for q in queries:
        root[q["qid"]] = q["init"]
        if q["qid"] != q["init"]:
            continue
        i = inserts.setdefault(q["qid"], {"qid": q["qid"], "type": "QueryStart", "made": {}, "dropped": {}, "raw_rows": 0,
                                          "forwarded": False})
        if q["type"] != "QueryStart" or i["type"] == "QueryStart":
            i.update((k, q[k]) for k in ("token", "type", "start", "ms", "read_rows", "address", "host"))
    unknown = 0
    for q in queries:
        if q["qid"] != q["init"] and q["init"] in inserts:
            inserts[q["init"]]["forwarded"] = True
    for p in parts:
        i = inserts.get(root.get(p["qid"], p["qid"]))
        if i is None:
            unknown += p["table"] == RAW and p["error"] == 0
            continue
        if p["table"] == RAW and p["error"] in (0, DEDUPLICATED):
            i["raw_rows"] += p["rows"]
        if p["error"] == 0:
            i["made"][p["table"]] = max(p["at"], i["made"].get(p["table"], 0))
        elif p["error"] == DEDUPLICATED:
            i["dropped"][p["table"]] = max(p["at"], i["dropped"].get(p["table"], 0))
    for i in inserts.values():
        m = QID.match(i["qid"])
        i["process"] = m.group(1) if m else None
        by_read = (i["read_rows"] // len(TABLES) if i["type"] == "QueryFinish" and not i["forwarded"]
                   and i["read_rows"] and i["read_rows"] % len(TABLES) == 0 else None)
        i["layout"], said, i["hash"] = (m.group(2), int(m.group(3) or 0), m.group(4)) if m else (None, 0, None)
        i["sources_differ"] = len({n for n in (i["raw_rows"], by_read, said) if n}) > 1
        i["rows"], i["rows_from"] = ((i["raw_rows"], "part_log") if i["raw_rows"] else
                                     (said, "query_id") if said else
                                     (by_read, "read_rows") if by_read else (None, "unknown"))
    return inserts, unknown


def starved(queries, parts, before=float("inf")):
    """Tokens whose raw part was created while some rollup got no part from any INSERT of the token. A token with an INSERT
    that started after `before` is left out: it may still be writing."""
    made, inserts = {}, [i for i in merge(queries, parts)[0].values() if i["process"]]
    running = {i["token"] for i in inserts if i["start"] > before}
    for i in inserts:
        if i["token"] not in running:
            # dropped as a duplicate: some part of this token is there, see maker_not_logged
            made.setdefault(i["token"], set()).update(i["made"], [t for t in i["dropped"] if t != RAW])
    return sorted(t for t, tables in made.items() if RAW in tables and tables != set(TABLES))


def handovers(sent):
    """Changes of the process that writes a partition, per partition in the order the INSERTs started. The gap runs
    from the end of the previous owner's last INSERT to the start of the new one's; below 0 they ran at the same time."""
    gaps, each, partitions = [], [], {}
    for i in sorted(sent, key=lambda i: i["start"]):
        partitions.setdefault(i["token"].split(":")[1], []).append(i)
    for seq in partitions.values():
        end = {}
        for a, b in zip([None] + seq, seq):
            if a is not None and a["process"] != b["process"]:
                gaps.append(1000 * (b["start"] - end[a["process"]]))
                each.append([int(b["token"].split(":")[1]), round(b["start"], 3)])
            end[b["process"]] = max(end.get(b["process"], 0), b["start"] + b["ms"] / 1e3)
    return {"n": len(gaps), "at_the_same_time": sum(g < 0 for g in gaps), "gap_ms": spread(gaps),
            "each": each}


def with_backlog(each, changes, lags, least, fresh=20):
    """How many hand-overs met a backlog. each: handovers()["each"]; changes: times at which a join or a leave began; lags:
    [(time, {partition: records not committed})]. The last reading before the new owner's first INSERT, at most `fresh` s
    old, must show at least `least` records. A partition counts once per change: two owners whose INSERTs alternate during
    one change are one hand-over. Without such a reading it is counted apart, as unknown."""
    seen, met, unknown = set(), 0, 0
    for p, at in sorted(each, key=lambda x: x[1]):
        begun = max([c for c in changes if c <= at], default=None)
        if begun is None or (begun, p) in seen:
            continue
        seen.add((begun, p))
        last = max((x for x in lags if x[0] <= at), key=lambda x: x[0], default=None)
        if last is None or at - last[0] > fresh or p not in last[1]:
            unknown += 1
        else:
            met += last[1][p] >= least
    return {"n": len(seen), "with_backlog": met, "backlog_unknown": unknown}


def meetings(used):
    """Pairs of INSERTs of two processes with one token (used: in the order they reached the server) that met: the second
    arrived before the first had written its last rollup part (or ended, if it wrote none). Only these can split. Each:
    [arrival of the second, ms it came before that moment, did raw's part exist by then, were both on the same server]."""
    out = []
    for n, a in enumerate(used):
        at = {t: x for m in (a["made"], a["dropped"]) for t, x in m.items()}
        last = max([at[t] for t in ROLLUPS if t in at], default=a["start"] + a["ms"] / 1e3)
        out += [[round(b["start"], 3), round(1000 * (last - b["start"]), 1), at.get(RAW, float("inf")) <= b["start"], a["host"] == b["host"]]
                for b in used[n + 1:] if b["process"] != a["process"] and b["start"] < last]
    return out


def by_kind(o, begins):
    """{kind of change: [pairs that met, of them with raw's part already there, wrong rollups]}. begins: [(time, kind)] of
    the changes; what happened belongs to the last change that had begun when the (second) INSERT arrived."""
    out = {}
    for at, cell in [(m[1], 0) for m in o["met"]] + [(m[1], 1) for m in o["met"] if m[3]] + [(w[1], 2) for w in o["wrong_at"]]:
        kind = max([(b, k) for b, k in begins if b <= at], default=(0, "before the first change"))[1]
        out.setdefault(kind, [0, 0, 0])[cell] += 1
    return out


def at_pauses(queries, parts, pauses):
    """What the new owner did at each pause of Keeper. pauses: [{begun, paused, back, ip of the new owner}]. Per pause: the
    partitions it wrote first after `begun` until 60 s after Keeper was back (hand-overs), those it sent an INSERT for while
    Keeper was paused, the pairs that met (meetings()), and how many of those the old owner's INSERT outlived Keeper's return."""
    sent = [i for i in merge(queries, parts)[0].values() if i["process"] and i["token"].count(":") >= 2]
    out = []
    for z in pauses:
        new = [i for i in sent if i["address"].endswith(":" + z["ip"]) and z["begun"] <= i["start"] <= z["back"] + 60]
        during = [i for i in new if z["paused"] <= i["start"] <= z["back"]]
        met = after = 0
        for i in new:
            for a in sent:
                if a["token"] == i["token"] and a["process"] != i["process"] and a["start"] <= i["start"]:
                    hit = bool(meetings([a, i]))
                    met += hit
                    after += hit and a["start"] + a["ms"] / 1e3 > z["back"]
        out.append({"handovers": len({i["token"].split(":")[1] for i in new}),
                    "sent_while_paused": len({i["token"].split(":")[1] for i in during}),
                    "first_sent_after_s": round(min(i["start"] for i in new) - z["paused"], 1) if new else None,
                    "paused_s": round(z["back"] - z["paused"], 1), "met": met, "old_insert_ended_after_return": after})
    return out


def classify(queries, parts, since=0, until=float("inf"), several=None):
    """The figures, from what collect() returns. A token counts if one of its INSERTs started in the window. The list
    `several` gets every token with more than one INSERT: its INSERTs, with the time of each part created or dropped."""
    inserts, unknown = merge(queries, parts)
    sent = [i for i in inserts.values() if i["process"] and i["token"].count(":") >= 2]
    tokens = {}
    for i in sent:
        tokens.setdefault(i["token"], []).append(i)
    tokens = {t: sorted(v, key=lambda i: i["start"]) for t, v in tokens.items()
              if any(since <= i["start"] <= until for i in v)}
    sent = [i for v in tokens.values() for i in v]
    out = {"inserts": len(sent), "tokens": len(tokens), "processes": len({i["process"] for i in sent}),
           "rows_by_hash": sum(bool(i["hash"]) for i in sent), "layouts": sorted({i["layout"] or "not named" for i in sent}),
           "not_the_sinks": len(inserts) - len([i for i in inserts.values() if i["process"]]),
           "raw_parts_of_unlogged_queries": unknown,
           # an INSERT with a token of the sink under another query id would be missing from the counts: must be 0
           "sink_tokens_under_other_ids": sum(not i["process"] and bool(SINK_TOKEN.match(i["token"])) for i in inserts.values()), "handovers": handovers(sent),
           "rows_from": {k: sum(i["rows_from"] == k for i in sent) for k in ("part_log", "query_id", "read_rows", "unknown")},
           "rows_sources_differ": sum(i["sources_differ"] for i in sent),
           "inserts_by_address": {a: sum(i["address"] == a for i in sent) for a in sorted({i["address"] for i in sent})},
           "sent_again_by_the_same_process": 0, "two_processes": 0, "different_rows": 0, "split": 0,
           "equal_rows_split": 0, "same_process_split": 0, "rollup_without_a_part": 0, "maker_not_logged": 0, "created_twice": 0,
           "not_decidable": 0, "met": [], "wrong": {}, "wrong_at": [], "split_flows": {}, "split_tokens": [], "other_tokens": []}
    # how long after raw the rollup parts of one INSERT that created all six came: the gap another INSERT can get into
    whole = [i["made"] for i in sent if set(i["made"]) == set(TABLES)]
    out["raw_to_first_rollup_ms"] = spread([1000 * (min(m[t] for t in ROLLUPS) - m[RAW]) for m in whole])
    out["raw_to_last_rollup_ms"] = spread([1000 * (max(m[t] for t in ROLLUPS) - m[RAW]) for m in whole])
    for token, used in sorted(tokens.items()):
        if len(used) < 2:
            continue
        if several is not None:
            several.append({"token": token, "inserts": used})
        out["met"] += [[int(token.split(":")[1])] + m for m in meetings(used)]
        makers = {t: [i for i in used if t in i["made"]] for t in TABLES}
        out["created_twice"] += any(len(m) > 1 for m in makers.values())
        split = [t for t in ROLLUPS if makers[RAW] and makers[t]
                 and {i["qid"] for i in makers[t]} != {i["qid"] for i in makers[RAW]}]
        # an INSERT that its time limit ends right after a commit has no part_log row for that part. A later INSERT whose
        # block was dropped there proves that the part exists (seen 2026-12-16); who made it, the logs do not say
        hidden = [t for t in ROLLUPS if makers[RAW] and not makers[t] and any(t in i["dropped"] for i in used)]
        lacking = [t for t in ROLLUPS if makers[RAW] and not makers[t] and t not in hidden]
        out["maker_not_logged"] += bool(hidden)
        out["rollup_without_a_part"] += bool(lacking)
        two = len({i["process"] for i in used}) > 1
        # the rows themselves where every query id names them, else their number
        by = "hash" if all(i["hash"] for i in used) else "rows"
        differ = len({i[by] for i in used if i[by] is not None}) > 1
        unsure = not makers[RAW] or (not differ and any(i[by] is None for i in used))
        out["two_processes" if two else "sent_again_by_the_same_process"] += 1
        kind = None
        if two:
            out["different_rows"] += differ
            out["not_decidable"] += unsure
            kind = "split" if split and differ else "equal_rows_split" if split and not unsure else None
        elif split:
            kind = "same_process_split"
        if kind:
            out[kind] += 1
        if not (kind or lacking or hidden or (two and unsure)):
            continue
        first = makers[RAW][0] if makers[RAW] else None
        entry = {"token": token, "kind": kind or (
            "maker_not_logged" if hidden and not lacking else "not_decidable" if unsure else "rollup_without_a_part"), "inserts": [
            {k: i[k] for k in ("qid", "type", "rows", "rows_from", "ms", "address", "host")}
            | {"start": round(i["start"], 3), "created": sorted(i["made"]), "dropped": sorted(i["dropped"])} for i in used],
            "rollups": {}}
        for t in split:
            m = makers[t][0]
            entry["by"] = by
            if m["hash"] and first["hash"] and m["hash"] != first["hash"] and m["rows"] == first["rows"]:
                entry["rollups"][t] = {"other_rows": True}
            flows = m["rows"] - first["rows"] if None not in (m["rows"], first["rows"]) else None
            entry["rollups"][t] = {**entry["rollups"].get(t, {}), "by": m["qid"], "ms_after_raw": round(1000 * (m["made"][t] - first["made"][RAW]), 1),
                                   "flows_against_raw": flows}
            if kind == "split" and flows:
                out["split_flows"][t] = out["split_flows"].get(t, 0) + flows
        if lacking:
            entry["without_a_part"] = lacking
        if hidden:
            entry["maker_not_logged"] = hidden
        # a rollup that holds other flows than raw for the token: created by an INSERT with fewer or more rows, or by none
        for t, how in [(t, "short" if r["flows_against_raw"] < 0 else "over") for t, r in entry["rollups"].items()
                       if r["flows_against_raw"]] + [(t, "other rows") for t, r in entry["rollups"].items() if r.get("other_rows")] + [(t, "without a part") for t in lacking]:
            of = out["wrong"].setdefault(t, {"short": 0, "over": 0, "other rows": 0, "without a part": 0})
            of[how] += 1
            out["wrong_at"].append([int(token.split(":")[1]), round(used[1]["start"], 3), t, how])
        listed = out["split_tokens" if kind == "split" else "other_tokens"]
        if len(listed) < LISTED:
            listed.append(entry)
    return out


def evaluate(rows, system_on, replicas, since, until, save=None):
    """The figures of a window. save: a path; the log rows go to <save>.rows.json.gz before they are judged (so that
    they can be judged again once the stack is gone: --rows), each token with several INSERTs to <save>.tokens.jsonl."""
    queries, parts, restarted = collect(rows, system_on, replicas, int(since), int(until))
    if save:
        os.makedirs(os.path.dirname(os.path.abspath(save)), exist_ok=True)
        with gzip.open(save + ".rows.json.gz", "wt") as fh:
            json.dump(dict(queries=queries, parts=parts, restarted=restarted, since=since, until=until), fh)
    return judge(queries, parts, restarted, since, until, save)


def judge(queries, parts, restarted, since, until, save=None):
    several = []
    out = dict(classify(queries, parts, since, until, several), restarted=restarted)
    if save:
        with open(save + ".tokens.jsonl", "w") as fh:
            for s in several:
                fh.write(json.dumps(s) + "\n")
    return out


def clock(t):
    return time.strftime("%H:%M:%S", time.gmtime(t)) + ".%03d" % (int(t * 1000) % 1000)


def text(o):
    """The figures as lines."""
    h, a, b = o["handovers"], o["raw_to_first_rollup_ms"], o["raw_to_last_rollup_ms"]
    out = ["tokens used by INSERTs of two processes %d; of those with different rows %d; of those raw and a rollup "
           "created by different INSERTs %d%s" % (
               o["two_processes"], o["different_rows"], o["split"], "" if not o["split_flows"] else
               " (flows against raw: %s)" % ", ".join("%s %+d" % kv for kv in sorted(o["split_flows"].items()))),
           "among %d INSERTs, %d tokens, %d processes, %d hand-overs of a partition (%d with both at the same time; gap ms "
           "p50 %s, max %s)" % (o["inserts"], o["tokens"], o["processes"], h["n"], h["at_the_same_time"], h["gap_ms"]["p50"],
                                h["gap_ms"]["max"]),
           "raw part to the same INSERT's rollup parts, ms: first p50 %s p99 %s max %s, last p50 %s p99 %s max %s (%d INSERTs)"
           % (a["p50"], a["p99"], a["max"], b["p50"], b["p99"], b["max"], a["n"]),
           "beside them: not decidable %d, split with the same rows (a heal) %d, split within one process %d, sent again "
           "by the same process %d, a rollup without a part %d, a rollup part whose maker is not logged %d, a table with two created parts %d" % (
               o["not_decidable"], o["equal_rows_split"], o["same_process_split"], o["sent_again_by_the_same_process"],
               o["rollup_without_a_part"], o["maker_not_logged"], o["created_twice"])]
    out.append("INSERTs of two processes with one token that met (the second arrived before the first one's last rollup part): "
               "%d (%d on the same server), in %d of them raw's part was already there (%d on the same server)%s" % (
                   len(o["met"]), sum(m[4] for m in o["met"]), sum(m[3] for m in o["met"]), sum(m[3] and m[4] for m in o["met"]), "" if o["met"] else ": THE CASE WAS NOT TESTED"))
    out.append("wrong rollups among the tokens with several INSERTs: %s (%s)" % ("; ".join("%s %s" % (t, ", ".join("%s %d" % kv for kv in n.items() if kv[1]))
                                    for t, n in sorted(o["wrong"].items())) or "0",
                                    "by the hash of the rows in the query id, layouts %s" % ", ".join(o["layouts"])
                                    if o["inserts"] and o["rows_by_hash"] == o["inserts"] else
                                    "by row counts for %d of %d INSERTs: equal counts with other rows show only in a comparison of bytes "
                                    "and packets" % (o["inserts"] - o["rows_by_hash"], o["inserts"])))
    if o["sink_tokens_under_other_ids"] or o["rows_sources_differ"] or o["rows_from"]["unknown"] or o["raw_parts_of_unlogged_queries"] or o.get("restarted"):
        out.append("limits: row count unknown for %d INSERTs, part_log, query id and read_rows disagree for %d, raw parts of unlogged "
                   "queries %d, sink tokens under other query ids %d, restarted inside the window: %s" % (
                       o["rows_from"]["unknown"], o["rows_sources_differ"], o["raw_parts_of_unlogged_queries"],
                       o["sink_tokens_under_other_ids"],
                       ", ".join(o.get("restarted") or ()) or "none"))
    for e in o["split_tokens"]:
        out.append("SPLIT %s: %s; %s" % (e["token"], "; ".join(
            "%s %s rows, sent %s, %d ms, %s, created %s" % (
                i["qid"], i["rows"], clock(i["start"]), i["ms"], i["type"], ",".join(i["created"]) or "nothing")
            for i in e["inserts"]), "; ".join("%s by %s %+.1f ms after raw" % (t, r["by"], r["ms_after_raw"])
                                             for t, r in sorted(e["rollups"].items()))))
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--since", type=float, default=time.time() - 86400)
    p.add_argument("--until", type=float, default=time.time())
    p.add_argument("--json")
    p.add_argument("--save", help="path prefix for the log rows and the list of tokens with several INSERTs")
    p.add_argument("--rows", help="judge a saved .rows.json.gz again instead of asking the servers")
    a = p.parse_args()
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import insert_faults as f
    if a.rows:
        with gzip.open(a.rows, "rt") as fh:
            o = judge(**json.load(fh), save=a.save)
    else:
        o = evaluate(f.rows, f.system_on, f.REPLICAS, a.since, a.until, a.save)
    print("\n".join(text(o)))
    if a.json:
        with open(a.json, "w") as fh:
            json.dump(o, fh, indent=1)


if __name__ == "__main__":
    main()
