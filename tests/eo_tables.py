#!/usr/bin/env python3
"""Markdown result tables for docs/benchmarks/insert-faults.md from REPORT_JSON files of tests/insert_faults.py.

  python3 tests/eo_tables.py [--image-id ID] FILE.json...   (several runs of one fault: reps = number of files)

One row per fault: reps, records, missing, duplicates in raw (per replica), extra flows in each rollup (flows_1m,
flows_5m, flows_1h: rollup minus what was produced, per replica worst), the sink counters (inserted, already_stored,
dlq, claims_lost, unverified_blocks, rollups_unverified, detail lookups, inserts, settles, claim-is-waiting WARNs),
Connect peak RSS and the host load average at the start and end of the run.
"""
import json
import sys


def main(files):
    by_fault = {}
    for f in files:
        d = json.load(open(f))
        for name, r in d["faults"].items():
            by_fault.setdefault((d["mode"], name), []).append((d, r))
    print("| mode | fault | reps | records | missing | dups raw (01/02) | extra 1m / 5m / 1h | inserted | already_stored | dlq | "
          "claims_lost | unverified_blocks | rollups_unverified | heals | lookups | inserts | settles | claim waits | peak RSS MiB | load |")
    print("|" + "---|" * 20)
    for (mode, name), runs in sorted(by_fault.items()):
        recs = runs[0][1]["rows"]

        def col(table, key, replica):
            return sum(x.get(key, 0) or 0 for _, r in runs for x in r["rows"] if x["table"] == table and x["replica"] == replica)

        missing = sum(x.get("missing", 0) for _, r in runs for x in r["rows"] if x["table"] == "flows")
        dups = ["%d" % col("flows", "duplicates", rep) for rep in ("clickhouse-01", "clickhouse-02")]
        extra = ["%+d" % sum(col(t, "extra_flows", rep) for rep in ("clickhouse-01", "clickhouse-02"))
                 for t in ("flows_1m", "flows_5m", "flows_1h")]
        sk = {}
        for _, r in runs:
            for k, v in (r["note"].get("sink") or {}).items():
                if isinstance(v, int):
                    sk[k] = sk.get(k, 0) + v
        heals = {}
        for _, r in runs:
            for k, v in ((r["note"].get("sink") or {}).get("rollup_heals") or {}).items():
                heals[k] = heals.get(k, 0) + v
        heals_s = ", ".join("%s %d" % kv for kv in sorted(heals.items())) or "-"
        waits = sum((r["note"].get("claim_waiting_warnings") or 0) for _, r in runs)
        rss = max([(r["note"].get("connect_peak_rss_mib") or 0) for _, r in runs] or [0])
        acked = max(x.get("acked", 0) for x in recs if x["table"] == "flows")
        load = "%.0f -> %.0f" % (runs[-1][0]["load_start"][0], runs[-1][0]["load_end"][0])
        print("| %s | %s | %d | %d | %d | %s | %s | %d | %d | %d | %d | %d | %d | %d | %s | %d | %d | %d | %d | %s | %s |" % (
            mode, name, len(runs), acked, missing, " / ".join(dups), " / ".join(extra),
            sk.get("inserted", 0), sk.get("already_stored", 0), sk.get("dlq", 0), sk.get("claims_lost", 0),
            sk.get("unverified_blocks", 0), sk.get("rollups_unverified", 0), heals_s, sk.get("detail_lookups", 0),
            sk.get("inserts", 0), sk.get("settles", 0), waits, rss or "-", load))


if __name__ == "__main__":
    main([a for a in sys.argv[1:] if not a.startswith("--")])
