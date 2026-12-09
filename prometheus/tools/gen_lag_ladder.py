#!/usr/bin/env python3
"""Write the "ladder" rules of prometheus/rules/sanzu-ops-recording.yaml.

kafka-exporter reports offsets, not timestamps. Prometheus keeps the history of the log end
offset E, and the record at committed offset C was appended when E first exceeded C. So for a
lookback k:  E(offset k) > C  means the record is older than that sample,
             E(offset k) <= C means it is younger than that sample.
The rules try a fixed ladder of lookbacks and keep the nearest sample on each side.

Usage: gen_lag_ladder.py           rewrite the block between the BEGIN/END markers
       gen_lag_ladder.py --check   exit 1 if the file differs from what would be written
"""
import pathlib
import sys

RULES = pathlib.Path(__file__).resolve().parent.parent / "rules" / "sanzu-ops-recording.yaml"
BEGIN = "      # BEGIN GENERATED lag ladder (prometheus/tools/gen_lag_ladder.py; do not edit by hand)\n"
END = "      # END GENERATED lag ladder\n"

# Lookbacks in ascending order ("" = now). Fine steps up to the 48 h retention of flows-raw,
# coarse ones up to the 7 d Prometheus keeps in the Docker stack.
STEPS = ["", "30s", "1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "3h", "4h", "6h", "8h",
         "12h", "16h", "20h", "24h", "30h", "36h", "42h", "48h", "56h", "64h", "72h", "96h",
         "120h", "144h", "168h"]

E = 'kafka_topic_partition_current_offset{topic="flows-raw"}'
C = "sanzu:kafka_committed_offset:partition"


def end_offset(k):
    return E + (f" offset {k}" if k else "")


def timestamp_term(agg, k, op):
    """Timestamp of the E sample k ago, kept only where that sample is <op> C."""
    s = end_offset(k)
    return (f"{agg} by (topic, partition) (timestamp({s}) and on (topic, partition, instance) "
            f"({s} {op} on (topic, partition) group_left () {C}))")


def offset_term(agg, k, op):
    """The E sample k ago itself, kept only where it is <op> C."""
    return (f"{agg} by (topic, partition) ({end_offset(k)} {op} "
            f"on (topic, partition) group_left () {C})")


def chain(terms, indent):
    return ("\n" + indent + "or\n").join(indent + t for t in terms)


def with_group(body):
    """Add the consumergroup label: the ladder terms only carry topic and partition."""
    return ["(", *body.split("\n"), ")",
            f"* on (topic, partition) group_left (consumergroup) ({C} * 0 + 1)"]


def rule(name, comment, lines):
    out = [f"      # {c}\n" for c in comment]
    out.append(f"      - record: {name}\n        expr: |\n")
    out += [f"          {line}\n" for line in lines]
    return "".join(out) + "\n"


def zero_when_caught_up():
    """0 for a partition whose committed offset has reached the log end offset."""
    return (f"  (max by (topic, partition) ({E}) <= on (topic, partition) "
            f"max by (topic, partition) ({C})) * 0")


def seconds(k):
    return int(k[:-1]) * {"s": 1, "m": 60, "h": 3600}[k[-1]]


def history_needed():
    """Smallest ladder step strictly above 3/4 of the retention: the history Prometheus must hold
    for the upper bound to reach a ratio above 0.75 (RetentionHeadroomCritical; Low needs less).
    The `or` chain is in ascending order, so the first step that qualifies wins."""
    R = "sanzu:kafka_topic_retention_seconds"
    terms = [f"({R} * 0 + {seconds(k)} > {R} * 0.75)" for k in STEPS[1:]]
    terms.append(f"({R} * 0 + Inf)")
    return chain(terms, "").split("\n")


def generate():
    older = list(reversed(STEPS))   # lower bound: the oldest sample that already held record C
    newer = STEPS[1:]               # upper bound: the youngest sample that did not hold it yet

    lower = (zero_when_caught_up() + "\n  or\n  (time() - (\n"
             + chain([timestamp_term("min", k, ">") for k in older], "    ") + "\n  ))")
    upper = (zero_when_caught_up() + "\n  or\n  (time() - (\n"
             + chain([timestamp_term("max", k, "<=") for k in newer], "    ") + "\n  ))")
    lower_offset = chain([offset_term("min", k, ">") for k in older], "  ")
    upper_offset = chain([offset_term("max", k, "<=") for k in newer], "  ")

    return "".join([
        rule("sanzu:kafka_lag_seconds_lower:partition",
             ["Lower bound of the age of the record at the committed offset: age of the OLDEST",
              "ladder sample of E that was already above C. 0 when caught up."],
             with_group(lower)),
        rule("sanzu:kafka_lag_seconds_upper:partition",
             ["Upper bound of the same age: age of the YOUNGEST ladder sample of E that was still",
              "<= C (so the record did not exist yet). The sample's own timestamp is used, not the",
              "nominal lookback, so scrape gaps cannot make it too small. Absent when Prometheus",
              "holds no sample that old (new install, or older than 168 h). 0 when caught up."],
             with_group(upper)),
        rule("sanzu:kafka_ladder_lower_offset:partition",
             ["E at the sample behind the lower bound (> C), for the interpolation."],
             with_group(lower_offset)),
        rule("sanzu:kafka_ladder_upper_offset:partition",
             ["E at the sample behind the upper bound (<= C), for the interpolation."],
             with_group(upper_offset)),
        rule("sanzu:kafka_lag_seconds:partition",
             ["Estimate: linear interpolation inside [lower, upper] for the moment E reached C + 1.",
              "E_upper <= C < E_lower, so the result stays inside the bracket. Falls back to the",
              "lower bound when there is no upper bound (and gives 0 when caught up)."],
             ["(",
              "  sanzu:kafka_lag_seconds_upper:partition",
              "  - (sanzu:kafka_lag_seconds_upper:partition - sanzu:kafka_lag_seconds_lower:partition)",
              f"    * ({C} + 1 - sanzu:kafka_ladder_upper_offset:partition)",
              "    / (sanzu:kafka_ladder_lower_offset:partition - sanzu:kafka_ladder_upper_offset:partition)",
              ")",
              "or sanzu:kafka_lag_seconds_lower:partition"]),
        rule("sanzu:prometheus_history_needed_seconds",
             ["History Prometheus must hold for the retention alerts to work: the smallest ladder step",
              "above 3/4 of the retention (42 h for 48 h). With less, an old record has no upper bound,",
              "its lower bound stops at the oldest step held, and HeadroomCritical cannot fire.",
              "+Inf when 3/4 of the retention is beyond the last step (168 h): never enough.",
              "Compared with sanzu:prometheus_history_seconds by SanzuPrometheusHistoryTooShort."],
             history_needed()),
    ])


def main():
    text = RULES.read_text()
    head, begin, rest = text.partition(BEGIN)
    _, end, tail = rest.partition(END)
    if not begin or not end:
        sys.exit(f"gen_lag_ladder: markers not found in {RULES}")
    want = head + BEGIN + generate() + END + tail
    if sys.argv[1:] == ["--check"]:
        if text != want:
            sys.exit(f"gen_lag_ladder: {RULES.name} is out of date; run prometheus/tools/gen_lag_ladder.py")
    elif sys.argv[1:]:
        sys.exit(__doc__)
    else:
        RULES.write_text(want)


if __name__ == "__main__":
    main()
