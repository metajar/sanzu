#!/bin/sh
# Prove that the promtool tests of the operations rules can fail (no stack needed).
#
# For every alert rule in prometheus/rules/sanzu-ops-alerts.yaml, run that alert's tests against
# broken copies of the rule and require a test FAILURE for each:
#   never      the expression never returns anything
#   always     the expression is always non-empty ("or on () vector(1)")
#   thr*2 /2   each non-zero comparison threshold doubled and halved
#   thr*1.1 /1.1  and moved by 10% each way. A changes() count is a whole number, so 10% of 6 would
#              not change the result (> 6.6 is > 6): those get the next integer up and down instead.
#   for*2 /2   the hold time doubled and halved
# and a few numbers inside recording rules the alerts read (stall window, disk history guard,
# retention constant, interpolation, the 60 s caught-up age, the history the retention alerts need
# and the history Prometheus holds).
# Each case loads only the rules the alert (transitively) needs; the same pruned set must PASS
# unmutated first, so a pruning mistake cannot pass for a caught mutant.
# All promtool runs happen in ONE container, in parallel (JOBS, default: CPU count).
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
IMAGE=prom/prometheus:v3.16.0
JOBS=${JOBS:-$(nproc)}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
start=$(date +%s)

python3 - "$ROOT/prometheus" "$WORK" <<'PY'
import pathlib, re, shutil, sys

src, work = map(pathlib.Path, sys.argv[1:])
RULE_FILES = ["sanzu-ops-alerts.yaml", "sanzu-ops-recording.yaml", "sanzu-ops-retention.yaml", "sanzu-recording.yaml"]

def parse(path):
    """[(group header, [rule block, ...])] of a rule file written in this repo's layout."""
    groups = []
    for chunk in re.split(r"(?m)^(?=  - name: )", path.read_text())[1:]:
        parts = re.split(r"(?m)^(?=      - (?:record|alert): )", chunk)
        groups.append((parts[0], parts[1:]))
    return groups

rules = {f: parse(src / "rules" / f) for f in RULE_FILES}
def kind_name(block):
    return re.match(r"      - (record|alert): (\S+)", block).groups()
def body(block):
    return "\n".join(l for l in block.split("\n") if not l.lstrip().startswith("#"))

records = {}
for f, groups in rules.items():
    for _, blocks in groups:
        for b in blocks:
            if kind_name(b)[0] == "record":
                records[kind_name(b)[1]] = b

def closure(texts):
    need, todo = set(), list(texts)
    while todo:
        text = body(todo.pop())
        for name in records:
            if name not in need and re.search(r"(?<![\w:])" + re.escape(name) + r"(?![\w:])", text):
                need.add(name)
                todo.append(records[name])
    return need

def blocks_of_tests(pattern):
    """{test file: file content cut down to the test cases that match pattern}."""
    out = {}
    for path in sorted((src / "tests").glob("sanzu-ops-*_test.yaml")):
        head, _, tail = path.read_text().partition("\ntests:\n")
        cases = [c for c in re.split(r"(?m)^(?=  - name: )", tail) if re.search(pattern, c, re.M)]
        if cases:
            out[path.name] = head + "\ntests:\n" + "".join(cases)
    return out

def write_case(case, tests, alert_blocks, wanted_records, replace=None):
    """replace = (original block, mutated block)."""
    d = work / case
    (d / "rules").mkdir(parents=True)
    (d / "tests").mkdir()
    for f, groups in rules.items():
        text = "groups:\n"
        for header, blocks in groups:
            keep = []
            for b in blocks:
                kind, name = kind_name(b)
                if (kind == "record" and name in wanted_records) or b in alert_blocks:
                    keep.append(replace[1] if replace and b == replace[0] else b)
            if keep:
                text += header + "".join(k.rstrip() + "\n" for k in keep)
        (d / "rules" / f).write_text(text if text != "groups:\n" else "groups: []\n")
    shutil.copy(src / "tests" / "sanzu-ops-retention-4h.yaml", d / "tests")
    for name, content in tests.items():
        (d / "tests" / name).write_text(content)

def map_expr(block, fn):
    m = re.search(r"(?ms)^        expr:(?: \|\n(.*?)(?=^        \w|\Z)| (.*?)$)", block)
    expr = "\n".join(l.strip() for l in (m.group(1) or m.group(2)).strip().split("\n"))
    new = "".join(f"          {l}\n" for l in fn(expr).split("\n"))
    return block[:m.start()] + "        expr: |\n" + new + block[m.end():].lstrip("\n")

UNITS = {"s": 1, "m": 60, "h": 3600}

def mutants(block):
    yield "never", map_expr(block, lambda e: f"(\n{e}\n) and on () (vector(0) == 1)")
    yield "always", map_expr(block, lambda e: f"(\n{e}\n) or on () vector(1)")
    expr_start = block.index("        expr:")
    expr_end = re.compile(r"(?m)^        (?:for|labels):").search(block, expr_start).start()
    for m in re.finditer(r"(?<![=!<>])(?:>=|<=|>|<) (\d+(?:\.\d+)?)(?![\w.])", block[expr_start:expr_end]):
        value = float(m.group(1))
        if value == 0:
            continue
        a, b = expr_start + m.start(1), expr_start + m.end(1)
        moved = [("*2", value * 2), ("/2", value / 2)]
        if "changes(" in block[expr_start:expr_end]:
            moved += [("+1", value + 1), ("-1", value - 1)]
        else:
            moved += [("*1.1", value * 1.1), ("/1.1", value / 1.1)]
        for label, new in moved:
            yield f"thr {m.group(1)}{label}", block[:a] + f"{new:.10g}" + block[b:]
    m = re.search(r"(?m)^        for: (\d+)([smh])$", block)
    if m:
        seconds = int(m.group(1)) * UNITS[m.group(2)]
        for new, label in ((seconds * 2, "*2"), (seconds // 2, "/2")):
            yield f"for{label}", block[:m.start()] + f"        for: {new}s" + block[m.end():]

cases = []   # (id, subject, mutation, expected result)
def add(subject, mutation, expect, *args, **kw):
    case = f"c{len(cases):03d}"
    write_case(case, *args, **kw)
    cases.append((case, subject, mutation, expect))

alert_blocks = {}
for _, blocks in rules["sanzu-ops-alerts.yaml"]:
    for b in blocks:
        alert_blocks.setdefault(kind_name(b)[1], []).append(b)

for alert, blocks in alert_blocks.items():
    tests = blocks_of_tests(rf"alertname: {alert}$")
    if not tests:
        sys.exit(f"ops_rules_mutation: no test case for {alert}")
    need = closure(blocks)
    add(alert, "baseline", "pass", tests, blocks, need)
    for i, block in enumerate(blocks):
        suffix = f" (rule {i + 1})" if len(blocks) > 1 else ""
        for mutation, mutated in mutants(block):
            assert mutated != block, (alert, mutation)
            add(alert, mutation + suffix, "fail", tests, blocks, need, replace=(block, mutated))

# Numbers inside recording rules: (rule, old text, new text).
RECORD_MUTANTS = [
    ("sanzu:kafka_partition_stalled:lag_messages", "[10m]", "[2m]"),
    ("sanzu:kafka_partition_stalled:lag_messages", "offset 10m > 0", "offset 0m > 0"),
    ("sanzu:kafka_disk_full_in_seconds:predict6h", "offset 1h)", "offset 1s)"),
    ("sanzu:clickhouse_disk_full_in_seconds:predict6h", "offset 1h)", "offset 1s)"),
    ("sanzu:kafka_topic_retention_seconds", "48 * 3600", "47 * 3600"),
    ("sanzu:kafka_lag_seconds:partition", "committed_offset:partition + 1 -", "committed_offset:partition + 100 -"),
    ("sanzu:kafka_consume_rate:rate5m", ">= 0\n", ">= -1\n"),
    ("sanzu:kafka_catchup_seconds:estimate", "<= 60)", "<= 30)"),
    ("sanzu:kafka_catchup_seconds:estimate", "<= 60)", "<= 120)"),
    ("sanzu:prometheus_history_needed_seconds", "* 0.75)", "* 0.5)"),
    ("sanzu:prometheus_history_needed_seconds", " > sanzu:kafka_topic_retention_seconds", " >= sanzu:kafka_topic_retention_seconds"),
    ("sanzu:prometheus_history_needed_seconds", "+ Inf)", "+ 604800)"),
    ("sanzu:prometheus_history_seconds", "max(", "min("),
    ("sanzu:prometheus_history_seconds", "clamp_min(time() - max(prometheus_tsdb_lowest_timestamp_seconds), 0)", "time() - max(prometheus_tsdb_lowest_timestamp_seconds)"),
]
for rule, old, new in RECORD_MUTANTS:
    block = records[rule]
    if old not in block:
        sys.exit(f"ops_rules_mutation: {old!r} is no longer in {rule}; update RECORD_MUTANTS")
    tests = blocks_of_tests(rf"expr: {re.escape(rule)}$")
    if not tests:
        sys.exit(f"ops_rules_mutation: no test case for {rule}")
    # The test cases also query other rules: load everything they name.
    need = closure([block, "".join(tests.values())]) | {rule}
    add(rule, "baseline", "pass", tests, [], need)
    add(rule, f"{old.strip()} -> {new.strip()}", "fail", tests, [], need, replace=(block, block.replace(old, new)))

(work / "cases.tsv").write_text("".join("\t".join(c) + "\n" for c in cases))
PY

cat > "$WORK/run.sh" <<'EOS'
cd "/m/$1/tests" && promtool test rules *_test.yaml > ../out 2>&1
echo $? > ../rc
EOS
chmod -R a+rwX "$WORK"
cut -f1 "$WORK/cases.tsv" | docker run --rm -i --user "$(id -u):$(id -g)" -v "$WORK:/m" --entrypoint sh "$IMAGE" \
    -c "xargs -P $JOBS -n 1 sh /m/run.sh"

rc=0
python3 - "$WORK" <<'PY' || rc=$?
import collections, pathlib, sys

work = pathlib.Path(sys.argv[1])
results = collections.OrderedDict()
bad = []
for line in (work / "cases.tsv").read_text().splitlines():
    case, subject, mutation, expect = line.split("\t")
    rc = (work / case / "rc").read_text().strip()
    out = (work / case / "out").read_text()
    if expect == "pass":
        ok = rc == "0"
        why = "unmutated rules do not pass"
    else:
        # A caught mutant is a failed assertion, not a rule file promtool cannot load.
        asserted = "alertname:" in out or "expr:" in out and "got:" in out
        ok = rc != "0" and asserted
        why = "SURVIVED" if rc == "0" else "promtool error instead of a failed assertion"
    r = results.setdefault(subject, [0, 0])
    if expect == "fail":
        r[1] += 1
        r[0] += ok
    if not ok:
        bad.append(f"{subject}: {mutation}: {why}\n" + "\n".join(out.splitlines()[:25]))
for subject, (caught, total) in results.items():
    status = "ok  " if caught == total and not any(b.startswith(subject + ":") for b in bad) else "FAIL"
    print(f"{status} {subject}: {caught}/{total} mutants caught")
for b in bad:
    print("\n" + b, file=sys.stderr)
sys.exit(1 if bad else 0)
PY
echo "ops_rules_mutation: $(wc -l < "$WORK/cases.tsv") promtool runs in $(($(date +%s) - start)) s"
exit $rc
