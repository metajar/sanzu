#!/bin/sh
# Static check (make test): no migration ALTERs an insert materialized view without renaming it
# away and back right after.
#
# ClickHouse 26.8 names a view in the deduplication token of its pushes by `db.name` after
# CREATE, ATTACH, RENAME or a restart, but by UUID after any ALTER on it, until the next restart:
# a block re-sent across the two states is deduplicated in raw and stored again in the view's
# target. The rename puts the view back to the name form (docs/rollups.md#alter-on-an-insert-view).
#
# For every `CREATE MATERIALIZED VIEW` without REFRESH in any clickhouse/migrations/*.sql
# (refreshable views do not push on INSERT), each `ALTER TABLE <view>` statement in any of them
# must be followed directly, in the same file, by
#   RENAME TABLE <view> TO <tmp>, <tmp> TO <view> [ON CLUSTER ...];
# with the same ON CLUSTER as the ALTER (none if it has none). ALTER TABLE IF EXISTS counts too.
#
# Usage: tests/migrations_mv_alter.sh [DIR]   (default clickhouse/migrations; with no DIR it also
# checks that it fails on doctored copies). Quiet on success; non-zero with the offending files.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)

check() { # check DIR
  python3 -I - "$1" <<'PY'
import glob, os, re, sys

d = sys.argv[1]
files = sorted(glob.glob(os.path.join(d, "*.sql")))
if not files:
    sys.exit("migrations_mv_alter: no *.sql in %s" % d)
NAME = r"(?:`?\w+`?\.)?`?(\w+)`?"  # [db.]name; views are compared by name


def statements(path):
    text = open(path).read()
    text = re.sub(r"--[^\n]*", "", text)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return [" ".join(s.split()) for s in text.split(";") if s.strip()]


stmts = [(f, s) for f in files for s in statements(f)]
views = {}  # db.name -> refreshable
for _, s in stmts:
    m = re.match(r"(?i)CREATE\s+(?:OR\s+REPLACE\s+)?MATERIALIZED\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?" + NAME, s)
    if m:
        head = re.split(r"(?i)\sAS\s+SELECT\s", s, maxsplit=1)[0]
        views[m.group(1)] = re.search(r"(?i)\sREFRESH\s", head) is not None
bad = []
for i, (f, s) in enumerate(stmts):
    m = re.match(r"(?i)ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?" + NAME + r"(?:\s+ON\s+CLUSTER\s+(\S+))?", s)
    if not m:
        continue
    view, cluster = m.group(1), m.group(2)
    if view not in views or views[view]:
        continue
    nxt = stmts[i + 1] if i + 1 < len(stmts) and stmts[i + 1][0] == f else (f, "")
    r = re.match(r"(?i)RENAME\s+TABLE\s+" + NAME + r"\s+TO\s+" + NAME + r"\s*,\s*" + NAME
                 + r"\s+TO\s+" + NAME + r"(?:\s+ON\s+CLUSTER\s+(\S+))?$", nxt[1])
    ok = False
    if r:
        a, t1, t2, b, rcluster = r.groups()
        # The rename must reach every replica the ALTER reached: the same ON CLUSTER (a rename on
        # one replica only leaves the others in the UUID form, and re-sends double count there).
        ok = a == view and b == view and t1 == t2 and t1 != view and rcluster == cluster
    if not ok:
        bad.append("%s: ALTER TABLE %s%s is not followed by RENAME TABLE %s TO <tmp>, <tmp> TO %s%s"
                   % (os.path.basename(f), view, " ON CLUSTER " + cluster if cluster else "",
                      view, view, " ON CLUSTER " + cluster if cluster else ""))
if bad:
    print("migrations_mv_alter: an ALTER on an insert materialized view needs the rename pair "
          "right after it (docs/rollups.md#alter-on-an-insert-view):\n  " + "\n  ".join(bad),
          file=sys.stderr)
    sys.exit(1)
PY
}

if [ $# -gt 0 ]; then
  check "$1"
  exit
fi
check "$ROOT/clickhouse/migrations"

# The check must fail on doctored copies.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
doctored() { # doctored NAME SED-SCRIPT: a copy of the migrations with one file edited
  rm -rf "$tmp/m" && cp -R "$ROOT/clickhouse/migrations" "$tmp/m"
  printf '%s\n' "$2" >"$tmp/script"
  sed -i -f "$tmp/script" "$tmp/m/$1"
}
expect_fail() { # expect_fail WHAT
  if check "$tmp/m" 2>/dev/null; then
    echo "migrations_mv_alter: FAIL: self-test: $1 was not caught" >&2
    exit 1
  fi
}
cat >"$tmp/9999_doctored.sql" <<'SQL'
ALTER TABLE sanzu.flows_5m_mv ON CLUSTER '{cluster}' MODIFY COMMENT 'no rename after this';
SQL
rm -rf "$tmp/m" && cp -R "$ROOT/clickhouse/migrations" "$tmp/m" && cp "$tmp/9999_doctored.sql" "$tmp/m/"
expect_fail "MODIFY COMMENT on flows_5m_mv without the rename"
if grep -q '^RENAME TABLE sanzu.flows_1m_mv ' "$ROOT/clickhouse/migrations/0303_enrich_rollups.sql" 2>/dev/null; then
  doctored 0303_enrich_rollups.sql '/^RENAME TABLE sanzu.flows_1m_mv /,/;$/d'
  expect_fail "0303 without the rename of flows_1m_mv"
  doctored 0303_enrich_rollups.sql 's/sanzu.flows_1h_mv_0303 TO sanzu.flows_1h_mv$/sanzu.flows_1h_mv_0303 TO sanzu.flows_1h_mv_x/'
  expect_fail "0303 renaming flows_1h_mv to another name"
fi
if grep -q "^    ON CLUSTER '{cluster}';" "$ROOT/clickhouse/migrations/0303_enrich_rollups.sql" 2>/dev/null; then
  # the rename of flows_1m_mv on one replica only (its ON CLUSTER dropped): double counts elsewhere
  doctored 0303_enrich_rollups.sql '/^RENAME TABLE sanzu.flows_1m_mv /{n;s/^    ON CLUSTER .{cluster}.;$/;/;}'
  if grep -A1 '^RENAME TABLE sanzu.flows_1m_mv ' "$tmp/m/0303_enrich_rollups.sql" | grep -q 'ON CLUSTER'; then
    echo "migrations_mv_alter: FAIL: self-test: could not drop ON CLUSTER from the flows_1m_mv rename" >&2
    exit 1
  fi
  expect_fail "0303 renaming flows_1m_mv without ON CLUSTER"
fi
rm -rf "$tmp/m" && cp -R "$ROOT/clickhouse/migrations" "$tmp/m"
echo "ALTER TABLE IF EXISTS sanzu.flows_5m_mv MODIFY COMMENT 'no rename after this';" >"$tmp/m/9999_if_exists.sql"
expect_fail "ALTER TABLE IF EXISTS on flows_5m_mv without the rename"
rm -rf "$tmp/m" && cp -R "$ROOT/clickhouse/migrations" "$tmp/m"
printf '%s\n' "ALTER TABLE sanzu.flows_5m_mv ON CLUSTER '{cluster}' MODIFY COMMENT 'x';" \
  "RENAME TABLE sanzu.flows_5m_mv TO sanzu.flows_5m_mv_9999, sanzu.flows_5m_mv_9999 TO sanzu.flows_5m_mv ON CLUSTER '{cluster}';" \
  >"$tmp/m/9999_good.sql"
check "$tmp/m" || { echo "migrations_mv_alter: FAIL: self-test: a correct ALTER + rename pair was refused" >&2; exit 1; }
# a refreshable view may be ALTERed without it
rm -rf "$tmp/m" && cp -R "$ROOT/clickhouse/migrations" "$tmp/m"
echo "ALTER TABLE sanzu.rollup_reconcile_mv ON CLUSTER '{cluster}' MODIFY COMMENT 'refreshable';" >"$tmp/m/9999_refreshable.sql"
check "$tmp/m" || { echo "migrations_mv_alter: FAIL: self-test: an ALTER on the refreshable rollup_reconcile_mv was refused" >&2; exit 1; }
exit 0
