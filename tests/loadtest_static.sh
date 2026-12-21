#!/bin/sh
# Load test B overlay sanity (no stack): with loadtest/compose.override.yaml every flow source of
# the base stack other than the loader is scaled to 0, so the report's produced/stored counts and
# its drain (lag 0) measure only loader records. A demo source left running keeps lag above 0.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
cfg=$(docker compose -f deploy/docker/compose.yaml -f loadtest/compose.override.yaml --profile loadtest config --format json)
printf '%s' "$cfg" | python3 -c '
import json, sys
svc = json.load(sys.stdin)["services"]
sources = ["generator", "flowgen"]   # services that send flows to goflow2
bad = [s for s in sources if s in svc and (svc[s].get("deploy") or {}).get("replicas", 1) != 0]
missing = [s for s in sources if s not in svc]
if missing:
    sys.exit("loadtest_static: base stack has no service %s (update tests/loadtest_static.sh)" % missing)
if bad:
    sys.exit("loadtest_static: flow sources still running under the load-test overlay: %s" % bad)
if "loader" not in svc:
    sys.exit("loadtest_static: no loader service")
'
python3 tests/loadtest_gen.py
python3 tests/loadtest_fsync.py
python3 tests/loadtest_keeper.py
python3 tests/loadtest_window.py
