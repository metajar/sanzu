#!/usr/bin/env bash
# CPU steal of every node over N seconds, from /proc/stat read by `kubectl exec` in one release pod per
# node (changes nothing). Run it before the window and before each cell.
#
#   loadtest/k8s/steal.sh [--seconds 30]
#
# Exit 0: every measured node is at or under STEAL_MAX_PCT (default 5; "off": only report). 3: a node is
# above it, or a node with a release pod could not be read. 2: error. Nodes without a release pod are
# printed as "not measured". Knobs: NS RELEASE KUBE_CONTEXT KAFKA_NAME CHI_NAME (lib.sh); RESULTS_DIR keeps
# the raw readings and steal.tsv.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
SECONDS_=30
while [ $# -gt 0 ]; do
  case $1 in
    --seconds) SECONDS_=${2:?}; shift 2 ;;
    -h|--help) sed -n '2,/^set /{/^set /!p}' "$0"; exit 0 ;;
    *) die "unknown argument $1" ;;
  esac
done
[[ $SECONDS_ =~ ^[1-9][0-9]*$ ]] || die "--seconds: a whole number of seconds"
if [ -n "${RESULTS_DIR:-}" ]; then dir=$RESULTS_DIR; mkdir -p "$dir"; else dir=$(mktemp -d); trap 'rm -rf "$dir"' EXIT; fi
steal_discover "$dir" || die "cannot list nodes (context '${KUBE_CONTEXT:-current}')"
steal_sample "$dir" "$(date +%s)"
sleep "$SECONDS_"
steal_sample "$dir" "$(date +%s)"
rc=0
python3 -I "$K8S_DIR/summarize.py" "$dir" --steal-only --steal-max "$STEAL_MAX_PCT" || rc=$?
[ "$rc" = 0 ] || [ "$rc" = 3 ] || exit 2
exit "$rc"
