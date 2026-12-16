#!/usr/bin/env bash
# Delete whole hours of raw on a live Sanzu cluster and replay them from Kafka (test D). Default is a dry run.
# Usage: tests/k8s/replay-drill.sh --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00' [--yes-delete-raw --reset-script PATH]
# Steps, gates and exit codes: the docstring of tests/k8s/replay_drill.py.
exec python3 -I "$(dirname "$0")/replay_drill.py" "$@"
