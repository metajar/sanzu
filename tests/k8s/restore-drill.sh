#!/usr/bin/env bash
# Disaster-recovery drill for the rollups of a live Sanzu cluster (backup, TRUNCATE + RESTORE, rebuild from raw, audit).
# Default is a dry run (plan + read-only checks). The destructive part needs --yes-destroy-rollups.
# Usage and steps: the docstring of tests/k8s/restore_drill.py and docs/benchmarks/k8s-restore-drill.md.
exec python3 -I "$(dirname "$0")/restore_drill.py" "$@"
