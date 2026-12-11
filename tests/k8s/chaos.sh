#!/usr/bin/env bash
# Chaos experiments on a real Sanzu cluster with an exactly-once audit after each.
# Usage: tests/k8s/chaos.sh [options] drain|kafka-broker|keeper|audit|all ...   (--help: all options)
# Details: the docstring of tests/k8s/chaos.py and docs/benchmarks/k8s-chaos.md.
exec python3 -I "$(dirname "$0")/chaos.py" "$@"
