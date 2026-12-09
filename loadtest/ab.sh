#!/bin/sh
# Paired, alternating A/B load-test runs (A B A B ...) on ONE stack slot, one run at a time.
#   loadtest/ab.sh <reps> <tagA>=<dirA> <tagB>=<dirB> [...]   (each dir: a checkout with its own .env = this slot)
# Every run is `loadtest/run.sh` in that checkout with the caller's LOADTEST_*/CONNECT_* environment; its
# report.{txt,json} is copied to $AB_OUT (default docs/benchmarks/results) as
# <stamp>-<series>-<tag>-rep<N>.{txt,json}, series = $AB_SERIES (default AB). The loop order is the
# alternation: rep 1 of every arm, then rep 2 of every arm, ... Summaries: loadtest/ab_summary.py.
set -u
here=$(cd "$(dirname "$0")/.." && pwd)
reps=$1; shift
out=${AB_OUT:-$here/docs/benchmarks/results}
series=${AB_SERIES:-AB}
mkdir -p "$out"
i=1
while [ "$i" -le "$reps" ]; do
  # order alternates per rep (A B, B A, A B ...) so a drifting host load does not favour one arm
  if [ $((i % 2)) -eq 1 ]; then arms="$*"; else arms=""; for a in "$@"; do arms="$a $arms"; done; fi
  for arm in $arms; do
    tag=${arm%%=*}; dir=${arm#*=}
    echo "ab: rep $i arm $tag ($dir) host load $(cut -d' ' -f1 /proc/loadavg)"
    (cd "$dir" && sh loadtest/run.sh) || echo "ab: run exited non-zero (report still written)"
    latest=$(ls -1d "$dir"/loadtest/results/*/ 2>/dev/null | sort | tail -1)
    stamp=$(basename "$latest")
    cp "$latest/report.txt" "$out/$stamp-$series-$tag-rep$i.txt"
    cp "$latest/report.json" "$out/$stamp-$series-$tag-rep$i.json"
    echo "ab: saved $out/$stamp-$series-$tag-rep$i.{txt,json}"
  done
  i=$((i+1))
done
