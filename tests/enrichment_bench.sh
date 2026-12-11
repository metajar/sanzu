#!/bin/sh
# Enrichment throughput benchmark (no stack needed; runs in the Sanzu Connect build of this checkout).
#
# Enrich: the four enrich_* resources on ENRICH_BENCH_ROWS realistic pre-normalized
# rows (43 columns; v4 and v6; ~85% known exporters with known, unknown and 0
# ifindexes; own-prefix, private-unmatched and public addresses). Rows are fed as
# JSON arrays of 1000 rows by a `generate` input and split by `unarchive` inside the
# pipeline threads, so the single input thread never limits throughput. A baseline
# run without the enrich resources is subtracted:
#   enrich flows/s = rows / (t_enrich - t_baseline)
# Full pipeline (informational): decode + normalize + enrich of the fixture .bin
# records (connect/tests/fixtures), the `pipeline:` section taken verbatim from
# pipeline.yaml (the hot path flow_${CONNECT_PIPELINE:native} of
# connect/processors/flow.yaml; set CONNECT_PIPELINE=bloblang for the other form),
# minus a baseline with no processors.
#
# docker run --cpus $ENRICH_BENCH_CPUS (4), pipeline threads = CPUs.
# Prints flows/s. Soft threshold: below ENRICH_BENCH_MIN (50000) it prints WARN and
# exits 0, or FAIL and exits 1 with ENRICH_BENCH_STRICT=1. The hard 50k flows/s gate
# (all processors on, scaled by threads/replicas) belongs to the M4 benchmark task.
# Env: ENRICH_BENCH_CPUS (4), ENRICH_BENCH_MIN (50000), ENRICH_BENCH_STRICT (0),
#      ENRICH_BENCH_ROWS (1000000),
#      ENRICH_BENCH_FULL_ROWS (400000; 0 skips the full-pipeline run),
#      ENRICH_BENCH_EACH (0; 1 also times each processor alone), CONNECT_IMAGE.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
# Connect and Bento here are the Sanzu builds of this checkout (enrichers/build/):
# connect/processors/enrich_plugins.yaml needs them.
CONNECT_IMAGE=${CONNECT_IMAGE:-$("$root/tests/enrichers_images.sh" connect)}
CPUS=${ENRICH_BENCH_CPUS:-4}
MIN=${ENRICH_BENCH_MIN:-50000}
ROWS=${ENRICH_BENCH_ROWS:-1000000}
FULL_ROWS=${ENRICH_BENCH_FULL_ROWS:-400000}
THREADS=$(awk -v c="$CPUS" 'BEGIN { t = int(c + 0.5); print (t < 1 ? 1 : t) }')
BATCH=1000
MSGS=$(( (ROWS + BATCH - 1) / BATCH ))
ROWS=$(( MSGS * BATCH ))

tmp=$(mktemp -d)
chmod 755 "$tmp"
trap 'rm -rf "$tmp"' EXIT
fail() { echo "enrichment_bench: FAIL: $*" >&2; [ -s "$tmp/out" ] && tail -20 "$tmp/out" >&2; exit 1; }
cd "$root"

# rows: one Bloblang string literal holding a JSON array of $BATCH rows
python3 - "$tmp/rows.blobl" "$BATCH" <<'PY' || fail "generating rows"
import ipaddress, json, random, sys
out, n = sys.argv[1], int(sys.argv[2])
rnd = random.Random(42)
def a(x):
    ip = ipaddress.ip_address(x)
    return f"::ffff:{ip}" if ip.version == 4 else ip.exploded
known = {  # exporter -> known ifindexes (connect/data/interfaces.csv)
    "192.168.1.1": [3, 7], "2001:db8::1": [1, 4294967295], "192.0.2.1": [1, 2],
    "192.0.2.2": [1, 2], "10.255.0.1": [10, 20], "2001:db8:ffff::10": [5, 6]}
unknown = ["192.0.2.99", "172.31.0.5", "2001:db8:dead::1"]
def v4(kind):
    if kind == "own":
        return rnd.choice(["10.0.%d.%d", "10.1.%d.%d", "10.20.%d.%d"]) % (rnd.randrange(256), rnd.randrange(1, 255))
    if kind == "private":
        return "172.16.%d.%d" % (rnd.randrange(256), rnd.randrange(1, 255))
    o = rnd.choice([o for o in range(1, 224) if o not in (10, 127, 100, 169, 172, 192, 198)])
    return "%d.%d.%d.%d" % (o, rnd.randrange(256), rnd.randrange(256), rnd.randrange(1, 255))
def v6(kind):
    if kind == "own":
        return rnd.choice(["2001:db8:1::%x", "2001:db8:0:1::%x", "fd00:10::%x"]) % rnd.randrange(1, 65535)
    if kind == "private":
        return "fd99::%x" % rnd.randrange(1, 65535)
    return rnd.choice(["2a00:1450:4001::%x", "2001:db8:5::%x", "2606:4700::%x"]) % rnd.randrange(1, 65535)
def kind():
    r = rnd.random()
    return "own" if r < 0.45 else "private" if r < 0.55 else "public"
rows = []
for i in range(n):
    exp = rnd.choice(list(known)) if rnd.random() < 0.85 else rnd.choice(unknown)
    idx = known.get(exp, [5, 6])
    def ifi():
        r = rnd.random()
        return 0 if r < 0.1 else rnd.randrange(100, 200) if r < 0.15 else rnd.choice(idx)
    six = rnd.random() < 0.3
    f = v6 if six else v4
    src, dst = f(kind()), f(kind())
    t = 1764892800 + i
    rows.append({
        "time_received": t, "time_flow_start": t - 10, "time_flow_end": t - 1,
        "sampling_rate": 1000, "flow_type": "IPFIX", "exporter_address": a(exp),
        "exporter_name": "", "exporter_site": "", "exporter_role": "",
        "in_if_index": ifi(), "out_if_index": ifi(),
        "in_if_name": "", "in_if_description": "", "in_if_boundary": "",
        "out_if_name": "", "out_if_description": "", "out_if_boundary": "",
        "in_if_speed": 0, "out_if_speed": 0,
        "src_addr": a(src), "dst_addr": a(dst),
        "src_port": rnd.randrange(1, 65536), "dst_port": rnd.choice([53, 80, 443, 8080]),
        "src_as": rnd.choice([0, 0, 0, 64500]), "dst_as": rnd.choice([0, 0, 15169]),
        "src_country": "", "dst_country": "",
        "src_net_name": "", "src_net_site": "", "src_net_role": "", "src_net_tenant": "",
        "dst_net_name": "", "dst_net_site": "", "dst_net_role": "", "dst_net_tenant": "",
        "ip_version": 6 if six else 4, "proto": rnd.choice([6, 17]), "tcp_flags": 0,
        "ip_tos": 0, "forwarding_status": 0, "bytes": rnd.randrange(40, 1500000),
        "packets": rnd.randrange(1, 1000), "enrich_missing": []})
open(out, "w").write(json.dumps(json.dumps(rows, separators=(",", ":"))))
PY

# enrich / baseline configs
enrich_cfg() { # enrich_cfg FILE PROCESSOR...
  _f=$1; shift
  {
    echo "input:"
    echo "  generate:"
    echo "    count: $MSGS"
    echo "    interval: \"\""
    printf "    mapping: |\n      root = "
    cat "$tmp/rows.blobl"
    echo
    echo "pipeline:"
    echo "  threads: $THREADS"
    echo "  processors:"
    echo "    - unarchive: { format: json_array }"
    for p in "$@"; do echo "    - resource: enrich_$p"; done
    echo "output: { drop: {} }"
    echo "logger: { level: WARN }"
  } >"$_f"
}
enrich_cfg "$tmp/base.yaml"
enrich_cfg "$tmp/enrich.yaml" exporter interface geoip prefix

# full pipeline: fixture records, the pipeline: section of pipeline.yaml (flow_${CONNECT_PIPELINE:native})
full_cfg() { # full_cfg FILE WITH_PIPELINE(0|1)
  {
    echo "input:"
    echo "  generate:"
    echo "    count: $FULL_ROWS"
    echo "    batch_size: 1000"
    echo "    interval: \"\""
    printf "    mapping: 'root = [%s].index(counter() %% %d).decode(\"base64\")'\n" \
      "$(for f in connect/tests/fixtures/*.bin; do printf '"%s",' "$(base64 -w0 "$f")"; done | sed 's/,$//')" \
      "$(set -- connect/tests/fixtures/*.bin; echo $#)"
    if [ "$2" = 1 ]; then
      # the top-level `pipeline:` section of pipeline.yaml, with threads set
      awk -v t="$THREADS" '/^pipeline:/ { p = 1; print; print "  threads: " t; next }
                           /^[a-z]/ { p = 0 } p && /^  threads:/ { next } p' connect/pipeline.yaml
    else
      echo "pipeline: { threads: $THREADS, processors: [] }"
    fi
    echo "output: { drop: {} }"
    echo "logger: { level: WARN }"
  } >"$1"
}
full_cfg "$tmp/full_base.yaml" 0
full_cfg "$tmp/full.yaml" 1

now_ms() { date +%s%3N; }
timed() { # timed CONFIG -> prints elapsed ms
  _s=$(now_ms)
  docker run --rm --cpus "$CPUS" -u "$(id -u):$(id -g)" -e CONNECT_PIPELINE -v "$root/connect:/connect:ro" \
    -v "$tmp:/bench:ro" "$CONNECT_IMAGE" run -r '/connect/processors/*.yaml' "/bench/$1" \
    >"$tmp/out" 2>&1 || fail "running $1"
  grep -qi 'level=error' "$tmp/out" && fail "errors while running $1"
  echo $(( $(now_ms) - _s ))
}
rate() { awk -v n="$1" -v ms="$2" 'BEGIN { if (ms <= 0) print "inf"; else printf "%d", n * 1000 / ms }'; }

docker image inspect "$CONNECT_IMAGE" >/dev/null 2>&1 || docker pull -q "$CONNECT_IMAGE" >/dev/null
tb=$(timed base.yaml)
te=$(timed enrich.yaml)
enrich=$(rate "$ROWS" $((te - tb)))
echo "enrich (4 processors): $enrich flows/s  [$ROWS rows, --cpus $CPUS, $THREADS threads; run ${te} ms - baseline ${tb} ms]"

if [ "${ENRICH_BENCH_EACH:-0}" = 1 ]; then
  for p in exporter interface geoip prefix; do
    enrich_cfg "$tmp/only_$p.yaml" "$p"
    t=$(timed "only_$p.yaml")
    echo "  enrich_$p alone: $(rate "$ROWS" $((t - tb))) flows/s  (run ${t} ms; $(awk -v d=$((t - tb)) -v n="$ROWS" -v c="$CPUS" 'BEGIN { printf "%.1f", d * 1000 * c / n }') us CPU/flow)"
  done
fi

if [ "$FULL_ROWS" -gt 0 ]; then
  fb=$(timed full_base.yaml)
  ff=$(timed full.yaml)
  echo "full pipeline (decode+normalize+enrich): $(rate "$FULL_ROWS" $((ff - fb))) flows/s  [$FULL_ROWS fixture records; run ${ff} ms - baseline ${fb} ms]"
fi

if [ "$enrich" != inf ] && [ "$enrich" -lt "$MIN" ]; then
  if [ "${ENRICH_BENCH_STRICT:-0}" = 1 ]; then
    echo "enrichment_bench: FAIL: enrich $enrich flows/s < ENRICH_BENCH_MIN $MIN" >&2; exit 1
  fi
  echo "enrichment_bench: WARN: enrich $enrich flows/s < ENRICH_BENCH_MIN $MIN (soft threshold; ENRICH_BENCH_STRICT=1 makes it fail)" >&2
fi
