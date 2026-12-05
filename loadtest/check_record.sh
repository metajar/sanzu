#!/bin/sh
# Check the loader's record encoding against the goflow2 fixtures: each
# connect/tests/fixtures/*.json, wrapped as {flow: ...}, encoded as
# sanzu.FlowEnvelope with `protobuf from_json` and stripped of its first byte (the
# loader's steps, loadtest/gen_data.py), must equal the fixture's .bin record
# (<varint length><flowpb.FlowMessage>, as goflow2 `-format bin` writes it): the same
# varint prefix and the same encoded fields byte for byte (Go's dynamic protobuf
# marshal does not fix the field order, which protobuf allows).
# Runs in the pinned Connect image; no stack needed. Usage: loadtest/check_record.sh
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
image=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
chmod 755 "$tmp"
cat >"$tmp/enc.yaml" <<'YAML'
input:
  file:
    paths: [ /connect/tests/fixtures/*.json ]
    scanner: { to_the_end: {} }
pipeline:
  processors:
    - mapping: 'root.flow = this'
    - protobuf:
        operator: from_json
        message: sanzu.FlowEnvelope
        import_paths: [ /connect/proto ]
    - mapping: 'root = content().slice(1)'
    - mapping: 'root = @path.filepath_split().index(-1).trim_suffix(".json") + " " + content().encode("hex")'
output: { stdout: {} }
logger: { level: WARN }
YAML
chmod 644 "$tmp/enc.yaml"
docker run --rm -v "$root/connect:/connect:ro" -v "$tmp:/t:ro" "$image" run /t/enc.yaml >"$tmp/out"
python3 - "$root/connect/tests/fixtures" "$tmp/out" <<'PY'
import os, sys
fix, out = sys.argv[1], sys.argv[2]
def varint(b, i):
    v = s = 0
    while True:
        c = b[i]; i += 1; v |= (c & 0x7F) << s; s += 7
        if c < 0x80:
            return v, i
def fields(b):
    """Top-level protobuf fields as sorted (tag, raw bytes) pairs."""
    res, i = [], 0
    while i < len(b):
        j = i
        key, i = varint(b, i)
        wt = key & 7
        if wt == 0:
            _, i = varint(b, i)
        elif wt == 2:
            n, i = varint(b, i); i += n
        elif wt == 1:
            i += 8
        elif wt == 5:
            i += 4
        else:
            raise ValueError("wire type %d" % wt)
        res.append(b[j:i])
    return sorted(res)
def record(b, what):
    n, i = varint(b, 0)
    if n != len(b) - i:
        sys.exit("check_record: FAIL %s: varint length %d != body %d" % (what, n, len(b) - i))
    return b[:i], fields(b[i:])
n = 0
for line in open(out):
    name, hexs = line.split()
    got = record(bytes.fromhex(hexs), name + " (loader)")
    want = record(open(os.path.join(fix, name + ".bin"), "rb").read(), name + ".bin")
    if got != want:
        sys.exit("check_record: FAIL %s: loader record differs from %s.bin\n  got  %s\n  want %s"
                 % (name, name, hexs, open(os.path.join(fix, name + ".bin"), "rb").read().hex()))
    n += 1
if not n:
    sys.exit("check_record: FAIL no fixtures encoded")
print("check_record: ok (%d fixtures: same varint prefix and same FlowMessage fields; "
      "field order may differ, which protobuf allows)" % n)
PY
