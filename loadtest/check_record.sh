#!/bin/sh
# Check the loader's records (no stack needed; part 2 runs in the pinned Connect image).
# 1. Encoder: loadtest/flowpb.py encodes each connect/tests/fixtures/*.json into the
#    goflow2 `-format bin` record (<varint length><flowpb.FlowMessage>) of its .bin
#    fixture: the same varint prefix and the same encoded fields byte for byte (field
#    order may differ, which protobuf allows; the pool writes time_received_ns first).
# 2. Loader: the generated loader (loadtest/data/loader.yaml; built by gen_data.py if
#    missing) emits records that the pipeline's decode trick (0x0A + record as
#    sanzu.FlowEnvelope) decodes, whose varint prefix matches the body, whose
#    time_received_ns is the current time (the spliced per-tick varint) and whose
#    Kafka key is the text of sampler_address.
# Usage: loadtest/check_record.sh
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
image=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
cd "$root"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
chmod 755 "$tmp"

python3 - connect/tests/fixtures <<'PY'
import json, os, sys
sys.path.insert(0, "loadtest")
import flowpb
fix = sys.argv[1]
def varint(b, i):
    v = s = 0
    while True:
        c = b[i]; i += 1; v |= (c & 0x7F) << s; s += 7
        if c < 0x80:
            return v, i
def fields(b):
    res, i = [], 0
    while i < len(b):
        j = i
        key, i = varint(b, i)
        wt = key & 7
        if wt == 0:
            _, i = varint(b, i)
        elif wt == 2:
            n, i = varint(b, i); i += n
        elif wt in (1, 5):
            i += 8 if wt == 1 else 4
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
for f in sorted(os.listdir(fix)):
    if not f.endswith(".json"):
        continue
    name = f[:-5]
    got = flowpb.record(flowpb.encode(json.load(open(os.path.join(fix, f))), first=("time_received_ns",)))
    want = open(os.path.join(fix, name + ".bin"), "rb").read()
    if record(got, name + " (flowpb)") != record(want, name + ".bin"):
        sys.exit("check_record: FAIL %s: flowpb record differs from %s.bin\n  got  %s\n  want %s"
                 % (name, name, got.hex(), want.hex()))
    n += 1
if not n:
    sys.exit("check_record: FAIL no fixtures")
print("check_record: encoder ok (%d fixtures: same varint prefix and fields as the .bin)" % n)
PY

[ -f loadtest/data/loader.yaml ] || python3 loadtest/gen_data.py --rate 5000 --duration 1 >/dev/null
sed -e 's/^    count: .*/    count: 4/' -e 's/^    interval: .*/    interval: ""/' -e '/^output:/,$d' \
  loadtest/data/loader.yaml >"$tmp/loader.yaml"
cat >>"$tmp/loader.yaml" <<'YAML'
    - mapping: |
        root.key = @key
        root.hex = content().encode("hex")
        root.now = timestamp_unix_nano()
        root.dec = ("\n" + content().string()).bytes()
    - branch:
        request_map: 'root = this.dec'
        processors:
          - protobuf:
              operator: to_json
              message: sanzu.FlowEnvelope
              import_paths: [ /connect/proto ]
              use_proto_names: true
        result_map: 'root.dec = this.flow'
output: { stdout: {} }
logger: { level: WARN }
YAML
chmod 644 "$tmp/loader.yaml"
docker run --rm -v "$root/connect:/connect:ro" -v "$tmp:/t:ro" "$image" run /t/loader.yaml >"$tmp/out"
python3 - "$tmp/out" <<'PY'
import base64, ipaddress, json, sys
n = 0
for line in open(sys.argv[1]):
    r = json.loads(line)
    b = bytes.fromhex(r["hex"])
    v = s = i = 0
    while True:
        c = b[i]; i += 1; v |= (c & 0x7F) << s; s += 7
        if c < 0x80:
            break
    if v != len(b) - i:
        sys.exit("check_record: FAIL loader record varint %d != body %d: %s" % (v, len(b) - i, r["hex"]))
    d = r["dec"]
    t = int(d["time_received_ns"])
    if abs(t - r["now"]) > 5 * 10**9:
        sys.exit("check_record: FAIL loader time_received_ns %d is not now (%d)" % (t, r["now"]))
    addr = str(ipaddress.ip_address(base64.b64decode(d["sampler_address"])))
    if addr != r["key"]:
        sys.exit("check_record: FAIL key %r != sampler_address %s" % (r["key"], addr))
    n += 1
if n < 4:
    sys.exit("check_record: FAIL loader produced %d records" % n)
print("check_record: loader ok (%d records decode, time_received_ns = now, key = exporter)" % n)
PY
