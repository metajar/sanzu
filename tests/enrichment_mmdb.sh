#!/bin/sh
# mmdb writer acceptance (no stack needed; readers run in containers):
#  1. connect/data/tools/mmdb.py unit tests
#  2. build a GeoLite2-Country-layout and a GeoLite2-ASN-layout DB into a temp dir;
#     identical inserts + epoch give byte-identical files
#  3. in Redpanda Connect and Bento, geoip_country / geoip_asn return the inserted
#     values for IPv4 (dotted and ::ffff: form), IPv6, the more specific of two
#     overlapping networks (v4 and v6), and a miss returns the zero struct
#     (IsoCode "", AutonomousSystemNumber 0, organization "") rather than an error.
# Quiet on success; exits non-zero with a reason on failure.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
CONNECT_IMAGE=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
BENTO_IMAGE=${BENTO_IMAGE:-ghcr.io/warpstreamlabs/bento:1.23.0}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "enrichment_mmdb: FAIL: $*" >&2; [ -s "$tmp/out" ] && cat "$tmp/out" >&2; exit 1; }

cd "$root"
python3 -m unittest connect/data/tools/test_mmdb.py >"$tmp/out" 2>&1 || fail "mmdb.py unit tests"

build() {
  python3 - "$1" <<'PY'
import sys
sys.path.insert(0, "connect/data/tools")
import mmdb
out = sys.argv[1]
nets = [  # ascending prefix length: more specific inserted later wins
    ("198.51.0.0/16", "US", 64500, "Example Wide"),
    ("198.51.100.0/24", "GB", 4200000000, "Example Narrow"),
    ("2001:db8::/32", "DE", 64501, "Example V6"),
    ("2001:db8:1::/48", "FR", 64502, "Example V6 Narrow"),
]
c = mmdb.Writer("GeoLite2-Country", "sanzu mmdb acceptance test data", 1700000000)
a = mmdb.Writer("GeoLite2-ASN", "sanzu mmdb acceptance test data", 1700000000)
for net, cc, asn, org in nets:
    c.insert(net, {"country": {"iso_code": cc, "names": {"en": cc}}})
    a.insert(net, {"autonomous_system_number": asn, "autonomous_system_organization": org})
c.write(out + "/country.mmdb")
a.write(out + "/asn.mmdb")
PY
}
mkdir "$tmp/db" "$tmp/db2"
build "$tmp/db" >"$tmp/out" 2>&1 || fail "building test DBs"
build "$tmp/db2" >"$tmp/out" 2>&1 || fail "building test DBs (second run)"
for f in country.mmdb asn.mmdb; do
  cmp -s "$tmp/db/$f" "$tmp/db2/$f" || fail "$f is not byte-deterministic"
done

cat >"$tmp/in.jsonl" <<'EOF'
{"ip":"198.51.100.7"}
{"ip":"::ffff:198.51.100.7"}
{"ip":"198.51.7.1"}
{"ip":"2001:db8::1"}
{"ip":"2001:db8:1::1"}
{"ip":"8.8.8.8"}
{"ip":"2001:db9::1"}
EOF
cat >"$tmp/want" <<'EOF'
{"asn":4200000000,"cc":"GB","org":"Example Narrow"}
{"asn":4200000000,"cc":"GB","org":"Example Narrow"}
{"asn":64500,"cc":"US","org":"Example Wide"}
{"asn":64501,"cc":"DE","org":"Example V6"}
{"asn":64502,"cc":"FR","org":"Example V6 Narrow"}
{"asn":0,"cc":"","org":""}
{"asn":0,"cc":"","org":""}
EOF
# shellcheck disable=SC2016  # $a is a Bloblang variable
mapping='let a = this.ip.geoip_asn("/db/asn.mmdb")
root.cc = this.ip.geoip_country("/db/country.mmdb").Country.IsoCode
root.asn = $a.AutonomousSystemNumber
root.org = $a.AutonomousSystemOrganization'

for img in "$CONNECT_IMAGE" "$BENTO_IMAGE"; do
  docker run --rm -i -u "$(id -u):$(id -g)" -v "$tmp/db:/db:ro" "$img" blobl "$mapping" \
    <"$tmp/in.jsonl" >"$tmp/out" 2>&1 || fail "blobl in $img"
  cmp -s "$tmp/out" "$tmp/want" || {
    { echo "--- want"; cat "$tmp/want"; echo "--- got"; } >&2
    fail "geoip lookups in $img"
  }
done
