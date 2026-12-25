#!/bin/sh
# Download DB-IP Lite (country + ASN, MaxMind DB format, CC BY 4.0) into
# connect/data/geoip/dbip/ (gitignored), validate them, merge them with
# connect/data/tools/geoip_compile.py into dbip/geoip.mmdb (the combined
# layout enrich_geoip reads) and print the env lines that point Connect at it.
#
# Usage: connect/data/geoip/fetch-dbip.sh [YYYY-MM]
#   Default month: the current one (UTC), falling back to the previous month
#   when the current file is not published yet.
# Needs: curl, gunzip, python3. Licence: https://db-ip.com/db/lite.php
# ("IP Geolocation by DB-IP", CC BY 4.0; keep the attribution where data is shown).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
mmdb="$root/connect/data/tools/mmdb.py"
dest="$here/dbip"
base=${DBIP_BASE_URL:-https://download.db-ip.com/free}

die() { echo "fetch-dbip: $*" >&2; exit 1; }
command -v curl >/dev/null || die "curl not found"
command -v gunzip >/dev/null || die "gunzip not found"

if [ $# -ge 1 ]; then
  months=$1
else
  now=$(date -u +%Y-%m)
  y=${now%-*}; m=${now#*-}; m=${m#0}
  if [ "$m" = 1 ]; then prev="$((y - 1))-12"; else prev=$(printf '%s-%02d' "$y" $((m - 1))); fi
  months="$now $prev"
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# fetch KIND: dbip-KIND-lite-<month>.mmdb.gz -> $tmp/KIND.mmdb
fetch() {
  for month in $months; do
    url="$base/dbip-$1-lite-$month.mmdb.gz"
    if curl -fsSL --retry 2 -o "$tmp/$1.mmdb.gz" "$url" 2>/dev/null; then
      gunzip -f "$tmp/$1.mmdb.gz" || die "$url: not a gzip file"
      echo "fetch-dbip: downloaded $url" >&2
      return 0
    fi
  done
  die "could not download dbip-$1-lite for $months from $base"
}

# check KIND ACCEPTED_TYPE... : print build_epoch if database_type is accepted
check() {
  f=$tmp/$1.mmdb; shift
  meta=$(python3 -I "$mmdb" meta "$f") || die "$f: not a MaxMind DB"
  printf '%s' "$meta" | python3 -I -c '
import json, sys
m = json.load(sys.stdin)
ok = sys.argv[1:]
if m.get("database_type") not in ok:
    sys.exit("fetch-dbip: database_type %r is not one of %s" % (m.get("database_type"), ok))
print(m["build_epoch"])' "$@"
}

fetch country
fetch asn
# exact strings the geoip_country / geoip_asn readers accept
ce=$(check country DBIP-Country-Lite GeoLite2-Country GeoIP2-Country) || exit 1
ae=$(check asn "DBIP-ASN-Lite (compat=GeoLite2-ASN)" GeoLite2-ASN) || exit 1

mkdir -p "$dest"
mv "$tmp/country.mmdb" "$dest/dbip-country-lite.mmdb"
mv "$tmp/asn.mmdb" "$dest/dbip-asn-lite.mmdb"
echo "fetch-dbip: validated (country build_epoch $ce, asn build_epoch $ae); compiling" >&2
epoch=$(python3 -I "$root/connect/data/tools/geoip_compile.py" \
  "$dest/dbip-country-lite.mmdb" "$dest/dbip-asn-lite.mmdb" "$dest/geoip.mmdb") ||
  die "geoip_compile failed"

echo "fetch-dbip: OK: $dest/geoip.mmdb" >&2
echo "# enrich_geoip env (path as seen inside the Connect container; put these in ./.env and run make up):"
echo "GEOIP_DB=/connect/data/geoip/dbip/geoip.mmdb"
echo "GEOIP_DB_EPOCH=$epoch"
