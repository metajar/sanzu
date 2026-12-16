#!/bin/sh
# The two published images carry the licence texts of what they link: build each
# (cached builds take seconds) and check the finished image: /licenses/INDEX.tsv
# lists exactly the modules of the program in the image, every file it names is
# there, the licences label agrees with it, README.txt is there, and nothing under
# /licenses is writable or belongs to anybody but root.
# CONNECT_IMAGE / GOFLOW2_IMAGE check an image that exists instead.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
tag=test-$(printf %s "$root" | sha256sum | cut -c1-10)
tmp=$(mktemp -d "$root/.licences-image.XXXXXX") # on disk: it holds the programs
cid=""
trap 'if [ -n "$cid" ]; then docker rm "$cid" >/dev/null; fi; chmod -R u+w "$tmp"; rm -rf "$tmp"' EXIT
fail() { echo "licences_image: FAIL: $*" >&2; exit 1; }
goimg=$(sed -n 's/^FROM \(golang:[^ ]*\) AS deps$/\1/p' "$root/enrichers/build/Dockerfile")
[ -n "$goimg" ] || fail "no Go image in enrichers/build/Dockerfile"

check() { # image, program in the image, licence texts of the base image
  d=$tmp/$(basename "$2")
  mkdir "$d"
  cid=$(docker create "$1")
  # Through tar: it sets the read-only mode of a directory after filling it.
  docker cp "$cid:/licenses" - >"$d/licenses.tar" || fail "$1: no /licenses"
  tar -C "$d" -xf "$d/licenses.tar"
  docker cp "$cid:$2" "$d/program"
  docker rm "$cid" >/dev/null
  cid=""
  [ -s "$d/licenses/README.txt" ] || fail "$1: no /licenses/README.txt"
  for t in $3; do
    [ ! -f "$root/enrichers/licences/base/$t" ] || cmp -s "$root/enrichers/licences/base/$t" "$d/licenses/base/$t" ||
      fail "$1: /licenses/base/$t is not enrichers/licences/base/$t"
    [ -s "$d/licenses/base/$t" ] || fail "$1: no /licenses/base/$t"
    grep -q "^Licence texts in base/:.* $t\( \|$\)" "$d/licenses/README.txt" || fail "$1: README.txt does not name base/$t"
  done
  bad=$(docker run --rm --network none --entrypoint sh "$1" -c 'find /licenses \( ! -user 0 -o -perm /222 \)')
  [ -z "$bad" ] || fail "$1: not root-owned and read-only: $bad"
  label=$(docker inspect -f '{{index .Config.Labels "org.opencontainers.image.licenses"}}' "$1")
  docker run --rm --network none -u "$(id -u):$(id -g)" -e HOME=/tmp -e GOTOOLCHAIN=local -e GOFLAGS=-buildvcs=false \
    -v "$root/enrichers/licences:/src:ro" -v "$d:/check:ro" -w /src "$goimg" \
    go run . check -index /check/licenses/INDEX.tsv -binary /check/program -label "$label" || fail "$1"
  echo "licences_image: ok: $1, $(($(wc -l <"$d/licenses/INDEX.tsv") - 2)) modules"
}

build() { # docker build arguments
  DOCKER_BUILDKIT=1 docker build -q "$@" >"$tmp/build.log" 2>&1 || { tail -30 "$tmp/build.log" >&2; fail "build"; }
}

if [ -z "${CONNECT_IMAGE:-}" ]; then
  CONNECT_IMAGE=sanzu-connect:$tag
  build --target connect -t "$CONNECT_IMAGE" -f "$root/enrichers/build/Dockerfile" "$root/enrichers"
fi
if [ -z "${GOFLOW2_IMAGE:-}" ]; then
  GOFLOW2_IMAGE=sanzu-goflow2:$tag
  build --build-context "licences=$root/enrichers/licences" -t "$GOFLOW2_IMAGE" "$root/goflow2/build"
fi
check "$CONNECT_IMAGE" /redpanda-connect "GPL-2 LGPL-2.1 $(cd "$root/enrichers/licences/base" && echo glibc-*)"
check "$GOFLOW2_IMAGE" /goflow2 "GPL-2 Apache-2.0 MPL-2.0 $(cd "$root/enrichers/licences/base" && echo musl-*)"
