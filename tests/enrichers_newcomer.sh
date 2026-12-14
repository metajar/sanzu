#!/bin/sh
# Adding an enricher needs no change to any framework file (docs/enrichers.md, "Write your own").
# In a throwaway copy of this checkout, do what the walkthrough says and nothing more:
#   sanzu-enrich new port_service --keys dst_port:uint64 --outputs service
#   go test -race ./port_service, make enrichers-gen
# then check the copy:
#   quick (default, in make test-enrichers): gen --check, go vet + go test of the three Go modules,
#         i.e. every test that links the enricher packages or reads connect/enrichers/;
#   full  (make test-enrichers-newcomer, in the suite): `ci/run.sh check` of the copy, i.e. all of
#         make check: images, pipeline tests, Helm, docs site, licences. ~10 min.
# Go runs in the pinned Go image (only Docker needed). Full logs of a failing full run are copied to
# .ci-logs/newcomer/. Quiet on success but for one line.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-quick}
case "$mode" in quick | full) ;; *) echo "usage: $0 [quick|full]" >&2; exit 2 ;; esac
# A full run checks the copy with make check, which runs this script again: once is enough.
if [ -n "${SANZU_NEWCOMER_COPY:-}" ]; then
  echo "enrichers_newcomer: skipped inside a newcomer copy"
  exit 0
fi
img=$(sed -n 's/^FROM \(golang:[^ ]*\) AS deps$/\1/p' "$root/enrichers/build/Dockerfile")
[ -n "$img" ] || { echo "enrichers_newcomer: FAIL: no Go image in enrichers/build/Dockerfile" >&2; exit 1; }

copy=$(mktemp -d)
cleanup() {
  # The copy's engine images are tagged by its path (tests/enrichers_images.sh): never reused.
  tag=test-$(printf %s "$copy" | sha256sum | cut -c1-10)
  docker image rm -f "sanzu-connect:$tag" "sanzu-bento:$tag" >/dev/null 2>&1 || true
  rm -rf "$copy"
}
trap cleanup EXIT
# Tracked and new files as they are in the working tree (not ignored ones: .env, .ci-logs, caches).
(cd "$root" && git ls-files -z -co --exclude-standard | tar --null -T - --ignore-failed-read -cf - 2>/dev/null) |
  tar -xf - -C "$copy"
fail() { echo "enrichers_newcomer: FAIL: $*" >&2; exit 1; }

check=""
# shellcheck disable=SC2016  # expanded in the container
[ "$mode" = quick ] && check='
    go run ./cmd/sanzu-enrich gen --check
    modfile=$(sh build/connect/patches/apply.sh /tmp/sanzu-mod) # Connect as the image builds it
    for m in . build/connect build/bento; do
      flags=$GOFLAGS
      [ "$m" != build/connect ] || flags="$flags -modfile=$modfile"
      (cd "/repo/enrichers/$m" && GOFLAGS="$flags" go vet ./... && GOFLAGS="$flags" go test -short ./...)
    done'
# Files written in the container are handed back to this user, so that the copy can be removed.
docker run --rm -v "$copy:/repo" -v sanzu-go-cache:/cache \
  -e GOMODCACHE=/cache/mod -e GOCACHE=/cache/build -e GOTOOLCHAIN=local -e GOFLAGS=-buildvcs=false \
  "$img" sh -euc "
    trap 'chown -R $(id -u):$(id -g) /repo' EXIT
    cd /repo/enrichers
    go run ./cmd/sanzu-enrich new port_service --keys dst_port:uint64 --outputs service
    go test -race -count=1 ./port_service
    go run ./cmd/sanzu-enrich gen   # what make enrichers-gen runs
    $check" >"$copy/.newcomer.log" 2>&1 || { cat "$copy/.newcomer.log" >&2; fail "$mode: scaffold, generate or Go checks of the copy"; }

# What the walkthrough must have produced, so that the checks above saw the new enricher.
for f in enrichers/port_service/port_service.go connect/enrichers/port_service.yaml; do
  [ -f "$copy/$f" ] || fail "$f was not written"
done
grep -q '"github.com/metajar/sanzu/enrichers/port_service"' "$copy/enrichers/build/connect/cmd/sanzu-connect/imports.go" ||
  fail "the Connect build does not import port_service"
grep -q '^  port_service:$' "$copy/deploy/helm/sanzu/values.yaml" || fail "no enrichers.port_service block in values.yaml"
ls "$copy"/clickhouse/migrations/03*_enrich_port_service.sql >/dev/null 2>&1 || fail "no migration for port_service"

if [ "$mode" = full ]; then
  if ! (cd "$copy" && SANZU_NEWCOMER_COPY=1 ci/run.sh check) >"$copy/.newcomer.log" 2>&1; then
    cat "$copy/.newcomer.log" >&2
    rm -rf "$root/.ci-logs/newcomer" && mkdir -p "$root/.ci-logs" && cp -r "$copy/.ci-logs" "$root/.ci-logs/newcomer"
    fail "make check of a copy with a new enricher (logs: .ci-logs/newcomer/)"
  fi
  tail -n 1 "$copy/.newcomer.log"
fi
echo "enrichers_newcomer: $mode OK (port_service scaffolded and generated, no other file edited)"
