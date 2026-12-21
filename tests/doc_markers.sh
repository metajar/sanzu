#!/bin/sh
# No draft marker ships: "TODO(lead)" or the word "drafted" (any case) in docs/, README.md, deploy/helm/README.md,
# CHANGELOG.md or the site sources (pubhtml/). No Docker needed.
# Usage: tests/doc_markers.sh [ROOT]     check the tree at ROOT (default: the repo)
#        tests/doc_markers.sh --selftest  check the check itself on a scratch tree
# Exit 0: none found. Exit 1: found, each line printed with file and line number.
# A sentence like "an upstream issue is written and not filed" is not a marker; write it without the word.
set -eu

check() {
    root=$1
    found=0
    for p in docs README.md deploy/helm/README.md CHANGELOG.md pubhtml; do
        [ -e "$root/$p" ] || continue
        if grep -rnIiE 'TODO\(lead\)|(^|[^A-Za-z])drafted([^A-Za-z]|$)' "$root/$p" --exclude-dir=research; then found=1; fi
    done
    return $found
}

if [ "${1:-}" = "--selftest" ]; then
    t=$(mktemp -d); trap 'rm -rf "$t"' EXIT
    mkdir -p "$t/docs/research" "$t/pubhtml" "$t/deploy/helm"
    printf 'A clean sentence. An upstream issue is written and not filed.\n' > "$t/docs/a.md"
    printf 'TODO is fine, and so is redrafted text.\n' > "$t/CHANGELOG.md"
    printf 'Old note: drafted for the design.\n' > "$t/docs/research/old.md"
    check "$t" >/dev/null || { echo "selftest: clean tree was refused"; exit 1; }
    for bad in "docs/a.md:(Drafted.)" "CHANGELOG.md:TODO(lead): figure" "pubhtml/p.html:<!-- TODO(lead) -->" "deploy/helm/README.md:it is drafted, not run" "README.md:Drafted"; do
        f=${bad%%:*}; text=${bad#*:}
        cp -r "$t" "$t.copy"; printf '%s\n' "$text" >> "$t.copy/$f"
        if check "$t.copy" >/dev/null; then echo "selftest: marker in $f not found"; rm -rf "$t.copy"; exit 1; fi
        rm -rf "$t.copy"
    done
    echo "doc_markers selftest: OK"
    exit 0
fi

root=${1:-$(dirname "$0")/..}
if check "$root"; then echo "doc markers: none"; else echo "doc markers: the lines above must be replaced by a plain sentence"; exit 1; fi
