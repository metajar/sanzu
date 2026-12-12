#!/bin/sh
# make test-helm: cluster-free checks of deploy/helm/sanzu. Quiet on success, non-zero on failure.
#  1. every entry in the chart's files/ is a symlink into the repo (single source, no copies)
#  2. for each values case tests/helm/values/*.yaml: helm lint --strict, helm template,
#     kubeconform -strict (k8s $KUBE_VERSION + pinned Strimzi / Altinity / prometheus-operator CRDs)
#     and the release NOTES (helm install --dry-run=client) into <case>.notes
#  3. each tests/helm/values-fail/*.yaml must FAIL to render, with the text of its "# expect:" line
#  4. tests/helm/assert_*.py on the rendered JSON (one <case>.json per values case, plus
#     upgrade/<case>.json rendered with --is-upgrade)
# Env: SANZU_TOOLS_DIR (pinned binaries), HELM_SCHEMA_CACHE (CRD schemas + kubeconform cache),
#      HELM_CASES="default ha" (subset), KEEP_RENDER=1 (keep and print the render dir).
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
. tests/helm/tools.sh
need helm kubeconform
chart=deploy/helm/sanzu
cache="${HELM_SCHEMA_CACHE:-$root/tests/helm/.cache}"
KUBE_VERSION="${KUBE_VERSION:-1.35.0}"
HELM_SCHEMA_CACHE="$cache" tests/helm/schemas.sh
mkdir -p "$cache/kubeconform"
render=$(mktemp -d)
[ "${KEEP_RENDER:-}" = 1 ] && echo "render dir: $render" >&2 || trap 'rm -rf "$render"' EXIT
fail=0
err() { echo "test-helm: $*" >&2; fail=1; }

# 1. symlinks
for f in "$chart"/files/* "$chart"/files/.[!.]*; do
    [ -e "$f" ] || [ -L "$f" ] || continue
    if [ ! -L "$f" ]; then err "$f is not a symlink (files/ must only link into the repo)"; continue; fi
    t=$(readlink -f "$f") || { err "$f: dangling symlink"; continue; }
    case "$t" in "$root"/*) ;; *) err "$f points outside the repo: $t" ;; esac
    [ -e "$t" ] || err "$f: dangling symlink"
done

# 2. lint, render, validate
cases="${HELM_CASES:-$(ls tests/helm/values/*.yaml | xargs -n1 basename | sed 's/\.yaml$//')}"
for c in $cases; do
    v="tests/helm/values/$c.yaml"
    [ -f "$v" ] || { err "no values case $v"; continue; }
    if ! out=$(helm lint --strict "$chart" -f "$v" --namespace sanzu 2>&1); then
        err "helm lint ($c):"; echo "$out" | grep -v 'found symbolic link' >&2; continue
    fi
    if ! helm template sanzu "$chart" -f "$v" --namespace sanzu > "$render/$c.yaml" 2> "$render/$c.err"; then
        err "helm template ($c):"; grep -v 'found symbolic link' "$render/$c.err" >&2; continue
    fi
    if ! out=$(kubeconform -strict -summary=false -kubernetes-version "$KUBE_VERSION" \
            -cache "$cache/kubeconform" -schema-location default \
            -schema-location "$cache/crds/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
            "$render/$c.yaml" 2>&1); then
        err "kubeconform ($c):"; echo "$out" >&2
    fi
    tests/helm/yaml2json.sh "$render/$c.yaml" "$render/$c.json" || err "yaml2json ($c)"
    mkdir -p "$render/upgrade"
    if helm template sanzu "$chart" -f "$v" --namespace sanzu --is-upgrade > "$render/upgrade/$c.yaml" 2> "$render/$c.err"; then
        tests/helm/yaml2json.sh "$render/upgrade/$c.yaml" "$render/upgrade/$c.json" || err "yaml2json ($c, upgrade)"
    else
        err "helm template --is-upgrade ($c):"; grep -v 'found symbolic link' "$render/$c.err" >&2
    fi
    helm install --dry-run=client sanzu "$chart" -f "$v" --namespace sanzu 2>/dev/null \
        | sed -n '/^NOTES:/,$p' > "$render/$c.notes" || err "helm install --dry-run ($c)"
done

# 2b. the documented example values (deploy/helm/examples/): lint, render, validate (no assertions)
for v in deploy/helm/examples/*.yaml; do
    [ -f "$v" ] || continue
    c="example-$(basename "$v" .yaml)"
    if ! out=$(helm lint --strict "$chart" -f "$v" --namespace sanzu 2>&1); then
        err "helm lint ($v):"; echo "$out" | grep -v 'found symbolic link' >&2; continue
    fi
    if ! helm template sanzu "$chart" -f "$v" --namespace sanzu > "$render/$c.yaml.example" 2> "$render/$c.err"; then
        err "helm template ($v):"; grep -v 'found symbolic link' "$render/$c.err" >&2; continue
    fi
    if ! out=$(kubeconform -strict -summary=false -kubernetes-version "$KUBE_VERSION" \
            -cache "$cache/kubeconform" -schema-location default \
            -schema-location "$cache/crds/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
            "$render/$c.yaml.example" 2>&1); then
        err "kubeconform ($v):"; echo "$out" >&2
    fi
    # with the file's own documented private-registry lines activated (its commented `#  - name: X` block
    # under the top-level `imagePullSecrets: []`; none documented = failure): assert_examples.py checks
    # every pod carries X.
    mkdir -p "$render/examples"
    if ! python3 tests/helm/assert_examples.py --activate "$v" > "$render/examples/$c.values.yaml" 2> "$render/$c.err"; then
        err "$v:"; cat "$render/$c.err" >&2; continue
    fi
    if helm template sanzu "$chart" -f "$render/examples/$c.values.yaml" --namespace sanzu \
            > "$render/examples/$c.yaml" 2> "$render/$c.err"; then
        tests/helm/yaml2json.sh "$render/examples/$c.yaml" "$render/examples/$c.json" || err "yaml2json ($v)"
    else
        err "helm template ($v, activated imagePullSecrets):"; grep -v 'found symbolic link' "$render/$c.err" >&2
    fi
done

# 3. values that must refuse to render
for v in tests/helm/values-fail/*.yaml; do
    [ -f "$v" ] || continue
    want=$(sed -n 's/^# expect: //p' "$v" | head -n1)
    [ -n "$want" ] || { err "$v: no '# expect:' line"; continue; }
    if helm template sanzu "$chart" -f "$v" --namespace sanzu > /dev/null 2> "$render/fail.err"; then
        err "$v rendered, but must fail with: $want"
    elif ! grep -qF -- "$want" "$render/fail.err"; then
        err "$v failed without '$want':"; grep -v 'found symbolic link' "$render/fail.err" >&2
    fi
done

# 4. assertions
if [ "$fail" = 0 ]; then
    for a in tests/helm/assert_*.py; do
        [ -f "$a" ] || continue
        python3 "$a" "$render" || err "$a failed"
    done
fi
exit "$fail"
