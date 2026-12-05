#!/bin/sh
# schemas.sh : make sure kubeconform schemas for the pinned operator CRDs exist in
# $HELM_SCHEMA_CACHE/crds (default tests/helm/.cache). Sources are sha256-pinned; built once.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
cache="${HELM_SCHEMA_CACHE:-$here/.cache}"
out="$cache/crds"
stamp="$out/.stamp-v2"
[ -f "$stamp" ] && exit 0
# name|url|sha256
srcs='strimzi-1.3.1|https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.3.1/strimzi-crds-1.3.1.yaml|09f6db7000e27d6121e02334e666a55f06f8d62a9124e66adee6c84ec010bf41
altinity-0.27.4|https://raw.githubusercontent.com/Altinity/clickhouse-operator/release-0.27.4/deploy/operator/parts/crd.yaml|4d8187aa5a444330efe78840048b7bf266a9b9b29ab907ebe1dee8ecf3bc8a9c
promop-servicemonitors-v0.95.2|https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/v0.95.2/example/prometheus-operator-crd/monitoring.coreos.com_servicemonitors.yaml|373fabaf6f5b68c5a155fa94486d4e8a2863c4aa6478b066a62d0767cd86ab1f
promop-podmonitors-v0.95.2|https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/v0.95.2/example/prometheus-operator-crd/monitoring.coreos.com_podmonitors.yaml|29d555a01b8559d560376ecefc1bf84a15eca3066bf97020f81d87c552709cf6
promop-prometheusrules-v0.95.2|https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/v0.95.2/example/prometheus-operator-crd/monitoring.coreos.com_prometheusrules.yaml|76c6ed5e3e4fb1fd500506e21d33c6753e912e4380aef8f29960702d59ec81eb
cert-manager-v1.21.3|https://github.com/cert-manager/cert-manager/releases/download/v1.21.3/cert-manager.crds.yaml|29810b2a84c8ee0731a79679ee1dfd7e93cd750eb0244542eec47fa8700f2749'
rm -rf "$out"; mkdir -p "$out" "$cache/src"
echo "$srcs" | while IFS='|' read -r name url sha; do
    f="$cache/src/$name.yaml"
    if [ "$(sha256sum "$f" 2>/dev/null | cut -d' ' -f1)" != "$sha" ]; then
        curl -fsSL -o "$f.tmp" "$url" || { echo "schemas: download failed: $url" >&2; exit 1; }
        [ "$(sha256sum "$f.tmp" | cut -d' ' -f1)" = "$sha" ] || { echo "schemas: checksum mismatch: $url" >&2; exit 1; }
        mv "$f.tmp" "$f"
    fi
    "$here/yaml2json.sh" "$f" "$cache/src/$name.json"
    python3 -I "$here/crd2schema.py" "$cache/src/$name.json" "$out"
done
touch "$stamp"
