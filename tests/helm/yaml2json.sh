#!/bin/sh
# yaml2json.sh IN.yaml OUT.json : multi-document YAML -> JSON array, using the pinned helm
# (fromYaml/toJson) so the tests need no PyYAML. Empty documents are dropped.
set -eu
in="$1"; out="$2"
d=$(mktemp -d); trap 'rm -rf "$d"' EXIT
mkdir -p "$d/c/templates" "$d/c/files"
printf 'apiVersion: v2\nname: y2j\nversion: 0.0.0\n' > "$d/c/Chart.yaml"
cp "$in" "$d/c/files/in.yaml"
cat > "$d/c/templates/out.yaml" <<'T'
{{- $docs := list -}}
{{- range regexSplit "(?m)^---[ \t]*$" (.Files.Get "files/in.yaml") -1 -}}
{{- $o := fromYaml . -}}
{{- if hasKey $o "Error" -}}{{- fail (printf "YAML parse error: %s" (get $o "Error")) -}}{{- end -}}
{{- if $o -}}{{- $docs = append $docs $o -}}{{- end -}}
{{- end -}}
# {{ dict "docs" $docs | toJson }}
T
helm template y2j "$d/c" 2>/dev/null | sed -n 's/^# {"docs"/{"docs"/p' > "$out.tmp" || { echo "yaml2json: helm failed on $in" >&2; helm template y2j "$d/c" >&2; exit 1; }
[ -s "$out.tmp" ] || { echo "yaml2json: no output for $in" >&2; helm template y2j "$d/c" >&2 || true; exit 1; }
mv "$out.tmp" "$out"
