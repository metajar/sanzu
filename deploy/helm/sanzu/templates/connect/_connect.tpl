{{/*
sanzu.connect.files: args for the files helpers (repo connect/ tree -> ConfigMap -> /connect).
data/gen/** is binary (MMDB etc.) and is left out when connect.dataVolume replaces /connect/data.
Usage: include "sanzu.connect.files" $ | fromYaml, then set "ctx".
*/}}
{{- define "sanzu.connect.files" -}}
{{- $globs := list "files/connect/pipeline.yaml" "files/connect/processors/*.yaml" "files/connect/proto/*.proto" -}}
{{- if not .Values.connect.dataVolume -}}
{{- $globs = append $globs "files/connect/data/gen/**" -}}
{{- end -}}
globs: {{ toJson $globs }}
prefix: files/connect/
binary: ["data/gen/"]
maxBytes: 921600
{{- end -}}
