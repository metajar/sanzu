{{/*
sanzu.connect.files: args for the files helpers (repo connect/ tree -> ConfigMap -> /connect).
data/gen/** is binary (MMDB etc.). It is the repo's SAMPLE enrichment data (synthetic GeoIP,
made-up exporter/interface/prefix names), so it is packaged only with connect.sampleData: true
and never when connect.dataVolume replaces /connect/data. With neither set, rendering fails.
Usage: include "sanzu.connect.files" $ | fromYaml, then set "ctx".
*/}}
{{- define "sanzu.connect.files" -}}
{{- $globs := list "files/connect/pipeline.yaml" "files/connect/processors/*.yaml" "files/connect/proto/*.proto" -}}
{{- if not .Values.connect.dataVolume -}}
{{- if not .Values.connect.sampleData -}}
{{- fail "connect: no enrichment data. Set connect.dataVolume to a volume holding gen/ built from YOUR exporters/interfaces/prefixes CSVs and a real GeoIP DB (see deploy/helm/README.md), or set connect.sampleData=true for a demo. The repo's sample data has a synthetic GeoIP DB (fake countries and AS numbers) and made-up exporter, interface and prefix names; they would be written into flows and the flows_1h rollup, which is kept 365 days." -}}
{{- end -}}
{{- $globs = append $globs "files/connect/data/gen/**" -}}
{{- end -}}
globs: {{ toJson $globs }}
prefix: files/connect/
binary: ["data/gen/"]
maxBytes: 921600
{{- end -}}
