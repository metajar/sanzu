{{/* Grafana unit helpers. */}}

{{- define "sanzu.grafana.name" -}}
{{- printf "%s-grafana" (include "sanzu.fullname" .) -}}
{{- end -}}

{{/* Admin credentials Secret: grafana.adminSecret or the generated one. */}}
{{- define "sanzu.grafana.adminSecret" -}}
{{- default (printf "%s-admin" (include "sanzu.grafana.name" .)) .Values.grafana.adminSecret -}}
{{- end -}}

{{/* Files args for the provisioning tree (grafana/provisioning/**, mounted unchanged). */}}
{{- define "sanzu.grafana.provisioningFiles" -}}
{{- toJson (dict "globs" (list "files/grafana/provisioning/**") "prefix" "files/grafana/provisioning/" "maxBytes" 921600) -}}
{{- end -}}

{{/* Sorted chart paths of the dashboards (grafana/dashboards/*.json), newline-separated. */}}
{{- define "sanzu.grafana.dashboardPaths" -}}
{{- include "sanzu.filesList" (dict "ctx" . "globs" (list "files/grafana/dashboards/*.json")) -}}
{{- end -}}

{{/* ConfigMap name for one dashboard path: <fullname>-dashboard-<file stem, DNS-safe>. */}}
{{- define "sanzu.grafana.dashboardConfigMap" -}}
{{- $stem := regexReplaceAll "[^a-z0-9-]+" (base .path | trimSuffix ".json" | lower) "-" | trimAll "-" -}}
{{- printf "%s-dashboard-%s" (include "sanzu.fullname" .ctx) $stem | trunc 63 | trimSuffix "-" -}}
{{- end -}}
