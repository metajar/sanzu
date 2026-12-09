{{/* Grafana unit helpers. */}}

{{- define "sanzu.grafana.name" -}}
{{- printf "%s-grafana" (include "sanzu.fullname" .) -}}
{{- end -}}

{{/* Admin credentials Secret: grafana.adminSecret or the generated one. */}}
{{- define "sanzu.grafana.adminSecret" -}}
{{- default (printf "%s-admin" (include "sanzu.grafana.name" .)) .Values.grafana.adminSecret -}}
{{- end -}}

{{/* Files args for the provisioning tree (grafana/provisioning/**), mounted unchanged except one number:
     the forensics datasource's queryTimeout follows clickhouse.forensicsLimits.maxExecutionTime - 10. The
     plugin sends max_execution_time = queryTimeout + 5 with every query, which ClickHouse refuses above
     the profile's constraint. The default (600) gives the repo file's 590. */}}
{{- define "sanzu.grafana.provisioningFiles" -}}
{{- $path := "files/grafana/provisioning/datasources/clickhouse.yaml" -}}
{{- $text := .Files.Get $path -}}
{{- $line := "(?m)^( +queryTimeout: )[0-9]+$" -}}
{{- if ne (len (regexFindAll $line $text -1)) 1 -}}
{{- fail (printf "%s: expected exactly one queryTimeout line (the forensics datasource)" $path) -}}
{{- end -}}
{{- $timeout := sub (int64 .Values.clickhouse.forensicsLimits.maxExecutionTime) 10 -}}
{{- $override := dict $path (regexReplaceAll $line $text (printf "${1}%d" $timeout)) -}}
{{- toJson (dict "globs" (list "files/grafana/provisioning/**") "prefix" "files/grafana/provisioning/" "maxBytes" 921600 "override" $override) -}}
{{- end -}}

{{/* Sorted chart paths of the enabled dashboards (grafana/dashboards/*.json), newline-separated.
     grafana.dashboards.operations.enabled=false leaves operations.json out. */}}
{{- define "sanzu.grafana.dashboardPaths" -}}
{{- $paths := splitList "\n" (include "sanzu.filesList" (dict "ctx" . "globs" (list "files/grafana/dashboards/*.json"))) -}}
{{- if not .Values.grafana.dashboards.operations.enabled -}}
{{- $paths = without $paths "files/grafana/dashboards/operations.json" -}}
{{- end -}}
{{- join "\n" $paths -}}
{{- end -}}

{{/* ConfigMap name for one dashboard path: <fullname>-dashboard-<file stem, DNS-safe>. */}}
{{- define "sanzu.grafana.dashboardConfigMap" -}}
{{- $stem := regexReplaceAll "[^a-z0-9-]+" (base .path | trimSuffix ".json" | lower) "-" | trimAll "-" -}}
{{- printf "%s-dashboard-%s" (include "sanzu.fullname" .ctx) $stem | trunc 63 | trimSuffix "-" -}}
{{- end -}}
