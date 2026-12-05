{{/* Monitoring unit helpers. */}}

{{/* Labels for every monitoring object: chart labels + monitoring.labels (Prometheus selectors). */}}
{{- define "sanzu.monitoring.labels" -}}
{{ include "sanzu.labels" (dict "ctx" .ctx "component" .component) }}
{{- include "sanzu.monitoringLabels" .ctx }}
{{- end -}}

{{/* Rule-file ConfigMap-safe object name from a path: <fullname>-<file stem, DNS-safe>. */}}
{{- define "sanzu.monitoring.ruleName" -}}
{{- $stem := regexReplaceAll "[^a-z0-9-]+" (base .path | trimSuffix ".yml" | trimSuffix ".yaml" | lower) "-" | trimAll "-" -}}
{{- printf "%s-%s" (include "sanzu.fullname" .ctx) $stem | trunc 63 | trimSuffix "-" -}}
{{- end -}}
