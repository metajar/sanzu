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

{{/* Set the Prometheus job label to the Docker job name (prometheus/prometheus.yaml), so the
     repo's rule files (job="connect", ...) work unchanged on Kubernetes. args: the job name. */}}
{{- define "sanzu.monitoring.jobRelabel" -}}
relabelings:
  - action: replace
    targetLabel: job
    replacement: {{ . }}
{{- end -}}

{{/* The repo's Docker scrape job <name> from prometheus/prometheus.yaml (files/prometheus symlink),
     as a dict, or empty. Used to reuse its query instead of copying it. args: dict "ctx" $ "job" "x" */}}
{{- define "sanzu.monitoring.dockerJob" -}}
{{- $cfg := .ctx.Files.Get "files/prometheus/prometheus.yaml" | fromYaml -}}
{{- range (default (list) $cfg.scrape_configs) -}}
{{- if eq .job_name $.job -}}{{- toJson . -}}{{- end -}}
{{- end -}}
{{- end -}}
