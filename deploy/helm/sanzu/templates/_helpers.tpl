{{/* ------------------------------------------------------------------ names */}}

{{- define "sanzu.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Release-derived prefix for every object: <release> (or fullnameOverride). */}}
{{- define "sanzu.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Common labels. Usage: include "sanzu.labels" (dict "ctx" $ "component" "connect") */}}
{{- define "sanzu.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .ctx.Chart.Name .ctx.Chart.Version | replace "+" "_" }}
app.kubernetes.io/managed-by: {{ .ctx.Release.Service }}
app.kubernetes.io/part-of: sanzu
app.kubernetes.io/version: {{ .ctx.Chart.AppVersion | quote }}
{{ include "sanzu.selectorLabels" . }}
{{- with .ctx.Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/* Selector labels. Usage: include "sanzu.selectorLabels" (dict "ctx" $ "component" "connect") */}}
{{- define "sanzu.selectorLabels" -}}
app.kubernetes.io/name: {{ include "sanzu.name" .ctx }}
app.kubernetes.io/instance: {{ .ctx.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/* Image reference from images.<key>. Usage: include "sanzu.image" (dict "ctx" $ "key" "connect") */}}
{{- define "sanzu.image" -}}
{{- $img := index .ctx.Values.images .key -}}
{{- $img = required (printf "images.%s is required" .key) $img -}}
{{- if eq .key "goflow2" -}}
{{- if regexMatch `(^|/)netsampler/goflow2([:@]|$)` $img -}}
{{- fail (printf "images.goflow2 is %q: the stock goflow2 image has no -transport.kafka.acks/retry/idempotent/buffer flags (the chart passes them). Use the Sanzu build (default ghcr.io/metajar/sanzu-goflow2; build it with `make goflow2-image` and push it to your registry), see goflow2/README.md" $img) -}}
{{- end -}}
{{- if not (regexMatch `(@|:[^/]*$)` $img) -}}
{{- $img = printf "%s:%s" $img .ctx.Chart.AppVersion -}}
{{- end -}}
{{- end -}}
{{- if eq .key "connect" -}}
{{- if regexMatch `(^|/)redpandadata/connect([:@]|$)` $img -}}
{{- fail (printf "images.connect is %q: the stock Redpanda Connect image cannot run this pipeline (connect/processors/enrich_plugins.yaml needs the sanzu_enrichers processor). Use the Sanzu build (default ghcr.io/metajar/sanzu-connect; build it with `make connect-image` and push it to your registry), see deploy/helm/README.md#connect-image" $img) -}}
{{- end -}}
{{- /* a repository without tag or digest gets the chart's appVersion */ -}}
{{- if not (regexMatch `(@|:[^/]*$)` $img) -}}
{{- $img = printf "%s:%s" $img .ctx.Chart.AppVersion -}}
{{- end -}}
{{- end -}}
{{- $img -}}
{{- end -}}

{{/* ------------------------------------------------------------------ Kafka */}}

{{/* Strimzi Kafka cluster name. */}}
{{- define "sanzu.kafkaName" -}}
{{- default (printf "%s-kafka" (include "sanzu.fullname" .)) .Values.kafka.name -}}
{{- end -}}

{{/* TLS + SCRAM bootstrap address (listener "tls", port 9093). */}}
{{- define "sanzu.kafkaBootstrap" -}}
{{- printf "%s-kafka-bootstrap.%s.svc:9093" (include "sanzu.kafkaName" .) .Release.Namespace -}}
{{- end -}}

{{/* Secret holding the Strimzi cluster CA certificate (key ca.crt). */}}
{{- define "sanzu.kafkaCaSecret" -}}
{{- printf "%s-cluster-ca-cert" (include "sanzu.kafkaName" .) -}}
{{- end -}}

{{/* KafkaUser names (Strimzi writes a Secret of the same name, key "password"). */}}
{{- define "sanzu.kafkaUserGoflow2" -}}
{{- printf "%s-goflow2" (include "sanzu.fullname" .) -}}
{{- end -}}
{{- define "sanzu.kafkaUserConnect" -}}
{{- printf "%s-connect" (include "sanzu.fullname" .) -}}
{{- end -}}

{{/* ------------------------------------------------------------------ ClickHouse */}}

{{/* ClickHouseInstallation name. */}}
{{- define "sanzu.chiName" -}}
{{- default (include "sanzu.fullname" .) .Values.clickhouse.name -}}
{{- end -}}

{{/* ClickHouseKeeperInstallation name. */}}
{{- define "sanzu.chkName" -}}
{{- printf "%s-keeper" (include "sanzu.fullname" .) -}}
{{- end -}}

{{/* Service the Altinity operator creates for the whole CHI: clickhouse-<chi>. */}}
{{- define "sanzu.clickhouseHost" -}}
{{- printf "clickhouse-%s.%s.svc" (include "sanzu.chiName" .) .Release.Namespace -}}
{{- end -}}

{{/* Secret with ClickHouse user passwords: admin-password, ingest-password, grafana-password,
     forensics-password, metrics-password. */}}
{{- define "sanzu.chSecretName" -}}
{{- default (printf "%s-clickhouse-users" (include "sanzu.fullname" .)) .Values.clickhouse.auth.existingSecret -}}
{{- end -}}

{{/* Secret with the ClickHouse server certificate: tls.crt, tls.key, ca.crt. */}}
{{- define "sanzu.chTlsSecretName" -}}
{{- default (printf "%s-clickhouse-tls" (include "sanzu.fullname" .)) .Values.clickhouse.tls.existingSecret -}}
{{- end -}}

{{/* ------------------------------------------------------------------ repo files -> ConfigMaps

Repo files reach the chart through symlinks in files/ (single source). A ConfigMap key
cannot contain "/", so a relative path "a/b/c.yaml" becomes key "a__b__c.yaml" and the
volume's items map it back, giving pods the same tree as the Docker bind mounts.

sanzu.filesList: newline-separated sorted list of chart paths matching any glob (dotfiles skipped).
  args: dict "ctx" $ "globs" (list "files/connect/pipeline.yaml" "files/connect/processors/*.yaml")
*/}}
{{- define "sanzu.filesList" -}}
{{- $seen := dict -}}
{{- range .globs -}}
{{- range $path, $_ := $.ctx.Files.Glob . -}}
{{- if not (hasPrefix "." (base $path)) -}}{{/* dotfiles (.gitkeep, ...) never ship */}}
{{- $_ := set $seen $path true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- keys $seen | sortAlpha | join "\n" -}}
{{- end -}}

{{/* sanzu.fileKey: ConfigMap key for a path relative to the prefix. args: dict "path" "files/connect/a/b" "prefix" "files/connect/" */}}
{{- define "sanzu.fileKey" -}}
{{- trimPrefix .prefix .path | replace "/" "__" -}}
{{- end -}}

{{/*
sanzu.filesConfigMapData: the data: / binaryData: sections of a ConfigMap.
  args: dict "ctx" $ "globs" (list ...) "prefix" "files/connect/" "binary" (list "data/gen/") "maxBytes" 921600
  "override" (optional): {chart path: content} used instead of the file's own content.
  Paths whose relative path starts with any "binary" prefix go to binaryData (base64).
  Fails rendering when the total size exceeds maxBytes (ConfigMaps are limited to 1 MiB).
*/}}
{{- define "sanzu.filesConfigMapData" -}}
{{- $ctx := .ctx -}}
{{- $prefix := .prefix -}}
{{- $binary := default (list) .binary -}}
{{- $text := dict -}}
{{- $bin := dict -}}
{{- $total := 0 -}}
{{- range $path := splitList "\n" (include "sanzu.filesList" .) -}}
{{- if $path -}}
{{- $rel := trimPrefix $prefix $path -}}
{{- $key := include "sanzu.fileKey" (dict "path" $path "prefix" $prefix) -}}
{{- $isBin := false -}}
{{- range $binary -}}{{- if hasPrefix . $rel -}}{{- $isBin = true -}}{{- end -}}{{- end -}}
{{- $content := get ($.override | default dict) $path | default ($ctx.Files.Get $path) -}}
{{- $total = add $total (len $content) -}}
{{- if $isBin -}}
{{- $_ := set $bin $key ($content | b64enc) -}}
{{- else -}}
{{- $_ := set $text $key $content -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and .maxBytes (gt $total (int .maxBytes)) -}}
{{- fail (printf "files under %s add up to %d bytes, over the %d-byte ConfigMap budget; mount the data from a volume instead (see values)" $prefix $total (int .maxBytes)) -}}
{{- end -}}
{{- if $text }}
data:
{{- range $k := keys $text | sortAlpha }}
  {{ $k }}: {{ index $text $k | quote }}
{{- end }}
{{- end }}
{{- if $bin }}
binaryData:
{{- range $k := keys $bin | sortAlpha }}
  {{ $k }}: {{ index $bin $k | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
sanzu.filesVolumeItems: "items:" list for a configMap volume, mapping keys back to relative paths.
  args: same dict as sanzu.filesConfigMapData. Output is a YAML list (indent it yourself).
*/}}
{{- define "sanzu.filesVolumeItems" -}}
{{- $prefix := .prefix -}}
{{- range $path := splitList "\n" (include "sanzu.filesList" .) }}
{{- if $path }}
- key: {{ include "sanzu.fileKey" (dict "path" $path "prefix" $prefix) }}
  path: {{ trimPrefix $prefix $path }}
{{- end }}
{{- end }}
{{- end -}}

{{/* sanzu.filesChecksum: sha256 over the matched files (paths + contents), for pod annotations. */}}
{{- define "sanzu.filesChecksum" -}}
{{- $ctx := .ctx -}}
{{- $acc := "" -}}
{{- range $path := splitList "\n" (include "sanzu.filesList" .) -}}
{{- if $path -}}
{{- $acc = printf "%s\n%s\n%s" $acc $path (get ($.override | default dict) $path | default ($ctx.Files.Get $path) | sha256sum) -}}
{{- end -}}
{{- end -}}
{{- $acc | sha256sum -}}
{{- end -}}

{{/* sanzu.monitoringLabels: extra labels for ServiceMonitor/PodMonitor/PrometheusRule. */}}
{{- define "sanzu.monitoringLabels" -}}
{{- with .Values.monitoring.labels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
sanzu.lookupOrGenerate: keep a generated secret value across upgrades.
  args: dict "ctx" $ "secret" "<name>" "key" "<key>" "length" 32
*/}}
{{- define "sanzu.lookupOrGenerate" -}}
{{- $existing := lookup "v1" "Secret" .ctx.Release.Namespace .secret -}}
{{- if and $existing (hasKey $existing.data .key) -}}
{{- index $existing.data .key | b64dec -}}
{{- else -}}
{{- randAlphaNum (int (default 32 .length)) -}}
{{- end -}}
{{- end -}}

{{/* ------------------------------------------------------------------ pod security

Pod Security Standard "restricted" for every pod the chart renders (see deploy/helm/README.md).
uids/gids come from podSecurity.<key> in values (defaults = the pinned images' own users).

sanzu.podSecurity: pod-level securityContext body.
  args: dict "ctx" $ "key" "goflow2"
sanzu.containerSecurity: container-level securityContext body.
  args: dict "readOnly" true   (readOnlyRootFilesystem; the pod must mount emptyDirs where it writes)
*/}}
{{- define "sanzu.podSecurity" -}}
{{- $p := required (printf "podSecurity.%s is required" .key) (index .ctx.Values.podSecurity .key) -}}
runAsNonRoot: true
runAsUser: {{ int $p.runAsUser }}
runAsGroup: {{ int $p.runAsGroup }}
fsGroup: {{ int (default $p.runAsGroup $p.fsGroup) }}
seccompProfile:
  type: RuntimeDefault
{{- end -}}
{{- define "sanzu.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: {{ .readOnly | default false }}
capabilities:
  drop: [ALL]
{{- end -}}
