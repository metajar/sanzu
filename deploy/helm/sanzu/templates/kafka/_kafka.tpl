{{/* Kafka unit helpers. */}}

{{/* Name of the KafkaNodePool (dual-role controller+broker). */}}
{{- define "sanzu.kafka.poolName" -}}
dual
{{- end -}}

{{/* Metrics ConfigMap name and key. */}}
{{- define "sanzu.kafka.metricsConfigMap" -}}
{{- printf "%s-metrics" (include "sanzu.kafkaName" .) -}}
{{- end -}}
{{- define "sanzu.kafka.metricsKey" -}}
kafka-metrics-config.yml
{{- end -}}

{{/* Broker config: chart defaults with kafka.config merged over them (user wins). */}}
{{- define "sanzu.kafka.config" -}}
{{- $defaults := dict
  "default.replication.factor" 3
  "min.insync.replicas" 2
  "offsets.topic.replication.factor" 3
  "transaction.state.log.replication.factor" 3
  "transaction.state.log.min.isr" 2
  "auto.create.topics.enable" false
  "unclean.leader.election.enable" false -}}
{{- toYaml (merge (deepCopy (.Values.kafka.config | default dict)) $defaults) -}}
{{- end -}}

{{/*
Pod Security "restricted" for Strimzi pods (template.pod.securityContext / template.<container>.securityContext).
Strimzi images run as their own non-root user (1001), so no runAsUser here. A pod securityContext
replaces Strimzi's default one, so broker pods ("storage" true) keep fsGroup podSecurity.kafka.fsGroup (Strimzi's
default 0) for the persistent volume. readOnlyRootFilesystem is left to Strimzi (not required by restricted).
  sanzu.kafka.podSecurity: args dict "ctx" $ "storage" true|false
*/}}
{{- define "sanzu.kafka.podSecurity" -}}
runAsNonRoot: true
{{- if .storage }}
fsGroup: {{ int .ctx.Values.podSecurity.kafka.fsGroup }}
{{- end }}
seccompProfile:
  type: RuntimeDefault
{{- end -}}
{{- define "sanzu.kafka.containerSecurity" -}}
runAsNonRoot: true
allowPrivilegeEscalation: false
capabilities:
  drop: [ALL]
{{- end -}}

{{/*
Fail early on names that would break something later: a KafkaTopic's name is also its Kubernetes
object name; the names are pasted into PromQL and dashboard JSON; DLQ = input topic would loop.
*/}}
{{- define "sanzu.kafka.validateNames" -}}
{{- range $key := list "flowsRaw" "flowsDlq" -}}
{{- $n := (index $.Values.kafka.topics $key).name -}}
{{- if not (regexMatch "^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$" $n) -}}
{{- fail (printf "kafka.topics.%s.name %q: use lower-case letters, digits, '-' and '.' (it is also the KafkaTopic object name)" $key $n) -}}
{{- end -}}
{{- end -}}
{{- if eq .Values.kafka.topics.flowsRaw.name .Values.kafka.topics.flowsDlq.name -}}
{{- fail "kafka.topics.flowsRaw.name and kafka.topics.flowsDlq.name must differ" -}}
{{- end -}}
{{- if not (regexMatch "^[A-Za-z0-9._-]+$" .Values.kafka.connectGroup) -}}
{{- fail (printf "kafka.connectGroup %q: use letters, digits, '.', '_' and '-'" .Values.kafka.connectGroup) -}}
{{- end -}}
{{- end -}}

{{/*
Repo files that name the default topics/group (Prometheus rules, dashboards) with the configured
names put in. Two passes, so a configured name that contains a default one is not rewritten again.
Unchanged text when the names are the defaults. args: dict "ctx" $ "text" <string>
*/}}
{{- define "sanzu.kafka.renameDefaults" -}}
{{- $k := .ctx.Values.kafka -}}
{{- .text
    | replace "flows-raw" "\x00raw\x00" | replace "flows-dlq" "\x00dlq\x00" | replace "sanzu-connect" "\x00group\x00"
    | replace "\x00raw\x00" $k.topics.flowsRaw.name | replace "\x00dlq\x00" $k.topics.flowsDlq.name
    | replace "\x00group\x00" $k.connectGroup -}}
{{- end -}}

{{/* Kafka Exporter filters: the explicit value, else derived from the configured names. The
     exporter matches unanchored, hence ^$; default names keep the 0.1.0 expressions. */}}
{{- define "sanzu.kafka.exporterGroupRegex" -}}
{{- $g := .Values.kafka.connectGroup -}}
{{- if .Values.kafka.kafkaExporter.groupRegex -}}
{{- .Values.kafka.kafkaExporter.groupRegex -}}
{{- else if eq $g "sanzu-connect" -}}
{{- $g -}}
{{- else -}}
{{- printf "^%s$" (regexQuoteMeta $g) -}}
{{- end -}}
{{- end -}}
{{- define "sanzu.kafka.exporterTopicRegex" -}}
{{- $raw := .Values.kafka.topics.flowsRaw.name -}}
{{- $dlq := .Values.kafka.topics.flowsDlq.name -}}
{{- if .Values.kafka.kafkaExporter.topicRegex -}}
{{- .Values.kafka.kafkaExporter.topicRegex -}}
{{- else if and (eq $raw "flows-raw") (eq $dlq "flows-dlq") -}}
flows-.*
{{- else -}}
{{- printf "^(%s|%s)$" (regexQuoteMeta $raw) (regexQuoteMeta $dlq) -}}
{{- end -}}
{{- end -}}
