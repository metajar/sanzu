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
