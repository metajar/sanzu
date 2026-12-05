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
