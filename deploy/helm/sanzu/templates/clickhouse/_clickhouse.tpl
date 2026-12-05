{{/* ------------------------------------------------------------------ ClickHouse unit helpers */}}

{{/* Per-replica Service / pod hostnames the operator creates: chi-<chi>-<cluster>-<shard>-<replica>.
     These are the <host> values in remote_servers (system.clusters.host_name). One per line. */}}
{{- define "sanzu.clickhouse.replicaHosts" -}}
{{- $chi := include "sanzu.chiName" . -}}
{{- $cluster := .Values.clickhouse.cluster -}}
{{- range $s := until (int .Values.clickhouse.shardsCount) }}
{{- range $r := until (int $.Values.clickhouse.replicasCount) }}
{{ printf "chi-%s-%s-%d-%d" $chi $cluster $s $r }}
{{- end }}
{{- end }}
{{- end -}}

{{/* DNS names the server certificate must cover, one per line. */}}
{{- define "sanzu.clickhouse.dnsNames" -}}
{{- $ns := .Release.Namespace -}}
{{- $chi := include "sanzu.chiName" . -}}
{{ printf "clickhouse-%s" $chi }}
{{ printf "clickhouse-%s.%s.svc" $chi $ns }}
{{ printf "clickhouse-%s.%s.svc.cluster.local" $chi $ns }}
{{ printf "*.%s.svc" $ns }}
{{ printf "*.%s.svc.cluster.local" $ns }}
{{- range splitList "\n" (include "sanzu.clickhouse.replicaHosts" .) }}
{{- if . }}
{{ . }}
{{- end }}
{{- end }}
{{- range .Values.clickhouse.tls.extraDnsNames }}
{{ . }}
{{- end }}
{{- end -}}

{{/* Secret that holds the chart-generated CA (ca.crt, ca.key); never mounted into pods. */}}
{{- define "sanzu.clickhouse.caSecretName" -}}
{{- printf "%s-clickhouse-ca" (include "sanzu.fullname" .) -}}
{{- end -}}

{{/* ConfigMap with the clickhouse-client TLS config (config.d/sanzu-tls.xml). */}}
{{- define "sanzu.clickhouse.clientConfigName" -}}
{{- printf "%s-clickhouse-client" (include "sanzu.fullname" .) -}}
{{- end -}}

{{/* ConfigMap with clickhouse/migrations/*.sql and clickhouse/migrate.sh. */}}
{{- define "sanzu.clickhouse.migrationsArgs" -}}
{{- toJson (dict "globs" (list "files/clickhouse/migrate.sh" "files/clickhouse/migrations/*.sql") "prefix" "files/clickhouse/" "maxBytes" 921600) -}}
{{- end -}}

{{/* Preferred (soft) pod anti-affinity across nodes. args: dict "key" <label> "value" <value> */}}
{{- define "sanzu.clickhouse.antiAffinity" -}}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{ .key }}: {{ .value | quote }}
{{- end -}}

{{/* Volumes + mounts a clickhouse-client pod (Job/CronJob) needs for TLS: client config + CA. */}}
{{- define "sanzu.clickhouse.clientVolumes" -}}
- name: client-config
  configMap:
    name: {{ include "sanzu.clickhouse.clientConfigName" . }}
- name: clickhouse-ca
  secret:
    secretName: {{ include "sanzu.chTlsSecretName" . }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end -}}
{{- define "sanzu.clickhouse.clientVolumeMounts" -}}
- name: client-config
  mountPath: /etc/clickhouse-client/config.d
  readOnly: true
- name: clickhouse-ca
  mountPath: /etc/clickhouse-client/tls
  readOnly: true
{{- end -}}

{{/* Non-root pod security for clickhouse-client pods (the image's clickhouse user, uid 101). */}}
{{- define "sanzu.clickhouse.clientPodSecurity" -}}
runAsNonRoot: true
runAsUser: 101
runAsGroup: 101
seccompProfile:
  type: RuntimeDefault
{{- end -}}
{{- define "sanzu.clickhouse.clientContainerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}
