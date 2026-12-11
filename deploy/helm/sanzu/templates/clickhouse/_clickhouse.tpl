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

{{/* Pod anti-affinity across nodes (or zones). args: dict "key" <label> "value" <value> "mode" preferred|required
     "topologyKey" <key>. preferred (default): soft, pods may share a node when there are too few. required: hard,
     one pod of this kind per topology domain, a pod stays Pending when there is no free one. */}}
{{- define "sanzu.clickhouse.antiAffinity" -}}
{{- $mode := .mode | default "preferred" -}}
{{- if not (has $mode (list "preferred" "required")) -}}{{- fail (printf "antiAffinity must be preferred or required, got %q" $mode) -}}{{- end -}}
{{- $tk := .topologyKey | default "kubernetes.io/hostname" -}}
podAntiAffinity:
{{- if eq $mode "required" }}
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: {{ $tk }}
      labelSelector:
        matchLabels:
          {{ .key }}: {{ .value | quote }}
{{- else }}
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: {{ $tk }}
        labelSelector:
          matchLabels:
            {{ .key }}: {{ .value | quote }}
{{- end }}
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

{{/* Pod security for clickhouse-client pods (the image's clickhouse user, podSecurity.clickhouse). */}}
{{- define "sanzu.clickhouse.clientPodSecurity" -}}
{{- include "sanzu.podSecurity" (dict "ctx" . "key" "clickhouse") -}}
{{- end -}}
{{- define "sanzu.clickhouse.clientContainerSecurity" -}}
{{- include "sanzu.containerSecurity" (dict "readOnly" true) -}}
{{- end -}}

{{/* clickhouse.cluster becomes part of pod and Service names (chi-<chi>-<cluster>-<shard>-<replica>)
     and is quoted into ON CLUSTER '...': a DNS label of at most 15 characters, checked early. */}}
{{- define "sanzu.clickhouse.validateCluster" -}}
{{- $c := toString .Values.clickhouse.cluster -}}
{{- if or (not (regexMatch "^[a-z0-9]([a-z0-9-]*[a-z0-9])?$" $c)) (gt (len $c) 15) -}}
{{- fail (printf "clickhouse.cluster %q: use lower-case letters, digits and '-' (not at the ends), at most 15 characters (it is part of the ClickHouse pod and Service names)" $c) -}}
{{- end -}}
{{- end -}}
