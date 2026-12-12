{{- /*
goflow2 pod template (metadata + spec), shared by the Deployment (collector/deployment.yaml) and the
DaemonSet (collector/daemonset.yaml) so the two kinds cannot drift: containers, producer flags,
volumes and security are written once. args: dict "ctx" <root context> "kind" Deployment|DaemonSet.
Only the topology spread differs (a DaemonSet already runs one pod per selected node).
*/ -}}
{{- define "sanzu.goflow2.podTemplate" -}}
{{- $ := .ctx }}
{{- $kind := .kind }}
{{- $files := dict "ctx" $ "globs" (list "files/goflow2/mapping.yaml") "prefix" "files/goflow2/" }}
{{- $v := $.Values.goflow2 -}}
{{- if $v.hostPort }}
{{- if ne $kind "DaemonSet" }}
{{- fail "goflow2.hostPort needs goflow2.kind: DaemonSet: a hostPort binds the node's port, so a second pod on the same node could not start; a Deployment cannot guarantee one pod per node" }}
{{- end }}
{{- if eq $v.service.type "LoadBalancer" }}
{{- fail "goflow2.hostPort is set with goflow2.service.type LoadBalancer: on k3s ServiceLB (and any LB that opens host ports) the load balancer's own pod takes the same hostPort 2055/6343 on every node, so the two conflict and one of them stays Pending. Use goflow2.service.type ClusterIP or NodePort with hostPort and send the exporters to the node addresses (deploy/helm/README.md, Collector placement)" }}
{{- end }}
{{- end }}
metadata:
  labels:
    {{- include "sanzu.labels" (dict "ctx" $ "component" "goflow2") | nindent 4 }}
  annotations:
    checksum/mapping: {{ include "sanzu.filesChecksum" $files }}
spec:
  {{- with $.Values.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- if eq $kind "Deployment" }}
  topologySpreadConstraints:
    - maxSkew: 1
      topologyKey: kubernetes.io/hostname
      whenUnsatisfiable: ScheduleAnyway
      labelSelector:
        matchLabels:
          {{- include "sanzu.selectorLabels" (dict "ctx" $ "component" "goflow2") | nindent 10 }}
  {{- end }}
  {{- with $v.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with $v.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with $v.affinity }}
  affinity:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  # goflow2 never calls the Kubernetes API.
  automountServiceAccountToken: false
  securityContext:
    {{- include "sanzu.podSecurity" (dict "ctx" $ "key" "goflow2") | nindent 4 }}
  containers:
    - name: goflow2
      image: {{ include "sanzu.image" (dict "ctx" $ "key" "goflow2") }}
      imagePullPolicy: {{ $.Values.images.pullPolicy }}
      args:
        - -listen=netflow://:2055?queue_size={{ $v.queueSize }},sflow://:6343?queue_size={{ $v.queueSize }}
        - -addr=:8080
        - -format=bin
        - -mapping=/etc/goflow2/mapping.yaml
        - -transport=kafka
        - -transport.kafka.brokers={{ include "sanzu.kafkaBootstrap" $ }}
        - -transport.kafka.topic={{ $.Values.kafka.topics.flowsRaw.name }}
        - -transport.kafka.hashing
        - -transport.kafka.version=2.8.0
        - -transport.kafka.flushfreq={{ $v.flushFreq }}
        - -transport.kafka.acks={{ $v.producer.acks }}
        {{- if $v.producer.idempotent }}
        - -transport.kafka.idempotent
        {{- end }}
        - -transport.kafka.maxopenrequests={{ $v.producer.maxOpenRequests }}
        - -transport.kafka.retry.max={{ $v.producer.retryMax }}
        - -transport.kafka.retry.backoff={{ $v.producer.retryBackoff }}
        - -transport.kafka.metadata.retry.max={{ $v.producer.metadataRetryMax }}
        - -transport.kafka.metadata.retry.backoff={{ $v.producer.metadataRetryBackoff }}
        - -transport.kafka.metadata.refresh={{ $v.producer.metadataRefresh }}
        - -transport.kafka.buffer.messages={{ $v.producer.bufferMessages }}
        - -transport.kafka.tls
        - -transport.kafka.tls.ca=/etc/sanzu/kafka-ca/ca.crt
        - -transport.kafka.sasl=scram-sha512
        {{- range $v.extraArgs }}
        - {{ . | quote }}
        {{- end }}
      env:
        - name: KAFKA_SASL_USER
          value: {{ include "sanzu.kafkaUserGoflow2" $ | quote }}
        - name: KAFKA_SASL_PASS
          valueFrom:
            secretKeyRef:
              name: {{ include "sanzu.kafkaUserGoflow2" $ }}
              key: password
      ports:
        - name: netflow
          containerPort: 2055
          {{- if $v.hostPort }}
          hostPort: {{ $v.service.netflowPort }}
          {{- end }}
          protocol: UDP
        - name: sflow
          containerPort: 6343
          {{- if $v.hostPort }}
          hostPort: {{ $v.service.sflowPort }}
          {{- end }}
          protocol: UDP
        - name: metrics
          containerPort: 8080
          protocol: TCP
      readinessProbe:
        httpGet: {path: /__health, port: metrics}
        periodSeconds: 5
        timeoutSeconds: 3
      livenessProbe:
        httpGet: {path: /__health, port: metrics}
        initialDelaySeconds: 10
        periodSeconds: 10
        timeoutSeconds: 3
        failureThreshold: 6
      {{- with $v.resources }}
      resources:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      securityContext:
        {{- include "sanzu.containerSecurity" (dict "readOnly" true) | nindent 8 }}
      volumeMounts:
        - name: tmp
          mountPath: /tmp
        - name: mapping
          mountPath: /etc/goflow2
          readOnly: true
        - name: kafka-ca
          mountPath: /etc/sanzu/kafka-ca
          readOnly: true
    {{- if $v.udpMetrics.enabled }}
    - name: udp-metrics
      image: {{ include "sanzu.image" (dict "ctx" $ "key" "nodeExporter") }}
      imagePullPolicy: {{ $.Values.images.pullPolicy }}
      args:
        - --collector.disable-defaults
        - --collector.netstat
        - --collector.netstat.fields=^Udp6?_(InDatagrams|InErrors|RcvbufErrors|NoPorts)$
        - --collector.udp_queues
        - --web.disable-exporter-metrics
        - --web.listen-address=:9100
      ports:
        - name: udp-metrics
          containerPort: 9100
          protocol: TCP
      livenessProbe:
        httpGet: {path: /, port: udp-metrics}
        periodSeconds: 10
        timeoutSeconds: 3
        failureThreshold: 6
      {{- with $v.udpMetrics.resources }}
      resources:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      securityContext:
        {{- include "sanzu.containerSecurity" (dict "readOnly" true) | nindent 8 }}
    {{- end }}
  volumes:
    - name: tmp
      emptyDir:
        sizeLimit: 64Mi
    - name: mapping
      configMap:
        name: {{ include "sanzu.fullname" $ }}-goflow2-mapping
        items:
          {{- include "sanzu.filesVolumeItems" $files | nindent 10 }}
    - name: kafka-ca
      secret:
        secretName: {{ include "sanzu.kafkaCaSecret" $ }}
        items:
          - key: ca.crt
            path: ca.crt
{{- end -}}
