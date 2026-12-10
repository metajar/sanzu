{{/*
sanzu.connect.files: args for the files helpers (repo connect/ tree -> ConfigMap -> /connect).
data/gen/** is binary (MMDB etc.). It is the repo's SAMPLE enrichment data (synthetic GeoIP,
made-up exporter/interface/prefix names), so it is packaged only with connect.sampleData: true
and never when connect.dataVolume replaces /connect/data. With neither set, rendering fails.
Usage: include "sanzu.connect.files" $ | fromYaml, then set "ctx".
*/}}
{{- define "sanzu.connect.files" -}}
{{- include "sanzu.enrichers.validate" . -}}
{{- $globs := list "files/connect/pipeline.yaml" "files/connect/pipeline-at-least-once.yaml" "files/connect/processors/*.yaml" "files/connect/proto/*.proto" "files/connect/enrichers/*.yaml" -}}
{{- if not .Values.connect.dataVolume -}}
{{- if not .Values.connect.sampleData -}}
{{- fail "connect: no enrichment data. Set connect.dataVolume to a volume holding gen/ built from YOUR exporters/interfaces/prefixes CSVs and a real GeoIP DB (see deploy/helm/README.md), or set connect.sampleData=true for a demo. The repo's sample data has a synthetic GeoIP DB (fake countries and AS numbers) and made-up exporter, interface and prefix names; they would be written into flows and the flows_1h rollup, which is kept 365 days." -}}
{{- end -}}
{{- $globs = append $globs "files/connect/data/gen/**" -}}
{{- /* the customer enricher's demo source (its default `source`), sample data like gen/ */ -}}
{{- if (index (.Values.enrichers | default dict) "customer" | default dict).enabled -}}
{{- $globs = append $globs "files/connect/data/customers.csv" -}}
{{- end -}}
{{- end -}}
globs: {{ toJson $globs }}
prefix: files/connect/
binary: ["data/gen/"]
maxBytes: 921600
override: {{ include "sanzu.enrichers.overrides" . }}
{{- end -}}

{{/*
sanzu.connect.delivery: the validated delivery mode, "exactly-once" or "at-least-once".
*/}}
{{- define "sanzu.connect.delivery" -}}
{{- $d := .Values.connect.delivery | default "exactly-once" -}}
{{- if not (has $d (list "exactly-once" "at-least-once")) -}}
{{- fail (printf "connect.delivery must be exactly-once or at-least-once, got %q" $d) -}}
{{- end -}}
{{- $d -}}
{{- end -}}

{{/*
sanzu.connect.pipelineFile: the file under /connect that Connect runs.
*/}}
{{- define "sanzu.connect.pipelineFile" -}}
{{- if eq (include "sanzu.connect.delivery" .) "exactly-once" -}}pipeline.yaml{{- else -}}pipeline-at-least-once.yaml{{- end -}}
{{- end -}}

{{/*
sanzu.connect.checkpointLimit: un-acked records per partition: connect.pipeline.checkpointLimit, else the
pipeline's own default (20000 in both modes).
*/}}
{{- define "sanzu.connect.checkpointLimit" -}}
{{- $p := .Values.connect.pipeline -}}
{{- if eq (include "sanzu.connect.delivery" .) "exactly-once" -}}{{ int ($p.checkpointLimit | default 20000) }}{{- else -}}{{ int ($p.checkpointLimit | default 20000) }}{{- end -}}
{{- end -}}

{{/*
sanzu.connect.memoryLimit: the memory limit of a Connect pod: connect.resources.limits.memory, else the
default of the delivery mode (1Gi exactly-once: rows are held serialized and the sink bounds them;
3Gi at-least-once: in-flight flows are held as structured rows).
*/}}
{{- define "sanzu.connect.memoryLimit" -}}
{{- $set := dig "limits" "memory" "" (.Values.connect.resources | default dict) -}}
{{- if $set -}}{{ $set }}{{- else if eq (include "sanzu.connect.delivery" .) "exactly-once" -}}1Gi{{- else -}}3Gi{{- end -}}
{{- end -}}

{{/*
sanzu.connect.validate: refuses combinations that would run wrong. Included by the Connect Deployment.
*/}}
{{- define "sanzu.connect.validate" -}}
{{- $v := .Values.connect -}}
{{- $delivery := include "sanzu.connect.delivery" . -}}
{{- range $old, $new := dict "inputBatchCount" "connect.blocks.count" "inputBatchPeriod" "connect.blocks.period" -}}
{{- if and $v.pipeline (hasKey $v.pipeline $old) -}}
{{- fail (printf "connect.pipeline.%s was replaced by %s (connect.blocks.count and connect.blocks.period set the size and the time of a block of one partition; the exactly-once pipeline needs them, see deploy/helm/README.md). Remove connect.pipeline.%s." $old $new $old) -}}
{{- end -}}
{{- end -}}
{{- if eq $delivery "exactly-once" -}}
{{- $parts := int .Values.kafka.topics.flowsRaw.partitions -}}
{{- $cp := int (include "sanzu.connect.checkpointLimit" .) -}}
{{- $count := int $v.blocks.count -}}
{{- if lt $count 1 -}}{{- fail "connect.blocks.count must be at least 1" -}}{{- end -}}
{{- if lt $cp $count -}}
{{- fail (printf "connect.pipeline.checkpointLimit (%d) must be at least connect.blocks.count (%d): a block could never be completed" $cp $count) -}}
{{- end -}}
{{- /* The exactly-once output holds up to 1024 blocks at once (fixed in the sanzu_clickhouse adapter). Each
       partition can have ceil(checkpointLimit / blocks.count) blocks being written plus one being cut. */ -}}
{{- $held := mul $parts (add (div (add $cp (sub $count 1)) $count) 1) -}}
{{- if gt $held 1024 -}}
{{- fail (printf "kafka partitions x (ceil(connect.pipeline.checkpointLimit / connect.blocks.count) + 1) = %d x (%d + 1) = %d exceeds the 1024 blocks the exactly-once output holds at once. Lower connect.pipeline.checkpointLimit or raise connect.blocks.count." $parts (div (add $cp (sub $count 1)) $count) $held) -}}
{{- end -}}
{{- /* Raw flows are kept 15 days (TTL in clickhouse/migrations/0001_flows.sql). A flows-raw record that is still
       in Kafka when its raw row has expired would be stored again (and counted again in flows_1h, kept 365
       days). Kafka retention plus the longest consumer lag (a day) must stay below it. */ -}}
{{- $ttl := 360 -}}
{{- $ret := int .Values.kafka.topics.flowsRaw.retentionHours -}}
{{- if ge (add $ret 24) $ttl -}}
{{- fail (printf "kafka.topics.flowsRaw.retentionHours (%d) + 24 h must be below the raw flow retention of %d h (15 days, the TTL of sanzu.flows): with exactly-once delivery a record still in Kafka after its raw row expired would be stored again" $ret $ttl) -}}
{{- end -}}
{{- end -}}
{{- end -}}
