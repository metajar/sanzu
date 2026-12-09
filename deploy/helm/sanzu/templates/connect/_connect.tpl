{{/*
sanzu.connect.files: args for the files helpers (repo connect/ tree -> ConfigMap -> /connect).
data/gen/** is binary (MMDB etc.). It is the repo's SAMPLE enrichment data (synthetic GeoIP,
made-up exporter/interface/prefix names), so it is packaged only with connect.sampleData: true
and never when connect.dataVolume replaces /connect/data. With neither set, rendering fails.
Usage: include "sanzu.connect.files" $ | fromYaml, then set "ctx".
*/}}
{{- define "sanzu.connect.files" -}}
{{- $globs := list "files/connect/pipeline.yaml" "files/connect/pipeline-at-least-once.yaml" "files/connect/processors/*.yaml" "files/connect/proto/*.proto" -}}
{{- if not .Values.connect.dataVolume -}}
{{- if not .Values.connect.sampleData -}}
{{- fail "connect: no enrichment data. Set connect.dataVolume to a volume holding gen/ built from YOUR exporters/interfaces/prefixes CSVs and a real GeoIP DB (see deploy/helm/README.md), or set connect.sampleData=true for a demo. The repo's sample data has a synthetic GeoIP DB (fake countries and AS numbers) and made-up exporter, interface and prefix names; they would be written into flows and the flows_1h rollup, which is kept 365 days." -}}
{{- end -}}
{{- $globs = append $globs "files/connect/data/gen/**" -}}
{{- end -}}
globs: {{ toJson $globs }}
prefix: files/connect/
binary: ["data/gen/"]
maxBytes: 921600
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
pipeline's own default (60000 exactly-once, 20000 at-least-once).
*/}}
{{- define "sanzu.connect.checkpointLimit" -}}
{{- $p := .Values.connect.pipeline -}}
{{- if eq (include "sanzu.connect.delivery" .) "exactly-once" -}}{{ int ($p.checkpointLimit | default 60000) }}{{- else -}}{{ int ($p.checkpointLimit | default 20000) }}{{- end -}}
{{- end -}}

{{/*
sanzu.connect.sinkMaxInFlight: blocks the exactly-once output holds at once: connect.sink.maxInFlight, or
partitions x (ceil(checkpointLimit / blocks.count) + 1) when 0.
*/}}
{{- define "sanzu.connect.sinkMaxInFlight" -}}
{{- $parts := int .Values.kafka.topics.flowsRaw.partitions -}}
{{- $cp := int (include "sanzu.connect.checkpointLimit" .) -}}
{{- $count := int .Values.connect.blocks.count -}}
{{- $need := mul $parts (add (div (add $cp (sub $count 1)) $count) 1) -}}
{{- int (.Values.connect.sink.maxInFlight | default $need) -}}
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
{{- $img := .Values.images.connect | default "" -}}
{{- if regexMatch "(^|/)redpandadata/connect([:@]|$)" $img -}}
{{- fail (printf "connect.delivery exactly-once needs the Sanzu build of Connect (the components sanzu_block and sanzu_clickhouse), but images.connect is the stock image %s. Set images.connect to the Sanzu Connect image, or connect.delivery to at-least-once." $img) -}}
{{- end -}}
{{- $parts := int .Values.kafka.topics.flowsRaw.partitions -}}
{{- $cp := int (include "sanzu.connect.checkpointLimit" .) -}}
{{- $count := int $v.blocks.count -}}
{{- $rows := int $v.sink.maxRows -}}
{{- if lt $count 1 -}}{{- fail "connect.blocks.count must be at least 1" -}}{{- end -}}
{{- if lt $cp (add $rows $count) -}}
{{- fail (printf "connect.pipeline.checkpointLimit (%d) must be at least connect.sink.maxRows + connect.blocks.count (%d + %d): a full INSERT could not be held" $cp $rows $count) -}}
{{- end -}}
{{- $need := mul $parts (add (div (add $cp (sub $count 1)) $count) 1) -}}
{{- if lt (int (include "sanzu.connect.sinkMaxInFlight" .)) $need -}}
{{- fail (printf "connect.sink.maxInFlight (%d) must be at least kafka partitions x (ceil(checkpointLimit / blocks.count) + 1) = %d x (%d + 1) = %d, or blocks waiting for a predecessor can fill every slot. Set it to 0 to compute it." (int $v.sink.maxInFlight) $parts (div (add $cp (sub $count 1)) $count) $need) -}}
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
