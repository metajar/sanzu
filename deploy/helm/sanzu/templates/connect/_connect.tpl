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
sanzu.kafka.flowsRawSegmentHours: hours after which flows-raw starts a new segment (segment.ms): 6, or the retention if that is shorter.
*/}}
{{- define "sanzu.kafka.flowsRawSegmentHours" -}}
{{- min 6 (int .Values.kafka.topics.flowsRaw.retentionHours) -}}
{{- end -}}

{{/*
sanzu.connect.rawTTLHours: after how many hours raw flows are deleted, read from the migrations (the last one that sets the TTL
of sanzu.flows_local wins). A TTL changed by hand in ClickHouse is not seen here: Connect reads the real one and warns.
*/}}
{{- define "sanzu.connect.rawTTLHours" -}}
{{- $days := "" -}}
{{- range $path, $content := .Files.Glob "files/clickhouse/migrations/*.sql" -}}
{{- $sql := regexReplaceAll "(?m)--.*$" (toString $content) "" -}}
{{- range regexFindAll "ALTER TABLE sanzu\\.flows_local\\s[^;]*MODIFY TTL[^;]*" $sql -1 -}}
{{- with regexFind "INTERVAL [0-9]+ DAY DELETE" . -}}{{- $days = regexFind "[0-9]+" . -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $days -}}{{- fail "no migration in files/clickhouse/migrations sets a DELETE TTL in days on sanzu.flows_local" -}}{{- end -}}
{{- mul (int $days) 24 -}}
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
{{- /* The exactly-once output sends a row older than max(raw TTL - 48 h, 60 h) to flows-dlq (enrichers/sink/expired.go):
       raw's parts of that day may already be expiring. So Kafka must not keep records that long: a late replay of them
       would be dead-lettered instead of stored. Kafka deletes whole segments, so a record stays for the retention plus one
       segment (segment.ms, kafka/topics.yaml). 24 h of margin on top. */ -}}
{{- $ttl := int (include "sanzu.connect.rawTTLHours" .) -}}
{{- $cutoff := max (sub $ttl 48) 60 -}}
{{- $ret := int .Values.kafka.topics.flowsRaw.retentionHours -}}
{{- $seg := int (include "sanzu.kafka.flowsRawSegmentHours" .) -}}
{{- if ge (add $ret $seg 24) $cutoff -}}
{{- fail (printf "kafka.topics.flowsRaw.retentionHours (%d) is too long for exactly-once delivery: lower it to at most %d. Raw flows are deleted after %d h, so Connect sends rows older than %d h to the dead-letter topic, and Kafka retention + one segment (%d h) + 24 h must stay below that" $ret (sub $cutoff (add $seg 25)) $ttl $cutoff $seg) -}}
{{- end -}}
{{- end -}}
{{- end -}}
