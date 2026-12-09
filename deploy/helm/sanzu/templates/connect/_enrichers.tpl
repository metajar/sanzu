{{- /*
Sanzu enrichers (docs/enrichers.md). Everything here is driven by enrichers/manifest.json
(files/enrichers-manifest.json, written by `make enrichers-gen`) and the repo's
connect/enrichers/<name>.yaml, so a new enricher needs only its values block.
*/ -}}

{{/* sanzu.enrichers.manifest: {<name>: manifest entry} as JSON. */}}
{{- define "sanzu.enrichers.manifest" -}}
{{- $raw := .Files.Get "files/enrichers-manifest.json" | required "files/enrichers-manifest.json is missing" | fromJson -}}
{{- if hasKey $raw "Error" -}}{{- fail (printf "enrichers/manifest.json: %s" $raw.Error) -}}{{- end -}}
{{- $out := dict -}}
{{- range $raw.enrichers -}}{{- $_ := set $out .name . -}}{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/* sanzu.enrichers.enabled: sorted names of the enabled enrichers, as a JSON list. */}}
{{- define "sanzu.enrichers.enabled" -}}
{{- $on := list -}}
{{- range $name := keys (.Values.enrichers | default dict) | sortAlpha -}}
{{- if (index $.Values.enrichers $name | default dict).enabled -}}{{- $on = append $on $name -}}{{- end -}}
{{- end -}}
{{- toJson $on -}}
{{- end -}}

{{- define "sanzu.enrichers.envName" -}}
{{- printf "SANZU_ENRICH_%s_%s" (upper .name) (upper .field) -}}
{{- end -}}

{{/* A YAML value after `${VAR:default}` expansion with nothing set: its default. */}}
{{- define "sanzu.enrichers.yamlDefault" -}}
{{- if kindIs "invalid" . -}}
{{- else if kindIs "string" . -}}
{{- regexReplaceAll `\$\{[A-Za-z_][A-Za-z0-9_.]*(:([^}]*))?\}` . "${2}" -}}
{{- else -}}
{{- . -}}
{{- end -}}
{{- end -}}

{{/* Whole numbers from values arrive as float64 and would render as 2.68435456e+08. */}}
{{- define "sanzu.enrichers.plain" -}}
{{- if kindIs "float64" .v -}}
{{- if eq (float64 (int64 .v)) .v -}}{{- $_ := set .into .k (int64 .v) -}}{{- else -}}{{- $_ := set .into .k .v -}}{{- end -}}
{{- else -}}
{{- $_ := set .into .k .v -}}
{{- end -}}
{{- end -}}

{{/*
sanzu.enrichers.validate: fail on anything in .Values.enrichers the manifest does not allow.
Every message names the value to change.
*/}}
{{- define "sanzu.enrichers.validate" -}}
{{- $manifest := include "sanzu.enrichers.manifest" . | fromJson -}}
{{- $extraEnv := dict -}}
{{- range .Values.connect.env -}}{{- $_ := set $extraEnv .name true -}}{{- end -}}
{{- range $name, $v := .Values.enrichers | default dict -}}
{{- $v = $v | default dict -}}
{{- if not (hasKey $manifest $name) -}}
{{- fail (printf "enrichers.%s: no such enricher in enrichers/manifest.json (it has: %s)" $name (keys $manifest | sortAlpha | join ", ")) -}}
{{- end -}}
{{- $m := index $manifest $name -}}
{{- $remote := ne (get $m "type" | default "") "" -}}
{{- $fields := dict -}}
{{- range $m.config -}}{{- $_ := set $fields .name . -}}{{- end -}}
{{- range $k, $_ := get $v "config" | default dict -}}
{{- if $remote -}}
{{- fail (printf "enrichers.%s.config: a %s enricher is configured in connect/enrichers/%s.yaml, not here" $name (get $m "type") $name) -}}
{{- else if not (hasKey $fields $k) -}}
{{- fail (printf "enrichers.%s.config.%s: unknown key (it has: %s)" $name $k (keys $fields | sortAlpha | join ", ")) -}}
{{- else if get (get $fields $k) "secret" -}}
{{- fail (printf "enrichers.%s.config.%s is a secret: never put it in values; set enrichers.%s.secretRef.%s to {name, key} of an existing Secret" $name $k $name $k) -}}
{{- end -}}
{{- end -}}
{{- range $k, $_ := get $v "secretRef" | default dict -}}
{{- if and (not $remote) (not (get (get $fields $k | default dict) "secret")) -}}
{{- fail (printf "enrichers.%s.secretRef.%s: %s has no secret of that name" $name $k $name) -}}
{{- end -}}
{{- end -}}
{{- range $k, $_ := get $v "settings" | default dict -}}
{{- if not (hasKey $m.settings $k) -}}
{{- fail (printf "enrichers.%s.settings.%s: unknown setting (it has: %s)" $name $k (keys $m.settings | sortAlpha | join ", ")) -}}
{{- end -}}
{{- end -}}
{{- if get $v "enabled" -}}
{{- $path := printf "files/connect/enrichers/%s.yaml" $name -}}
{{- $file := $.Files.Get $path | required (printf "enrichers.%s.enabled: connect/enrichers/%s.yaml is missing from the chart (run `make enrichers-gen`)" $name $name) | fromYaml -}}
{{- $yamlConfig := get (get $file $name | default dict) "config" | default dict -}}
{{- range $k, $f := $fields -}}
{{- if get $f "required" -}}
{{- if get $f "secret" -}}
{{- if and (not (get (get $v "secretRef" | default dict) $k)) (not (hasKey $extraEnv (include "sanzu.enrichers.envName" (dict "name" $name "field" $k)))) -}}
{{- fail (printf "enrichers.%s.secretRef.%s is required: {name, key} of an existing Secret holding the %s" $name $k $k) -}}
{{- end -}}
{{- else if and (not (get (get $v "config" | default dict) $k)) (not (include "sanzu.enrichers.yamlDefault" (get $yamlConfig $k))) -}}
{{- fail (printf "enrichers.%s.config.%s is required" $name $k) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
sanzu.enrichers.overrides: {chart path: content} replacing the YAML of each enabled enricher, with
enabled: true and the values' config and settings written in. Other files ship byte for byte.
*/}}
{{- define "sanzu.enrichers.overrides" -}}
{{- $out := dict -}}
{{- range $name := include "sanzu.enrichers.enabled" . | fromJsonArray -}}
{{- $v := index $.Values.enrichers $name -}}
{{- $path := printf "files/connect/enrichers/%s.yaml" $name -}}
{{- $doc := $.Files.Get $path | fromYaml -}}
{{- if hasKey $doc "Error" -}}{{- fail (printf "%s: %s" $path $doc.Error) -}}{{- end -}}
{{- $e := get $doc $name | required (printf "%s does not configure %s" $path $name) -}}
{{- $_ := set $e "enabled" true -}}
{{- if get $v "config" -}}
{{- $cfg := get $e "config" | default dict -}}
{{- range $k, $val := get $v "config" -}}{{- include "sanzu.enrichers.plain" (dict "into" $cfg "k" $k "v" $val) -}}{{- end -}}
{{- $_ := set $e "config" $cfg -}}
{{- end -}}
{{- range $k, $val := get $v "settings" | default dict -}}{{- include "sanzu.enrichers.plain" (dict "into" $e "k" $k "v" $val) -}}{{- end -}}
{{- $_ := set $out $path (printf "# Rendered by the Sanzu chart from connect/enrichers/%s.yaml and values enrichers.%s.\n%s\n" $name $name (toYaml $doc)) -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/* Env entries (YAML list) for the enabled enrichers' secretRefs. */}}
{{- define "sanzu.enrichers.secretEnv" -}}
{{- range $name := include "sanzu.enrichers.enabled" . | fromJsonArray }}
{{- $refs := get (index $.Values.enrichers $name) "secretRef" | default dict }}
{{- range $field := keys $refs | sortAlpha }}
{{- $ref := get $refs $field }}
- name: {{ include "sanzu.enrichers.envName" (dict "name" $name "field" $field) }}
  valueFrom:
    secretKeyRef:
      name: {{ required (printf "enrichers.%s.secretRef.%s.name is required" $name $field) $ref.name | quote }}
      key: {{ required (printf "enrichers.%s.secretRef.%s.key is required" $name $field) $ref.key | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
sanzu.connect.goMemLimit: Go's soft memory limit. connect.goMemLimit wins; otherwise 90 % of
the memory limit when it is given in Mi or Gi (80 % exactly-once, the figure the sink derives itself and
its in-flight budget is measured against; 90 % at-least-once); "" (no GOMEMLIMIT) otherwise.
*/}}
{{- define "sanzu.connect.goMemLimit" -}}
{{- $v := .Values.connect -}}
{{- if $v.goMemLimit -}}
{{- $v.goMemLimit -}}
{{- else -}}
{{- $limit := include "sanzu.connect.memoryLimit" . -}}
{{- $pct := 9 -}}
{{- if eq (include "sanzu.connect.delivery" .) "exactly-once" -}}{{- $pct = 8 -}}{{- end -}}
{{- if regexMatch `^[0-9]+Gi$` $limit -}}
{{- printf "%dMiB" (div (mul (int64 (trimSuffix "Gi" $limit)) 1024 $pct) 10) -}}
{{- else if regexMatch `^[0-9]+Mi$` $limit -}}
{{- printf "%dMiB" (div (mul (int64 (trimSuffix "Mi" $limit)) $pct) 10) -}}
{{- end -}}
{{- end -}}
{{- end -}}
