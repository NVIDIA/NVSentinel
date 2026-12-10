{{/*
Expand the name of the chart.
*/}}
{{- define "node-drainer.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "node-drainer.fullname" -}}
{{- "node-drainer" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "node-drainer.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "node-drainer.labels" -}}
helm.sh/chart: {{ include "node-drainer.chart" . }}
{{ include "node-drainer.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "node-drainer.selectorLabels" -}}
app.kubernetes.io/name: {{ include "node-drainer.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
node-drainer.ruleSets.validate checks the drain outcome. It prints nothing.
Call it after nvsentinel.ruleSets.validate. This release accepts only stop: true,
and a stop rule set can use only Node rules.
*/}}
{{- define "node-drainer.ruleSets.validate" -}}
{{- $path := .path -}}
{{- range $i, $ruleSet := .ruleSets -}}
{{- $at := printf "%s[%d]" $path $i -}}
{{- $drain := $ruleSet.drain -}}
{{- if hasKey $drain "method" -}}
{{- fail (printf "%s.drain.method is not supported in this release. Set drain.stop to true." $at) -}}
{{- end -}}
{{- range $key, $_ := $drain -}}
{{- if ne $key "stop" -}}
{{- fail (printf "%s.drain has unknown key %q. This release accepts only stop." $at $key) -}}
{{- end -}}
{{- end -}}
{{- range ($ruleSet.match.all | default $ruleSet.match.any) -}}
{{- if eq .kind "HealthEvent" -}}
{{- fail (printf "%s stop rule set must use only Node rules." $at) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
