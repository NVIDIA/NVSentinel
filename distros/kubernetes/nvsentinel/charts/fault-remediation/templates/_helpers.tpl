{{/*
Expand the name of the chart.
*/}}
{{- define "fault-remediation.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "fault-remediation.fullname" -}}
{{- "fault-remediation" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "fault-remediation.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "fault-remediation.labels" -}}
helm.sh/chart: {{ include "fault-remediation.chart" . }}
{{ include "fault-remediation.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "fault-remediation.selectorLabels" -}}
app.kubernetes.io/name: {{ include "fault-remediation.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
fault-remediation.ruleSets.validate checks the remediation outcome. It prints nothing.
Call it after nvsentinel.ruleSets.validate. This release accepts only stop: true.
A stop rule set can use Node and HealthEvent rules, so a stop can depend on the fault.
*/}}
{{- define "fault-remediation.ruleSets.validate" -}}
{{- $path := .path -}}
{{- range $i, $ruleSet := .ruleSets -}}
{{- $at := printf "%s[%d]" $path $i -}}
{{- $remediation := $ruleSet.remediation -}}
{{- if hasKey $remediation "action" -}}
{{- fail (printf "%s.remediation.action is not supported in this release. Set remediation.stop to true." $at) -}}
{{- end -}}
{{- range $key, $_ := $remediation -}}
{{- if ne $key "stop" -}}
{{- fail (printf "%s.remediation has unknown key %q. This release accepts only stop." $at $key) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
