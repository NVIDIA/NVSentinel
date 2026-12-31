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
Call it after nvsentinel.ruleSets.validate, which checks that the outcome sets exactly one of
stop: true and action. An action must be a key of maintenance.actions.
A rule set can use Node and HealthEvent rules, so the outcome can depend on the fault.
*/}}
{{- define "fault-remediation.ruleSets.validate" -}}
{{- $path := .path -}}
{{- $actions := .actions | default dict -}}
{{- range $i, $ruleSet := .ruleSets -}}
{{- $at := printf "%s[%d]" $path $i -}}
{{- $remediation := $ruleSet.remediation -}}
{{- range $key, $_ := $remediation -}}
{{- if not (has $key (list "stop" "action")) -}}
{{- fail (printf "%s.remediation has unknown key %q. Set stop: true or action." $at $key) -}}
{{- end -}}
{{- end -}}
{{- if hasKey $remediation "action" -}}
{{- if not (hasKey $actions (toString $remediation.action)) -}}
{{- fail (printf "%s.remediation.action %q is not a key of maintenance.actions." $at (toString $remediation.action)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
