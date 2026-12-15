{{/*
Expand the name of the chart.
*/}}
{{- define "provider.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "provider.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "provider.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "provider.labels" -}}
helm.sh/chart: {{ include "provider.chart" . }}
{{ include "provider.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "provider.selectorLabels" -}}
app.kubernetes.io/name: {{ include "provider.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "provider.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "provider.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Comma-separated canonical usernames allowed to call the gRPC service: the janitor
controller's ServiceAccount in the release namespace, then auth.allowedUsernames.

The janitor is derived rather than listed because the namespace is a fact the chart
already knows: a hardcoded namespace installs cleanly into any other namespace and
then has every call rejected at runtime. The janitor must not be "default": that
would allow every pod that runs as the namespace's default ServiceAccount.

Entries in auth.allowedUsernames are passed through verbatim, never trimmed or
given a namespace, because an entry that does not match exactly can never equal the
username TokenReview reports.
*/}}
{{- define "provider.allowedUsernames" -}}
{{- $sa := .Values.janitorServiceAccountName | default "" -}}
{{- if or (eq $sa "") (eq $sa "default") -}}
{{- fail "janitor-provider.janitorServiceAccountName must name the janitor controller's dedicated ServiceAccount, not \"default\": the provider only accepts calls from it. Set it to janitor.serviceAccount.name when janitor.serviceAccount.create is false" -}}
{{- end -}}
{{- $names := list (printf "system:serviceaccount:%s:%s" .Release.Namespace $sa) -}}
{{- range (.Values.auth.allowedUsernames | default list) -}}
{{- if not (regexMatch "^system:serviceaccount:[a-z0-9]([-a-z0-9]*[a-z0-9])?:[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$" .) -}}
{{- fail (printf "janitor-provider.auth.allowedUsernames entry %q is not a canonical Kubernetes username; want \"system:serviceaccount:<namespace>:<name>\". The namespace must be a DNS-1123 label and the name a DNS-1123 subdomain, so stray whitespace or capitals are refused rather than trimmed: an entry that does not match exactly can never equal the username TokenReview reports" .) -}}
{{- end -}}
{{- /* Same reason as janitorServiceAccountName above: "default" is every pod that names no ServiceAccount. */ -}}
{{- if eq (splitList ":" . | last) "default" -}}
{{- fail (printf "janitor-provider.auth.allowedUsernames entry %q names a \"default\" ServiceAccount, which every pod in that namespace that does not name a ServiceAccount runs as. Allow a dedicated ServiceAccount instead" .) -}}
{{- end -}}
{{- $names = append $names . -}}
{{- end -}}
{{- $names | uniq | join "," -}}
{{- end }}

{{/*
The one audience the provider validates tokens against, for AUTH_AUDIENCES.

The list is refused unless it has exactly one non-blank entry. The provider
validates a single audience and does not start with several. An empty list is
worse: it would render AUTH_AUDIENCES="", which the provider reads as "no
authentication", so every caller would be accepted. Failing here turns both into
a failed render instead of a crash-looping pod or an open service.
*/}}
{{- define "provider.audience" -}}
{{- $auds := .Values.auth.audiences -}}
{{- if not (kindIs "slice" $auds) -}}
{{- fail (printf "janitor-provider.auth.audiences must be a list with exactly one audience, got %s %#v" (kindOf $auds) $auds) -}}
{{- end -}}
{{- if ne (len $auds) 1 -}}
{{- fail (printf "janitor-provider.auth.audiences must list exactly one audience, got %d. The provider validates a single audience, and an empty list would turn authentication off" (len $auds)) -}}
{{- end -}}
{{- $aud := index $auds 0 -}}
{{- if not (kindIs "string" $aud) -}}
{{- fail (printf "janitor-provider.auth.audiences entry must be a string, got %s %#v" (kindOf $aud) $aud) -}}
{{- end -}}
{{- if eq (trim $aud) "" -}}
{{- fail "janitor-provider.auth.audiences entry must not be blank: a blank audience would turn authentication off" -}}
{{- end -}}
{{- trim $aud -}}
{{- end }}
