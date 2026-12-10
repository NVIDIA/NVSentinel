{{/*
Expand the name of the chart.
*/}}
{{- define "lifecycle-manager.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "lifecycle-manager.fullname" -}}
{{- if .Values.fullNameOverride }}
{{- .Values.fullNameOverride | trunc 63 | trimSuffix "-" }}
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
{{- define "lifecycle-manager.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "lifecycle-manager.labels" -}}
helm.sh/chart: {{ include "lifecycle-manager.chart" . }}
{{ include "lifecycle-manager.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "lifecycle-manager.selectorLabels" -}}
app.kubernetes.io/name: {{ include "lifecycle-manager.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "lifecycle-manager.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "lifecycle-manager.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Chart-local copies of the umbrella chart's nvsentinel.pcAuth.* helpers, so this
chart still renders on its own (`helm template` of this directory alone loads
the subchart without its parent, which `make helm-lint` does for every chart).

They are deliberately named lifecycle-manager.* rather than nvsentinel.*: Helm
template names are GLOBAL across the whole chart tree, and a subchart definition
wins over the parent's, so reusing the nvsentinel.* names here would silently
override the umbrella's helpers for every other chart — making later edits to
nvsentinel/templates/_helpers.tpl take no effect at all.

They read the same global values as the umbrella versions AND must apply the
same strictness, or a quoted "false" refused by the umbrella would silently
ENABLE token injection when this chart is rendered standalone. Keep the checks
identical to that file until the shared helpers move into a proper Helm library
chart; tests/pc_auth_strictness_test.yaml is what catches the two drifting.
*/}}
{{- define "lifecycle-manager.pcAuth.enabled" -}}
{{- $auth := ((.Values.global).platformConnectorAuth) | default dict -}}
{{- $enabled := $auth.enabled -}}
{{- if not (kindIs "bool" $enabled) -}}
{{- fail (printf "global.platformConnectorAuth.enabled must be a boolean (true or false), got %s %#v. Quoted strings, null and numbers are refused because they would silently enable or disable authentication." (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end -}}

{{- define "lifecycle-manager.pcAuth.mountPath" -}}
{{- required "global.platformConnectorAuth.tokenMountPath is required when platform-connector auth is enabled" (((.Values.global).platformConnectorAuth).tokenMountPath) -}}
{{- end -}}

{{- define "lifecycle-manager.pcAuth.tokenPath" -}}
{{- printf "%s/token" (include "lifecycle-manager.pcAuth.mountPath" .) -}}
{{- end -}}

{{- define "lifecycle-manager.pcAuth.volume" -}}
- name: platform-connector-token
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ required "global.platformConnectorAuth.audience is required when platform-connector auth is enabled" (((.Values.global).platformConnectorAuth).audience) | quote }}
          expirationSeconds: {{ include "lifecycle-manager.pcAuth.expirationSeconds" . }}
          path: token
{{- end -}}

{{- define "lifecycle-manager.pcAuth.volumeMount" -}}
- name: platform-connector-token
  mountPath: {{ include "lifecycle-manager.pcAuth.mountPath" . }}
  readOnly: true
{{- end -}}

{{- define "lifecycle-manager.pcAuth.expirationSeconds" -}}
{{- $v := (((.Values.global).platformConnectorAuth)).tokenExpirationSeconds -}}
{{- if kindIs "invalid" $v -}}
{{- fail "global.platformConnectorAuth.tokenExpirationSeconds is required when platform-connector auth is enabled" -}}
{{- end -}}
{{- if not (or (kindIs "float64" $v) (kindIs "int" $v) (kindIs "int64" $v)) -}}
{{- fail (printf "global.platformConnectorAuth.tokenExpirationSeconds must be an integer, got %s %#v." (kindOf $v) $v) -}}
{{- end -}}
{{- /*
YAML numbers reach templates as float64, so a fractional value passes a bare
numeric check and then renders into an integer Kubernetes field, which the API
server rejects when the pod is created.
*/ -}}
{{- if ne (float64 $v) (floor (float64 $v)) -}}
{{- fail (printf "global.platformConnectorAuth.tokenExpirationSeconds must be a whole number of seconds, got %v." $v) -}}
{{- end -}}
{{- /*
Kubernetes rejects a projected ServiceAccount token lifetime below 10 minutes or
above 2^32 seconds (core validation, volume projection). Out-of-range values
render fine and are then refused by the API server when the pod is created, so
the workload never starts and the reason is a long way from the values file.
*/ -}}
{{- if lt (float64 $v) 600.0 -}}
{{- fail (printf "global.platformConnectorAuth.tokenExpirationSeconds is %v, but Kubernetes rejects a projected token lifetime under 600 seconds (10 minutes)." $v) -}}
{{- end -}}
{{- if gt (float64 $v) 4294967296.0 -}}
{{- fail (printf "global.platformConnectorAuth.tokenExpirationSeconds is %v, but Kubernetes rejects a projected token lifetime over 2^32 seconds." $v) -}}
{{- end -}}
{{- int64 $v -}}
{{- end -}}

{{/*
Copies of the nvsentinel.publish.* and nvsentinel.pcDeployment.tlsMode helpers
in distros/kubernetes/nvsentinel/templates/_helpers.tpl, renamed because Helm
template names are global; this chart also renders standalone. Keep them in step.
*/}}
{{- define "lifecycle-manager.publish.enabled" -}}
{{- $v := .Values.publishTo | default "socket" -}}
{{- if not (or (eq $v "socket") (eq $v "deployment")) -}}
{{- fail (printf "lifecycle-manager.publishTo must be \"socket\" or \"deployment\", got %q." $v) -}}
{{- end -}}
{{- if eq $v "deployment" -}}true{{- end -}}
{{- end -}}

{{- define "lifecycle-manager.publish.tlsMode" -}}
{{- $mode := (((((.Values.global).platformConnectorDeployment)).tls).mode) | default "required" -}}
{{- if not (or (eq $mode "required") (eq $mode "insecureDevelopmentMode")) -}}
{{- fail (printf "global.platformConnectorDeployment.tls.mode must be \"required\" or \"insecureDevelopmentMode\", got %q." $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{- define "lifecycle-manager.publish.envVars" -}}
{{- if include "lifecycle-manager.publish.enabled" . -}}
- name: HEALTH_PUBLISH_TARGET
  value: "platform-connector-deployment.{{ .Release.Namespace }}.svc.{{ (.Values.global).clusterDomain | default "cluster.local" }}:{{ ((((.Values.global).platformConnectorDeployment)).grpcPort) | default 50051 }}"
- name: HEALTH_PUBLISH_TOKEN_PATH
  value: {{ include "lifecycle-manager.pcAuth.tokenPath" . | quote }}
{{- if eq (include "lifecycle-manager.publish.tlsMode" .) "required" }}
- name: HEALTH_PUBLISH_TLS_CA_FILE
  value: "/etc/nvsentinel/platform-connector-deployment-ca/ca.crt"
{{- else }}
- name: HEALTH_PUBLISH_INSECURE
  value: "true"
{{- end }}
{{- end -}}
{{- end -}}

{{- define "lifecycle-manager.publish.volumeMounts" -}}
{{- if and (include "lifecycle-manager.publish.enabled" .) (eq (include "lifecycle-manager.publish.tlsMode" .) "required") -}}
- name: platform-connector-deployment-ca
  mountPath: /etc/nvsentinel/platform-connector-deployment-ca
  readOnly: true
{{- end -}}
{{- end -}}

{{- define "lifecycle-manager.publish.volumes" -}}
{{- if and (include "lifecycle-manager.publish.enabled" .) (eq (include "lifecycle-manager.publish.tlsMode" .) "required") -}}
- name: platform-connector-deployment-ca
  secret:
    secretName: {{ include "lifecycle-manager.publish.caSecretName" . | quote }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end -}}
{{- end -}}

{{/*
Name of the Secret that holds the webhook certificate. cert-manager and the
OpenShift service CA write it to <fullname>-webhook-cert. With user-supplied,
the user creates the Secret and gives its name.
*/}}
{{- define "lifecycle-manager.webhookCertSecretName" -}}
{{- if eq .Values.webhook.certProvider "user-supplied" -}}
{{ required "webhook.userSuppliedCert.secretName is required when webhook.certProvider is user-supplied" .Values.webhook.userSuppliedCert.secretName }}
{{- else -}}
{{ include "lifecycle-manager.fullname" . }}-webhook-cert
{{- end -}}
{{- end }}

{{/*
Renders "true" when cert-manager issues the certificates. Every value other
than openshift-service-ca and user-supplied means cert-manager, as before
user-supplied existed, so a release with an unset or unknown value renders the
same objects as before.
*/}}
{{- define "lifecycle-manager.certManager" -}}
{{- if not (has .Values.webhook.certProvider (list "openshift-service-ca" "user-supplied")) }}true{{ end -}}
{{- end }}

{{/*
Base64 CA bundle for the webhook configurations, from the user-supplied PEM CA.
*/}}
{{- define "lifecycle-manager.caBundle" -}}
{{- $ca := required "webhook.userSuppliedCert.caCert is required when webhook.certProvider is user-supplied" .Values.webhook.userSuppliedCert.caCert -}}
{{- if not (contains "-----BEGIN CERTIFICATE-----" $ca) -}}
{{- fail "webhook.userSuppliedCert.caCert must be the PEM certificate of the CA, not base64 encoded" -}}
{{- end -}}
{{- if contains "PRIVATE KEY-----" $ca -}}
{{- fail "webhook.userSuppliedCert.caCert must hold only CA certificates, not a private key" -}}
{{- end -}}
{{- $ca | b64enc -}}
{{- end }}

{{/*
Annotations that make cert-manager or the OpenShift service CA inject the CA
bundle into a webhook configuration. With user-supplied, the chart sets the
CA bundle itself and renders no annotations.
*/}}
{{- define "lifecycle-manager.webhookCAAnnotations" -}}
{{- if eq .Values.webhook.certProvider "openshift-service-ca" }}
annotations:
  service.beta.openshift.io/inject-cabundle: "true"
{{- else if include "lifecycle-manager.certManager" . }}
annotations:
  cert-manager.io/inject-ca-from: {{ .Release.Namespace }}/{{ include "lifecycle-manager.fullname" . }}-webhook-cert
{{- end }}
{{- end }}

{{/*
Secret with the CA of the deployment platform connector in ca.crt: the Secret
that cert-manager writes, or the user's Secret when
global.platformConnectorDeployment.tls.certProvider is user-supplied. A copy of
nvsentinel.pcDeployment.certSecretName in the umbrella chart; keep them in step.
*/}}
{{- define "lifecycle-manager.publish.caSecretName" -}}
{{- $tls := (((.Values.global).platformConnectorDeployment).tls) | default dict -}}
{{- $provider := $tls.certProvider | default "cert-manager" -}}
{{- if eq $provider "user-supplied" -}}
{{- required "global.platformConnectorDeployment.tls.userSuppliedCert.secretName is required when global.platformConnectorDeployment.tls.certProvider is user-supplied" (($tls.userSuppliedCert).secretName) -}}
{{- else if eq $provider "cert-manager" -}}
platform-connector-deployment-grpc-cert
{{- else -}}
{{- fail (printf "global.platformConnectorDeployment.tls.certProvider must be \"cert-manager\" or \"user-supplied\", got %q." $provider) -}}
{{- end -}}
{{- end -}}
