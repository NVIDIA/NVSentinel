{{/*
Expand the name of the chart.
*/}}
{{- define "nvhv-health-monitor.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "nvhv-health-monitor.fullname" -}}
{{- "nvhv-health-monitor" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "nvhv-health-monitor.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "nvhv-health-monitor.labels" -}}
helm.sh/chart: {{ include "nvhv-health-monitor.chart" . }}
{{ include "nvhv-health-monitor.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "nvhv-health-monitor.selectorLabels" -}}
app.kubernetes.io/name: {{ include "nvhv-health-monitor.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Copies of the nvsentinel.pcAuth.* helpers in
distros/kubernetes/nvsentinel/templates/_helpers.tpl, renamed because Helm
template names are global; this chart also renders standalone. Keep them in step.
*/}}
{{- define "nvhv-health-monitor.pcAuth.enabled" -}}
{{- $auth := ((.Values.global).platformConnectorAuth) | default dict -}}
{{- $enabled := $auth.enabled -}}
{{- if not (kindIs "bool" $enabled) -}}
{{- fail (printf "global.platformConnectorAuth.enabled must be a boolean (true or false), got %s %#v. Quoted strings, null and numbers are refused because they would silently enable or disable authentication." (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end -}}

{{- define "nvhv-health-monitor.pcAuth.mountPath" -}}
{{- required "global.platformConnectorAuth.tokenMountPath is required when platform-connector auth is enabled" (((.Values.global).platformConnectorAuth).tokenMountPath) -}}
{{- end -}}

{{- define "nvhv-health-monitor.pcAuth.tokenPath" -}}
{{- printf "%s/token" (include "nvhv-health-monitor.pcAuth.mountPath" .) -}}
{{- end -}}

{{- define "nvhv-health-monitor.pcAuth.volume" -}}
- name: platform-connector-token
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ required "global.platformConnectorAuth.audience is required when platform-connector auth is enabled" (((.Values.global).platformConnectorAuth).audience) | quote }}
          expirationSeconds: {{ include "nvhv-health-monitor.pcAuth.expirationSeconds" . }}
          path: token
{{- end -}}

{{- define "nvhv-health-monitor.pcAuth.volumeMount" -}}
- name: platform-connector-token
  mountPath: {{ include "nvhv-health-monitor.pcAuth.mountPath" . }}
  readOnly: true
{{- end -}}

{{- define "nvhv-health-monitor.pcAuth.expirationSeconds" -}}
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
{{- define "nvhv-health-monitor.publish.enabled" -}}
{{- $v := .Values.publishTo | default "socket" -}}
{{- if not (or (eq $v "socket") (eq $v "deployment")) -}}
{{- fail (printf "nvhv-health-monitor.publishTo must be \"socket\" or \"deployment\", got %q." $v) -}}
{{- end -}}
{{- if eq $v "deployment" -}}true{{- end -}}
{{- end -}}

{{- define "nvhv-health-monitor.publish.tlsMode" -}}
{{- $mode := (((((.Values.global).platformConnectorDeployment)).tls).mode) | default "required" -}}
{{- if not (or (eq $mode "required") (eq $mode "insecureDevelopmentMode")) -}}
{{- fail (printf "global.platformConnectorDeployment.tls.mode must be \"required\" or \"insecureDevelopmentMode\", got %q." $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{- define "nvhv-health-monitor.publish.envVars" -}}
{{- if include "nvhv-health-monitor.publish.enabled" . -}}
- name: HEALTH_PUBLISH_TARGET
  value: "platform-connector-deployment.{{ .Release.Namespace }}.svc.{{ (.Values.global).clusterDomain | default "cluster.local" }}:{{ ((((.Values.global).platformConnectorDeployment)).grpcPort) | default 50051 }}"
- name: HEALTH_PUBLISH_TOKEN_PATH
  value: {{ include "nvhv-health-monitor.pcAuth.tokenPath" . | quote }}
{{- if eq (include "nvhv-health-monitor.publish.tlsMode" .) "required" }}
- name: HEALTH_PUBLISH_TLS_CA_FILE
  value: "/etc/nvsentinel/platform-connector-deployment-ca/ca.crt"
{{- else }}
- name: HEALTH_PUBLISH_INSECURE
  value: "true"
{{- end }}
{{- end -}}
{{- end -}}

{{- define "nvhv-health-monitor.publish.volumeMounts" -}}
{{- if and (include "nvhv-health-monitor.publish.enabled" .) (eq (include "nvhv-health-monitor.publish.tlsMode" .) "required") -}}
- name: platform-connector-deployment-ca
  mountPath: /etc/nvsentinel/platform-connector-deployment-ca
  readOnly: true
{{- end -}}
{{- end -}}

{{- define "nvhv-health-monitor.publish.volumes" -}}
{{- if and (include "nvhv-health-monitor.publish.enabled" .) (eq (include "nvhv-health-monitor.publish.tlsMode" .) "required") -}}
- name: platform-connector-deployment-ca
  secret:
    secretName: {{ include "nvhv-health-monitor.publish.caSecretName" . | quote }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end -}}
{{- end -}}

{{/*
Image reference: repository and tag are both required for the NVHV sidecar,
because NVHV publishes no image.
Usage: include "nvhv-health-monitor.nvhvImage" .
*/}}
{{- define "nvhv-health-monitor.nvhvImage" -}}
{{- $repo := required "nvhv.image.repository is required: build an NVHV image from a pinned NVHV release and set it" .Values.nvhv.image.repository -}}
{{- $tag := required "nvhv.image.tag is required" .Values.nvhv.image.tag -}}
{{- printf "%s:%s" $repo $tag -}}
{{- end -}}

{{/*
Pod affinity: by default, a required rule on the GPU Operator's
nvidia.com/gpu.deploy.client label. NVHV opens NVML on every poll, so the pod
must leave the node while the driver is unloaded, the MIG layout changes or a
GPU is reset, and must count as a GPU client for those.

The two terms are ORed: the pod runs when the label is "true" or absent (older
GPU Operator releases never set it), and the DaemonSet controller removes it
for any other value, such as "paused-for-driver-upgrade".

A user-set affinity overrides the default and renders unchanged.
*/}}
{{- define "nvhv-health-monitor.affinity" -}}
{{- $affinity := (.Values.global).affinity | default .Values.affinity -}}
{{- if not $affinity -}}
{{- $affinity = dict "nodeAffinity" (dict "requiredDuringSchedulingIgnoredDuringExecution" (dict "nodeSelectorTerms" (list
  (dict "matchExpressions" (list (dict "key" "nvidia.com/gpu.deploy.client" "operator" "In" "values" (list "true"))))
  (dict "matchExpressions" (list (dict "key" "nvidia.com/gpu.deploy.client" "operator" "DoesNotExist")))))) -}}
{{- end -}}
{{- toYaml $affinity -}}
{{- end -}}

{{/*
DCGM for NVHV, from global.dcgm. "addresses" is HV_DCGM_ADDRESS: an ordered
list, of which NVHV uses the first that answers. NVHV only connects to a
running hostengine and never starts DCGM itself. By global.dcgm.mode:
- operator-service: every global.dcgm.service endpoint with its port.
  global.dcgm.enabled is the switch for this Service integration: with it
  false, there is no address.
- external-hostengine: the hostengine runs on the node, at
  global.dcgm.externalHostengine (default localhost:5555), so the pod uses
  host networking ("hostNetwork"). NVHV's port (nvhv.port) and the metrics port
  then bind on the node and must be free there, so the render fails while
  global.gpuHealthMonitor.enabled is also set: that monitor binds the same
  metrics port on the host network in this mode.
- embedded-mode: not supported, no address.
Any other mode fails the render. Without an address NVHV gets its DCGM checks
disabled ("disabled"), so a node without a hostengine does not raise
collection failures for good.
Returns YAML: {addresses: "...", disabled: bool, hostNetwork: bool}.
*/}}
{{- define "nvhv-health-monitor.dcgm" -}}
{{- $dcgm := (.Values.global).dcgm | default dict -}}
{{- $mode := $dcgm.mode | default "operator-service" -}}
{{- if not (has $mode (list "operator-service" "external-hostengine" "embedded-mode")) -}}
{{- fail (printf "nvhv-health-monitor: unsupported global.dcgm.mode %q; expected operator-service, external-hostengine or embedded-mode" $mode) -}}
{{- end -}}
{{- $addresses := list -}}
{{- if and (eq $mode "operator-service") $dcgm.enabled -}}
{{- $service := $dcgm.service | default dict -}}
{{- range splitList "," ($service.endpoint | default "") -}}
{{- if trim . -}}
{{- $addresses = append $addresses (printf "%s:%v" (trim .) ($service.port | default 5555)) -}}
{{- end -}}
{{- end -}}
{{- else if eq $mode "external-hostengine" -}}
{{- if ((.Values.global).gpuHealthMonitor | default dict).enabled -}}
{{- fail (printf "nvhv-health-monitor: global.gpuHealthMonitor.enabled is also true with global.dcgm.mode external-hostengine. Both monitors then run on the host network and bind metrics port %v on every node, so one of them cannot start. Disable one of them." (.Values.global).metricsPort) -}}
{{- end -}}
{{- $external := $dcgm.externalHostengine | default dict -}}
{{- $addresses = append $addresses (printf "%s:%v" ($external.endpoint | default "localhost") ($external.port | default 5555)) -}}
{{- end -}}
addresses: {{ join "," $addresses | quote }}
disabled: {{ if $addresses }}false{{ else }}true{{ end }}
hostNetwork: {{ if eq $mode "external-hostengine" }}true{{ else }}false{{ end }}
{{- end -}}

{{/*
Whether GPUs are managed through DRA, from global.gpuDraEnabled. It must be a
real YAML boolean:
Go-template truthiness would take the string "false" as true and render an
admin-access GPU claim. Fails the render otherwise.
*/}}
{{- define "nvhv-health-monitor.gpuDraEnabled" -}}
{{- $enabled := (.Values.global | default dict).gpuDraEnabled | default false -}}
{{- if not (kindIs "bool" $enabled) -}}
{{- fail (printf "global.gpuDraEnabled must be a boolean (true or false), got %s %#v" (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end -}}

{{/*
Whether xid.enabled is on. Fails unless it is true or false: a string such as
"false" would count as on and run the monitor as root.
*/}}
{{- define "nvhv-health-monitor.xidEnabled" -}}
{{- $enabled := (.Values.xid | default dict).enabled | default false -}}
{{- if not (kindIs "bool" $enabled) -}}
{{- fail (printf "xid.enabled must be a boolean (true or false), got %s %#v" (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end -}}

{{/*
Directory of global.metadataPath, mounted with Xid on. The directory is
mounted, not the file, because the file is replaced when it changes. Fails
unless the path is absolute and not directly under "/": an empty path would
mount ".", and "/file" would mount the whole host filesystem.
*/}}
{{- define "nvhv-health-monitor.metadataDir" -}}
{{- $path := (.Values.global | default dict).metadataPath | default "" -}}
{{- $dir := dir $path -}}
{{- if or (not (hasPrefix "/" $path)) (eq $dir "/") -}}
{{- fail (printf "global.metadataPath must be an absolute file path below the root directory when xid.enabled is true, got %q" $path) -}}
{{- end -}}
{{- $dir -}}
{{- end -}}

{{/*
Secret with the CA of the deployment platform connector in ca.crt: the Secret
that cert-manager writes, or the user's Secret when
global.platformConnectorDeployment.tls.certProvider is user-supplied. A copy of
nvsentinel.pcDeployment.certSecretName in the umbrella chart; keep them in step.
*/}}
{{- define "nvhv-health-monitor.publish.caSecretName" -}}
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
