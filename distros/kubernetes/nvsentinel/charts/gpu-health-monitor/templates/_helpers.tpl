{{/*
Expand the name of the chart.
*/}}
{{- define "gpu-health-monitor.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "gpu-health-monitor.fullname" -}}
{{- "gpu-health-monitor" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "gpu-health-monitor.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "gpu-health-monitor.labels" -}}
helm.sh/chart: {{ include "gpu-health-monitor.chart" . }}
{{ include "gpu-health-monitor.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "gpu-health-monitor.selectorLabels" -}}
app.kubernetes.io/name: {{ include "gpu-health-monitor.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
DCGM service enabled - uses global.dcgm.enabled with fallback to local
*/}}
{{- define "gpu-health-monitor.dcgmEnabled" -}}
{{- if and .Values.global .Values.global.dcgm }}
{{- .Values.global.dcgm.enabled }}
{{- else }}
{{- .Values.dcgm.dcgmK8sServiceEnabled }}
{{- end }}
{{- end }}

{{/*
DCGM source mode.
*/}}
{{- define "gpu-health-monitor.dcgmMode" -}}
{{- $mode := "" -}}
{{- if and .Values.global .Values.global.dcgm .Values.global.dcgm.mode -}}
{{- $mode = .Values.global.dcgm.mode -}}
{{- else -}}
{{- $mode = (.Values.dcgm.mode | default "operator-service") -}}
{{- end -}}
{{- if not (has $mode (list "operator-service" "external-hostengine" "embedded-mode")) -}}
{{- fail (printf "unsupported DCGM source mode %q; expected operator-service, external-hostengine, or embedded-mode" $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end }}

{{/*
DCGM endpoint for the selected source mode. Global values take precedence over
the corresponding chart-local values.
*/}}
{{- define "gpu-health-monitor.dcgmEndpoint" -}}
{{- $mode := include "gpu-health-monitor.dcgmMode" . -}}
{{- $endpoint := "" -}}
{{- if eq $mode "external-hostengine" -}}
  {{- if and .Values.global .Values.global.dcgm .Values.global.dcgm.externalHostengine -}}
    {{- $endpoint = (.Values.global.dcgm.externalHostengine.endpoint | default .Values.dcgm.externalHostengine.endpoint) -}}
  {{- else -}}
    {{- $endpoint = .Values.dcgm.externalHostengine.endpoint -}}
  {{- end -}}
{{- else if eq $mode "embedded-mode" -}}
  {{- if and .Values.global .Values.global.dcgm .Values.global.dcgm.embedded -}}
    {{- $endpoint = (.Values.global.dcgm.embedded.endpoint | default .Values.dcgm.embedded.endpoint) -}}
  {{- else -}}
    {{- $endpoint = .Values.dcgm.embedded.endpoint -}}
  {{- end -}}
  {{- if not (has $endpoint (list "localhost" "127.0.0.1" "::1")) -}}
    {{- fail (printf "embedded-mode DCGM endpoint %q must be a loopback address: localhost, 127.0.0.1, or ::1" $endpoint) -}}
  {{- end -}}
{{- else -}}
  {{- if and .Values.global .Values.global.dcgm .Values.global.dcgm.service -}}
    {{- $endpoint = (.Values.global.dcgm.service.endpoint | default .Values.dcgm.service.endpoint) -}}
  {{- else -}}
    {{- $endpoint = .Values.dcgm.service.endpoint -}}
  {{- end -}}
{{- end -}}
{{- $endpoint -}}
{{- end }}

{{/*
DCGM port for the selected source mode. Global values take precedence over the
corresponding chart-local values.
*/}}
{{- define "gpu-health-monitor.dcgmPort" -}}
{{- $mode := include "gpu-health-monitor.dcgmMode" . -}}
{{- if eq $mode "external-hostengine" -}}
  {{- if and .Values.global .Values.global.dcgm .Values.global.dcgm.externalHostengine -}}
    {{- .Values.global.dcgm.externalHostengine.port | default .Values.dcgm.externalHostengine.port -}}
  {{- else -}}
    {{- .Values.dcgm.externalHostengine.port -}}
  {{- end -}}
{{- else if eq $mode "embedded-mode" -}}
  {{- if and .Values.global .Values.global.dcgm .Values.global.dcgm.embedded -}}
    {{- .Values.global.dcgm.embedded.port | default .Values.dcgm.embedded.port -}}
  {{- else -}}
    {{- .Values.dcgm.embedded.port -}}
  {{- end -}}
{{- else -}}
  {{- if and .Values.global .Values.global.dcgm .Values.global.dcgm.service -}}
    {{- .Values.global.dcgm.service.port | default .Values.dcgm.service.port -}}
  {{- else -}}
    {{- .Values.dcgm.service.port -}}
  {{- end -}}
{{- end -}}
{{- end }}

{{/*
DCGM address list for the selected source mode. The endpoint may be a
comma-separated list of hosts (only one DCGM Service exists per cluster:
nvidia-dcgm-dra in GPU Operator GPUCluster mode, nvidia-dcgm otherwise);
the port is appended to each and the monitor tries them in order.
*/}}
{{- define "gpu-health-monitor.dcgmAddr" -}}
{{- $port := include "gpu-health-monitor.dcgmPort" . -}}
{{- $addrs := list -}}
{{- range splitList "," (include "gpu-health-monitor.dcgmEndpoint" .) -}}
{{- $addrs = append $addrs (printf "%s:%s" (trim .) $port) -}}
{{- end -}}
{{- join "," $addrs -}}
{{- end }}

{{/*
GPU health monitor CLI mode passed to --dcgm-mode. Derived from the source mode
so the two can never drift: embedded-mode runs an in-process embedded DCGM
hostengine with a loopback listener ("local-managed"); operator-service and
external-hostengine connect remotely ("remote").
*/}}
{{- define "gpu-health-monitor.dcgmCliMode" -}}
{{- if eq (include "gpu-health-monitor.dcgmMode" .) "embedded-mode" -}}local-managed{{- else -}}remote{{- end -}}
{{- end }}

{{/*
Embedded-mode GPU access through DRA, from global.gpuDraEnabled (GPU Operator
GPUCluster mode), as in metadata-collector. Then the pod holds a DRA
admin-access claim on every GPU of the node instead of using the nvidia
RuntimeClass. Only embedded-mode needs local GPU access, so the other modes
ignore the value. The raw value is checked before any default: `default` would
turn "", 0 and empty collections into false. Omitted or null reads as false.
*/}}
{{- define "gpu-health-monitor.embeddedDra" -}}
{{- $enabled := index (.Values.global | default dict) "gpuDraEnabled" -}}
{{- if kindIs "invalid" $enabled -}}
{{- $enabled = false -}}
{{- else if not (kindIs "bool" $enabled) -}}
{{- fail (printf "global.gpuDraEnabled must be a boolean (true or false), got %s %#v" (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if and $enabled (eq (include "gpu-health-monitor.dcgmMode" .) "embedded-mode") -}}true{{- end -}}
{{- end }}

{{/*
Whether the GPU health monitor pod should use host networking. External
hostengine mode defaults to localhost, so it must resolve in the host network
namespace. An endpoint override does not change this networking contract.
*/}}
{{- define "gpu-health-monitor.useHostNetworking" -}}
{{- if or .Values.useHostNetworking (eq (include "gpu-health-monitor.dcgmMode" .) "external-hostengine") -}}true{{- end -}}
{{- end }}

{{/*
Validate and render the optional DCGM startup gate. The gate cannot be used in
embedded-mode because the main container is responsible for starting DCGM.
*/}}
{{- define "gpu-health-monitor.dcgmStartupGateEnabled" -}}
{{- $enabled := .Values.dcgmConnectivity.startupGate.enabled -}}
{{- if not (kindIs "bool" $enabled) -}}
{{- fail (printf "gpu-health-monitor.dcgmConnectivity.startupGate.enabled must be a boolean, got %s %#v" (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if and $enabled (eq (include "gpu-health-monitor.dcgmMode" .) "embedded-mode") -}}
{{- fail "gpu-health-monitor.dcgmConnectivity.startupGate.enabled cannot be true in embedded-mode because the main container starts DCGM" -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end }}

{{- define "gpu-health-monitor.dcgmStartupGateRetryInterval" -}}
{{- $interval := .Values.dcgmConnectivity.startupGate.retryIntervalSeconds -}}
{{- if not (or (kindIs "float64" $interval) (kindIs "int" $interval) (kindIs "int64" $interval)) -}}
{{- fail (printf "gpu-health-monitor.dcgmConnectivity.startupGate.retryIntervalSeconds must be a number, got %s %#v" (kindOf $interval) $interval) -}}
{{- end -}}
{{- if le (float64 $interval) 0.0 -}}
{{- fail "gpu-health-monitor.dcgmConnectivity.startupGate.retryIntervalSeconds must be greater than zero" -}}
{{- end -}}
{{- $interval -}}
{{- end }}

{{- define "gpu-health-monitor.dcgmStartupGateConnectTimeout" -}}
{{- $timeout := .Values.dcgmConnectivity.startupGate.connectTimeoutSeconds -}}
{{- if not (or (kindIs "float64" $timeout) (kindIs "int" $timeout) (kindIs "int64" $timeout)) -}}
{{- fail (printf "gpu-health-monitor.dcgmConnectivity.startupGate.connectTimeoutSeconds must be a number, got %s %#v" (kindOf $timeout) $timeout) -}}
{{- end -}}
{{- if le (float64 $timeout) 0.0 -}}
{{- fail "gpu-health-monitor.dcgmConnectivity.startupGate.connectTimeoutSeconds must be greater than zero" -}}
{{- end -}}
{{- $timeout -}}
{{- end }}

{{- define "gpu-health-monitor.dcgmStartupGate" -}}
{{- $root := .root -}}
- name: wait-for-dcgm
  command: ["gpu_health_monitor_wait_for_dcgm"]
  args:
    - --dcgm-addr
    - {{ include "gpu-health-monitor.dcgmAddr" $root | quote }}
    - --retry-interval-seconds
    - {{ include "gpu-health-monitor.dcgmStartupGateRetryInterval" $root | quote }}
    - --connect-timeout-seconds
    - {{ include "gpu-health-monitor.dcgmStartupGateConnectTimeout" $root | quote }}
  securityContext:
    runAsUser: 0
  image: "{{ $root.Values.image.repository }}:{{ $root.Values.image.tag | default (($root.Values.global).image).tag | default $root.Chart.AppVersion }}-dcgm-{{ .dcgmVersion }}"
  imagePullPolicy: {{ $root.Values.image.pullPolicy }}
  resources:
    {{- toYaml $root.Values.resources | nindent 4 }}
{{- end }}

{{/* Validate runtime connectivity debounce thresholds. */}}
{{- define "gpu-health-monitor.dcgmConnectivityFailureThreshold" -}}
{{- $threshold := .Values.dcgmConnectivity.runtimeDebounce.failureThreshold -}}
{{- if not (or (kindIs "float64" $threshold) (kindIs "int" $threshold) (kindIs "int64" $threshold)) -}}
{{- fail (printf "gpu-health-monitor.dcgmConnectivity.runtimeDebounce.failureThreshold must be an integer, got %s %#v" (kindOf $threshold) $threshold) -}}
{{- end -}}
{{- if or (lt (int $threshold) 1) (ne (float64 $threshold) (float64 (int $threshold))) -}}
{{- fail "gpu-health-monitor.dcgmConnectivity.runtimeDebounce.failureThreshold must be an integer greater than or equal to 1" -}}
{{- end -}}
{{- int $threshold -}}
{{- end }}

{{- define "gpu-health-monitor.dcgmConnectivitySuccessThreshold" -}}
{{- $threshold := .Values.dcgmConnectivity.runtimeDebounce.successThreshold -}}
{{- if not (or (kindIs "float64" $threshold) (kindIs "int" $threshold) (kindIs "int64" $threshold)) -}}
{{- fail (printf "gpu-health-monitor.dcgmConnectivity.runtimeDebounce.successThreshold must be an integer, got %s %#v" (kindOf $threshold) $threshold) -}}
{{- end -}}
{{- if or (lt (int $threshold) 1) (ne (float64 $threshold) (float64 (int $threshold))) -}}
{{- fail "gpu-health-monitor.dcgmConnectivity.runtimeDebounce.successThreshold must be an integer greater than or equal to 1" -}}
{{- end -}}
{{- int $threshold -}}
{{- end }}



{{/*
Chart-local copies of the umbrella chart's nvsentinel.pcAuth.* helpers, so this
chart still renders on its own (`helm template` of this directory alone loads
the subchart without its parent, which `make helm-lint` does for every chart).

They are deliberately named gpu-health-monitor.* rather than nvsentinel.*:
Helm template names are GLOBAL across the whole chart tree, and a subchart
definition wins over the parent's, so reusing the nvsentinel.* names here would
silently override the umbrella's helpers for every other chart — making later
edits to nvsentinel/templates/_helpers.tpl take no effect at all.

They read the same global values as the umbrella versions AND must apply the
same strictness. An earlier copy skipped the boolean check here, so a quoted
"false" was refused by the umbrella but silently ENABLED token injection when
this chart was rendered standalone. Keep the checks identical to that file
until the shared helpers move into a proper Helm library chart; the chart test
in tests/pc_auth_strictness_test.yaml is what catches the two drifting again.
*/}}
{{- define "gpu-health-monitor.pcAuth.enabled" -}}
{{- $auth := ((.Values.global).platformConnectorAuth) | default dict -}}
{{- $enabled := $auth.enabled -}}
{{- if not (kindIs "bool" $enabled) -}}
{{- fail (printf "global.platformConnectorAuth.enabled must be a boolean (true or false), got %s %#v. Quoted strings, null and numbers are refused because they would silently enable or disable authentication." (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end -}}

{{- define "gpu-health-monitor.pcAuth.mountPath" -}}
{{- required "global.platformConnectorAuth.tokenMountPath is required when platform-connector auth is enabled" (((.Values.global).platformConnectorAuth).tokenMountPath) -}}
{{- end -}}

{{- define "gpu-health-monitor.pcAuth.tokenPath" -}}
{{- printf "%s/token" (include "gpu-health-monitor.pcAuth.mountPath" .) -}}
{{- end -}}

{{- define "gpu-health-monitor.pcAuth.volume" -}}
- name: platform-connector-token
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ required "global.platformConnectorAuth.audience is required when platform-connector auth is enabled" (((.Values.global).platformConnectorAuth).audience) | quote }}
          expirationSeconds: {{ include "gpu-health-monitor.pcAuth.expirationSeconds" . }}
          path: token
{{- end -}}

{{- define "gpu-health-monitor.pcAuth.volumeMount" -}}
- name: platform-connector-token
  mountPath: {{ include "gpu-health-monitor.pcAuth.mountPath" . }}
  readOnly: true
{{- end -}}

{{- define "gpu-health-monitor.pcAuth.expirationSeconds" -}}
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
{{- define "gpu-health-monitor.publish.enabled" -}}
{{- $v := .Values.publishTo | default "socket" -}}
{{- if not (or (eq $v "socket") (eq $v "deployment")) -}}
{{- fail (printf "gpu-health-monitor.publishTo must be \"socket\" or \"deployment\", got %q." $v) -}}
{{- end -}}
{{- if eq $v "deployment" -}}true{{- end -}}
{{- end -}}

{{- define "gpu-health-monitor.publish.tlsMode" -}}
{{- $mode := (((((.Values.global).platformConnectorDeployment)).tls).mode) | default "required" -}}
{{- if not (or (eq $mode "required") (eq $mode "insecureDevelopmentMode")) -}}
{{- fail (printf "global.platformConnectorDeployment.tls.mode must be \"required\" or \"insecureDevelopmentMode\", got %q." $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{- define "gpu-health-monitor.publish.envVars" -}}
{{- if include "gpu-health-monitor.publish.enabled" . -}}
- name: HEALTH_PUBLISH_TARGET
  value: "platform-connector-deployment.{{ .Release.Namespace }}.svc.{{ (.Values.global).clusterDomain | default "cluster.local" }}:{{ ((((.Values.global).platformConnectorDeployment)).grpcPort) | default 50051 }}"
- name: HEALTH_PUBLISH_TOKEN_PATH
  value: {{ include "gpu-health-monitor.pcAuth.tokenPath" . | quote }}
{{- if eq (include "gpu-health-monitor.publish.tlsMode" .) "required" }}
- name: HEALTH_PUBLISH_TLS_CA_FILE
  value: "/etc/nvsentinel/platform-connector-deployment-ca/ca.crt"
{{- else }}
- name: HEALTH_PUBLISH_INSECURE
  value: "true"
{{- end }}
{{- end -}}
{{- end -}}

{{- define "gpu-health-monitor.publish.volumeMounts" -}}
{{- if and (include "gpu-health-monitor.publish.enabled" .) (eq (include "gpu-health-monitor.publish.tlsMode" .) "required") -}}
- name: platform-connector-deployment-ca
  mountPath: /etc/nvsentinel/platform-connector-deployment-ca
  readOnly: true
{{- end -}}
{{- end -}}

{{- define "gpu-health-monitor.publish.volumes" -}}
{{- if and (include "gpu-health-monitor.publish.enabled" .) (eq (include "gpu-health-monitor.publish.tlsMode" .) "required") -}}
- name: platform-connector-deployment-ca
  secret:
    secretName: {{ include "gpu-health-monitor.publish.caSecretName" . | quote }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end -}}
{{- end -}}

{{/*
Pod affinity. In embedded-mode the pod runs its own DCGM hostengine and holds
the GPUs open, so it gets the same required rule on the GPU Operator's
nvidia.com/gpu.deploy.client label as metadata-collector.affinity: the pod
runs when the label is "true" or absent, and leaves the node for any other
value, such as "paused-for-driver-upgrade" or "paused-for-mig-change". A
user-set affinity overrides this default and renders unchanged. See
metadata-collector.affinity for the upstream sources, and keep the two helpers
in step.

The other modes reach DCGM over the network and hold no GPU handle, so they
render the user's affinity unchanged.
*/}}
{{- define "gpu-health-monitor.affinity" -}}
{{- $affinity := .Values.global.affinity | default .Values.affinity -}}
{{- if and (eq (include "gpu-health-monitor.dcgmMode" .) "embedded-mode") (not $affinity) -}}
{{- $affinity = dict "nodeAffinity" (dict "requiredDuringSchedulingIgnoredDuringExecution" (dict "nodeSelectorTerms" (list
  (dict "matchExpressions" (list (dict "key" "nvidia.com/gpu.deploy.client" "operator" "In" "values" (list "true"))))
  (dict "matchExpressions" (list (dict "key" "nvidia.com/gpu.deploy.client" "operator" "DoesNotExist")))))) -}}
{{- end -}}
{{- with $affinity }}{{ toYaml . }}{{ end -}}
{{- end -}}

{{/*
Bind address for the metrics server. global.ipv6.enabled turns the default
"0.0.0.0" into "::"; any other explicit global.metricsAddress wins. See the
IPv6 section in docs/configuration/README.md.
*/}}
{{- define "gpu-health-monitor.metricsAddress" -}}
{{- $addr := .Values.global.metricsAddress | default "0.0.0.0" -}}
{{- if and (eq (toString (dig "ipv6" "enabled" false (.Values.global | default dict))) "true") (eq $addr "0.0.0.0") -}}
{{- $addr = "::" -}}
{{- end -}}
{{- $addr -}}
{{- end -}}
{{/* Validate GpuUptimeLimitWatch. The rules match the monitor's own checks, so a
     bad value fails the Helm release rather than the pods. An enabled check needs at
     least one non-blank vBIOS version and a finite limit greater than 0. */}}
{{- define "gpu-health-monitor.uptimeLimitMaxUptimeHours" -}}
{{- $uptimeLimit := .Values.uptimeLimit -}}
{{- $hours := $uptimeLimit.maxUptimeHours -}}
{{- if not (or (kindIs "float64" $hours) (kindIs "int" $hours) (kindIs "int64" $hours)) -}}
{{- fail (printf "gpu-health-monitor.uptimeLimit.maxUptimeHours must be a number, got %s %#v; with --set, use --set-json for a value with a fraction" (kindOf $hours) $hours) -}}
{{- end -}}
{{- $versions := 0 -}}
{{- $list := $uptimeLimit.affectedVbiosVersions -}}
{{- if not (kindIs "slice" $list) -}}
{{- fail (printf "gpu-health-monitor.uptimeLimit.affectedVbiosVersions must be a list, got %s %v" (kindOf $list) $list) -}}
{{- end -}}
{{- range $version := $list -}}
{{- if not (kindIs "string" $version) -}}
{{- fail (printf "gpu-health-monitor.uptimeLimit.affectedVbiosVersions entries must be quoted strings, got %s %v; for example, an unquoted 97.00 is read as 97" (kindOf $version) $version) -}}
{{- end -}}
{{- if contains "," $version -}}
{{- fail (printf "gpu-health-monitor.uptimeLimit.affectedVbiosVersions entries must not contain a comma, got %q; list each version as its own entry" $version) -}}
{{- end -}}
{{- if trim $version -}}
{{- $versions = add1 $versions -}}
{{- end -}}
{{- end -}}
{{- if $uptimeLimit.enabled -}}
{{- $h := float64 $hours -}}
{{- if or (ne $h $h) (le $h 0.0) (eq $h (mulf $h 2)) -}}
{{- fail "gpu-health-monitor.uptimeLimit.maxUptimeHours must be a finite number greater than 0 when uptimeLimit.enabled is true" -}}
{{- end -}}
{{- if eq $versions 0 -}}
{{- fail "gpu-health-monitor.uptimeLimit must list at least one non-blank affectedVbiosVersions entry when uptimeLimit.enabled is true" -}}
{{- end -}}
{{- end -}}
{{- $hours -}}
{{- end }}
{{/* Validate uptimeLimit.staggerHours and return it. When the check is enabled, the
     stagger must be a finite number of at least 0 and less than maxUptimeHours, so
     the limit of every node stays greater than 0. */}}
{{- define "gpu-health-monitor.uptimeLimitStaggerHours" -}}
{{- $stagger := .Values.uptimeLimit.staggerHours -}}
{{- if not (or (kindIs "float64" $stagger) (kindIs "int" $stagger) (kindIs "int64" $stagger)) -}}
{{- fail (printf "gpu-health-monitor.uptimeLimit.staggerHours must be a number, got %s %#v; with --set, use --set-json for a value with a fraction" (kindOf $stagger) $stagger) -}}
{{- end -}}
{{- if .Values.uptimeLimit.enabled -}}
{{- $h := float64 (include "gpu-health-monitor.uptimeLimitMaxUptimeHours" .) -}}
{{- $s := float64 $stagger -}}
{{- if or (ne $s $s) (lt $s 0.0) (ge $s $h) -}}
{{- fail "gpu-health-monitor.uptimeLimit.staggerHours must be a finite number of at least 0 and less than maxUptimeHours when uptimeLimit.enabled is true" -}}
{{- end -}}
{{- end -}}
{{- $stagger -}}
{{- end }}

{{/*
Whether passive DCGM health watches are enabled. Defaults to true when omitted
or null (for --reuse-values upgrades). Must be a real YAML boolean so a quoted
"false" cannot silently keep passive watches active.
*/}}
{{- define "gpu-health-monitor.healthWatchesEnabled" -}}
{{- $hc := .Values.dcgmHealthCheck | default dict -}}
{{- $enabled := index $hc "healthWatchesEnabled" -}}
{{- if kindIs "invalid" $enabled -}}
{{- $enabled = true -}}
{{- else if not (kindIs "bool" $enabled) -}}
{{- fail (printf "gpu-health-monitor.dcgmHealthCheck.healthWatchesEnabled must be a boolean (true or false), got %s %#v" (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- $enabled -}}
{{- end }}

{{/*
SuppressedErrorCodes, joined for the INI config. An entry with a severity suffix
must be CODE:WARN or CODE:FAIL (any case), the only form the monitor accepts.
Without this check a typo such as CODE:WRN renders fine and then stops every
gpu-health-monitor pod at startup.
*/}}
{{- define "gpu-health-monitor.suppressedErrorCodes" -}}
{{- $codes := .Values.dcgmHealthCheck.suppressedErrorCodes | default list -}}
{{- if not (kindIs "slice" $codes) -}}
{{- fail (printf "gpu-health-monitor.dcgmHealthCheck.suppressedErrorCodes must be a list, got %s %v" (kindOf $codes) $codes) -}}
{{- end -}}
{{- range $entry := $codes -}}
{{- $text := toString $entry -}}
{{- if and (contains ":" $text) (not (regexMatch "(?i)^\\s*[A-Za-z0-9_]+\\s*:\\s*(WARN|FAIL)\\s*$" $text)) -}}
{{- fail (printf "gpu-health-monitor.dcgmHealthCheck.suppressedErrorCodes entry %q is invalid; a severity suffix must be :WARN or :FAIL (any case), as in DCGM_FR_NVLINK_ERROR_CRITICAL:WARN" $text) -}}
{{- end -}}
{{- end -}}
{{- join "," $codes -}}
{{- end }}

{{/*
Secret with the CA of the deployment platform connector in ca.crt: the Secret
that cert-manager writes, or the user's Secret when
global.platformConnectorDeployment.tls.certProvider is user-supplied. A copy of
nvsentinel.pcDeployment.certSecretName in the umbrella chart; keep them in step.
*/}}
{{- define "gpu-health-monitor.publish.caSecretName" -}}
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
