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
Whether DCGM passive health-watch support is enabled in nvhv-health-monitor.
Must be a real YAML boolean (true or false); omitted or null defaults to false
(for umbrella helper contexts that only receive user overrides).
*/}}
{{- define "nvhv-health-monitor.dcgmEnabled" -}}
{{- $dcgm := .Values.dcgm | default dict -}}
{{- $enabled := index $dcgm "enabled" -}}
{{- if kindIs "invalid" $enabled -}}
{{- $enabled = false -}}
{{- else if not (kindIs "bool" $enabled) -}}
{{- fail (printf "nvhv-health-monitor.dcgm.enabled must be a boolean (true or false), got %s %#v" (kindOf $enabled) $enabled) -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end -}}

{{/*
DCGM for NVHV, from nvhv-health-monitor.dcgm.enabled and global.dcgm.
When dcgm.enabled is false: NVHV opens no DCGM connection (the three unrelated
continuous metric checks are always disabled in config.yaml), so HV_DCGM_ADDRESS,
hostNetwork, and dcgm.version node selection are all omitted and Xid-only
deployments work in every global.dcgm.mode.
When dcgm.enabled is true: NVHV requires a reachable nv-hostengine:
- operator-service: requires global.dcgm.enabled true and at least one
  global.dcgm.service.endpoint entry.
- external-hostengine: uses global.dcgm.externalHostengine (default
  localhost:5555) and hostNetwork; fails if global.gpuHealthMonitor.enabled is
  also true (hostNetwork metrics-port conflict).
- embedded-mode: unsupported; fails the render.
Returns YAML: {enabled: bool, addresses: "...", hostNetwork: bool}.
*/}}
{{- define "nvhv-health-monitor.dcgm" -}}
{{- $dcgmGlobal := (.Values.global).dcgm | default dict -}}
{{- $mode := $dcgmGlobal.mode | default "operator-service" -}}
{{- if not (has $mode (list "operator-service" "external-hostengine" "embedded-mode")) -}}
{{- fail (printf "nvhv-health-monitor: unsupported global.dcgm.mode %q; expected operator-service, external-hostengine or embedded-mode" $mode) -}}
{{- end -}}
{{- $enabled := include "nvhv-health-monitor.dcgmEnabled" . -}}
{{- if not $enabled -}}
enabled: false
addresses: ""
hostNetwork: false
{{- else -}}
{{- $addresses := list -}}
{{- if eq $mode "embedded-mode" -}}
{{- fail "nvhv-health-monitor.dcgm.enabled is true, which is not supported with global.dcgm.mode embedded-mode because NVHV requires a running nv-hostengine (operator-service or external-hostengine)." -}}
{{- else if eq $mode "operator-service" -}}
{{- if not $dcgmGlobal.enabled -}}
{{- fail "nvhv-health-monitor.dcgm.enabled is true with global.dcgm.mode operator-service, but global.dcgm.enabled is false so there is no DCGM Service endpoint for NVHV to connect to." -}}
{{- end -}}
{{- $service := $dcgmGlobal.service | default dict -}}
{{- range splitList "," ($service.endpoint | default "") -}}
{{- if trim . -}}
{{- $addresses = append $addresses (printf "%s:%v" (trim .) ($service.port | default 5555)) -}}
{{- end -}}
{{- end -}}
{{- if eq (len $addresses) 0 -}}
{{- fail "nvhv-health-monitor.dcgm.enabled is true with global.dcgm.mode operator-service, but global.dcgm.service.endpoint is empty." -}}
{{- end -}}
{{- else if eq $mode "external-hostengine" -}}
{{- if ((.Values.global).gpuHealthMonitor | default dict).enabled -}}
{{- fail (printf "nvhv-health-monitor: global.gpuHealthMonitor.enabled is also true with global.dcgm.mode external-hostengine and nvhv-health-monitor.dcgm.enabled true. Both monitors then run on the host network and bind metrics port %v on every node, so one of them cannot start. Disable one of them or set nvhv-health-monitor.dcgm.enabled to false." (.Values.global).metricsPort) -}}
{{- end -}}
{{- $external := $dcgmGlobal.externalHostengine | default dict -}}
{{- $addresses = append $addresses (printf "%s:%v" ($external.endpoint | default "localhost") ($external.port | default 5555)) -}}
{{- end -}}
enabled: true
addresses: {{ join "," $addresses | quote }}
hostNetwork: {{ if eq $mode "external-hostengine" }}true{{ else }}false{{ end }}
{{- end -}}
{{- end -}}

{{/*
Convert pollInterval (Go duration such as 15s, 1m, 1m30s) into positive whole
seconds for NVHV's dcgm_health.update_interval_seconds.
*/}}
{{- define "nvhv-health-monitor.dcgmPollIntervalSeconds" -}}
{{- $v := .Values.pollInterval -}}
{{- if kindIs "invalid" $v -}}
{{- $v = "15s" -}}
{{- end -}}
{{- $raw := toString $v | trim -}}
{{- if not (regexMatch "^([0-9]+h)?([0-9]+m)?([0-9]+s)?$" $raw) -}}
{{- fail (printf "nvhv-health-monitor.pollInterval %q must be a positive whole-second duration (such as 15s or 1m) when dcgm.enabled is true" $raw) -}}
{{- end -}}
{{- $total := 0 -}}
{{- if regexMatch "[0-9]+h" $raw -}}
{{- $h := regexFind "[0-9]+h" $raw | trimSuffix "h" | int -}}
{{- $total = add $total (mul $h 3600) -}}
{{- end -}}
{{- if regexMatch "[0-9]+m" $raw -}}
{{- $m := regexFind "[0-9]+m" $raw | trimSuffix "m" | int -}}
{{- $total = add $total (mul $m 60) -}}
{{- end -}}
{{- if regexMatch "[0-9]+s" $raw -}}
{{- $s := regexFind "[0-9]+s" $raw | trimSuffix "s" | int -}}
{{- $total = add $total $s -}}
{{- end -}}
{{- if le $total 0 -}}
{{- fail (printf "nvhv-health-monitor.pollInterval %q must be greater than 0s when dcgm.enabled is true" $raw) -}}
{{- end -}}
{{- $total -}}
{{- end -}}

{{/*
Validate dcgm.processingStrategy when DCGM is enabled and the value is set (empty inherits processingStrategy).
*/}}
{{- define "nvhv-health-monitor.dcgmProcessingStrategy" -}}
{{- if include "nvhv-health-monitor.dcgmEnabled" . -}}
{{- $s := get .Values.dcgm "processingStrategy" | toString | trim -}}
{{- if and $s (not (has $s (list "STORE_ONLY" "EXECUTE_REMEDIATION"))) -}}
{{- fail (printf "nvhv-health-monitor.dcgm.processingStrategy must be empty, STORE_ONLY, or EXECUTE_REMEDIATION, got %q" $s) -}}
{{- end -}}
{{- $s -}}
{{- end -}}
{{- end -}}

{{/*
Validate dcgm.suppressedErrorCodes syntax at helm template time so typos fail
early instead of stopping pods at startup.
*/}}
{{- define "nvhv-health-monitor.validateDcgmSuppressedErrorCodes" -}}
{{- $codes := (.Values.dcgm | default dict).suppressedErrorCodes -}}
{{- if not (kindIs "invalid" $codes) -}}
{{- if not (kindIs "slice" $codes) -}}
{{- fail (printf "nvhv-health-monitor.dcgm.suppressedErrorCodes must be a list, got %s %v" (kindOf $codes) $codes) -}}
{{- end -}}
{{- range $entry := $codes -}}
{{- $text := toString $entry | trim -}}
{{- if not (regexMatch "^DCGM_FR_[A-Z0-9_]+(\\s*:\\s*(?i:WARN|FAIL))?$" $text) -}}
{{- fail (printf "nvhv-health-monitor.dcgm.suppressedErrorCodes entry %q is invalid; expected DCGM_FR_<NAME> with optional :WARN or :FAIL suffix" $text) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Validate dcgm.actionOverrides key/value syntax at helm template time.
*/}}
{{- define "nvhv-health-monitor.validateDcgmActionOverrides" -}}
{{- $overrides := (.Values.dcgm | default dict).actionOverrides -}}
{{- $validActions := list "NONE" "COMPONENT_RESET" "CONTACT_SUPPORT" "RUN_FIELDDIAG" "RESTART_VM" "RESTART_BM" "REPLACE_VM" "RUN_DCGMEUD" -}}
{{- $seen := dict -}}
{{- if not (kindIs "invalid" $overrides) -}}
{{- if not (kindIs "map" $overrides) -}}
{{- fail (printf "nvhv-health-monitor.dcgm.actionOverrides must be a map, got %s %v" (kindOf $overrides) $overrides) -}}
{{- end -}}
{{- range $k, $v := $overrides -}}
{{- $key := toString $k | trim -}}
{{- if not (regexMatch "^DCGM_FR_[A-Z0-9_]+(\\s*:\\s*(?i:WARN|FAIL))?$" $key) -}}
{{- fail (printf "nvhv-health-monitor.dcgm.actionOverrides key %q is invalid; expected DCGM_FR_<NAME>, DCGM_FR_<NAME>:FAIL, or DCGM_FR_<NAME>:WARN" $key) -}}
{{- end -}}
{{- $parts := splitList ":" $key -}}
{{- $code := index $parts 0 | trim -}}
{{- if eq $code "DCGM_FR_CLOCK_THROTTLE_POWER" -}}
{{- $code = "DCGM_FR_CLOCKS_EVENT_POWER" -}}
{{- else if eq $code "DCGM_FR_CLOCK_THROTTLE_THERMAL" -}}
{{- $code = "DCGM_FR_CLOCKS_EVENT_THERMAL" -}}
{{- else if eq $code "DCGM_FR_THROTTLING_VIOLATION" -}}
{{- $code = "DCGM_FR_CLOCKS_EVENT_VIOLATION" -}}
{{- end -}}
{{- $sev := "FAIL" -}}
{{- if gt (len $parts) 1 -}}
{{- $sev = index $parts 1 | trim | upper -}}
{{- end -}}
{{- $canonicalKey := printf "%s:%s" $code $sev -}}
{{- if hasKey $seen $canonicalKey -}}
{{- fail (printf "nvhv-health-monitor.dcgm.actionOverrides has duplicate entries targeting %s (keys %q and %q)" $canonicalKey (index $seen $canonicalKey) $key) -}}
{{- end -}}
{{- $_ := set $seen $canonicalKey $key -}}
{{- $action := toString $v | trim | upper -}}
{{- if not (has $action $validActions) -}}
{{- fail (printf "nvhv-health-monitor.dcgm.actionOverrides action %q for key %q is invalid; expected one of %s" (toString $v) $key (join ", " $validActions)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
ConfigMap data for nvhv-health-monitor-config (NVHV sidecar config.yaml and
monitor dcgm-config.yaml). Defined as a helper so daemonset.yaml can hash it
for checksum/config even when rendered without configmap.yaml in unit tests.
*/}}
{{- define "nvhv-health-monitor.configData" -}}
{{- $dcgmEnabled := include "nvhv-health-monitor.dcgmEnabled" . }}
{{- if $dcgmEnabled }}
{{- include "nvhv-health-monitor.validateDcgmSuppressedErrorCodes" . }}
{{- include "nvhv-health-monitor.validateDcgmActionOverrides" . }}
{{- end }}
config.yaml: |
  collection_timeout_seconds: 60
  disabled_checks:
    - gpu_average_power_draw
    - gpu_performance_state
    - nvlink_fabric
    {{- if $dcgmEnabled }}
    - ib_port_state
    {{- end }}
  {{- if $dcgmEnabled }}
  dcgm_health:
    update_interval_seconds: {{ include "nvhv-health-monitor.dcgmPollIntervalSeconds" . }}
    max_keep_age_seconds: 300
  experimental:
    enabled: true
  {{- end }}
{{- if $dcgmEnabled }}
{{- $dcgmCfg := dict "suppressedErrorCodes" ((.Values.dcgm | default dict).suppressedErrorCodes | default list) "actionOverrides" ((.Values.dcgm | default dict).actionOverrides | default dict) }}
dcgm-config.yaml: |
  {{- toYaml $dcgmCfg | nindent 2 }}
{{- end }}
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
Directory of global.metadataPath, mounted when Xid or DCGM is on. The directory
is mounted, not the file, because the file is replaced when it changes. Fails
unless the path is absolute and not directly under "/": an empty path would
mount ".", and "/file" would mount the whole host filesystem.
*/}}
{{- define "nvhv-health-monitor.metadataDir" -}}
{{- $path := (.Values.global | default dict).metadataPath | default "" -}}
{{- $dir := dir $path -}}
{{- if or (not (hasPrefix "/" $path)) (eq $dir "/") -}}
{{- fail (printf "global.metadataPath must be an absolute file path below the root directory when xid.enabled or dcgm.enabled is true, got %q" $path) -}}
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
