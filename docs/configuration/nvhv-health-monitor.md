# NVHV Health Monitor Configuration

## Overview

The NVHV Health Monitor runs [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as a sidecar on each GPU node and publishes health events from NVHV verdicts. This page documents all Helm values, validation guards, and migration steps. For how the monitor works and its event formats, see [NVHV Health Monitor](../nvhv-health-monitor.md).

## Configuration Reference

### Module Enable/Disable

Controls whether Helm deploys `nvhv-health-monitor` in the cluster. By default, the module is disabled.

```yaml
global:
  nvhvHealthMonitor:
    enabled: true
```

### NVHV Image

The image of the NVHV sidecar. The chart fails to render without `repository` and `tag`.

```yaml
nvhv-health-monitor:
  nvhv:
    image:
      repository: registry.example.com/health-validation
      tag: v0.5.0
      pullPolicy: IfNotPresent
    command: ["/health-validation"]
```

Neither NVSentinel nor NVHV publishes an NVHV image. Build an image that runs `health-validation serve` and includes:

- `journalctl` from systemd 236 or later, built on a base OS compatible with your nodes.
- The DCGM 4 client library (`libdcgm.so.4`) when `dcgm.enabled` is `true`. NVHV loads `libdcgm.so.4` dynamically, so package it from the same DCGM release as the cluster's `nv-hostengine` where practical. See [NVIDIA DCGM `nv-hostengine` documentation](https://docs.nvidia.com/datacenter/dcgm/latest/reference/command-line-reference/nv-hostengine.html).

Set `command` only if your image puts the binary at a different path.

### NVHV Port

The loopback port on which the monitor calls NVHV.

```yaml
nvhv-health-monitor:
  nvhv:
    port: 8080
```

Change it only if the port is already taken. When `dcgm.enabled` is `true` in `external-hostengine` mode, the pod uses host networking, so this port must be free on every GPU node.

### NVHV Liveness Probe

Optional liveness probe for the NVHV sidecar. Unset by default so minimal NVHV images without `curl` or a gRPC probe binary keep working.

```yaml
nvhv-health-monitor:
  nvhv:
    livenessProbe:
      exec:
        command: ["curl", "--fail", "--silent", "http://127.0.0.1:8080/healthz"]
      periodSeconds: 30
      timeoutSeconds: 5
      failureThreshold: 3
```

NVHV runs with `--stuck-call-deadline=10m` and fails `/healthz` (and `grpc.health.v1.Health`) if a native library call remains stuck past that deadline. When `nvhv.livenessProbe` is set, kubelet restarts the wedged sidecar automatically. When `nvhv.livenessProbe` is unset, `NVHVDcgmConnectivityFailure` still fires after `collectionFailureThreshold` when NVHV returns `collection_source_busy` or structured DCGM collection errors. If `Evaluate` itself times out or fails to answer, `NVHVUnreachable` fires after `unreachableThreshold` instead.

### NVHV Security Context

The security context of the NVHV container.

```yaml
nvhv-health-monitor:
  nvhv:
    securityContext:
      runAsUser: 0
      allowPrivilegeEscalation: false
      seccompProfile:
        type: RuntimeDefault
      capabilities:
        drop: ["ALL"]
```

NVHV runs as root without capabilities to read host journal files owned by root. Admission policies that forbid root containers block the pod.

### Resources

CPU and memory requests and limits for the monitor container (`resources`) and the NVHV sidecar (`nvhv.resources`).

```yaml
nvhv-health-monitor:
  resources:
    requests:
      cpu: 50m
      memory: 128Mi
    limits:
      cpu: 500m
      memory: 512Mi
  nvhv:
    resources:
      requests:
        cpu: 100m
        memory: 256Mi
      limits:
        cpu: "1"
        memory: 1Gi
```

### Monitor Image

```yaml
nvhv-health-monitor:
  image:
    repository: ghcr.io/nvidia/nvsentinel/nvhv-health-monitor
    pullPolicy: IfNotPresent
    tag: ""  # defaults to global.image.tag
```

### Logging

Sets the verbosity level of the monitor logs.

```yaml
nvhv-health-monitor:
  logLevel: info  # Options: debug, info, warn, error
```

### Poll Interval

How often the monitor calls NVHV for a verdict. When `dcgm.enabled` is `true`, `pollInterval` must be a positive whole-second duration (such as `15s` or `1m`) and sets NVHV's `dcgm_health.update_interval_seconds` (with `max_keep_age_seconds: 300`).

```yaml
nvhv-health-monitor:
  pollInterval: 15s
```

### Outage Thresholds

How long an outage must last before the monitor sends an outage health event.

```yaml
nvhv-health-monitor:
  unreachableThreshold: 5m
  collectionFailureThreshold: 5m
```

- `unreachableThreshold`: how long calls to NVHV can fail before the monitor sends `NVHVUnreachable`.
- `collectionFailureThreshold`: how long DCGM connectivity, single-GPU DCGM collection, or a non-DCGM category can fail before the monitor sends `NVHVDcgmConnectivityFailure`, `NVHVGpuDcgmCollectionFailure`, or `NVHV<KIND>CollectionFailure`.

Short outages, such as an NVHV sidecar restart, raise no health event. See [Outage Events](../nvhv-health-monitor.md#outage-events).

### Processing Strategy

The processing strategy for non-DCGM health events and `NVHVUnreachable`.

```yaml
nvhv-health-monitor:
  processingStrategy: STORE_ONLY  # or EXECUTE_REMEDIATION
```

- `STORE_ONLY` (default) records and exports health events without modifying node conditions or cordoning nodes.
- `EXECUTE_REMEDIATION` lets NVSentinel act on fatal health events.

Keep top-level `processingStrategy: STORE_ONLY` unless another process uncordons nodes for non-DCGM faults. Use `dcgm.processingStrategy` to control remediation for DCGM health watches independently.

### Publishing Target

Where the monitor sends its health events.

```yaml
nvhv-health-monitor:
  publishTo: socket  # or deployment
```

- `socket` (default) publishes to the node-local Platform Connectors socket.
- `deployment` publishes to the deployment platform connector. This requires `platformConnector.deployment.enabled: true` and `global.platformConnectorAuth.enabled: true`.

### State File

The host directory of the monitor state file.

```yaml
nvhv-health-monitor:
  stateHostPath: /var/lib/nvsentinel/nvhv-health-monitor
```

The file stores the Xid window position, raised outages, and the raising processing strategies of DCGM outages so restarts continue cleanly. Keep the default unless `/var/lib` is not persistent on your nodes.

### Scheduling

```yaml
nvhv-health-monitor:
  runtimeClassName: nvidia  # "" omits the field
  podAnnotations: {}
  nodeSelector: {}
  affinity: {}
  tolerations: []
  priorityClassName: ""
  updateStrategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 5%
```

Global `nodeSelector`, `affinity`, `tolerations`, and `priorityClassName` override these values when set. The chart always adds `nvidia.com/gpu.present=true` and `nvsentinel.dgxc.nvidia.com/driver.installed=true` to `nodeSelector`. When `dcgm.enabled` is `true`, the chart also adds `nvsentinel.dgxc.nvidia.com/dcgm.version: "4.x"` to `nodeSelector` (user-set `affinity` does not remove it).

With `affinity` and `global.affinity` empty, the pod runs only on nodes whose `nvidia.com/gpu.deploy.client` label is `true` or absent. Thus, the pod leaves a node while the GPU Operator pauses GPU clients. A set `affinity` replaces this rule.

## GPU Access

How NVHV gets access to the GPUs of its node.

```yaml
global:
  gpuDraEnabled: false
nvhv-health-monitor:
  runtimeClassName: nvidia
```

- **Runtime class** (default): uses `runtimeClassName` (default `nvidia`).
- **DRA:** with `global.gpuDraEnabled: true`, NVHV receives an admin-access claim on all GPUs of the node. Label the NVSentinel namespace with `resource.kubernetes.io/admin-access=true`. Set `global.gpuDraEnabled` as a YAML boolean.

## Journal Host Paths

Host directories holding the systemd journal that NVHV reads.

```yaml
nvhv-health-monitor:
  nvhv:
    journalHostPaths:
      - /var/log
      - /run/log
```

The chart mounts each directory and `/etc/machine-id` read-only into the NVHV container. Each path must exist on every GPU node.

## DCGM Configuration

DCGM passive health watches are opt-in and controlled independently from Xid checks and top-level `processingStrategy`.

```yaml
nvhv-health-monitor:
  dcgm:
    enabled: false
    processingStrategy: ""  # Empty inherits processingStrategy (default STORE_ONLY)
    suppressedErrorCodes:
      - DCGM_FR_CLOCK_THROTTLE_POWER
      - DCGM_FR_CLOCKS_EVENT_POWER
      - DCGM_FR_CLOCK_THROTTLE_THERMAL
      - DCGM_FR_CLOCKS_EVENT_THERMAL
      - DCGM_FR_NVLINK_EFFECTIVE_BER_THRESHOLD
      - DCGM_FR_NVLINK_SYMBOL_BER_THRESHOLD
    actionOverrides: {}
```

- `dcgm.enabled` (boolean, default `false`): enables NVHV's `dcgm_health_*` checks (`PCIe`, `NVLink`, `Memory`, `InfoROM`, `Thermal`, `Power`, `Driver`, and per-category catch-alls) by setting `experimental.enabled: true` and disabling `ib_port_state`. NVHV's three unrelated continuous DCGM metric checks (`gpu_average_power_draw`, `gpu_performance_state`, `nvlink_fabric`) stay disabled in both modes.
- `dcgm.processingStrategy` (default `""`): `STORE_ONLY` or `EXECUTE_REMEDIATION`. When empty, DCGM events inherit `nvhv-health-monitor.processingStrategy`. Applies to `NVHVGpu*Watch`, `NVHVGpuAllWatch`, `NVHVGpuDcgmCollectionFailure`, and `NVHVDcgmConnectivityFailure`. `NVHVUnreachable` keeps top-level `processingStrategy`. Before changing `dcgm.processingStrategy` from `EXECUTE_REMEDIATION` to `STORE_ONLY`, wait for active `NVHVGpu*Watch` faults to clear or clean them up manually, because `STORE_ONLY` baselines do not clear existing node conditions.
- `dcgm.suppressedErrorCodes`: DCGM codes dropped before event publication. Entries support plain uppercase names (`DCGM_FR_<NAME>`, matched by code number across `CLOCK_THROTTLE_*` and `CLOCKS_EVENT_*` aliases) and optional `:WARN` or `:FAIL` severity suffixes (case-insensitive). Unnamed numeric catch-all codes cannot be suppressed. Set to `[]` to report all codes.
- `dcgm.actionOverrides`: optional map overriding NVHV recommended actions (and resulting `isFatal`) per known code and severity. Key format is `DCGM_FR_<NAME>` (targets `FAIL`), `DCGM_FR_<NAME>:FAIL`, or `DCGM_FR_<NAME>:WARN` (case-insensitive severity suffix). Valid actions are `NONE`, `COMPONENT_RESET`, `CONTACT_SUPPORT`, `RUN_FIELDDIAG`, `RESTART_VM`, `RESTART_BM`, `REPLACE_VM`, and `RUN_DCGMEUD`. `isFatal` is `true` for non-`NONE` actions and `false` for `NONE`. For catch-all checks (`dcgm_health_unknown_*`), `FAIL` codes fail closed to `CONTACT_SUPPORT`, and unnamed numeric codes cannot be overridden. Invalid entries fail Helm rendering and monitor startup.

### DCGM Modes and Chart Guards

When `dcgm.enabled` is `false`, the chart omits `HV_DCGM_ADDRESS`, `hostNetwork`, and `nvsentinel.dgxc.nvidia.com/dcgm.version` node selection so `nvhv-health-monitor` runs in every `global.dcgm.mode`.

When `dcgm.enabled` is `true`, the chart takes the hostengine address from `global.dcgm` and enforces these guards:

| `global.dcgm.mode` | NVHV connects to | Behaviour when `dcgm.enabled` is `true` |
| --- | --- | --- |
| `operator-service` (default) | Each `global.dcgm.service.endpoint` on `global.dcgm.service.port` (default 5555) | Requires `global.dcgm.enabled: true` and a non-empty endpoint; fails `helm template` otherwise |
| `external-hostengine` | `global.dcgm.externalHostengine.endpoint` and `port` (default `localhost:5555`) | Enables `hostNetwork: true`. Fails `helm template` if `global.gpuHealthMonitor.enabled` is also `true` (metrics port conflict). Requires manual `nvsentinel.dgxc.nvidia.com/dcgm.version=4.x` node labels |
| `embedded-mode` | None | Unsupported; fails `helm template` |

The umbrella chart also fails `helm template` if both `gpu-health-monitor` and `nvhv-health-monitor` (with `dcgm.enabled: true`) resolve DCGM checks to `EXECUTE_REMEDIATION`.

### Timeout Hierarchy

The chart configures bounded timeouts so slow or stuck DCGM calls return structured errors instead of `NVHVUnreachable`:

1. NVHV per-sensor collection timeout: `60s` (`collection_timeout_seconds: 60`)
2. NVHV server request timeout: `120s` (`--request-timeout=120s`)
3. Monitor gRPC call timeout: `160s` (`--request-timeout=160s`)
4. NVHV stuck-call liveness deadline: `10m` (`--stuck-call-deadline=10m`)

## Switching from `gpu-health-monitor` to `nvhv-health-monitor`

Before switching, confirm that the cluster does not depend on `gpu-health-monitor`-only features. These include `GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, `GpuUptimeLimitWatch`, NVSwitch watches, `imexMonitoringEnabled`, `suppressNvlinkDownOnUnbridgedPcie`, `embedded-mode`, and GPU models outside `A100`, `H100`, `H200`, `B200`, `B300`, `GB200`, `GB300`, and `VR`.

1. Copy custom `gpu-health-monitor.dcgmHealthCheck.suppressedErrorCodes` entries into `nvhv-health-monitor.dcgm.suppressedErrorCodes`. Include `[]` if you disabled default suppression.
2. In `operator-service` mode, optionally deploy `nvhv-health-monitor` alongside `gpu-health-monitor` with `dcgm.enabled: true` and `dcgm.processingStrategy: STORE_ONLY`. Compare published events and `nvhv_health_monitor_dcgm_active_faults` before switching.
3. Disable `gpu-health-monitor` in a Helm upgrade with `global.gpuHealthMonitor.enabled: false`. Wait for all `gpu-health-monitor` pods to terminate with `kubectl wait --for=delete pod -l app.kubernetes.io/name=gpu-health-monitor -n nvsentinel`. Waiting prevents old pods from publishing `Gpu*Watch` events while `nvhv-health-monitor` starts.
4. Enable DCGM remediation in `nvhv-health-monitor` in the next Helm upgrade. Set `global.nvhvHealthMonitor.enabled: true`, `nvhv-health-monitor.dcgm.enabled: true`, and `nvhv-health-monitor.dcgm.processingStrategy: EXECUTE_REMEDIATION`. Keep `nvhv-health-monitor.processingStrategy: STORE_ONLY`. Wait until pods are ready on all 4.x GPU nodes and publish baselines (`NVHVGpu*Watch` and `NVHVDcgmConnectivityFailure`).
5. Clean up retired `gpu-health-monitor` conditions on `Node.status.conditions` and, in Kubernetes datastore mode, retired entries in each `NodeHealth` `spec.checks`. Run `distros/kubernetes/nvsentinel/files/nvhv-dcgm-migrate-cleanup.sh`. Set `EXTRA_DEPRECATED_CONDITIONS` for optional checks (`GpuImexWatch`, `GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, `GpuUptimeLimitWatch`, `GpuDcgmUnresponsive`) if they ran outside `STORE_ONLY`. The script preserves `spec.seq` and keeps every `NodeHealth` object. Uncordon only nodes that have no active faults across any remaining monitor.

In non-Kubernetes-datastore clusters, you can clean `Node.status.conditions` with a separate Helm upgrade after step 4 instead of running the script:

```yaml
nodeConditionCleanup:
  enabled: true
  deprecatedConditions:
    - GpuPcieWatch
    - GpuNvlinkWatch
    - GpuMemWatch
    - GpuInforomWatch
    - GpuThermalWatch
    - GpuPowerWatch
    - GpuDriverWatch
    - GpuAllWatch
    - GpuPmuWatch
    - GpuMcuWatch
    - GpuSmWatch
    - GpuNvswitchNonfatalWatch
    - GpuNvswitchFatalWatch
    - GpuDcgmConnectivityFailure
```

After the post-upgrade cleanup job finishes, set `nodeConditionCleanup.enabled: false` and `nodeConditionCleanup.deprecatedConditions: []` so later upgrades or rollbacks do not delete live conditions.

## Rolling Back to `gpu-health-monitor`

1. Disable DCGM monitoring in `nvhv-health-monitor` with `nvhv-health-monitor.dcgm.enabled: false` (or `global.nvhvHealthMonitor.enabled: false`). Wait until `kubectl rollout status daemonset/nvhv-health-monitor -n nvsentinel` completes, or `kubectl wait --for=delete pod -l app.kubernetes.io/name=nvhv-health-monitor -n nvsentinel` exits. Waiting prevents old pods from writing `NVHV*` DCGM events while `gpu-health-monitor` starts.
2. Enable `gpu-health-monitor` in the next Helm upgrade with `global.gpuHealthMonitor.enabled: true` and `gpu-health-monitor.processingStrategy: EXECUTE_REMEDIATION`. Wait until `gpu-health-monitor-dcgm-4.x` pods are ready on all GPU nodes with healthy baselines.
3. Run `distros/kubernetes/nvsentinel/files/nvhv-dcgm-rollback-cleanup.sh` to remove leftover `NVHV*` DCGM conditions from `Node.status.conditions` and retired entries from each `NodeHealth` `spec.checks`. In non-Kubernetes-datastore clusters, run a separate Helm upgrade with `nodeConditionCleanup.enabled: true` instead, then reset `nodeConditionCleanup.enabled: false` and `deprecatedConditions: []`. Uncordon only nodes that have no active faults across any remaining monitor.
4. If you removed active `NVHVDcgmConnectivityFailure` or `NVHVGpuDcgmCollectionFailure` conditions and plan to re-enable DCGM before that outage ends, reset saved DCGM outage state on affected nodes. First stop `nvhv-health-monitor` (`global.nvhvHealthMonitor.enabled: false`) and wait for pods to terminate. Then remove `dcgmConnectivity` and `dcgmGpuCollection` from `<stateHostPath>/state.json` (default `/var/lib/nvsentinel/nvhv-health-monitor/state.json`), or delete the file if preserving non-DCGM state is unnecessary. Re-enable `nvhv-health-monitor` if Xid checks must continue.
