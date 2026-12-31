# NVHV Health Monitor Configuration

## Overview

The NVHV Health Monitor runs [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as a sidecar on each GPU node. It publishes health events from NVHV verdicts. This page documents all Helm values, validation guards, and migration steps. For how the monitor works and its event formats, see [NVHV Health Monitor](../nvhv-health-monitor.md).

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
      tag: my-tag
      pullPolicy: IfNotPresent
    command: ["/health-validation"]
```

Neither NVSentinel nor NVHV publishes an NVHV image. Build one from NVHV commit [`ca684b6`](https://github.com/dsx-ai-factory/health-validation/commit/ca684b6) or later, and push it to a registry that your nodes can pull from. The image must run `health-validation serve`. On top of the image that NVHV's own build produces (see NVHV's [integration guide](https://github.com/dsx-ai-factory/health-validation/blob/main/docs/integration.md)), add:

- `journalctl` from systemd 236 or later, built on a base OS compatible with your nodes.
- `curl` if you use the default [NVHV liveness probe](#nvhv-liveness-probe).
- The DCGM 4 client library (`libdcgm.so.4`) when `dcgm.enabled` is `true`. NVHV loads `libdcgm.so.4` dynamically; package it from the same DCGM release as the cluster's `nv-hostengine` so calls do not fail with an API version mismatch. See [NVIDIA DCGM `nv-hostengine` documentation](https://docs.nvidia.com/datacenter/dcgm/latest/reference/command-line-reference/nv-hostengine.html).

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

The default `nvhv.livenessProbe: {}` enables the sidecar probe only when `dcgm.enabled` is `true`. The kubelet runs `curl` inside the `nvhv` container image because the server listens only on loopback. The probe uses `nvhv.port` and checks `/healthz` every 30 seconds with a 5-second timeout.

If a native call stays stuck for 10 minutes, NVHV fails `/healthz`. After three consecutive probe failures, the kubelet restarts only the NVHV sidecar. Without the probe, a stuck call can block all checks, including Xid detection, until the call returns or NVHV restarts.

If your `nvhv` container image does not include `curl`, disable the probe or supply a custom probe:

```yaml
nvhv-health-monitor:
  nvhv:
    livenessProbe:
      enabled: false
```

To enable the default `curl` probe with `dcgm.enabled: false`, set `nvhv.livenessProbe.enabled: true`. To replace the default, supply a complete Kubernetes probe under `nvhv.livenessProbe`. Use an `exec` command that your `nvhv` image provides and that checks the configured loopback port.

If NVHV reports a busy DCGM source, the monitor raises `NVHVDcgmConnectivityFailure` after `collectionFailureThreshold`. If the `Evaluate` call itself times out repeatedly, the monitor raises `NVHVUnreachable` after `unreachableThreshold` instead.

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

How often the monitor calls NVHV for a verdict. When `dcgm.enabled` is `true`, `pollInterval` must be a positive whole-second duration up to `300s` (`5m`), such as `15s` or `1m`. It sets NVHV's `dcgm_health.update_interval_seconds` with `max_keep_age_seconds: 300`, so a longer interval exceeds the sample retention window.

```yaml
nvhv-health-monitor:
  pollInterval: 15s
```

### Request Timeout

Timeout for one NVHV `Evaluate` gRPC call. The chart layers four bounded timeouts so slow or stuck sources return structured collection errors instead of `NVHVUnreachable`: NVHV sensor collection (`60s`, `collection_timeout_seconds`), NVHV server request (`120s`, `--request-timeout`), monitor gRPC call (`160s` default, `requestTimeout`), and NVHV stuck-call liveness (`10m`, `--stuck-call-deadline`). Keep `requestTimeout` above `120s`.

```yaml
nvhv-health-monitor:
  requestTimeout: 160s
```

### Outage Thresholds

How long an outage must last before the monitor sends an outage health event.

```yaml
nvhv-health-monitor:
  unreachableThreshold: 5m
  collectionFailureThreshold: 5m
```

- `unreachableThreshold`: how long calls to NVHV can fail before the monitor sends `NVHVUnreachable`.
- `collectionFailureThreshold`: how long DCGM connectivity, GPU collection, or a non-DCGM category can fail before the monitor reports an outage.

Short outages, such as an NVHV sidecar restart, raise no health event. See [Outage Events](../nvhv-health-monitor.md#outage-events).

### Processing Strategy

The top-level `processingStrategy` applies to other checks, `NVHVUnreachable`, `NVHVGPUResetUnreadable` and `NVHV<KIND>CollectionFailure`. `NVHVXIDError` events use `xid.processingStrategy` when set (see [Xid Detection](#xid-detection)), and DCGM watch and outage events use `dcgm.processingStrategy` when set (see [DCGM Configuration](#dcgm-configuration)).

```yaml
nvhv-health-monitor:
  processingStrategy: STORE_ONLY  # or EXECUTE_REMEDIATION
```

- `STORE_ONLY` (default) does not change node conditions or quarantine nodes. [Kubernetes mode](../kubernetes-mode.md#which-health-events-change-the-object) does not store these health events in `NodeHealth`.
- `EXECUTE_REMEDIATION` lets NVSentinel act on fatal health events.

The monitor fails to start if the value is not a valid processing strategy. Before you use `EXECUTE_REMEDIATION` at the top level, read [Known Limitations](../nvhv-health-monitor.md#known-limitations): faults other than Xid and DCGM faults get no healthy event, so keep `processingStrategy: STORE_ONLY` and set `xid.processingStrategy` or `dcgm.processingStrategy` separately.

### Xid Detection

Publishes NVHV's Xid results as `NVHVXIDError` health events. Off by default.

```yaml
nvhv-health-monitor:
  xid:
    enabled: false
    processingStrategy: ""  # STORE_ONLY or EXECUTE_REMEDIATION; "" uses processingStrategy
    bootLookbackWindow: "2h"
```

- `enabled`: `true` or `false`. Any other value, such as a quoted `"false"`, fails the render. With `true`, the monitor publishes Xid faults, and clears them on a GPU reset, a reboot or Xid 154 back to None. With `false`, it drops every Xid result, but still moves its Xid window on every poll that NVHV answers. Thus, turning it on later publishes only the Xids logged since the last poll that NVHV answered.
- `processingStrategy`: the processing strategy of `NVHVXIDError` health events only. Thus, you can act on Xids while the other checks stay `STORE_ONLY`. Outage events, `NVHVXIDCollectionFailure` included, keep `processingStrategy`. Switching to `STORE_ONLY` leaves raised Xid faults raised.

- `bootLookbackWindow`: how far back the first XID window after a node reboot starts, as a Go duration such as `30m` or `6h`. The monitor fails to start on a value that is not a duration. The monitor reads a longer window 30 minutes per poll, oldest first, so a window of 6 hours takes 12 polls to catch up. NVHV reads only the current boot, so a window longer than the boot reads the whole boot. When you move from the syslog health monitor, set it to the value of `syslog-health-monitor.bootLookbackWindow`. The syslog health monitor reads the whole boot with `0`; for the same here, use a window longer than the node's uptime.

To replace the Xid check of the syslog health monitor, remove `SysLogsXIDError` from `syslog-health-monitor.enabledChecks` in the same Helm release. See [Switching from `syslog-health-monitor` to `nvhv-health-monitor`](#switching-from-syslog-health-monitor-to-nvhv-health-monitor).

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

The file keeps the position of the Xid window, the boot ID and the outage events that are raised. Thus, a restarted monitor misses no Xid, notices a reboot, and still clears its outage events. For DCGM, the monitor saves only active `EXECUTE_REMEDIATION` outage scopes, including the original GPU identities, and uses the configured strategy for every recovery. It also saves the open DCGM watch faults with the GPU identities they were sent with, and the GPU inventory, to clear the faults of [moved and replaced GPUs](../nvhv-health-monitor.md#moved-and-replaced-gpus). Outage timers survive an NVHV sidecar restart but start again when the monitor restarts. Keep the default unless `/var/lib` is not persistent on your nodes.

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

The chart does not keep the monitor off Kata nodes, where NVHV is not supported. If your cluster has Kata nodes, set the monitor's own `affinity`. Repeat the GPU client rule in both terms, because a set `affinity` replaces it:

```yaml
nvhv-health-monitor:
  affinity:
    nodeAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        nodeSelectorTerms:
          - matchExpressions:
              - key: nvsentinel.dgxc.nvidia.com/kata.enabled
                operator: In
                values: ["false"]
              - key: nvidia.com/gpu.deploy.client
                operator: In
                values: ["true"]
          - matchExpressions:
              - key: nvsentinel.dgxc.nvidia.com/kata.enabled
                operator: In
                values: ["false"]
              - key: nvidia.com/gpu.deploy.client
                operator: DoesNotExist
```

The [Labeler](../labeler.md#kata-enabled) sets `nvsentinel.dgxc.nvidia.com/kata.enabled` to `true` or `false` on every node. The monitor runs on a node only after the Labeler marks it `false`, so it does not start on a new Kata node before the label is set. This affects only the NVHV Health Monitor, and `global.nodeSelector` does not replace it. If you set `global.affinity`, it replaces this value.

Do not add the Kata label to `global.nodeSelector`. That selector applies to every component, and the syslog health monitor runs its Kata DaemonSet only on nodes where the label is `true`.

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

`/var/log` holds the persistent journal and `/run/log` the volatile one. The chart mounts each path read-only at the same path in the NVHV container, and also mounts `/etc/machine-id`. With Xid detection on, it mounts them in the monitor container too, which reads the GPU reset lines. Each path must exist on every node, or the pod does not start. Change the list only if your nodes store the journal elsewhere.

## DCGM Configuration

You enable DCGM passive health watches separately from Xid checks and top-level `processingStrategy`.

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

- `dcgm.enabled` (boolean, default `false`): enables NVHV's `dcgm_health_*` checks (`PCIe`, `NVLink`, `Memory`, `InfoROM`, `Thermal`, `Power`, `Driver`, and per-category catch-alls). The chart sets `experimental.enabled: true` and disables `ib_port_state`. NVHV's three unrelated continuous DCGM metric checks (`gpu_average_power_draw`, `gpu_performance_state`, `nvlink_fabric`) stay disabled in both modes.
- `dcgm.processingStrategy` (default `""`): `STORE_ONLY` or `EXECUTE_REMEDIATION`. When empty, DCGM health events inherit `nvhv-health-monitor.processingStrategy`. The setting applies to watch faults, connectivity outages, GPU collection failures and their recoveries. `NVHVUnreachable` keeps the top-level `processingStrategy`.
- `dcgm.suppressedErrorCodes`: applies only to the [dedicated DCGM watch codes](../nvhv-health-monitor.md#dedicated-dcgm-watch-codes). Suppressed incidents count as absent. A complete poll with only a suppressed `WARN` for a code clears the previous `FAIL` for that code on the same GPU. Use uppercase names (`DCGM_FR_<NAME>`) with optional case-insensitive `:WARN` or `:FAIL` suffixes. The monitor normalizes `CLOCK_THROTTLE_*` aliases to `CLOCKS_EVENT_*` and `DCGM_FR_THROTTLING_VIOLATION` to `DCGM_FR_CLOCKS_EVENT_VIOLATION`. Catch-all (`dcgm_health_unknown_*`) checks always emit numeric codes as non-fatal `NONE` and cannot be suppressed; an unlisted `DCGM_FR_<NAME>` entry passes validation without suppressing numeric catch-all events. Set to `[]` to report all codes.
- `dcgm.actionOverrides`: optional map of actions by code and severity for the [dedicated DCGM watch codes](../nvhv-health-monitor.md#dedicated-dcgm-watch-codes). A bare code targets `FAIL`. Use `:WARN` for a warning. Valid actions are `NONE`, `COMPONENT_RESET`, `CONTACT_SUPPORT`, `RUN_FIELDDIAG`, `RESTART_VM`, `RESTART_BM`, `REPLACE_VM`, and `RUN_DCGMEUD`. Only `NONE` makes a fault non-fatal. Catch-all (`dcgm_health_unknown_*`) checks cannot be overridden. Helm and the monitor reject duplicate code and severity pairs, including aliases.

**Warning:** Before you switch to `STORE_ONLY`, wait for active DCGM watch faults and outages to clear. Check again after the rollout completes. A `STORE_ONLY` recovery cannot clear an existing node condition, `NodeHealth` fault or quarantine. If a fault appeared during the switch, verify node health before manual recovery.

### Match GPU Health Monitor Actions

To match `gpu-health-monitor` actions for the following incidents, use these optional overrides. Review each action before you enable remediation.

**Warning:** The overrides do not copy `gpu-health-monitor.dcgmHealthCheck.minConsecutivePolls`. A single `DCGM_FR_NVLINK_DOWN` failure during link training can request a restart with this configuration.

```yaml
nvhv-health-monitor:
  dcgm:
    actionOverrides:
      # Default: NONE
      "DCGM_FR_PCI_REPLAY_RATE:WARN": CONTACT_SUPPORT
      "DCGM_FR_PENDING_PAGE_RETIREMENTS:WARN": COMPONENT_RESET
      "DCGM_FR_CORRUPT_INFOROM:WARN": COMPONENT_RESET
      "DCGM_FR_POWER_UNREADABLE:WARN": RESTART_VM
      "DCGM_FR_GPU_RECOVERY_DRAIN_P2P:WARN": CONTACT_SUPPORT
      "DCGM_FR_UNCORRECTABLE_ROW_REMAP_LIMIT:WARN": CONTACT_SUPPORT
      # Default: COMPONENT_RESET
      "DCGM_FR_NVLINK_ERROR_CRITICAL:FAIL": NONE
      "DCGM_FR_RETIRED_PAGES_LIMIT:FAIL": CONTACT_SUPPORT
      "DCGM_FR_RETIRED_PAGES_DBE_LIMIT:FAIL": CONTACT_SUPPORT
      "DCGM_FR_NVLINK_CRC_ERROR_THRESHOLD:FAIL": CONTACT_SUPPORT
      "DCGM_FR_GPU_RECOVERY_IMEX_DOMAIN:FAIL": CONTACT_SUPPORT
      "DCGM_FR_NVLINK_DOWN:FAIL": RESTART_VM
      # Default: RESTART_VM
      "DCGM_FR_GPU_RECOVERY_REBOOT:FAIL": RESTART_BM
```

### DCGM Modes and Chart Guards

DCGM and Xid detection require an absolute `global.metadataPath` inside a subdirectory of `/`. The umbrella chart defaults to `/var/lib/nvsentinel/gpu_metadata.json`. The monitor mounts the parent directory read-only once, even with both features on. DCGM reads only `chassis_serial` from the last successful read and writes it to `metadata.chassis_serial`. If no serial is available, DCGM health events omit that field.

When `dcgm.enabled` is `false`, the chart omits `HV_DCGM_ADDRESS`, `hostNetwork`, and `nvsentinel.dgxc.nvidia.com/dcgm.version` node selection so `nvhv-health-monitor` runs in every `global.dcgm.mode`.

When `dcgm.enabled` is `true`, the chart takes the hostengine address from `global.dcgm` and enforces these guards:

| `global.dcgm.mode` | NVHV connects to | Behaviour when `dcgm.enabled` is `true` |
| --- | --- | --- |
| `operator-service` (default) | Each `global.dcgm.service.endpoint` on `global.dcgm.service.port` (default 5555) | Requires `global.dcgm.enabled: true` and a non-empty endpoint; fails `helm template` otherwise |
| `external-hostengine` | `global.dcgm.externalHostengine.endpoint` and `port` (default `localhost:5555`) | Enables `hostNetwork: true`. Fails `helm template` if `global.gpuHealthMonitor.enabled` is also `true` (metrics port conflict). Requires manual `nvsentinel.dgxc.nvidia.com/dcgm.version=4.x` node labels |
| `embedded-mode` | None | Unsupported; fails `helm template` |

When you enable NVHV DCGM checks, use YAML booleans (`true` or `false`) for `global.gpuHealthMonitor.enabled`, `global.nvhvHealthMonitor.enabled`, and `gpu-health-monitor.dcgmHealthCheck.healthWatchesEnabled`. The umbrella chart rejects non-boolean values and prevents both monitors from using `EXECUTE_REMEDIATION` for passive DCGM checks unless `gpu-health-monitor.dcgmHealthCheck.healthWatchesEnabled` is `false` (supported alongside `nvhv-health-monitor` in `operator-service` mode only).

## Check for Late Faults

**Warning:** In Kubernetes mode, uncordoning ends the quarantine session but leaves the fault open in `NodeHealth`. `nodeConditionCleanup` removes only node conditions. Removing a real fault can release an unhealthy node.

Use these steps in either direction after all pods that publish the retired checks stop:

1. Wait for platform-connectors to finish queued writes and writes in progress. With `publishTo: socket`, check [queue depth and unfinished work](../METRICS.md#workqueue-metrics) on each affected node. Check `kubernetes` for node conditions, `databaseStore` for MongoDB or PostgreSQL, and `nodeHealth` for [Kubernetes mode](../kubernetes-mode.md). Check the connector logs for retries and dropped batches.
2. Check again for faults from the retired checks. With a datastore, confirm fault-quarantine processed the queued events. In Kubernetes mode, inspect `NodeHealth.spec.checks` by `agent` and `check`. Keep nodes with unresolved faults quarantined.
3. Verify node health and confirm no unrelated fault holds the node. In Kubernetes mode, [remove the confirmed stale fault](../runbooks/kubernetes-mode.md#remove-a-stale-fault) and preserve all unrelated faults. With a datastore, [cancel the quarantine](../cancelling-breakfix.md#how-to-cancel).

## Switching from `gpu-health-monitor` to `nvhv-health-monitor`

Before switching, check the [known limitations](../nvhv-health-monitor.md#known-limitations), including GPU models and `dcgmHealthCheck.minConsecutivePolls`. If your cluster depends on `gpu-health-monitor`-only passive watches or features (such as NVSwitch watches or remediation of non-dedicated codes), keep `gpu-health-monitor` passive watches enabled. In `operator-service` mode, if you only need to keep `gpu-health-monitor` field watches (`GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, or `GpuUptimeLimitWatch`), you can disable passive watches alone with [`gpu-health-monitor.dcgmHealthCheck.healthWatchesEnabled: false`](./gpu-health-monitor.md#healthwatchesenabled).

1. Wait for active `gpu-health-monitor` faults to clear (or active passive-watch faults if keeping field watches). If a fault persists, repair the node and verify its health before you continue.
2. Copy custom entries for the [dedicated DCGM watch codes](../nvhv-health-monitor.md#dedicated-dcgm-watch-codes) from `gpu-health-monitor.dcgmHealthCheck.suppressedErrorCodes` into `nvhv-health-monitor.dcgm.suppressedErrorCodes`, formatted as uppercase `DCGM_FR_<NAME>` (with optional `:WARN` or `:FAIL` suffixes). Omit `gpu-health-monitor`'s four custom non-DCGM codes (`GPU_FABRIC_RECOVERY_IN_PROGRESS`, `GPU_TEMP_HW_SLOWDOWN_VIOLATION`, `GPU_HW_POWER_BRAKE_VIOLATION`, `GPU_UPTIME_LIMIT_EXCEEDED`), which `nvhv-health-monitor` does not emit and `helm template` rejects. Any `DCGM_FR_*` code outside the dedicated table is published as a numeric catch-all event and is not suppressed. Include `[]` if you disabled default suppression.
3. In `operator-service` mode, optionally deploy `nvhv-health-monitor` alongside `gpu-health-monitor` with `dcgm.enabled: true` and `dcgm.processingStrategy: STORE_ONLY`. Compare published events and `nvhv_health_monitor_dcgm_active_faults` before switching.
4. Stop `gpu-health-monitor` passive watches in a Helm upgrade:
   - **Full switch:** set `global.gpuHealthMonitor.enabled: false` and wait for all `gpu-health-monitor` pods to terminate with `kubectl wait --for=delete pod -l app.kubernetes.io/name=gpu-health-monitor -n nvsentinel`.
   - **Keep field watches (`operator-service` mode only):** set `gpu-health-monitor.dcgmHealthCheck.healthWatchesEnabled: false` and wait for `kubectl rollout status daemonset/gpu-health-monitor-dcgm-4.x -n nvsentinel` to complete before Step 6. Both monitors still publish their own connectivity checks (`GpuDcgmConnectivityFailure` and `NVHVDcgmConnectivityFailure`).
5. [Check for late faults](#check-for-late-faults) from `agent: gpu-health-monitor` for the retired checks (preserve active field-watch and connectivity faults if `gpu-health-monitor` stayed running). For a full switch where you manually cleared `GpuDcgmConnectivityFailure` or `GpuDcgmUnresponsive`, check `/var/run/nvsentinel/statefile.dcgm-state` on the affected node. A saved fault can suppress a new report when you restart `gpu-health-monitor`. With `gpu-health-monitor` stopped, remove only the matching check entry after you verify that all its faults have cleared.
6. Enable DCGM remediation in `nvhv-health-monitor` in the next Helm upgrade. Set `global.nvhvHealthMonitor.enabled: true`, `nvhv-health-monitor.dcgm.enabled: true`, and `nvhv-health-monitor.dcgm.processingStrategy: EXECUTE_REMEDIATION`. Keep `nvhv-health-monitor.processingStrategy: STORE_ONLY`. Wait until pods are ready on all 4.x GPU nodes and publish baselines (`NVHVGpu*Watch` and `NVHVDcgmConnectivityFailure`).
7. Remove retired `gpu-health-monitor` conditions from `Node.status.conditions` in a follow-up Helm upgrade with `nodeConditionCleanup`. For a full switch, append any optional `gpu-health-monitor` conditions that ran on your cluster (`GpuImexWatch`, `GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, `GpuUptimeLimitWatch`, `GpuDcgmUnresponsive`). If `gpu-health-monitor` stayed running with `healthWatchesEnabled: false`, remove `GpuDcgmConnectivityFailure` from the list below and keep active field-watch conditions:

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

After the post-upgrade cleanup job finishes, set `nodeConditionCleanup.enabled: false` and `nodeConditionCleanup.deprecatedConditions: []`. Otherwise, later upgrades or rollbacks delete live conditions.

## Rolling Back to `gpu-health-monitor`

1. Wait for active `nvhv-health-monitor` DCGM faults and outages to clear. If a fault persists, repair the node and verify its health before you continue.
2. Set `nvhv-health-monitor.dcgm.enabled: false` to stop DCGM monitoring without disabling Xid detection. Wait for `kubectl rollout status daemonset/nvhv-health-monitor -n nvsentinel` to complete. If you set `global.nvhvHealthMonitor.enabled: false` instead, wait for `kubectl wait --for=delete pod -l app.kubernetes.io/name=nvhv-health-monitor -n nvsentinel`.
3. [Check for late faults](#check-for-late-faults) from `agent: nvhv-health-monitor` for only the DCGM checks listed below. Preserve Xid faults.
4. Restore `gpu-health-monitor` passive watches in the next Helm upgrade: set `global.gpuHealthMonitor.enabled: true`, `gpu-health-monitor.dcgmHealthCheck.healthWatchesEnabled: true`, and `gpu-health-monitor.processingStrategy: EXECUTE_REMEDIATION`. Wait for `kubectl rollout status daemonset/gpu-health-monitor-dcgm-4.x -n nvsentinel` to finish and publish healthy baselines on all GPU nodes.
5. Remove retired `nvhv-health-monitor` DCGM conditions from `Node.status.conditions` in a follow-up Helm upgrade with `nodeConditionCleanup`:

```yaml
nodeConditionCleanup:
  enabled: true
  deprecatedConditions:
    - NVHVGpuPcieWatch
    - NVHVGpuNvlinkWatch
    - NVHVGpuMemWatch
    - NVHVGpuInforomWatch
    - NVHVGpuThermalWatch
    - NVHVGpuPowerWatch
    - NVHVGpuDriverWatch
    - NVHVGpuAllWatch
    - NVHVGpuDcgmCollectionFailure
    - NVHVDcgmConnectivityFailure
```

After the post-upgrade cleanup job finishes, set `nodeConditionCleanup.enabled: false` and `nodeConditionCleanup.deprecatedConditions: []`.

6. If you cleared a DCGM outage with monitoring off, reset its saved state before you re-enable DCGM. Set `global.nvhvHealthMonitor.enabled: false` and wait for all `nvhv-health-monitor` pods to terminate. In `state.json` under `stateHostPath`, remove only the corresponding `dcgmConnectivity` or `dcgmGpuCollection` records. Preserve the Xid window and other outages. If Xid checks must continue, re-enable `nvhv-health-monitor` with `dcgm.enabled: false`.

## Switching from `syslog-health-monitor` to `nvhv-health-monitor`

Use one monitor for XIDs in a cluster. The umbrella chart enforces it: `helm template`, `install` and `upgrade` fail when `nvhv-health-monitor.xid.enabled` is `true` and `SysLogsXIDError` is in `syslog-health-monitor.enabledChecks`, whatever the processing strategies are.

Before switching, check the [known limitations](../nvhv-health-monitor.md#known-limitations). NVHV is not supported on Kata nodes, and checks no XID on the GPUs that it does not know, such as L40. On a cluster with such nodes, keep `SysLogsXIDError`, and leave XID detection off.

1. Wait for the active `SysLogsXIDError` faults to clear. If a fault persists, repair the node and verify its health before you continue.
2. If the NVHV Health Monitor ran on these nodes before and is now off, first turn it on with `xid.enabled: false`, and wait until the metric `nvhv_health_monitor_unreachable` is `0` on every node. Otherwise, it reads XIDs from the end of its old window and can publish again the XIDs that the syslog health monitor already reported.
3. Switch in one Helm upgrade:

   ```yaml
   nvhv-health-monitor:
     xid:
       enabled: true
       processingStrategy: EXECUTE_REMEDIATION  # to act on XIDs, as the syslog health monitor does

   syslog-health-monitor:
     enabledChecks:  # SysLogsXIDError removed
       - SysLogsSXIDError
       - SysLogsGPUFallenOff
     cancellations: []  # the default rule is for SysLogsXIDError
   ```

   **Note:** The NVHV Health Monitor reads XIDs from the end of its saved XID window, or from its start time when it has none, so it does not replay older XIDs. An XID logged after its last poll before the upgrade, or during the rollout, can be reported by both monitors, or by neither if one monitor stops before the other starts. Switch in a quiet period. `enabledChecks` replaces all the checks of the syslog health monitor, so keep every other check that you enabled, such as `SysLogsNICDriverError` or `SysLogsGPUStopChannelTimeout`. Remove every `cancellations` rule for `SysLogsXIDError`: the syslog health monitor does not start when a rule names a check that is not in `enabledChecks`, and the default has one for XID 162 and 163. Wait for `kubectl rollout status daemonset/syslog-health-monitor-regular -n nvsentinel` and `kubectl rollout status daemonset/nvhv-health-monitor -n nvsentinel` to complete.
4. Verify on a node: an XID gives one `NVHVXIDError` event and no new `SysLogsXIDError` event, and the other checks of the syslog health monitor still publish.
5. [Check for late faults](#check-for-late-faults) from `agent: syslog-health-monitor` and `checkName: SysLogsXIDError` before you remove their conditions in step 6.
6. Remove the retired `SysLogsXIDError` node conditions from `Node.status.conditions` in a follow-up Helm upgrade with `nodeConditionCleanup`:

   ```yaml
   nodeConditionCleanup:
     enabled: true
     deprecatedConditions:
       - SysLogsXIDError
   ```

   After the post-upgrade cleanup job finishes, set `nodeConditionCleanup.enabled: false` and `nodeConditionCleanup.deprecatedConditions: []`. Otherwise, later upgrades or rollbacks delete live conditions.

## Rolling Back to `syslog-health-monitor`

1. Wait for the active `NVHVXIDError` faults to clear. If a fault persists, repair the node and verify its health before you continue. With XID detection off, the monitor sends no healthy event for a fault that is still open, not even after a reboot.
2. Remove the saved XID cursor of the syslog health monitor. Otherwise, it publishes again every XID that the NVHV Health Monitor handled meanwhile. The cursor is the `SysLogsXIDError` entry of `check_last_cursors` in `/var/run/nvsentinel/syslog_monitor/state.json` on each host. The monitor rewrites this file while it runs, so stop it first:

   1. Stop the syslog health monitor on all nodes with a node selector that no node matches, and wait for its pods to terminate:

      ```bash
      kubectl patch daemonset syslog-health-monitor-regular -n nvsentinel \
        -p '{"spec":{"template":{"spec":{"nodeSelector":{"nvsentinel-paused":"true"}}}}}'
      kubectl wait --for=delete pod -l app.kubernetes.io/name=syslog-health-monitor -n nvsentinel --timeout=5m
      ```

   2. On each node, remove only the `SysLogsXIDError` cursor, and keep the cursors of the other checks. For example, with a debug pod whose image has `sh` and `jq`:

      ```bash
      kubectl debug node/<node> -n nvsentinel --profile=sysadmin --image=<image-with-sh-and-jq> -- \
        sh -c 'f=/host/run/nvsentinel/syslog_monitor/state.json; jq "del(.check_last_cursors.SysLogsXIDError)" "$f" > "$f.tmp" && mv "$f.tmp" "$f"'
      ```

      Check the logs of each debug pod for errors, then delete the debug pods. A node without the file needs no change.

   3. Remove the node selector. The syslog health monitor starts again with the checks that stayed:

      ```bash
      kubectl patch daemonset syslog-health-monitor-regular -n nvsentinel --type=json \
        -p '[{"op":"remove","path":"/spec/template/spec/nodeSelector/nvsentinel-paused"}]'
      ```

3. In one Helm upgrade, set `nvhv-health-monitor.xid.enabled: false`, add `SysLogsXIDError` back to `syslog-health-monitor.enabledChecks`, together with the checks that stayed, and remove the `cancellations: []` override, so that the default rule for `SysLogsXIDError` applies again. Wait for both rollouts. The NVHV Health Monitor keeps moving its XID window with XID detection off, so a later switch publishes no old XID. An XID logged during the rollout can be missed, so roll back in a quiet period.

   ```yaml
   nvhv-health-monitor:
     xid:
       enabled: false

   syslog-health-monitor:
     enabledChecks:
       - SysLogsXIDError
       - SysLogsSXIDError
       - SysLogsGPUFallenOff
   ```

4. Verify on a node: an XID gives one `SysLogsXIDError` event and no new `NVHVXIDError` event.
5. [Check for late faults](#check-for-late-faults) from `agent: nvhv-health-monitor` and `checkName: NVHVXIDError`, for the XID check only. Preserve any DCGM faults.
6. Remove the retired `NVHVXIDError` node condition in a follow-up Helm upgrade with `nodeConditionCleanup`, and turn it off afterwards as in the switch:

   ```yaml
   nodeConditionCleanup:
     enabled: true
     deprecatedConditions:
       - NVHVXIDError
   ```
