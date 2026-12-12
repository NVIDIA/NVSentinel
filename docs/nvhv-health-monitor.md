# NVHV Health Monitor

## Overview

The NVHV Health Monitor publishes the results of [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as NVSentinel health events. NVHV runs node health checks, such as Xid detection and passive DCGM GPU health watches, and returns one verdict for the node. Each result in the verdict carries a severity and remediation actions.

The monitor runs NVHV as a sidecar in its own pod, one pod on each GPU node. Every poll interval, the monitor calls NVHV for a verdict. It converts changes in the verdict into health events and publishes them to Platform Connectors.

The module is disabled by default. When you enable it, top-level events use `STORE_ONLY` by default. DCGM passive health watches are opt-in through `nvhv-health-monitor.dcgm.enabled` and have their own `dcgm.processingStrategy` Helm value with full recovery support.

## How It Works

```mermaid
flowchart LR
  subgraph POD["GPU node: one pod, two containers"]
    MON["NVHV Health Monitor"]
    NVHV["NVHV sidecar<br/>(loopback only)"]
    MON -- "gRPC Evaluate, every poll" --> NVHV
  end
  MON -- "health events" --> PC["Platform Connectors"]
```

1. **Poll.** Every poll interval (default 15 seconds), the monitor calls the `Evaluate` API of NVHV on loopback and receives one verdict for the node. The chart starts NVHV with `--cadence=CONTINUOUS`, so the verdict holds only NVHV's continuous checks.
2. **Read the Xid window.** Each request asks NVHV to read the Xid lines of the host journal since the end of the last delivered window. The window moves forward only after the Xid checks run and Platform Connectors accepts or permanently rejects the poll's health events. The monitor saves the window position in the state file so restarts continue from it.
3. **Evaluate passive DCGM watches (opt-in).** When `dcgm.enabled` is `true`, NVHV watches seven passive GPU DCGM health systems (`PCIe`, `NVLink`, `Memory`, `InfoROM`, `Thermal`, `Power`, and `Driver`) plus per-category catch-alls. The monitor applies code suppression and `dcgm.actionOverrides`, tracks active faults per GPU and watch, emits first-poll healthy baselines, and sends per-code or watch-wide healthy events when faults clear.
4. **Publish non-DCGM faults.** Non-DCGM checks publish unhealthy events when a fault is new or when its severity or recommended action changes. A `PASS` forgets the fault without sending a healthy event.
5. **Report outages.** If NVHV does not answer for longer than `unreachableThreshold`, the monitor sends `NVHVUnreachable`. If DCGM collection fails for longer than `collectionFailureThreshold`, the monitor sends `NVHVDcgmConnectivityFailure` (whole-DCGM outage) or `NVHVGpuDcgmCollectionFailure` (single-GPU outage). Non-DCGM collection failures raise `NVHV<KIND>CollectionFailure`. All outage checks emit healthy events when they clear.

The monitor publishes the non-DCGM faults, DCGM watch events, and DCGM outage events of one poll in one batch, with unhealthy events before healthy events. It commits their fault and DCGM outage state only after Platform Connectors accepts or permanently rejects the batch. If publishing fails with a retryable error, the next poll recomputes those events against the previous state. `NVHVUnreachable` and non-DCGM `NVHV<KIND>CollectionFailure` outages publish separately and commit when accepted or permanently rejected.

## Health Events

### Faults

#### DCGM Health Watches (`dcgm.enabled: true`)

| Field | Value |
| --- | --- |
| `agent` | `nvhv-health-monitor` |
| `componentClass` | `GPU` |
| `checkName` | `NVHVGpuPcieWatch`, `NVHVGpuNvlinkWatch`, `NVHVGpuMemWatch`, `NVHVGpuInforomWatch`, `NVHVGpuThermalWatch`, `NVHVGpuPowerWatch`, `NVHVGpuDriverWatch`, or `NVHVGpuAllWatch` |
| `isFatal` | `true` when `recommendedAction` is not `NONE`; `false` on `NONE` and healthy events |
| `isHealthy` | `false` for faults; `true` for first-poll baselines, per-code recoveries, and watch-wide recoveries |
| `errorCode` | `["DCGM_FR_<NAME>"]` (or `["<number>"]` for unnamed catch-all codes) on faults; `["<cleared_code>"]` when sibling codes remain active; `[]` on baselines and watch-wide recoveries |
| `entitiesImpacted` | `[{PCI, <normalized-pci>}, {GPU_UUID, GPU-<uuid>}]` (`PCI` omitted if empty) |
| `recommendedAction` | For dedicated watches: DCGM `WARNING` defaults to `NONE`, and DCGM `CRITICAL` uses NVHV's first step (`reset_gpu` to `COMPONENT_RESET`, `restart_os` to `RESTART_VM`, `monitor` to `NONE`, others to `CONTACT_SUPPORT`). For catch-alls (`dcgm_health_unknown_*`): `WARN` maps to `NONE` and `FAIL` fails closed to `CONTACT_SUPPORT` (`isFatal: true`). `dcgm.actionOverrides` overrides known `DCGM_FR_<NAME>` codes (unnamed numeric codes cannot be overridden or suppressed). `COMPONENT_RESET` falls back to `RESTART_VM` without `GPU_UUID`; healthy events use `NONE` |
| `processingStrategy` | `dcgm.processingStrategy`, or `processingStrategy` when unset |
| `metadata.chassis_serial` | From `gpu_metadata.json` when present |

An active fatal DCGM fault does not downgrade to `WARNING` until NVHV reports `PASS`. When a `WARNING` escalates to `CRITICAL` or changes action, the monitor publishes the updated fault event.

#### Non-DCGM Checks

| Field | Value |
| --- | --- |
| `agent` | `nvhv-health-monitor` |
| `checkName` | `NVHV` followed by the check ID of NVHV in PascalCase, for example `gpu_xid_48` to `NVHVGpuXid48` |
| `componentClass` | The category of the check in upper case, for example `XID` or `GPU` |
| `isFatal` | `true` for `CRITICAL`; `false` for `WARNING` and `INFO` |
| `isHealthy` | `false` |
| `errorCode` | `["<check ID>"]` |
| `message` | The messages of the result, joined with `; ` |
| `recommendedAction` | From the first remediation action of the result: `reset_gpu` to `COMPONENT_RESET`, `restart_os` to `RESTART_VM`, any other action to `CONTACT_SUPPORT`. `NONE` when the operational state is `monitor` or the result has no action |
| `entitiesImpacted` | The GPU UUIDs in the affected entities of the result (`GPU_UUID`), and every PCI address among its observed values (`PCI`) |
| `processingStrategy` | The Helm value `processingStrategy` (default `STORE_ONLY`) |

Non-DCGM faults get no healthy event. When a non-DCGM check passes again, the monitor forgets the fault. Use `STORE_ONLY` for top-level `processingStrategy` and set `dcgm.processingStrategy` separately to remediate DCGM faults.

### Outage Events

| Check name | Component class | Raised when | Cleared when |
| --- | --- | --- | --- |
| `NVHVUnreachable` | `Node` | Calls to NVHV fail for longer than `unreachableThreshold` (default 5 minutes), including an incompatible verdict schema | NVHV answers again |
| `NVHVDcgmConnectivityFailure` | `GPU` | With `dcgm.enabled: true`, `nv-hostengine` is unreachable, stuck, or evaluates zero `dcgm_health_*` checks (excluding unsupported-architecture skips) for longer than `collectionFailureThreshold` (default 5 minutes). `errorCode` is `["DCGM_CONNECTIVITY_ERROR"]` | DCGM responds with evaluated per-GPU verdicts. First clean poll after startup also emits a healthy baseline |
| `NVHVGpuDcgmCollectionFailure` | `GPU` | With `dcgm.enabled: true`, one GPU fails DCGM collection (such as `DCGM_ST_GPU_IS_LOST`) for longer than `collectionFailureThreshold` (default 5 minutes). Carries `{PCI, GPU_UUID}` and `errorCode: ["DCGM_GPU_COLLECTION_ERROR"]` | That GPU collects cleanly again |
| `NVHV<KIND>CollectionFailure`, for example `NVHVXIDCollectionFailure` | `Node` | At least one non-DCGM check of a category fails to collect for longer than `collectionFailureThreshold` (default 5 minutes) while NVHV answers | No non-DCGM check of that category fails to collect and at least one check of that category evaluates |

Outage faults carry `isFatal: true`, `isHealthy: false`, and `recommendedAction: CONTACT_SUPPORT`. Healthy outage events carry the same check name with `isHealthy: true`, `isFatal: false`, `recommendedAction: NONE`, and empty `errorCode`.

The monitor saves raised outages and the raising processing strategies of DCGM outages (`NVHVDcgmConnectivityFailure` and `NVHVGpuDcgmCollectionFailure`) in the state file on the host. Thus, a restarted monitor clears DCGM outages under the strategy that raised them and promotes a continuing `STORE_ONLY` DCGM outage to `EXECUTE_REMEDIATION` on cutover. `NVHVUnreachable` and `NVHV<KIND>CollectionFailure` clear under the current top-level `processingStrategy`.

## Configuration

Enable the module, set the NVHV image, and optionally enable DCGM watches:

```yaml
global:
  nvhvHealthMonitor:
    enabled: true

nvhv-health-monitor:
  nvhv:
    image:
      repository: registry.example.com/health-validation
      tag: v0.5.0
  dcgm:
    enabled: true
    processingStrategy: STORE_ONLY
```

NVSentinel does not publish an NVHV image. The chart fails to render until you set `nvhv.image.repository` and `nvhv.image.tag`. For every option, see [Configuration](./configuration/nvhv-health-monitor.md).

Before you enable the module, read [Known Limitations](#known-limitations).

## Prerequisites

- An NVHV image that you build from NVHV and that runs `health-validation serve`. For DCGM support (`dcgm.enabled: true`), build from an NVHV release that includes `dcgm_health_*` checks. Neither NVSentinel nor NVHV publishes this image. Add these components on top of NVHV's base build:
  - `journalctl` from systemd 236 or later, built on a base OS compatible with your nodes' journal files.
  - The DCGM 4 client library (`libdcgm.so.4`) when `dcgm.enabled` is `true`. NVHV loads `libdcgm.so.4` dynamically, so package it from the same DCGM release as the cluster's `nv-hostengine` where practical. See [NVIDIA DCGM `nv-hostengine` documentation](https://docs.nvidia.com/datacenter/dcgm/latest/reference/command-line-reference/nv-hostengine.html). `DRIVER` watches require `nv-hostengine` 4.5.0 or later.
- GPU access for NVHV through NVML:
  - The NVIDIA container runtime (`runtimeClassName: nvidia`, default), or
  - The NVIDIA DRA driver (`global.gpuDraEnabled: true`), with namespace label `resource.kubernetes.io/admin-access=true`.
- A reachable DCGM 4.x `nv-hostengine` when `dcgm.enabled` is `true` (`operator-service` with `global.dcgm.enabled: true`, or `external-hostengine`).
- Permission to run the NVHV container as root without capabilities and to mount the host journal directories and `/etc/machine-id` read-only into it.

## Known Limitations

- **DCGM watches require a remote or external `nv-hostengine`.** NVHV connects to a running `nv-hostengine` and does not support `global.dcgm.mode: embedded-mode`. When `dcgm.enabled` is `false`, the chart disables NVHV's unrelated continuous DCGM metric checks (`gpu_average_power_draw`, `gpu_performance_state`, `nvlink_fabric`) and omits `HV_DCGM_ADDRESS`, `hostNetwork`, and `dcgm.version` node selection so non-DCGM deployments work in every `global.dcgm.mode`.
- **Supported GPU architectures.** NVHV evaluates `dcgm_health_*` checks on `A100`, `H100`, `H200`, `B200`, `B300`, `GB200`, `GB300`, and `VR` GPUs. On other GPU models, NVHV skips `dcgm_health_*` with `SIGNAL_UNAVAILABLE_ARCHITECTURE`. The monitor logs a warning, emits no healthy baselines, and does not raise `NVHVDcgmConnectivityFailure`.
- **Feature boundary with `gpu-health-monitor`.** `nvhv-health-monitor` covers the seven passive GPU DCGM health watches (`PCIe`, `NVLink`, `Memory`, `InfoROM`, `Thermal`, `Power`, `Driver`) plus catch-alls. Clusters that rely on `gpu-health-monitor`-only features (`GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, `GpuUptimeLimitWatch`, NVSwitch watches, `imexMonitoringEnabled`, `suppressNvlinkDownOnUnbridgedPcie`, or unsupported GPU models) must keep `gpu-health-monitor`.
- **Non-DCGM faults get no healthy event.** Unlike DCGM watch events, non-DCGM faults only forget state on `PASS` and do not emit healthy events. Keep top-level `processingStrategy: STORE_ONLY` unless another process uncordons nodes; see [Cancelling Break-Fix Workflows](./cancelling-breakfix.md).

## Key Features

### Faults Point to the GPU

DCGM watch faults and `NVHVGpuDcgmCollectionFailure` name the affected GPU by its normalized PCI address (`PCI`) and UUID (`GPU_UUID`) from DCGM.

### Stateful DCGM Recovery and Overrides

DCGM watches support per-code recovery when sibling codes remain active, watch-wide recovery when all codes clear, severity-scoped code suppression (`dcgm.suppressedErrorCodes`), and bidirectional action overrides (`dcgm.actionOverrides`).

### No Missed Xids Across Restarts

After a monitor restart or upgrade, the monitor continues from the saved Xid window position in its state file.

### Outages Are Visible

If NVHV stops answering, DCGM becomes unreachable or stuck, or a single GPU persistently fails DCGM collection, the monitor publishes a thresholded outage event and clears it when collection recovers. Short restarts below the configured threshold raise no outage event.

## Fault Quarantine Ruleset

The Fault Quarantine chart includes the `NVHV health monitor fatal error ruleset`. It matches `event.agent == 'nvhv-health-monitor' && event.isFatal == true`, skips nodes opted out of NVSentinel management, and cordons the node. The ruleset acts only on health events with `EXECUTE_REMEDIATION`.

## Further Reading

- [NVHV Health Monitor Configuration](./configuration/nvhv-health-monitor.md) for all Helm values, guards, and switch/rollback steps.
- [Fault Quarantine](./fault-quarantine.md) for how rulesets act on fatal health events.
- [Metrics](./METRICS.md#nvhv-health-monitor) for the Prometheus metrics of the monitor.
