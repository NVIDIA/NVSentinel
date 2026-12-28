# NVHV Health Monitor

## Overview

The NVHV Health Monitor publishes the results of [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as NVSentinel health events. NVHV runs node health checks, such as Xid detection and passive DCGM GPU health watches, and returns one verdict for the node. Each result in the verdict carries a severity and remediation actions.

The monitor runs NVHV as a sidecar in its own pod, one pod on each GPU node. Every poll interval, the monitor calls NVHV for a verdict. It converts changes in the verdict into health events and publishes them to Platform Connectors.

The module, Xid detection and passive DCGM watches are off by default. You can enable Xid detection and DCGM watches independently, and both use `STORE_ONLY` by default. When you turn on Xid detection, the monitor publishes Xid errors as `NVHVXIDError` health events and clears them when the GPU recovers, so you can disable the Xid check of the [Syslog Health Monitor](./syslog-health-monitor.md) (see [Moving from the Syslog Health Monitor](#moving-from-the-syslog-health-monitor)).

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

1. **Poll.** Every poll interval (default 15 seconds), the monitor calls the `Evaluate` API of NVHV on loopback and gets one verdict for the node. The chart starts NVHV with `--cadence=CONTINUOUS`, so the verdict holds only NVHV's continuous checks, the checks meant for a node in normal operation.
2. **Read the Xid window.** Each request asks NVHV to read the Xid lines of the host journal since the end of the last window that the monitor read. The window moves forward only after the Xid checks ran and the health events of the poll were delivered or rejected for good. The position is saved in the state file, so a restarted monitor continues from it. The monitor advances the window even when Xid detection is off, and publishes Xid health events only when `xid.enabled` is `true` ([Xid Detection](#xid-detection)).
3. **Evaluate passive DCGM watches.** With `dcgm.enabled: true`, NVHV checks PCIe, NVLink, Memory, InfoROM, Thermal, Power and Driver, and the monitor tracks faults and recoveries per GPU and watch ([DCGM Health Watches](#dcgm-health-watches-dcgmenabled-true)).
4. **Report other faults.** For checks other than Xid and DCGM, a result whose severity is `CRITICAL`, `WARNING` or `INFO` is a fault. The monitor publishes a fault when it is new, or when its severity or recommended action changes. A `PASS` ends the in-memory record without sending a healthy event.
5. **Report outages.** If NVHV does not answer for longer than `unreachableThreshold`, the monitor sends `NVHVUnreachable`. DCGM connectivity outages and GPU collection failures use separate checks with `collectionFailureThreshold` (default 5 minutes). Non-DCGM collection failures raise `NVHV<KIND>CollectionFailure`, and unreadable GPU reset lines raise `NVHVGPUResetUnreadable` ([Outage Events](#outage-events)).

The monitor sends DCGM health events and other non-Xid faults in one batch, with faults before recoveries. It sends Xid health events, `NVHVUnreachable`, `NVHVGPUResetUnreadable` and `NVHV<KIND>CollectionFailure` separately. The monitor updates its record of reported faults only after Platform Connectors accepts or permanently rejects the batch. If publication fails with a retryable error, the next poll recomputes the health events. DCGM outage timers still start and reset with the observed results.

## Health Events

### Faults

#### DCGM Health Watches (`dcgm.enabled: true`)

| Field | Value |
| --- | --- |
| `agent` | `nvhv-health-monitor` |
| `componentClass` | `GPU` |
| `checkName` | `NVHVGpuPcieWatch`, `NVHVGpuNvlinkWatch`, `NVHVGpuMemWatch`, `NVHVGpuInforomWatch`, `NVHVGpuThermalWatch`, `NVHVGpuPowerWatch`, `NVHVGpuDriverWatch`, or `NVHVGpuAllWatch` |
| `isFatal` | `true` when `recommendedAction` is not `NONE`; `false` on `NONE` and healthy events |
| `isHealthy` | `false` for faults; `true` for initial baselines (after watch warm-up), per-code recoveries, and watch-wide recoveries |
| `errorCode` | `["DCGM_FR_<NAME>"]` (or `["<number>"]` for catch-all checks) on faults; `["<cleared_code>"]` when sibling codes remain active; `[]` on baselines and watch-wide recoveries |
| `entitiesImpacted` | `[{PCI, <normalized-pci>}, {GPU_UUID, GPU-<uuid>}]` (each omitted when absent) |
| `recommendedAction` | Dedicated checks default to `NONE` for `WARNING` and the first NVHV action for `CRITICAL`. Catch-all checks always report numeric codes as `NONE` for both `WARN` and `FAIL`. Dedicated checks honor `dcgm.actionOverrides`. Healthy events use `NONE`. |
| `processingStrategy` | `dcgm.processingStrategy`, or `processingStrategy` when unset |
| `metadata.chassis_serial` | From `gpu_metadata.json` when present |

The monitor maps `reset_gpu` to `COMPONENT_RESET`, `restart_os` to `RESTART_VM`, and `monitor` or no action to `NONE`. Other actions map to `CONTACT_SUPPORT`. Only a watch fault with `COMPONENT_RESET` falls back to `RESTART_VM` without `GPU_UUID`.

The monitor uses the original DCGM severity for [suppression and action overrides](./configuration/nvhv-health-monitor.md#dcgm-configuration). Suppressed incidents count as absent. An unsuppressed `WARN` does not clear an active fatal `FAIL` for the same code. When a code escalates from `WARN` to `FAIL` or its action changes, the monitor publishes the updated health event.

On the first complete poll after startup or restart, a watch with no active fatal fault emits one watch-wide healthy baseline (`errorCode: []`). A watch with an active fatal fault emits its active faults first, then one per-code healthy event (`errorCode: ["DCGM_FR_<NAME>"]`) for each passing or suppressed dedicated check so cleared sibling codes do not stay stale on node conditions.

##### Dedicated DCGM Watch Codes

NVHV defines dedicated `dcgm_health_*` checks for these 29 `DCGM_FR_*` codes across the seven watches. Any other passive watch code — except the Xid-only codes `DCGM_FR_XID_ERROR`, `DCGM_FR_FALLEN_OFF_BUS`, `DCGM_FR_CONTAINED_ERROR`, and `DCGM_FR_UNCONTAINED_ERROR` (see [Xid Detection](#xid-detection) and [Syslog Health Monitor](./syslog-health-monitor.md)) — is emitted by `dcgm_health_unknown_{gpu,nvlink,pcie}` (`NVHVGpuAllWatch`, `NVHVGpuNvlinkWatch`, or `NVHVGpuPcieWatch`) as a decimal number (`["<number>"]`) with `recommendedAction: NONE`.

| Check name | Dedicated `DCGM_FR_*` codes |
| --- | --- |
| `NVHVGpuPcieWatch` | `DCGM_FR_PCI_REPLAY_RATE` |
| `NVHVGpuNvlinkWatch` | `DCGM_FR_NVLINK_ERROR_THRESHOLD`, `DCGM_FR_NVLINK_DOWN`, `DCGM_FR_NVLINK_CRC_ERROR_THRESHOLD`, `DCGM_FR_NVLINK_ERROR_CRITICAL`, `DCGM_FR_NVLINK_EFFECTIVE_BER_THRESHOLD`, `DCGM_FR_NVLINK_SYMBOL_BER_THRESHOLD` |
| `NVHVGpuMemWatch` | `DCGM_FR_VOLATILE_DBE_DETECTED`, `DCGM_FR_VOLATILE_SBE_DETECTED`, `DCGM_FR_PENDING_PAGE_RETIREMENTS`, `DCGM_FR_RETIRED_PAGES_LIMIT`, `DCGM_FR_RETIRED_PAGES_DBE_LIMIT`, `DCGM_FR_ROW_REMAP_FAILURE`, `DCGM_FR_DBE_PENDING_PAGE_RETIREMENTS`, `DCGM_FR_UNCORRECTABLE_ROW_REMAP`, `DCGM_FR_PENDING_ROW_REMAP`, `DCGM_FR_SRAM_THRESHOLD`, `DCGM_FR_UNCORRECTABLE_ROW_REMAP_LIMIT` |
| `NVHVGpuInforomWatch` | `DCGM_FR_CORRUPT_INFOROM` |
| `NVHVGpuThermalWatch` | `DCGM_FR_CLOCKS_EVENT_THERMAL` (alias `DCGM_FR_CLOCK_THROTTLE_THERMAL`), `DCGM_FR_THERMAL_VIOLATIONS`, `DCGM_FR_TEMP_VIOLATION` |
| `NVHVGpuPowerWatch` | `DCGM_FR_POWER_UNREADABLE`, `DCGM_FR_CLOCKS_EVENT_POWER` (alias `DCGM_FR_CLOCK_THROTTLE_POWER`) |
| `NVHVGpuDriverWatch` | `DCGM_FR_GPU_RECOVERY_RESET`, `DCGM_FR_GPU_RECOVERY_REBOOT`, `DCGM_FR_GPU_RECOVERY_DRAIN_P2P`, `DCGM_FR_GPU_RECOVERY_DRAIN_RESET`, `DCGM_FR_GPU_RECOVERY_IMEX_DOMAIN` |

#### Other Checks (Except Xid and DCGM)

For Xid faults, see [Xid Health Events](#xid-health-events).

| Field | Value |
| --- | --- |
| `agent` | `nvhv-health-monitor` |
| `checkName` | `NVHV` followed by the check ID in PascalCase, for example `pcie_link_width` → `NVHVPcieLinkWidth` |
| `componentClass` | The category of the check in upper case, for example `PCIE` or `GPU` |
| `isFatal` | `true` for `CRITICAL`; `false` for `WARNING` and `INFO` |
| `isHealthy` | `false` |
| `errorCode` | `["<check ID>"]` |
| `message` | The messages of the result, joined with `;` |
| `recommendedAction` | From the first remediation action of the result: `reset_gpu` → `COMPONENT_RESET`, `restart_os` → `RESTART_VM`, any other action → `CONTACT_SUPPORT`. `NONE` when the operational state is `monitor` or the result has no action |
| `entitiesImpacted` | The GPU UUIDs in the affected entities of the result (`GPU_UUID`), and every PCI address among its observed values (`PCI`) |
| `processingStrategy` | The Helm value `processingStrategy` (default `STORE_ONLY`) |

These faults get no healthy event. When a check passes again, the monitor only forgets the fault. Thus, use `EXECUTE_REMEDIATION` at the top level only if something else clears the node conditions and cordons that these health events cause.

### Outage Events

| Check name | Component class | Raised when | Cleared when |
| --- | --- | --- | --- |
| `NVHVUnreachable` | `Node` | Calls to NVHV fail for longer than `unreachableThreshold` (default 5 minutes), including an incompatible verdict schema | NVHV answers again |
| `NVHVDcgmConnectivityFailure` | `GPU` | DCGM stays busy, returns no GPU results, or returns a source error with no identified GPU results for `collectionFailureThreshold`. Unsupported architecture (`SIGNAL_UNAVAILABLE_ARCHITECTURE`) and all-disabled (`CHECK_DISABLED`) skips do not count. Error code: `DCGM_CONNECTIVITY_ERROR` | DCGM responds with GPU results, or once `NVHVGpuDcgmCollectionFailure` replaces the outage |
| `NVHVGpuDcgmCollectionFailure` | `GPU` | A GPU reports `UNKNOWN` for `collectionFailureThreshold`, including a truncated reply. Identifies the GPU by `GPU_UUID` (plus normalized `PCI` when available), or uses empty entities when NVHV cannot identify the GPU. Error code: `DCGM_GPU_COLLECTION_ERROR` | Collection succeeds for the affected GPU, a [new GPU that replaced it](#moved-and-replaced-gpus) evaluates, or an entity-less recovery clears all collection failures (see below) |
| `NVHV<KIND>CollectionFailure`, for example `NVHVXIDCollectionFailure` | `Node` | At least one non-DCGM check of a category fails to collect for longer than `collectionFailureThreshold` (default 5 minutes) while NVHV answers | No non-DCGM check of that category fails to collect, and at least one check evaluates or its checks are disabled in NVHV configuration |
| `NVHVGPUResetUnreadable` | `Node` | Only with Xid detection on: the monitor cannot read the GPU reset lines from the host journal for longer than `collectionFailureThreshold` | The monitor reads the GPU reset lines again |

Outage faults carry `isFatal: true`, `isHealthy: false`, and `recommendedAction: CONTACT_SUPPORT`. Healthy outage events carry the same check name with `isHealthy: true`, `isFatal: false`, `recommendedAction: NONE`, empty `errorCode`, and the original fault's entities. Non-DCGM outage events use the top-level `processingStrategy`; DCGM outage events use `dcgm.processingStrategy` (or `processingStrategy` when unset).

DCGM connectivity recovery does not clear GPU collection failures. A non-skipped `UNKNOWN` result on a GPU holds watch recovery only in its NVHV category (`gpu`, `nvlink`, or `pcie`), so other GPUs and categories recover independently. An unowned DCGM source error holds watch baselines, watch recoveries and collection recoveries in its NVHV category (restored outages from `state.json` hold on any source error). On DCGM hostengines older than 4.7, the monitor filters idle DRA non-GPU `DCGM_FR_IMEX_UNHEALTHY` source errors under `DCGM_HEALTH_WATCH_NVLINK` and counts them in `nvhv_health_monitor_dcgm_suppressed_incidents_total` (`error_code="DCGM_FR_IMEX_UNHEALTHY"`), holding recovery if any other unowned NVLink error is present.

Collection succeeds for a GPU when a poll includes an evaluated, non-skipped result (not `INFO` warm-up) for that GPU, none of its checks reports `UNKNOWN`, and no blocking source error applies.

Without a GPU UUID, the monitor holds all GPU watch recoveries. An unidentified collection failure, such as an `UNKNOWN` result, raises one `NVHVGpuDcgmCollectionFailure` without entities. Its entity-less recovery clears every collection failure for this check and is sent only when one poll has no blocking source error, no unidentified GPU, no GPU collection failure, at least one evaluated GPU (not skipped or `INFO` warm-up), and no remaining raised per-GPU collection failure. This confirms collection rather than physical GPU inventory, so a GPU that disappears before NVHV identifies it does not block recovery.

Only active `EXECUTE_REMEDIATION` DCGM outages persist across monitor restarts. Each DCGM fault and recovery uses the configured DCGM strategy. In [Kubernetes mode](./kubernetes-mode.md#metadata-keys), `forcePublish` lets the connector record a persistent watch fault again after a restart.

### Moved and Replaced GPUs

With `dcgm.enabled: true`, the monitor keeps an inventory of the GPUs it saw in its state file, so that the inventory survives a reboot. The inventory maps each GPU UUID to its PCI address.

After a reboot, a GPU can come back at another PCI address, or a new GPU can replace it in the same slot. The faults of the old GPU name entities that the monitor no longer reports, so its normal healthy events do not clear them. On the first poll after a start in which NVHV gives the UUID and PCI address of every GPU, the monitor compares the inventory with the GPUs it sees. For each GPU that moved or that a new GPU replaced, it sends:

- a healthy event for each `NVHVGpu*Watch` check, with the old `PCI` and `GPU_UUID`. The monitor sends it only after that check has a complete result for the GPU that is there now, and after the faults of that GPU. Until then it keeps the healthy event in the state file, so that a restart does not lose it.
- a healthy `NVHVGpuDcgmCollectionFailure` event for a replaced GPU with a raised collection failure, once the new GPU evaluates without a collection failure.

A GPU that is missing, with no new GPU in its slot, gets nothing, so its fault stays until a new GPU takes its slot or an operator clears it. The monitor saves the new inventory only after the platform connector accepts the health events of that poll. On the first start, the monitor has no inventory, so it cannot detect a GPU that was replaced before that start.

If the monitor cannot read its state file, it starts without it and does not overwrite it, because the file can still hold healthy events that were not sent. A file that is not valid JSON is replaced.

## Xid Detection

Turn it on with `xid.enabled: true` (see [Xid Detection](./configuration/nvhv-health-monitor.md#xid-detection) in the configuration). The monitor then publishes NVHV's Xid results as `NVHVXIDError` health events. An Xid is an event, not a state: the driver logs the line once, and nothing later says that the GPU is fine again. Thus, an Xid fault stays until the GPU is reset, the node reboots or Xid 154 goes back to None ([Recovery](#recovery)). A check that passes again clears nothing.

With Xid detection off (the default), the monitor drops every Xid result: it publishes no Xid fault and no `NVHVXIDCollectionFailure`. It still moves its Xid window on every poll that NVHV answers. Thus, when you turn Xid detection on later, the monitor publishes only the Xids logged since the last poll that NVHV answered.

### How Xids Are Read

- **One window per poll.** Every poll, NVHV reads the Xid lines logged since the end of the last window. Windows do not overlap, except that a window whose health events were not all delivered is read again as part of the next one. The same Xid logged again in a later window is a new health event.
- **Windows of at most 30 minutes.** After a long outage, the monitor reads the backlog oldest first, 30 minutes per poll. With Xid detection off, it skips a backlog older than 30 minutes, because it drops the Xid results anyway.
- **Identical lines are grouped.** NVHV groups identical lines of one window into one event. Thus, 50 identical lines in one window give one health event.
- **Line order is kept.** The monitor publishes the health events of one window in the order of their lines.
- **Successful GPU resets split the window.** The monitor reads the GPU reset lines itself, and splits the window at each successful reset. Thus, the Xids logged before a reset go out before its healthy event, and the Xids logged after it go out after its healthy event. A failed reset is sent before the monitor calls NVHV ([Recovery](#recovery)).

### Xid Health Events

| Field                     | Value                                                                                                                                                                                         |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `agent`                   | `nvhv-health-monitor`                                                                                                                                                                         |
| `checkName`               | `NVHVXIDError`, for every Xid. Thus, one node condition holds every Xid fault of the node                                                                                                     |
| `componentClass`          | `GPU`                                                                                                                                                                                         |
| `errorCode`               | The Xid code, for example `79`. For Xid 144–150, the code and the NVLink sub-component, for example `149.NETIR_LINK_EVT`. `GPU_RESET_FAILURE` for a failed GPU reset. Empty on healthy events |
| `message`                 | The `NVRM: Xid` line                                                                                                                                                                          |
| `entitiesImpacted`        | The PCI address (`PCI`) and the GPU UUID (`GPU_UUID`). `GPC`, `TPC` and `SM` too for Xid 13                                                                                                   |
| `isFatal`                 | `true` for `CRITICAL`; `false` for `WARNING` and for healthy events                                                                                                                           |
| `recommendedAction`       | See below                                                                                                                                                                                     |
| `processingStrategy`      | The Helm value `xid.processingStrategy`, or `processingStrategy` when it is unset                                                                                                             |
| `metadata.chassis_serial` | The chassis serial from the GPU metadata file                                                                                                                                                 |

When NVHV does not name the GPU, the monitor looks up its UUID by PCI address in the GPU metadata file that the [Metadata Collector](./metadata-collector.md) writes.

Each Xid result becomes health events by its severity:

- **`CRITICAL`:** one fatal health event per distinct line. The action comes from the first remediation step of NVHV:
  - `reset_gpu` → `COMPONENT_RESET`. If the GPU is not in the GPU metadata file, `RESTART_VM` instead, because a GPU reset could not clear the fault.
  - `restart_os` → `RESTART_VM`.
  - any other step → `CONTACT_SUPPORT`.
- **`WARNING`:** one non-fatal health event per distinct line, with `NONE`. NVSentinel records it, and does not act on it.
- **`INFO`, `PASS` or skipped:** nothing. A `PASS` only means that the window has no new line.
- **Xid 154:** one health event per line, by the recovery action of the line, whatever the severity of the result ([Recovery](#recovery)).
- **NVLink (Xid 144–150):** NVHV resolves each line through NVIDIA's Xid 144–150 decode table. Its events do not say which line resolved to the action, so every line of a `CRITICAL` result gives a fatal health event. NVHV also reports each NVLink line in a check of its sub-code (for example `gpu_xid_149_25`), where one exists. That check gives a second, fatal health event for the line only when it reports `CRITICAL`. An `INFO` sub-code check, for example `gpu_xid_149_26`, gives none.

### Recovery

| Trigger | Health event |
|---------|--------------|
| A GPU reset by NVSentinel's GPU reset job, which succeeded | Healthy for the GPU (`PCI` and `GPU_UUID`): clears the Xid faults of the GPU that name both. The GPU must be in the GPU metadata file; otherwise, the monitor sends nothing, and the GPU's faults stay until a reboot or Xid 154 back to None |
| A GPU reset that failed | A fatal `GPU_RESET_FAILURE` with `RESTART_VM`, sent at once, before the monitor calls NVHV |
| A node reboot | On the first poll of the new boot, one healthy `NVHVXIDError` without entities: clears every Xid fault of the node. Then the monitor reads the Xids logged up to 2 hours back, from the new boot only |
| Xid 154 back to `0x0` (None) | Healthy for the GPU: clears the matching Xid faults of the GPU logged before the line |

A healthy event clears only the faults that name every one of its entities. If neither NVHV nor the GPU metadata file gave the GPU UUID when the fault was published, the fault names only `PCI`. A later healthy event with `PCI` and `GPU_UUID` does not clear it, so it stays until the node reboots.

Xid 154 is logged each time the recovery action of a GPU changes. The monitor maps each Xid 154 line by the action that it changes to:

| Action changed to | Health event |
|-------------------|--------------|
| `0x0` None | Healthy for the GPU |
| `0x1` GPU Reset Required, `0x4` Drain and Reset | Fatal, `COMPONENT_RESET` (`RESTART_VM` if the GPU is not in the GPU metadata file) |
| `0x2` OS Reboot, `0x6` Bus Reset, `0x7` System Reboot | Fatal, `RESTART_VM` |
| `0x3` Drain P2P | Fatal, `CONTACT_SUPPORT`, because NVSentinel cannot stop P2P traffic |
| Any other code | Fatal with `CONTACT_SUPPORT` when NVHV's result is `CRITICAL`; non-fatal with `NONE` otherwise |

A request that the driver withdraws within one window is still published. For example, a change to Drain P2P and back to None in one window gives a fatal health event and then a healthy one.

If the monitor cannot read the GPU reset lines, it holds the Xid window for up to `collectionFailureThreshold`, so that the resets are read later. After that, it raises `NVHVGPUResetUnreadable` and publishes the Xids without their resets, until it can read the reset lines again.

### Moving from the Syslog Health Monitor

Use one monitor for Xids in a cluster. Enable the NVHV Health Monitor first ([Configuration](#configuration)). Then, to switch, change these values in the same Helm release:

```yaml
nvhv-health-monitor:
  xid:
    enabled: true
    processingStrategy: EXECUTE_REMEDIATION  # to act on Xids, as the syslog health monitor does

syslog-health-monitor:
  enabledChecks:  # SysLogsXIDError removed
    - SysLogsSXIDError
    - SysLogsGPUFallenOff
```

- `enabledChecks` replaces all the checks of the syslog health monitor, so keep every other check that you enabled, such as `SysLogsNICDriverError`.
- If `SysLogsXIDError` stays enabled, both monitors can report the same Xid, under `SysLogsXIDError` and `NVHVXIDError`, and either one can start remediation. The two monitors do not cover the same Xids with the same actions ([Known Limitations](#known-limitations)).
- The monitor skips the Xids logged before its last poll with Xid detection off, because its Xid window moves while Xid detection is off. An Xid logged during the switch, after that poll and before the syslog health monitor stops, can be reported by both monitors. With `EXECUTE_REMEDIATION`, both reports can start remediation.
- The `SysLogsXIDError` node conditions, and the nodes that the syslog health monitor quarantined for an Xid, stay. No healthy event comes under that check name anymore.
- NVHV is not supported on Kata nodes, and checks no Xid on the GPUs that it does not know, such as L40 ([Known Limitations](#known-limitations)). On a cluster with such nodes, keep `SysLogsXIDError`, and leave Xid detection off.

To go back, set `xid.enabled: false` and add `SysLogsXIDError` back, in the same Helm release. Before that, on each node, stop the syslog health monitor and remove the `SysLogsXIDError` entry from `check_last_cursors` in its state file (`/var/run/nvsentinel/syslog_monitor/state.json` on the host by default). Otherwise, it publishes again every Xid that the NVHV Health Monitor handled meanwhile. The `NVHVXIDError` node conditions, and the nodes quarantined for them, stay: with Xid detection off, the monitor sends no healthy event for them, not even after a reboot.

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
      tag: my-tag
  dcgm:
    enabled: true
    processingStrategy: STORE_ONLY
```

NVSentinel does not publish an NVHV image. The chart fails to render until you set `nvhv.image.repository` and `nvhv.image.tag`. For every option, see [Configuration](./configuration/nvhv-health-monitor.md).

Before you enable the module, read [Known Limitations](#known-limitations).

## Prerequisites

- An NVHV image that you build from NVHV commit [`ca684b6`](https://github.com/dsx-ai-factory/health-validation/commit/ca684b6) or later and that runs `health-validation serve` with `journalctl` (systemd 236 or later), `curl` (for the default liveness probe), and `libdcgm.so.4` when `dcgm.enabled` is `true` (see [NVHV Image](./configuration/nvhv-health-monitor.md#nvhv-image)). `DRIVER` watches (`NVHVGpuDriverWatch`) require `nv-hostengine` 4.5.0 or later; earlier 4.x releases return `PASS` without evaluating them.
- GPU access for NVHV, so that it can read GPUs through NVML. Either:
  - the NVIDIA container runtime on the GPU nodes (`runtimeClassName: nvidia`, default), or
  - the NVIDIA DRA driver, with `global.gpuDraEnabled: true`. NVHV then holds an admin-access claim on every GPU of its node, which does not take the GPUs from workloads. The namespace of NVSentinel needs the label `resource.kubernetes.io/admin-access=true`.
- A reachable DCGM 4.x `nv-hostengine` when `dcgm.enabled` is `true` (`operator-service` with `global.dcgm.enabled: true`, or `external-hostengine`), matching the DCGM release of `libdcgm.so.4` in `nvhv.image`.
- Permission to run the NVHV container as root without capabilities, and to mount the host journal directories and `/etc/machine-id` read-only into it. The journal files are owned by root. Admission policies that forbid root containers or `hostPath` volumes block the pod.
- For Xid detection:
  - the Metadata Collector (`global.metadataCollector.enabled: true`, the default). Without its GPU metadata file, GPU resets clear no Xid fault, and Xid faults ask for `RESTART_VM` instead of `COMPONENT_RESET`.
  - NVSentinel's GPU reset job for GPU resets. The monitor sees only the resets that this job logs.
  - permission to run the monitor container as root, to read the host journal.

## Known Limitations

- **DCGM watches require a remote or external `nv-hostengine`.** NVHV connects to a running `nv-hostengine` and does not support `global.dcgm.mode: embedded-mode`. The chart always disables NVHV's unrelated continuous DCGM metric checks (`gpu_average_power_draw`, `gpu_performance_state`, `nvlink_fabric`). When `dcgm.enabled` is `false`, it also omits `HV_DCGM_ADDRESS`, `hostNetwork`, and `dcgm.version` node selection so non-DCGM deployments work in every `global.dcgm.mode`.
- **Supported GPU architectures.** NVHV evaluates `dcgm_health_*` and Xid checks on `A100`, `H100`, `H200`, `B200`, `B300`, `GB200`, `GB300`, and `VR` GPUs. On other GPU models (for example L40), NVHV skips those checks with `SIGNAL_UNAVAILABLE_ARCHITECTURE`. The monitor logs a warning, emits no healthy baselines, and does not raise `NVHVDcgmConnectivityFailure`.
- **Feature boundary with `gpu-health-monitor`.** `nvhv-health-monitor` covers seven passive GPU DCGM health watches ([29 dedicated codes](#dedicated-dcgm-watch-codes)) plus numeric catch-alls. Keep `gpu-health-monitor` for unsupported GPU models, NVSwitch watches, `GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, or `GpuUptimeLimitWatch`. Also keep it if you rely on `dcgmHealthCheck.minConsecutivePolls`, `dcgmHealthCheck.imexMonitoringEnabled`, `suppressNvlinkDownOnUnbridgedPcie`, or remediation of passive watch codes outside the dedicated table (such as NVLink fabric `DCGM_FR_FIELD_VIOLATION`, `DCGM_FR_FABRIC_PROBE_STATE`, and `DCGM_FR_FAULTY_MEMORY`, which emit non-fatal numeric `NONE` catch-alls). In `operator-service` mode, you can keep `gpu-health-monitor` running for `GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, or `GpuUptimeLimitWatch` alongside `nvhv-health-monitor` by setting [`gpu-health-monitor.dcgmHealthCheck.healthWatchesEnabled: false`](./configuration/gpu-health-monitor.md#healthwatchesenabled).
- **Faults other than Xid and DCGM faults get no healthy event.** The monitor sends an unhealthy event when a fault is new or changes, but never a healthy event for it. When the check passes again, the monitor only drops the fault from its record, so that it publishes the fault again if it comes back. See [Other Checks](#other-checks-except-xid-and-dcgm). Keep top-level `processingStrategy: STORE_ONLY` unless another process uncordons these nodes, and set `xid.processingStrategy` and `dcgm.processingStrategy` separately. See [Cancelling Break-Fix Workflows](./cancelling-breakfix.md).
- **NVHV is not supported on Kata nodes.** Their Xids are in containerd's logs, which NVHV does not read. Keep the monitor off them with a node affinity (see [Scheduling](./configuration/nvhv-health-monitor.md#scheduling)), and keep the Xid check of the syslog health monitor for them.
- **Xid detection does not cover SXid, a GPU fallen off the bus or NIC driver errors.** Keep the syslog health monitor for `SysLogsSXIDError`, `SysLogsGPUFallenOff` and `SysLogsNICDriverError`.
- **Xid health events differ from those of the syslog health monitor:**
  - identical lines of one window are one health event, and an NVLink line can give two health events ([Xid Health Events](#xid-health-events)).
  - for Xid 144–150, every line of a `CRITICAL` result gives a fatal health event, even a line that NVIDIA's decode table resolves to no action. The syslog health monitor resolves each line by itself, so it gives no fatal event for such a line. When every line of an Xid 144–150 window resolves to no action, or defers to an Xid 154 recovery request on the same GPU, NVHV reports `INFO` and the monitor publishes nothing for the line. The syslog health monitor publishes such a line with `NONE`.
  - NVHV reports some Xids as `INFO`, for example 157, 161, 162 and 163, so the monitor publishes nothing for them. The syslog health monitor publishes them, and treats Xid 163 as fatal. With its default [cancellation rule](./configuration/syslog-health-monitor.md#cancellation-rules), an Xid 162 also gives a healthy event for error code `163` on the same GPU. The Xid 162 event itself is still published.
  - an Xid code that NVHV has no check for gives a non-fatal health event with `NONE`. The syslog health monitor treats a code that is missing from its catalog as fatal, with `CONTACT_SUPPORT`.
  - the Xid rules of the health events analyzer match only `SysLogsXIDError`, so they do not see `NVHVXIDError`.
- **A GPU reset outside NVSentinel's GPU reset job is not seen,** for example a reset that an operator runs by hand. The GPU's Xid faults stay until Xid 154 back to None or a reboot.
- **Some Xids are not reported:**
  - the Xids logged before the monitor first started on the node, or before an upgrade from an earlier NVSentinel release: the monitor then starts at the end of the journal.
  - after a reboot, the Xids logged more than 2 hours before the monitor started.
  - after the state file becomes unreadable: the monitor starts at the end of the journal, as on a first start.
  - the Xids of a batch that Platform Connectors rejects for good, for example an invalid batch: the monitor does not send it again.

## Key Features

### Faults Point to the GPU

Fault events name the affected GPU by its UUID (`GPU_UUID`) and PCI address (`PCI`), when NVHV reports them. Thus, you can tell which GPU of the node has the fault.

### Xids Logged During a Restart Are Reported

After a monitor restart or upgrade, the monitor reports the Xids that were logged while it was down. A window whose health events were not all delivered is read again, so an Xid can be reported twice, for example after the monitor stops between publishing and saving its position. For the Xids that are not reported, see [Known Limitations](#known-limitations).

### Outages Are Visible

If NVHV stops answering, DCGM becomes unreachable, or a kind of check cannot read its data, you get a health event instead of silence, and a healthy event when it recovers. Short outages, such as an NVHV restart, raise nothing unless they last longer than the threshold.

### Collection Failures per Kind of Check

When checks cannot read their data, the monitor reports it separately for each kind of check, so you can tell which data source is failing. For example:

- `NVHVXIDCollectionFailure`: the Xid checks cannot read the host journal.
- `NVHVDcgmConnectivityFailure` and `NVHVGpuDcgmCollectionFailure`: NVHV cannot reach `nv-hostengine` or cannot read DCGM passive health for a GPU.

The other kinds of check keep running and reporting faults meanwhile. Each non-DCGM collection failure gets a healthy event once no check of its category fails to collect and at least one check evaluates (or its checks are disabled in NVHV configuration).

## Fault Quarantine Ruleset

The Fault Quarantine chart includes the `NVHV health monitor fatal error ruleset`. It matches `event.agent == 'nvhv-health-monitor' && event.isFatal == true`, skips nodes opted out of NVSentinel management, and cordons the node. The ruleset acts only on health events with `EXECUTE_REMEDIATION`.

## Further Reading

- [NVHV Health Monitor Configuration](./configuration/nvhv-health-monitor.md) for all Helm values, guards, and switch/rollback steps.
- [Fault Quarantine](./fault-quarantine.md) for how rulesets act on fatal health events.
- [Metrics](./METRICS.md#nvhv-health-monitor) for the Prometheus metrics of the monitor.
- [ADR-081: Xid detection in nvhv-health-monitor](./designs/081-xid-detection-in-nvhv-monitor.md) for the design of Xid detection.
