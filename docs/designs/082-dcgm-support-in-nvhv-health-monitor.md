# ADR-082: Health Monitors — DCGM Support in nvhv-health-monitor

Status: Proposed (tracking issue [#2659](https://github.com/NVIDIA/NVSentinel/issues/2659)).

## Context

`gpu-health-monitor` watches DCGM health systems on each GPU node, maps each `DCGM_FR_*` code through `dcgmerrorsmapping.csv`, and publishes fault and recovery health events (`Gpu<Watch>Watch` and `GpuDcgmConnectivityFailure`). NVHV (Health Validation) provides its own per-GPU passive DCGM health-watch checks (`dcgm_health_*`), and [ADR-076](076-integration-with-nvhv.md) added `nvhv-health-monitor` to run NVHV (`health-validation serve --cadence=CONTINUOUS`) as a loopback sidecar and convert its verdict into health events.

This ADR defines how `nvhv-health-monitor` integrates the seven passive GPU DCGM health-system watches that NVHV provides (`PCIe`, `NVLink`, `Memory`, `InfoROM`, `Thermal`, `Power`, and `Driver`, plus per-category catch-alls), along with DCGM connectivity and per-GPU collection failure detection and recovery, so operators who standardize on NVHV can disable `gpu-health-monitor` and run DCGM monitoring through `nvhv-health-monitor`.

To serve as an alternate for `gpu-health-monitor`'s GPU watches, `nvhv-health-monitor` must handle the same core cases:

| Case                                                                       | Expected behaviour                                                                                                   |
| -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| A DCGM watch reports a fault                                               | Fault event for that GPU with NVHV's recommended action (or `dcgm.actionOverrides` in nvhv-health-monitor configmap) |
| A fault persists across polls                                              | Reported once and held until recovery                                                                                |
| A fault clears                                                             | Per-code recovery while sibling codes remain, or watch-wide recovery when all codes clear                            |
| DCGM is unreachable or stuck                                               | `NVHVDcgmConnectivityFailure` after `5m`, and recovery once DCGM responds                                            |
| DCGM responds but GPU health collection fails | `NVHVGpuDcgmCollectionFailure` after `5m`, scoped to the GPU if its UUID is available or to the node otherwise |
| Monitor or NVHV restart                                                    | Active faults remain tracked and active `EXECUTE_REMEDIATION` outages clear after recovery                           |

## Decision

Add opt-in DCGM health-watch support to `nvhv-health-monitor`, controlled by `nvhv-health-monitor.dcgm.enabled` (default `false`, requires `global.nvhvHealthMonitor.enabled: true`) and `nvhv-health-monitor.dcgm.processingStrategy` (`STORE_ONLY` or `EXECUTE_REMEDIATION`; inherits `nvhv-health-monitor.processingStrategy` when unset). Always disable NVHV's three unrelated continuous DCGM metric checks (`gpu_average_power_draw`, `gpu_performance_state`, and `nvlink_fabric`), as they are outside the scope of DCGM health checks and so NVHV never opens a DCGM connection while `dcgm.enabled` is `false`.

When `dcgm.enabled` is `true`, the monitor polls NVHV every `pollInterval` and:

1. Evaluates NVHV's `dcgm_health_*` results with code suppression, NVHV's default actions, and optional `dcgm.actionOverrides`.
2. Publishes `NVHVGpu<Watch>Watch` and `NVHVGpuAllWatch` fault, baseline, and recovery events carrying `DCGM_FR_*` codes and normalized `{PCI, GPU_UUID}` entities.
3. Distinguishes a DCGM outage (`NVHVDcgmConnectivityFailure`) from a GPU health collection failure (`NVHVGpuDcgmCollectionFailure`), even when the GPU UUID is unavailable.

`NVHVUnreachable` keeps the monitor's top-level `processingStrategy`, matching [ADR-081](081-xid-detection-in-nvhv-monitor.md). When `dcgm.enabled` is `false`, NVHV opens no DCGM connection and the monitor ignores `dcgm_health_*` results.

## Implementation

### Architecture and Ownership

```mermaid
flowchart LR
  subgraph node["GPU Node"]
    HE["nv-hostengine (:5555)"]
    MD[("gpu_metadata.json")]
    ST[("state file<br/>(stateHostPath)")]
    subgraph pod["nvhv-health-monitor Pod"]
      MON["nvhv-health-monitor"]
      NVHV["NVHV sidecar<br/>(go-dcgm / libdcgm.so.4)"]
    end
  end
  PC["platform-connectors"]

  MON -- "Evaluate()" --> NVHV
  NVHV -- "NodeVerdict (dcgm_health_*)" --> MON
  NVHV -- "HealthCheck per GPU group" --> HE
  MON --> MD
  MON --> ST
  MON -- "HealthEvents" --> PC
```

| Component             | Owns                                                                                                                                                                                                                                                                                                                                                       |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **NVHV sidecar**      | Connects to `nv-hostengine` (`HV_DCGM_ADDRESS`) through `go-dcgm` (`libdcgm.so.4` in `nvhv.image`), keeps one DCGM health group per GPU across the seven health systems, and evaluates `dcgm_health_`* plus `dcgm_health_unknown_{gpu,nvlink,pcie}` (excluding Xid-only DCGM codes `XID_ERROR`, `FALLEN_OFF_BUS`, `CONTAINED_ERROR`, `UNCONTAINED_ERROR`). |
| `nvhv-health-monitor` | Suppression, `dcgm.actionOverrides`, PCI normalization, active fault state, recovery, and outage timers. |
| `gpu_metadata.json`   | Optional `metadata.chassis_serial` enrichment. Never used for GPU entity identities. |

### Verdict Classification

`nvhv-health-monitor` reads `dcgm_health_*` results, `skipped_checks`, and `collection_source_busy`, ignoring node-level `overall_severity` and `severity_by_domain`. DCGM results and `collection_source_busy` with `source == "dcgm"` bypass the generic `NVHV<KIND>CollectionFailure` tracker. Both DCGM failure checks use `collectionFailureThreshold` (default `5m`) and recommend `CONTACT_SUPPORT`.

| NVHV result                                                                                                             | Meaning                                                                      | Monitor behaviour                                                                                                                                                                                                 |
| ----------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CRITICAL`                                                                                                              | DCGM `FAIL` (`20`)                                                           | Unless suppressed, publish fault with NVHV's action (or `dcgm.actionOverrides`)                                                                                                                                   |
| `WARNING` (per-code)                                                                                                    | DCGM `WARN` (`10`)                                                           | Unless suppressed, publish non-fatal `NONE` by default, or use the `:WARN` action (and resulting `isFatal`) from `dcgm.actionOverrides`                                                                           |
| `WARNING` (`dcgm_health_unknown_*`)                                                                                     | DCGM reports a code without a dedicated NVHV check                           | Publish each unsuppressed code as non-fatal `NONE` by default, for both `WARN` and `FAIL`. Use the original severity in `observed_values.dcgm_unknown_codes` for suppression and action overrides on named codes. |
| `INFO`                                                                                                                  | Insufficient watch history (NVHV warm-up)                                    | Publish nothing; hold baseline and recovery for `(GPU_UUID, checkName)`                                                                                                                                           |
| `PASS` (not `skipped`)                                                                                                  | No incident and valid watch history                                          | Clear active code; emit first-poll baseline once all checks of `(GPU_UUID, checkName)` evaluate                                                                                                                   |
| `UNKNOWN` naming `GPU-<uuid>`                                                                                           | NVHV cannot fully evaluate that GPU, including when DCGM truncates the reply | Log and count the error. Hold recovery for that GPU. If the failure persists, raise `NVHVGpuDcgmCollectionFailure` for that UUID.                                                                                 |
| `dcgm_health_*` returns `UNKNOWN` with empty `affected_entities`                                                        | NVHV cannot identify the GPU                                                 | Log and count the error under `gpu_uuid="unknown"`. Hold GPU watch recoveries. If the failure persists, raise one node-level `NVHVGpuDcgmCollectionFailure` without entities.                                     |
| `UNKNOWN` naming `dcgm_health` alongside valid GPU results                                                              | DCGM reports an error that belongs to no GPU                                 | Hold recoveries, log the error and increment `nvhv_health_monitor_dcgm_gpu_collection_errors_total` without raising an outage.                                                                                    |
| Only `dcgm_health` source errors or no `dcgm_health_*` results other than skips (except unsupported-architecture skips) | `nv-hostengine` unreachable, timed out, stuck, or blocked                    | Keep GPU faults unchanged. If the outage persists, raise `NVHVDcgmConnectivityFailure`.                                                                                                                           |
| `skipped` due to `SIGNAL_UNAVAILABLE_ARCHITECTURE`                                                                      | Check or GPU architecture is outside NVHV's catalog                          | Never treat as `PASS` and do not advance `NVHVDcgmConnectivityFailure`; log a warning if all `dcgm_health_*` checks skip                                                                                          |

### HealthEvent Mapping

| Field | Value |
|---|---|
| `agent` | `nvhv-health-monitor` |
| `componentClass` | `GPU` (matches `gpu-health-monitor` and post-reboot rules across NVHV's `gpu`, `nvlink`, and `pcie` categories) |
| `checkName` | `NVHVGpu{Pcie,Nvlink,Mem,Inforom,Thermal,Power,Driver}Watch` (`*_shared_fabric` and `dcgm_health_unknown_nvlink` → `NVHVGpuNvlinkWatch`; `dcgm_health_unknown_pcie` → `NVHVGpuPcieWatch`); `NVHVGpuAllWatch` for `dcgm_health_unknown_gpu`; `NVHVGpuDcgmCollectionFailure`; `NVHVDcgmConnectivityFailure` |
| `errorCode` | `["DCGM_FR_<NAME>"]` (known codes); `["<number>"]` (unlisted catch-all codes); `["DCGM_GPU_COLLECTION_ERROR"]` (GPU collection failure with or without a UUID); `["DCGM_CONNECTIVITY_ERROR"]` (whole-DCGM outage); `["<cleared_code>"]` (single-code recovery); `[]` (full-watch recovery, baseline, and outage recovery) |
| `entitiesImpacted` | `GPU_UUID` from `dcgm_gpu_id` or `affected_entities` and, when available, `PCI` from `dcgm_pci_address` (`00000000:1A:00.0` → `0000:1a:00.0`). Omit the numeric GPU index. Use `[]` for DCGM outages and GPU collection failures without a UUID. |
| `isFatal` | `true` for unhealthy events with `recommendedAction != NONE`; `false` otherwise |
| `recommendedAction` | `CONTACT_SUPPORT` for connectivity and GPU collection failures. For watch faults, use NVHV's first step (`reset_gpu` → `COMPONENT_RESET`; `restart_os` → `RESTART_VM`; `monitor` → `NONE`; others → `CONTACT_SUPPORT`) or `dcgm.actionOverrides`. Only a watch fault with `COMPONENT_RESET` falls back to `RESTART_VM` without `GPU_UUID`. Healthy events use `NONE`. |
| `processingStrategy` | `dcgm.processingStrategy`, or `nvhv-health-monitor.processingStrategy` when unset |
| `metadata.chassis_serial` | From `gpu_metadata.json` when present |

### Action Overrides and Suppression

**Suppression.** `dcgm.suppressedErrorCodes` filters incidents before the monitor applies overrides. A bare code suppresses both severities. Use `:WARN` or `:FAIL` to suppress only one severity. The monitor matches `CLOCK_THROTTLE_`* and `CLOCKS_EVENT_*` aliases by code number. Suppressed codes count as absent and increment `nvhv_health_monitor_dcgm_suppressed_incidents_total`.

**Action overrides.** To keep a health event but change its recommended action, set `dcgm.actionOverrides`. A bare code or `:FAIL` targets `FAIL` only. Use `:WARN` for warnings. `NONE` makes the event non-fatal. Any other action makes it fatal. Invalid entries prevent startup.

These optional overrides match the recommended actions of `gpu-health-monitor` for the listed DCGM 4.7.0 incidents. Each comment shows the `nvhv-health-monitor` default.

```yaml
nvhv-health-monitor:
  dcgm:
    actionOverrides:
      # nvhv-health-monitor default: NONE (non-fatal)
      "DCGM_FR_PCI_REPLAY_RATE:WARN": CONTACT_SUPPORT
      "DCGM_FR_PENDING_PAGE_RETIREMENTS:WARN": COMPONENT_RESET
      "DCGM_FR_CORRUPT_INFOROM:WARN": COMPONENT_RESET
      "DCGM_FR_POWER_UNREADABLE:WARN": RESTART_VM
      "DCGM_FR_FABRIC_PROBE_STATE:WARN": CONTACT_SUPPORT
      "DCGM_FR_GPU_RECOVERY_DRAIN_P2P:WARN": CONTACT_SUPPORT
      "DCGM_FR_UNCORRECTABLE_ROW_REMAP_LIMIT:WARN": CONTACT_SUPPORT

      # nvhv-health-monitor default: NONE (non-fatal, catch-all)
      "DCGM_FR_FIELD_VIOLATION:FAIL": RESTART_VM
      "DCGM_FR_FAULTY_MEMORY:FAIL": CONTACT_SUPPORT
      "DCGM_FR_FABRIC_PROBE_STATE:FAIL": CONTACT_SUPPORT

      # nvhv-health-monitor default: COMPONENT_RESET (fatal)
      "DCGM_FR_NVLINK_ERROR_CRITICAL:FAIL": NONE
      "DCGM_FR_RETIRED_PAGES_LIMIT:FAIL": CONTACT_SUPPORT
      "DCGM_FR_RETIRED_PAGES_DBE_LIMIT:FAIL": CONTACT_SUPPORT
      "DCGM_FR_NVLINK_CRC_ERROR_THRESHOLD:FAIL": CONTACT_SUPPORT
      "DCGM_FR_GPU_RECOVERY_IMEX_DOMAIN:FAIL": CONTACT_SUPPORT
      "DCGM_FR_NVLINK_DOWN:FAIL": RESTART_VM

      # nvhv-health-monitor default: RESTART_VM (fatal)
      "DCGM_FR_GPU_RECOVERY_REBOOT:FAIL": RESTART_BM
```

### State and Recovery

- **Commit order and escalation.** The monitor tracks active faults in memory per `(GPU_UUID, checkName)` and updates them after `platform-connectors` accepts the batch. It publishes unhealthy events before healthy events. When a code escalates from `WARN` to `FAIL` or its action changes, the monitor publishes the new action and its resulting `isFatal`. A `WARN` does not clear an active fatal `FAIL`.
- **Baseline and recovery.** On the first complete evaluation of `(GPU_UUID, checkName)` without `INFO` or `UNKNOWN`, the monitor publishes active faults or one healthy baseline (`errorCode: []`). Later complete polls emit `["<cleared_code>"]` when one code clears while sibling codes remain active, or one watch-wide healthy event (`errorCode: []`) when no active codes remain.

### DCGM Connectivity and Timeouts

```mermaid
sequenceDiagram
  participant M as nvhv-health-monitor
  participant N as NVHV sidecar
  participant D as nv-hostengine
  participant S as state file
  participant P as platform-connectors

  M->>N: Evaluate() (timeout 160s)
  N->>D: HealthCheck (sensor timeout 60s, request timeout 120s)
  alt Whole-DCGM outage
    N-->>M: UNKNOWN (dcgm_health) / collection_source_busy
    Note over M: Keep per-GPU faults unchanged, track outage timer in memory
    opt Continuous outage reaches collectionFailureThreshold (5m)
      M->>P: UNHEALTHY NVHVDcgmConnectivityFailure (CONTACT_SUPPORT)
      M->>S: Persist active outage (EXECUTE_REMEDIATION only)
    end
  else DCGM responds
    N-->>M: GPU health results
    opt Connectivity baseline or recovery
      M->>P: HEALTHY NVHVDcgmConnectivityFailure
      M->>S: Clear connectivity outage state
    end
    opt GPU collection failure reaches collectionFailureThreshold (5m)
      M->>P: UNHEALTHY NVHVGpuDcgmCollectionFailure (CONTACT_SUPPORT)
      Note over M,P: Include GPU_UUID when known, otherwise send no entities
      M->>S: Persist collection failure scope (EXECUTE_REMEDIATION only)
    end
  end
```

- **Timeout hierarchy.** NVHV sensor timeout (`60s`) < NVHV `--request-timeout` (`120s`) < monitor `--request-timeout` (`160s`) < NVHV `--stuck-call-deadline` (`10m`). Slow or wedged `go-dcgm` calls return structured DCGM errors or `collection_source_busy` rather than `NVHVUnreachable`.
- **Connectivity recovery.** The monitor publishes a healthy `NVHVDcgmConnectivityFailure` baseline or recovery when DCGM responds. This does not clear GPU collection failures.
- **Per-GPU collection recovery.** Any non-skipped `UNKNOWN` `dcgm_health_*` result for a GPU counts as a collection failure for that GPU in that poll. Collection succeeds for an identified GPU only when one poll has at least one non-skipped `dcgm_health_*` result for that GPU and none is `UNKNOWN`. That poll must also have no unowned `dcgm_health` error. When collection succeeds, the monitor resets the GPU's failure timer and sends recovery with the original fault's entities if a failure is active.
- **Node-level collection recovery.** A recovery without entities clears every `NVHVGpuDcgmCollectionFailure` on the node. The monitor uses the `nvsentinel.dgxc.nvidia.com/gpu.count.expected` node label from [labeler](043-expected-device-count-labels.md) as the expected GPU count. One poll with no unidentified `UNKNOWN` results must collect data successfully from exactly that many distinct GPU UUIDs. Those UUIDs must include every UUID with an active collection failure. If the label is missing, invalid or zero, the monitor withholds node-level recovery.
- **Outage state.** Both checks use in-memory timers that survive sidecar restarts and reset on node reboot. Every fault and recovery event uses the currently configured `dcgm.processingStrategy`. The monitor persists active failure scope under `stateHostPath` only for `EXECUTE_REMEDIATION` failures. That preserves recovery across restarts without blocking new `EXECUTE_REMEDIATION` faults after cutover from `STORE_ONLY`.

### Metrics, Helm Values, and Migration

| Metric | Type | Labels | Description |
|---|---|---|---|
| `nvhv_health_monitor_dcgm_active_faults` | Gauge | `node`, `check_name`, `gpu_uuid`, `error_code`, `is_fatal`, `processing_strategy` | Active DCGM watch and outage faults (`1` active, `0` cleared) |
| `nvhv_health_monitor_dcgm_suppressed_incidents_total` | Counter | `node`, `error_code` | DCGM codes dropped by suppression |
| `nvhv_health_monitor_dcgm_gpu_collection_errors_total` | Counter | `node`, `gpu_uuid` | Polls where NVHV failed to read DCGM health for one GPU (`unknown` without UUID) |

```yaml
nvhv-health-monitor:
  dcgm:
    enabled: false
    processingStrategy: "" # Empty inherits nvhv-health-monitor.processingStrategy (default STORE_ONLY)
    suppressedErrorCodes:
      - DCGM_FR_CLOCK_THROTTLE_POWER
      - DCGM_FR_CLOCKS_EVENT_POWER
      - DCGM_FR_CLOCK_THROTTLE_THERMAL
      - DCGM_FR_CLOCKS_EVENT_THERMAL
      - DCGM_FR_NVLINK_EFFECTIVE_BER_THRESHOLD
      - DCGM_FR_NVLINK_SYMBOL_BER_THRESHOLD
    actionOverrides: {}
```

- **Chart contract and guards:**
  - Always mount NVHV's ConfigMap disabling the three continuous DCGM metric checks, and mount `global.metadataPath` read-only into `nvhv-health-monitor` (shared with [ADR-081](081-xid-detection-in-nvhv-monitor.md)).
  - When `dcgm.enabled` is `false`, omit `HV_DCGM_ADDRESS`, `hostNetwork`, and `dcgm.version` node selection so Xid-only deployments work in every `global.dcgm.mode`.
  - When `dcgm.enabled` is `true`, the chart selects nodes with `nvsentinel.dgxc.nvidia.com/dcgm.version: "4.x"` and sets `HV_DCGM_ADDRESS`. Custom `affinity` cannot remove this requirement. `external-hostengine` mode requires manual `4.x` labels and `hostNetwork`. NVHV samples `dcgm_health_*` checks at `pollInterval` (`max_keep_age_seconds: 300`).
  - The chart enables `nvhv.livenessProbe` by default only when `dcgm.enabled` is `true`. The NVHV image must support an `exec` probe that checks `/healthz` on the configured loopback port. Operators can override or explicitly disable the probe.
  - Fail `helm template` when `dcgm.enabled` is `true` without a hostengine endpoint (`embedded-mode`, or `operator-service` with `global.dcgm.enabled: false`), alongside `gpu-health-monitor` in `external-hostengine` mode (`hostNetwork` metrics-port conflict), or when both monitors resolve DCGM checks to `EXECUTE_REMEDIATION`.
- **Migration:** Switching between `gpu-health-monitor` and `nvhv-health-monitor` is opt-in; clusters relying on `gpu-health-monitor`-only features (such as `GpuThermalMarginWatch`, `GpuPowerBrakeWatch`, `GpuUptimeLimitWatch`, `suppressNvlinkDownOnUnbridgedPcie`, or unsupported GPU models) keep `gpu-health-monitor`. Because the two monitors publish under different `agent` and `checkName` values, switching in either direction requires a one-time cleanup of the previous monitor's conditions (and `NodeHealth` faults in Kubernetes datastore mode); step-by-step switch and rollback procedures belong in `docs/configuration/nvhv-health-monitor.md`.

## Rationale

- **Single source of truth in NVHV; NVSentinel owns monitor policy.** Keeping DCGM watch groups, per-code checks, and default actions in NVHV avoids duplicating `dcgmerrorsmapping.csv` inside NVSentinel while keeping suppression, optional `actionOverrides`, and recovery in `nvhv-health-monitor`.
- **Scoped enablement and strategy.** `dcgm.enabled` and `dcgm.processingStrategy` match [ADR-081](081-xid-detection-in-nvhv-monitor.md), avoid idle DCGM groups when disabled, and keep recovery-less NVHV checks in `STORE_ONLY`.
- **Isolated** `NVHV`* **check names with unchanged payloads.** Prefixing check names avoids node-condition collisions during rollouts and lets retired `Gpu`* conditions be cleaned up by name, while keeping `DCGM_FR_`*, `PCI`, and `GPU_UUID` leaves downstream consumers unchanged.

## Consequences

### Positive

- **No DCGM error-mapping table to maintain in NVSentinel.** Default actions come directly from NVHV's catalog, so new DCGM codes and action updates arrive with an NVHV image update (matching [ADR-081](081-xid-detection-in-nvhv-monitor.md)), while `dcgm.actionOverrides` lets operators customize individual codes.
- Coverage across `gpu-health-monitor`'s seven passive GPU DCGM health-system watches (`PCIe`, `NVLink`, `Memory`, `InfoROM`, `Thermal`, `Power`, `Driver`), including per-code recovery and severity-scoped code suppression.
- Helm guards block accidental dual-remediation and unsupported `embedded-mode` configurations.

### Negative

- `libdcgm.so.4` **coupling in** `nvhv.image`**.** Unlike [ADR-078](078-dcgm-runtime-client-selection.md), NVHV links `libdcgm.so.4` directly (`client <= hostengine`; `nv-hostengine >= 4.5.0` is also required to evaluate `DRIVER` watches instead of returning silent `PASS`).

### Mitigations

- If a hardware class has no reliable baseline at first startup, set `expectedCountOverrides` for that class in [labeler](../configuration/labeler.md#expected-device-counts). Otherwise, the labeler can learn a count that already excludes a missing GPU.
- Default `STORE_ONLY` lets operators validate events before switching `dcgm.processingStrategy` to `EXECUTE_REMEDIATION`.
- A stuck DCGM call blocks all NVHV checks, including Xid detection. After `--stuck-call-deadline` (default `10m`), NVHV reports `/healthz` as unhealthy. After repeated probe failures, the kubelet restarts only the NVHV sidecar. Without the probe, checks remain blocked until the call returns or the sidecar restarts.
- Independently, `NVHVDcgmConnectivityFailure` triggers quarantine after `collectionFailureThreshold` (default `5m`) only under `EXECUTE_REMEDIATION`.
- Pinning `nvhv.image` to the oldest `nv-hostengine` within DCGM's two-minor `client <= hostengine` window (such as `4.7.0` for `4.7.x`/`4.8.x`, or `4.5.0` for `4.5.x`/`4.6.x`) avoids `DCGM_ST_FUNCTION_NOT_FOUND` and wire mismatches.

## Alternatives Considered

### Reuse `gpu-health-monitor` Check Names or Emit Cross-Agent Recoveries

**Rejected** because: shared check names overwrite node conditions across monitors during rollouts and prevent cleaning up retired `Gpu`* conditions by name, and emitting healthy events under `agent: "gpu-health-monitor"` falsifies event provenance.

## Notes

- NVHV evaluates `dcgm_health_*` on its supported GPU architectures (`A100`, `H100`, `H200`, `B200`, `B300`, `GB200`, `GB300`, `VR`) and connects only to an external or operator `nv-hostengine` (not `embedded-mode`).
- This ADR deploys one cluster-wide `nvhv.image` (covering hostengine versions within DCGM's two-minor `client <= hostengine` window).
- **Future direction:** This ADR integrates the seven passive GPU DCGM health watches that NVHV provides. Follow-up ADRs cover moving remaining `gpu-health-monitor` checks and features into `nvhv-health-monitor` so operators can switch cleanly between the two monitors without running both.

## References

- [#2659](https://github.com/NVIDIA/NVSentinel/issues/2659) — DCGM check support in `nvhv-health-monitor`
- [ADR-020: NVSentinel Support for GPU Reset](020-nvsentinel-gpu-reset.md)
- [ADR-021: Configuration — Health Event Property Overrides](021-health-event-property-overrides.md)
- [ADR-025: Health Event Processing Strategy](025-processing-strategy-for-health-checks.md)
- [ADR-043: Labeler — Expected Device Count Labels](043-expected-device-count-labels.md)
- [ADR-044: GPU Health Monitor — DCGM Source Modes](044-dcgm-source-modes.md)
- [ADR-076: Health Monitors — Integration with NVHV](076-integration-with-nvhv.md)
- [ADR-078: DCGM — Unified Version-Lane Client Selection for DCGM 4.x and Later](078-dcgm-runtime-client-selection.md)
- [ADR-079: Health Monitors — Health Monitors Own Device Recovery](079-device-neutral-recovery.md)
- [ADR-081: Health Monitors — Xid Detection in nvhv-health-monitor](081-xid-detection-in-nvhv-monitor.md)
- [NVHV (Health Validation) repository](https://github.com/dsx-ai-factory/health-validation)
