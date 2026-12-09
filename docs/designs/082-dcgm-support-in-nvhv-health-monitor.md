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
| One GPU persistently fails DCGM collection (such as `DCGM_ST_GPU_IS_LOST`) | `NVHVGpuDcgmCollectionFailure` for that GPU after `5m`, and recovery once it collects cleanly                        |
| Monitor or NVHV restart                                                    | Active faults remain tracked and outages clear under their raising strategy                                          |

## Decision

Add opt-in DCGM health-watch support to `nvhv-health-monitor`, controlled by `nvhv-health-monitor.dcgm.enabled` (default `false`, requires `global.nvhvHealthMonitor.enabled: true`) and `nvhv-health-monitor.dcgm.processingStrategy` (`STORE_ONLY` or `EXECUTE_REMEDIATION`; inherits `nvhv-health-monitor.processingStrategy` when unset). Always disable NVHV's three unrelated continuous DCGM metric checks (`gpu_average_power_draw`, `gpu_performance_state`, and `nvlink_fabric`), as they are outside the scope of DCGM health checks and so NVHV never opens a DCGM connection while `dcgm.enabled` is `false`.

When `dcgm.enabled` is `true`, the monitor polls NVHV every `pollInterval` and:

1. Evaluates NVHV's `dcgm_health_*` results with code suppression, NVHV's default actions, and optional `dcgm.actionOverrides`.
2. Publishes `NVHVGpu<Watch>Watch` and `NVHVGpuAllWatch` fault, baseline, and recovery events carrying `DCGM_FR_*` codes and normalized `{PCI, GPU_UUID}` entities.
3. Tracks whole-DCGM outages (`NVHVDcgmConnectivityFailure`) and persistent single-GPU collection failures (`NVHVGpuDcgmCollectionFailure`) with thresholded fault and recovery events.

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

`nvhv-health-monitor` reads `dcgm_health_*` results, `skipped_checks`, and `collection_source_busy`, ignoring node-level `overall_severity` and `severity_by_domain`. `dcgm_health_*` results and DCGM `collection_source_busy` (`source == "dcgm"`) bypass the generic `NVHV<KIND>CollectionFailure` tracker so DCGM outages raise only `NVHVDcgmConnectivityFailure`.

| NVHV result | Meaning | Monitor behaviour |
|---|---|---|
| `CRITICAL` | DCGM `FAIL` (`20`) | Unless suppressed, publish fault with NVHV's action (or `dcgm.actionOverrides`) |
| `WARNING` (per-code) | DCGM `WARN` (`10`) | Unless suppressed, publish non-fatal `NONE` by default, or use the `:WARN` action (and resulting `isFatal`) from `dcgm.actionOverrides` |
| `WARNING` (`dcgm_health_unknown_*`) | Codes in `observed_values.dcgm_unknown_codes` without a dedicated NVHV check | Resolve known numbers to `DCGM_FR_<NAME>` (applying suppression and `dcgm.actionOverrides`); `WARN` (`< 20`) → `NONE`, `FAIL` (`>= 20`) → fail-closed `CONTACT_SUPPORT` (`isFatal: true`; unnamed numeric codes cannot be overridden or suppressed) |
| `INFO` | Insufficient watch history (NVHV warm-up) | Publish nothing; hold baseline and recovery for `(GPU_UUID, checkName)` |
| `PASS` (not `skipped`) | No incident and valid watch history | Clear active code; emit first-poll baseline once all checks of `(GPU_UUID, checkName)` evaluate |
| Per-GPU `UNKNOWN` naming `GPU-<uuid>` alongside valid GPU results | Single-GPU DCGM failure (`DCGM_ST_GPU_IS_LOST`, `DCGM_ST_MAX_LIMIT`) | Keep that GPU's watch faults unchanged; log, increment `nvhv_health_monitor_dcgm_gpu_collection_errors_total`, and advance that GPU's `NVHVGpuDcgmCollectionFailure` timer (`5m`, `CONTACT_SUPPORT`) |
| Missing GPU UUID, truncated 1024-incident reply, or unowned error alongside valid GPU results | Incomplete snapshot or transient identity failure | Keep per-GPU faults unchanged (hold recoveries); log and increment `nvhv_health_monitor_dcgm_gpu_collection_errors_total` without raising an outage |
| Whole-DCGM `UNKNOWN` (`["dcgm_health"]` with no GPU results) or zero `dcgm_health_*` checks evaluated (except unsupported-architecture skips) | `nv-hostengine` unreachable, timed out, stuck, or blocked | Keep per-GPU faults unchanged; advance `NVHVDcgmConnectivityFailure` timer (`5m`, `CONTACT_SUPPORT`) |
| `skipped` due to `SIGNAL_UNAVAILABLE_ARCHITECTURE` | Check or GPU architecture is outside NVHV's catalog | Never treat as `PASS` and do not advance `NVHVDcgmConnectivityFailure`; log a warning if all `dcgm_health_*` checks skip |

### HealthEvent Mapping

| Field | Value |
|---|---|
| `agent` | `nvhv-health-monitor` |
| `componentClass` | `GPU` (matches `gpu-health-monitor` and post-reboot rules across NVHV's `gpu`, `nvlink`, and `pcie` categories) |
| `checkName` | `NVHVGpu{Pcie,Nvlink,Mem,Inforom,Thermal,Power,Driver}Watch` (`*_shared_fabric` and `dcgm_health_unknown_nvlink` → `NVHVGpuNvlinkWatch`; `dcgm_health_unknown_pcie` → `NVHVGpuPcieWatch`); `NVHVGpuAllWatch` for `dcgm_health_unknown_gpu`; `NVHVGpuDcgmCollectionFailure`; `NVHVDcgmConnectivityFailure` |
| `errorCode` | `["DCGM_FR_<NAME>"]` (known codes); `["<number>"]` (unlisted catch-all codes); `["DCGM_GPU_COLLECTION_ERROR"]` (single-GPU failure); `["DCGM_CONNECTIVITY_ERROR"]` (whole-DCGM outage); `["<cleared_code>"]` (single-code recovery); `[]` (full-watch recovery, baseline, and outage recovery) |
| `entitiesImpacted` | `[{PCI, <normalized-pci>}, {GPU_UUID, GPU-<uuid>}]` from `dcgm_pci_address` (`00000000:1A:00.0` → `0000:1a:00.0`) and `dcgm_gpu_id` (`PCI` omitted if empty); `[]` on `NVHVDcgmConnectivityFailure`. Numeric `GPU` index is omitted because consumers key off `GPU_UUID` and `gpu_metadata.json` indices can go stale across reboots |
| `isFatal` | `true` when `recommendedAction != NONE` or on `NVHVDcgmConnectivityFailure` / `NVHVGpuDcgmCollectionFailure`; `false` on `NONE` and healthy events |
| `recommendedAction` | First step of NVHV's action (`reset_gpu` → `COMPONENT_RESET`; `restart_os` → `RESTART_VM`; `monitor` → `NONE`; others → `CONTACT_SUPPORT`), overridden by `dcgm.actionOverrides` (`COMPONENT_RESET` falls back to `RESTART_VM` without `GPU_UUID`); `NONE` on healthy events |
| `processingStrategy` | `dcgm.processingStrategy`, or `nvhv-health-monitor.processingStrategy` when unset |
| `metadata.chassis_serial` | From `gpu_metadata.json` when present |

### Action Overrides and Suppression

- **Action overrides (**`dcgm.actionOverrides`**).** No `dcgmerrorsmapping.csv` table is maintained in `nvhv-health-monitor` (matching [ADR-081](081-xid-detection-in-nvhv-monitor.md)). Operators customize individual codes in either direction (fatal or non-fatal `NONE`) through the Helm map `dcgm.actionOverrides: {}` using key format `DCGM_FR_<NAME>` or `DCGM_FR_<NAME>:FAIL` for `FAIL` and `DCGM_FR_<NAME>:WARN` for `WARN`, mapped to a `RecommendedAction` (`isFatal` follows the resulting action: `true` for non-`NONE`, `false` for `NONE`; invalid entries fail startup).
- **Suppression (**`dcgm.suppressedErrorCodes`**).** Dropped codes count as absent and increment `nvhv_health_monitor_dcgm_suppressed_incidents_total`. Entries support plain code names (matched by code number across `CLOCK_THROTTLE_*` and `CLOCKS_EVENT_*` aliases) and optional `:WARN` / `:FAIL` severity suffixes (matching `gpu-health-monitor`); defaults suppress power/thermal throttling and NVLink BER noise (listed in the Helm values below).

### State and Recovery

- **Commit order and escalation.** Active fault state stays in memory per `(GPU_UUID, checkName)` and commits only after `platform-connectors` accepts the batch, with unhealthy events preceding healthy events (`isHealthy: false` before `isHealthy: true`). A code escalating from non-fatal `WARN` to fatal `FAIL` (or changing action) always publishes the fatal event, and an active fatal fault never downgrades to `WARN` until `PASS`.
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
      M->>S: Persist active outage and raising strategy
    end
  else DCGM responds with per-GPU verdicts
    N-->>M: Per-GPU dcgm_health verdicts
    M->>P: HEALTHY NVHVDcgmConnectivityFailure (baseline or recovery)
    M->>S: Clear persisted outage state
    opt Single GPU fails collection for 5m
      M->>P: UNHEALTHY NVHVGpuDcgmCollectionFailure (PCI, GPU_UUID, CONTACT_SUPPORT)
    end
  end
```

- **Timeout hierarchy.** NVHV sensor timeout (`60s`) < NVHV `--request-timeout` (`120s`) < monitor `--request-timeout` (`160s`) < NVHV `--stuck-call-deadline` (`10m`). Slow or wedged `go-dcgm` calls return structured DCGM errors or `collection_source_busy` rather than `NVHVUnreachable`.
- **Outage invariants.** `collectionFailureThreshold` (default `5m`) absorbs post-boot `nv-hostengine` startup and rolling restarts. Outage timers stay in memory so `nvhv` sidecar restarts do not reset them while node reboots start a clean `5m` grace window. Persisting active outages and their raising `processingStrategy` under `stateHostPath` ensures outages clear under the strategy that raised them, and a continuing `STORE_ONLY` outage republishes under `EXECUTE_REMEDIATION` on cutover. `NVHVGpuDcgmCollectionFailure` clears once the affected GPU collects cleanly; the first clean DCGM poll after startup emits a healthy `NVHVDcgmConnectivityFailure` baseline.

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
    # Optional map overriding NVHV actions (and resulting isFatal) per code and severity.
    # Key format: "DCGM_FR_<NAME>" (targets FAIL), "DCGM_FR_<NAME>:FAIL", or "DCGM_FR_<NAME>:WARN".
    # Example:
    #   DCGM_FR_NVLINK_ERROR_CRITICAL: NONE
    #   "DCGM_FR_CORRUPT_INFOROM:WARN": COMPONENT_RESET
    actionOverrides: {}
```

- **Chart contract and guards:**
  - Always mount NVHV's ConfigMap disabling the three continuous DCGM metric checks, and mount `global.metadataPath` read-only into `nvhv-health-monitor` (shared with [ADR-081](081-xid-detection-in-nvhv-monitor.md)).
  - When `dcgm.enabled` is `false`, omit `HV_DCGM_ADDRESS`, `hostNetwork`, and `dcgm.version` node selection so Xid-only deployments work in every `global.dcgm.mode`.
  - When `dcgm.enabled` is `true`, require 4.x `nvsentinel.dgxc.nvidia.com/dcgm.version` node selection matching `gpu-health-monitor` (without letting user `affinity` drop it; `external-hostengine` requires manual `4.x` node labels), set `HV_DCGM_ADDRESS` (plus `hostNetwork` in `external-hostengine` mode), enable NVHV's `dcgm_health_*` checks with sampling aligned to `pollInterval` (`max_keep_age_seconds: 300`), and expose an optional `nvhv.livenessProbe`.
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

- Default `STORE_ONLY` lets operators validate events before switching `dcgm.processingStrategy` to `EXECUTE_REMEDIATION`.
- `collectionFailureThreshold` (`5m`) and persisted outage state quarantine the node under `EXECUTE_REMEDIATION` (`NVHVDcgmConnectivityFailure`, `CONTACT_SUPPORT`) on stuck `go-dcgm` calls, while optional `nvhv.livenessProbe` restarts the wedged sidecar after `--stuck-call-deadline`; when the probe is unset, a stuck call blocks NVHV checks until it returns or the sidecar restarts.
- Pinning `nvhv.image` to the oldest `nv-hostengine` within DCGM's two-minor `client <= hostengine` window (such as `4.7.0` for `4.7.x`/`4.8.x`, or `4.5.0` for `4.5.x`/`4.6.x`) avoids `DCGM_ST_FUNCTION_NOT_FOUND` and wire mismatches.

## Alternatives Considered

### Reuse `gpu-health-monitor` Check Names or Emit Cross-Agent Recoveries

**Rejected** because: shared check names overwrite node conditions across monitors during rollouts and prevent cleaning up retired `Gpu*` conditions by name, and emitting healthy events under `agent: "gpu-health-monitor"` falsifies event provenance.

## Notes

- NVHV evaluates `dcgm_health_*` on its supported GPU architectures (`A100`, `H100`, `H200`, `B200`, `B300`, `GB200`, `GB300`, `VR`) and connects only to an external or operator `nv-hostengine` (not `embedded-mode`).
- This ADR deploys one cluster-wide `nvhv.image` (covering hostengine versions within DCGM's two-minor `client <= hostengine` window).
- **Future direction:** This ADR integrates the seven passive GPU DCGM health watches that NVHV provides. Follow-up ADRs cover moving remaining `gpu-health-monitor` checks and features into `nvhv-health-monitor` so operators can switch cleanly between the two monitors without running both.

## References

- [#2659](https://github.com/NVIDIA/NVSentinel/issues/2659) — DCGM check support in `nvhv-health-monitor`
- [ADR-020: NVSentinel Support for GPU Reset](020-nvsentinel-gpu-reset.md)
- [ADR-021: Configuration — Health Event Property Overrides](021-health-event-property-overrides.md)
- [ADR-025: Health Event Processing Strategy](025-processing-strategy-for-health-checks.md)
- [ADR-044: GPU Health Monitor — DCGM Source Modes](044-dcgm-source-modes.md)
- [ADR-076: Health Monitors — Integration with NVHV](076-integration-with-nvhv.md)
- [ADR-078: DCGM — Unified Version-Lane Client Selection for DCGM 4.x and Later](078-dcgm-runtime-client-selection.md)
- [ADR-079: Health Monitors — Health Monitors Own Device Recovery](079-device-neutral-recovery.md)
- [ADR-081: Health Monitors — Xid Detection in nvhv-health-monitor](081-xid-detection-in-nvhv-monitor.md)
- [NVHV (Health Validation) repository](https://github.com/dsx-ai-factory/health-validation)
