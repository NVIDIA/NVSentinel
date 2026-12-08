# ADR-078: DCGM — Unified Version-Lane Client Selection for DCGM 4.x and Later

Status: Proposed (tracking issues [#2446](https://github.com/NVIDIA/NVSentinel/issues/2446), [#2447](https://github.com/NVIDIA/NVSentinel/issues/2447), [#2448](https://github.com/NVIDIA/NVSentinel/issues/2448)). Extends [ADR-044](044-dcgm-source-modes.md) (and supersedes the `embedded-mode` hostengine owner) to a unified per-lane client design across `gpu-health-monitor`, `preflight`, and `lifecycle-manager`. Covers DCGM 4.x and later.

## Context

Three NVSentinel components connect to the DCGM hostengine (`nv-hostengine`) on each GPU node:

| Component | Workload | DCGM interface | Current client |
|---|---|---|---|
| `gpu-health-monitor` | DaemonSet (long-running) | Python bindings (`libdcgm`) | Per-lane image (`-dcgm-4.x`, 4.7.0) |
| `preflight-dcgm-diag` | Init container ([ADR-026](026-preflight-checks.md)) | Python bindings (`libdcgm`) | Single pinned image (4.7.0) |
| `lifecycle-manager` `dcgm-diag-test` | Validation Job ([ADR-049](049-node-validation.md)) | `dcgmi diag --run 2 --json` | Stock DCGM 4.7.0 image |

In `operator-service` and `external-hostengine` modes ([ADR-044](044-dcgm-source-modes.md)), the GPU Operator or host OS controls the hostengine version. NVSentinel upgrades on its own schedule and often moves ahead of cluster hostengines, while rolling GPU Operator upgrades run different hostengine versions on different nodes inside the same cluster.

DCGM's compatibility contract ([DCGM product lifecycle](https://github.com/NVIDIA/DCGM/blob/master/docs/support_EOL.md)) works in one direction within major version 4.x:

- `client <= hostengine` **(supported):** Newer 4.x hostengines accept requests from older 4.x clients across minor releases (DCGM supports two minor releases at a time, up to one year).
- `client > hostengine` **(not guaranteed):** A newer 4.x client talking to an older hostengine (such as DCGM 4.5.2) fails in two ways:
  - **Version mismatch (**`DCGM_ST_VER_MISMATCH`**,** `-12`**):** The 4.8.0 `dcgmi diag` CLI sends `dcgmRunDiag_version12` (wire v14), which every hostengine older than 4.8.0 rejects with `-12`. Stock `dcgm:4.7.0-ubuntu24.04` completes `dcgmi diag --run 2 --json` against `4.5.2` because wire v14 was introduced in `4.8.0`.
  - **Missing-function errors (**`DCGM_ST_FUNCTION_NOT_FOUND`**):** Newer 4.x Python clients (4.7.0 and 4.8.0 against `4.5.2`) fail with `DCGM_ST_FUNCTION_NOT_FOUND` on `GetGpuAttributes` and `dcgmEntitiesGetLatestValues`.

Today, only `gpu-health-monitor` uses per-lane images selected by `nvidia-labeler`'s `nvsentinel.dgxc.nvidia.com/dcgm.version` node label ([ADR-077](077-nvidia-labeler.md)). `lifecycle-manager` hardcodes one image in `ValidationConfiguration`, and `preflight` injects its DCGM init container at pod admission — before Kubernetes schedules the pod onto a node — so it cannot know which DCGM version runs on that node.

We evaluated four architectures:

- **Architecture A (chosen):** Single node-local DCGM gRPC proxy DaemonSet (`nvsentinel-dcgm-proxy`) over a Unix Domain Socket (UDS), per DCGM version lane.
- **Architecture B:** Per-component version-lane images with a `preflight` gate and post-scheduling Job.
- **Architecture C:** Single clean image per component with a cluster-wide Helm version pin.
- **Architecture D:** Multi-client bundling inside one image (`dcgm-select`).

## Decision

Adopt **Architecture A (Node-Local DCGM Proxy DaemonSet)**: add `nvsentinel-dcgm-proxy`, a per-lane DaemonSet selected by `nvidia-labeler`'s `nvsentinel.dgxc.nvidia.com/dcgm.version` node label (driven by configurable CEL rules).

- **Single DCGM client per node:** `nvsentinel-dcgm-proxy` builds on the lane's official NVIDIA DCGM base image (`4.7.0-ubuntu24.04` for `4.x` covering `< 4.8.0`, and `4.8.0-ubuntu24.04` for `48.x` covering `>= 4.8.0`) and serves a minimal gRPC API (`DCGMProxy`) over a node-local Unix Domain Socket (`/var/run/nvsentinel-dcgm-proxy.sock`, backed by `hostPath: /var/run/nvsentinel`, matching `platform-connectors`).
- **DCGM-free consumers:** `gpu-health-monitor`, `preflight-dcgm-diag`, and `lifecycle-manager`'s `dcgm-diag-test` call `nvsentinel-dcgm-proxy` over the UDS instead of linking DCGM directly (`preflight-dcgm-diag` retains lightweight `pynvml` only to discover its container's allocated GPU UUIDs).
- **Embedded mode:** `nvsentinel-dcgm-proxy` hosts the single embedded hostengine on the node ([ADR-044](044-dcgm-source-modes.md)).

## Implementation

### Architecture overview

```mermaid
flowchart LR
    L["nvidia-labeler<br/>(writes dcgm.version)"]

    subgraph Node["GPU Node (example: lane 4.x)"]
        GHM["gpu-health-monitor<br/>(DaemonSet)"]
        Check["preflight-dcgm-diag<br/>(Pod initContainer)"]
        LCM["dcgm-diag-test<br/>(Validation Job)"]

        Proxy["nvsentinel-dcgm-proxy<br/>(per-lane DaemonSet · DCGMProxy gRPC/UDS)"]

        HE["DCGM hostengine<br/>(:5555)"]
    end

    GHM -- "GetInventory, CheckHealth, GetFieldValues<br/>(gRPC over UDS)" --> Proxy
    Check -- "RunDiagnostic(gpu_uuids)<br/>(gRPC over UDS)" --> Proxy
    LCM -- "RunDiagnostic(all_gpus=true)<br/>(gRPC over UDS)" --> Proxy

    L -. "dcgm.version" .-> Node

    Proxy -- "DCGM bindings" --> HE

    classDef existing fill:#F1F5F9,stroke:#64748B,stroke-dasharray:4 3,color:#0F172A,stroke-width:1px
    classDef modified fill:#FFFBEB,stroke:#D97706,color:#451A03,stroke-width:1.5px
    classDef added fill:#F0FDF4,stroke:#16A34A,color:#052E16,stroke-width:2px

    style Node fill:#F8FAFC,stroke:#CBD5E1,color:#334155,stroke-width:1px

    class HE existing
    class L,GHM,Check,LCM modified
    class Proxy added
```

*Legend — dashed slate: existing (unchanged) · soft amber: modified existing component · bold green: new component (*`nvsentinel-dcgm-proxy`*).*

Because DCGM enforces version compatibility in the wire protocol between `libdcgm` and `nv-hostengine`, placing `libdcgm` inside one per-lane DaemonSet (`nvsentinel-dcgm-proxy`) decouples every other NVSentinel component from DCGM versions while keeping `preflight-dcgm-diag` as a direct init container and serializing diagnostics per node.

### 1. NVIDIA labeler: configurable CEL version lanes ([#2508](https://github.com/NVIDIA/NVSentinel/pull/2508))

`nvidia-labeler` replaces hardcoded DCGM image regexes with an ordered `global.dcgm.versionLanes` list in `distros/kubernetes/nvsentinel/values.yaml` (passed to `nvidia-labeler` via `--dcgm-version-lanes-config-file`). Placing the single list under `global.dcgm` lets `nvidia-labeler`, `nvsentinel-dcgm-proxy`, and `gpu-health-monitor` share one source of truth across Helm subcharts and prevents drift where a node receives a lane label without a matching proxy DaemonSet. The first matching CEL semver expression sets `nvsentinel.dgxc.nvidia.com/dcgm.version` on the node, parsing only the numeric `major.minor.patch` prefix of the DCGM image tag (`expression` can be omitted for externally labeled nodes or to pre-deploy a proxy DaemonSet before enabling labeling):

```yaml
global:
  dcgm:
    versionLanes:
      - label: "4.x"
        expression: "version.major() == 4 && version.isLessThan(semver('4.8.0'))"
      - label: "48.x"
        expression: "version.major() == 4 && !version.isLessThan(semver('4.8.0'))"
```

- **Non-operator modes:** With `--assume-dcgm-available` (`external-hostengine` and `embedded-mode`), `nvidia-labeler` preserves every configured lane label instead of only `4.x`. In `operator-service` mode, both `nvidia-dcgm` and `nvidia-dcgm-dra` pods are matched.
- **ADR-040 / ADR-070 / ADR-077 alignment:** `nvsentinel.dgxc.nvidia.com/managed=false` still removes `dcgm.version` (evicting `nvsentinel-dcgm-proxy` and `gpu-health-monitor` during External Remediation Requests), and all DCGM logic stays inside `nvidia-labeler` rather than the vendor-neutral core `labeler`.

### 2. Node-local DCGM proxy (`nvsentinel-dcgm-proxy`)

The `nvsentinel-dcgm-proxy/` Python module builds one image per lane (`<tag>-dcgm-<lane>`) — `4.7.0-ubuntu24.04` for `-dcgm-4.x` (`< 4.8.0`, falling back to compatible field reads against `< 4.7.0` hostengines) and `4.8.0-ubuntu24.04` for `-dcgm-48.x` (`>= 4.8.0`).

- **DaemonSets and UDS:** Enabled by default (`global.dcgmProxy.enabled: true`; Helm fails to render if set to `false` while `gpu-health-monitor`, `preflight-dcgm-diag`, or the default `dcgm-diag-test` is enabled). Renders one `nvsentinel-dcgm-proxy-<lane>` DaemonSet per `.label` in `global.dcgm.versionLanes`. Each pod mounts `hostPath: /var/run/nvsentinel` at `/var/run` and serves gRPC on the fixed socket `unix:///var/run/nvsentinel-dcgm-proxy.sock`, matching `platform-connectors` so the proxy and all three callers never drift.
- **Lane transitions:** Required node-local `podAntiAffinity` across proxy pods ensures the old lane pod exits and releases the socket (and its embedded hostengine in `embedded-mode`) before a new lane pod schedules on the node.

#### gRPC API (`data-models/protobufs/dcgm_proxy.proto`)

Defines `service DCGMProxy` (Python stubs generated by `make protos-generate` into `nvsentinel-dcgm-proxy`, `gpu-health-monitor`, and `preflight-checks/dcgm-diag`; excluded from Go generation):

```protobuf
syntax = "proto3";
package datamodels;

service DCGMProxy {
  rpc GetInventory(GetInventoryRequest) returns (GetInventoryResponse);
  rpc CheckHealth(CheckHealthRequest) returns (CheckHealthResponse);
  rpc GetFieldValues(GetFieldValuesRequest) returns (GetFieldValuesResponse);
  rpc RunDiagnostic(RunDiagnosticRequest) returns (RunDiagnosticResponse);
}

// Inventory
message GetInventoryRequest {}
message GPU { int32 id = 1; string uuid = 2; string pci_bus_id = 3; string serial = 4; string vbios = 5; }
message GetInventoryResponse { repeated GPU gpus = 1; repeated int32 switch_ids = 2; repeated string health_watches = 3; int32 field_count = 4; }

// Health watches (raw DCGM system/error_code values + names preserve monitor filters and debounce)
message CheckHealthRequest { bool include_imex = 1; }
message HealthIncident { string watch = 1; uint32 system = 2; int32 health = 3; int32 error_code = 4; string error_code_name = 5; string message = 6; int32 entity_group_id = 7; int32 entity_id = 8; }
message CheckHealthResponse { repeated HealthIncident incidents = 1; bool complete = 2; }

// Field reads (thermal margin, power brake)
message GetFieldValuesRequest { int32 field_id = 1; int64 since_timestamp = 2; int32 update_interval_seconds = 3; }
message FieldSample { int32 gpu_id = 1; int64 timestamp = 2; int32 status = 3; bool is_int64 = 4; bool is_blank = 5; int64 value = 6; int32 sample_count = 7; }
message GetFieldValuesResponse { repeated FieldSample samples = 1; int64 next_timestamp = 2; }

// Diagnostics (exactly one of gpu_uuids or all_gpus=true must be set; empty dcgm_status means completed)
message RunDiagnosticRequest { int32 level = 1; repeated string gpu_uuids = 2; bool all_gpus = 3; }
enum DiagnosticStatus { DIAGNOSTIC_STATUS_UNSPECIFIED = 0; DIAGNOSTIC_STATUS_PASS = 1; DIAGNOSTIC_STATUS_SKIP = 2; DIAGNOSTIC_STATUS_WARN = 3; DIAGNOSTIC_STATUS_FAIL = 4; DIAGNOSTIC_STATUS_NOT_RUN = 5; }
message DiagnosticResult { string test_name = 1; DiagnosticStatus status = 2; string gpu_uuid = 3; int32 error_code = 4; string error_code_name = 5; string error_message = 6; }
message RunDiagnosticResponse { repeated DiagnosticResult results = 1; string dcgm_status = 2; }
```

#### Proxy runtime contracts

- **Session and diagnostic isolation:** Health checks and field reads share one DCGM session (cleaning only proxy-owned stale groups on connect so older direct monitors keep working during upgrades). Diagnostics use a separate DCGM connection and a per-node lock so long runs never delay monitoring or collide with `DCGM_ST_IN_USE`. Requests must set either `all_gpus=true` with empty `gpu_uuids` or `all_gpus=false` with non-empty `gpu_uuids` (failing closed with `INVALID_ARGUMENT` otherwise, or on unknown UUIDs mapped against `nv-hostengine`).
- **Bounded concurrency, queue timeout, and cancellation:** The proxy caps concurrent diagnostic RPCs so bursts cannot starve `gpu-health-monitor` and returns `RESOURCE_EXHAUSTED` (reserving `UNAVAILABLE` for transport or hostengine outages) when either the concurrency cap is full or the bounded lock queue timeout (`global.dcgm.diagnosticQueueTimeoutSeconds`) expires. The per-level diagnostic execution deadline starts only after lock acquisition; exceeding it stops the diagnostic and returns `DEADLINE_EXCEEDED`. Active cancellations stop the running diagnostic cleanly before closing the handle; external diagnostics already running return `DCGM_ST_DIAG_ALREADY_RUNNING` in `dcgm_status` for caller-controlled retries rather than being stopped by the proxy.
- **Embedded-mode hang detection:** In `embedded-mode`, health, field, and inventory calls are bounded by `gpu-health-monitor`'s `ProbeDeadlineSeconds` (`45s` default, `0` disables) passed per RPC via gRPC metadata (no separate proxy timeout knob). Exceeding the deadline returns `DEADLINE_EXCEEDED` with trailing metadata `dcgm-embedded-hang: true` and marks the proxy's liveness probe unhealthy so kubelet restarts the wedged embedded hostengine.

#### Security boundary

- **Socket isolation:** Only processes on the node with `/var/run/nvsentinel` mounted can connect. `preflight` injects that mount (`nvsentinel-socket`) only into its check init containers and validates the volume at admission (see §5), matching and hardening `platform-connectors`'s `/var/run/nvsentinel/nvsentinel.sock` boundary.
- **Scope of** `RunDiagnostic`**:** While `GetInventory`, `CheckHealth`, and `GetFieldValues` are strictly read-only, `RunDiagnostic` (levels 2–4) runs active CUDA/memory/PCIe stress tests on target GPUs. Multi-tenant clusters rely on standard admission policies (blocking untrusted tenant pods from manually mounting `/var/run/nvsentinel`) rather than duplicating authN/authZ inside the proxy. Tenants with `pods/exec` permission into the running `preflight-dcgm-diag` init container share the same accepted trust boundary as `nvsentinel.sock` and raw `nvidia-dcgm:5555` today.

#### DCGM source modes ([ADR-044](044-dcgm-source-modes.md))

`nvsentinel-dcgm-proxy` reads the DCGM source from `global.dcgm`:

| Mode | Proxy behavior |
|---|---|
| `operator-service` (default) | Tries `nvidia-dcgm-dra.gpu-operator.svc:5555`, then `nvidia-dcgm.gpu-operator.svc:5555` in order on every connect. |
| `external-hostengine` | Sets `hostNetwork: true` (`dnsPolicy: ClusterFirstWithHostNet`) and connects to `global.dcgm.externalHostengine` (`localhost:5555`). |
| `embedded-mode` | Runs the single embedded hostengine in the proxy pod (`privileged: true`; uses `nvsentinel-dcgm-proxy.runtimeClassName` defaulting to `"nvidia"`, or omits it and attaches a DRA admin-access `ResourceClaimTemplate` when `global.gpuDraEnabled` is `true`, moving DRA embedded-mode ownership from `gpu-health-monitor`); diagnostics connect over loopback (`global.dcgm.embedded.{endpoint,port}`). |

- **GPU reset and driver teardown (`nvidia.com/gpu.deploy.client`):** Only `embedded-mode` opens `/dev/nvidia*` device handles inside `nvsentinel-dcgm-proxy`, so the `nvidia.com/gpu.deploy.client` required `nodeAffinity` (`In ["true"]` or `DoesNotExist`) applies to both `nvsentinel-dcgm-proxy` and `gpu-health-monitor` in `embedded-mode`. Janitor `GPUReset` and GPU Operator driver/MIG pauses therefore evict both pods together before resetting or unloading GPUs, avoiding false `GpuDcgmConnectivityFailure` events during planned teardown; `operator-service` and `external-hostengine` hold no GPU device handles and need no teardown.

### 3. GPU health monitor (`gpu-health-monitor`) ([#2446](https://github.com/NVIDIA/NVSentinel/issues/2446))

```mermaid
sequenceDiagram
    autonumber
    participant GHM as gpu-health-monitor (Node X)
    participant Proxy as nvsentinel-dcgm-proxy (Node X)
    participant DCGM as DCGM Hostengine (Node X)
    participant PC as platform-connectors

    GHM->>Proxy: gRPC GetInventoryRequest over /var/run/nvsentinel-dcgm-proxy.sock (wait_for_ready=True)
    Proxy->>DCGM: Discover GPUs, NVSwitches, watches, vBIOS
    DCGM-->>Proxy: Inventory
    Proxy-->>GHM: GetInventoryResponse (gpus, switch_ids, health_watches)
    loop Every PollIntervalSeconds (15s default)
        GHM->>Proxy: gRPC CheckHealthRequest(include_imex) and GetFieldValuesRequest(field_id, since_timestamp)
        Proxy->>DCGM: dcgmHealthCheck and dcgmGetValuesSince_v2
        DCGM-->>Proxy: Incidents + field samples
        Proxy-->>GHM: CheckHealthResponse (incidents, complete) + GetFieldValuesResponse
        GHM->>PC: Publish HealthEvents over /var/run/nvsentinel.sock
    end
```

Consolidates to a single lane-agnostic `gpu-health-monitor` DaemonSet and one shared image across all DCGM lanes, dropping DCGM bindings, GPU access, DCGM host-driver volume mounts, `hostNetwork`, and privileges in all modes. Schedules via required `nodeAffinity` (`nvsentinel.dgxc.nvidia.com/dcgm.version` `In` the `.label` values of `global.dcgm.versionLanes`), so it runs only on nodes backed by a configured proxy lane (and still evicts when `nvsentinel.dgxc.nvidia.com/managed=false` removes `dcgm.version`) without restarting when a node changes lanes.

- **Startup, restarts, and reconnects:** Preserves field cursors across reconnects so samples are never double-counted, and waits up to 5 minutes (`300s`) at pod startup for `/var/run/nvsentinel-dcgm-proxy.sock` so cold proxy image pulls on upgrade or boot do not cordon healthy nodes. Drops local `ProbeWatchdog` (bounded gRPC timeouts replace unguarded C calls), calls the proxy with `wait_for_ready=True`, and retries transport-interrupted read RPCs within a `ProbeDeadlineSeconds + 10s` (`55s` default) budget — absorbing both pre-connect and mid-RPC proxy restarts while reporting `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`) after the budget expires (and surfacing `UNAVAILABLE` immediately when the proxy is up but DCGM is unreachable).
- **Embedded-mode hang signal:** Passes `ProbeDeadlineSeconds` per RPC via gRPC metadata. When any RPC returns `dcgm-embedded-hang: true`, `gpu-health-monitor` emits only `GpuDcgmUnresponsive` (`DCGM_PROBE_HANG`, `RESTART_BM`, honoring `probeStoreOnly`) and aborts that poll cycle.

### 4. Lifecycle manager (`lifecycle-manager`) ([#2448](https://github.com/NVIDIA/NVSentinel/issues/2448))

```mermaid
sequenceDiagram
    autonumber
    participant LM as lifecycle-manager
    participant Job as dcgm-diag-test Job (Node X)
    participant Proxy as nvsentinel-dcgm-proxy (Node X)
    participant DCGM as DCGM Hostengine (Node X)

    LM->>Job: Create node-pinned Job (preflight-dcgm-diag --all-gpus --level 2, mounts /var/run/nvsentinel)
    Job->>Proxy: gRPC RunDiagnosticRequest(level=2, all_gpus=true) over /var/run/nvsentinel-dcgm-proxy.sock
    Proxy->>Proxy: Acquire per-node diagnostic lock
    Proxy->>DCGM: RunDiagnostic on all GPUs of Node X
    DCGM-->>Proxy: Diagnostic results
    Proxy-->>Job: RunDiagnosticResponse (results, dcgm_status)
    Job-->>LM: Exit 0 (pass), 1 (GPU failure), or 2 (incomplete)
```

- Default `dcgm-diag-test` runs the single lane-agnostic, DCGM-free `preflight-dcgm-diag` image in `--all-gpus --level 2` mode over the proxy UDS — avoiding both a second `RunDiagnostic` CLI and pulling a multi-GB lane proxy image onto validation nodes. Retries incomplete diagnostics and `UNAVAILABLE` (including a missing socket during rollout) within the Job's existing retry budget and `activeDeadlineSeconds`, treating `RESOURCE_EXHAUSTED` as incomplete.

### 5. Preflight (`preflight` + `preflight-dcgm-diag`) ([#2447](https://github.com/NVIDIA/NVSentinel/issues/2447))

```mermaid
sequenceDiagram
    autonumber
    participant Pod as User GPU Pod
    participant PF as preflight Deployment
    participant Check as preflight-dcgm-diag
    participant Proxy as nvsentinel-dcgm-proxy (Node X)
    participant DCGM as DCGM Hostengine (Node X)

    Pod->>PF: Pod CREATE (mutating webhook, before scheduling)
    PF-->>Pod: Inject preflight-dcgm-diag + existing /var/run/nvsentinel mount
    Note over Pod,DCGM: Pod scheduled to Node X and GPUs allocated by kubelet (device plugin or DRA)
    Check->>Check: Discover container GPU UUIDs with pynvml
    alt No GPU UUIDs discovered
        Check->>Check: Skip proxy, publish fatal unhealthy HealthEvent, exit 1 (0 in STORE_ONLY)
    else One or more GPU UUIDs discovered
        Check->>Proxy: gRPC RunDiagnosticRequest(level, gpu_uuids, all_gpus=false) over /var/run/nvsentinel-dcgm-proxy.sock
        Proxy->>Proxy: Acquire per-node diagnostic lock
        Proxy->>DCGM: Map gpu_uuids to DCGM GPU IDs, RunDiagnostic(allocated GPUs only)
        DCGM-->>Proxy: Diagnostic results
        Proxy-->>Check: RunDiagnosticResponse (results, dcgm_status)
        Check->>Check: Publish HealthEvents to platform-connectors, exit 0 or 1
    end
```

- **Webhook socket guard:** `preflight-dcgm-diag` reuses the existing `nvsentinel-socket` mount shared by injected preflight check init containers. At admission, `preflight`'s webhook refuses any pod defining a non-matching `nvsentinel-socket` volume or where any user container or user init container declares a `volumeMount` referencing `nvsentinel-socket`, preventing workloads from spoofing or hijacking the socket volume.
- **Check client:** Drops DCGM bindings while keeping lightweight `pynvml` to discover its container's real physical GPU UUIDs (works for both device-plugin and DRA allocations on any Kubernetes version, fixing `main`'s container-local index bug). When GPUs are discovered, it waits up to 5 minutes (`300s`) for proxy socket readiness so normal proxy restarts, lane transitions, and image pulls do not quarantine healthy nodes, calls `RunDiagnostic` with an outer RPC deadline exceeding `queue_timeout + execution_deadline` so proxy cancellation completes before the check exits, treats `RESOURCE_EXHAUSTED` as non-fatal (`is_fatal=false`, `RecommendedAction=NONE`, exit `0`) so contention never cordons a healthy node, and fails without retrying on `DEADLINE_EXCEEDED`.

### Adding a future DCGM release

1. Build and publish the new `nvsentinel-dcgm-proxy` lane image on the official NVIDIA DCGM base release of the lane (for example `-dcgm-5.x`, pinning the lowest DCGM release of that lane).
2. Add the lane to `global.dcgm.versionLanes` (first matching rule wins) and run `helm upgrade`. In `external-hostengine` and `embedded-mode`, apply the new lane label to nodes only after the `nvidia-labeler` rollout completes. As `nvidia-labeler` relabels nodes, the proxy's node-local `podAntiAffinity` ensures each old lane pod exits and unlinks `/var/run/nvsentinel-dcgm-proxy.sock` before the new lane pod schedules and binds it.
3. Remove retired lanes from `global.dcgm.versionLanes` once clusters move past them.

No changes are needed in `gpu-health-monitor`, `preflight`, or `lifecycle-manager`.

### Backwards compatibility and upgrade

| Surface | Change and upgrade behavior |
|---|---|
| **Protobuf** | Adds `dcgm_proxy.proto`; no existing message changes. |
| **First upgrade handoff** | New `gpu-health-monitor` pods carry label `nvsentinel.nvidia.com/dcgm-proxy-client: "true"`. Both `gpu-health-monitor` (all modes, protecting `/var/run/statefile` and `gpu-inventory.json`) and `nvsentinel-dcgm-proxy` (`embedded-mode`, preventing dual hostengines) set required node-local `podAntiAffinity` against legacy `gpu-health-monitor-dcgm-4.x` pods lacking that label, waiting until each terminating legacy pod exits. Old `preflight`-admitted pods keep running directly (`DCGM_HOSTENGINE_ADDR` retained for pinned legacy images). |
| **DaemonSet names** | `gpu-health-monitor-dcgm-4.x` is renamed once to `gpu-health-monitor` so it is lane-agnostic and does not churn on DCGM lane changes (pod labels, metrics, and Helm values stay unchanged; scripts or alerts referencing `daemonset/gpu-health-monitor-dcgm-4.x` update to `daemonset/gpu-health-monitor`, called out in release notes). `nvsentinel-dcgm-proxy-<lane>` is a new DaemonSet. |
| **Embedded-mode hang signal** | Preserves `GpuDcgmUnresponsive` (`RESTART_BM`, honoring `probeStoreOnly`) when the proxy detects an in-process hang; proxy crashes or stalls before responding fall back safely to `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`). |
| **Metrics** | Adds `dcgm_proxy_requests_total` and `dcgm_proxy_request_duration_seconds` on `nvsentinel-dcgm-proxy`. |
| **Rollback** | Because legacy `gpu-health-monitor-dcgm-4.x` lacks `podAntiAffinity` against new pods (and legacy `nvidia-labeler` strips `48.x` labels in non-operator modes), stop/delete the new `nvsentinel-dcgm-proxy-*` and `gpu-health-monitor` DaemonSets and relabel `48.x` nodes to `4.x` in `external-hostengine` / `embedded-mode` before running `helm rollback`. |

**Fail-fast migration for legacy settings:** Standard umbrella-chart installs (using defaults or `global.dcgm.*`) upgrade with no changes. Three legacy edge cases fail fast with explicit migration messages instead of silently taking no effect:

1. **Chart-local DCGM endpoints (`gpu-health-monitor.dcgm.*`):** Previously used as a fallback when `global.dcgm.*` was unset (for example, standalone subchart installs). Because `nvsentinel-dcgm-proxy` cannot read `gpu-health-monitor` subchart values, customizing a `gpu-health-monitor.dcgm.{service,externalHostengine,embedded}` endpoint or port without setting the matching `global.dcgm.*` key fails `helm upgrade` with instructions to move it to `global.dcgm.*` (once `global.dcgm.*` is set, the old key can stay).
2. **Custom `embedded-mode` RuntimeClass and host-driver mounts:** `nvsentinel-dcgm-proxy` defaults to `runtimeClassName: nvidia` in `embedded-mode` (omitted when `global.gpuDraEnabled` is `true`) and exposes `additionalVolumeMounts` / `additionalHostVolumes` for custom host driver paths (such as `/home/kubernetes/bin/nvidia` on GKE COS). A non-empty `gpu-health-monitor.runtimeClassName` other than `nvidia` (when `global.gpuDraEnabled` is `false`), or `gpu-health-monitor.additionalVolumeMounts` / `additionalHostVolumes` in `embedded-mode`, fails `helm upgrade` with instructions to move it to `nvsentinel-dcgm-proxy`.
3. **Direct-DCGM CLI invocation (`--dcgm-addr` only):** Because `gpu-health-monitor` removes DCGM bindings, running the new image against an old manifest that passes only `--dcgm-addr` (without `--dcgm-proxy-socket`) exits with an error; chart and image upgrade together. When `--dcgm-proxy-socket` is present, `--dcgm-addr` is accepted and ignored with a warning.

## Rationale

- **One version-coupled component instead of three:** Only `nvsentinel-dcgm-proxy` links `libdcgm` and ships per-lane images.
- **Diagnostic serialization and ADR-044 parity:** Per-node diagnostic serialization ([#1363](https://github.com/NVIDIA/NVSentinel/issues/1363)), UUID-accurate GPU targeting, and single-hostengine `embedded-mode` ([NVIDIA/DCGM#108](https://github.com/NVIDIA/DCGM/issues/108#issuecomment-1726524254)) live in one small component.

## Consequences

### Positive

- New DCGM lanes update one image instead of three, and follow-up Dockerfile cleanups can drop multi-GB DCGM bases from `gpu-health-monitor` and `preflight-dcgm-diag`.
- Concurrent diagnostics serialize per node instead of failing with `DCGM_ST_IN_USE`, and all three consumers work identically across `operator-service`, `external-hostengine`, and `embedded-mode` without `hostNetwork` on tenant pods or validation Jobs.

### Negative

- `nvsentinel-dcgm-proxy` sits on the data path of all three components; a proxy outage past `ProbeDeadlineSeconds + 10s` triggers `GpuDcgmConnectivityFailure`, `maxUnavailable: 5%` creates a brief rolling-upgrade gap per node, and an outage lasting through all `lifecycle-manager` Job retries (~30m) fails validation closed and leaves the node cordoned (matching `main` when `nvidia-dcgm` is unreachable). In `embedded-mode`, a proxy crash or stall before signaling a hang reports `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`) instead of `GpuDcgmUnresponsive` (`RESTART_BM`).
- Without per-caller authentication, any process permitted to mount `/var/run/nvsentinel` on a node can invoke `RunDiagnostic` on that node (still strictly narrower than unauthenticated `nvidia-dcgm:5555` today).

### Mitigations

- `wait_for_ready=True` absorbs normal rolling proxy restarts within `ProbeDeadlineSeconds + 10s`; bounded 5-minute startup socket waits across `gpu-health-monitor`, `preflight-dcgm-diag`, and `lifecycle-manager` absorb cold proxy image pulls on upgrade and boot.
- `preflight` mounts `/var/run/nvsentinel` only into injected preflight check init containers, never into workload containers, and standard cluster admission policies prevent untrusted pods from mounting host paths.

## Alternatives Considered

### Architecture B: Per-component version-lane images with preflight gate and Job

Run clean per-lane images independently in `gpu-health-monitor` (per-lane DaemonSets), `lifecycle-manager` (`imageByNodeLabel` on stock DCGM images), and `preflight` (a ~2–3 MB static Go `preflight-dcgm-gate` init container calling a new `preflight` controller HTTPS API that launches a node-pinned, lane-matched `preflight-dcgm-diag` Job).

**Pros:** Keeps `gpu-health-monitor` talking directly to `nv-hostengine` without a proxy on the health-monitoring path, and avoids `hostPath` on tenant pods.

**Not chosen** because it duplicates lane images and selection across three components, adds a gate binary, controller HTTPS API, Job startup hop, and pod-deletion edge cases, leaves concurrent diagnostics unserialized (`DCGM_ST_IN_USE`), and cannot support `embedded-mode` in `preflight` or `lifecycle-manager`.

### Architecture C: Single clean image per component + cluster-wide Helm version pin

Publish per-version images (`-dcgm-4.7`, `-dcgm-4.8`) and switch all components through one cluster-wide Helm value after GPU Operator upgrades finish.

**Pros:** Simplest to build — no per-lane DaemonSets, CEL lanes, or proxy.

**Rejected** because NVSentinel must support mixed-version clusters and automatic per-node transitions without manual Helm updates.

### Architecture D: Multi-client bundling inside one image (`dcgm-select`)

Bundle `dcgmi`, `libdcgm.so*`, and Python bindings from multiple DCGM images under `/opt/dcgm/<version>` and switch `LD_LIBRARY_PATH` / `PYTHONPATH` at startup.

**Pros:** Single image and DaemonSet per component with no label lag (~10 MB per extracted 4.x client set).

**Rejected** because copying unpackaged binaries breaks on upstream layout changes, complicates CVE/SBOM auditing, and hits DCGM's hardcoded 100 ms `dcgmi -v` probe timeout.

### Other alternatives raised during review

- **Raw TCP pass-through proxy on port 5555:** Rejected because DCGM's version checks live in the wire protocol between `libdcgm` and `nv-hostengine`; TCP pass-through keeps the caller's client library and cannot fix mismatches.
- **Embedded mode as default:** Rejected because GPU Operator (`nvidia-dcgm`) and host-managed clusters already run `nv-hostengine`, and NVIDIA does not support two hostengines on one host ([NVIDIA/DCGM#108](https://github.com/NVIDIA/DCGM/issues/108#issuecomment-1726524254)). `embedded-mode` stays opt-in under `nvsentinel-dcgm-proxy`.

### Proxy design alternatives

- **TCP Service + TLS +** `TokenReview` **+ kubelet/DRA ownership verification:** Not chosen for the initial design because UDS on `/var/run/nvsentinel` already narrows the surface compared to unauthenticated `nvidia-dcgm:5555` and matches `platform-connectors`'s existing socket model without adding cert-manager certs, CA ConfigMap sync, cluster-wide RBAC, root kubelet socket mounts, or an API-server dependency on the monitoring path. Can be added later as an opt-in mode if zero-`hostPath` namespaces require it.
- **Proxy only for** `preflight`**:** Leaves `gpu-health-monitor` and `lifecycle-manager` on per-lane images (two mechanisms for one problem).
- **Proxy in Go:** Requires cgo against `libdcgm` per lane instead of using the Python bindings already in each lane's DCGM image.
- **Surge rollout (**`maxSurge`**):** Old and new proxy pods share the hostengine and delete each other's entity groups on connect, and `maxSurge` cannot work with `hostNetwork` or `embedded-mode`.

## References

- [#2446](https://github.com/NVIDIA/NVSentinel/issues/2446), [#2447](https://github.com/NVIDIA/NVSentinel/issues/2447), [#2448](https://github.com/NVIDIA/NVSentinel/issues/2448) — DCGM 4.8.0 support across `gpu-health-monitor`, `preflight`, and `lifecycle-manager`.
- [#1363](https://github.com/NVIDIA/NVSentinel/issues/1363) — Serializing concurrent per-node DCGM diagnostics (`DCGM_ST_IN_USE`).
- [#2187](https://github.com/NVIDIA/NVSentinel/pull/2187), [#2508](https://github.com/NVIDIA/NVSentinel/pull/2508), [#2566](https://github.com/NVIDIA/NVSentinel/pull/2566) — `gpu-health-monitor` 4.8+ lane, configurable CEL version lanes, and `nvidia-labeler` split.
- [ADR-044](044-dcgm-source-modes.md), superseded in part: `embedded-mode` hostengine ownership moves from `gpu-health-monitor` to `nvsentinel-dcgm-proxy`.
- [ADR-001](001-health-event-detection-interface.md), [ADR-026](026-preflight-checks.md), [ADR-040](040-external-remediation-request.md), [ADR-049](049-node-validation.md), [ADR-052](052-deployment-platform-connector.md), [ADR-070](070-vendor-neutral-core.md), [ADR-077](077-nvidia-labeler.md).
- [NVIDIA/DCGM#108](https://github.com/NVIDIA/DCGM/issues/108#issuecomment-1726524254) — Running more than one `nv-hostengine` instance on a host.
- [DCGM product lifecycle](https://github.com/NVIDIA/DCGM/blob/master/docs/support_EOL.md), [DCGM changelog](https://docs.nvidia.com/datacenter/dcgm/latest/release-notes/changelog.html), [DCGM module version check](https://github.com/NVIDIA/DCGM/blob/master/modules/DcgmModule.cpp).
- [go-dcgm #144](https://github.com/NVIDIA/go-dcgm/pull/144) and [go-dcgm v1.4801.1](https://github.com/NVIDIA/go-dcgm/releases/tag/v1.4801.1).
- [NVIDIA GPU Operator Upgrade Guide](https://docs.nvidia.com/datacenter/cloud-native/gpu-operator/latest/upgrade.html) and [DCGM Exporter 4.9.0](https://github.com/NVIDIA/dcgm-exporter/releases/tag/v4.9.0).
