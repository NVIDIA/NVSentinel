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

    L -. "dcgm.version" .-> Proxy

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

### What exists today vs what changes

Node DCGM infrastructure (`nv-hostengine`) stays unchanged. The table below covers only the NVSentinel components that are added or modified:

| Component                                      | Today                                                                                                                                                                       | What changes                                                                                                                                                                                                                      | Why                                                                                                                                             |
| ---------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `nvsentinel-dcgm-proxy` *(new)*                | Does not exist.                                                                                                                                                             | Added as one per-lane DaemonSet (`nvsentinel-dcgm-proxy-<lane>`) serving gRPC on `/var/run/nvsentinel/nvsentinel-dcgm-proxy.sock`. Owns DCGM bindings, hostengine connections (including `embedded-mode`), and per-node diagnostic serialization. | Isolates DCGM version coupling into a single simple component on each GPU node.                                                                 |
| `nvidia-labeler`                               | Sets `dcgm.version` using hardcoded `4.x` image regexes.                                                                                                                    | Uses configurable CEL semver rules (`global.dcgm.versionLanes`) and preserves any configured lane in non-operator modes.                                                                                                          | Supports new DCGM lanes (such as `48.x`) through config with zero Go changes.                                                                   |
| `gpu-health-monitor`                           | Links DCGM bindings directly, hosts the embedded engine (`privileged`) in `embedded-mode`, and uses `hostNetwork` in `external-hostengine`.                                 | Single `gpu-health-monitor` DaemonSet and shared image, dropping DCGM bindings, GPU access, DCGM host-driver volume mounts, `hostNetwork`, and privileges in all modes. Calls `nvsentinel-dcgm-proxy` over `/var/run/nvsentinel`. | Decouples continuous monitoring from DCGM versions and removes duplicate hostengines.                                                           |
| `preflight` **(**`preflight-dcgm-diag`**)**    | Webhook injects `preflight-dcgm-diag` (which links DCGM `4.7.0` and `pynvml`) with `DCGM_HOSTENGINE_ADDR` and `/var/run/nvsentinel`, testing GPUs by container-local index. | `preflight` guards the injected `nvsentinel-socket` volume at admission; `preflight-dcgm-diag` drops DCGM bindings, reads its container's real GPU UUIDs with `pynvml`, and calls `RunDiagnostic(level, gpu_uuids, all_gpus=false)` over `/var/run/nvsentinel-dcgm-proxy.sock`. | Automatically uses the node's matching DCGM lane after scheduling, tests only its allocated GPU UUIDs, and needs no hostengine network access. |
| `lifecycle-manager` **(**`dcgm-diag-test`**)** | Runs a hardcoded stock `dcgm:4.7.0` Job (`dcgmi diag`) directly against `nv-hostengine`.                                                                                    | Mounts `/var/run/nvsentinel` and runs `nvsentinel-dcgm-proxy-diag` over the UDS.                                                                                                                                                  | Works across all DCGM lanes and all three [ADR-044](044-dcgm-source-modes.md) modes without per-lane Job image maps or `hostNetwork`.           |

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

The `nvsentinel-dcgm-proxy/` Python module builds one image per lane (`<tag>-dcgm-<lane>`) — two images for DCGM 4.x: `4.7.0-ubuntu24.04` for `-dcgm-4.x` (`< 4.8.0`) and `4.8.0-ubuntu24.04` for `-dcgm-48.x` (`>= 4.8.0`). Inside the `4.7.0` image, when talking to `< 4.7.0` hostengines (such as `4.5.2`), `GetFieldValues` reads fields with `dcgmGetValuesSince_v2` (never `dcgmEntitiesGetLatestValues`), and GPU identifier reads (`DCGM_FI_DEV_GPU_UUID`, `DCGM_FI_DEV_PCI_BUSID`, `DCGM_FI_DEV_SERIAL`, `DCGM_FI_DEV_VBIOS_VERSION`) fall back from `GetGpuAttributes` to `dcgmGetValuesSince_v2` on `DCGM_ST_FUNCTION_NOT_FOUND`.

- **DaemonSets and UDS:** Enabled by default (`global.dcgmProxy.enabled: true`; Helm fails to render if set to `false` while `gpu-health-monitor`, `preflight-dcgm-diag`, or the default `dcgm-diag-test` is enabled). Renders one `nvsentinel-dcgm-proxy-<lane>` DaemonSet per `.label` in `global.dcgm.versionLanes` (validating each lane as a DNS-1123 subdomain of at most 63 characters, so it is a valid node label value and `nvsentinel-dcgm-proxy-<lane>` is a valid DaemonSet name), with the lane label taking precedence over any user `nodeSelector` for the same key. Each pod mounts `hostPath: /var/run/nvsentinel` (`DirectoryOrCreate`) at `/var/run`, removes any stale socket file on startup, creates the fixed socket `unix:///var/run/nvsentinel-dcgm-proxy.sock` (`chmod 0666`, matching `platform-connectors`), and lets gRPC shutdown unlink it on exit. Using a fixed socket path inside `/var/run/nvsentinel` guarantees the proxy and all three callers never drift.
- **One proxy per node during lane transitions:** Every `nvsentinel-dcgm-proxy` DaemonSet sets a required node-local `podAntiAffinity` (`topologyKey: kubernetes.io/hostname`) matching `app.kubernetes.io/name=nvsentinel-dcgm-proxy` and `app.kubernetes.io/instance=<release>`. When `nvidia-labeler` switches a node's `dcgm.version` label between lanes (for example `4.x` to `48.x`), `kube-scheduler` keeps the new lane's pod `Pending` until the old lane's pod terminates and releases `/var/run/nvsentinel-dcgm-proxy.sock` (and its embedded hostengine in `embedded-mode`).
- **Graceful shutdown:** Sets `terminationGracePeriodSeconds: 45` (above the proxy's 30s gRPC stop grace) so active diagnostics stop, DCGM closes, and gRPC unlinks the socket before `SIGKILL`.

#### gRPC API (`data-models/protobufs/dcgm_proxy.proto`)

Defines `service DCGMProxy` (Python stubs generated by `make protos-generate` into `nvsentinel-dcgm-proxy`, `gpu-health-monitor`, and `preflight-checks/dcgm-diag`; excluded from Go generation):

| RPC | Callers | Semantics |
|---|---|---|
| `GetInventory` | `gpu-health-monitor` | Read-only node GPU/NVSwitch inventory, known watches, and field count |
| `CheckHealth` | `gpu-health-monitor` | Read-only health incidents (`complete=false` if DCGM's fixed-size incident array truncated results, preventing false recoveries) |
| `GetFieldValues` | `gpu-health-monitor` | Read-only newest field sample per GPU since `since_timestamp` |
| `RunDiagnostic` | `preflight-dcgm-diag`, `dcgm-diag-test` | Runs diagnostic on `gpu_uuids` (`all_gpus=false`) or all node GPUs (`all_gpus=true`); rejects invalid combinations with `INVALID_ARGUMENT` |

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

#### Proxy runtime behavior

- **Shared health/field session:** Health checks and field reads share one DCGM session and entity group at the shortest requested sampling interval. Any DCGM error drops the session to reconnect; on connect, the proxy cleans only stale proxy groups so older direct-DCGM monitors keep working during upgrades.
- **Dedicated, serialized diagnostics:** Diagnostics use a separate DCGM connection and a per-node lock so long runs never delay health checks or collide with `DCGM_ST_IN_USE`. Requests must set either `all_gpus=true` with empty `gpu_uuids` or `all_gpus=false` with non-empty `gpu_uuids` (failing closed with `INVALID_ARGUMENT` otherwise), so an empty discovery list can never accidentally diagnose every GPU on the node. For `gpu_uuids`, the proxy maps each UUID to its DCGM integer GPU ID directly from `nv-hostengine` (`INVALID_ARGUMENT` on unknown UUIDs).
- **Concurrency caps and queue timeout:** The gRPC server runs 16 worker threads and caps diagnostics at 8 (matching an 8-GPU node; excess calls return retryable `UNAVAILABLE`). Half the threads stay reserved so diagnostic bursts cannot starve `gpu-health-monitor`. Waiting for the per-node diagnostic lock uses a bounded queue timeout separate from diagnostic execution: if the lock is not acquired before the queue timeout expires, the proxy returns `RESOURCE_EXHAUSTED` (no diagnostic ran); once the lock is acquired, the per-level execution deadline (10m / 30m / 2h / 4h for levels 1–4) starts, and exceeding it stops the diagnostic and returns `DEADLINE_EXCEEDED`.
- **Cancellation:** Queued callers that cancel exit immediately and free their slot. Active cancellations repeat `dcgmStopDiagnostic` every second until the run stops (because DCGM ignores a stop call sent before startup finishes) and wait for the stop worker before closing the handle.
- **Diagnostic retries and hostengine failover:** Because `dcgmStopDiagnostic` is node-wide (not GPU-scoped), the proxy never stops an external diagnostic. On `DCGM_ST_DIAG_ALREADY_RUNNING`, it returns `dcgm_status` so callers retry after 60s; other `DCGM_ST_`* errors also return in `dcgm_status` for caller-controlled retries. If the diagnostic connection fails, the proxy drops the shared session so the next call retries configured hostengine addresses.
- **Partial and node-level failures:** An unreadable GPU UUID fails only a diagnostic targeting that GPU. Node-level `DCGM_FE_NONE` errors return as `FAIL` (or `WARN` when DCGM rates the test a warning) with empty `gpu_uuid`.
- **Embedded-mode hang detection:** In `embedded-mode`, health, field, and inventory `libdcgm` calls execute on a backend worker thread with a configurable deadline set below `gpu-health-monitor`'s `ProbeDeadlineSeconds` (35s default, 10s under the 45s monitor watchdog so the proxy always reports an embedded hang before the monitor's remote watchdog fires). Because `ctypes` releases the Python GIL during C calls, the gRPC handler wakes even on a kernel-driver wedge; exceeding the deadline returns `DEADLINE_EXCEEDED` with trailing metadata `dcgm-embedded-hang: true` and marks the proxy's liveness probe unhealthy so kubelet restarts the wedged embedded hostengine.

#### Security boundary

- **Socket isolation:** Only processes on the node with `/var/run/nvsentinel` mounted can connect. `preflight` injects that mount (`nvsentinel-socket`) only into its check init containers and validates the volume at admission (see §5), matching and hardening `platform-connectors`'s `/var/run/nvsentinel/nvsentinel.sock` boundary.
- **Scope of** `RunDiagnostic`**:** While `GetInventory`, `CheckHealth`, and `GetFieldValues` are strictly read-only, `RunDiagnostic` (levels 2–4) runs active CUDA/memory/PCIe stress tests on target GPUs. Multi-tenant clusters rely on standard admission policies (blocking untrusted tenant pods from manually mounting `/var/run/nvsentinel`) rather than duplicating authN/authZ inside the proxy. Tenants with `pods/exec` permission into the running `preflight-dcgm-diag` init container share the same accepted trust boundary as `nvsentinel.sock` and raw `nvidia-dcgm:5555` today.

#### DCGM source modes ([ADR-044](044-dcgm-source-modes.md))

`nvsentinel-dcgm-proxy` reads the DCGM source from `global.dcgm`:

| Mode | Proxy behavior |
|---|---|
| `operator-service` (default) | Tries `nvidia-dcgm-dra.gpu-operator.svc:5555`, then `nvidia-dcgm.gpu-operator.svc:5555` in order on every connect. |
| `external-hostengine` | Sets `hostNetwork: true` (`dnsPolicy: ClusterFirstWithHostNet`) and connects to `global.dcgm.externalHostengine` (`localhost:5555`). |
| `embedded-mode` | Runs the single embedded hostengine in the proxy pod (`privileged: true`, `nvsentinel-dcgm-proxy.runtimeClassName` defaulting to `"nvidia"`, `nvidia.com/gpu.deploy.client` required `nodeAffinity`); diagnostics connect over loopback (`127.0.0.1:5555`). |

- **GPU reset and driver teardown (**`nvidia.com/gpu.deploy.client`**):** Only `embedded-mode` opens `/dev/nvidia`* device handles inside `nvsentinel-dcgm-proxy`, so the `nvidia.com/gpu.deploy.client` required `nodeAffinity` (`In ["true"]` or `DoesNotExist`) applies to both `nvsentinel-dcgm-proxy` and `gpu-health-monitor` in `embedded-mode` (merged under `spec.affinity` alongside their `podAntiAffinity` and lane-affinity rules). Janitor `GPUReset` and GPU Operator driver/MIG pauses therefore evict both pods together before resetting or unloading GPUs, avoiding false `GpuDcgmConnectivityFailure` events during planned teardown; `operator-service` and `external-hostengine` connect over TCP and hold no GPU device handles, so they need no GPU-client teardown.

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

Consolidates to a single lane-agnostic `gpu-health-monitor` DaemonSet and one shared image across all DCGM lanes. Schedules via required `nodeAffinity` (`nvsentinel.dgxc.nvidia.com/dcgm.version` `In` the `.label` values of `global.dcgm.versionLanes`), so it runs only on nodes backed by a configured `nvsentinel-dcgm-proxy` lane (and still evicts when `nvsentinel.dgxc.nvidia.com/managed=false` removes `dcgm.version`) without restarting when a node changes lanes. Connects to `unix:///var/run/nvsentinel-dcgm-proxy.sock` through its existing `var-run-vol` (`/var/run/nvsentinel`) mount.

- **Polling and startup gate:** Polls `CheckHealth` and `GetFieldValues`, re-reads `GetInventory` after connectivity failures (preserving field cursors so reconnects never double-count a sample), and points `wait-for-dcgm` at `GetInventory`.
- **Proxy restarts:** Because one failed poll emits a fatal `GpuDcgmConnectivityFailure` by default, `DCGMProxyClient` sets `wait_for_ready=True` (timeout `max(60s, 2 * ProbeDeadlineSeconds)`). Normal rolling proxy restarts shorter than `ProbeDeadlineSeconds` (45s default) wait and succeed with zero false faults; a down proxy triggers after the deadline, while a running proxy that cannot reach DCGM returns `UNAVAILABLE` immediately.
- **Hung-call safety:** The chart passes `--dcgm-mode remote` in every mode so proxy restarts or outages report `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`) instead of `RESTART_BM`; only an explicit `dcgm-embedded-hang: true` signal from `nvsentinel-dcgm-proxy` routes to `GpuDcgmUnresponsive` (`DCGM_PROBE_HANG`, `RESTART_BM`, honoring `probeStoreOnly`).
- **Inventory refresh and shutdown:** Unknown watch or GPU incidents trigger an inventory refresh; `SIGTERM` stops further calls without emitting failures.

### 4. Lifecycle manager (`lifecycle-manager`) ([#2448](https://github.com/NVIDIA/NVSentinel/issues/2448))

```mermaid
sequenceDiagram
    autonumber
    participant LM as lifecycle-manager
    participant Job as dcgm-diag-test Job (Node X)
    participant Proxy as nvsentinel-dcgm-proxy (Node X)
    participant DCGM as DCGM Hostengine (Node X)

    LM->>Job: Create node-pinned Job (nvsentinel-dcgm-proxy-diag --level 2, mounts /var/run/nvsentinel)
    Job->>Proxy: gRPC RunDiagnosticRequest(level=2, all_gpus=true) over /var/run/nvsentinel-dcgm-proxy.sock
    Proxy->>Proxy: Acquire per-node diagnostic lock
    Proxy->>DCGM: RunDiagnostic on all GPUs of Node X
    DCGM-->>Proxy: Diagnostic results
    Proxy-->>Job: RunDiagnosticResponse (results, dcgm_status)
    Job-->>LM: Exit 0 (pass), 1 (GPU failure), or 2 (incomplete)
```

- Default `dcgm-diag-test` runs `nvsentinel-dcgm-proxy-diag --level 2` from `lifecycle-manager.dcgmProxyImage` (first lane's proxy image; only `test.image` in `configmap.yaml` is Helm-templated so commands and env remain literal).
- The Job template mounts `hostPath: /var/run/nvsentinel` at `/var/run` (`DirectoryOrCreate`, so non-DCGM tests start even if the proxy is disabled) and dials `unix:///var/run/nvsentinel-dcgm-proxy.sock`.
- Passing `all_gpus=true` tests all GPUs on the node; the CLI retries incomplete diagnostics and `UNAVAILABLE` (including a missing socket during rollout) 10 times (30s apart by default, or 60s on `DCGM_ST_DIAG_ALREADY_RUNNING`, with a 1500s default `--timeout-seconds` so it finishes cleanly within the Job's 1800s `activeDeadlineSeconds`), treating `RESOURCE_EXHAUSTED` as incomplete and exiting `0` (pass), `1` (GPU failure), or `2` (did not complete).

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

- **Webhook socket guard:** `preflight-dcgm-diag` reuses the existing `nvsentinel-socket` (`hostPath: /var/run/nvsentinel` → `/var/run`) mount shared by injected preflight check init containers, and `preflight`'s `values.yaml` sets `DCGM_PROXY_SOCKET=/var/run/nvsentinel-dcgm-proxy.sock`. Following `ValidateConnectorTokenVolume` and `ValidateHealthPublishCAVolume`, `preflight`'s webhook refuses any pod that defines a volume named `nvsentinel-socket` unless it is the exact injected `hostPath` (`/var/run/nvsentinel`, `DirectoryOrCreate`), or where any user container or user init container declares a `volumeMount` referencing `nvsentinel-socket`, preventing workloads from spoofing or hijacking the injected socket volume.
- **Check client:** Drops DCGM bindings while keeping lightweight `pynvml` (`nvmlDeviceGetUUID`) to read the container's real physical GPU UUIDs (works for both device-plugin and DRA allocations on any Kubernetes version, and fixes `main`'s bug of passing container-local NVML indices as DCGM GPU IDs). If `pynvml` discovers zero GPUs, the check does **not** call `nvsentinel-dcgm-proxy`; it publishes a fatal unhealthy `HealthEvent` (`is_healthy=false`, `is_fatal=true`) and exits `1` (`0` in `STORE_ONLY`), matching existing behavior. Otherwise it waits up to 5 minutes (`300s`, matching `lifecycle-manager`'s single-Job window) for the node's proxy socket to become ready so normal proxy restarts, lane transitions, and image pulls do not quarantine healthy nodes, then calls `RunDiagnostic` with `all_gpus=false`, retries `UNAVAILABLE` and `dcgm_status` using `DCGM_DIAG_STATUS_RETRY_`* (waiting 60s on `DCGM_ST_DIAG_ALREADY_RUNNING`), and sets the outer RPC deadline to `queue_timeout + execution_deadline`. It handles `RESOURCE_EXHAUSTED` like `DiagnosticStatusError` (`is_fatal=false`, `RecommendedAction=NONE`, exit `0`) so queue contention never cordons a healthy node, and fails without retrying on `DEADLINE_EXCEEDED` (canceling the diagnostic).

### Adding a future DCGM release

1. Build and publish the new `nvsentinel-dcgm-proxy` lane image on the official NVIDIA DCGM base release of the lane (for example `-dcgm-5.x`, pinning the lowest DCGM release of that lane).
2. Add the lane to `global.dcgm.versionLanes` (first matching rule wins) and run `helm upgrade`. In `external-hostengine` and `embedded-mode`, apply the new lane label to nodes only after the `nvidia-labeler` rollout completes. As `nvidia-labeler` relabels nodes, the proxy's node-local `podAntiAffinity` ensures each old lane pod exits and unlinks `/var/run/nvsentinel-dcgm-proxy.sock` before the new lane pod schedules and binds it.
3. Remove retired lanes from `global.dcgm.versionLanes` once clusters move past them.

No changes are needed in `gpu-health-monitor`, `preflight`, or `lifecycle-manager`.

### Backwards compatibility and upgrade

| Surface | Change and upgrade behavior |
|---|---|
| **Protobuf** | Adds `dcgm_proxy.proto`; no existing message changes. |
| **First upgrade handoff** | New `gpu-health-monitor` pods add label `nvsentinel.nvidia.com/dcgm-proxy-client: "true"` so Kubernetes can distinguish them from legacy `gpu-health-monitor-dcgm-4.x` pods (which lack that label). Both `gpu-health-monitor` (all modes, protecting `/var/run/statefile` and `gpu-inventory.json`) and `nvsentinel-dcgm-proxy` (`embedded-mode`, preventing dual hostengines) set a required node-local `podAntiAffinity` (`topologyKey: kubernetes.io/hostname`) against pods matching `app.kubernetes.io/name=gpu-health-monitor`, `app.kubernetes.io/instance=<release>`, and `nvsentinel.nvidia.com/dcgm-proxy-client` `DoesNotExist`, waiting until each terminating legacy pod exits. Old `preflight`-admitted pods keep running directly (chart retains `DCGM_HOSTENGINE_ADDR` for pinned older check images; the new check ignores it). |
| **DaemonSet names** | `gpu-health-monitor-dcgm-4.x` is renamed once to `gpu-health-monitor` so it is lane-agnostic and does not churn on DCGM lane changes (pod labels, metrics, and Helm values stay unchanged; scripts or alerts referencing `daemonset/gpu-health-monitor-dcgm-4.x` update to `daemonset/gpu-health-monitor`, called out in release notes). `nvsentinel-dcgm-proxy-<lane>` is a new DaemonSet. |
| **Embedded-mode hang signal** | Preserves `GpuDcgmUnresponsive` (`RESTART_BM`, honoring `probeStoreOnly`) when the proxy detects an in-process hang; proxy crashes or stalls before responding fall back safely to `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`). |
| **Metrics** | Adds `dcgm_proxy_requests_total` and `dcgm_proxy_request_duration_seconds`; `gpu-health-monitor` updates `dcgm_api_latency` / `dcgm_probe_hangs` labels for proxy calls and reports `dcgm_local_managed=false` in `embedded-mode`. |

**Fail-fast migration for legacy settings:** Standard umbrella-chart installs (using defaults or `global.dcgm.`*) upgrade with no changes. Three legacy edge cases fail fast with explicit migration messages instead of silently taking no effect:

1. **Chart-local DCGM endpoints (**`gpu-health-monitor.dcgm.`***):** Previously used as a fallback when* `global.dcgm.` was unset (for example, standalone subchart installs). Because `nvsentinel-dcgm-proxy` cannot read `gpu-health-monitor` subchart values, customizing a `gpu-health-monitor.dcgm.{service,externalHostengine,embedded}` endpoint or port without setting the matching `global.dcgm.`* key fails `helm upgrade` with instructions to move it to `global.dcgm.`* (once `global.dcgm.`* is set, the old key can stay).
2. **Custom** `embedded-mode` **RuntimeClass and host-driver mounts:** `nvsentinel-dcgm-proxy` defaults to `runtimeClassName: nvidia` in `embedded-mode` and exposes `additionalVolumeMounts` / `additionalHostVolumes` for custom host driver paths (such as `/home/kubernetes/bin/nvidia` on GKE COS). A custom `gpu-health-monitor.runtimeClassName` (anything other than `nvidia`), or `gpu-health-monitor.additionalVolumeMounts` / `additionalHostVolumes` in `embedded-mode`, fails `helm upgrade` with instructions to move it to `nvsentinel-dcgm-proxy`.
3. **Direct-DCGM CLI invocation (**`--dcgm-addr` **only):** Because `gpu-health-monitor` removes DCGM bindings, running the new image against an old manifest that passes only `--dcgm-addr` (without `--dcgm-proxy-socket`) exits with an error; chart and image upgrade together. When `--dcgm-proxy-socket` is present, `--dcgm-addr` is accepted and ignored with a warning.

## Rationale

- **One version-coupled component instead of three:** Only `nvsentinel-dcgm-proxy` links `libdcgm` and ships per-lane images.
- **Diagnostic serialization and ADR-044 parity:** Per-node diagnostic serialization ([#1363](https://github.com/NVIDIA/NVSentinel/issues/1363)), UUID-accurate GPU targeting, and single-hostengine `embedded-mode` ([NVIDIA/DCGM#108](https://github.com/NVIDIA/DCGM/issues/108#issuecomment-1726524254)) live in one small component.

## Consequences

### Positive

- New DCGM lanes update one image instead of three, and follow-up Dockerfile cleanups can drop multi-GB DCGM bases from `gpu-health-monitor` and `preflight-dcgm-diag`.
- Concurrent diagnostics serialize per node instead of failing with `DCGM_ST_IN_USE`, and all three consumers work identically across `operator-service`, `external-hostengine`, and `embedded-mode` without `hostNetwork` on tenant pods or validation Jobs.

### Negative

- `nvsentinel-dcgm-proxy` sits on the data path of all three components; a proxy outage past `ProbeDeadlineSeconds` triggers `GpuDcgmConnectivityFailure`, `maxUnavailable: 5%` creates a brief rolling-upgrade gap per node, and an outage lasting through all `lifecycle-manager` Job retries (~30m) fails validation closed and leaves the node cordoned (matching `main` when `nvidia-dcgm` is unreachable). In `embedded-mode`, a proxy crash or stall before signaling a hang reports `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`) instead of `GpuDcgmUnresponsive` (`RESTART_BM`).
- Without per-caller authentication, any process permitted to mount `/var/run/nvsentinel` on a node can invoke `RunDiagnostic` on that node (still strictly narrower than unauthenticated `nvidia-dcgm:5555` today).

### Mitigations

- `wait_for_ready=True` absorbs normal rolling proxy restarts within `ProbeDeadlineSeconds`; `wait-for-dcgm` gates pod startup.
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
