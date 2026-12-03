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

- **Architecture A (chosen):** Single node-local DCGM gRPC proxy DaemonSet (`nvsentinel-dcgm-proxy`), per DCGM version lane.
- **Architecture B:** Per-component version-lane images with a `preflight` gate and post-scheduling Job.
- **Architecture C:** Single clean image per component with a cluster-wide Helm version pin.
- **Architecture D:** Multi-client bundling inside one image (`dcgm-select`).

## Decision

Adopt **Architecture A (Node-Local DCGM Proxy DaemonSet)**: add `nvsentinel-dcgm-proxy`, a per-lane DaemonSet selected by `nvidia-labeler`'s `nvsentinel.dgxc.nvidia.com/dcgm.version` node label (driven by configurable CEL rules).

- **Single DCGM client per node:** `nvsentinel-dcgm-proxy` builds on the lane's official NVIDIA DCGM base image (`4.7.0-ubuntu24.04` for `4.x` covering `< 4.8.0`, and `4.8.0-ubuntu24.04` for `48.x` covering `>= 4.8.0`) and serves `DCGMProxy` (gRPC + TLS) behind an `internalTrafficPolicy: Local` Service on port `5556`.
- **DCGM-free consumers:** `gpu-health-monitor`, `preflight-dcgm-diag`, and `lifecycle-manager`'s `dcgm-diag-test` call `nvsentinel-dcgm-proxy` instead of linking DCGM or NVML directly.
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

        Proxy["nvsentinel-dcgm-proxy<br/>(per-lane DaemonSet · :5556)"]

        HE["DCGM hostengine<br/>(:5555)"]
        Kubelet["kubelet<br/>(PodResources socket)"]
    end

    API["Kubernetes API<br/>(TokenReview & DRA)"]

    GHM -- "health & fields" --> Proxy
    Check -- "diag (pod GPUs)" --> Proxy
    LCM -- "diag (all GPUs)" --> Proxy

    L -. "dcgm.version" .-> Proxy

    Proxy -- "DCGM bindings" --> HE
    Proxy -- "GPU ownership" --> Kubelet
    Proxy -- "auth & DRA" --> API

    classDef existing fill:#F1F5F9,stroke:#64748B,stroke-dasharray:4 3,color:#0F172A,stroke-width:1px
    classDef modified fill:#FFFBEB,stroke:#D97706,color:#451A03,stroke-width:1.5px
    classDef added fill:#F0FDF4,stroke:#16A34A,color:#052E16,stroke-width:2px

    style Node fill:#F8FAFC,stroke:#CBD5E1,color:#334155,stroke-width:1px

    class API,HE,Kubelet existing
    class L,GHM,Check,LCM modified
    class Proxy added
```

*Legend — dashed slate: existing (unchanged) · soft amber: modified existing component · bold green: new component (*`nvsentinel-dcgm-proxy`*).*

Because DCGM enforces version compatibility in the wire protocol between `libdcgm` and `nv-hostengine`, placing `libdcgm` inside one per-lane DaemonSet (`nvsentinel-dcgm-proxy`) decouples every other NVSentinel component from DCGM versions while keeping `preflight-dcgm-diag` as a direct init container and serializing diagnostics per node.

### What exists today vs what changes

Cluster and node infrastructure (Kubernetes API Server, `kubelet`, and DCGM `nv-hostengine`) stays unchanged. The table below covers only the NVSentinel components that are added or modified:

| Component                                      | Today                                                                                                                                              | What changes                                                                                                                                                                                                                          | Why                                                                                                                                             |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `nvsentinel-dcgm-proxy` *(new)*                | Does not exist.                                                                                                                                    | Added as one per-lane DaemonSet (`-dcgm-<lane>`) behind a local Service (`:5556`). Owns DCGM bindings, hostengine connections (including `embedded-mode`), caller auth, GPU ownership checks, and diagnostic serialization.           | Isolates DCGM version coupling into a single component on each GPU node.                                                                        |
| `nvidia-labeler`                               | Sets `dcgm.version` using hardcoded `4.x` image regexes.                                                                                           | Uses configurable CEL semver rules (`labeler.dcgmVersionLanes`) and preserves any configured lane in non-operator modes.                                                                                                              | Supports new DCGM lanes (such as `48.x`) through config with zero Go changes.                                                                   |
| `gpu-health-monitor`                           | Links DCGM bindings directly, hosts the embedded engine (`privileged`) in `embedded-mode`, and uses `hostNetwork` in `external-hostengine`.        | Drops DCGM bindings, GPU access, `hostNetwork`, and privileges in all modes. Calls `nvsentinel-dcgm-proxy` using one shared image across lanes.                                                                                       | Decouples continuous monitoring from DCGM versions and removes duplicate hostengines.                                                           |
| `preflight` **(**`preflight-dcgm-diag`**)**    | Webhook injects `preflight-dcgm-diag` (which links DCGM `4.7.0` and `pynvml`) with `DCGM_HOSTENGINE_ADDR` and tests GPUs by container-local index. | `preflight` injects the proxy address, a scoped token, and the proxy CA (syncing the CA ConfigMap into enabled namespaces); `preflight-dcgm-diag` drops DCGM and `pynvml` and calls `nvsentinel-dcgm-proxy` `RunDiagnostic` over TLS. | Automatically uses the node's matching DCGM lane after scheduling, tests only the pod's real GPU UUIDs, and needs no hostengine network access. |
| `lifecycle-manager` **(**`dcgm-diag-test`**)** | Runs a hardcoded stock `dcgm:4.7.0` Job (`dcgmi diag`) directly against `nv-hostengine`.                                                           | Runs `nvsentinel-dcgm-proxy-diag` against the node-local proxy with a projected token and optional proxy CA.                                                                                                                          | Works across all DCGM lanes and all three [ADR-044](044-dcgm-source-modes.md) modes without per-lane Job image maps or `hostNetwork`.           |

### 1. NVIDIA labeler: configurable CEL version lanes ([#2508](https://github.com/NVIDIA/NVSentinel/pull/2508))

`nvidia-labeler` replaces hardcoded DCGM image regexes with an ordered `dcgmVersionLanes` list in `distros/kubernetes/nvsentinel/charts/labeler/values.yaml` (passed with `--dcgm-version-lanes-config-file`). The first matching CEL semver expression sets `nvsentinel.dgxc.nvidia.com/dcgm.version` on the node, parsing only the numeric `major.minor.patch` prefix of the DCGM image tag:

```yaml
labeler:
  dcgmVersionLanes:
    - label: "4.x"
      expression: "version.major() == 4 && version.isLessThan(semver('4.8.0'))"
    - label: "48.x"
      expression: "version.major() == 4 && !version.isLessThan(semver('4.8.0'))"
```

- **Non-operator modes:** With `--assume-dcgm-available` (`external-hostengine` and `embedded-mode`), `nvidia-labeler` preserves every configured lane label instead of only `4.x`. In `operator-service` mode, both `nvidia-dcgm` and `nvidia-dcgm-dra` pods are matched.
- **ADR-040 / ADR-070 / ADR-077 alignment:** `nvsentinel.dgxc.nvidia.com/managed=false` still removes `dcgm.version` (evicting `nvsentinel-dcgm-proxy` and `gpu-health-monitor` during External Remediation Requests), and all DCGM logic stays inside `nvidia-labeler` rather than the vendor-neutral core `labeler`.

### 2. Node-local DCGM proxy (`nvsentinel-dcgm-proxy`)

The `nvsentinel-dcgm-proxy/` Python module builds one image per lane (`<tag>-dcgm-<lane>`) directly on the lane's official NVIDIA DCGM base image. For `< 4.7.0` hostengines in the `4.x` lane (such as `4.5.2`), `GetFieldValues` reads fields with `dcgmGetValuesSince_v2` (never `dcgmEntitiesGetLatestValues`), and GPU identifier reads (`DCGM_FI_DEV_GPU_UUID`, `DCGM_FI_DEV_PCI_BUSID`, `DCGM_FI_DEV_SERIAL`, `DCGM_FI_DEV_VBIOS_VERSION`) fall back from `GetGpuAttributes` to `dcgmGetValuesSince_v2` on `DCGM_ST_FUNCTION_NOT_FOUND`.

```yaml
global:
  dcgmProxy:
    enabled: true
    lanes:
      - "4.x"
      # Add "48.x" before enabling the 48.x CEL rule in labeler.dcgmVersionLanes.
    # Distinct from DCGM's 5555 so hostNetwork (external-hostengine) and loopback (embedded-mode) do not collide.
    port: 5556
```

- **DaemonSets and Service:** Renders one `nvsentinel-dcgm-proxy-dcgm-<lane>` DaemonSet per lane (validating lane names as `^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$`, max 63 chars), with the lane label taking precedence over any user `nodeSelector` for the same key. Exposes `nvsentinel-dcgm-proxy` with `internalTrafficPolicy: Local`.
- **Graceful shutdown:** Sets `terminationGracePeriodSeconds: 45` (above the proxy's 30s gRPC stop grace) so active diagnostics stop and DCGM closes before `SIGKILL`.
- **TLS and NetworkPolicy:** Mirrors `platform-connector-deployment` using cert-manager: a 10-year CA signs a 90-day serving cert (`nvsentinel-dcgm-proxy-grpc-cert`, including `ca.crt`), so routine leaf rotations never break clients holding the copied CA while the proxy reloads rotated certs live. When `networkPolicy.enabled` is true, `nvsentinel-dcgm-proxy-grpc-access` opens `global.dcgmProxy.port` to all sources (host-network monitors and tenant namespaces); auth and GPU ownership enforce access control.

#### gRPC API (`data-models/protobufs/dcgm_proxy.proto`)

Defines `service DCGMProxy` (Python stubs only; excluded from `data-models` Go generation):

| RPC | Callers | Result |
|---|---|---|
| `GetInventory` | NVSentinel components | GPUs (DCGM ID, UUID, PCI bus ID, serial, vBIOS), NVSwitch IDs, health watch names, DCGM field count |
| `CheckHealth` | NVSentinel components | Health incidents with raw `system` / `error_code` values and names, plus `complete` (`false` if DCGM's fixed-size incident array filled and truncated results, preventing false recovery events) |
| `GetFieldValues` | NVSentinel components | Newest sample per GPU since `since_timestamp` and `next_timestamp` |
| `RunDiagnostic` | NVSentinel components and tenant pods | One result per test, GPU, and error (plus node-level `DCGM_FE_NONE` errors with empty `gpu_uuid`), or `dcgm_status` if incomplete |

Returning raw `system` and `error_code` values alongside their names preserves `gpu-health-monitor`'s existing IMEX filter, error suppression, debounce, and field evaluators unchanged.

#### Proxy runtime behavior

- **Shared health/field session:** Health checks and field reads share one DCGM session and entity group at the shortest requested sampling interval. Any DCGM error drops the session to reconnect; on connect, the proxy cleans only stale proxy groups so older direct-DCGM monitors keep working during upgrades.
- **Dedicated, serialized diagnostics:** Diagnostics use a separate DCGM connection and a per-node lock so long runs never delay health checks or collide with `DCGM_ST_IN_USE`. Tenant pod verification (including the active `preflight-dcgm-diag` window) and GPU ownership resolution run after acquiring the lock so both are current when the run starts (rejecting with `PERMISSION_DENIED` if `preflight-dcgm-diag` has already terminated).
- **Concurrency caps:** The gRPC server runs 16 worker threads and caps diagnostics at 8 (matching an 8-GPU node) with at most 1 in-flight call per tenant pod (excess calls return retryable `UNAVAILABLE`). Half the threads stay reserved so tenant bursts cannot starve `gpu-health-monitor`.
- **Cancellation:** Queued callers that cancel exit immediately and free their slot. Active cancellations repeat `dcgmStopDiagnostic` every second until the run stops (because DCGM ignores a stop call sent before startup finishes) and wait for the stop worker before closing the handle.
- **Diagnostic retries and hostengine failover:** Because `dcgmStopDiagnostic` is node-wide (not GPU-scoped), the proxy never stops an external diagnostic. On `DCGM_ST_DIAG_ALREADY_RUNNING`, it returns `dcgm_status` so callers retry after 60s; other `DCGM_ST_*` errors also return in `dcgm_status` for caller-controlled retries. If the diagnostic connection fails, the proxy drops the shared session so the next call retries configured hostengine addresses.
- **Partial and node-level failures:** An unreadable GPU UUID fails only a diagnostic targeting that GPU. Node-level `DCGM_FE_NONE` errors return as `FAIL` (or `WARN` when DCGM rates the test a warning) with empty `gpu_uuid`.
- **Timeouts and safe logging:** Every Kubernetes API call uses a 10s timeout so API stalls cannot pin workers or the diagnostic lock. Failed API calls return a fixed message to callers (details logged server-side), and `kubernetes.client.rest` stays at `INFO+` so `TokenReview` bearer tokens are never logged.

#### Authentication, authorization, and GPU ownership

- **Token validation:** Every RPC carries a pod-bound projected ServiceAccount token (`Authorization: Bearer <token>`, `audience: nvsentinel-dcgm-proxy`) verified with Kubernetes `TokenReview` (requiring `pod-name` and `pod-uid` claims).
- **Review caching:** Valid reviews cache for up to 5 minutes (`300s`, capped at the token's own `exp`, max 4,096 entries) so 15-second monitor polls do not overload the API server. Invalid tokens are never cached. Deleted `nvsentinel` pods or ServiceAccounts stay cached until expiry (at most 5 minutes), while tenant calls always read the live Pod so deleted or finished tenant pods are rejected immediately.

| Caller | Allowed RPCs | Diagnostic GPU scope |
|---|---|---|
| Pod in the proxy namespace (`nvsentinel`) | All four RPCs | Every GPU on the node |
| Any other pod (tenant) | `RunDiagnostic` only | Exclusively owned GPUs of that pod only |

Tenant `RunDiagnostic` calls accept **no GPU UUIDs from the caller**. The proxy reads the live Pod and requires all three checks before mapping exclusively owned GPU UUIDs to DCGM GPU IDs:

1. **Pod identity:** `metadata.uid == claims.pod_uid` and `spec.nodeName == NODE_NAME`.
2. **Non-sidecar init container:** `spec.initContainers` contains `preflight-dcgm-diag` with `restartPolicy != Always` (prevents sidecar spoofing).
3. **Active preflight window:** `preflight-dcgm-diag` is not `terminated` (`PERMISSION_DENIED`) and is `running`, or `waiting` once every earlier regular init container has `terminated` (covers kubelet's ~1s status sync lag; calls during earlier init containers get retryable `UNAVAILABLE`).

| Allocation mode | GPU ownership lookup |
|---|---|
| **Device plugin** (`nvidia.com/gpu`) | Reads node-local `kubelet` `PodResourcesLister.List` (`<kubeletRootDir>/pod-resources`, read-only, `runAsUser: 0`, `capabilities.drop: [ALL]`), subtracts sidecar GPUs (`restartPolicy: Always`), and rejects shared replicas (`<uuid>::<n>`) with `PERMISSION_DENIED`. |
| **DRA** (`gpu.nvidia.com`, `resource.k8s.io/v1`) | Resolves `(claim, request)` pairs for `spec.containers` minus sidecar requests (including subrequest prefixes and whole-claim empty `request`). Requires exclusive `reservedFor`, rejects `adminAccess`/`shareID` (`PERMISSION_DENIED`), reads UUIDs from the newest `ResourceSlice` generation, and fails closed (`FAILED_PRECONDITION`) on missing UUIDs. |

ClusterRole permissions: `tokenreviews: create`, `pods: get`, `resourceclaims: get`, and `resourceslices: list`.

#### DCGM source modes ([ADR-044](044-dcgm-source-modes.md))

`nvsentinel-dcgm-proxy` reads the DCGM source from `global.dcgm`:

| Mode | Proxy behavior |
|---|---|
| `operator-service` (default) | Tries `nvidia-dcgm-dra.gpu-operator.svc:5555`, then `nvidia-dcgm.gpu-operator.svc:5555` in order on every connect. |
| `external-hostengine` | Sets `hostNetwork: true` (`dnsPolicy: ClusterFirstWithHostNet`) and connects to `global.dcgm.externalHostengine` (`localhost:5555`). |
| `embedded-mode` | Runs the single embedded hostengine in the proxy pod (`privileged: true`, `nvsentinel-dcgm-proxy.runtimeClassName` defaulting to `"nvidia"`, `nvidia.com/gpu.deploy.client` required `nodeAffinity`); diagnostics connect over loopback (`127.0.0.1:5555`). |

- **GPU reset and driver teardown (`nvidia.com/gpu.deploy.client`):** Only `embedded-mode` opens `/dev/nvidia*` device handles inside `nvsentinel-dcgm-proxy`, so the `nvidia.com/gpu.deploy.client` required `nodeAffinity` (`In ["true"]` or `DoesNotExist`) moves from `gpu-health-monitor` to `nvsentinel-dcgm-proxy` in `embedded-mode` (kept alongside the first-upgrade `podAntiAffinity` under `spec.affinity`). Janitor `GPUReset` and GPU Operator driver/MIG pauses therefore evict `nvsentinel-dcgm-proxy` automatically before resetting or unloading GPUs; `operator-service` and `external-hostengine` connect over TCP and hold no GPU device handles, so they need no GPU-client teardown.

### 3. GPU health monitor (`gpu-health-monitor`) ([#2446](https://github.com/NVIDIA/NVSentinel/issues/2446))

Renders one `gpu-health-monitor-dcgm-<lane>` DaemonSet per entry in `global.dcgmProxy.lanes` using one shared image and the existing immutable selector so `gpu-health-monitor-dcgm-4.x` keeps its name and selector.

- **Polling and startup gate:** Polls `CheckHealth` and `GetFieldValues`, re-reads `GetInventory` after connectivity failures (preserving field cursors so reconnects never double-count a sample), and points `wait-for-dcgm` at `GetInventory`.
- **Proxy restarts:** Because one failed poll emits a fatal `GpuDcgmConnectivityFailure` by default, `DCGMProxyClient` sets `wait_for_ready=True` (timeout `max(60s, 2 * ProbeDeadlineSeconds)`). Normal rolling proxy restarts shorter than `ProbeDeadlineSeconds` (45s default) wait and succeed with zero false faults; a down proxy triggers after the deadline, while a running proxy that cannot reach DCGM returns `UNAVAILABLE` immediately.
- **Hung-call safety:** The chart passes `--dcgm-mode remote` in every mode so a slow proxy restart reports `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`) instead of rebooting healthy nodes (`RESTART_BM`).
- **Non-DCGM errors:** Credential errors (`UNAUTHENTICATED` / `PERMISSION_DENIED`) stop the monitor instead of emitting a node fault; unknown watch or GPU incidents trigger an inventory refresh; `SIGTERM` stops further calls without emitting failures.

### 4. Lifecycle manager (`lifecycle-manager`) ([#2448](https://github.com/NVIDIA/NVSentinel/issues/2448))

- Default `dcgm-diag-test` runs `nvsentinel-dcgm-proxy-diag --level 2` from `lifecycle-manager.dcgmProxyImage` (first lane's proxy image; only `test.image` in `configmap.yaml` is Helm-templated so commands and env remain literal).
- The Job template mounts a projected `nvsentinel-dcgm-proxy` token and `nvsentinel-dcgm-proxy-grpc-cert` `ca.crt` (`optional: true`, so non-DCGM tests run even if the proxy is disabled).
- Running in the `nvsentinel` namespace tests all GPUs on the node; the CLI retries incomplete diagnostics 10 times (30s apart by default, or 60s on `DCGM_ST_DIAG_ALREADY_RUNNING`, with a 1500s per-call timeout), exiting `0` (pass), `1` (GPU failure), or `2` (did not complete).

### 5. Preflight (`preflight` + `preflight-dcgm-diag`) ([#2447](https://github.com/NVIDIA/NVSentinel/issues/2447))

```mermaid
sequenceDiagram
    autonumber
    participant Pod as User GPU Pod
    participant PF as preflight Deployment
    participant Check as preflight-dcgm-diag
    participant Proxy as nvsentinel-dcgm-proxy (Node X)
    participant API as Kubernetes API Server
    participant Kubelet as kubelet (Node X)
    participant DCGM as DCGM Hostengine (Node X)

    PF-->>Pod: Sync nvsentinel-dcgm-proxy-ca ConfigMap into namespace
    Pod->>PF: Pod CREATE (mutating webhook, before scheduling)
    PF-->>Pod: Inject preflight-dcgm-diag + proxy env, token & CA mount
    Note over Pod,DCGM: Pod scheduled to Node X and GPUs allocated by kubelet
    Check->>Proxy: RunDiagnostic(level) (Bearer SA token over TLS)
    Proxy->>API: TokenReview (verify token & pod claims)
    Proxy->>Proxy: Acquire per-node diagnostic lock
    Proxy->>API: Read Pod (verify UID, node & active preflight-dcgm-diag window)
    Proxy->>Kubelet: PodResources List (device-plugin GPUs)
    Proxy->>API: Read ResourceClaims & ResourceSlices (DRA GPUs)
    Proxy->>DCGM: Map UUIDs -> GPU IDs, RunDiagnostic(pod GPUs only)
    DCGM-->>Proxy: Diagnostic results
    Proxy-->>Check: One result per test, GPU, and error
    Check->>Check: Publish HealthEvents to platform-connectors, exit 0 or 1
```

- **Injection and volume safety:** The `preflight` Deployment injects `DCGM_PROXY_ADDR`, `DCGM_PROXY_CA_FILE`, `DCGM_PROXY_TOKEN_FILE`, `nvsentinel-dcgm-proxy-token`, and `nvsentinel-dcgm-proxy-ca` **only** into `preflight-dcgm-diag` (never workload containers). It rejects pods declaring conflicting volumes with either name so a workload cannot redirect the check's token to a rogue server.
- **CA sync and RBAC:** Reuses `CABundleSync` to copy the proxy CA into preflight-enabled namespaces; the `preflight` ClusterRole (`namespaces`, `configmaps`) renders whenever gang coordination, platform-connector CA copy, or the DCGM proxy is enabled.
- **Check client:** Retries `UNAVAILABLE` and `dcgm_status` using `DCGM_DIAG_STATUS_RETRY_*` (waiting 60s on `DCGM_ST_DIAG_ALREADY_RUNNING` so external runs can finish). Applies per-level RPC deadlines (10m / 30m / 2h / 4h for levels 1–4, accounting for per-node queueing); `DEADLINE_EXCEEDED` fails without retrying and cancels the diagnostic. Helm fails to render if `preflight-dcgm-diag` is enabled while `global.dcgmProxy.enabled` is `false`.

### Adding a future DCGM release

1. Build and publish the new `nvsentinel-dcgm-proxy` lane image on the official NVIDIA DCGM base release of the lane (for example `-dcgm-5.x`, pinning the lowest DCGM release of that lane).
2. Add the lane to `global.dcgmProxy.lanes` and deploy the new DaemonSet definitions first so pods schedule immediately when `nvidia-labeler` applies the label in Step 3.
3. Add the CEL rule to `labeler.dcgmVersionLanes` (narrower rules before broader catch-all rules).
4. Remove retired lanes from `global.dcgmProxy.lanes` and `labeler.dcgmVersionLanes` once clusters move past them.

No changes are needed in `gpu-health-monitor`, `preflight`, or `lifecycle-manager`.

### Backwards compatibility and upgrade

| Surface | Change and upgrade behavior |
|---|---|
| **Protobuf** | Adds `dcgm_proxy.proto`; no existing message changes. |
| **Rolling upgrade** | Old `gpu-health-monitor` pods keep their direct DCGM connections until replaced; old `preflight`-admitted pods keep running directly (chart retains `DCGM_HOSTENGINE_ADDR` for pinned older check images; the new check ignores it). |
| **Embedded-mode first upgrade** | New `gpu-health-monitor` pods add template label `nvsentinel.nvidia.com/dcgm-client: proxy` (keeping the immutable DaemonSet selector unchanged). In `embedded-mode`, `nvsentinel-dcgm-proxy` sets a required `podAntiAffinity` (`topologyKey: kubernetes.io/hostname`) against legacy `gpu-health-monitor` pods (`app.kubernetes.io/name=gpu-health-monitor`, `app.kubernetes.io/instance=<release>`, `nvsentinel.nvidia.com/dcgm-client` `DoesNotExist`). As `gpu-health-monitor` rolls out (`maxUnavailable: 5%`), `nvsentinel-dcgm-proxy` waits on each node until the old pod and its embedded hostengine terminate, then starts immediately — preventing dual hostengines while preserving monitoring on the rest of the cluster. |
| **DaemonSet names** | `gpu-health-monitor-dcgm-4.x` keeps its name and selector; `nvsentinel-dcgm-proxy-dcgm-<lane>` is additive. |
| **Metrics** | Adds `dcgm_proxy_requests_total` and `dcgm_proxy_request_duration_seconds`; `gpu-health-monitor` updates `dcgm_api_latency` / `dcgm_probe_hangs` labels for proxy calls and reports `dcgm_local_managed=false` in `embedded-mode`. |

**Fail-fast migration for legacy settings:** Standard umbrella-chart installs (using defaults or `global.dcgm.`*) upgrade with no changes. Three legacy edge cases fail fast with explicit migration messages instead of silently taking no effect:

1. **Chart-local DCGM endpoints (**`gpu-health-monitor.dcgm.`***):** Previously used as a fallback when `global.dcgm.`* was unset (for example, standalone subchart installs). Because `nvsentinel-dcgm-proxy` cannot read `gpu-health-monitor` subchart values, customizing a `gpu-health-monitor.dcgm.{service,externalHostengine,embedded}` endpoint or port without setting the matching `global.dcgm.*` key fails `helm upgrade` with instructions to move it to `global.dcgm.*` (once `global.dcgm.*` is set, the old key can stay).
2. **Custom** `embedded-mode` **RuntimeClass:** `nvsentinel-dcgm-proxy` defaults to `runtimeClassName: nvidia` in `embedded-mode`, so standard `nvidia` installs work unchanged. A custom `gpu-health-monitor.runtimeClassName` (anything other than `nvidia`) fails `helm upgrade` with instructions to set `nvsentinel-dcgm-proxy.runtimeClassName`.
3. **Direct-DCGM CLI invocation (**`--dcgm-addr` **only):** Because `gpu-health-monitor` removes DCGM bindings, running the new image against an old manifest that passes only `--dcgm-addr` (without proxy env/flags) exits with an error; chart and image upgrade together. When proxy options are present, `--dcgm-addr` is accepted and ignored with a warning.

## Rationale

- **One version-coupled component instead of three:** Only `nvsentinel-dcgm-proxy` links `libdcgm` and ships per-lane images.
- **No post-scheduling** `preflight` **Job machinery:** Keeping `preflight-dcgm-diag` as a direct init container avoids a gate binary, controller HTTPS API, Job hop, and pod-deletion cleanup edge cases.
- **Node-local hardware access boundary (explicit ADR exception):** NVSentinel pipeline stages (`fault-quarantine`, `node-drainer`, `fault-remediation`, `janitor`) continue to coordinate exclusively through the event store and Kubernetes API. Like `platform-connectors` for event ingest, `nvsentinel-dcgm-proxy` is a node-local infrastructure boundary whose gRPC interface (`data-models/protobufs/dcgm_proxy.proto`) is owned by NVSentinel under the same additive protobuf compatibility rules.
- **Unified security, serialization, and ADR-044 parity:** Auth, GPU ownership (device plugin + DRA), cancellation, per-node diagnostic serialization ([#1363](https://github.com/NVIDIA/NVSentinel/issues/1363)), and single-hostengine `embedded-mode` ([NVIDIA/DCGM#108](https://github.com/NVIDIA/DCGM/issues/108#issuecomment-1726524254)) live in one place.

## Consequences

### Positive

- New DCGM lanes update one image instead of three, and follow-up Dockerfile cleanups can drop multi-GB DCGM bases from `gpu-health-monitor` and `preflight-dcgm-diag`.
- Concurrent tenant diagnostics serialize per node instead of failing with `DCGM_ST_IN_USE`, targeting only the pod's real GPU UUIDs with no tenant network access to `nv-hostengine`.
- All three consumers work identically across `operator-service`, `external-hostengine`, and `embedded-mode` without `hostNetwork` on tenant pods or validation Jobs.

### Negative

- `nvsentinel-dcgm-proxy` sits on the data path of all three components; a proxy outage past `ProbeDeadlineSeconds` triggers `GpuDcgmConnectivityFailure`, and `maxUnavailable: 5%` creates a brief rolling-upgrade gap per node.
- Requires read-only `<kubeletRootDir>/pod-resources` (`runAsUser: 0`, `capabilities.drop: [ALL]`), cluster-wide RBAC (`tokenreviews`, `pods`, `resourceclaims`, `resourceslices`), and projected proxy tokens on `preflight-dcgm-diag`.
- `TokenReview` places the API server on the auth path (outages past the 300s cache TTL cause `GpuDcgmConnectivityFailure`), and DRA ownership requires Kubernetes 1.34+ (`resource.k8s.io/v1`).
- `embedded-mode` no longer recommends `RESTART_BM` on a hung DCGM call because `gpu-health-monitor` runs with `--dcgm-mode remote`.

### Mitigations

- `wait_for_ready=True` absorbs normal rolling proxy restarts within `ProbeDeadlineSeconds`; `wait-for-dcgm` gates pod startup.
- The 300s `TokenReview` cache shields short API server blips; follow-ups can permit stale cache fallback for `nvsentinel`-namespace callers during API outages and report `embedded-mode` hostengine hangs directly from `nvsentinel-dcgm-proxy`.
- Tenant tokens are scoped strictly to `RunDiagnostic` on the pod's own GPUs while `preflight-dcgm-diag` runs.

## Alternatives Considered

### Architecture B: Per-component version-lane images with preflight gate and Job

Run clean per-lane images independently in `gpu-health-monitor` (per-lane DaemonSets), `lifecycle-manager` (`imageByNodeLabel` on stock DCGM images), and `preflight` (a ~2–3 MB static Go `preflight-dcgm-gate` init container calling a new `preflight` controller HTTPS API that launches a node-pinned, lane-matched `preflight-dcgm-diag` Job).

**Pros:** Keeps `gpu-health-monitor` talking directly to `nv-hostengine` without a proxy or `TokenReview` on the health-monitoring path.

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

- **Raw TCP pass-through proxy on port 5555:** Rejected because DCGM's version checks live in the wire protocol between `libdcgm` and `nv-hostengine`; TCP pass-through keeps the caller's client library and cannot fix mismatches or isolate tenant GPUs.
- **Embedded mode as default:** Rejected because GPU Operator (`nvidia-dcgm`) and host-managed clusters already run `nv-hostengine`, and NVIDIA does not support two hostengines on one host ([NVIDIA/DCGM#108](https://github.com/NVIDIA/DCGM/issues/108#issuecomment-1726524254)). `embedded-mode` stays opt-in under `nvsentinel-dcgm-proxy`.

### Proxy design alternatives

- **Proxy only for** `preflight`**:** Leaves `gpu-health-monitor` and `lifecycle-manager` on per-lane images (two mechanisms for one problem).
- **Proxy in Go:** Requires cgo against `libdcgm` per lane instead of using the Python bindings already in each lane's DCGM image.
- **Node-local Unix socket instead of a Service:** Requires `hostPath` mounts into untrusted tenant pods.
- **Surge rollout (**`maxSurge`**):** Old and new proxy pods share the hostengine and delete each other's entity groups on connect, and `maxSurge` cannot work with `hostNetwork` or `embedded-mode`.

## Notes

- **Non-goals:** MIG ([#2320](https://github.com/NVIDIA/NVSentinel/pull/2320)) and shared/time-sliced GPUs ([#2451](https://github.com/NVIDIA/NVSentinel/pull/2451)); `pods/exec` into privileged `nvidia-dcgm` pods (root-equivalent node access; does not work in `external-hostengine` or `embedded-mode`).
- **Follow-up work after acceptance:** Publish workflow and release image lists for `nvsentinel-dcgm-proxy`, removing the DCGM base from `gpu-health-monitor` and `preflight-dcgm-diag` Dockerfiles, and user documentation.

## References

- [#2446](https://github.com/NVIDIA/NVSentinel/issues/2446), [#2447](https://github.com/NVIDIA/NVSentinel/issues/2447), [#2448](https://github.com/NVIDIA/NVSentinel/issues/2448) — DCGM 4.8.0 support across `gpu-health-monitor`, `preflight`, and `lifecycle-manager`.
- [#1363](https://github.com/NVIDIA/NVSentinel/issues/1363) — Serializing concurrent per-node DCGM diagnostics (`DCGM_ST_IN_USE`).
- [#2187](https://github.com/NVIDIA/NVSentinel/pull/2187), [#2508](https://github.com/NVIDIA/NVSentinel/pull/2508), [#2566](https://github.com/NVIDIA/NVSentinel/pull/2566) — `gpu-health-monitor` 4.8+ lane, configurable CEL version lanes, and `nvidia-labeler` split.
- [ADR-044](044-dcgm-source-modes.md), superseded in part: `embedded-mode` hostengine ownership moves from `gpu-health-monitor` to `nvsentinel-dcgm-proxy`.
- [ADR-026](026-preflight-checks.md), [ADR-040](040-external-remediation-request.md), [ADR-049](049-node-validation.md), [ADR-070](070-vendor-neutral-core.md), [ADR-077](077-nvidia-labeler.md).
- [NVIDIA/DCGM#108](https://github.com/NVIDIA/DCGM/issues/108#issuecomment-1726524254) — Running more than one `nv-hostengine` instance on a host.
- [DCGM product lifecycle](https://github.com/NVIDIA/DCGM/blob/master/docs/support_EOL.md), [DCGM changelog](https://docs.nvidia.com/datacenter/dcgm/latest/release-notes/changelog.html), [DCGM module version check](https://github.com/NVIDIA/DCGM/blob/master/modules/DcgmModule.cpp).
- [go-dcgm #144](https://github.com/NVIDIA/go-dcgm/pull/144) and [go-dcgm v1.4801.1](https://github.com/NVIDIA/go-dcgm/releases/tag/v1.4801.1).
- [NVIDIA GPU Operator Upgrade Guide](https://docs.nvidia.com/datacenter/cloud-native/gpu-operator/latest/upgrade.html) and [DCGM Exporter 4.9.0](https://github.com/NVIDIA/dcgm-exporter/releases/tag/v4.9.0).
