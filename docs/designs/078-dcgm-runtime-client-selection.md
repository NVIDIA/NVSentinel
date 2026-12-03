# ADR-078: DCGM — Unified Version-Lane Client Selection for DCGM 4.x and Later

Status: Proposed (tracking issues [#2446](https://github.com/NVIDIA/NVSentinel/issues/2446), [#2447](https://github.com/NVIDIA/NVSentinel/issues/2447), [#2448](https://github.com/NVIDIA/NVSentinel/issues/2448)). Extends [ADR-044](044-dcgm-source-modes.md) to a unified per-lane client design across `gpu-health-monitor`, `preflight`, and `lifecycle-manager`. Covers DCGM 4.x and later.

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
  - **Version mismatch (**`DCGM_ST_VER_MISMATCH`**,** `-12`**):** The 4.8.0 `dcgmi diag` CLI (used by `lifecycle-manager`) sends `dcgmRunDiag_version12` (wire v14), which every hostengine older than 4.8.0 rejects with `-12`. By contrast, stock `dcgm:4.7.0-ubuntu24.04` completes `dcgmi diag --run 2 --json` against a `4.5.2` hostengine (because `dcgmRunDiag_version12` was introduced in `4.8.0`). Neither `gpu-health-monitor`'s 4.8.0 Python bindings nor `preflight-dcgm-diag`'s 4.8.0 `pydcgm` `RunDiagnostic` send that wire v14 command against `4.5.2`.
  - **Missing-function errors (**`DCGM_ST_FUNCTION_NOT_FOUND`**):** Newer 4.x Python clients (4.7.0 and 4.8.0 against a 4.5.2 hostengine) fail with `DCGM_ST_FUNCTION_NOT_FOUND` on `GetGpuAttributes` and `dcgmEntitiesGetLatestValues`. `gpu-health-monitor` handles this by skipping GPU serial numbers; `preflight-dcgm-diag` avoids it by reading GPU UUIDs through field watches (`DCGM_FI_DEV_GPU_UUID` with `dcgmGetValuesSince_v2`).

Today, only `gpu-health-monitor` uses per-lane images selected by `nvidia-labeler`'s `nvsentinel.dgxc.nvidia.com/dcgm.version` node label ([ADR-077](077-nvidia-labeler.md)). `lifecycle-manager` hardcodes a single image in `ValidationConfiguration`, and `preflight` injects its DCGM init container at pod admission — before Kubernetes schedules the pod onto a node — so the webhook cannot know which DCGM version runs on that node.

We evaluated four architectures (per-lane images with a preflight gate and Job, a node-local DCGM gRPC DaemonSet, a cluster-wide Helm version pin, and a multi-client `dcgm-select` image) plus a hybrid direct init-container fallback for `preflight`.

## Decision

Adopt **Architecture A**: `gpu-health-monitor`, `lifecycle-manager`, and `preflight` each run clean images built on official NVIDIA DCGM base images — one per active DCGM version lane — driven by one shared `nvsentinel.dgxc.nvidia.com/dcgm.version` node label written by `nvidia-labeler` from configurable CEL rules. Because `preflight`'s webhook runs before scheduling, `preflight` injects a ~2–3 MB static Go gate init container into user pods and runs the lane-matched `preflight-dcgm-diag` Job from its controller after the pod is bound to a node.

## Implementation

```mermaid
flowchart LR
    subgraph ControlPlane["NVSentinel Control Plane"]
        L["nvidia-labeler<br/>(CEL rules -> writes dcgm.version)"]
        LM["lifecycle-manager<br/>(reads dcgm.version -> stock DCGM image)"]
        PCtrl["preflight controller<br/>(reads dcgm.version -> lane diag Job)"]
        PW["preflight webhook<br/>(injects static Go preflight-dcgm-gate)"]
    end

    subgraph Node["GPU Node (example: DCGM 4.8.0)"]
        HE["nvidia-dcgm.gpu-operator.svc:5555<br/>(internalTrafficPolicy: Local)"]
        KSock["kubelet PodResources socket<br/>(/var/lib/kubelet/pod-resources)"]
        GHM["gpu-health-monitor<br/>(clean -dcgm-48.x image)"]
        LCMJob["dcgm-diag-test Job<br/>(stock dcgm:4.8.0 image)"]
        Gate["User Pod initContainer:<br/>preflight-dcgm-gate (~2-3 MB static Go)"]
        PFJob["preflight-dcgm-diag Job<br/>(clean -dcgm-48.x image, nvsentinel ns)"]
    end

    L -. "dcgm.version=48.x" .-> GHM
    L -. "node label" .-> LM
    L -. "node label" .-> PCtrl
    PW -- "injects at admission" --> Gate
    Gate -- "HTTPS + projected SA token" --> PCtrl
    PCtrl -- "creates node-pinned Job" --> PFJob
    LM -- "creates node-pinned Job" --> LCMJob
    PFJob -- "reads Pod GPU UUIDs" --> KSock
    GHM --> HE
    PFJob --> HE
    LCMJob --> HE
```

### Ownership and configuration summary

`nvidia-labeler` ([ADR-077](077-nvidia-labeler.md), rendered by the `labeler` subchart) is the single writer of `nvsentinel.dgxc.nvidia.com/dcgm.version` (except in `external-hostengine` and `embedded-mode`, where operators set the label and `nvidia-labeler` preserves it). `gpu-health-monitor`, `lifecycle-manager`, and `preflight` only read that label.

| Component | Ownership | Helm `values.yaml` / CLI changes | Why it is changing |
|---|---|---|---|
| `nvidia-labeler` (`labeler` chart) | **Writes** `dcgm.version` on GPU nodes | `labeler.dcgmVersionLanes` list; `--dcgm-version-lanes-config-file` flag on `nvidia-labeler` | Replaces hardcoded `3.x`/`4.x` image regexes with configurable CEL semver rules so new lanes need no Go changes. |
| `gpu-health-monitor` | **Reads** `dcgm.version` via DaemonSet `nodeSelector` | `gpu-health-monitor.dcgm.lanes` list | Renders one DaemonSet per active lane from `values.yaml` without adding a new template file per DCGM release. |
| `lifecycle-manager` | **Reads** `dcgm.version` in controller before creating validation Job | `lifecycle-manager.config.tests.dcgm-diag-test.imageByNodeLabel` | Picks the matching stock NVIDIA DCGM image per node instead of one hardcoded image for the whole cluster. |
| `preflight` | **Reads** `dcgm.version` in controller after pod scheduling | `preflight.dcgmDiag` (`image`, `imageByNodeLabel`, `jobTimeout`) | Moves DCGM image selection after scheduling so each node runs its matching `preflight-dcgm-diag` lane image while user pods pull only a ~2–3 MB gate container. |

### 1. NVIDIA labeler: configurable CEL version lanes ([#2508](https://github.com/NVIDIA/NVSentinel/pull/2508))

`nvidia-labeler` replaces hardcoded DCGM image regexes with an ordered `dcgmVersionLanes` list in `distros/kubernetes/nvsentinel/charts/labeler/values.yaml`. The first lane whose CEL semver expression evaluates to `true` sets `nvsentinel.dgxc.nvidia.com/dcgm.version` on the node. Only the numeric `major.minor.patch` prefix of the DCGM image tag is parsed (ignoring suffixes such as `-1-ubuntu24.04`).

```yaml
labeler:
  dcgmVersionLanes:
    - label: "4.x"
      expression: "version.major() == 4 && version.isLessThan(semver('4.8.0'))"
    - label: "48.x"
      expression: "version.major() == 4 && !version.isLessThan(semver('4.8.0'))"
```

- **Non-operator modes:** When `--assume-dcgm-available` is enabled (`external-hostengine` and `embedded-mode`, [ADR-044](044-dcgm-source-modes.md)), `nvidia-labeler` preserves every lane label configured in `dcgmVersionLanes` rather than hardcoded `3.x`/`4.x`. In `operator-service` mode, both `ClusterPolicy` (`nvidia-dcgm`) and `GPUCluster`/DRA (`nvidia-dcgm-dra`) pods are matched.
- **ADR-040 opt-out preserved:** `nvidia-labeler` still removes `nvsentinel.dgxc.nvidia.com/dcgm.version` when a node carries `nvsentinel.dgxc.nvidia.com/managed=false`, evicting `gpu-health-monitor` during External Remediation Requests.
- **ADR-070 / ADR-077 alignment:** All DCGM version-lane logic lives in `nvidia-labeler` ([ADR-077](077-nvidia-labeler.md)), keeping the core `labeler` module free of NVIDIA code ([ADR-070](070-vendor-neutral-core.md)).

### 2. GPU health monitor: values-driven per-lane DaemonSets ([#2187](https://github.com/NVIDIA/NVSentinel/pull/2187))

`distros/kubernetes/nvsentinel/charts/gpu-health-monitor/values.yaml` lists active lanes, and one `daemonsets.yaml` template renders a `gpu-health-monitor-dcgm-<lane>` DaemonSet per entry with `nodeSelector: nvsentinel.dgxc.nvidia.com/dcgm.version: "<lane>"` and image tag `<tag>-dcgm-<lane>` (`-dcgm-4.x` on `4.7.0-ubuntu24.04`, `-dcgm-48.x` on `4.8.0-ubuntu24.04`):

```yaml
gpu-health-monitor:
  dcgm:
    lanes:
      - "4.x"
      - "48.x"
```

- **Handling** `-12` **(**`DCGM_ST_VER_MISMATCH`**):** On `-12`, `gpu-health-monitor` stays running instead of crash-looping, increments `dcgm_api_failures_total{error_name="version_mismatch"}`, and emits a fatal `GpuDcgmConnectivityFailure` (`CONTACT_SUPPORT`, subject to `runtimeDebounce.failureThreshold`); `wait-for-dcgm` hands off immediately so the main container reports the mismatch. Once the matching lane pod connects and emits a healthy event, the node uncordons automatically.

### 3. Lifecycle manager: node-label image selection using stock DCGM images ([#2448](https://github.com/NVIDIA/NVSentinel/issues/2448))

`lifecycle-manager` already knows the target `nodeName` and watches `Node` objects before creating each validation Job. Add an optional, backwards-compatible `imageByNodeLabel` field to `TestConfig` (`lifecycle-manager/api/v1alpha1/validationconfiguration_types.go`):

```yaml
lifecycle-manager:
  config:
    tests:
      dcgm-diag-test:
        provider: k8s-job-provider
        # Fallback image when the target node has no matching DCGM version lane label.
        image: nvcr.io/nvidia/cloud-native/dcgm:4.7.0-ubuntu24.04
        imageByNodeLabel:
          labelKey: nvsentinel.dgxc.nvidia.com/dcgm.version
          images:
            "4.x": nvcr.io/nvidia/cloud-native/dcgm:4.7.0-ubuntu24.04
            "48.x": nvcr.io/nvidia/cloud-native/dcgm:4.8.0-ubuntu24.04
```

- **Lookup, fallback, and retry:** For single-node tests (`supportsBatchingNodes: false`), the controller selects the image matching the node's `labelKey` label or warns and falls back to `image` when missing or unmapped (including when `nvidiaLabeler.enabled` is `false`). Each retry (`k8s-job-provider.retries`) re-reads the node label, so a `-12` failure on a stale label recovers once `nvidia-labeler` updates the node.
- **Hostengine routing ([ADR-044](044-dcgm-source-modes.md)):** `operator-service` keeps the existing `nvidia-dcgm-dra` / `nvidia-dcgm` Service lookup; `external-hostengine` sets `hostNetwork: true` (`dnsPolicy: ClusterFirstWithHostNet`) and targets `global.dcgm.externalHostengine` (`localhost:5555`); `embedded-mode` is unsupported (no shared node listener).

### 4. Preflight: static Go gate and controller-launched lane-matched Job ([#2447](https://github.com/NVIDIA/NVSentinel/issues/2447))

Unlike `gpu-health-monitor` and `lifecycle-manager`, `preflight`'s mutating webhook runs before scheduling, so it cannot know which DCGM version runs on the target node. Supporting multiple DCGM versions across nodes in the same cluster forces diagnostic execution out of the user Pod and into a post-scheduling Job. Once execution leaves the user Pod, Kubernetes no longer enforces caller identity, GPU ownership, or Pod-lifecycle coupling, so the controller API re-establishes all three. Without the multi-version per-node requirement, `preflight` can stay on a much simpler direct init-container model (see [Preflight alternative](#preflight-alternative-keep-direct-init-container-with-per-lane-images)).

Instead of injecting a multi-gigabyte DCGM image into user pods, the `preflight-dcgm-diag` entry in `initContainers` uses the small `preflight-dcgm-gate` image (~2–3 MB static Go binary, `CGO_ENABLED=0`, no DCGM or NVML libraries) while keeping its existing `name`, `defaultEnabled`, and `DCGM_*` `env` settings (so existing pod annotations and check overrides keep working). `distros/kubernetes/nvsentinel/charts/preflight/values.yaml` adds `dcgmDiag` using the same `image` + `imageByNodeLabel` structure as `lifecycle-manager`:

```yaml
preflight:
  dcgmDiag:
    # Fallback Job image when the target node has no matching DCGM version lane label.
    image:
      repository: ghcr.io/nvidia/nvsentinel/preflight-dcgm-diag
      tag: ""
      tagSuffix: "-dcgm-4.x"
    imageByNodeLabel:
      labelKey: nvsentinel.dgxc.nvidia.com/dcgm.version
      images:
        "4.x":
          repository: ghcr.io/nvidia/nvsentinel/preflight-dcgm-diag
          tag: ""
          tagSuffix: "-dcgm-4.x"
        "48.x":
          repository: ghcr.io/nvidia/nvsentinel/preflight-dcgm-diag
          tag: ""
          tagSuffix: "-dcgm-48.x"
    jobTimeout: "15m"
```

```mermaid
sequenceDiagram
    autonumber
    participant Pod as User GPU Pod
    participant WH as preflight webhook
    participant Ctrl as preflight controller
    participant Job as preflight-dcgm-diag Job
    participant Node as Kubelet and DCGM on Node X

    Pod->>WH: Pod CREATE (before scheduling)
    WH-->>Pod: Inject preflight-dcgm-gate + projected SA token + CA
    Note over Pod,Node: Scheduled to Node X and GPUs allocated by Kubelet
    Pod->>Ctrl: POST /v1/dcgm-diag (Bearer SA token, no GPU UUIDs)
    Ctrl->>Ctrl: TokenReview + verify active gate + pick Node X lane image
    Ctrl->>Job: Create Job pinned to Node X (0 GPU requests)
    Ctrl-->>Pod: 202 Accepted (jobName)
    Job->>Node: Read Pod GPU UUIDs (PodResources for device-plugin)
    Job->>Ctrl: GET /v1/dcgm-diag/jobName/verify-target (confirm Pod UID)
    Job->>Node: Map UUIDs -> GPU IDs, RunDiagnostic
    Job->>Ctrl: GET /v1/dcgm-diag/jobName/verify-target (reconfirm before publish)
    Job->>Node: Publish HealthEvents to platform-connectors
    loop Poll every 2s until terminal
        Pod->>Ctrl: GET /v1/dcgm-diag/jobName (Bearer SA token)
        Ctrl-->>Pod: running / succeeded / failed
    end
    Pod->>Ctrl: DELETE /v1/dcgm-diag/jobName (wait for Job stop)
    Note over Pod: Gate exits 0 (start workload) or 1 (block Pod)
```

#### Controller API and Job spec

All endpoints use HTTPS (`nvsentinel-preflight-ca`) with `Authorization: Bearer <projected SA token>` (`audience: nvsentinel-preflight`), verified via `TokenReview` (`ServiceAccountTokenPodNodeInfo`). The webhook mounts this token only on the `preflight-dcgm-diag` init container, never on workload containers.

| Endpoint | Caller | Behavior |
|---|---|---|
| `POST /v1/dcgm-diag` | Gate | Validates `pod-name`, `pod-uid`, `node-name` claims (`401` if missing) and that `preflight-dcgm-diag` is actively `Running` (`403` if absent, finished, or behind an incomplete init container; retryable `503` during brief kubelet startup sync). Creates or returns Job `preflight-dcgm-<sha256(podUID)[:16]>` (falling back to `dcgmDiag.image` if the node label is missing, or `500` if cleared). |
| `GET /v1/dcgm-diag/{jobName}` | Gate | Read-only. Checks `target-pod-uid == claims.PodUID` (`403` on mismatch). Returns `running`, `succeeded`, or `failed`. |
| `DELETE /v1/dcgm-diag/{jobName}` | Gate | Checks `target-pod-uid == claims.PodUID` (`403` on mismatch). Foreground-deletes the Job and waits for the Job pod to exit (`dcgmStopDiagnostic` done) before returning `204` (`204` if already gone). |
| `GET /v1/dcgm-diag/{jobName}/verify-target` | Diag Job | Confirms the target Pod is still live on `Node X` with `UID == TARGET_POD_UID`, `preflight-dcgm-diag` has not exited `0`, and (for DRA) each GPU `ResourceClaim` remains exclusively reserved for that Pod (called before `RunDiagnostic` and before publishing `HealthEvent`s). |

Each created Job sets `spec.template.spec.nodeName = claims.NodeName`, `0` GPU requests, `activeDeadlineSeconds: jobTimeout` (operators must raise `jobTimeout` for long levels such as `DCGM_DIAG_LEVEL=4`; the Pod deadline matches `jobTimeout`, `ttlSecondsAfterFinished` matches the gate timeout, and the gate timeout is `jobTimeout + 5m` so it exceeds `2m` `POST` retries + `jobTimeout` + grace, while accepting transient overlap if `DELETE` is unavailable during an outage), `automountServiceAccountToken: false`, label `nvsentinel.nvidia.com/target-pod-uid=<podUID>`, and mounts its own `nvsentinel-preflight` token + CA bundle. The controller copies only the target Pod's `NoExecute` tolerations onto the Job and passes literal (`value`) `DCGM_DIAG_*` and `DCGM_HOSTENGINE_ADDR` settings from `preflight`'s own `initContainers` config (Helm and controller config validation reject `valueFrom` on `DCGM_DIAG_*` so it never resolves against `nvsentinel` or silently falls back to defaults). Pod finalizers are intentionally avoided on customer pods so pods never wedge in `Terminating`; on abrupt force-delete or controller outages, a Pod-deletion watch and Job deadlines provide eventual cleanup (accepting brief transient overlap until the diagnostic stops).

#### GPU lookup and hostengine routing

The webhook copies the Pod's GPU requests and DRA claims onto the gate container ([ADR-026](026-preflight-checks.md)), so kubelet holds those GPUs until the gate exits. `POST /v1/dcgm-diag` accepts **no GPU UUIDs from the caller**. In both DRA and device-plugin modes, if the connected hostengine cannot map every target GPU UUID to a hostengine GPU ID, the Job fails (`exit 1`) without running a partial diagnostic.

| Mode                                 | Behavior                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **DRA** (`gpu.nvidia.com`)           | Controller verifies each bound GPU `ResourceClaim` referenced by `spec.containers` (excluding any claim also referenced by a restartable init sidecar with `restartPolicy: Always`, matching the device-plugin rule) is exclusively reserved for this Pod (`status.reservedFor` contains only `claims.PodUID`, rejecting shared claims, `adminAccess`, and `shareID != nil` allocations with `403`), resolves UUIDs from Node `X` `ResourceSlice`s (`uuid` attribute), and passes `TARGET_GPU_UUIDS` (`403` if empty). Job runs as UID/GID `65532` with no kubelet mount and calls `/verify-target` before `RunDiagnostic`. |
| **Device-plugin** (`nvidia.com/gpu`) | Controller passes `TARGET_CONTAINER_NAMES` (the Pod's `spec.containers` names, none of which can start until the gate exits `0`, excluding any running restartable init sidecars). Job mounts `<kubeletRootDir>/pod-resources` (read-only `hostPath`, `runAsUser: 0`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, same as `pod-device-mapper`), calls `PodResourcesLister.List` for `(TARGET_POD_NAMESPACE, TARGET_POD_NAME)`, and collects `nvidia.com/gpu` IDs from `TARGET_CONTAINER_NAMES` while excluding any ID present on other `pRes.Containers` entries (because kubelet `Admit` populates `spec.containers` from the gate's `devicesToReuse` pool while keeping restartable init sidecars disjoint, this yields the exact idle GPUs held for the Pod even though `PodResourcesLister` omits non-restartable init containers). Rejects missing or shared/time-sliced (`::<replica>`) GPUs (`exit 1`) and calls `/verify-target` before `RunDiagnostic`. |
| `operator-service` (default)         | Job connects to GPU Operator's `nvidia-dcgm` / `nvidia-dcgm-dra` Service (`internalTrafficPolicy: Local` keeps traffic on Node `X`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `external-hostengine`                | Job sets `hostNetwork: true` (`dnsPolicy: ClusterFirstWithHostNet`) and connects to `global.dcgm.externalHostengine` (`localhost:5555`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `embedded-mode`                      | Unsupported (hostengine is pod-local loopback only). Helm `fail`s if `preflight-dcgm-diag` is enabled; disable the check in `values.yaml` for NCCL-only preflight.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

### Adding a future DCGM release

Supporting a new breaking DCGM release requires zero Go, Python, or Helm template code changes:

1. Build and publish clean per-lane images on the new official NVIDIA DCGM base for `gpu-health-monitor` and `preflight-dcgm-diag` (for example `-dcgm-5.x`).
2. Add the new lane entry to `gpu-health-monitor.dcgm.lanes`, `preflight.dcgmDiag.imageByNodeLabel.images`, and `lifecycle-manager.config.tests.dcgm-diag-test.imageByNodeLabel.images` (stock NVIDIA DCGM image), deploy those consumers, and wait for the new DaemonSet and controllers to become ready before proceeding to Step 3 so the new DaemonSet and Job images exist before any node changes labels.
3. Add the new CEL rule to `labeler.dcgmVersionLanes`. Because rules are evaluated in order and stop at the first match, insert any narrower minor-version rule (for example `>= 4.9.0`) before an overlapping catch-all rule (or tighten the earlier rule's upper bound).
4. Remove retired lanes from those four `values.yaml` lists once supported clusters move past them (keeping at most two active lanes), and advance the fallback `image` in `lifecycle-manager` and `preflight.dcgmDiag.image` to the new lowest active lane.

### Backwards compatibility and upgrade

- **NVIDIA labeler:** Existing `< 4.8.0` nodes keep `nvsentinel.dgxc.nvidia.com/dcgm.version=4.x`, so upgrading `nvidia-labeler` does not restart existing `gpu-health-monitor` pods.
- **GPU health monitor:** Rendering from `dcgm.lanes` keeps the exact DaemonSet names (`gpu-health-monitor-dcgm-4.x` and additive `gpu-health-monitor-dcgm-48.x`, which runs zero pods until a node gets `dcgm.version=48.x`).
- **Lifecycle manager:** `imageByNodeLabel` is optional (`omitempty`) on `TestConfig`. Existing `ValidationConfiguration` resources without it continue using `image`.
- **Preflight:** Keeping the check entry named `preflight-dcgm-diag` in `initContainers` preserves existing `nvsentinel.nvidia.com/preflight-checks` pod annotations, `defaultEnabled`, and literal `DCGM_*` `env` overrides (`valueFrom` on `DCGM_DIAG_*` is rejected at Helm/config load rather than silently dropped). Pods admitted before the upgrade finish running the legacy init container directly; during a `RollingUpdate` (even with `replicaCount: 1`), `preflight-dcgm-gate` retries `404` on `POST` (up to the `2m` retry cap) and `GET` if a request hits an older replica, succeeding once the rollout finishes within that cap (if a stalled rollout exceeds `2m`, `OnFailure`/`Always` pods are retried by kubelet while `restartPolicy: Never` pods fail closed in `Init:Error` and must be recreated). On `helm rollback` to an earlier release without `/v1/dcgm-diag`, newly admitted pods return to direct init-container injection (allow any running gate init containers to finish first, or recreate pods that fail closed in `Init:Error`).

## Rationale

- **Clean official images and YAML-only lane updates:** Every image builds directly on one official NVIDIA DCGM base image — no `.so`/binary copying, no `LD_LIBRARY_PATH` wrappers, and no code or template changes when future DCGM versions ship.
- **Single label contract and decoupled modules:** Reuses `nvidia-labeler`'s `dcgm.version` label from [#2508](https://github.com/NVIDIA/NVSentinel/pull/2508) and [#2187](https://github.com/NVIDIA/NVSentinel/pull/2187) across all three consumers without introducing cross-module gRPC calls or breaking [ADR-040](040-external-remediation-request.md) opt-out.
- **Untrusted user pods stay isolated:** User pods need zero Kubernetes RBAC and zero `hostPath` mounts, and GPU UUIDs come from Kubernetes or kubelet rather than caller input.

## Consequences

### Positive

- User pods pull a ~2–3 MB gate binary instead of a multi-gigabyte DCGM image, no longer need network access to the DCGM hostengine from user namespaces, and gain `external-hostengine` (`localhost:5555`) support in `preflight` without setting `hostNetwork: true` on customer pods.
- Preventing cross-pod GPU targeting through `TokenReview` and `PodResources`/DRA does not restrict `shareProcessNamespace` or sidecar init containers on customer pods.

### Negative

- `preflight` adds a Job startup hop, controller RBAC (`TokenReview`, `Node`/`Pod`/`Namespace`/`ResourceClaim`/`ResourceSlice` read, CA `ConfigMap` sync, and namespace-scoped `Job` management), and a read-only `<kubeletRootDir>/pod-resources` `hostPath` mount (`runAsUser: 0`, `capabilities.drop: [ALL]`, `allowPrivilegeEscalation: false`) on device-plugin diagnostic Jobs in `nvsentinel`.
- Building per-lane multi-GB images for `preflight-dcgm-diag` increases CI build/scan time and node disk footprint when `preflight.imageCache` is enabled.

### Mitigations

- Keep fallback images in `lifecycle-manager` (`image`) and `preflight` (`dcgmDiag.image`) on the lowest active backward-compatible lane (`4.7.0` for DCGM `4.x`) so Jobs scheduled during brief label gaps still pass.

## Alternatives Considered

### Architecture B: Single node-local DCGM gRPC DaemonSet

Run DCGM libraries in one per-lane node-local DaemonSet (selected by `dcgm.version`) exposing a `RunDiagnostic` gRPC API over a Unix socket or `internalTrafficPolicy: Local` Service, turning `preflight` and `lifecycle-manager` into ~20 MB DCGM-free gRPC clients.

**Pros:** Isolates DCGM upgrades to one component, avoids the `preflight` Job startup hop, and serializes concurrent per-node diagnostics ([#1363](https://github.com/NVIDIA/NVSentinel/issues/1363)).

**Rejected** because it introduces a direct cross-module gRPC API to version and maintain, makes `preflight` and `lifecycle-manager` hard-dependent on deploying the DaemonSet on every GPU node, and still requires the same caller-auth, GPU-ownership, and cancellation controls as Section 4.

### Architecture C: Single clean image per component + cluster-wide Helm version pin

Publish clean per-version images (`-dcgm-4.7`, `-dcgm-4.8`) and switch all three components through one cluster-wide Helm value after GPU Operator upgrades finish (the `dcgm-exporter` model).

**Pros:** Simplest to build — no per-lane DaemonSets, no `nvidia-labeler` CEL lanes, and no `preflight` controller API.

**Rejected** because NVSentinel must support mixed-version clusters and automatic per-node transitions without manual Helm updates per cluster.

### Architecture D: Multi-client bundling inside one image (`dcgm-select`)

Copy `dcgmi`, `libdcgm.so*`, and Python bindings from multiple DCGM images into `/opt/dcgm/<version>` inside one container image and switch `LD_LIBRARY_PATH` / `PYTHONPATH` with a startup shell wrapper that probes the hostengine.

**Pros:** Single image and DaemonSet per component with no label lag or controller changes (~10 MB overhead per extracted 4.x client set).

**Rejected** because copying unpackaged binaries across stages breaks on upstream path/library changes, complicates CVE/SBOM auditing, and hits DCGM's hardcoded 100 ms `dcgmi -v` probe timeout.

### Preflight alternative: keep direct init container with per-lane images

Keep `nvidia-labeler`, `gpu-health-monitor`, and `lifecycle-manager` on Architecture A, while keeping `preflight-dcgm-diag` as a direct init container ([ADR-026](026-preflight-checks.md)) with clean per-lane images (`-dcgm-4.x` default on `4.7.0`, `-dcgm-48.x` on `4.8.0`) selected by a Helm value. During rolling 4.x upgrades, the default `-dcgm-4.x` image relies on DCGM's `client <= hostengine` compatibility across both `< 4.8.0` and `4.8.0+` nodes.

**Pros:** Removes all of Section 4's post-scheduling machinery (no gate binary, no controller HTTPS API, no `TokenReview`, no `kubelet.sock` mount, and no Job cancellation or force-delete edge cases) because kubelet natively enforces GPU isolation and Pod-lifecycle coupling.

**Cons:** Cannot automatically select per-node `preflight-dcgm-diag` images when one cluster mixes mutually incompatible DCGM versions (for example, `4.x` and a future `5.x`) without manual Helm updates or skipping diagnostics non-fatally on `-12`; user pods keep pulling multi-GB DCGM images and cannot reach a node-local `external-hostengine` (`localhost:5555`) without `hostNetwork: true`.

*(A related variant — patching* `spec.initContainers[*].image` *after scheduling and waking a waiter through a DownwardAPI annotation — was also rejected because it requires cluster-wide* `pods: patch` *RBAC, does not support* `external-hostengine`*, and depends on asynchronous kubelet DownwardAPI refreshes.)*

**Not chosen** because [#2447](https://github.com/NVIDIA/NVSentinel/issues/2447) calls for automatic per-node DCGM version selection in `preflight` across mixed-version clusters. If maintainers prefer to avoid Section 4's controller API and Job complexity until a breaking DCGM major release requires it, this hybrid option is the simplest fallback.

## Notes

- **Non-goals:** DCGM 3.x support (end-of-life 30 November 2026, [#2102](https://github.com/NVIDIA/NVSentinel/pull/2102)); MIG ([#2320](https://github.com/NVIDIA/NVSentinel/pull/2320)) and shared/time-sliced GPUs ([#2451](https://github.com/NVIDIA/NVSentinel/pull/2451)); serializing concurrent diagnostics on the same node (`DCGM_ST_IN_USE`, already handled by bounded retries in `preflight-dcgm-diag` and `dcgm-diag-test`, [#1363](https://github.com/NVIDIA/NVSentinel/issues/1363)); `pods/exec` into privileged `nvidia-dcgm` pods (rejected because granting `pods/exec` into privileged `gpu-operator` pods gives root-equivalent node access, and because `pods/exec` does not work for `gpu-health-monitor` or `external-hostengine`/`embedded-mode`).

## References

- [#2446](https://github.com/NVIDIA/NVSentinel/issues/2446), [#2447](https://github.com/NVIDIA/NVSentinel/issues/2447), [#2448](https://github.com/NVIDIA/NVSentinel/issues/2448) — DCGM 4.8.0 support across `gpu-health-monitor`, `preflight`, and `lifecycle-manager`.
- [#2102](https://github.com/NVIDIA/NVSentinel/pull/2102) — Removal of end-of-life DCGM 3.x support.
- [#2187](https://github.com/NVIDIA/NVSentinel/pull/2187), [#2508](https://github.com/NVIDIA/NVSentinel/pull/2508), [#2566](https://github.com/NVIDIA/NVSentinel/pull/2566) — `gpu-health-monitor` 4.8+ lane, configurable CEL version lanes, and `nvidia-labeler` split.
- [ADR-026](026-preflight-checks.md), [ADR-040](040-external-remediation-request.md), [ADR-044](044-dcgm-source-modes.md), [ADR-049](049-node-validation.md), [ADR-070](070-vendor-neutral-core.md), [ADR-077](077-nvidia-labeler.md).
- [DCGM product lifecycle](https://github.com/NVIDIA/DCGM/blob/master/docs/support_EOL.md), [DCGM changelog](https://docs.nvidia.com/datacenter/dcgm/latest/release-notes/changelog.html), [DCGM module version check](https://github.com/NVIDIA/DCGM/blob/master/modules/DcgmModule.cpp).
- [go-dcgm #144](https://github.com/NVIDIA/go-dcgm/pull/144) and [go-dcgm v1.4801.1](https://github.com/NVIDIA/go-dcgm/releases/tag/v1.4801.1).
- [NVIDIA GPU Operator Upgrade Guide](https://docs.nvidia.com/datacenter/cloud-native/gpu-operator/latest/upgrade.html) and [DCGM Exporter 4.9.0](https://github.com/NVIDIA/dcgm-exporter/releases/tag/4.9.0).
