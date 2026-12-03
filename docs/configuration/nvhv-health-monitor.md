# NVHV Health Monitor Configuration

## Overview

The NVHV Health Monitor runs [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as a sidecar on each GPU node, polls its verdict, and publishes the faults in it as health events. This document covers every Helm configuration option, and how to observe and troubleshoot the monitor. For how the monitor works and the health events that it sends, see [NVHV Health Monitor](../nvhv-health-monitor.md).

## Prerequisites

### NVHV Image

NVSentinel does not publish an NVHV image. Build one from a pinned NVHV release, v0.4.1 or later, push it to a registry that your nodes can pull from, and set it in `nvhv.image`. The image must run `health-validation serve` and carry the native libraries that its checks load.

### GPU Nodes

The DaemonSet runs only on nodes with both labels:

- `nvidia.com/gpu.present=true`
- `nvsentinel.dgxc.nvidia.com/driver.installed=true`

If the GPU nodes have taints, set tolerations for them, for example in `global.tolerations`.

### GPU Access

NVHV reads GPUs through NVML, so its container needs the driver libraries. The chart supports two ways:

- **NVIDIA runtime class** (default). The pod sets `runtimeClassName: nvidia`. Set `runtimeClassName` to another name, or to `""` to omit it.
- **DRA.** With `global.gpuDraEnabled: true`, the chart creates a ResourceClaimTemplate, and Kubernetes creates one claim from it for each pod. The claim requests every GPU of the node (`deviceClassName: gpu.nvidia.com`, `allocationMode: All`) with `adminAccess: true`, so it does not take the GPUs from workloads. Only the `nvhv` container uses the claim. The pod then sets no runtime class. The namespace of NVSentinel needs the label `resource.kubernetes.io/admin-access=true`.

### Host Journal Access

NVHV reads Xid lines from the host journal by running `journalctl`. Its image has none, so the chart puts a small script first in the `PATH` of the `nvhv` container. The script runs `chroot /host /usr/bin/journalctl` with the same arguments. For this, the chart:

- mounts the host root (`/`) read-only at `/host` in the `nvhv` container only
- runs the `nvhv` container as root, with every capability dropped except `SYS_CHROOT`, and without privilege escalation

The host must have `journalctl` at `/usr/bin/journalctl`. Admission policies that forbid root containers or `hostPath` volumes block the pod.

### DCGM Hostengine

The GPU power, power-limit, pstate, throttle and NVLink fabric checks of NVHV read DCGM. NVHV connects to a running DCGM hostengine (`nv-hostengine`), and never starts DCGM itself.

Only the GPU Operator's DCGM Service is supported. The chart sets `HV_DCGM_ADDRESS` in the `nvhv` container from `nvhv.dcgmAddress`:

```yaml
nvhv-health-monitor:
  nvhv:
    dcgmAddress: "nvidia-dcgm.gpu-operator.svc:5555,nvidia-dcgm-dra.gpu-operator.svc:5555"
```

The value is an ordered, comma-separated list of `host:port` entries, and NVHV uses the first that answers. The default lists the DCGM Services of the GPU Operator in the standard mode and in DRA mode; a cluster has one of them. Each address that does not answer adds about 5 seconds to each new DCGM connection of NVHV, so if you know which Service your cluster runs, list only that one. Set `""` to leave out `HV_DCGM_ADDRESS`, so that NVHV connects to `localhost`.

`HV_DCGM_ADDRESS` needs NVHV v0.4.1 or later. An older release ignores it and connects only to `localhost`.

A DCGM hostengine outside the GPU Operator (`external-hostengine`) and embedded DCGM (`embedded-mode`) are not supported yet.

### Known Limitations

Read [Known Limitations](../nvhv-health-monitor.md#known-limitations) before you enable the module. In short:

- DCGM checks support only the GPU Operator's DCGM Service, and need NVHV v0.4.1 or later. See [DCGM Hostengine](#dcgm-hostengine). Where NVHV reaches no hostengine, every such node raises `NVHVGPUCollectionFailure` and `NVHVNVLINKCollectionFailure`.

## Configuration Reference

### Module Enable/Disable

Controls whether Helm deploys the NVHV Health Monitor module. By default, the module is disabled.

```yaml
global:
  nvhvHealthMonitor:
    enabled: true
```

### NVHV Sidecar

```yaml
nvhv-health-monitor:
  nvhv:
    image:
      repository: <registry>/health-validation   # required
      tag: <tag>                                 # required
      pullPolicy: IfNotPresent
    command: ["/health-validation"]
    port: 8080
    dcgmAddress: "nvidia-dcgm.gpu-operator.svc:5555,nvidia-dcgm-dra.gpu-operator.svc:5555"
    securityContext:
      runAsUser: 0
      allowPrivilegeEscalation: false
      capabilities:
        drop: ["ALL"]
        add: ["SYS_CHROOT"]
    resources:
      requests:
        cpu: 100m
        memory: 256Mi
      limits:
        cpu: "1"
        memory: 1Gi
```

The chart fails to render without `nvhv.image.repository` and `nvhv.image.tag`. The chart runs NVHV as `health-validation serve` on `127.0.0.1:<port>`. NVHV listens only on loopback, so only the monitor in the same pod can call it. The default `securityContext` is what the journal access needs; see [Host Journal Access](#host-journal-access).

NVHV is a native sidecar: an init container with `restartPolicy: Always`, so Kubernetes restarts it on its own. It has no startup probe, so the monitor starts at once, and its first polls fail until NVHV listens. This raises no health event unless it lasts longer than `unreachableThreshold`.

### Monitor Image

```yaml
nvhv-health-monitor:
  image:
    repository: ghcr.io/nvidia/nvsentinel/nvhv-health-monitor
    pullPolicy: IfNotPresent
    tag: ""            # defaults to the chart appVersion
```

### Poll Interval

```yaml
nvhv-health-monitor:
  pollInterval: 15s
```

How often the monitor calls NVHV. Polls never overlap. If a call takes longer than the interval, the next poll starts when the call returns.

### Outage Thresholds

```yaml
nvhv-health-monitor:
  unreachableThreshold: 5m
  collectionFailureThreshold: 5m
```

- `unreachableThreshold` is how long calls to NVHV can keep failing before the monitor sends `NVHVUnreachable`. A short failure, such as an NVHV restart, sends no health event.
- `collectionFailureThreshold` is how long the checks of one category, such as Xid or GPU, can keep failing to collect their data, while NVHV answers, before the monitor sends `NVHV<KIND>CollectionFailure`. While `NVHVUnreachable` is raised, the monitor raises no collection failure.

### Processing Strategy

```yaml
nvhv-health-monitor:
  processingStrategy: STORE_ONLY  # or EXECUTE_REMEDIATION
```

The processing strategy of every health event of the monitor. Use `STORE_ONLY` or `EXECUTE_REMEDIATION`. The chart does not check the value; the monitor fails to start if the value is not a processing strategy.

- `STORE_ONLY` (default) records and exports the health events, but keeps them out of the remediation pipeline: no node condition and no cordon.
- `EXECUTE_REMEDIATION` lets NVSentinel act on the health events. The bundled Fault Quarantine ruleset then cordons a node on every fatal health event of the monitor.

Faults get no healthy event. Only `NVHVUnreachable` and `NVHV<KIND>CollectionFailure` do. Thus, with `EXECUTE_REMEDIATION`, a node that a fault cordoned stays cordoned until something else clears it. Use `EXECUTE_REMEDIATION` only if you have that process.

### Publishing Target

```yaml
nvhv-health-monitor:
  publishTo: socket   # or deployment
```

- `socket` (default) sends the health events to the node-local Platform Connectors socket.
- `deployment` sends them to the deployment platform connector through the `HEALTH_PUBLISH_*` environment variables. This needs `platformConnector.deployment.enabled: true`, which in turn needs `global.platformConnectorAuth.enabled: true`. The chart fails to render otherwise.

### State File

```yaml
nvhv-health-monitor:
  stateHostPath: /var/lib/nvsentinel/nvhv-health-monitor
```

The host directory of the state file of the monitor. The file keeps the position of the Xid window and the outage events that are raised. Thus, a restarted monitor reads the Xid lines that were logged while it was down, and sends the healthy events of the outages that it raised. An init container gives the directory to the non-root user of the monitor.

If you delete the file, the next monitor starts its Xid window at its start time, and forgets which outage events it raised.

### Resources, Logging and Scheduling

```yaml
nvhv-health-monitor:
  resources:
    requests:
      cpu: 50m
      memory: 128Mi
    limits:
      cpu: 500m
      memory: 512Mi
  logLevel: info          # debug, info, warn or error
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

The global `nodeSelector`, `affinity`, `tolerations` and `priorityClassName` override these values when they are set. The chart always adds the two GPU node labels to the node selector.

## Fault Quarantine Ruleset

The Fault Quarantine chart includes the `NVHV health monitor fatal error ruleset`. It matches `event.agent == 'nvhv-health-monitor' && event.isFatal == true`, skips the nodes that opted out of NVSentinel management, and cordons the node. The ruleset acts only on health events with `EXECUTE_REMEDIATION`. With the default `STORE_ONLY`, it never matches.

## Observing

### Metrics

The monitor exports Prometheus metrics on the `metrics` container port (`global.metricsPort`, default 2112) at `/metrics`. For the list, see [Metrics](../METRICS.md#nvhv-health-monitor).

### Probes

- The liveness probe (`/healthz` on the metrics port) fails only when the poll loop stops completing polls. An NVHV outage does not fail it. The `NVHVUnreachable` health event and the `nvhv_health_monitor_unreachable` metric report the outage.
- The readiness probe checks `/metrics`.

### Logs

Read the logs of both containers:

```bash
kubectl logs -n <namespace> <pod> -c nvhv-health-monitor
kubectl logs -n <namespace> <pod> -c nvhv
```

## Troubleshooting

| Symptom | Meaning | Action |
|---------|---------|--------|
| `helm install` fails with `nvhv.image.repository is required` | No NVHV image is set | Set `nvhv-health-monitor.nvhv.image.repository` and `tag` |
| The DaemonSet schedules fewer pods than there are GPU nodes | The nodes lack the two GPU labels, or have taints that the pod does not tolerate | Check the node labels. Set `global.tolerations` |
| The pod is not created, with an admission error | A policy forbids root containers, the `SYS_CHROOT` capability or `hostPath` volumes | Allow them for the NVHV Health Monitor. See [Host Journal Access](#host-journal-access) |
| The pod stays `Pending` in DRA mode | Its GPU claim is not allocated, for example because the namespace lacks the label `resource.kubernetes.io/admin-access=true` | Check the pod's `ResourceClaim` and the namespace label |
| `NVHVXIDCollectionFailure` is raised, and the NVHV logs show `journalctl` errors | NVHV cannot read the host journal, for example because the host has no `/usr/bin/journalctl` | Check that the host has `journalctl` at that path |
| `NVHVGPUCollectionFailure` and `NVHVNVLINKCollectionFailure` on every node, and the NVHV logs show `error connecting to nv-hostengine` | NVHV reaches no GPU Operator DCGM Service at any address in `nvhv.dcgmAddress`, or the NVHV release is older than v0.4.1, so it ignores `HV_DCGM_ADDRESS` and tries only `localhost` | Check that the GPU Operator runs DCGM, the Service name and port, and that NVHV is v0.4.1 or later. See [DCGM Hostengine](#dcgm-hostengine) |
| `nvhv_health_monitor_unreachable` is `1` and `evaluate_failures_total` rises with `code="IncompatibleSchema"` | The verdict schema of NVHV does not match the monitor, for example after an NVHV upgrade. The `NVHVUnreachable` message says so | Run an NVHV release that this monitor supports |
| `nvhv_health_monitor_unreachable` is `1` with `Unavailable` or `DeadlineExceeded` | NVHV is down, restarting or too slow | Read the logs of the `nvhv` container |
| `NVHV<KIND>CollectionFailure` is raised | NVHV answers, but the checks of that category cannot read their data, for example a journal read that times out | Read the message of the health event and the NVHV logs |
| `publish_failures_total` rises | The platform connector does not accept the batches | Check the Platform Connectors pod on the node, or the deployment platform connector and its authentication |
| Health events appear, but no node condition or cordon | The processing strategy is `STORE_ONLY` | Expected by default. See [Processing Strategy](#processing-strategy) |
