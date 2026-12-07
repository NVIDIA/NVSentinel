# NVHV Health Monitor Configuration

## Overview

The NVHV Health Monitor runs [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as a sidecar on each GPU node, and publishes the faults that NVHV finds as health events. This document covers all Helm configuration options for system administrators. For how the monitor works, its health events and known limitations, see [NVHV Health Monitor](../nvhv-health-monitor.md).

## Configuration Reference

### Module Enable/Disable

Controls whether Helm deploys the NVHV Health Monitor module in the cluster. By default, the module is disabled.

```yaml
global:
  nvhvHealthMonitor:
    enabled: true
```

### NVHV Image

The image of the NVHV sidecar. Required: the chart fails to render without `repository` and `tag`.

```yaml
nvhv-health-monitor:
  nvhv:
    image:
      repository: <registry>/health-validation
      tag: <tag>
      pullPolicy: IfNotPresent
    command: ["/health-validation"]
```

Neither NVSentinel nor NVHV publishes an NVHV image. Build one from NVHV commit [`ed4bab1`](https://github.com/dsx-ai-factory/health-validation/commit/ed4bab1) or later, and push it to a registry that your nodes can pull from. The image must run `health-validation serve`. On top of the image that NVHV's own build produces (see NVHV's [integration guide](https://github.com/dsx-ai-factory/health-validation/blob/main/docs/integration.md)), add:

- `journalctl` from systemd 236 or later, to read the host journal. Build on a base that is not older than the operating system of the nodes.
- the DCGM 4 client library (`libdcgm.so.4`), matching the version of the DCGM hostengine. See [DCGM Configuration](#dcgm-configuration).

Set `command` only if your image puts the binary elsewhere.

### NVHV Port

The loopback port on which the monitor calls NVHV.

```yaml
nvhv-health-monitor:
  nvhv:
    port: 8080
```

Change it only if the port is taken. In the `external-hostengine` DCGM mode, the pod uses the host network, so the port must be free on the node. See [DCGM Configuration](#dcgm-configuration).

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

NVHV runs as root to read the journal files, which root owns, with every capability dropped. Admission policies that forbid root containers block the pod.

### Resources

CPU and memory requests and limits of the monitor container (`resources`) and of the NVHV container (`nvhv.resources`).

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
    tag: ""  # defaults to the chart appVersion
```

### Logging

Sets the verbosity level of the monitor logs.

```yaml
nvhv-health-monitor:
  logLevel: info  # Options: debug, info, warn, error
```

### Poll Interval

How often the monitor asks NVHV for a verdict.

```yaml
nvhv-health-monitor:
  pollInterval: 15s
```

### Outage Thresholds

How long an outage must last before the monitor sends an outage event.

```yaml
nvhv-health-monitor:
  unreachableThreshold: 5m
  collectionFailureThreshold: 5m
```

- `unreachableThreshold`: how long calls to NVHV can keep failing before the monitor sends `NVHVUnreachable`.
- `collectionFailureThreshold`: how long a check of one category, such as Xid or GPU, can keep failing to collect its data before the monitor sends `NVHV<KIND>CollectionFailure`.

Shorter outages, such as an NVHV restart, send no health event. See [Outage Events](../nvhv-health-monitor.md#outage-events).

### Processing Strategy

The processing strategy of every health event of the monitor.

```yaml
nvhv-health-monitor:
  processingStrategy: STORE_ONLY  # or EXECUTE_REMEDIATION
```

- `STORE_ONLY` (default) records and exports the health events, but NVSentinel does not act on them: no node condition and no cordon.
- `EXECUTE_REMEDIATION` lets NVSentinel act on them. The bundled Fault Quarantine ruleset cordons the node on every fatal health event of the monitor.

The monitor fails to start if the value is not a processing strategy. Before you use `EXECUTE_REMEDIATION`, read [Known Limitations](../nvhv-health-monitor.md#known-limitations): faults get no healthy event, so a cordoned node stays cordoned until you uncordon it.

### Publishing Target

Where the monitor sends its health events.

```yaml
nvhv-health-monitor:
  publishTo: socket  # or deployment
```

- `socket` (default) sends them to the node-local Platform Connectors socket.
- `deployment` sends them to the deployment platform connector. This needs `platformConnector.deployment.enabled: true` and `global.platformConnectorAuth.enabled: true`; the chart fails to render otherwise.

### State File

The host directory of the state file of the monitor.

```yaml
nvhv-health-monitor:
  stateHostPath: /var/lib/nvsentinel/nvhv-health-monitor
```

The file keeps the position of the Xid window and the outage events that are raised, so a restarted monitor misses no Xid and still clears its outage events. Keep the default unless `/var/lib` is not persistent on your nodes.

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

The global `nodeSelector`, `affinity`, `tolerations` and `priorityClassName` override these values when they are set. The chart always adds `nvidia.com/gpu.present=true` and `nvsentinel.dgxc.nvidia.com/driver.installed=true` to the node selector.

With `affinity` and `global.affinity` empty, the pod runs only on nodes whose `nvidia.com/gpu.deploy.client` label is `true` or absent. So it leaves a node while the GPU Operator pauses GPU clients, for example for a driver upgrade or a MIG change. A set `affinity` replaces this rule.

## GPU Access

How NVHV gets access to the GPUs of its node.

```yaml
global:
  gpuDraEnabled: false
nvhv-health-monitor:
  runtimeClassName: nvidia
```

- **Runtime class** (default). The pod uses the `runtimeClassName` runtime class, by default `nvidia`.
- **DRA.** With `global.gpuDraEnabled: true`, NVHV gets an admin-access claim on every GPU of its node instead, which does not take the GPUs from workloads. The namespace of NVSentinel needs the label `resource.kubernetes.io/admin-access=true`. Set `global.gpuDraEnabled` as a boolean: the chart fails to render on a string such as `"false"`.

## Journal Host Paths

The host directories that hold the systemd journal that NVHV reads.

```yaml
nvhv-health-monitor:
  nvhv:
    journalHostPaths:
      - /var/log
      - /run/log
```

`/var/log` holds the persistent journal and `/run/log` the volatile one. The chart mounts each path read-only at the same path in the NVHV container, and also mounts `/etc/machine-id`. Each path must exist on every node, or the pod does not start. Change the list only if your nodes store the journal elsewhere.

## DCGM Configuration

NVHV's GPU power-draw, performance-state and NVLink fabric checks read a running DCGM hostengine. The chart takes the hostengine address from `global.dcgm`, the DCGM settings of NVSentinel:

| `global.dcgm.mode` | NVHV connects to | Supported |
|--------------------|------------------|-----------|
| `operator-service` (default) | each `global.dcgm.service.endpoint` on `global.dcgm.service.port` (default 5555), in order | Yes |
| `external-hostengine` | `global.dcgm.externalHostengine.endpoint` and `port` (default `localhost:5555`) | Yes |
| `embedded-mode` | nothing | No |
| any other value | | No. The chart fails to render |

In `embedded-mode`, and in `operator-service` mode with `global.dcgm.enabled: false`, the chart turns off those three DCGM checks.

In `external-hostengine` mode, the pod uses the host network, so that `localhost` is the node. Thus:

- `nvhv.port` (default 8080) and `global.metricsPort` (default 2112) must be free on the node.
- the GPU health monitor cannot run in the same cluster, because it binds the same metrics port. The chart fails to render while both monitors are enabled.
- with `publishTo: deployment`, the network policy of the deployment platform connector admits every source on its gRPC port. See [Platform Connectors](./platform-connectors.md).

The NVHV image needs `libdcgm.so.4`, matching the version of the hostengine. Without it, the DCGM checks fail to collect.
