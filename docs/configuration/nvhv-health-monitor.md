# NVHV Health Monitor Configuration

## Overview

The NVHV Health Monitor runs [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as a sidecar on each GPU node, polls its verdict, and publishes the faults in it as health events. This document covers its Helm configuration. For how the monitor works, its health events and known limitations, see [NVHV Health Monitor](../nvhv-health-monitor.md).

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
    securityContext:
      runAsUser: 0
      allowPrivilegeEscalation: false
      seccompProfile:
        type: RuntimeDefault
      capabilities:
        drop: ["ALL"]
    journalHostPaths:
      - /var/log
      - /run/log
    resources:
      requests:
        cpu: 100m
        memory: 256Mi
      limits:
        cpu: "1"
        memory: 1Gi
```

Neither NVSentinel nor NVHV publishes an NVHV image. Build one from a pinned NVHV release, v0.4.1 or later, push it to a registry that your nodes can pull from, and set it in `nvhv.image`. The image must run `health-validation serve` and carry the native libraries that its checks load. The image that NVHV's own build produces (see NVHV's [integration guide](https://github.com/dsx-ai-factory/health-validation/blob/main/docs/integration.md)) lacks two of them, so your image must add:

- `journalctl` from systemd 236 or later. See [Journal Host Paths](#journal-host-paths).
- the DCGM 4 client library (`libdcgm.so.4`), matching the version of the DCGM hostengine. See [DCGM Configuration](#dcgm-configuration).

The chart fails to render without `nvhv.image.repository` and `nvhv.image.tag`. The chart runs NVHV as `health-validation serve` on `127.0.0.1:<port>`. NVHV listens only on loopback, so only the monitor in the same pod can call it, except in the `external-hostengine` DCGM mode: the pod then uses the host network, so processes on the node and other pods on the host network can also reach the port. The default `securityContext` runs NVHV as root, because the journal files are owned by root, with every capability dropped and the `RuntimeDefault` seccomp profile. See [Journal Host Paths](#journal-host-paths).

The chart starts NVHV with `--cadence=CONTINUOUS`, so NVHV runs only the checks meant for normal operation. Its prolog checks, meant for the start of a job, do not run: `gpu_compute_apps`, `gpu_power_limit` and `gpu_sensor_throttle`. They expect an idle node, and `gpu_compute_apps` fails `CRITICAL` whenever a workload uses a GPU.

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
- `deployment` sends them to the deployment platform connector through the `HEALTH_PUBLISH_*` environment variables. This needs `platformConnector.deployment.enabled: true`, which in turn needs `global.platformConnectorAuth.enabled: true`. The chart fails to render otherwise. In the `external-hostengine` DCGM mode the pod publishes from the host network, so the network policy of the deployment platform connector admits every source on its gRPC port.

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

The global `nodeSelector`, `affinity`, `tolerations` and `priorityClassName` override these values when they are set. The chart always adds the labels `nvidia.com/gpu.present=true` and `nvsentinel.dgxc.nvidia.com/driver.installed=true` to the node selector.

With `affinity` and `global.affinity` empty, the pod gets a required node affinity on the GPU Operator's `nvidia.com/gpu.deploy.client` label. The pod runs when the label is `true` or absent, and leaves the node for any other value, such as `paused-for-driver-upgrade` or `paused-for-mig-change`. NVHV opens NVML on every poll, so it must not hold the GPUs while the driver is unloaded, the MIG layout changes, or a GPU is reset. A set `affinity` replaces this rule.

## GPU Access

```yaml
global:
  gpuDraEnabled: false
nvhv-health-monitor:
  runtimeClassName: nvidia
```

NVHV reads GPUs through NVML, so its container needs the driver libraries:

- **Runtime class** (default). The pod sets `runtimeClassName`, by default `nvidia`. Set another name, or `""` to omit the field.
- **DRA.** With `global.gpuDraEnabled: true`, the chart creates a ResourceClaimTemplate with an admin-access claim on every GPU of the node (`deviceClassName: gpu.nvidia.com`, `allocationMode: All`, `adminAccess: true`), which does not take the GPUs from workloads. Only the `nvhv` container uses the claim, and the pod sets no runtime class. The namespace of NVSentinel needs the label `resource.kubernetes.io/admin-access=true`. `global.gpuDraEnabled` must be a YAML boolean: the chart fails to render on a string such as `"false"`.

## Journal Host Paths

```yaml
nvhv-health-monitor:
  nvhv:
    journalHostPaths:
      - /var/log
      - /run/log
```

The host directories that hold the systemd journal. NVHV reads Xid lines from the host journal with the `journalctl` of its image. Each path is mounted read-only at the same path in the `nvhv` container, where `journalctl` looks: `/var/log` holds the persistent journal (`/var/log/journal`), and `/run/log` the volatile one (`/run/log/journal`). The volumes have type `Directory`, so the chart never creates a directory on the host. The chart also mounts `/etc/machine-id` read-only. Change the list only if the journal of your nodes is stored elsewhere.

## DCGM Configuration

The GPU power, power-limit, pstate, throttle and NVLink fabric checks of NVHV read DCGM. NVHV connects to a running DCGM hostengine (`nv-hostengine`), and never starts DCGM itself.

The chart takes the hostengine address from `global.dcgm`, the DCGM settings of NVSentinel, and sets it in the `HV_DCGM_ADDRESS` environment variable of the `nvhv` container. The value is an ordered, comma-separated list of `host:port` entries, and NVHV uses the first that answers. Each address that does not answer adds about 5 seconds to each new DCGM connection of NVHV.

| `global.dcgm.mode` | `HV_DCGM_ADDRESS` | Supported |
|--------------------|-------------------|-----------|
| `operator-service` (default) | Every `global.dcgm.service.endpoint` entry with `global.dcgm.service.port` (default 5555). By default `nvidia-dcgm-dra.gpu-operator.svc:5555,nvidia-dcgm.gpu-operator.svc:5555`. Not set when `global.dcgm.enabled` is `false` | Yes |
| `external-hostengine` | `global.dcgm.externalHostengine.endpoint` and `port`. By default `localhost:5555`. `global.dcgm.enabled` does not apply | Yes. The pod uses the host network, so that `localhost` is the node. See below |
| `embedded-mode` | Not set | No. NVHV has no hostengine to reach |
| Any other value | | No. The chart fails to render |

In `embedded-mode`, and in `operator-service` mode with `global.dcgm.enabled: false`, the chart passes NVHV a configuration file (`--config`) that disables its continuous DCGM checks: `gpu_average_power_draw`, `gpu_performance_state` and `nvlink_fabric`. Its other two DCGM checks, `gpu_power_limit` and `gpu_sensor_throttle`, are prolog checks that never run (see [NVHV Sidecar](#nvhv-sidecar)). NVHV reports them as skipped, and the monitor sends no collection failure for them.

In `external-hostengine` mode, the pod uses the host network (`hostNetwork: true`, `dnsPolicy: ClusterFirstWithHostNet`). Thus:

- the NVHV port (`nvhv.port`, default 8080, on the node's loopback) and the metrics port (`global.metricsPort`, default 2112) must be free on the node.
- the GPU health monitor cannot run in the same cluster: it also runs on the host network in this mode and binds the same metrics port. The chart fails to render while both `global.gpuHealthMonitor.enabled` and `global.nvhvHealthMonitor.enabled` are `true`.
- with `publishTo: deployment`, the network policy of the deployment platform connector admits every source on its gRPC port. See [Platform Connectors](./platform-connectors.md).

`HV_DCGM_ADDRESS` needs NVHV v0.4.1 or later. An older release ignores it and connects only to `localhost`. The image also needs `libdcgm.so.4`, matching the version of the hostengine. Without it, the DCGM checks fail to collect.
