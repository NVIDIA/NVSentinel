# NVHV Health Monitor

## Overview

The NVHV Health Monitor publishes the results of [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as NVSentinel health events. NVHV runs node health checks, such as Xid detection and GPU checks, and returns one verdict for the node. Each result in the verdict has a severity and remediation actions.

The monitor runs NVHV as a sidecar in its own pod, one pod on each GPU node. Every poll interval, the monitor asks NVHV for a verdict. It turns each fault in the verdict into a health event, and publishes the health event to Platform Connectors. For the design and the reasons behind it, see [ADR-076](./designs/076-integration-with-nvhv.md).

The module is disabled by default. When you enable it, its health events use the `STORE_ONLY` processing strategy by default. Thus, NVSentinel records and exports the faults that NVHV finds, but does not act on them.

The NVHV integration is in its initial phase: checks and fault detection through NVHV are still being added. So its health events start in `STORE_ONLY` mode, which lets you review what NVHV reports before NVSentinel acts on it.

### Why Do You Need This?

- **One place for the checks.** NVHV owns the checks and their thresholds. NVSentinel reports what NVHV finds.
- **New checks need no monitor change.** When a new NVHV release adds a check, this monitor reports it without a code change.
- **Visible outages.** If NVHV stops answering, or a kind of check cannot read its data, the monitor reports it as a health event. Thus, a node where no check runs does not look healthy.

## How It Works

```mermaid
flowchart LR
  subgraph POD["GPU node: one pod, two containers"]
    MON["nvhv-health-monitor"]
    NVHV["NVHV sidecar<br/>(loopback only)"]
    MON -- "gRPC Evaluate, every poll" --> NVHV
  end
  MON -- "health events" --> PC["Platform Connectors"]
```

1. **Poll.** Every poll interval (default 15 seconds), the monitor calls the `Evaluate` API of NVHV on loopback and gets one verdict for the node.
2. **Read the Xid window.** Each request asks NVHV to read the Xid lines of the host journal since the end of the last window that the monitor read. The window moves forward only after the Xid checks ran and the health events of the poll were delivered. Thus, each Xid line is in exactly one verdict, and a window that failed is read again as part of the next one. The position is saved in the state file, so a restarted monitor continues from it.
3. **Turn results into faults.** A result whose check ran and whose severity is `CRITICAL`, `WARNING` or `INFO` is a fault. A skipped result, an `UNKNOWN` result and a result whose data could not be collected are not faults.
4. **Publish what is new.** The monitor publishes a fault when it is new, or when its severity or recommended action changed. It does not publish the same fault again at every poll. A `PASS` of the same check and entity ends the record of a fault. Thus, if the fault comes back later, the monitor publishes it again.
5. **Report outages.** If NVHV does not answer for longer than `unreachableThreshold`, or a kind of check keeps failing to collect its data for longer than `collectionFailureThreshold`, the monitor sends an outage event, and a healthy event when it ends. Both thresholds are 5 minutes by default; set them in the chart values (see [Outage Thresholds](./configuration/nvhv-health-monitor.md#outage-thresholds)).

The monitor publishes the faults of one poll as one batch. It updates its record of reported faults only after the platform connector accepted the batch. If publishing fails, the next poll computes the faults again against the same record.

## Health Events

### Faults

| Field | Value |
|-------|-------|
| `agent` | `nvhv-health-monitor` |
| `checkName` | `NVHV` followed by the check ID of NVHV in PascalCase, for example `gpu_xid_48` → `NVHVGpuXid48` |
| `componentClass` | The category of the check in upper case, for example `XID` or `GPU` |
| `isFatal` | `true` for `CRITICAL`; `false` for `WARNING` and `INFO` |
| `isHealthy` | `false` |
| `errorCode` | `["<check ID>"]` |
| `message` | The messages of the result, joined with `; ` |
| `recommendedAction` | From the first remediation action of the result: `reset_gpu` → `COMPONENT_RESET`, `restart_os` → `RESTART_VM`, any other action → `CONTACT_SUPPORT`. `NONE` when the operational state is `monitor` or the result has no action |
| `entitiesImpacted` | The GPU UUIDs in the affected entities of the result (`GPU_UUID`), and every PCI address among its observed values (`PCI`) |
| `processingStrategy` | The chart value `processingStrategy` (default `STORE_ONLY`) |

Faults get no healthy event. When a check passes again, the monitor only forgets the fault. Thus, use `EXECUTE_REMEDIATION` only if something else clears the node conditions and cordons that these health events cause.

### Outage Events

| Check name | Raised when | Cleared when |
|------------|-------------|--------------|
| `NVHVUnreachable` | Calls to NVHV fail for longer than `unreachableThreshold` (default 5 minutes). A verdict schema that does not match the monitor also counts | NVHV answers again |
| `NVHV<KIND>CollectionFailure`, for example `NVHVXIDCollectionFailure` | The checks of one category keep failing to collect their data for longer than `collectionFailureThreshold` (default 5 minutes), while NVHV answers | A check of that category runs again |

Outage events are node-level: `componentClass` is `Node`, `isFatal` is `true`, `recommendedAction` is `CONTACT_SUPPORT`, and `entitiesImpacted` is empty. The healthy event has the same check name, with `isHealthy: true`, `isFatal: false` and `recommendedAction: NONE`.

The `message` of `NVHVUnreachable` is `NVHV is unreachable; check its logs and the GPU driver state`, or a schema message when the verdict schema does not match. The `message` of a collection failure holds the messages of the first check that failed to collect. The healthy events say `NVHV is reachable again` and `NVHV collects the data again`.

The monitor saves which outage events are raised in a state file on the host. Thus, a restarted monitor still sends their healthy events, and does not raise them again.

## Configuration

Enable the module, and set the NVHV image:

```yaml
global:
  nvhvHealthMonitor:
    enabled: true

nvhv-health-monitor:
  nvhv:
    image:
      repository: <registry>/health-validation
      tag: <tag>
```

NVSentinel does not publish an NVHV image. Thus, the chart fails to render until you set `nvhv.image.repository` and `nvhv.image.tag`. For every option, see [Configuration](./configuration/nvhv-health-monitor.md).

Before you enable the module, read [Known Limitations](#known-limitations).

## Prerequisites

- An NVHV image that you build from NVHV v0.4.1 or later, and that runs `health-validation serve`. Neither NVSentinel nor NVHV publishes one. The image that NVHV's own build produces lacks two things, so your image must add them:
  - `journalctl` from systemd 236 or later. NVHV runs it to read Xid lines from the host journal, so it must read the journal files of the nodes' systemd: build the image on a base that is not older than the operating system of the nodes.
  - the DCGM 4 client library (`libdcgm.so.4`), matching the version of the DCGM hostengine. NVHV's DCGM checks need it.
- GPU access for NVHV, so that it can read GPUs through NVML. Either:
  - the NVIDIA container runtime on the GPU nodes. The chart sets `runtimeClassName: nvidia` by default, or
  - the NVIDIA DRA driver, with `global.gpuDraEnabled: true`. NVHV then holds an admin-access claim on every GPU of its node, which does not take the GPUs from workloads. The namespace of NVSentinel needs the label `resource.kubernetes.io/admin-access=true`.
- A DCGM hostengine that NVHV can reach, for its DCGM checks. See the DCGM limitation in [Known Limitations](#known-limitations).
- Permission to run the NVHV container as root without capabilities, and to mount the host journal directories and `/etc/machine-id` read-only into it. The journal files are owned by root. Admission policies that forbid root containers or `hostPath` volumes block the pod.

## Known Limitations

- **DCGM checks need a running DCGM hostengine.** NVHV connects to a running `nv-hostengine`, and never starts DCGM itself. The chart takes the hostengine address from `global.dcgm`, the DCGM settings of NVSentinel, and passes it to NVHV in `HV_DCGM_ADDRESS`. By `global.dcgm.mode`:
  - `operator-service`: supported. NVHV connects to the DCGM Service of the GPU Operator. `global.dcgm.enabled` switches this Service integration: with it `false`, the chart disables NVHV's DCGM checks.
  - `external-hostengine`: supported. NVHV connects to the hostengine on the node, so the pod uses the host network. The GPU health monitor cannot run in the same cluster in this mode: both would bind the same metrics port on every node, so the chart fails to render.
  - `embedded-mode`: not supported. NVHV has no hostengine to reach, so the chart disables its DCGM checks.

  Where NVHV reaches no hostengine, for example with a wrong address or a missing `libdcgm.so.4`, its DCGM checks fail to collect. After `collectionFailureThreshold`, the monitor raises `NVHVGPUCollectionFailure` and `NVHVNVLINKCollectionFailure` on every such node, and keeps them raised. Other checks, such as Xid detection, are not affected.
- **Only continuous checks run.** The chart starts NVHV with `--cadence=CONTINUOUS`, so NVHV runs only the checks meant for normal operation. Its checks meant for the start of a job (`gpu_compute_apps`, `gpu_power_limit` and `gpu_sensor_throttle`) do not run: they expect an idle node, and `gpu_compute_apps` fails `CRITICAL` whenever a workload uses a GPU.
- **Faults get no healthy event.** The monitor sends an unhealthy event when a fault is new or changes, but never a healthy event for it. When the check passes again, the monitor only drops the fault from its record, so that it publishes the fault again if it comes back. See [Faults](#faults). With the default `STORE_ONLY`, this has no effect on the node. With `EXECUTE_REMEDIATION`:
  - A fatal fault (`CRITICAL`) sets a node condition, and the bundled Fault Quarantine ruleset cordons the node.
  - Fault Quarantine uncordons a node only after the checks that quarantined it report healthy again. This monitor never reports that, so the node stays cordoned even after the fault is fixed and the check passes again. The node condition also stays as last reported.
  - To return the node to service, uncordon it manually. See [Cancelling Break-Fix Workflows](./cancelling-breakfix.md).

  Thus, use `EXECUTE_REMEDIATION` only if you have a process that uncordons these nodes.

## Key Features

### Faults Point to the GPU

Fault events name the affected GPU by its UUID (`GPU_UUID`) and PCI address (`PCI`), when NVHV reports them. Thus, you can tell which GPU of the node has the fault.

### No Missed Xids Across Restarts

After a monitor restart or upgrade, the monitor reports the Xids that were logged while it was down. It does not report an Xid twice. Xids logged before the monitor first started on the node are not reported.

### Outages Are Visible

If NVHV stops answering, or a kind of check cannot read its data, you get a health event instead of silence, and a healthy event when it recovers. Short outages, such as an NVHV restart, raise nothing unless they last longer than the threshold.

### Collection Failures per Kind of Check

When checks cannot read their data, the monitor reports it separately for each kind of check, so you can tell which data source is failing. For example:

- `NVHVXIDCollectionFailure`: the Xid checks cannot read the host journal.
- `NVHVGPUCollectionFailure` and `NVHVNVLINKCollectionFailure`: the GPU and NVLink checks cannot read their data, for example because NVHV reaches no DCGM hostengine.

The other kinds of check keep running and reporting faults meanwhile. Each collection failure gets a healthy event when its checks read their data again.

## Fault Quarantine Ruleset

The Fault Quarantine chart includes the `NVHV health monitor fatal error ruleset`. It matches `event.agent == 'nvhv-health-monitor' && event.isFatal == true`, skips the nodes that opted out of NVSentinel management, and cordons the node. The ruleset acts only on health events with `EXECUTE_REMEDIATION`. With the default `STORE_ONLY`, it never matches.

## Further Reading

- [ADR-076: Integration with NVHV](./designs/076-integration-with-nvhv.md) for the design.
- [Fault Quarantine](./fault-quarantine.md) for how rulesets act on fatal health events.
- [Metrics](./METRICS.md#nvhv-health-monitor) for the Prometheus metrics of the monitor.
