# NVHV Health Monitor

## Overview

The NVHV Health Monitor publishes the results of [NVHV (Health Validation)](https://github.com/dsx-ai-factory/health-validation) as NVSentinel health events. NVHV runs node health checks, such as Xid detection and GPU checks, and returns one verdict for the node. Each result in the verdict has a severity and remediation actions.

The monitor runs NVHV as a sidecar in its own pod, one pod on each GPU node. Every poll interval, the monitor asks NVHV for a verdict. It turns each fault in the verdict into a health event, and publishes the health event to Platform Connectors.

The module is disabled by default. When you enable it, its health events use the `STORE_ONLY` processing strategy by default. Thus, NVSentinel records and exports the faults that NVHV finds, but does not act on them.

Xid detection is a separate option, off by default. When you turn it on, the monitor publishes Xid errors as `NVHVXIDError` health events, and clears them when the GPU recovers. You can then turn off the Xid check of the [Syslog Health Monitor](./syslog-health-monitor.md) (see [Moving from the Syslog Health Monitor](#moving-from-the-syslog-health-monitor)).

## How It Works

```mermaid
flowchart LR
  subgraph POD["GPU node: one pod, two containers"]
    MON["NVHV Health Monitor"]
    NVHV["NVHV sidecar<br/>(loopback only)"]
    MON -- "gRPC Evaluate, every poll" --> NVHV
  end
  MON -- "health events" --> PC["Platform Connectors"]
```

1. **Poll.** Every poll interval (default 15 seconds), the monitor calls the `Evaluate` API of NVHV on loopback and gets one verdict for the node. The chart starts NVHV with `--cadence=CONTINUOUS`, so the verdict holds only NVHV's continuous checks, the checks meant for a node in normal operation.
2. **Read the Xid window.** Each request asks NVHV to read the Xid lines of the host journal since the end of the last window that the monitor read. The window moves forward only after the Xid checks ran and the health events of the poll were delivered or rejected for good. Thus, a window whose Xid checks did not run, or whose health events could not be delivered, is read again as part of the next one. The position is saved in the state file, so a restarted monitor continues from it. The monitor sends the window even when Xid detection is off, so NVHV reads only the new lines of the journal.
3. **Turn results into faults.** A result whose check ran and whose severity is `CRITICAL`, `WARNING` or `INFO` is a fault. A skipped result, an `UNKNOWN` result and a result whose data could not be collected are not faults. Xid results follow their own rules; see [Xid Detection](#xid-detection).
4. **Publish what is new.** The monitor publishes a fault when it is new, or when its severity or recommended action changed. It does not publish the same fault again at every poll. A `PASS` of the same check and entity ends the record of a fault. Thus, if the fault comes back later, the monitor publishes it again.
5. **Report outages.** If NVHV does not answer for longer than `unreachableThreshold`, or a kind of check keeps failing to collect its data for longer than `collectionFailureThreshold`, the monitor sends an outage event, and a healthy event when it ends. Both thresholds are 5 minutes by default; set them in the Helm values (see [Outage Thresholds](./configuration/nvhv-health-monitor.md#outage-thresholds)).

The monitor publishes the faults of one poll as one batch. It updates its record of reported faults only after Platform Connectors accepted the batch. If publishing fails, the next poll computes the faults again against the same record. A batch that Platform Connectors rejects for good, for example an invalid batch, is not sent again: the monitor records its faults as reported and moves the Xid window on.

## Health Events

### Faults

These are the faults of every NVHV check except the Xid checks. For Xid faults, see [Xid Health Events](#xid-health-events).

| Field                | Value                                                                                                                                                                                                                           |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `agent`              | `nvhv-health-monitor`                                                                                                                                                                                                           |
| `checkName`          | `NVHV` followed by the check ID of NVHV in PascalCase, for example `gpu_power_limit` → `NVHVGpuPowerLimit`                                                                                                                      |
| `componentClass`     | The category of the check in upper case, for example `GPU` or `NVLINK`                                                                                                                                                          |
| `isFatal`            | `true` for `CRITICAL`; `false` for `WARNING` and `INFO`                                                                                                                                                                         |
| `isHealthy`          | `false`                                                                                                                                                                                                                         |
| `errorCode`          | `["<check ID>"]`                                                                                                                                                                                                                |
| `message`            | The messages of the result, joined with `;`                                                                                                                                                                                     |
| `recommendedAction`  | From the first remediation action of the result: `reset_gpu` → `COMPONENT_RESET`, `restart_os` → `RESTART_VM`, any other action → `CONTACT_SUPPORT`. `NONE` when the operational state is `monitor` or the result has no action |
| `entitiesImpacted`   | The GPU UUIDs in the affected entities of the result (`GPU_UUID`), and every PCI address among its observed values (`PCI`)                                                                                                      |
| `processingStrategy` | The Helm value `processingStrategy` (default `STORE_ONLY`)                                                                                                                                                                      |

These faults get no healthy event. When a check passes again, the monitor only forgets the fault. Thus, use `EXECUTE_REMEDIATION` only if something else clears the node conditions and cordons that these health events cause.

### Outage Events

| Check name | Raised when | Cleared when |
|------------|-------------|--------------|
| `NVHVUnreachable` | Calls to NVHV fail for longer than `unreachableThreshold` (default 5 minutes). A verdict schema that does not match the monitor also counts | NVHV answers again |
| `NVHV<KIND>CollectionFailure`, for example `NVHVXIDCollectionFailure` | At least one check of a category keeps failing to collect its data for longer than `collectionFailureThreshold` (default 5 minutes), while NVHV answers | No check of that category fails to collect, and at least one check of that category is evaluated (not skipped or `UNKNOWN`) |
| `NVHVGPUResetUnreadable` | Only with Xid detection on: the monitor cannot read the GPU reset lines from the host journal for longer than `collectionFailureThreshold` | The monitor reads the GPU reset lines again |

Outage events are node-level: `componentClass` is `Node`, `isFatal` is `true`, `recommendedAction` is `CONTACT_SUPPORT`, and `entitiesImpacted` is empty. The healthy event has the same check name, with `isHealthy: true`, `isFatal: false` and `recommendedAction: NONE`. Outage events use the Helm value `processingStrategy`, also with Xid detection on.

The monitor saves which outage events are raised in a state file on the host. Thus, a restarted monitor still sends their healthy events, and does not raise them again.

## Xid Detection

Turn it on with `xid.enabled: true` (see [Xid Detection](./configuration/nvhv-health-monitor.md#xid-detection) in the configuration). The monitor then publishes NVHV's Xid results as `NVHVXIDError` health events. An Xid is an event, not a state: the driver logs the line once, and nothing later says that the GPU is fine again. Thus, an Xid fault stays until the GPU is reset, the node reboots or Xid 154 goes back to None ([Recovery](#recovery)). A check that passes again clears nothing.

With Xid detection off (the default), the monitor drops every Xid result: it publishes no Xid fault and no `NVHVXIDCollectionFailure`. It still moves its Xid window on every poll that NVHV answers. Thus, when you turn Xid detection on later, the monitor publishes only the Xids logged since the last poll that NVHV answered.

### How Xids Are Read

- **One window per poll.** Every poll, NVHV reads the Xid lines logged since the end of the last window. Windows do not overlap, except that a window whose health events were not all delivered is read again as part of the next one. The same Xid logged again in a later window is a new health event.
- **Windows of at most 30 minutes.** After a long outage, the monitor reads the backlog oldest first, 30 minutes per poll. With Xid detection off, it skips a backlog older than 30 minutes, because it drops the Xid results anyway.
- **Identical lines are grouped.** NVHV groups identical lines of one window into one event. Thus, 50 identical lines in one window give one health event.
- **Line order is kept.** The monitor publishes the health events of one window in the order of their lines.
- **Successful GPU resets split the window.** The monitor reads the GPU reset lines itself, and splits the window at each successful reset. Thus, the Xids logged before a reset go out before its healthy event, and the Xids logged after it go out after its healthy event. A failed reset is sent before the monitor calls NVHV ([Recovery](#recovery)).

### Xid Health Events

| Field                     | Value                                                                                                                                                                                         |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `agent`                   | `nvhv-health-monitor`                                                                                                                                                                         |
| `checkName`               | `NVHVXIDError`, for every Xid. Thus, one node condition holds every Xid fault of the node                                                                                                     |
| `componentClass`          | `GPU`                                                                                                                                                                                         |
| `errorCode`               | The Xid code, for example `79`. For Xid 144–150, the code and the NVLink sub-component, for example `149.NETIR_LINK_EVT`. `GPU_RESET_FAILURE` for a failed GPU reset. Empty on healthy events |
| `message`                 | The `NVRM: Xid` line                                                                                                                                                                          |
| `entitiesImpacted`        | The PCI address (`PCI`) and the GPU UUID (`GPU_UUID`). `GPC`, `TPC` and `SM` too for Xid 13                                                                                                   |
| `isFatal`                 | `true` for `CRITICAL`; `false` for `WARNING` and for healthy events                                                                                                                           |
| `recommendedAction`       | See below                                                                                                                                                                                     |
| `processingStrategy`      | The Helm value `xid.processingStrategy`, or `processingStrategy` when it is unset                                                                                                             |
| `metadata.chassis_serial` | The chassis serial from the GPU metadata file                                                                                                                                                 |

When NVHV does not name the GPU, the monitor looks up its UUID by PCI address in the GPU metadata file that the [Metadata Collector](./metadata-collector.md) writes.

Each Xid result becomes health events by its severity:

- **`CRITICAL`:** one fatal health event per distinct line. The action comes from the first remediation step of NVHV:
  - `reset_gpu` → `COMPONENT_RESET`. If the GPU is not in the GPU metadata file, `RESTART_VM` instead, because a GPU reset could not clear the fault.
  - `restart_os` → `RESTART_VM`.
  - any other step → `CONTACT_SUPPORT`.
- **`WARNING`:** one non-fatal health event per distinct line, with `NONE`. NVSentinel records it, and does not act on it.
- **`INFO`, `PASS` or skipped:** nothing. A `PASS` only means that the window has no new line.
- **Xid 154:** one health event per line, by the recovery action of the line, whatever the severity of the result ([Recovery](#recovery)).
- **NVLink (Xid 144–150):** NVHV resolves each line through NVIDIA's Xid 144–150 decode table. Its events do not say which line resolved to the action, so every line of a `CRITICAL` result gives a fatal health event. NVHV also reports each NVLink line in a check of its sub-code (for example `gpu_xid_149_25`), where one exists. That check gives a second health event for the line, with its own severity.

### Recovery

| Trigger | Health event |
|---------|--------------|
| A GPU reset by NVSentinel's GPU reset job, which succeeded | Healthy for the GPU (`PCI` and `GPU_UUID`): clears the Xid faults of the GPU that name both. The GPU must be in the GPU metadata file; otherwise, the monitor sends nothing, and the GPU's faults stay until a reboot or Xid 154 back to None |
| A GPU reset that failed | A fatal `GPU_RESET_FAILURE` with `RESTART_VM`, sent at once, before the monitor calls NVHV |
| A node reboot | On the first poll of the new boot, one healthy `NVHVXIDError` without entities: clears every Xid fault of the node. Then the monitor reads the Xids logged up to 2 hours back, from the new boot only |
| Xid 154 back to `0x0` (None) | Healthy for the GPU: clears the matching Xid faults of the GPU logged before the line |

A healthy event clears only the faults that name every one of its entities. If neither NVHV nor the GPU metadata file gave the GPU UUID when the fault was published, the fault names only `PCI`. A later healthy event with `PCI` and `GPU_UUID` does not clear it, so it stays until the node reboots.

Xid 154 is logged each time the recovery action of a GPU changes. The monitor maps each Xid 154 line by the action that it changes to:

| Action changed to | Health event |
|-------------------|--------------|
| `0x0` None | Healthy for the GPU |
| `0x1` GPU Reset Required, `0x4` Drain and Reset | Fatal, `COMPONENT_RESET` (`RESTART_VM` if the GPU is not in the GPU metadata file) |
| `0x2` OS Reboot, `0x6` Bus Reset, `0x7` System Reboot | Fatal, `RESTART_VM` |
| `0x3` Drain P2P | Fatal, `CONTACT_SUPPORT`, because NVSentinel cannot stop P2P traffic |
| Any other code | Fatal with `CONTACT_SUPPORT` when NVHV's result is `CRITICAL`; non-fatal with `NONE` otherwise |

A request that the driver withdraws within one window is still published. For example, a change to Drain P2P and back to None in one window gives a fatal health event and then a healthy one.

If the monitor cannot read the GPU reset lines, it holds the Xid window for up to `collectionFailureThreshold`, so that the resets are read later. After that, it raises `NVHVGPUResetUnreadable` and publishes the Xids without their resets, until it can read the reset lines again.

### Moving from the Syslog Health Monitor

Use one monitor for Xids in a cluster. Enable the NVHV Health Monitor first ([Configuration](#configuration)). Then, to switch, change these values in the same Helm release:

```yaml
nvhv-health-monitor:
  xid:
    enabled: true
    processingStrategy: EXECUTE_REMEDIATION  # to act on Xids, as the syslog health monitor does

syslog-health-monitor:
  enabledChecks:  # SysLogsXIDError removed
    - SysLogsSXIDError
    - SysLogsGPUFallenOff
```

- `enabledChecks` replaces all the checks of the syslog health monitor, so keep every other check that you enabled, such as `SysLogsNICDriverError`.
- If `SysLogsXIDError` stays enabled, both monitors can report the same Xid, under `SysLogsXIDError` and `NVHVXIDError`, and either one can start remediation. The two monitors do not cover the same Xids with the same actions ([Known Limitations](#known-limitations)).
- The monitor skips the Xids logged before its last poll with Xid detection off, because its Xid window moves while Xid detection is off. An Xid logged during the switch, after that poll and before the syslog health monitor stops, can be reported by both monitors. With `EXECUTE_REMEDIATION`, both reports can start remediation.
- The `SysLogsXIDError` node conditions, and the nodes that the syslog health monitor quarantined for an Xid, stay. No healthy event comes under that check name anymore.
- NVHV is not supported on Kata nodes, and checks no Xid on the GPUs that it does not know, such as L40 ([Known Limitations](#known-limitations)). On a cluster with such nodes, keep `SysLogsXIDError`, and leave Xid detection off.

To go back, set `xid.enabled: false` and add `SysLogsXIDError` back, in the same Helm release. Before that, on each node, stop the syslog health monitor and remove the `SysLogsXIDError` entry from `check_last_cursors` in its state file (`/var/run/nvsentinel/syslog_monitor/state.json` on the host by default). Otherwise, it publishes again every Xid that the NVHV Health Monitor handled meanwhile. The `NVHVXIDError` node conditions, and the nodes quarantined for them, stay: with Xid detection off, the monitor sends no healthy event for them, not even after a reboot.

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

- An NVHV image that you build from NVHV commit [`ca684b6`](https://github.com/dsx-ai-factory/health-validation/commit/ca684b6) or later, and that runs `health-validation serve`. Neither NVSentinel nor NVHV publishes one. The image that NVHV's own build produces lacks two things, so your image must add them:
  - `journalctl` from systemd 236 or later. NVHV runs it to read Xid lines from the host journal, so it must read the journal files of the nodes' systemd: build the image on a base that is not older than the operating system of the nodes.
  - the DCGM 4 client library (`libdcgm.so.4`), matching the version of the DCGM hostengine. NVHV's DCGM checks need it.
- GPU access for NVHV, so that it can read GPUs through NVML. Either:
  - the NVIDIA container runtime on the GPU nodes. The chart sets `runtimeClassName: nvidia` by default, or
  - the NVIDIA DRA driver, with `global.gpuDraEnabled: true`. NVHV then holds an admin-access claim on every GPU of its node, which does not take the GPUs from workloads. The namespace of NVSentinel needs the label `resource.kubernetes.io/admin-access=true`.
- A DCGM hostengine that NVHV can reach, for its DCGM checks. See the DCGM limitation in [Known Limitations](#known-limitations).
- Permission to run the NVHV container as root without capabilities, and to mount the host journal directories and `/etc/machine-id` read-only into it. The journal files are owned by root. Admission policies that forbid root containers or `hostPath` volumes block the pod.
- For Xid detection:
  - the Metadata Collector (`global.metadataCollector.enabled: true`, the default). Without its GPU metadata file, GPU resets clear no Xid fault, and Xid faults ask for `RESTART_VM` instead of `COMPONENT_RESET`.
  - NVSentinel's GPU reset job for GPU resets. The monitor sees only the resets that this job logs.
  - permission to run the monitor container as root, to read the host journal.

## Known Limitations

- **DCGM checks need a running DCGM hostengine.** NVHV connects to a running `nv-hostengine`, and never starts DCGM itself. The chart takes the hostengine address from `global.dcgm`, the DCGM settings of NVSentinel, and passes it to NVHV in `HV_DCGM_ADDRESS`. By `global.dcgm.mode`:
  - `operator-service`: supported. NVHV connects to the DCGM Service of the GPU Operator. `global.dcgm.enabled` switches this Service integration: with it `false`, the chart disables NVHV's DCGM checks.
  - `external-hostengine`: supported. NVHV connects to the hostengine on the node, so the pod uses the host network. The GPU health monitor cannot run in the same cluster in this mode: both would bind the same metrics port on every node, so the chart fails to render.
  - `embedded-mode`: not supported. NVHV has no hostengine to reach, so the chart disables its DCGM checks.

  Where NVHV reaches no hostengine, for example with a wrong address or a missing `libdcgm.so.4`, its DCGM checks fail to collect. After `collectionFailureThreshold`, the monitor raises `NVHVGPUCollectionFailure` and `NVHVNVLINKCollectionFailure` on every such node, and keeps them raised. Other checks, such as Xid detection, are not affected.
- **Faults other than Xid faults get no healthy event.** The monitor sends an unhealthy event when a fault is new or changes, but never a healthy event for it. When the check passes again, the monitor only drops the fault from its record, so that it publishes the fault again if it comes back. See [Faults](#faults). With the default `STORE_ONLY`, this has no effect on the node. With `EXECUTE_REMEDIATION`:
  - A fatal fault (`CRITICAL`) sets a node condition, and the bundled Fault Quarantine ruleset cordons the node.
  - Fault Quarantine uncordons a node only after the checks that quarantined it report healthy again. This monitor never reports that, so the node stays cordoned even after the fault is fixed and the check passes again. The node condition also stays as last reported.
  - To return the node to service, uncordon it manually. See [Cancelling Break-Fix Workflows](./cancelling-breakfix.md).

  Thus, use `EXECUTE_REMEDIATION` only if you have a process that uncordons these nodes. Xid faults are different: they get healthy events ([Recovery](#recovery)).
- **NVHV is not supported on Kata nodes.** Their Xids are in containerd's logs, which NVHV does not read. Keep the monitor off them with a node affinity (see [Scheduling](./configuration/nvhv-health-monitor.md#scheduling)), and keep the Xid check of the syslog health monitor for them.
- **Xid detection covers only the GPUs that NVHV knows.** NVHV's Xid checks cover the A100, H100, H200, B200, B300, GB200, GB300 and VR GPUs. On any other GPU, for example L40, NVHV skips every Xid check, so the monitor publishes no Xid.
- **Xid detection does not cover SXid, a GPU fallen off the bus or NIC driver errors.** Keep the syslog health monitor for `SysLogsSXIDError`, `SysLogsGPUFallenOff` and `SysLogsNICDriverError`.
- **Xid health events differ from those of the syslog health monitor:**
  - identical lines of one window are one health event, and an NVLink line can give two health events ([Xid Health Events](#xid-health-events)).
  - for Xid 144–150, every line of a `CRITICAL` result gives a fatal health event, even a line that NVIDIA's decode table resolves to no action. The syslog health monitor resolves each line by itself, so it gives no fatal event for such a line.
  - NVHV reports some Xids as `INFO`, for example 157, 161, 162 and 163, so the monitor publishes nothing for them. The syslog health monitor publishes them, and treats Xid 163 as fatal. With its default [cancellation rule](./configuration/syslog-health-monitor.md#cancellation-rules), an Xid 162 also gives a healthy event for error code `163` on the same GPU. The Xid 162 event itself is still published.
  - an Xid code that NVHV has no check for gives a non-fatal health event with `NONE`. The syslog health monitor treats a code that is missing from its catalog as fatal, with `CONTACT_SUPPORT`.
  - the Xid rules of the health events analyzer match only `SysLogsXIDError`, so they do not see `NVHVXIDError`.
- **A GPU reset outside NVSentinel's GPU reset job is not seen,** for example a reset that an operator runs by hand. The GPU's Xid faults stay until Xid 154 back to None or a reboot.
- **Some Xids are not reported:**
  - the Xids logged before the monitor first started on the node, or before an upgrade from an earlier NVSentinel release: the monitor then starts at the end of the journal.
  - after a reboot, the Xids logged more than 2 hours before the monitor started.
  - after the state file becomes unreadable: the monitor starts at the end of the journal, as on a first start.
  - the Xids of a batch that Platform Connectors rejects for good, for example an invalid batch: the monitor does not send it again.

## Key Features

### Faults Point to the GPU

Fault events name the affected GPU by its UUID (`GPU_UUID`) and PCI address (`PCI`), when NVHV reports them. Thus, you can tell which GPU of the node has the fault.

### Xids Logged During a Restart Are Reported

After a monitor restart or upgrade, the monitor reports the Xids that were logged while it was down. A window whose health events were not all delivered is read again, so an Xid can be reported twice, for example after the monitor stops between publishing and saving its position. For the Xids that are not reported, see [Known Limitations](#known-limitations).

### Outages Are Visible

If NVHV stops answering, or a kind of check cannot read its data, you get a health event instead of silence, and a healthy event when it recovers. Short outages, such as an NVHV restart, raise nothing unless they last longer than the threshold.

### Collection Failures per Kind of Check

When checks cannot read their data, the monitor reports it separately for each kind of check, so you can tell which data source is failing. For example:

- `NVHVXIDCollectionFailure`: the Xid checks cannot read the host journal.
- `NVHVGPUCollectionFailure` and `NVHVNVLINKCollectionFailure`: the GPU and NVLink checks cannot read their data, for example because NVHV reaches no DCGM hostengine.

The other kinds of check keep running and reporting faults meanwhile. Each collection failure gets a healthy event once no check of its category fails to collect and one of its checks runs. Thus, one failing check keeps it raised, even while the other checks of its category pass. For example, `nvlink_fabric` reads DCGM, so without a hostengine `NVHVNVLINKCollectionFailure` stays raised although the other NVLink checks pass.

## Fault Quarantine Ruleset

The Fault Quarantine chart includes the `NVHV health monitor fatal error ruleset`. It matches `event.agent == 'nvhv-health-monitor' && event.isFatal == true`, skips the nodes that opted out of NVSentinel management, and cordons the node. The ruleset acts only on health events with `EXECUTE_REMEDIATION`. With the default `STORE_ONLY`, it never matches.

## Further Reading

- [Fault Quarantine](./fault-quarantine.md) for how rulesets act on fatal health events.
- [Metrics](./METRICS.md#nvhv-health-monitor) for the Prometheus metrics of the monitor.
- [ADR-081: Xid detection in nvhv-health-monitor](./designs/081-xid-detection-in-nvhv-monitor.md) for the design of Xid detection.
