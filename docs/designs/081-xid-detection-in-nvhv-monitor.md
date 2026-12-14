# ADR-081: Health Monitors — Xid detection in nvhv-health-monitor

## Context

syslog-health-monitor detects Xid errors by parsing the kernel journal itself. NVHV (Health Validation) has its own Xid checks, based on [NVIDIA's Xid catalog](https://docs.nvidia.com/deploy/xid-errors/latest/analyzing-xid-catalog.html), and [ADR-076](076-integration-with-nvhv.md) adds **nvhv-health-monitor**, which runs NVHV as a sidecar and turns its verdict into health events.

This ADR decides how nvhv-health-monitor handles NVHV's Xid checks, so an operator can use them in place of syslog-health-monitor's Xid check.

An Xid is an event, not a state: the driver logs the line once, and nothing later says the GPU is fine again. Only a GPU reset, a node reboot or the driver's Xid 154 back to None clears it. So the monitor must handle the same cases syslog-health-monitor handles today:

| Case | Expected behaviour |
|---|---|
| An Xid with an action | a fault event for that GPU |
| A fault that persists between polls | reported once, kept until recovery |
| A GPU reset | recovery for that GPU |
| A node reboot | recovery for the whole node |
| Xid 154 back to None | recovery for that GPU |
| A monitor or NVHV restart | no Xid lost, except in the cases listed under [Negative](#negative) |

**Out of scope**, staying with syslog-health-monitor: SXid and the GPU-fallen-off and NIC checks ([Limitations](#limitations)).

## Decision

Add Xid detection to nvhv-health-monitor, turned on with one Helm value, `nvhv-health-monitor.xid.enabled` (default `false`, needs `global.nvhvHealthMonitor.enabled`). When it is on, the monitor publishes Xid events (`NVHVXIDError`). When it is off, the monitor drops every `category: "xid"` result, so it sends no Xid event and no `NVHVXIDCollectionFailure`. It also reads no GPU reset lines, so it sends no reset event and no reboot clear. It still sends its Xid window to NVHV and moves it every poll. So NVHV reads only the new journal lines, and turning Xid detection on later starts from that moment and publishes no older Xid.

Xid events get their own processing strategy, `nvhv-health-monitor.xid.processingStrategy` (`STORE_ONLY` or `EXECUTE_REMEDIATION`). When it is unset, they use the monitor's `nvhv-health-monitor.processingStrategy` (default `STORE_ONLY`). So Xid remediation can be turned on while NVHV's other checks stay `STORE_ONLY`. It applies to `NVHVXIDError` events only; `NVHVUnreachable` and `NVHVXIDCollectionFailure` keep the monitor's strategy. `EXECUTE_REMEDIATION` is safe for Xid events because they get recovery events ([Recovery](#recovery)).

Every poll, with Xid detection on, the monitor:

1. asks NVHV for the Xid lines in a sliding time window;
2. turns the results into health events (check name `NVHVXIDError`) with NVHV's recommended action;
3. clears a GPU's Xid faults only on a GPU reset, a node reboot or Xid 154 back to None.

## Implementation

### Overview

```mermaid
flowchart LR
  subgraph node["GPU node"]
    K["kernel: NVRM: Xid ..."] --> J[("host journal")]
    R["NVSentinel GPU reset job:<br/>GPU reset executed: uuid, success"] --> J
    subgraph pod["nvhv-health-monitor pod"]
      M["monitor"]
      H["NVHV sidecar"]
    end
    S[("state file")]
    MD[("GPU metadata file")]
  end
  H -- "Xid lines in the window" --> J
  M -- "reset lines only" --> J
  M -- "Evaluate(xid_from, xid_to)" --> H
  M --> S
  M --> MD
  M -- "HealthEvents" --> PC["platform connector"]
```

| Part | Owns |
|---|---|
| **NVHV** | Parsing the Xid lines in the requested window, and the severity and recommended action for each Xid, taken from NVIDIA's Xid catalog for the node's GPU architecture, including the Xid 154 recovery action and NVLink5 decoding. Keeps no state between calls. |
| **Monitor** | Everything that links one window to the next: the window, GPU reset and reboot detection, the action mapping, the events and the boot ID in its state file. |
| **GPU metadata file** (NVSentinel's metadata collector) | What the verdict can't give: the GPU UUID when NVHV can't name the GPU, the PCI address of a reset GPU, and the chassis serial. |

### NVHV's Xid results

NVHV reads the current boot's kernel journal for the requested window and returns one result per Xid check and GPU. The monitor reads only results with `category: "xid"`. It ignores the verdict's `overall_severity`, which is the worst result of every check NVHV ran in the call (for example its GPU and DCGM checks), not only the Xid checks.

```json
{
  "check_id": "gpu_xid_13",
  "category": "xid",
  "severity": "WARNING",
  "affected_entities": ["GPU-<uuid>"],
  "recommended_action": {
    "operational_state": "monitor",
    "remediation_actions": ["restart_app"]
  },
  "observed_values": {
    "gpu_id": "GPU-<uuid>",
    "pci_address": "0000:<bus>:00",
    "xid_counts": {"13": 2},
    "events": [
      {
        "xid_code": 13,
        "message": "NVRM: Xid (PCI:0000:<bus>:00): 13, pid=12345, name=<process>, Graphics SM Warp Exception on (GPC 0, TPC 1, SM 0) ...",
        "count": 2,
        "sequence": 1,
        "last_sequence": 3,
        "pci_address": "0000:<bus>:00",
        "pid": 12345,
        "process_name": "<process>",
        "gpc": 0,
        "tpc": 1,
        "sm": 0
      }
    ]
  }
}
```

What shapes the design:

- **Identical lines are grouped:** 50 identical lines in a window are one `events[]` entry with `count: 50`, carrying the first line's `sequence` and the last line's `last_sequence`.
- **Events have no timestamp,** so one call can't say whether an Xid came before or after a GPU reset in the same window.
- **`sequence` gives the order of the lines within one call.** NVHV reads the window with one `journalctl --dmesg` scan and numbers every kernel line it reads, Xid or not, from 1. So `sequence` is comparable across every result of the call, whatever its check or GPU, but not across calls.
- **A window with no Xids** gives one node-level PASS per check, with no GPU, no entities and no action:

  ```json
  {
    "check_id": "gpu_xid_13",
    "category": "xid",
    "severity": "PASS",
    "observed_values": {
      "gpu_id": "",
      "pci_address": "",
      "xid_counts": null,
      "events": null
    }
  }
  ```

- **Some Xids carry extra fields:** `gpc`, `tpc` and `sm` for Xid 13; `nvlink5` (`sub_component`, `link`, `fatal`, `intr_info`, `error_status`) for Xid 144–150; `recovery_action` (`from_code`, `to_code` and their names) for Xid 154.
- **An NVLink5 line (Xid 144–150) comes in two results** with the same event: the code-level check (for example `gpu_xid_149`) and the per-subcode check (`gpu_xid_149_4`), whose subcode NVHV derives from `intr_info` and whose severity comes from the Xid catalog's decode table.

### The Xid window

Every poll (ADR-076's poll interval, default 15 s), the monitor calls `Evaluate(xid_from = last_to, xid_to = to)`, where `to` is the time of the poll:

- **Microsecond bounds:** `xid_from` and `xid_to` are `google.protobuf.Timestamp` fields at microsecond precision. NVHV added them in commit [`93e111e`](https://github.com/dsx-ai-factory/health-validation/commit/93e111e21f78acbbff3d7df989ed70108c2550b6) ([#380](https://github.com/dsx-ai-factory/health-validation/pull/380)); no NVHV release has them yet. That commit also rejects the `int64` Unix-second fields, so the monitor moves to the new fields. The chart sets the NVHV image apart from the monitor's (`nvhv.image`), so the operator picks it:
  - **Xid detection off (the default):** the monitor still sends the window, so NVHV reads only the new journal lines, and it works with an NVHV before or after that commit. To an NVHV before that commit, it sends the window in the `int64` Unix-second fields, as v1.35.0 does: the start rounded down and the end rounded up to whole seconds, so the window is never empty. The few extra lines this reads don't matter, because the monitor drops every Xid result.
  - **Xid detection on:** NVHV must be built from that commit or later. With an older NVHV, the monitor fails every call before it sends it, counts it as `IncompatibleSchema`, and raises `NVHVUnreachable` after the threshold, so no NVHV check runs on the node.
  - **Upgrade order:** change the monitor and the NVHV image in the same Helm release; both are in one pod, so they restart together. Don't upgrade NVHV first: an NVHV from that commit rejects the Unix-second bounds that v1.35.0's monitor sends, so every call fails until the monitor is upgraded.

  The monitor saves the window end at microsecond precision ([Saved state and startup](#saved-state-and-startup)).
- **`(last_to, to]`:** start exclusive, end inclusive, as `journalctl --until`. Windows touch without overlapping, so each line is read exactly once.
- **The monitor reads the GPU reset lines over the same `(last_to, to]`** that it sends to NVHV, so both see the same lines and a reset can split the window ([GPU reset](#gpu-reset)).
- **`last_to` moves to `to` only after the window's events are delivered,** so a late or failed poll only makes the next window longer.

```mermaid
sequenceDiagram
  participant M as monitor
  participant J as journal
  participant H as NVHV
  participant P as platform connector
  Note over M: every poll: to = now
  M->>J: reset lines in (last_to, to]
  opt reset line at T
    Note over M: split the window at T (GPU reset)
  end
  M->>H: Evaluate(xid_from = last_to, xid_to = to)
  H->>J: Xid lines in the window
  H-->>M: verdict
  Note over M: map action, build events
  M->>P: the window's Xid events
  alt delivered
    Note over M: save last_to = to
  else Evaluate or publish failed
    Note over M: keep last_to, the next poll covers the gap
  end
```

### Verdict to HealthEvent

For `category: "xid"` results, this mapping replaces the one nvhv-health-monitor uses for every NVHV check; other NVHV checks keep it.

| Xid result | Monitor sends |
|---|---|
| `gpu_xid_154`, any severity: each line is a change of the GPU's recovery action | one event per line, by the action it changes to: HEALTHY for the GPU when back to None, a fault otherwise ([Xid 154](#xid-154)) |
| CRITICAL with events | one event per distinct message, **fatal**, action from [Action mapping](#action-mapping) |
| WARNING with events, including `gpu_xid_unknown` | one event per distinct message, `NONE`, **not fatal**: recorded, no action |
| Any other INFO, PASS or skipped result | nothing. A PASS only means no new line in the window, not that the GPU recovered |
| UNKNOWN or a collection error | nothing; the window failed and is read again on the next poll ([Restarts and failures](#restarts-and-failures)) |

- **One check name, `NVHVXIDError`, for every Xid,** so one node condition holds every Xid fault on the node. It differs from syslog-health-monitor's `SysLogsXIDError`, so each monitor's conditions can be told apart. It replaces the per-check names (for example `NVHVGpuXid48`) that nvhv-health-monitor gives Xid results before this ADR, so a GPU's Xid faults no longer spread over one node condition per Xid check.
- **One event per `events[]` entry:** two Xid 13 lines with different text are two events. For Xid 154 the action comes from each line's own recovery action, not from the result ([Xid 154](#xid-154)). The monitor reads `events[]` from `observed_values`, besides `gpu_id` and `pci_address`.
- **Every Xid result in a window is published,** with no comparison against the last poll: each line is read in exactly one window, so the same Xid logged again in the next window is a new event.

| Field | Value |
|---|---|
| `agent` | `nvhv-health-monitor` |
| `checkName` | `NVHVXIDError` |
| `componentClass` | `GPU` |
| `errorCode` | `xid_code`, or `<xid_code>.<sub_component>` for Xid 144–150; **empty on HEALTHY events**, so they clear every Xid fault on their entities |
| `message` | the `NVRM: Xid` line |
| `entitiesImpacted` | `PCI` from `pci_address`; `GPU_UUID` from `gpu_id`, or from the metadata file by PCI address; `GPC`, `TPC`, `SM` for Xid 13 |
| `isFatal` | from NVHV's severity: `true` for CRITICAL, `false` for WARNING and for HEALTHY events. For Xid 154, from the line's "to" action ([Xid 154](#xid-154)) |
| `recommendedAction` | [Action mapping](#action-mapping). For Xid 154, from the line's "to" action ([Xid 154](#xid-154)) |
| `isHealthy` | true only on recovery (GPU reset, reboot, Xid 154 back to None) |
| `processingStrategy` | `xid.processingStrategy`, or the monitor's `processingStrategy` when it is unset |
| `metadata.chassis_serial` | GPU metadata file |

**PCI addresses:** NVHV gives `0000:<bus>:00` and the metadata file gives `0000:<bus>:00.0`. The monitor changes both to lowercase `domain:bus:device` (`0000:<bus>:00`) before it compares them or puts them in an event, so a fault and its recovery name the GPU the same way.

**When NVHV can't name the GPU:** NVHV fills `gpu_id` from the NVML inventory it read earlier in the same call. When `gpu_id` is empty, the monitor looks up the UUID by PCI address in the metadata file. If that fails too, the event names only the PCI address.

**`COMPONENT_RESET` only for a GPU in the metadata file:** after a GPU reset, the monitor clears the GPU's faults by the PCI address it finds in that file ([GPU reset](#gpu-reset)). If the GPU isn't in the file, a reset can't clear its faults, so the monitor sends `RESTART_VM` instead.

### Action mapping

A result acts only when it is CRITICAL. NVHV gives every CRITICAL Xid result the operational state `drain`, and every other Xid result `monitor`. NVHV recommends steps to try in order, for example `[reset_gpu, service_required]`. An event carries one action, so the monitor maps only the first step; if a GPU reset fails, NVSentinel's own reset-failure event takes it further.

| NVHV's first step | NVSentinel action |
|---|---|
| `reset_gpu` | `COMPONENT_RESET` (`RESTART_VM` when the GPU isn't in the metadata file) |
| `restart_os` | `RESTART_VM`, as the monitor already maps it for every NVHV check |
| anything else (`stop_p2p_traffic`, `service_required`, a newer step) | `CONTACT_SUPPORT` |

- **A CRITICAL result is always fatal:** a step NVSentinel has no action for falls back to `CONTACT_SUPPORT`.
- **A WARNING stays `NONE`,** even when NVHV adds a step such as `restart_app` (Xid 13, Xid 45) or `update_swfw` (Xid 78): its `monitor` state asks nothing of the node.

### Recovery

#### GPU reset

NVHV doesn't report resets. NVSentinel's GPU reset job logs `GPU reset executed: <uuid>, success: <bool>`, so the monitor reads that line itself. Since NVHV's events have no timestamps, the monitor splits the window at the time `T` of a successful reset line and evaluates each part separately:

```mermaid
flowchart TD
  W["reset line at T in (last_to, to]"] --> S{"success?"}
  S -- "false" --> F["UNHEALTHY GPU_RESET_FAILURE, RESTART_VM<br/>sent at once, no split"]
  S -- "true" --> A["segment A: Evaluate(last_to, T)<br/>Xids up to the reset"]
  A --> L{"GPU in the<br/>metadata file?"}
  L -- "no" --> N["no HEALTHY event, logged"]
  L -- "yes" --> H["HEALTHY {PCI, GPU_UUID}"]
  N --> CP["save last_to = T"]
  H --> CP
  CP --> B["segment B: Evaluate(T, to)<br/>Xids after the reset<br/>save last_to = to"]
```

- **Order:** Xids before a successful reset go out before its HEALTHY event, newer ones after it. Several successful resets split the window at each one.
- **A failed reset is sent at once:** when the monitor reads a failed reset line, it sends `GPU_RESET_FAILURE` (`RESTART_VM`) right away, before it calls NVHV.
  - Why: a failed reset can break NVML or the driver. Then NVHV calls fail, and an event that waits for them never asks for the reboot.
  - It doesn't split the window: the event only adds a fault, so it can go before or after the Xids.
  - It names `PCI` and `GPU_UUID`, or only `GPU_UUID` if the GPU isn't in the metadata file.
  - It is sent once: the monitor keeps the time of the latest failed reset it sent and skips any at or before that time, so reading the same window again doesn't repeat them.
- **No empty window:** NVHV rejects a window whose start and end are the same time. The monitor never sends one:
  - a reset is always later than `last_to`, so the part before it is never empty;
  - two resets in the same microsecond split the window once, not twice;
  - a reset exactly at `to` leaves nothing after it, so the monitor makes no call for that part.
- **`T` is the reset line's journal time, to the microsecond,** the precision of NVHV's bounds, so each Xid lands on its side of the reset, even in the same second. Lines logged in the same microsecond as the reset count as before it. Thus the HEALTHY event of the reset also clears an Xid that is logged after the reset in that microsecond. The journal cursor removes this ([Upcoming improvements from NVHV](#upcoming-improvements-from-nvhv)).
- **One HEALTHY event per GPU,** with `PCI` and `GPU_UUID`, as syslog-health-monitor sends. NVSentinel clears a fault only if the fault has every entity of the HEALTHY event. A fault that the monitor published while the UUID was unknown has only `PCI`, so it stays until the next reboot ([Node reboot](#node-reboot)). If the action of such a fault is `COMPONENT_RESET`, the monitor sends `RESTART_VM` instead ([Verdict to HealthEvent](#verdict-to-healthevent)), and remediation reboots the node. A fault with a different action stays until the node reboots for a different reason.
- **GPU not in the metadata file:** a successful reset sends no HEALTHY event, because the monitor gets the GPU's PCI address only from that file. The GPU's faults stay until Xid 154 back to None or a reboot. This is why such a GPU's faults ask for `RESTART_VM`, not `COMPONENT_RESET` ([Verdict to HealthEvent](#verdict-to-healthevent)).
- **A reset outside NVSentinel's GPU reset job** (for example one an operator runs by hand) logs no reset line, so the monitor doesn't see it. The GPU's faults stay until Xid 154 back to None or a reboot clears them. NVHV's reset detection covers it once it ships ([Upcoming improvements from NVHV](#upcoming-improvements-from-nvhv)).
- **Publishing fails partway:** if segment B fails, the next poll starts at `T`, so nothing before the reset is sent again. If segment A or the reset event fails, the next poll repeats both, in the same order.

#### Node reboot

The monitor saves the boot ID. When it starts on a new boot, it sends one HEALTHY `NVHVXIDError` with no entities, which clears every Xid fault on the node, and then reads from 2 h back ([Saved state and startup](#saved-state-and-startup)). NVHV and the monitor's reset reader read only the current boot, so Xids from an earlier boot never come back.

#### Xid 154

Xid 154 isn't a fault of its own: the driver logs it each time a GPU's recovery action changes, for example `GPU recovery action changed from 0x0 (None) to 0x4 (Drain and Reset)`.

NVHV's `gpu_xid_154` gives one result per GPU. Its severity and action describe only the GPU's last 154 line in the window, but its `events[]` lists every 154 line, each with its own `recovery_action`. The monitor uses `events[]`. For a window where the driver asked for Drain P2P and then cleared it itself:

```text
NVRM: Xid (PCI:0000:<bus>:00): 154, GPU recovery action changed from 0x0 (None) to 0x3 (Drain P2P)
NVRM: Xid (PCI:0000:<bus>:00): 154, GPU recovery action changed from 0x3 (Drain P2P) to 0x0 (None)
```

```json
{
  "check_id": "gpu_xid_154",
  "category": "xid",
  "severity": "INFO",
  "affected_entities": ["GPU-<uuid>"],
  "observed_values": {
    "gpu_id": "GPU-<uuid>",
    "pci_address": "0000:<bus>:00",
    "recovery_action_counts": {"0x0": 1},
    "events": [
      {"sequence": 1, "recovery_action": {"from_code": "0x0", "to_code": "0x3"}, ...},
      {"sequence": 2, "recovery_action": {"from_code": "0x3", "to_code": "0x0"}, ...}
    ]
  }
}
```

**The monitor sends one event per 154 line, by that line's `recovery_action.to_code`,** not by the result's severity or action, which belong to the last line only. In the example above, the result is INFO because the last line is None, yet the first line asked for Drain P2P and is sent as a fault.

| Line's "to" action | Event |
|---|---|
| `0x2` OS Reboot, `0x6` Bus Reset, `0x7` System Reboot | `RESTART_VM`, fatal |
| `0x1` GPU Reset Required, `0x4` Drain and Reset | `COMPONENT_RESET`, fatal |
| `0x3` Drain P2P | `CONTACT_SUPPORT`, fatal: NVSentinel can't stop P2P traffic |
| a code the monitor doesn't know (for example `0x5` Recover IMEX Domain), or no `recovery_action` (an unreadable line) | `NONE`, not fatal |
| `0x0` None | HEALTHY for the GPU |

The fatal rows follow NVHV's catalog for the same codes (`restart_os`, `reset_gpu`, `stop_p2p_traffic`). Since the monitor maps the code itself, a code NVHV adds to its catalog is recorded as `NONE` until the monitor's table has it.

- **Fault event:** an unhealthy `NVHVXIDError` with `errorCode` `154`, `PCI` and `GPU_UUID`, and the line's action from the table.
- **Back to None:** the driver no longer needs recovery for the GPU. Monitor sends the HEALTHY event, `NVHVXIDError` with `PCI` and `GPU_UUID` ([GPU reset](#gpu-reset)) and **no `errorCode`**, so every Xid fault on that GPU logged before the line clears, including a 154 fault. Other GPUs and other checks keep theirs.
- **A request withdrawn within one poll is still published.** For the window above, the monitor sends the Drain P2P fault and then HEALTHY. With `EXECUTE_REMEDIATION`, the fault can start remediation before the HEALTHY event arrives, as it would if the two lines fell in two polls. The final state is the same either way, and the event history shows the request.
- **Order in a window:** the monitor collects the events of every Xid result in the call, sorts them by `sequence`, and publishes them in that order, with each Xid 154 event in the place of its line, so a HEALTHY event sits where its None line was. Xids logged before it are published and then cleared by it; Xids logged after it stay. For example, on one GPU:

  | Window | `sequence` | Monitor sends, in order |
  |---|---|---|
  | poll 1: Xid 79, then 154 → `0x1` GPU Reset Required | 79: 1, 154: 2 | Xid 79 (fatal), Xid 154 (fatal, `COMPONENT_RESET`) |
  | poll 2: Xid 48, then 154 `0x1` → `0x0` None | 48: 1, 154: 2 | Xid 48 (fatal), then HEALTHY for the GPU, which clears the 79, the 154 and the 48 |
  | poll 2 instead: 154 `0x1` → `0x0` None, Xid 48, 154 `0x0` → `0x3` Drain P2P | 154: 1 and 3, 48: 2 | HEALTHY, which clears the 79 and the 154; then Xid 48 (fatal); then Xid 154 (fatal, `CONTACT_SUPPORT`) |

  The Xid 48 is still published, so the event history shows it, as it would for syslog-health-monitor, which handles one line at a time.
- **Grouped lines:** NVHV groups identical lines into one event with `count`, `sequence` (first line) and `last_sequence` (last line, only when `count` is above 1). The monitor sorts each event by `last_sequence`, or `sequence` for one line, so a fault whose line repeats after a None line is sent after the HEALTHY event and stays.

### Saved state and startup

The monitor already keeps one state file under `stateHostPath`, a host path that survives a reboot. Besides the outage events that are raised, it saves:

- **`xidLastTo`:** `last_to` in Unix microseconds, so a restart resumes exactly where reading stopped. If the file has no `xidLastTo`, the monitor starts at the end of the journal.
- **`bootID`:** the boot in which the monitor saved the file, so the monitor knows that the node rebooted while the monitor was down. If the file has no `bootID`, the monitor uses the current boot.

v1.35.0 saved `xidLastTo` in Unix seconds. Before you upgrade from v1.35.0 or roll back to it, remove only the `xidLastTo` key from `state.json` under `stateHostPath` on each node (`/var/lib/nvsentinel/nvhv-health-monitor/state.json` by default), with the monitor stopped. Keep the rest of the file: it holds the raised outage events, and without them the monitor never sends their healthy events, so a node cordoned for `NVHVUnreachable` stays cordoned. Without `xidLastTo`, the monitor starts at the end of the journal.

```mermaid
flowchart TD
  A["monitor starts"] --> B{"state file?"}
  B -- "no / unreadable" --> T["last_to = now: end of the journal"]
  B -- yes --> C{"boot ID changed?"}
  C -- no --> R["resume from last_to: covers the downtime"]
  C -- yes --> HB["one HEALTHY for NVHVXIDError,<br/>no entities: clears all Xid faults"]
  HB --> D{"delivered?"}
  D -- no --> W["retry next poll, no Xid polling yet<br/>old boot ID stays on disk"] --> HB
  D -- yes --> SV["save new boot ID,<br/>last_to = now − 2h"]
  T --> P["poll"]
  R --> P
  SV --> P
```

- **A first start begins at the end of the journal:** the monitor publishes only the Xids logged after it starts. So a switch doesn't publish again Xids that were already reported.
- **After a reboot,** the monitor reads from 2 h back, so Xids logged while it was starting aren't missed. NVHV and the reset reader read only the current boot, so a window that starts before the boot gets only the new boot's lines. If it starts more than 2 h after the boot, Xids logged earlier in the boot are not reported: the cap keeps a monitor that starts late from acting on Xids that old.
- **The state file is written crash-safely:** the monitor writes a temporary file in the same directory, flushes it, renames it over the state file and flushes the directory. After a crash or power loss the file holds the old state or the new one, never a partial write.
- **An unreadable state file** (for example on a damaged disk) is taken as a first start. The monitor logs a warning and starts at the end of the journal, so it does not report Xids logged since the last delivered window. It does not read 2 h back, because that publishes again Xids that it already reported and cleared. Without the saved boot ID, the monitor cannot tell a reboot from a restart, so it sends no reboot clear. The faults of the previous boot stay until a GPU reset, Xid 154 back to None or the next reboot. The monitor does not clear them on each unreadable file, because that also clears the active faults of a restart.

### Restarts and failures

| Situation | What happens |
|---|---|
| Monitor, NVHV or pod restart | resumes from `last_to`; the next window covers the downtime |
| State file unreadable | as on a first start: reads from the end of the journal ([Saved state and startup](#saved-state-and-startup)) |
| NVHV unreachable, stuck in a call, or Xid collection keeps failing | `last_to` stays, so the next window covers the gap. `NVHVUnreachable` ([ADR-076](076-integration-with-nvhv.md)) and `NVHVXIDCollectionFailure` ([nvhv-health-monitor](../nvhv-health-monitor.md)) are raised and cleared as for every NVHV check |
| A poll split at several GPU resets | one NVHV call per segment. The monitor saves `last_to` after each segment it delivers. If the calls together outlast the liveness probe, the kubelet restarts the monitor, which resumes after the last delivered segment. NVHV calls usually take a few seconds, so this is rare |
| Crash between publish and save, or platform connector down | the window is sent again: an event can be sent twice, never lost |
| Clock steps backward | lines at or before `last_to` are skipped; if `now` is before `last_to`, the monitor waits |

### Metrics

The monitor's `nvhv_health_monitor_events_published_total` already counts Xid events, under `check_name="NVHVXIDError"`. This ADR adds one metric:

| Metric | Type | Labels | What it shows |
|---|---|---|---|
| `nvhv_health_monitor_xid_processing_errors_total` | counter | `node`, `reason` | Xid results the monitor couldn't turn into an event |

### Chart changes

| Chart | Change |
|---|---|
| nvhv-health-monitor | `xid.enabled` (default `false`) and `xid.processingStrategy` (unset by default) |
| nvhv-health-monitor | the monitor container mounts the `nvhv.journalHostPaths` and `/etc/machine-id` read-only, to read the GPU reset lines, and the GPU metadata file (`global.metadataPath`) read-only. Today only the `nvhv` container mounts the journal |
| nvhv-health-monitor image | built with CGO and `libsystemd`, to read the GPU reset lines from the journal |
| nvsentinel | `NVHVXIDError` in `platformConnector.dedup.includeChecks`, as `SysLogsXIDError` is, so with dedup on a repeated Xid doesn't start remediation again |

### Moving from syslog-health-monitor

The operator picks one monitor for Xids per cluster and makes both changes in the same release; syslog-health-monitor keeps running for everything else.

**Switch**, in one Helm release:

1. `nvhv-health-monitor.xid.enabled: true`.
2. Remove `SysLogsXIDError` from `syslog-health-monitor.enabledChecks`.
3. To keep remediating Xids as syslog-health-monitor does, set `nvhv-health-monitor.xid.processingStrategy: EXECUTE_REMEDIATION`; otherwise the monitor's default `STORE_ONLY` only records them.

If step 2 is skipped, both monitors report every Xid, under `SysLogsXIDError` and `NVHVXIDError`, and either one can start remediation.

- Nothing is published twice: the monitor's Xid window is already current, because it keeps moving while Xid detection is off.
- syslog-health-monitor's `SysLogsXIDError` conditions and the nodes it quarantined for an Xid are left behind, since no recovery comes under that check name any more. NVSentinel's node-cleanup job handles them as a disabled check (ADR-075, proposed in [PR 2449](https://github.com/NVIDIA/NVSentinel/pull/2449)).

**Going back:** `nvhv-health-monitor.xid.enabled: false`, and add `SysLogsXIDError` back to `syslog-health-monitor.enabledChecks`, in the same release. `NVHVXIDError` and `NVHVXIDCollectionFailure` are then disabled checks, cleaned up the same way; other NVHV checks the monitor runs (for example DCGM) are untouched.

syslog-health-monitor keeps its saved position while its Xid check is off, and would publish again every Xid nvhv-health-monitor handled in between. So on each node, before the chart change, drop that position:

- **syslog-health-monitor:** with it stopped, remove the `SysLogsXIDError` entry from `check_last_cursors` in its state file (`/var/run/nvsentinel/syslog_monitor/state.json` on the host with the chart's default mounts). Its other checks keep their cursors.

## Rationale

- **One Xid parser.** Catalog and decoding updates land in NVHV only, and every NVHV consumer gets the same answer.
- **NVHV stays stateless,** so it can restart or upgrade without touching fault state.
- **An Xid is an event, not a state,** so only a GPU reset, a reboot or Xid 154 back to None clears it, never a PASS.
- **syslog-health-monitor's behaviour where it matters** (the same recovery triggers, one check name for every Xid), so a switch changes as little as possible. A different check name lets each monitor's leftovers be cleaned up by name.

## Consequences

### Positive

- **No Xid catalog to maintain in NVSentinel.** syslog-health-monitor embeds a copy of the catalog and needs an NVSentinel release for every update. Here, new codes and changed actions arrive with an NVHV image update.
- **Architecture-aware detection:** NVHV runs only the Xid checks the catalog lists for the node's GPU architecture, so, for example, Xid 54 on GB200 raises an event with syslog-health-monitor and none here.

### Negative

- **Event counts differ from syslog-health-monitor:** identical lines in one window are one event, and an NVLink5 line gives two events (code-level and per-subcode).
- **Actions for Xid 144–150 can differ from syslog-health-monitor's:** syslog-health-monitor finds the exact row of NVIDIA's decode table, from `error_status` and the `intr_info` bit pattern of the node's driver (before R575 or R575 and later). NVHV doesn't match those rows yet. Its code-level check uses NVRM's `Fatal` or `Nonfatal` mark: `Fatal` asks for a GPU reset, `Nonfatal` asks for nothing. Its per-subcode check exists only when every row of that subcode has the same resolution.
- **The switch is two settings the operator changes together.** If `SysLogsXIDError` stays on, both monitors report every Xid, and either one can start remediation.
- **A switch leaves the other monitor's conditions and quarantined nodes** until the node-cleanup job handles them, and doesn't carry over its open Xid faults.
- **Some Xids can go unreported:**
  - during the switch rollout on a node, in either direction. When you go back, syslog-health-monitor starts at the end of the journal, because you drop its position.
  - after an unreadable state file ([Saved state and startup](#saved-state-and-startup)).
  - after a reboot, when the monitor starts more than 2 h after the boot ([Saved state and startup](#saved-state-and-startup)).
- **A reset outside NVSentinel's GPU reset job isn't seen,** so the GPU's faults stay until Xid 154 back to None or a reboot ([GPU reset](#gpu-reset)).
- **Switching back to syslog-health-monitor in the same boot publishes Xids again** unless the operator drops its `SysLogsXIDError` position first ([Moving from syslog-health-monitor](#moving-from-syslog-health-monitor)).

### Mitigations

- **The node-cleanup job** (ADR-075, proposed in [PR 2449](https://github.com/NVIDIA/NVSentinel/pull/2449)) handles the disabled check's leftovers after a switch, in either direction.

## Limitations

These stay with syslog-health-monitor. A cluster that needs them keeps syslog-health-monitor running for them, or moves Xid detection back ([Moving from syslog-health-monitor](#moving-from-syslog-health-monitor)).

- **L1. SXid:** NVHV has no SXid checks, so SXid detection stays with syslog-health-monitor. Not planned.
- **L2. Kata nodes:** not supported. The chart doesn't run the monitor on Kata nodes. Not planned.
- **L3. health-events-analyzer's Xid rules:** they match only `checkName == 'SysLogsXIDError'`, so they don't see `NVHVXIDError`. And grouped lines mean rules that count occurrences within a burst (`XIDErrorSoloNoBurst`, the repeated-Xid rules) would see fewer. A cluster that relies on them keeps syslog-health-monitor's Xid check.
- **L4. GPU fallen off the bus:** syslog-health-monitor's `SysLogsGPUFallenOff` check reports a GPU that is no longer reachable. NVHV's Xid checks don't cover it, so it stays with syslog-health-monitor.
- **L5. NIC driver errors:** syslog-health-monitor's `SysLogsNICDriverError` check reports NIC driver errors, such as mlx5 TX/RX timeouts. NVHV has no NIC driver checks, so it stays with syslog-health-monitor.
- **L6. GPUs that NVHV doesn't recognize:** NVHV's Xid checks cover only the A100, H100, H200, B200, B300, GB200, GB300 and VR GPUs. On any other GPU, for example L40, NVHV reports the GPU architecture as unknown and skips every Xid check, so the monitor publishes no Xid event for it. syslog-health-monitor reports Xids on every GPU. So a cluster that has such GPUs keeps Xid detection in syslog-health-monitor.

## Notes

### Upcoming improvements from NVHV

The monitor adopts each once it is released in NVHV.

- **Journal cursor instead of the time window** ([#208](https://github.com/dsx-ai-factory/health-validation/issues/208)): NVHV returns the cursor of the last line it read and accepts it on the next call. Windows then no longer depend on timestamp precision or the clock.
- **GPU reset detection in NVHV** ([#133](https://github.com/dsx-ai-factory/health-validation/issues/133)): NVHV leaves out Xids logged before a reset. The monitor stops splitting the window, and resets that don't go through NVSentinel's GPU reset job are covered too.

## References

- [ADR-020: NVSentinel support for GPU reset](020-nvsentinel-gpu-reset.md)
- ADR-075: Cleanup of stale NVSentinel node conditions, proposed in [PR 2449](https://github.com/NVIDIA/NVSentinel/pull/2449)
- [ADR-076: Health Monitors — Integration with NVHV](076-integration-with-nvhv.md)
- [NVHV issue 133](https://github.com/dsx-ai-factory/health-validation/issues/133): GPU reset detection
