# ADR-079: Health Monitors — Health Monitors Own Device Recovery

Status: Proposed (tracking issue [#2418](https://github.com/NVIDIA/NVSentinel/issues/2418)). Implements the replaced-GPU recovery rows of the [component classification](070-vendor-neutral-core.md#component-classification) of ADR-070.

## Table of Contents

1. [Context](#context)
2. [Decision](#decision)
3. [Implementation](#implementation)
   - [Device inventory](#device-inventory)
   - [gpu-health-monitor](#gpu-health-monitor)
   - [syslog-health-monitor](#syslog-health-monitor)
   - [Core](#core)
   - [Backwards compatibility](#backwards-compatibility)
4. [Rationale](#rationale)
5. [Consequences](#consequences)
6. [Alternatives Considered](#alternatives-considered)
7. [Notes](#notes)
8. [References](#references)

## Context

A health event names a device with several entities. A GPU fault names the PCI address (`PCI`) and the GPU UUID (`GPU_UUID`), and faults from gpu-health-monitor also name the GPU index (`GPU`). These entities do not all change together:

- **A device replacement** keeps the slot, so the GPU index and the PCI address stay the same, but the new GPU has a new UUID ([#1585](https://github.com/NVIDIA/NVSentinel/issues/1585), [#2018](https://github.com/NVIDIA/NVSentinel/issues/2018)).
- **A reboot** can change the GPU index, but the UUID stays with the physical GPU ([#2362](https://github.com/NVIDIA/NVSentinel/issues/2362)).

A healthy event after either change does not name the same entities as the fault, so the fault does not clear: fault-quarantine keeps the node cordoned, and platform-connectors keeps the node condition `True`.

Today the core works around this for GPUs only. fault-quarantine and platform-connectors clear a GPU fault when a healthy event names the same slot ([#2016](https://github.com/NVIDIA/NVSentinel/pull/2016), [#1587](https://github.com/NVIDIA/NVSentinel/pull/1587)). platform-connectors also clears it by the same UUID after the index moves ([#2377](https://github.com/NVIDIA/NVSentinel/pull/2377)), but fault-quarantine does not, so a node whose GPU index moved stays cordoned. Both components check for the `GPU` component class and the `GPU`, `PCI` and `GPU_UUID` entity types by name, and fault-quarantine keeps the slot of each GPU fault in the node annotation.

This puts device knowledge in the core. Each new device type would need its own rules there, and the core would keep growing state on behalf of the monitors. The monitor is the component that knows its devices and can tell what has been fixed.

## Decision

Health monitors own device recovery, and the core clears a fault only when every entity that a healthy event names belongs to that fault. A healthy event with no entities still clears every fault of its check, as today.

A monitor that publishes device-scoped faults tracks each device by an identity that stays with the physical device, such as `GPU_UUID`. When a device moved or was replaced in the same slot, the monitor reports the current state of its devices and then sends a healthy event with the entities it reported before for the old device. When a device is missing and no new device took its slot, it sends nothing, so the fault stays.

The monitors and the matching by fault change in one release. The core keeps its rules for replaced GPUs for that release, so that faults stored before a monitor's first inventory still clear, and removes them in the next release.

## Implementation

### Device inventory

A monitor that must detect moved and replaced devices keeps an inventory of the devices it saw: the identity of each device and the other entities it reports for it. It stores the inventory in a file on a hostPath, as nic-health-monitor does for its NICs, so that the inventory survives a restart and a reboot. On start, the monitor compares the stored inventory with the devices it sees now:

| Stored device | Now | Monitor sends |
|---|---|---|
| Identity A at slot S | A at slot S | Nothing special |
| Identity A at slot S | A at another slot | A's current state, then healthy events for A with the stored entities |
| Identity A at slot S | Identity B at slot S, A absent | B's current state, then healthy events for A with the stored entities |
| Identity A at slot S | A absent, slot S empty | Nothing for A |

The following diagram shows a GPU that was replaced while the node was down, with a new GPU that is faulty:

```mermaid
sequenceDiagram
    participant M as gpu-health-monitor
    participant I as Inventory (hostPath)
    participant PC as platform-connectors
    participant FQ as fault-quarantine

    Note over FQ: Stored fault for GPU A<br/>(GPU:0, PCI:X, UUID:A)
    Note over M: Node reboots, GPU B replaced A in slot 0
    M->>I: Read stored inventory
    I-->>M: A at GPU:0, PCI:X
    M->>M: Compare with current GPUs:<br/>B at GPU:0, PCI:X, A absent
    M->>PC: Current state: B faulty (GPU:0, PCI:X, UUID:B)
    PC->>FQ: B's fault, through the event store<br/>Node stays cordoned
    M->>PC: Healthy for A (GPU:0, PCI:X, UUID:A)
    PC->>FQ: Healthy for A, through the event store<br/>Clears A's fault only (UUID:A is not in B's fault)
    M->>I: Write new inventory after PC accepted the events
```

The monitor reports the current state first. If the device is still faulty, its new fault is stored before the old fault clears, so fault-quarantine does not release the node between the two events.

The monitor writes the new inventory only after platform-connectors accepted all these events. If it restarts before that, the next start finds the same difference and sends the events again. A repeated healthy event matches nothing.

The last row is the case that must fail closed. A GPU that fell off the bus is absent, and its slot holds no new GPU, so its fault stays. Only a new identity in the same slot tells the monitor that the old device was replaced, so the inventory keeps a missing device until a new device takes its slot.

The monitor sends the healthy events for each of its checks, because it does not know which checks have a stored fault. A healthy event for a device without a fault matches nothing, so the extra events change nothing.

### gpu-health-monitor

gpu-health-monitor adds the inventory above, next to the boot ID and DCGM state that its state file holds today, with `GPU_UUID` as the identity and the GPU index and PCI address as the slot. On its first poll after a start, it reports the current state of each GPU and then sends the healthy events for moved and replaced GPUs. This replaces the fault-quarantine and platform-connectors rules for replaced GPUs (#2016, #1587) and for moved GPU indices (#2377), and it fixes the fault-quarantine case that #2377 did not cover.

### syslog-health-monitor

syslog-health-monitor already sends one healthy event with no entities for each check after a reboot, which clears every XID fault of the node. A replacement needs a reboot, so it needs no inventory.

It gets the GPU UUID from the metadata that metadata-collector writes, which also holds the driver version that some XIDs need to pick the recommended action. When the lookup fails, it retries for a bounded time, because the metadata can be missing for a short time after a boot. If the lookup still fails, it publishes the fault without device entities, as a fatal event with `RESTART_VM`, and it increments a metric for the failed lookup. A missing UUID then costs a reboot of the node instead of a fault that the core cannot clear.

### Core

platform-connectors already clears a condition message only when the message names every entity of the healthy event. fault-quarantine stores one key for each entity and removes every key that a healthy event names, so a healthy event for one device can remove a key that another device's current fault also uses. For example, after a GPU falls off the bus and the other GPUs move to lower indices, the healthy events for their old entities can remove all keys of a GPU that is still faulty, and the node is released. fault-quarantine changes to match by fault: a healthy event removes the keys it names only when every entity of the event belongs to the fault that the keys belong to. A fault that names several devices still clears one device at a time. fault-quarantine keeps the entities of each fault when it compacts the annotation, so that the match uses the entities that the monitor reported.

The GPU-specific code goes away in two steps:

- **First release.** fault-quarantine matches by fault, and platform-connectors removes the moved-index rule (#2377). The rule matches the GPU UUID alone, so the healthy event for a moved GPU's stored entities would also clear the fault that the GPU reported at its new index.
- **Second release.** fault-quarantine and platform-connectors remove the replaced-GPU matching and the rule for condition messages written before they carried the PCI address. fault-quarantine stops writing the `nvsentinel.dgxc.nvidia.com/gpu-recovery-slot` metadata in the node annotation.

### Backwards compatibility

- **Entities and formats.** The monitors keep the entities they send today, so the condition message format, the analyzer metrics that use the PCI address and GPU index, and the protobuf do not change.
- **Slot metadata.** The second release stops writing the `gpu-recovery-slot` metadata in the node annotation. Only fault-quarantine reads it, for the replaced-GPU matching that the same release removes, and the entities that fault-quarantine keeps for each fault replace it. An older fault-quarantine that reads an annotation without it reads the slot from the stored entities instead, as it does for faults stored before the metadata existed.
- **Inventory on first start.** A monitor that starts without a stored inventory cannot detect a device that was replaced before that start, for example a GPU swapped while the node was in repair during the upgrade. The first release keeps the core rules for replaced GPUs, so these faults still clear. While these rules remain, the healthy event for a replaced GPU also matches the slot of the new GPU. If the new GPU is faulty at the first start, its condition message can clear, but fault-quarantine keeps the node cordoned, because the new fault still holds its slot keys. A GPU index that moved before the first inventory has no rule after #2377 is removed: fault-quarantine already keeps that node cordoned today, and platform-connectors now also keeps the fault in the node condition.

## Rationale

- **The monitor knows the device.** Only the monitor can tell a replaced device from a missing one, and only it knows which entities it reported.
- **A vendor-neutral core.** fault-quarantine and platform-connectors lose their GPU names, as ADR-070 asks, and a new device type needs no change in the core.
- **One rule for the core.** fault-quarantine and platform-connectors clear a fault only when every entity of the healthy event belongs to it, so the core has one recovery rule to test and explain.

## Consequences

### Positive

- A new device type gets recovery after a replacement or a reboot without a change in the core.
- fault-quarantine releases a node whose GPU index moved after a reboot.
- fault-quarantine and platform-connectors lose their GPU-specific recovery code.

### Negative

- Each monitor that publishes device-scoped faults must implement the [Decision](#decision), and gpu-health-monitor gains state on the node.
- A monitor that does not follow the [Decision](#decision) leaves faults behind, because the core no longer works around it.
- A GPU replaced or moved while the inventory file was lost, or before the monitor first stored an inventory, keeps its fault until an operator clears it, once the core rules for that case are removed.

### Mitigations

- The guide for writing a health monitor states these rules, and nic-health-monitor's state file is the reference implementation of an inventory.
- The core keeps its rules for replaced GPUs in the release that adds the inventory, which covers replacements before a monitor's first inventory.

## Alternatives Considered

### Recovery rules in the core, configured for each entity type

An `identity` block in `global.partialRemediationEntityTypes` would name the identity and slot entity types of each device, and fault-quarantine and platform-connectors would match on them.

**Rejected** because: the core would still decide what a device is and when it is fixed, with a growing list of limits for faults that name several devices, shortened condition messages and monitors that send fewer entities. Each new device type would still depend on the core rules being right for it.

### platform-connectors handles the recovery

platform-connectors would keep the inventory for each node from the events it receives, detect moved and replaced devices, and clear the old faults for the monitors.

**Rejected** because: platform-connectors sees only the events, not the devices. A device that sends no event can be missing, or it can be healthy with a monitor that reports only changes, so platform-connectors cannot tell a missing device from a replaced one without the monitor. It would also need to know which entity types are the identity and the slot of each device type, which puts device knowledge back in the core, against ADR-070.

### Monitors send only the identity

Monitors would drop the GPU index and PCI address, so that a moved GPU keeps the same entities.

**Rejected** because: the analyzer exports the PCI address and GPU index as metric labels, and operators read them in node conditions. A replaced GPU would still need a healthy event for the old identity, so the inventory is needed anyway.

### gpu-health-monitor clears all its checks after a reboot

gpu-health-monitor would send a healthy event with no entities for each check after a reboot, as syslog-health-monitor does.

**Rejected** because: DCGM reports a state, not a one-time log line. A GPU that is still faulty would be cleared and reported again on the next poll, and fault-quarantine could release the node in between.

## Notes

### Non-goals

- A change to the entities that monitors send.
- Recovery for a device that changes its identity and its slot at once. No monitor can link it to the old device, so an operator clears its fault.

## References

- [ADR-070: Vendor-neutral core and vendor plugins](070-vendor-neutral-core.md)
- [#1585](https://github.com/NVIDIA/NVSentinel/issues/1585) and [#1587](https://github.com/NVIDIA/NVSentinel/pull/1587): condition recovery after a GPU replacement
- [#2018](https://github.com/NVIDIA/NVSentinel/issues/2018) and [#2016](https://github.com/NVIDIA/NVSentinel/pull/2016): fault-quarantine recovery after a GPU replacement
- [#2362](https://github.com/NVIDIA/NVSentinel/issues/2362) and [#2377](https://github.com/NVIDIA/NVSentinel/pull/2377): recovery after a GPU index change
- [#2418: device-neutral recovery after a reboot or a device replacement](https://github.com/NVIDIA/NVSentinel/issues/2418)
