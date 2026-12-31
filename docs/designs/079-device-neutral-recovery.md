# ADR-079: Health Monitors — Health Monitors Own Device Recovery

Status: Proposed (tracking issue [#2418](https://github.com/NVIDIA/NVSentinel/issues/2418)). Implements the replaced-GPU recovery rows of the [component classification](070-vendor-neutral-core.md#component-classification) of ADR-070. Proposed to be superseded in part by [ADR-085](085-healthy-event-names-every-fault-entity.md): the rule that fault-quarantine uses to match a healthy event to a fault.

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

The change ships in one release: the monitors send these events, fault-quarantine matches by fault, and fault-quarantine and platform-connectors remove their GPU-specific recovery rules.

## Implementation

### Device inventory

A monitor that must detect moved and replaced devices keeps an inventory of the devices it saw: the identity of each device and the other entities it reports for it. It stores the inventory in a file on a hostPath that survives a reboot, such as a directory under `/var/lib`, so that the inventory survives a restart and a reboot. The monitor reads the identity and slot of each device from the current boot, for its events and for the comparison. A file of device data that an earlier boot wrote, such as a metadata file on the node, can still name the devices of the previous boot. On start, the monitor compares the stored inventory with the devices it sees now:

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

gpu-health-monitor keeps the inventory above in its own file under `/var/lib`, with `GPU_UUID` as the identity and the GPU index and PCI address as the slot, and reads them from DCGM. On its first poll after a start, it reports the current state of each GPU and then sends the healthy events for moved and replaced GPUs. This replaces the fault-quarantine and platform-connectors rules for replaced GPUs (#2016, #1587) and for moved GPU indices (#2377), and it fixes the fault-quarantine case that #2377 did not cover.

### syslog-health-monitor

syslog-health-monitor already sends one healthy event with no entities for each check after a reboot, which clears every XID fault of the node. A replacement needs a reboot, so it needs no inventory.

### Core

platform-connectors already clears a condition message only when the message names every entity of the healthy event. fault-quarantine stores one key for each entity and removes every key that a healthy event names, so a healthy event for one device can remove a key that another device's current fault also uses. For example, after a GPU falls off the bus and the other GPUs move to lower indices, the healthy events for their old entities can remove all keys of a GPU that is still faulty, and the node is released. fault-quarantine changes to match by fault: a healthy event removes the keys it names only when every entity of the event belongs to the fault that the keys belong to. When a new fault uses a key that an older fault holds, such as the PCI address of a GPU that moved, the new fault takes over the key, so that a recovery for the older fault cannot remove it. fault-quarantine applies the same rule when it rebuilds its state at start, so a restart does not drop a fault that the live matching keeps. An entity belongs to a fault only when the fault names the same value for its type. A monitor that adds some entities only when it can read them, such as the PCI address and the GPU UUID, sends each recovery with the entities it published for the fault, so that a fault without one of them still clears. A fault that names several devices still clears one device at a time. fault-quarantine keeps the entities of each fault when it compacts the annotation, so that the match uses the entities that the monitor reported.

The same release removes the GPU-specific code: the moved-index rule (#2377), the replaced-GPU matching, the rule for condition messages written before they carried the PCI address, and the `nvsentinel.dgxc.nvidia.com/gpu-recovery-slot` metadata in the node annotation. The moved-index rule matches the GPU UUID alone, so it would also clear the fault that a moved GPU reported at its new index. The replaced-GPU rules match the slot alone, so they would also clear the fault of a new GPU in that slot.

This also changes a default of [ADR-067](067-nodehealth-remediation-without-a-database.md). In Kubernetes mode, `detailEntities` must not remove `GPU_UUID` from the healthy events of gpu-health-monitor, because a recovery for a replaced GPU without its UUID would also clear the fault of the new GPU in that slot.

### Backwards compatibility

- **Entities and formats.** The monitors keep the entities they send today, so the condition message format, the analyzer metrics that use the PCI address and GPU index, and the protobuf do not change.
- **Slot metadata.** fault-quarantine stops writing the `gpu-recovery-slot` metadata in the node annotation and ignores it in annotations written before. Only fault-quarantine reads it, for the replaced-GPU matching that the same release removes, and the entities that fault-quarantine keeps for each fault replace it. An older fault-quarantine that reads an annotation without it reads the slot from the stored entities instead, as it does for faults stored before the metadata existed.
- **Inventory on first start.** A monitor that starts without a stored inventory cannot detect a device that moved or was replaced before that start, for example a GPU swapped while the node was in repair during the upgrade. The old fault of that device stays, so the node stays cordoned until an operator clears the fault. This happens once, on the first start of the new monitor.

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
- A GPU replaced or moved while the inventory file was lost, or before the monitor first stored an inventory, keeps its fault until an operator clears it.

### Mitigations

- The guide for writing a health monitor states these rules, and gpu-health-monitor's inventory is the reference implementation.
- The faults that stay fail closed: the node stays cordoned, and it is never released while a device is faulty.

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

- [ADR-067: Kubernetes-Native Remediation Without a Database](067-nodehealth-remediation-without-a-database.md)
- [ADR-070: Vendor-neutral core and vendor plugins](070-vendor-neutral-core.md)
- [#1585](https://github.com/NVIDIA/NVSentinel/issues/1585) and [#1587](https://github.com/NVIDIA/NVSentinel/pull/1587): condition recovery after a GPU replacement
- [#2018](https://github.com/NVIDIA/NVSentinel/issues/2018) and [#2016](https://github.com/NVIDIA/NVSentinel/pull/2016): fault-quarantine recovery after a GPU replacement
- [#2362](https://github.com/NVIDIA/NVSentinel/issues/2362) and [#2377](https://github.com/NVIDIA/NVSentinel/pull/2377): recovery after a GPU index change
- [#2418: device-neutral recovery after a reboot or a device replacement](https://github.com/NVIDIA/NVSentinel/issues/2418)
