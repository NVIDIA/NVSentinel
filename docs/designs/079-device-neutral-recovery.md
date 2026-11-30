# ADR-079: Fault Management — Device-Neutral Recovery after a Reboot or a Device Replacement

Status: Proposed (tracking issue [#2418](https://github.com/NVIDIA/NVSentinel/issues/2418)). Implements the replaced-GPU recovery rows of the [component classification](070-vendor-neutral-core.md#component-classification) of ADR-070, and extends the entity-type map of [ADR-071](071-device-scope-from-configuration.md).

## Table of Contents

1. [Context](#context)
2. [Decision](#decision)
3. [Implementation](#implementation)
   - [Configuration](#configuration)
   - [Matching details](#matching-details)
   - [Backwards compatibility](#backwards-compatibility)
4. [Rationale](#rationale)
5. [Consequences](#consequences)
6. [Alternatives Considered](#alternatives-considered)
7. [Notes](#notes)
8. [References](#references)

## Context

A health event names a device with several entities. A GPU fault names the PCI address (`PCI`) and the GPU UUID (`GPU_UUID`), and faults from gpu-health-monitor also name the GPU index (`GPU`). These entities do not all change together:

- **A device replacement** keeps the slot, so the GPU index and the PCI address stay the same, but the new GPU has a new UUID.
- **A reboot** can change the GPU index, but the UUID stays with the physical GPU ([#2377](https://github.com/NVIDIA/NVSentinel/pull/2377)).

A healthy event after either change does not name the same entities as the fault. Without special handling, the fault never clears: fault-quarantine keeps the node cordoned, and platform-connectors keeps the node condition true.

Today only GPUs get special handling. Both components clear a fault when a healthy event names the same slot. Only platform-connectors also clears it by the same UUID ([#2377](https://github.com/NVIDIA/NVSentinel/pull/2377)). In fault-quarantine, the UUID clears its own key but the key of the old GPU index stays, so after a reboot that moves the index the node stays cordoned. Their code checks for the `GPU` component class and the `GPU`, `PCI` and `GPU_UUID` entity types by name.

A device of another type gets none of this. After a replacement or a reboot, its fault can stay until an operator clears it by hand.

## Decision

Each entity type in `global.partialRemediationEntityTypes` can declare how its devices are identified, in an optional `identity` block next to the `devices` and `scopedActions` of [ADR-071](071-device-scope-from-configuration.md):

```yaml
global:
  partialRemediationEntityTypes:
    <identity entity type>:
      identity:
        componentClasses: [<component class>, ...]
        slotEntityTypes: [<entity type>, ...]
```

The key is the entity type that stays with the device, such as `GPU_UUID`. `slotEntityTypes` names the slot, such as the GPU index and the PCI address, which a replacement device keeps. `componentClasses` limits slot matching to those classes, so an NVLink fault that names a GPU index still needs an exact match. Both lists are required, and `slotEntityTypes` must not contain the key.

fault-quarantine and platform-connectors read this block instead of the `GPU` component class and the `GPU`, `PCI` and `GPU_UUID` entity types that their code checks for today. A healthy event clears a stored fault when it names the same identity, wherever the device now is, or when it is of a listed component class and names the same slot, whatever the new identity. An entity type without an `identity` block clears only on an exact entity match, as every non-GPU type does today. [Matching details](#matching-details) lists the cases where a fault still does not clear.

This matching depends on one contract that health monitors must keep: for one check, the healthy event names the same entity types as the fault it recovers. Only values may differ: the identity after a replacement, and the slot entities after a reboot. A healthy event with no entities still clears every fault of the check, as today. Today's GPU monitors keep this contract, and a monitor for another device must keep it too. The components react differently when a monitor breaks it, as [Matching details](#matching-details) explains.

The chart default gives the `GPU_UUID` entry `componentClasses: ["GPU"]` and `slotEntityTypes: ["GPU", "PCI"]`. This keeps today's GPU behaviour, except that fault-quarantine now also clears a GPU fault by its UUID after a reboot.

## Implementation

### Configuration

The umbrella validation template checks the `identity` block, and fault-quarantine and platform-connectors check it again when they start, as ADR-071 does for the other components.

### Matching details

Both components keep today's check name and error code matching. In both, an identity match still needs the other entities of the fault, apart from its slot entities, to match. A fault that recorded no slot entities clears only by identity. A fault that recorded both `GPU` and `PCI` needs both to match, so two GPUs that swap indices after a reboot do not clear each other's faults.

**fault-quarantine** stores one key for each entity of the fault and releases the node only when no key is left. A slot match needs the healthy event to name the identity entity type, whatever its value, and every slot entity of the fault. An identity match also removes the slot keys that the fault recorded for that identity when the healthy event names the same slot entity types, whatever their values, so a device that moved after a reboot releases the node. Only a fault with one identity has an unambiguous slot. For a fault that names several identities, an identity match removes only the identity key, and its slot keys clear by slot match or exact match. If a reboot changes those slot values, the slot keys stay and the node stays cordoned until an operator clears them. The slot entities are also kept in the event metadata under the existing `nvsentinel.dgxc.nvidia.com/gpu-recovery-slot` key, as for GPUs today, so they survive compaction of the node annotation. If a monitor breaks the contract in [Decision](#decision) and sends fewer entity types in the healthy event, the keys for the missing types stay and the node stays cordoned. This fails closed.

**platform-connectors** clears a condition message by slot when the message contains every entity of the healthy event apart from the identity. It clears a message by identity when the message names the full identity and every non-slot entity of the healthy event, whatever its slot entities, as it does for GPUs since #2377. It shortens an identity value in a long message only when the message also names a slot entity, so the shortened message can still clear by slot. When even the shortened messages do not fit, platform-connectors cuts the last message at the byte level, which can remove its slot entities. That message then clears only by a healthy event with no entities. A shortened message does not clear by identity, because two devices can share the shortened value, as for GPUs since #2377. After a reboot that moves such a device, its condition stays `True` until a healthy event with no entities clears it. If a monitor breaks the contract, a healthy event with more entity types leaves the condition `True`, and one with fewer entity types clears it. A fault that names several devices is one message, so a healthy event for one of them clears the whole message, as today. The condition can then report the node healthy while another device of that fault is still faulty, and fault-quarantine keeps the node cordoned. Clearing is safe because node conditions do not drive quarantine, drain or remediation. The rule for messages written before they carried the PCI address stays GPU-only, because no other device type has such messages, and a later release removes it.

### Backwards compatibility

Helm merges maps, so a user who sets their own `GPU_UUID` entry keeps the default `identity` block unless they set it to `null`, which turns replaced-GPU recovery off. The configuration reference says so. The node annotation, the condition message format, the protobuf and the store do not change. During an upgrade, an old platform-connectors uses the GPU-only rules and a new one uses the configured rules, which are the same with the default. An old fault-quarantine keeps a node cordoned after a GPU index change, as today, until the new version processes the next healthy event.

## Rationale

- **One list of device types.** ADR-070 and #2418 put the recovery roles in the entity-type map. A second map would list the same types again and could disagree with the first.
- **Configuration, not code.** A platform adds recovery for its device without a code change in the core.
- **Today's behaviour is the default.** The `identity` block generalises the existing GPU code. The only change for GPU faults is the fault-quarantine fix for a moved GPU index.

## Consequences

### Positive

- Faults of any configured device type clear after a replacement or a reboot. [Matching details](#matching-details) lists the exceptions.
- fault-quarantine releases a node after a reboot that moves a GPU index, for a fault that names one GPU, which it does not do today.
- fault-quarantine and platform-connectors no longer name GPU entity types, except for the legacy message rule that will be removed.

### Negative

- A wrong `slotEntityTypes` list can clear a real fault, for example a list with only a GPU index.
- As today, a fault that recorded only a GPU index can be cleared by a different GPU. The GPU index is the rank of the GPU in PCI address order, so when a GPU is missing after a reboot, the next GPU takes its index. GPU monitors send the PCI address whenever they can read it, and a fault that also recorded the PCI address does not clear this way.
- platform-connectors starts to read the map, so its configuration grows.
- A fault that names several identities keeps its slot keys after a reboot that changes their values, so fault-quarantine keeps the node cordoned until an operator clears it.

### Mitigations

- The configuration reference explains that `slotEntityTypes` should include a type that names a physical position, such as a PCI address, and that a monitor should send it with every event. The guide for writing a health monitor states the entity contract from [Decision](#decision).

## Alternatives Considered

### A separate Helm value for recovery

For example, `global.deviceRecovery` keyed by entity type.

**Rejected** because: it lists the device types a second time, and the two maps can disagree. ADR-070 and #2418 already place the recovery roles in the entity-type map.

### A field in `HealthEvent` that names the replaced device

The monitor would say which earlier device a healthy event replaces.

**Rejected** because: it needs a protobuf change and a change in every monitor. A monitor does not know which faults are stored, and after a replacement it cannot see the old device.

### Identity match only

Clear a fault only when the healthy event names the same identity.

**Rejected** because: a replaced GPU never clears its fault. This regresses the current behaviour.

### Keep the GPU code and add a hook for vendor plugins

**Rejected** because: the matching runs inside fault-quarantine and platform-connectors, which are core components. A hook would put plugin code in their hot path, and ADR-070 asks for configuration instead.

## Notes

### Non-goals

- Recovery for a device that changes both its identity and any of its slot entities at once. No healthy event can be linked to the old fault, so an operator clears it.
- A change to how health monitors name entities.
- Renaming the metadata key.

## References

- [ADR-070: Vendor-neutral core and vendor plugins](070-vendor-neutral-core.md)
- [ADR-071: Device scope for partial drains and scoped remediation](071-device-scope-from-configuration.md)
- [#2377: clear GPU faults by UUID after an index change](https://github.com/NVIDIA/NVSentinel/pull/2377)
- [#1969: clear GPU conditions written before PCI tokens existed](https://github.com/NVIDIA/NVSentinel/pull/1969)
- [#2418: device-neutral recovery after a reboot or a device replacement](https://github.com/NVIDIA/NVSentinel/issues/2418)
