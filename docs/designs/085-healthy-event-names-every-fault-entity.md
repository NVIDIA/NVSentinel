# ADR-085: Fault Quarantine — A Healthy Event Clears a Fault When It Names Every Entity of the Fault

Status: Proposed (tracking issue [#2698](https://github.com/NVIDIA/NVSentinel/issues/2698)). Supersedes in part [ADR-079](079-device-neutral-recovery.md): the rule that fault-quarantine uses to match a healthy event to a fault.

## Decision

In database mode, a healthy event with entities clears a stored fault when it names every entity of that fault. Extra entities in the event do not matter. fault-quarantine applies the rule live and in the cold-start replay. A healthy event with no entities still clears every fault of its check.

This is the rule of Kubernetes mode ([ADR-067](067-nodehealth-remediation-without-a-database.md), `clears()` in `store-client/pkg/datastore/providers/kubernetes/fault.go`), so both modes give the same result for the same events. The rule is plain set logic. fault-quarantine knows no entity types, component classes or vendors, and the configuration does not change.

| Fault entities | Healthy event entities | ADR-079 | ADR-085 |
|---|---|---|---|
| `PCI:p, GPU_UUID:A` | `PCI:p, GPU_UUID:A, GPC:0, TPC:1, SM:0` (XID 154 after XID 13) | stays | clears |
| `GPU:0` | `GPU:0, PCI:p, GPU_UUID:A` (monitor restart) | stays | clears |
| `PCI:p` (XID 163) | `PCI:p, GPU_UUID:A` (XID 162 cancels 163) | stays | clears |
| `NIC:mlx5_1` (cut down before #2607) | `NIC:mlx5_1, NICPort:1` | stays | clears |
| `GPU:0, PCI:p, GPU_UUID:A` | `GPU:0, PCI:q, GPU_UUID:B` (another GPU at index 0) | stays | stays |
| `GPU:0, PCI:p, GPU_UUID:A` | `PCI:p, GPU_UUID:A` (fewer entities) | partly clears | stays |
| `GPU:0, GPU:1` | `GPU:0` | clears `GPU:0` | stays |

## Context

ADR-079 clears a fault only when every entity of the healthy event belongs to the fault. Monitors send healthy events with extra entities in normal operation, as the first four rows show, and the node then stays cordoned until a reboot or a manual uncordon ([#2698](https://github.com/NVIDIA/NVSentinel/issues/2698)).

## Implementation

- `entityMatches` (`healthEventsAnnotation`) matches a stored key when the healthy event names the key's entity and every entity of its fault (`faultEntitiesOf`).
- The cold-start replay (`coldstart/supersession.go`) uses the same rule, so a restart gives the same result as live matching.
- fault-quarantine does not apply the `detailEntities` metadata key, as before.

## Rationale

- **The fix of ADR-079 still holds.** A healthy event for another GPU at the same index, PCI address or UUID names another value for one of the fault's entities, so it does not clear the fault.
- **One rule in both modes**, with no device knowledge in the core.

## Consequences

### Positive

- The first four rows release the node again, as before #2607.
- XID 154 back to None clears an XID 74 fault on the same GPU when the same pod saw the XID 74, as #1997 intended.

### Negative

- When nic-health-monitor cannot read a card's PCI address, a card fault is `{NIC:mlx5_0}`, and a port healthy event `{NIC:mlx5_0, NICPort:1}` clears it while the anomaly remains.
- A fault that names several devices clears only when one healthy event names all of them. No current monitor sends one.
- A healthy event with fewer entities than the fault still does not clear it, for example an XID 154 recovery after a pod restart against an XID 74 fault with NVLINK and REG entities.
- platform-connectors still clears node condition messages by the ADR-079 rule, so a message can stay after the node is released.

### Mitigations

- nic-health-monitor gives card faults an entity that a port event cannot name, in a separate change that ships first.
- A monitor that needs a smaller recovery to clear a fault keeps the entities it published for each fault across restarts.

## Alternatives Considered

- **Keep the ADR-079 rule:** rejected, nodes stay cordoned in normal operation.
- **Remove every key a healthy event names (before #2607):** rejected, a recovery for another device at the same index releases a faulty one.
- **Also apply `detailEntities`, as Kubernetes mode does:** rejected for now, it lets a smaller healthy event clear a fault, a larger change.

## References

- [ADR-079](079-device-neutral-recovery.md), superseded in part: the fault-quarantine recovery matching rule.
- [ADR-067](067-nodehealth-remediation-without-a-database.md), whose rule database mode now follows.
