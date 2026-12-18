# ADR-085: Fault Quarantine — A Healthy Event Clears a Fault When It Names Every Entity of the Fault

Status: Proposed (tracking issue [#2698](https://github.com/NVIDIA/NVSentinel/issues/2698)). Supersedes in part [ADR-079](079-device-neutral-recovery.md): the rules that fault-quarantine and the node-condition sink of platform-connectors use to match a healthy event to a fault.

## Context

ADR-079 clears a fault only when every entity of the healthy event belongs to the fault. Monitors send extra entities in normal operation (the first four rows of the table in [Decision](#decision)), and the node stays cordoned until a reboot or manual uncordon ([#2698](https://github.com/NVIDIA/NVSentinel/issues/2698)).

## Decision

In database mode, a healthy event with entities clears a stored fault when it names every entity of that fault. Extra entities in the event do not matter. fault-quarantine applies the rule live and in the cold-start replay. In both datastore modes, platform-connectors applies it to node-condition messages: a healthy event removes a message when it names every entity in the message, within the existing error-code scoping ([#2779](https://github.com/NVIDIA/NVSentinel/issues/2779)). A healthy event with no entities still clears every fault of its check in the datastore; when it supplies error codes, the datastore fault matchers clear only faults with those codes, while the node-condition sink clears the whole condition.

This is the same set rule as Kubernetes mode ([ADR-067](067-nodehealth-remediation-without-a-database.md), `clears()` in `store-client/pkg/datastore/providers/kubernetes/fault.go`). The modes still differ in detail: Kubernetes mode also applies `detailEntities` and keeps at most eight identity entities of a fault. fault-quarantine knows no entity types, component classes or vendors, and the configuration does not change.

| Fault entities | Healthy event entities | ADR-079 | ADR-085 |
|---|---|---|---|
| `PCI:p, GPU_UUID:A` | `PCI:p, GPU_UUID:A, GPC:0, TPC:1, SM:0` (XID 154 after XID 13) | stays | clears |
| `GPU:0` | `GPU:0, PCI:p, GPU_UUID:A` (monitor restart) | stays | clears |
| `PCI:p` (XID 163) | `PCI:p, GPU_UUID:A` (XID 162 cancels 163) | stays | clears |
| `NIC:mlx5_1` (cut down before #2607) | `NIC:mlx5_1, NICPort:1` | stays | clears |
| `GPU:0, PCI:p, GPU_UUID:A` | `GPU:0, PCI:q, GPU_UUID:B` (another GPU at index 0) | stays | stays |
| `GPU:0, PCI:p, GPU_UUID:A` | `PCI:p, GPU_UUID:A` (fewer entities) | partly clears | stays |
| `GPU:0, GPU:1` | `GPU:0` | clears `GPU:0` | stays |

## Implementation

- `entityMatches` (`healthEventsAnnotation`) matches a stored key when the healthy event names the key's entity and every entity of its fault (`faultEntitiesOf`).
- `entitiesMatchMessage` (platform-connectors) matches the identity kept in the message text, including shortened tokens such as `GPU_UUID:GPU-8614...`. An entry cut at the message length limit, which has lost its Recommended Action and possibly entities, keeps the earlier rule: it must contain every entity of the healthy event. A message with no entities is not removed by a healthy event with entities.
- The cold-start replay uses the same rule. Known limitation: cold start does not re-derive how per-device faults replaced a stored multi-device fault, so after a restart such a fault can stay until its own recovery; no current monitor publishes multi-device faults.
- Before gpu-health-monitor sends a held recovery for a GPU index (ADR-079), it publishes that index's active fault again with the GPU's PCI address and UUID if the fault was published as `GPU:0` before they were known; under this rule, the recovery would clear it. The new event goes first in the same batch and keeps `RESTART_VM`. When it only learns the PCI address and UUID of the same GPU, with no held recovery, it does not publish the fault again; the existing republish for another GPU at the same index is unchanged.

## Rationale

- **The fix of ADR-079 still holds.** A healthy event for another GPU at the same index, PCI address or UUID names another value for one of the fault's entities, so it does not clear the fault.
- **The same set rule in both modes**, with no device knowledge in the core.

## Consequences

### Positive

- The first four rows release the node again, as before #2607.
- XID 154 back to None clears an XID 74 fault on the same GPU if the same pod saw it, as #1997 intended.

### Negative

- When nic-health-monitor cannot read a card's PCI address, a card fault is `{NIC:mlx5_0}`, and a port healthy event `{NIC:mlx5_0, NICPort:1}` clears it while the anomaly remains.
- A fault that names several devices clears only when one healthy event names all of them; no current monitor sends one.
- A healthy event with fewer entities than the fault still does not clear it, such as an XID 154 recovery after a pod restart against an XID 74 fault.
- Known limitation: like the existing republish for another GPU at the same index, that event can add drain or remediation work for the new GPU's fault.

### Mitigations

- nic-health-monitor gives card faults an entity that a port event cannot name, in a separate change that ships first.
- A monitor that needs a smaller recovery to clear a fault keeps its published entities across restarts.

## Alternatives Considered

### Keep the ADR-079 rule

**Rejected** because: nodes stay cordoned.

### Remove every key a healthy event names (before #2607)

**Rejected** because: a recovery for another device at the same index releases a faulty one.

### Also apply `detailEntities`

**Rejected** because: it lets a smaller healthy event clear a fault.

## Notes

- fault-quarantine cannot tell that `GPU:0` fault from the monitor-restart row, so the monitor handles it.

## References

- [ADR-079](079-device-neutral-recovery.md), superseded in part: the fault-quarantine recovery matching rule.
- [ADR-067](067-nodehealth-remediation-without-a-database.md), whose set rule database mode now follows.
