# ADR-085: Fault Quarantine — A Healthy Event Clears a Fault When It Names Every Entity of the Fault

Status: Proposed (tracking issue [#2698](https://github.com/NVIDIA/NVSentinel/issues/2698)). Supersedes in part [ADR-079](079-device-neutral-recovery.md): the rules that fault-quarantine and the node-condition sink of platform-connectors use to match a healthy event to a fault.

## Context

ADR-079 clears a fault only when every entity of the healthy event belongs to the fault. Monitors send extra entities in normal operation (the first four rows of the table in [Decision](#decision)), and the node stays cordoned until a reboot or manual uncordon ([#2698](https://github.com/NVIDIA/NVSentinel/issues/2698)).

## Decision

In database mode, a healthy event with entities clears a stored fault when it names every identity entity of that fault: its entities, except the types that the fault lists in its `detailEntities` metadata. Extra entities in the event do not matter. fault-quarantine applies the rule live and in the cold-start replay. In both datastore modes, platform-connectors applies it to node-condition messages: a healthy event removes a message when it names every identity entity in the message, within the existing error-code scoping ([#2779](https://github.com/NVIDIA/NVSentinel/issues/2779)). A healthy event with no entities still clears every fault of its check (with its error codes, if it has any) and the whole node condition.

This is the same set rule as Kubernetes mode ([ADR-067](067-nodehealth-remediation-without-a-database.md), `clears()` in `store-client/pkg/datastore/providers/kubernetes/fault.go`), and all modes leave out detail entities. Kubernetes mode still keeps at most eight identity entities of a fault, and also leaves out the types that a healthy event lists in `detailEntities` (health-events-analyzer can copy them to an operator recovery). fault-quarantine knows no entity types, component classes or vendors, and the configuration does not change.

| Fault entities | Healthy event entities | ADR-079 | ADR-085 |
|---|---|---|---|
| `PCI:p, GPU_UUID:A` | `PCI:p, GPU_UUID:A, GPC:0, TPC:1, SM:0` (XID 154 after XID 13) | stays | clears |
| `GPU:0` | `GPU:0, PCI:p, GPU_UUID:A` (monitor restart) | stays | clears |
| `PCI:p` (XID 163) | `PCI:p, GPU_UUID:A` (XID 162 cancels 163) | stays | clears |
| `NIC:mlx5_1` (cut down before #2607) | `NIC:mlx5_1, NICPort:1` | stays | clears |
| `PCI:p, GPU_UUID:A, GPC:0, TPC:1, SM:0`, detail `GPC,TPC,SM` (XID 13) | `PCI:p, GPU_UUID:A` (GPU reset) | partly clears | clears |
| `GPU:0, PCI:p, GPU_UUID:A` | `GPU:0, PCI:q, GPU_UUID:B` (another GPU at index 0) | stays | stays |
| `GPU:0, PCI:p, GPU_UUID:A` | `PCI:p, GPU_UUID:A` (fewer entities) | partly clears | stays |
| `GPU:0, GPU:1` | `GPU:0` | clears `GPU:0` | stays |

## Implementation

- `entityMatches` (`healthEventsAnnotation`) matches a stored key when the healthy event names every identity entity of its fault (`faultEntitiesOf` without the detail types), and names the key's entity unless it is a detail entity. Detail keys clear with their fault.
- The condition message writes detail entities as `TYPE=VALUE` (`GPC=0`). `entitiesMatchMessage` (platform-connectors) skips them and matches the rest of the identity kept in the message text, including shortened tokens such as `GPU_UUID:GPU-8614...`. A repeat with `detailEntities` replaces an entry written earlier as `GPC:0`; one that never repeats still needs it named. Kubernetes Events keep `TYPE:VALUE`. An entry cut at the length limit keeps the earlier rule. A message with no entities is not removed by a healthy event with entities.
- A repeat with `detailEntities` refreshes a fault that an older monitor stored without them. Known limitation: if the repeat and its recovery both arrive during a fault-quarantine restart, cold start skips the repeat and the node stays cordoned.
- The deduplication stage of platform-connectors forgets an unhealthy entry by the same rule (`model.NamesIdentity`), and when the healthy event has error codes, only an entry with one of them. A repeat after the recovery is then not suppressed.
- The cold-start replay uses the same rule. Known limitation: after a restart, a stored multi-device fault that per-device faults replaced can stay until its own recovery; no current monitor publishes one.
- Before gpu-health-monitor sends a held recovery for a GPU index (ADR-079), it publishes that index's active `GPU:0` fault again with the GPU's PCI address and UUID, first in the same batch and with `RESTART_VM`; otherwise the recovery would clear it. Without a held recovery it does not publish again; the republish for another GPU at the same index is unchanged.

## Rationale

- **The fix of ADR-079 still holds.** A healthy event for another GPU at the same index, PCI address or UUID names another value for one of the fault's entities, so it does not clear the fault.
- **The same set rule in all modes**, with no device knowledge in the core.

## Consequences

### Positive

- The first four rows release the node again, as before #2607.
- XID 154 back to None clears an XID 74 fault on the same GPU if the same pod saw it, as #1997 intended.

### Negative

- A fault that names several devices clears only when one healthy event names all of them; no current monitor sends one.
- A healthy event with fewer identity entities than the fault still does not clear it, such as an XID 154 recovery after a pod restart against an XID 74 fault.
- Known limitation: like the existing republish for another GPU at the same index, the republished fault can add drain or remediation work.

### Mitigations

- nic-health-monitor gives card faults a card key that a port event cannot name, a PCI address or `pci-unknown/<device>` ([#2778](https://github.com/NVIDIA/NVSentinel/pull/2778)). Known limitation: a card fault stored as `{NIC:mlx5_0}` before #2778 can still be cleared by a port recovery until the upgraded monitor publishes the card again.
- A monitor that needs a smaller recovery to clear a fault keeps its published entities across restarts.

## Alternatives Considered

### Keep the ADR-079 rule

**Rejected** because: nodes stay cordoned.

### Remove every key a healthy event names (before #2607)

**Rejected** because: a recovery for another device at the same index releases a faulty one.

### Ignore `detailEntities` in database mode

**Rejected** because: the recovery after a GPU reset never clears an XID 13 fault, and the modes disagree.

## Notes

- fault-quarantine cannot tell that `GPU:0` fault from the monitor-restart row; the monitor handles it.

## References

- [ADR-079](079-device-neutral-recovery.md), superseded in part: the fault-quarantine recovery matching rule.
- [ADR-067](067-nodehealth-remediation-without-a-database.md), whose set rule database mode now follows.
