# ADR-075: Cleanup of stale NVSentinel node conditions

Status: Proposed

## Context

NVSentinel health monitors report each check as a node condition, such as `InfiniBandStateCheck`. When a fault is fatal, fault-quarantine also tracks it in the node's quarantine annotation and cordons the node. Both are cleared later by a **healthy event** from the monitor that owns the check.

[Issue #1673](https://github.com/NVIDIA/NVSentinel/issues/1673) reports conditions that stay on nodes after an upgrade or a configuration change. The cause is an **inactive check**, one that no monitor will report on again:

- **Retired:** a release removes or renames the check.
- **Disabled:** configuration turns the check off, for example the `enabledChecks` list of syslog-health-monitor or nic-health-monitor.

No healthy event ever arrives for an inactive check, so its condition stays forever. If it had a tracked fault, the node also stays quarantined and cordoned.

Today the only tool is the [cleanup hook](../../distros/kubernetes/nvsentinel/templates/node-condition-cleanup-hook.yaml). It deletes listed conditions but not the fault or the cordon, so a node can stay cordoned with nothing left that explains why.

## Decision

**The monitor that owns a check clears it when the check becomes inactive.** At start, each node-local monitor publishes one healthy *clear event* for each of its inactive checks, retired or disabled. The existing pipeline then clears the fault and the quarantine, and the platform connector removes the condition.

Retired and disabled checks are treated the same. An operator who disables a check has decided not to act on it, so its old faults should not keep a node cordoned. To isolate a node for that check again, the operator re-enables it.

Why this design:

- **Clear ownership.** The component that created the state removes it.
- **No new authority.** Monitors already publish healthy events for their own node. No Job, cross-node rights or new Kubernetes permission is needed.
- **Normal recovery path.** Fault-quarantine already clears all tracked entities of a check on a healthy event without entities, and releases the quarantine under its usual rules.
- **No operator steps.** Upgrading, or changing `enabledChecks`, is enough.
- **Fails safe.** An unverified event is rejected, and the stale state stays visible, as today.

## Design

### Flow

```mermaid
flowchart TD
    A[Monitor starts on a node] --> B{Inactive checks?<br/>retired, or produced by<br/>no enabled check}
    B -- no --> Z[Normal operation]
    B -- yes --> C[Publish one clear event<br/>per inactive check identity]
    C --> D[Platform connector]
    D --> E{Publisher verified?<br/>node name and node UID in the token,<br/>check in the agent's catalog}
    E -- no --> R[Reject and count.<br/>Stale state stays visible]
    E -- yes --> F[Stamp node-uid from the token]
    F --> G{Override rules changed<br/>the event?}
    G -- yes --> R
    G -- no --> H
    G -- no --> K
    subgraph FQ [Fault-quarantine]
        H[Remove the check's tracked faults.<br/>If none remain, release under<br/>the normal rules, in the same write]
    end
    subgraph CW [Condition writer]
        K{Condition exists and its Reason<br/>is IsHealthy or IsNotHealthy?}
        K -- no --> N0[Leave it unchanged]
        K -- yes --> L{Fault for this check<br/>still tracked?}
        L -- no --> M[Remove the condition]
        L -- yes --> N[Set it to False.<br/>The next start removes it]
    end
```

The two consumers run independently. If the condition writer still sees the fault tracked, it sets the condition to `False`, and the next start removes it. Repeating the event is harmless.

### Clear event

Fault-quarantine matches a fault by agent, component class, check name, node and event version. So the monitor publishes one event per full identity it may have used, with:

- `isHealthy=true`, `isFatal=false`, action `NONE`, processing strategy `EXECUTE_REMEDIATION`;
- no entities and no error codes, so it matches every tracked fault of that identity;
- the metadata key `nvsentinel.nvidia.com/inactive-check: "true"`.

Fault-quarantine applies its normal recovery filter to the event.

### Code changes

| Component | Where | Change |
|---|---|---|
| Check catalog | new package under `commons/pkg` | Per agent: every check identity it publishes today, plus retired ones with the release that retired them. Go monitors and the connector import it; the Python GPU monitor gets a generated copy. Retired entries stay for the supported skipped-release window. |
| Monitors | GPU, syslog and NIC monitors; `commons/pkg/healthpub` and the GPU monitor's Python publisher | At start, compute inactive identities from what actually runs (the check list plus its filters, feature flags and watch masks), and publish a clear event for an identity only if no enabled check produces it. A re-enabled check reports faults that are still present, including ones suppressed by persisted state such as the NIC counter latches. |
| Connector auth | `platform-connectors/pkg/auth/nodebinding.go`, `commons/pkg/grpcauth` | For a clear event, require a bound pod token with a node name and a non-empty `NodeUID`, the node name equal to the event's node, the service account the chart deploys for that agent, and the full identity in that agent's catalog. Overwrite `nvsentinel.nvidia.com/node-uid` with the token's `NodeUID`. Otherwise reject, even where ordinary events are admitted without verification. |
| Connector overrides | `platform-connectors/pkg/transformers/overrides` | If a rule changes the health, fatality, action or processing strategy of a clear event, drop it before fan-out and count it. |
| Condition writer | `platform-connectors/pkg/connectors/kubernetes/process_node_events.go` (`processNodeCondition`) | For a clear event: never create a condition; leave a condition whose Reason is not exactly `<Check>IsHealthy` or `<Check>IsNotHealthy` unchanged. Read the quarantine annotation fresh (legacy format included); on a read or parse error, change nothing. Remove the condition if no fault is tracked, otherwise set it to `False`. One JSON patch tests `metadata.uid`, the annotation and the conditions; on conflict, recompute. |
| Fault-quarantine | `fault-quarantine/pkg/reconciler/reconciler.go` | For an event with `node-uid`, the annotation update and release are one JSON patch whose first operation tests `/metadata/uid`. On a mismatch, change nothing, count it, and acknowledge the event. |
| Chart | `distros/kubernetes/nvsentinel` | Render the service-account-to-agent mapping. Deprecate the cleanup hook. |

Events without `node-uid` keep their current behavior.

### Safety rules

1. **Only the owner's checks.** The connector accepts a clear event only for a full identity in the publishing agent's catalog.
2. **Only the right Node.** The node UID comes from the publisher's token, and every write tests it, so a Node replaced under the same name is never changed.
3. **A condition is never removed while its fault is tracked,** and a condition another writer owns is never changed.
4. **Overrides cannot quietly cancel a clear event.**
5. **Fail closed.** A missing identity, a mismatch or an unverified write leaves the state as it is, and is counted.

### Renamed checks

A rename retires `OldCheck`. To avoid uncordoning a broken node before `NewCheck` reports the same fault, the monitor clears `OldCheck` only after `NewCheck` has completed its first full evaluation on that node and published any fault it found. Log-based checks, such as the syslog checks, cannot see faults logged before they started, so they are not renamed.

## Rollout

1. **Consumers first.** Release the condition writer, fault-quarantine and connector changes in both connector topologies ([ADR-052](052-deployment-platform-connector.md)). Monitors publish clear events only once every consumer in both topologies enforces the UID fence: the chart turns them on one release after the consumer changes, and, on a skipped-release upgrade, only after the consumers' rollout completes.
2. **Known limitation.** A fault that the old monitor sent just before it stopped can reach storage after the clear event. The node then stays cordoned until the monitor's next start. This errs toward isolation, as today. Syslog and NIC monitors do not start with an empty check list, so removing every check of one does not clear them.
3. **Hook deprecation.** The hook stays for one release, disabled by default and warned about when enabled, then is removed; its value keys stay as ignored aliases. It cannot conflict with clear events, because a deleted condition is never recreated.
4. **Requirement.** Tokens must carry a node name and node UID (Kubernetes 1.30 or later; see [Platform Connectors](../platform-connectors.md)); otherwise clear events are rejected.

## Tests

- End to end on MongoDB and PostgreSQL, in both connector topologies: for a retired check and for a disabled check, the fault, cordon and condition are cleared, and other faults keep the node cordoned.
- Re-enabling a disabled check reports a fault that is still present, including one held by persisted state.
- A shared identity, such as NVLink faults reported by two watches, is not cleared while one producer is enabled.
- The condition writer runs first: the condition goes to `False`, and the next start removes it.
- Rejections: no node claim, empty node UID, node name mismatch, wrong service account, a check outside the agent's catalog, and an override that changes the event.
- The condition writer leaves another Reason unchanged, changes nothing on a malformed annotation, and recomputes after a concurrent write.
- Renames after a skipped-release upgrade: when `NewCheck` finds the fault, the node stays cordoned.
- Node replacement, late faults from the old monitor, and idempotence.

## Alternatives considered

- **Cleanup Job run by the chart.** Rejected for now: it needs cross-node publishing rights the connector cannot yet restrict, and operator steps for each run. A follow-up can add it for removed monitors and cluster-scoped publishers.
- **Keep the cleanup hook.** Rejected: it deletes conditions without clearing the fault or the cordon.
- **Clear only retired checks, and keep disabled faults.** Rejected after review: disabling a check means the operator does not want to act on it, and keeping its faults leaves nodes cordoned with no way to clear them short of manual edits.
- **Connector cleanup at start, or deletion by age.** Rejected: fleet-wide work on every restart, or recovery inferred from silence.

## Follow-up work

- **Faults reclassified by an override rule** ([#2520](https://github.com/NVIDIA/NVSentinel/issues/2520)). A new rule treats a recorded fault of an active check as healthy. This needs the stored events, so it needs its own design; it can reuse this ADR's clear event and UID precondition.
- **Removed monitors and cluster-scoped publishers,** through the deferred Job, if needed.

## References

- [Issue #1673](https://github.com/NVIDIA/NVSentinel/issues/1673)
- [ADR-003: Rule-Based Node Quarantine](003-rule-based-node-quarantine.md)
- [ADR-052: Deployment Platform Connector](052-deployment-platform-connector.md)
- [ADR-062: Release Quarantine Actions Only at Session End (proposed)](062-fault-quarantine-release-at-session-end.md)
