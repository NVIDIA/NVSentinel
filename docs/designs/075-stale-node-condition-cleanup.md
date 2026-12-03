# ADR-075: Cleanup of stale NVSentinel node conditions

Status: Proposed

## Context

NVSentinel health monitors report each check as a node condition, such as `InfiniBandStateCheck`. When a fault is fatal, fault-quarantine also tracks it in the node's quarantine annotation and cordons the node. Both are cleared later by a **healthy event** from the monitor that owns the check.

[Issue #1673](https://github.com/NVIDIA/NVSentinel/issues/1673) reports conditions that stay on nodes after an upgrade or a configuration change. The common cause is a **retired check**: a release removes or renames a check, so no monitor sends its healthy event again. Its condition stays forever. If it had a tracked fault, the node also stays quarantined and cordoned.

Today the only tool is the [cleanup hook](../../distros/kubernetes/nvsentinel/templates/node-condition-cleanup-hook.yaml), which deletes the conditions listed in `nodeConditionCleanup.deprecatedConditions`. It does not check who owns a condition, and it does not touch the quarantine annotation or the cordon. So a node can lose the condition but stay cordoned, with nothing left that explains why.

### Retired and disabled checks

The design treats these two cases differently on purpose:

| | Retired check | Disabled check |
|---|---|---|
| What it is | The check is removed from NVSentinel, or renamed. No release publishes it. | The check still exists, but configuration turns it off on some nodes, for example the nic-health-monitor `enabledChecks` list. |
| Can its fault come back? | No. Nothing will ever report it again. | Yes. Turning monitoring off does not repair the hardware it watched. |
| Safe to clear automatically? | **Yes.** The fault identity no longer exists, and maintainers review that its isolation is no longer needed when they retire it. | **No.** Clearing could uncordon a node whose hardware is still broken. |

So this ADR clears **retired** checks automatically, and never clears **disabled** checks. A disabled fault is cleared the normal way, when the check is turned back on and reports healthy, or by an operator after repairing the node.

## Decision

**The monitor that owns a check retires it.** Each node-local health monitor keeps the list of checks it retired. At start, it publishes one healthy *retirement event* for each of them. The existing pipeline then clears the fault and the quarantine, and the platform connector removes the condition.

Why this design:

- **Clear ownership.** The component that created the condition and the fault also removes them. There is no separate job acting for every monitor.
- **No new authority.** Monitors already publish healthy events for their own node. Nothing needs cross-node publishing rights or a new Kubernetes permission.
- **Uses the normal recovery path.** Fault-quarantine already clears all tracked entities of a check on a healthy event without entities, and releases the quarantine under its usual rules ([ADR-062](062-fault-quarantine-release-at-session-end.md)). Audit records and metrics come for free.
- **No operator steps.** Upgrading to a release that retires a check is enough.
- **It fails safe.** An event that cannot be verified is rejected, and the stale state stays visible, as it is today.

The cleanup hook is deprecated and later removed (see [Rollout](#rollout)).

## Design

### Flow

```mermaid
flowchart TD
    A[Monitor starts on a node] --> B{Retired checks<br/>in its list?}
    B -- no --> Z[Normal operation]
    B -- yes --> C[Publish one retirement event per check:<br/>healthy, no entities, action NONE,<br/>metadata retired-check=true]
    C --> D[Platform connector]
    D --> E{Publisher verified?<br/>node claim matches the event's node<br/>and the service account owns the agent}
    E -- no --> R[Reject and count.<br/>Stale state stays visible]
    E -- yes --> F[Stamp node-uid from the<br/>publisher's bound token]
    F --> G{Override rules changed<br/>the healthy meaning?}
    G -- yes --> R
    G -- no --> H[Fault-quarantine]
    G -- no --> K[Condition writer]
    H --> I[Remove the check's tracked faults.<br/>Release the quarantine if none remain.<br/>Writes require the same node UID]
    K --> L{Fault for this check<br/>still tracked?}
    L -- no --> M[Remove the condition]
    L -- yes --> N[Set the condition to False.<br/>The next start removes it]
```

```mermaid
sequenceDiagram
    participant Mon as Health monitor
    participant PC as Platform connector
    participant FQ as Fault-quarantine
    participant Node as Node object
    Mon->>PC: Retirement event for OldCheck (node X)
    PC->>PC: Verify identity, stamp node UID, check overrides
    PC->>FQ: Event via the datastore change stream
    FQ->>Node: Patch annotation (test metadata.uid), remove OldCheck faults
    FQ->>Node: Uncordon if no faults remain
    PC->>Node: Patch conditions (test metadata.uid), remove OldCheck
```

Fault-quarantine and the condition writer process the event independently. If the condition writer runs first and still sees the fault tracked, it sets the condition to `False` instead of removing it. The monitor publishes the retirement event again at its next start, and the condition is removed then. Repeating the event is harmless: fault-quarantine skips a healthy event with no tracked fault, and a missing condition is not recreated.

### Code changes

| Component | Where | Change |
|---|---|---|
| Shared publisher | `commons/pkg/healthpub` | New helper that publishes one retirement event per retired check, with the metadata key `nvsentinel.nvidia.com/retired-check: "true"`. |
| Node-local monitors | GPU, syslog and NIC monitors (for example `health-monitors/nic-health-monitor/pkg/checks/types.go`) | Keep a list of retired check names, each with the release that retired it. Call the helper at start. Keep entries for the supported skipped-release upgrade window. |
| Platform connector, authentication | `platform-connectors/pkg/auth/nodebinding.go`, `commons/pkg/grpcauth` | For a retirement event: require a node claim in the publisher's bound token, require its node name to equal the event's node, and require the service account to be the one the chart deploys for the event's agent. Set `nvsentinel.nvidia.com/node-uid` from the token's `NodeUID`. Reject the event otherwise. |
| Platform connector, overrides | override transformer | If a rule changes `isHealthy`, `isFatal`, `recommendedAction` or `processingStrategy` of a retirement event, drop the event and count it. A rule that sets the same values is allowed. |
| Condition writer | `platform-connectors/pkg/connectors/kubernetes/process_node_events.go` (`processNodeCondition`) | For a retirement event: never create a condition. Remove the condition only if its Reason is `<Check>IsHealthy` or `<Check>IsNotHealthy` and the quarantine annotation no longer tracks a fault for that check; otherwise set it to `False`. The patch tests `metadata.uid`. |
| Fault-quarantine | `fault-quarantine/pkg/reconciler/reconciler.go` | For an event that carries `node-uid`, make that UID an atomic precondition of the annotation update and the quarantine release: a JSON patch whose first operation tests `/metadata/uid`. On a mismatch, leave the Node unchanged, count it, and acknowledge the event. |
| Chart | `distros/kubernetes/nvsentinel` | Render the service-account-to-agent mapping that the connector uses for the ownership check. Deprecate the cleanup hook. |

Events without the `node-uid` key, which is every event today, keep their current behavior.

### Safety rules

1. **Only owned checks.** A monitor retires only checks of its own agent, and the connector enforces this.
2. **Only the right Node.** The node UID comes from the publisher's token, not from a later read of the Node. Every write requires that UID, so a Node that is replaced under the same name is never changed by an event meant for the old one.
3. **A condition is never removed while its fault is tracked.** The cordon and the condition stay consistent.
4. **Disabled checks are never cleared.** Retirement applies only to checks that are removed from NVSentinel.
5. **Overrides cannot quietly cancel a retirement.** An altered retirement event is dropped and reported.
6. **Fail closed.** No node claim, an identity mismatch or an unverified write leaves the state as it is and counts it.

### Renamed checks

A rename from `OldCheck` to `NewCheck` is a retirement of `OldCheck`. Ship `NewCheck` first. Add `OldCheck` to the retired list only in a later release, after every node runs the new monitor. A monitor publishes its current faults when it starts, so a fault that still exists is already tracked under `NewCheck`, and retiring `OldCheck` removes only the old identity.

## Rollout

1. **Consumers first.** Release the condition-writer and fault-quarantine changes, including the UID precondition, before any monitor publishes retirement events. An older connector treats a retirement event as an ordinary healthy event: it clears the fault but leaves the condition at `False`.
2. **Monitors next.** A monitor's retired list takes effect in the release that ships it. DaemonSet rolling updates stop the old monitor pod on a node before the new pod starts, so the old pod cannot report a retired check after its retirement event.
3. **Hook deprecation.** For one release, the cleanup hook stays available, disabled by default, and the chart warns when it is enabled. The release after removes it. Its value keys remain as deprecated, ignored aliases so existing values files still render.
4. **Requirements.** Tokens must carry a node claim (Kubernetes 1.30 or later with pod node info; see [Platform Connectors](../platform-connectors.md)). Without one, the connector rejects retirement events, and the stale state stays visible, as it is today.

## Tests

- Retirement end to end through gRPC, storage, fault-quarantine and the condition writer, on MongoDB and PostgreSQL, in both connector topologies: the fault, the cordon and the condition are cleared, and other faults keep the node cordoned.
- The condition writer runs before fault-quarantine: the condition goes to `False`, and the next retirement event removes it.
- Rejections: no node claim, a node name mismatch, a wrong service account, and an override that changes the event.
- Node replacement: before the connector accepts the event, and between a consumer's read and its write. The replacement Node stays unchanged.
- Idempotence: repeated retirement events change nothing once the state is clean, and never recreate a condition.
- Kubelet, node-problem-detector, active checks and disabled checks are never touched.

## Alternatives considered

### Cleanup Job run by the chart

A Job that publishes recovery events for a reviewed list of retired checks on every node. **Deferred.** It needs cross-node publishing rights, which the connector cannot yet limit to the reviewed checks and nodes. It also needs stable Job naming for Helm, Argo CD and Flux, plus operator steps for every run. Its extra coverage is rare: a monitor that is removed entirely, or a cluster-scoped publisher such as the CSP or Kubernetes object monitor. If those cases need automation, a follow-up ADR can add the Job with a connector policy that restricts what it may publish.

### Keep the cleanup hook

**Rejected.** It deletes conditions without checking ownership, and leaves the fault and the cordon in place.

### Platform connector cleanup at start

**Rejected.** It ties cleanup to ingestion start, repeats fleet-wide work on every restart, and needs coordination between connector replicas.

### Delete conditions by age, or infer recovery from silence

**Rejected.** Neither proves that a check is retired or that hardware is repaired.

## Follow-up work

- **Faults reclassified by an override rule** ([#2520](https://github.com/NVIDIA/NVSentinel/issues/2520), tracked under #1673). Here the check is still active, but a new override rule now treats its recorded fault as healthy. A monitor that publishes only on changes never sends the fault again, so the rule never applies. This needs the stored events, so it belongs in the platform connector and needs its own design. It can reuse this ADR's retirement event path, identity checks and UID precondition.
- **Removed monitors and cluster-scoped publishers,** through the deferred Job above, if needed.

## Notes

This proposed record changes no implementation or default. Maintainers must accept it before implementation.

## References

- [Issue #1673](https://github.com/NVIDIA/NVSentinel/issues/1673)
- [ADR-003: Rule-Based Node Quarantine](003-rule-based-node-quarantine.md)
- [ADR-052: Deployment Platform Connector](052-deployment-platform-connector.md)
- [ADR-059: Operator Recovery of Derived Conditions (proposed)](059-derived-condition-recovery.md)
- [ADR-062: Release Quarantine Actions Only at Session End (proposed)](062-fault-quarantine-release-at-session-end.md)
