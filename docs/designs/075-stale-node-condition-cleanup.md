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

**The monitor that owns a check retires it.** Each node-local health monitor keeps the list of checks it retired. After it starts, it publishes one healthy *retirement event* for each of them. The existing pipeline then clears the fault and the quarantine, and the platform connector removes the condition.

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
    B -- yes --> C[Publish one retirement event<br/>per retired check identity]
    C --> D[Platform connector]
    D --> E{Publisher verified?<br/>node name and node UID in the token,<br/>check in the agent's retired inventory}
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

```mermaid
sequenceDiagram
    participant Mon as Health monitor
    participant PC as Platform connector
    participant FQ as Fault-quarantine
    participant Node as Node object
    Mon->>PC: Retirement event for OldCheck (node X)
    PC->>PC: Verify identity and inventory, stamp node UID, check overrides
    par Fault-quarantine path
        PC->>FQ: Event via the datastore change stream
        FQ->>Node: One patch (test metadata.uid): remove OldCheck faults, release if none remain
    and Condition writer path
        PC->>Node: Patch (test uid, annotation, conditions): remove or set OldCheck to False
    end
```

Fault-quarantine and the condition writer process the event independently. If the condition writer runs first and still sees the fault tracked, it sets the condition to `False` instead of removing it. The monitor publishes the retirement event again at its next start, and the condition is removed then. Repeating the event is harmless: fault-quarantine skips a healthy event with no tracked fault, and a missing condition is not recreated.

### Retirement event

Fault-quarantine matches a fault by agent, component class, check name, node and event version, then by entities and error codes. So the retired inventory records each full identity that a supported upgrade can leave behind, not only the check name. For each identity, the monitor publishes one event with:

- its agent, component class, check name and event version, and the node it runs on;
- `isHealthy=true`, `isFatal=false`, action `NONE`, processing strategy `EXECUTE_REMEDIATION`;
- no entities and no error codes, so the event matches every tracked fault of that identity;
- the metadata key `nvsentinel.nvidia.com/retired-check: "true"`.

Fault-quarantine applies its normal recovery filter to the event. The release that retired a check is recorded next to the identity, but it is not the event version.

### Code changes

| Component | Where | Change |
|---|---|---|
| Retired inventory | new package under `commons/pkg` | One reviewed list of retired identities per agent (see [Retirement event](#retirement-event)), each with the release that retired it. Go monitors and the connector import it; the Python GPU monitor gets a generated copy. Entries stay for the supported skipped-release upgrade window. |
| Shared publisher | `commons/pkg/healthpub`, and the GPU monitor's `platform_connector` publisher in Python | Publish one retirement event per retired identity. |
| Node-local monitors | GPU, syslog and NIC monitors | Call the publisher after start (see [Renamed checks](#renamed-checks) for when). |
| Platform connector, authentication | `platform-connectors/pkg/auth/nodebinding.go`, `commons/pkg/grpcauth` | For a retirement event: require a bound pod token with a node name and a non-empty `NodeUID`; require the node name to equal the event's node; require the service account to be the one the chart deploys for the event's agent; require the identity to be in that agent's retired inventory. Overwrite any incoming `nvsentinel.nvidia.com/node-uid` with the token's `NodeUID`. Otherwise reject, even where ordinary events would be admitted without verification. |
| Platform connector, overrides | `platform-connectors/pkg/transformers/overrides` | If a rule changes `isHealthy`, `isFatal`, `recommendedAction` or `processingStrategy` of a retirement event, drop the event before it reaches any connector, and count it. A transformer error is not enough, because the pipeline logs it and continues. A rule that sets the same values is allowed. |
| Condition writer | `platform-connectors/pkg/connectors/kubernetes/process_node_events.go` (`processNodeCondition`) | For a retirement event: never create a condition, and leave a condition whose Reason is not `<Check>IsHealthy` or `<Check>IsNotHealthy` unchanged. Read the quarantine annotation fresh; on a failed read or parse, change nothing. Accept the supported legacy annotation format. Remove the condition if the annotation tracks no fault for the check, otherwise set it to `False`. One JSON patch tests `metadata.uid`, the observed annotation and the conditions (as the existing `conditionsPatch` does); on a conflict, read again and recompute. |
| Fault-quarantine | `fault-quarantine/pkg/reconciler/reconciler.go` | For an event that carries `node-uid`, make that UID an atomic precondition of the annotation update and the quarantine release: a JSON patch whose first operation tests `/metadata/uid`. On a mismatch, leave the Node unchanged, count it, and acknowledge the event. The existing rule stays: the last tracked fault is removed in the same write that releases the quarantine. |
| Chart | `distros/kubernetes/nvsentinel` | Render the service-account-to-agent mapping that the connector uses for the ownership check. Deprecate the cleanup hook. |

Events without the `node-uid` key, which is every event today, keep their current behavior.

### Safety rules

1. **Only owned, retired checks.** A monitor retires only identities in its own agent's reviewed inventory, and the connector enforces this.
2. **Only the right Node.** The node UID comes from the publisher's token, not from a later read of the Node. Every write requires that UID, so a Node that is replaced under the same name is never changed by an event meant for the old one.
3. **A condition is never removed while its fault is tracked,** and a condition another writer owns is never changed. The cordon and the condition stay consistent.
4. **Disabled checks are never cleared.** Retirement applies only to checks that are removed from NVSentinel.
5. **Overrides cannot quietly cancel a retirement.** An altered retirement event is dropped and reported.
6. **Fail closed.** No node claim, an identity mismatch or an unverified write leaves the state as it is and counts it.

### Renamed checks

A rename from `OldCheck` to `NewCheck` is a retirement of `OldCheck`. The risk is clearing `OldCheck` before `NewCheck` has reported the same fault, which would uncordon a broken node. So:

- A monitor publishes the retirement event for a renamed check only after `NewCheck` has completed its first full evaluation on that node and published any fault it found. Polling checks, such as the GPU and NIC checks, read the current hardware state, so this is positive evidence. It also holds when a node skips releases.
- Log-based checks, such as the syslog checks, cannot see a fault that was logged before the monitor started. Their names are not changed. If one must be renamed, the monitor keeps publishing under the old name.

## Rollout

1. **Consumers first.** Release the condition writer, fault-quarantine (including the UID precondition) and the connector checks in both connector topologies ([ADR-052](052-deployment-platform-connector.md)). The first retired-inventory entry ships in a later release. If a node skips releases, an old connector can still receive a retirement event during the rollout. It treats it as an ordinary healthy event: it clears the old fault and leaves the condition at `False`. Without the UID fence, a Node replaced under the same name in that window could also receive it. It cannot release isolation there, because no current monitor publishes the retired check, so the replacement Node has no fault for it. At worst, an old condition writer adds an `OldCheck` condition set to `False`, which the next retirement event removes.
2. **Late faults from the old monitor.** A fault that the old monitor sent just before it stopped can reach storage after the retirement event. The fault is then tracked again, and the node stays cordoned until the monitor's next start sends the retirement event again. This errs toward keeping the node isolated, which is the current behavior. It is a known limitation, not a safety gap.
3. **Hook deprecation.** For one release, the cleanup hook stays available, disabled by default, and the chart warns when it is enabled. The release after removes it. Its value keys remain as deprecated, ignored aliases so existing values files still render. An install that keeps the hook enabled keeps today's behavior: the hook deletes the listed condition types without checking faults. Retirement does not depend on the hook and cannot conflict with it, because the condition writer never recreates a condition the hook deleted. Operators should disable the hook and empty its list.
4. **Requirements.** Tokens must carry a node name and a node UID (Kubernetes 1.30 or later with pod node info; see [Platform Connectors](../platform-connectors.md)). Without them, the connector rejects retirement events, and the stale state stays visible, as it is today.

## Tests

- Retirement end to end through gRPC, storage, fault-quarantine and the condition writer, on MongoDB and PostgreSQL, in both connector topologies: the fault, the cordon and the condition are cleared, and other faults keep the node cordoned.
- The condition writer runs before fault-quarantine: the condition goes to `False`, and the next retirement event removes it.
- Rejections: no node claim, a node name with an empty node UID, a node name mismatch, a wrong service account, a valid service account sending a check outside its retired inventory, and an override that changes the event.
- The condition writer leaves a condition with another Reason unchanged, changes nothing on a malformed annotation, handles the legacy annotation format, and recomputes after a concurrent write.
- Renames: retirement waits for the successor's first evaluation, including after a skipped-release upgrade, and a node with the fault stays cordoned under `NewCheck`.
- A late fault from the old monitor arrives after the retirement event: the node stays cordoned, and the next retirement event clears it.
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
