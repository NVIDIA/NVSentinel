# ADR-084: Fault Management — Hand off quarantine gates to node validation

Status: Proposed.

## Context

When a fault requires quarantine, fault-quarantine (FQ) records it in the Node's `quarantineHealthEvent` annotation and applies the cordon, taints, or labels configured by the rule. These restrictions stay in place until the last fault recovers ([ADR-062](062-fault-quarantine-release-at-session-end.md)). If the node needs validation before it can take workloads again, FQ creates a `ValidationRequest`. Lifecycle-manager (LM) runs the checks and decides when to release the configured scheduling restrictions ([ADR-049](049-node-validation.md)). Two things can go wrong during this handoff.

**The rule label can disappear while the taint is still in place ([#2523](https://github.com/NVIDIA/NVSentinel/issues/2523)).** Suppose a rule applies both a `NoSchedule` taint and the label `example.com/quarantined=true`. At handoff, FQ leaves the taint for LM to remove after validation, but removes the label itself. An external controller that excludes nodes by this label can now consider the node eligible, even though validation has not passed. Kubernetes still honors the taint for Pods that do not tolerate it.

**Creating a request does not mean LM has registered it ([#2593](https://github.com/NVIDIA/NVSentinel/pull/2593)).** Suppose request A is still running when a second fault on the same node recovers and requires validation. FQ creates request B and clears `quarantineHealthEvent`. B now exists in Kubernetes, but the Node's `validation-session` still lists only A. If A passes before LM registers B, LM sees no quarantine annotation and no other registered request. It may uncordon the node before B has run.

## Decision

This ADR changes the handoff order in [ADR-049](049-node-validation.md): FQ keeps `quarantineHealthEvent` until LM registers the current `ValidationRequest` in the Node's `validation-session`. FQ then clears its quarantine record. Only rule labels explicitly configured for LM removal are handed off; all others follow existing FQ cleanup behavior.

| Stage | FQ's `quarantineHealthEvent` | Cordon, taints, and opted-in rule labels |
| --- | --- | --- |
| FQ creates the request; LM has not registered it | FQ keeps the record. | Stay in place. |
| LM adds this request to the Node's `validation-session` | FQ may clear the record for this recovery. | Stay in place throughout validation. |
| Validation passes and no other hold remains | No further FQ cleanup is needed for this recovery. | LM releases only what its policy allows. |

```mermaid
sequenceDiagram
    participant FQ as Fault-quarantine
    participant VR as ValidationRequest
    participant N as Node
    participant LM as Lifecycle-manager
    FQ->>VR: Create a request for this recovery
    VR-->>LM: Observe the new request
    LM->>N: Register the request in validation-session before checking readiness
    N-->>FQ: Observe registration of this request
    FQ->>N: Clear only the recovered quarantine record if still current
    LM->>N: Check readiness while scheduling gates remain in place
    LM->>VR: Run validation and report result
    opt Existing release policy permits release and no hold remains
        LM->>N: Release configured cordon, taints and matching rule labels
    end
```

## Implementation

- FQ evaluates validation requirements for the whole quarantine session. A test required by an earlier fault still belongs in the request even if the last fault to recover required no test of its own.
- LM is the sole writer of the validation session. Register before evaluating readiness: readiness may itself require the quarantine annotation to be absent. FQ must recheck on registration or restart without a second healthy event. If a new fault arrives before cleanup, an acknowledgement for the old recovery must not clear it.
- FQ and LM use the same opt-in list: a rule label is handed off only for an exact key/value entry in `schedulingGate.labels` with `remove: true`. With an absent or empty list, FQ cleans up its rule labels as before. At release, LM removes a handed-off label only if the current value still matches. Use dedicated keys: an identical key/value does not identify its writer.
- Before releasing scheduling gates, LM must check the current Node for FQ quarantine even if the operator omitted `not-under-quarantine` from readiness criteria. Make the release conditional on the Node version checked; on conflict, read it again.
- If A's tests passed and the only obstacle to release is the quarantine record retained for handoff, LM defers release rather than recording a terminal `Failed/ReleaseBlocked` for A. Reconcile A when the Node changes and recheck all release conditions. Once B is registered and FQ clears the record, A can finish without releasing B's gates. B need not repeat A's tests. This does not turn a failed test or an independent readiness failure into a success.
- Keep existing release behavior for recoveries that do not request validation. The first implementation targets database-backed FQ with native validation. The [NodeHealth path](067-nodehealth-remediation-without-a-database.md) identifies a quarantine session rather than a database recovery event; how to acknowledge it is a separate implementation decision. Do not require a database event ID there.

## Rationale and alternatives considered

Request creation is too early: Kubernetes can store B before LM sees it. Waiting for B to pass is too late: validation readiness may require FQ's record to be absent. Registration is the point both components can observe without making FQ a second writer of the validation session.

## Consequences and verification

**Open question: A is still running.** The default readiness check tests whether `quarantineHealthEvent` is present, not why it is present. With zero retries, LM fails A's running attempt both for an active fault and for a recovered fault whose record FQ retains while B awaits registration. Creating B does not change that check, and B's existence alone does not rule out a new fault. The release deferral above applies after tests pass; it does not resolve this earlier failure. Before changing running-attempt semantics, establish how LM can distinguish these cases without masking an active fault. Until then, keep the existing readiness check.

A delayed or unavailable LM keeps the node gated longer rather than releasing it early. Upgrade LM before enabling an FQ that waits for registration; otherwise each may wait for the other. For each label being migrated, configure LM to remove it before FQ starts retaining it.

Roll back in two stages. Stop starting new handoffs while leaving both controllers running to finish those already in progress.

1. **Before downgrading FQ**, list Nodes with `quarantineHealthEvent`. For each recovered fault awaiting handoff, identify the request for that recovery and check the Node's `validation-session`. Let LM register the request and FQ reconcile it; verify on the Node that FQ cleared the record for that recovery. Do not rely on the older FQ replaying the healthy event. Leave active faults quarantined. If a record cannot be distinguished from an active fault or cannot be matched to its request, pause the downgrade rather than deleting the annotation.
2. **Before downgrading LM**, keep its label-removal configuration in place and check the affected Nodes. A completed request alone does not prove that LM removed its handed-off labels. If validation failed or another hold remains, keep the labels and their cleanup owner until the hold is resolved.

Verify overlapping requests, delayed registration with only one healthy event, restart on either side of registration, and recurrence during cleanup. Verify that a failed validation retains gates, a successful last request removes only configured gates, and changed labels survive. Cover no-validation recovery and existing NodeHealth behavior as regressions.

In particular, let A's tests pass before B registers, with different tests for B. Run once with the default readiness criteria and once without the quarantine criterion: neither run may release early or require operator cleanup after both pass. Repeat with a real failed test to confirm the failure is preserved. On upgrade with no label opt-in, verify that FQ still removes its labels.

## References

- [ADR-049: Node Validation](049-node-validation.md) — only its quarantine handoff order is proposed for replacement.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
