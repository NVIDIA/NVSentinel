# ADR-084: Fault Management — Hand off quarantine gates to node validation

Status: Proposed.

## Context

When a fault requires quarantine, fault-quarantine (FQ) records it in the Node's `quarantineHealthEvent` annotation and applies the cordon, taints, or labels configured by the rule. These restrictions stay in place until the last fault recovers ([ADR-062](062-fault-quarantine-release-at-session-end.md)). If the node needs validation before it can take workloads again, FQ creates a `ValidationRequest`. Lifecycle-manager (LM) runs the checks and decides when to release the configured scheduling restrictions ([ADR-049](049-node-validation.md)). Two things can go wrong during this handoff.

**The rule label can disappear while the taint is still in place ([#2523](https://github.com/NVIDIA/NVSentinel/issues/2523)).** Suppose a rule applies both a `NoSchedule` taint and the label `example.com/quarantined=true`. At handoff, FQ leaves the taint for LM to remove after validation, but removes the label itself. An external controller that excludes nodes by this label can now consider the node eligible, even though validation has not passed. Kubernetes still honors the taint for Pods that do not tolerate it.

**Creating a request does not mean LM has registered it ([#2593](https://github.com/NVIDIA/NVSentinel/pull/2593)).** Suppose request A is still running when a second fault on the same node recovers and requires validation. FQ creates request B and clears `quarantineHealthEvent`. B now exists in Kubernetes, but the Node's `validation-session` still lists only A. If A passes before LM registers B, LM sees no quarantine annotation and no other registered request. It may uncordon the node before B has run.

## Decision

This ADR changes the handoff order in [ADR-049](049-node-validation.md): FQ keeps `quarantineHealthEvent` until LM registers the current `ValidationRequest` in the Node's `validation-session`. FQ then clears its quarantine record but leaves rule labels in place; LM removes matching rule labels at the same release point as configured taints, according to its label removal policy.

| Stage | FQ's `quarantineHealthEvent` | Cordon, taints, and rule labels |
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
- LM may remove a rule label only when a `schedulingGate.labels` entry has `remove: true` and the Node still has that exact key and value. Missing or changed labels are left alone. The default empty list authorizes no label removal. Operators using labels as gates must configure release or remove them themselves; use dedicated keys because an identical key/value does not identify its writer.
- Keep existing release behavior for recoveries that do not request validation. The first implementation targets database-backed FQ with native validation. The [NodeHealth path](067-nodehealth-remediation-without-a-database.md) identifies a quarantine session rather than a database recovery event; how to acknowledge it is a separate implementation decision. Do not require a database event ID there.

## Consequences and verification

A delayed or unavailable LM keeps the node gated longer rather than releasing it early. During rollout, use an LM that registers before checking readiness before enabling an FQ that waits for registration; otherwise each may wait for the other.

Verify overlapping requests, delayed registration with only one healthy event, restart on either side of registration, and recurrence during cleanup. Verify that a failed validation retains gates, a successful last request removes only configured gates, and changed labels survive. Cover no-validation recovery and existing NodeHealth behavior as regressions.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
