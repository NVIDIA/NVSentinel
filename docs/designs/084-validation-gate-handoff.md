# ADR-084: Fault Management — Hand off quarantine gates to node validation

Status: Proposed.

## Context

When a node develops a fault, fault-quarantine (FQ) records it in the Node's `quarantineHealthEvent` annotation. Depending on the rule, FQ may also cordon the node, apply a taint, or set a label. The annotation records **why** the node is quarantined. The cordon, taints, and rule labels are the signals that Kubernetes or external schedulers act on.

[ADR-062](062-fault-quarantine-release-at-session-end.md) keeps quarantine actions in place until the last fault recovers. If validation is required, recovery alone does not make the node ready for workloads. FQ creates a `ValidationRequest`; lifecycle-manager (LM) runs validation and decides when to release scheduling restrictions under [ADR-049](049-node-validation.md). Today FQ can remove a rule label at this handoff: an external scheduler sees the label disappear even though Kubernetes still has the node cordoned ([#2523](https://github.com/NVIDIA/NVSentinel/issues/2523)).

## Decision

**At handoff, FQ clears its fault record, not the node's scheduling restrictions.** FQ waits for LM to register the current request, not for validation to pass. LM releases configured rule labels at the same point as configured taints.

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

### Why creating the request is not enough

Suppose request A is still running when a second fault on the same node recovers. FQ creates request B for that recovery. B now exists in Kubernetes, but the Node's `validation-session` still lists only A. If FQ clears its annotation now and A passes before LM registers B, LM sees neither a quarantine record nor another registered request. It may uncordon the node before B has run.

With the proposed order, if A finishes before B is registered, FQ's record is still on the Node. If A finishes after registration, LM sees B in the session.

## Implementation

- FQ evaluates validation requirements for the whole quarantine session. A test required by an earlier fault still belongs in the request even if the last fault to recover required no test of its own.
- LM is the sole writer of the validation session. Register before evaluating readiness: readiness may itself require the quarantine annotation to be absent. FQ must recheck on registration or restart without a second healthy event. If a new fault arrives before cleanup, an acknowledgement for the old recovery must not clear it.
- LM may remove a rule label only when a `schedulingGate.labels` entry has `remove: true` and the Node still has that exact key and value. Missing or changed labels are left alone. The default empty list authorizes no label removal. Operators using labels as gates must configure release or remove them themselves; use dedicated keys because an identical key/value does not identify its writer.
- Keep existing release behavior for recoveries that do not request validation. The first implementation targets database-backed FQ with native validation. The [NodeHealth path](067-nodehealth-remediation-without-a-database.md) identifies a quarantine session rather than a database recovery event; how to acknowledge it is a separate implementation decision. Do not require a database event ID there.

## Consequences and verification

A delayed or unavailable LM keeps the node gated longer rather than releasing it early. During rollout, use an LM that registers before checking readiness before enabling an FQ that waits for registration; otherwise each may wait for the other.

Verify overlapping requests, delayed registration with only one healthy event, restart on either side of registration, and recurrence during cleanup. Verify that a failed validation retains gates, a successful last request removes only configured gates, and changed labels survive. Cover no-validation recovery and existing NodeHealth behavior as regressions.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
