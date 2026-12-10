# ADR-084: Fault Management — Hand off quarantine gates to node validation

Status: Proposed.

## Context

[ADR-049](049-node-validation.md) assigns validation and scheduling-gate release to lifecycle-manager (LM).
[ADR-062](062-fault-quarantine-release-at-session-end.md) keeps quarantine actions in place until the last fault in a session recovers.
Two gaps remain when fault-quarantine (FQ) creates a native `ValidationRequest`:

- Suppose validation request A is still running when a second fault on the same node recovers and requires validation. FQ creates request B and immediately removes `quarantineHealthEvent` from the Node. B now exists in Kubernetes, but the Node's `validation-session` still lists only A. If A passes before LM registers B, LM sees no quarantine annotation and no other registered request. It may uncordon the node before B has run.
- FQ can remove a rule label at handoff even though validation still holds the cordon and taints. An external scheduler that uses that label then sees a different state from Kubernetes ([#2523](https://github.com/NVIDIA/NVSentinel/issues/2523)).

## Decision

Amend the handoff order in ADR-049: FQ keeps `quarantineHealthEvent` until it sees the current request (B in the example) in the Node's `validation-session`. At that point LM has taken responsibility for keeping the node gated. FQ can clear its quarantine record without waiting for B to pass.

Keep rule labels through handoff and release configured labels at the same point as configured taints.

```mermaid
sequenceDiagram
    participant FQ as Fault-quarantine
    participant VR as ValidationRequest
    participant N as Node
    participant LM as Lifecycle-manager
    FQ->>VR: Create request B while keeping the Node quarantined
    VR-->>LM: Observe B
    LM->>N: Register B in validation-session before checking readiness
    N-->>FQ: Observe registration of B
    FQ->>N: Clear only the recovered quarantine record if still current
    LM->>N: Check readiness while scheduling gates remain in place
    LM->>VR: Run validation and report result
    opt Existing release policy permits release and no hold remains
        LM->>N: Release configured cordon, taints and matching rule labels
    end
```

## Implementation

- FQ evaluates validation requirements for the whole quarantine session. If fault A required a test and fault B was the last to recover, the request still carries A's test; B need not match A. An older registered request is not an acknowledgement of this recovery.
- LM is the sole writer of the validation session. Register before evaluating readiness: readiness may itself require the quarantine annotation to be absent. FQ must recheck on registration or restart without a second healthy event. If a new fault arrives before cleanup, an acknowledgement for the old recovery must not clear it.
- LM may remove a rule label only when a `schedulingGate.labels` entry has `remove: true` and the Node still has that exact key and value. Missing or changed labels are left alone. The default empty list authorizes no label removal. Operators using labels as gates must configure release or remove them themselves; use dedicated keys because an identical key/value does not identify its writer.
- Keep existing release behavior for recoveries that do not request validation. The first implementation targets database-backed FQ with native validation. The [NodeHealth path](067-nodehealth-remediation-without-a-database.md) identifies a quarantine session rather than a database recovery event; how to acknowledge it is a separate implementation decision. Do not require a database event ID there.

## Consequences and verification

A delayed or unavailable LM keeps the node gated longer rather than releasing it early. During rollout, use an LM that registers before checking readiness before enabling an FQ that waits for registration; otherwise each may wait for the other.

Verify overlapping requests, delayed registration with only one healthy event, restart on either side of registration, and recurrence during cleanup. Verify that a failed validation retains gates, a successful last request removes only configured gates, and changed labels survive. Cover no-validation recovery and existing NodeHealth behavior as regressions.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
