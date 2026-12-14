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
- LM remains the sole writer of `validation-session`. It already registers a request before checking readiness. FQ rechecks registration on Node updates and restart without requiring another healthy event.
- FQ records the pending handoff in the Node annotation `nvsentinel.nvidia.com/pending-validation-handoff` before creating the request. It stores the quarantine session ID and ordered recovery IDs, not a copy of the request. After restart FQ reconstructs the expected request from the session and checks its Node owner and recovery ID against the first ID in the list. The last ID identifies the recovery to complete. `creating` tracks unconfirmed request creation; `active` means the recovery is still valid, not that a fault is active.
- FQ invalidates the marker in the same Node update that records a new fault, even if the same device reports the same fault again. FQ removes the marker with the recovered record. A stale acknowledgement must not clear a newer fault.
- FQ and LM use the same opt-in list: a rule label is handed off only for an exact key/value entry in `schedulingGate.labels` with `remove: true`. With an absent or empty list, FQ cleans up its rule labels as before. At release, LM removes a handed-off label only if the current value still matches. Use dedicated keys: an identical key/value does not identify its writer.
- Before releasing scheduling gates, LM must check the current Node for FQ quarantine even if the operator omitted `not-under-quarantine` from readiness criteria. Make the release conditional on the Node version checked; on conflict, read it again.

### When another request is already running

LM uses the same check during A's running attempt and at final release. Only a valid, active FQ marker matching the current quarantine session on the same Node snapshot identifies a recovered fault awaiting handoff. A missing, malformed, inactive or mismatched marker leaves normal readiness and failure handling intact. The existence of request B alone is not sufficient.

While that marker is valid, the retained record alone must not consume a retry or fail A with `ReleaseBlocked`. Continue evaluating test failures, timeouts and independent readiness checks. Do not start B or release gates on the strength of the marker, even while FQ is creating B. Recheck on Node changes. Once LM registers B and FQ clears the record, A can finish without releasing B's gates. If a fault invalidates the marker first, normal quarantine checks apply again.
- Keep existing release behavior for recoveries that do not request validation. The first implementation targets database-backed FQ with native validation. The [NodeHealth path](067-nodehealth-remediation-without-a-database.md) identifies a quarantine session rather than a database recovery event; how to acknowledge it is a separate implementation decision. Do not require a database event ID there.

## Rationale and alternatives considered

Request creation is too early: Kubernetes can store B before LM sees it. Waiting for B to pass is too late: validation readiness may require FQ's record to be absent. Registration is the point both components can observe without making FQ a second writer of the validation session.

## Consequences and verification

A delayed LM keeps the node gated longer.

**Rolling upgrades.** Complete the rollout of an LM version that understands the pending handoff marker before upgrading FQ, even if no rule labels are being migrated. An older LM can still register B, but may treat the retained `quarantineHealthEvent` as an active fault and fail a running request A.

**Optional label migration.** For each label being migrated, configure LM to remove it before FQ starts retaining it.

**Negative: downgrade during handoff.** An older FQ may never clear the retained `quarantineHealthEvent`, leaving the node cordoned. An operator must verify that the recorded fault has recovered, no newer fault is present and LM has taken over the matching request before manually removing the stale annotation. Condition the patch on the verified Node version. Leave the cordon, taints and labels for normal release. If ownership or recovery is uncertain, keep the node isolated. An older LM may also leave handed-off labels behind, so verify their removal before downgrading LM.

With A running and zero retries, compare active quarantine, a valid pending handoff, and a same-device recurrence that invalidates it. Only the pending handoff should avoid a quarantine-induced failure under the default criteria. Verify delayed registration with one healthy event, restart, no-validation recovery and unchanged NodeHealth behavior.

In particular, let A's tests pass before B registers, with different tests for B. Run once with the default readiness criteria and once without the quarantine criterion: neither run may release early or require operator cleanup after both pass. Repeat with a real failed test to confirm the failure is preserved. On upgrade with no label opt-in, verify that FQ still removes its labels.

## References

- [ADR-049: Node Validation](049-node-validation.md) — only its quarantine handoff order is proposed for replacement.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
