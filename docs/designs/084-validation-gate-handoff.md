# ADR-084: Fault Management — Hand off quarantine gates to node validation

Status: Proposed.

## Context

When a fault requires quarantine, fault-quarantine (FQ) records it in the Node's `quarantineHealthEvent` annotation and applies the cordon, taints, or labels configured by the rule. These restrictions stay in place until the last fault recovers ([ADR-062](062-fault-quarantine-release-at-session-end.md)). If the node needs validation before it can take workloads again, FQ creates a `ValidationRequest`. Lifecycle-manager (LM) runs the checks and decides when to release the configured scheduling restrictions ([ADR-049](049-node-validation.md)). Two things can go wrong during this handoff.

**The rule label can disappear while the taint is still in place ([#2523](https://github.com/NVIDIA/NVSentinel/issues/2523)).** Suppose a rule applies both a `NoSchedule` taint and the label `example.com/quarantined=true`. At handoff, FQ leaves the taint for LM to remove after validation, but removes the label itself. An external controller that excludes nodes by this label can now consider the node eligible, even though validation has not passed. Kubernetes still honors the taint for Pods that do not tolerate it.

Deferring removal only when FQ creates a request is not enough. Suppose validation still holds that label when a second quarantine uses it. The second fault recovers without requiring validation. If FQ now removes the label, the first validation loses its scheduling restriction.

**Creating a request does not mean LM has registered it ([#2593](https://github.com/NVIDIA/NVSentinel/pull/2593)).** Suppose request A is still running when a second fault on the same node recovers and requires validation. FQ creates request B and clears `quarantineHealthEvent`. B now exists in Kubernetes, but the Node's `validation-session` still lists only A. If A passes before LM registers B, LM sees no quarantine annotation and no other registered request. It may uncordon the node before B has run.

## Decision

FQ starts independently of LM. Once FQ confirms that request B exists, it replaces the recovered quarantine record with a pending handoff in one Node update. LM treats that marker as a reason to **keep the gates closed**, not as evidence of a fault. LM registers B and removes its marker in one Node update. This changes the handoff in [ADR-049](049-node-validation.md), not the criteria for passing validation.

| After this step | What prevents release for B? |
| --- | --- |
| FQ creates B | The existing `quarantineHealthEvent` |
| FQ clears the recovered record | B's entry in `nvsentinel.nvidia.com/pending-validation-handoff` |
| LM accepts B | B's entry in `validation-session` |

```mermaid
sequenceDiagram
    participant FQ as Fault-quarantine
    participant VR as ValidationRequest
    participant N as Node
    participant LM as Lifecycle-manager
    FQ->>VR: Create or confirm B for this recovery
    FQ->>N: Replace the recovered record with the hold for B
    LM->>N: A finishes and checks for remaining holds
    N-->>LM: B is pending, keep the gates closed
    LM->>VR: Verify the matching request
    LM->>N: Register B, merge label snapshot and clear its hold atomically
    LM->>VR: Run validation and report result
    opt Release policy permits release and no hold remains
        LM->>N: Release gates and clear the label snapshot in one patch
    end
```

## Implementation

The first implementation covers database-backed FQ with native validation. Custom validators and the [NodeHealth path](067-nodehealth-remediation-without-a-database.md) keep their existing behavior. NodeHealth does not require a database recovery ID.

### Transferring the hold

1. FQ evaluates the whole quarantine session. If an earlier fault required a test, include it even if the last fault required none. If no validation is needed, clean up only this quarantine's restrictions, respecting labels held by pending or registered requests.
2. Until FQ confirms the request's Node owner and recovery identity, keep the quarantine record. Retry an uncertain create using the same request identity, including after restart. On confirmation, atomically replace only the still-current recovery record with a pending entry containing the Node UID, session and recovery IDs, request name and UID, and applied label records. Preserve other entries. A new fault, even on the same device, must not be cleared by a stale recovery.
3. LM watches Node markers as well as requests and reconciles existing markers on startup. LM alone writes `validation-session`. In one patch, ensure the matching request is registered, merge its label records and remove only its pending entry. If LM observed B before FQ published the marker, the Node update must still trigger this step without duplicating B. FQ never waits for registration.
4. Before releasing gates, including after request deletion, LM checks the current Node for active quarantine, pending entries and remaining session holds, regardless of readiness configuration. A pending entry alone neither fails A with `ReleaseBlocked` nor consumes a retry. Actual faults, failed tests and timeouts retain their normal handling. Guard each transition with the Node's `resourceVersion`; on conflict reread and recheck all holds.

### Rule labels across quarantines

FQ rules are the only source of rule labels.

1. Before first applying a key, FQ records whether it existed and its original value alongside the winning rule value in `quarantineHealthEventAppliedLabels`. Capture this in the same version-checked Node update as the label. Retries and later rule matches must not replace the original value.
2. Move the applied records into the pending entry with the hold. LM merges them into a per-node snapshot in `validation-session` on acceptance, not a copy per request. Preserve the earliest baseline and latest applied value in quarantine order, even if requests reconcile out of order. Never recompute them from current rules.
3. If a later quarantine changes a held value and recovers without validation, FQ restores the held value only if the key still has the value that quarantine wrote. Preserve external edits and deletions. Guard the patch with the Node's `resourceVersion` and repeat the comparison after a conflict. If the later quarantine requires validation, transfer the new winning value while preserving the original baseline. Finishing one request must not discard the snapshot while another hold remains.
4. At final release, LM removes keys that FQ introduced and restores pre-existing values. Skip keys whose current value no longer matches the handed-off value. Remove the snapshot in the same `resourceVersion`-guarded Node patch as the permitted taint and cordon changes. If quarantine still blocks release, retain the snapshot and recheck on Node updates, even if no further request is created.

## Rationale and alternatives considered

Using the fault record as a hold until registration makes a recovered node look faulty to an older LM. Blocking FQ startup on LM readiness delays new quarantines during an LM outage. A separate marker lets FQ keep processing faults while LM owns the decision to release gates.

## Consequences and verification

### Rolling upgrades

We accept the existing early-release race during a mixed-version rollout. An older FQ emits no marker. An older LM ignores the marker and can release A's gates before registering B. This exposure lasts until both controllers are upgraded, including if the rollout stalls. Reconciliation cannot undo scheduling that already occurred. Operators who need to avoid running new FQ with old LM should finish upgrading LM first.

When a new LM finds a marker, verify the Node and request UIDs and recovery identity before acting. Handle terminal requests before the usual test-object cleanup:

- **Pending or running:** complete the normal transfer, even if the older LM already registered the request.
- **Succeeded:** do not rerun or re-register B. Merge its label records, retire any stale registration for B and clear its marker in one guarded patch. Apply normal release checks in that patch. If another hold remains, keep the snapshot until final release.
- **Failed:** preserve the failed validation hold and label records before retiring the marker. Never treat completion alone as success.
- **Missing, mismatched or unreadable:** keep the hold. Retry transient errors and surface unresolved identities for operator review. A same-name replacement is not proof of success.

Test both rollout orders. With new FQ and old LM, let the old LM complete B before the new LM starts. Restart LM without sending another health event. Verify that a matching success clears the marker exactly once, restores eligible labels and never releases a newer quarantine. Repeat with a failed request, a replacement UID and a second restart.

### Downgrades

Rolling downgrades across this protocol boundary are unsupported: older controllers can discard the original label values. Let all affected quarantines, handoffs and validation sessions finish with compatible controllers. Stop FQ and keep it stopped while rechecking every affected Node. Do not start an older LM or FQ unless the check confirms that no active quarantine, pending handoff, validation session, label baseline or snapshot remains.

### Migration and recovery checks

**Label ownership.** No second label list is needed. For in-flight quarantines that lack a recorded baseline, do not infer ownership from a matching value. Preserve the label for operator review. Use dedicated keys because an identical rewrite by another controller is indistinguishable from the original write.

With A running and zero retries, compare active quarantine, a valid pending handoff, and a new fault on the same device while B is pending. Only the pending handoff should avoid a quarantine-induced failure under the default criteria. Test both observation orders, a crash after request creation, overlapping pending entries, no-validation recovery and unchanged NodeHealth behavior.

In particular, let A's tests pass before B registers, with different tests for B. Run once with the default readiness criteria and once without the quarantine criterion: neither run may release early or require operator cleanup after both pass. Repeat with a real failed test to confirm the failure is preserved.

Verify that a second quarantine reusing the same label cannot remove it on recovery without validation. If LM holds X and FQ writes Y, restore X only while Y remains. An external write of Z or deletion between read and patch must survive the retry. Repeat with overlapping requests, finish the first request and restart LM. Only final release may remove the label. Test pre-existing identical and different values, a missing baseline and a conflicting Node update during release.

## References

- [ADR-049: Node Validation](049-node-validation.md) — only its quarantine handoff order is proposed for replacement.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
