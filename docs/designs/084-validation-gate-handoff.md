# ADR-084: Fault Management — Hand off quarantine gates to node validation

Status: Proposed.

## Context

When a fault requires quarantine, fault-quarantine (FQ) records it in the Node's `quarantineHealthEvent` annotation and applies the cordon, taints, or labels configured by the rule. These restrictions stay in place until the last fault recovers ([ADR-062](062-fault-quarantine-release-at-session-end.md)). If the node needs validation before it can take workloads again, FQ creates a `ValidationRequest`. Lifecycle-manager (LM) runs the checks and decides when to release the configured scheduling restrictions ([ADR-049](049-node-validation.md)). Two things can go wrong during this handoff.

**The rule label can disappear while the taint is still in place ([#2523](https://github.com/NVIDIA/NVSentinel/issues/2523)).** Suppose a rule applies both a `NoSchedule` taint and the label `example.com/quarantined=true`. At handoff, FQ leaves the taint for LM to remove after validation, but removes the label itself. An external controller that excludes nodes by this label can now consider the node eligible, even though validation has not passed. Kubernetes still honors the taint for Pods that do not tolerate it.

Deferring removal only when FQ creates a request is not enough. Suppose validation still holds that label when a second quarantine uses it. The second fault recovers without requiring validation. If FQ now removes the label, the first validation loses its scheduling restriction.

**Creating a request does not mean LM has registered it ([#2593](https://github.com/NVIDIA/NVSentinel/pull/2593)).** Suppose request A is still running when a second fault on the same node recovers and requires validation. FQ creates request B and clears `quarantineHealthEvent`. B now exists in Kubernetes, but the Node's `validation-session` still lists only A. If A passes before LM registers B, LM sees no quarantine annotation and no other registered request. It may uncordon the node before B has run.

## Decision

This ADR changes the handoff order in [ADR-049](049-node-validation.md): FQ keeps `quarantineHealthEvent` until LM registers the current `ValidationRequest` in the Node's `validation-session`. FQ then clears its quarantine record. FQ rules are the only source of rule labels. LM retains a per-node snapshot of the labels FQ applied until it releases the validation gates.

| Stage | FQ's `quarantineHealthEvent` | Cordon, taints, and handed-off rule labels |
| --- | --- | --- |
| FQ creates the request; LM has not registered it | FQ keeps the record. | Stay in place. |
| LM records this request and its label snapshot in the Node's `validation-session` | FQ may clear the record for this recovery. | Stay in place throughout validation. |
| Validation passes and no other hold remains | No further FQ cleanup is needed for this recovery. | LM releases only what its policy allows. |

```mermaid
sequenceDiagram
    participant FQ as Fault-quarantine
    participant VR as ValidationRequest
    participant N as Node
    participant LM as Lifecycle-manager
    FQ->>VR: Create a request for this recovery
    VR-->>LM: Observe the new request
    LM->>N: Register the request and merge the node label snapshot
    N-->>FQ: Confirm request registration and label snapshot
    FQ->>N: Clear only the recovered quarantine record if still current
    LM->>N: Check readiness while scheduling gates remain in place
    LM->>VR: Run validation and report result
    opt Existing release policy permits release and no hold remains
        LM->>N: Release gates and clear the label snapshot in one patch
    end
```

## Implementation

- FQ evaluates validation requirements for the whole quarantine session. A test required by an earlier fault still belongs in the request even if the last fault to recover required no test of its own.
- LM remains the sole writer of `validation-session`. It already registers a request before checking readiness. FQ rechecks registration on Node updates and restart without requiring another healthy event.
- FQ records the pending handoff in the Node annotation `nvsentinel.nvidia.com/pending-validation-handoff` before creating the request. It stores the quarantine session ID and ordered recovery IDs, not a copy of the request. After restart FQ reconstructs the expected request from the session and checks its Node owner and recovery ID against the first ID in the list. The last ID identifies the recovery to complete. `creating` tracks unconfirmed request creation; `active` means the recovery is still valid, not that a fault is active.
- FQ invalidates the marker in the same Node update that records a new fault, even if the same device reports the same fault again. FQ removes the marker with the recovered record. A stale acknowledgement must not clear a newer fault.
- Before releasing scheduling gates, LM must check the current Node for FQ quarantine even if the operator omitted `not-under-quarantine` from readiness criteria. Make the release conditional on the Node version checked; on conflict, read it again.

### Rule labels across quarantines

1. Before first applying a key, FQ records whether it existed and its original value alongside the winning rule value in `quarantineHealthEventAppliedLabels`. Capture this in the same version-checked Node update as the label. Retries and later rule matches must not replace the original value.
2. When registering the matching FQ request, LM merges these entries into a per-node snapshot in `validation-session` in the same Node update. Keep the first baseline for each key, not a separate copy per request. FQ checks that the registration covers its current labels before clearing its records. LM never recomputes labels from current rules.
3. If a later quarantine changes a held value and recovers without validation, FQ restores the held value only if the key still has the value that quarantine wrote. Preserve external edits and deletions. Guard the patch with the Node's `resourceVersion` and repeat the comparison after a conflict. If the later quarantine requires validation, transfer the new winning value while preserving the original baseline. Finishing one request must not discard the snapshot while another hold remains.
4. At final release, LM removes keys that FQ introduced and restores pre-existing values. Skip keys whose current value no longer matches the handed-off value. Remove the snapshot in the same `resourceVersion`-guarded Node patch as the permitted taint and cordon changes. If quarantine still blocks release, retain the snapshot and recheck on Node updates, even if no further request is created.

### When another request is already running

LM uses the same check during A's running attempt and at final release. Only a valid, active FQ marker matching the current quarantine session on the same Node snapshot identifies a recovered fault awaiting handoff. A missing, malformed, inactive or mismatched marker leaves normal readiness and failure handling intact. The existence of request B alone is not sufficient.

While that marker is valid, the retained record alone must not consume a retry or fail A with `ReleaseBlocked`. Continue evaluating test failures, timeouts and independent readiness checks. Do not start B or release gates on the strength of the marker, even while FQ is creating B. Recheck on Node changes. Once LM registers B and FQ clears the record, A can finish without releasing B's gates. If a fault invalidates the marker first, normal quarantine checks apply again.

Recoveries without validation keep the usual FQ cleanup except for labels held by LM. The first implementation targets database-backed FQ with native validation. The [NodeHealth path](067-nodehealth-remediation-without-a-database.md) identifies a quarantine session rather than a database recovery event; how to acknowledge it is a separate implementation decision. Do not require a database event ID there.

## Rationale and alternatives considered

Request creation is too early: Kubernetes can store B before LM sees it. Waiting for B to pass is too late: validation readiness may require FQ's record to be absent. Registration is the point both components can observe without making FQ a second writer of the validation session.

## Consequences and verification

A delayed LM keeps the node gated longer.

### Rolling upgrades

Helm can update both Deployments in either order. An older LM can register B but still mistake the retained `quarantineHealthEvent` for an active fault and fail A. A Ready Pod from the old rollout is not enough.

For database-backed native validation with LM in the same release, add a `wait-for-lifecycle-manager` init container to FQ. It reads the Kubernetes API rather than patching LM in a Helm hook. LM must start independently of FQ. Skip this gate for disabled validation, custom validators and NodeHealth. Operators running LM separately must upgrade it first.

1. Require the validation controller to be enabled and LM to understand the pending handoff marker. Pass an explicit handoff flag to LM and check for it on the Ready Pods. An older binary must reject the unknown flag rather than become Ready. A chart label or image tag alone cannot establish compatibility with image overrides.
2. Wait for the LM Deployment to observe its current generation and for all desired replicas (at least one) to be updated and available. Check the Deployment's Pods as well: no previous revision may still be running, including terminating Pods.
3. On missing evidence or API errors, log the reason and retry with backoff. Do not start FQ on timeout. This requires namespace-scoped read access to the LM Deployment, ReplicaSets and Pods. If no previous FQ replica remains, a stalled LM rollout also delays new quarantines.

Test a single Helm upgrade with A running and zero retries. Start the new FQ Pod first, keep an old LM Pod terminating, then complete the LM rollout. FQ must wait until the old Pod exits, then start without a second upgrade. Recover B and verify that the handoff does not fail A. Repeat with LM first, an incompatible image override and denied API reads. Verify that deployments outside the gate's scope have no new startup dependency.

### Downgrades

The init container cannot stop an already running FQ from handing a recovery to an older LM. A direct rolling rollback across this protocol boundary is unsupported. Use a maintenance window because stopping FQ delays new quarantines.

1. Keep both compatible controllers running until pending handoffs and associated validations finish and LM releases their label snapshots.
2. Scale FQ to zero, prevent automatic reconciliation from restarting it and wait for all FQ Pods to exit. Recheck all affected Nodes for pending markers, unfinished handoffs and retained snapshots. If any remain or the check fails, keep the compatible LM, restart the compatible FQ and defer the downgrade.
3. Only then roll back to a release with the older FQ and LM. Never restart the newer FQ alongside the older LM.

Test a recovery arriving between the first check and FQ shutdown. The second check must catch the pending handoff before any older LM starts.

### Migration and recovery checks

**Label ownership.** No second label list is needed. For in-flight quarantines that lack a recorded baseline, do not infer ownership from a matching value. Preserve the label for operator review. Use dedicated keys because an identical rewrite by another controller is indistinguishable from the original write.

**Accidental rollback during handoff.** An older FQ may leave `quarantineHealthEvent` behind and an older LM may not release the label snapshot. Restore the compatible LM first, then the compatible FQ, and verify that they reconcile the pending request. Keep the node isolated if recovery or label ownership is uncertain.

With A running and zero retries, compare active quarantine, a valid pending handoff, and a same-device recurrence that invalidates it. Only the pending handoff should avoid a quarantine-induced failure under the default criteria. Verify delayed registration with one healthy event, restart, no-validation recovery and unchanged NodeHealth behavior.

In particular, let A's tests pass before B registers, with different tests for B. Run once with the default readiness criteria and once without the quarantine criterion: neither run may release early or require operator cleanup after both pass. Repeat with a real failed test to confirm the failure is preserved.

Verify that a second quarantine reusing the same label cannot remove it on recovery without validation. If LM holds X and FQ writes Y, restore X only while Y remains. An external write of Z or deletion between read and patch must survive the retry. Repeat with overlapping requests, finish the first request and restart LM. Only final release may remove the label. Test pre-existing identical and different values, a missing baseline and a conflicting Node update during release.

## References

- [ADR-049: Node Validation](049-node-validation.md) — only its quarantine handoff order is proposed for replacement.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
