# ADR-084: Fault Management — Hand off quarantine gates to node validation

Status: Proposed.

## Context

When a fault requires quarantine, fault-quarantine (FQ) records it in the Node's `quarantineHealthEvent` annotation and applies the cordon, taints, or labels configured by the rule. These restrictions stay in place until the last fault recovers ([ADR-062](062-fault-quarantine-release-at-session-end.md)). If the node needs validation before it can take workloads again, FQ creates a `ValidationRequest`. Lifecycle-manager (LM) runs the checks and decides when to release the configured scheduling restrictions ([ADR-049](049-node-validation.md)). Two things can go wrong during this handoff.

**The rule label can disappear while the taint is still in place ([#2523](https://github.com/NVIDIA/NVSentinel/issues/2523)).** Suppose a rule applies both a `NoSchedule` taint and the label `example.com/quarantined=true`. At handoff, FQ leaves the taint for LM to remove after validation, but removes the label itself. An external controller that excludes nodes by this label can now consider the node eligible, even though validation has not passed. Kubernetes still honors the taint for Pods that do not tolerate it.

Deferring removal only when FQ creates a request is not enough. Suppose validation still holds that label when a second quarantine uses it. The second fault recovers without requiring validation. If FQ now removes the label, the first validation loses its scheduling restriction.

**Creating a request does not mean LM has registered it ([#2593](https://github.com/NVIDIA/NVSentinel/pull/2593)).** Suppose request A is still running when a second fault on the same node recovers and requires validation. FQ creates request B and clears `quarantineHealthEvent`. B now exists in Kubernetes, but the Node's `validation-session` still lists only A. If A passes before LM registers B, LM sees no quarantine annotation and no other registered request. It may uncordon the node before B has run.

### Today: A releases the node before B runs

The diagrams show one node. `fault`, `pending` and `session` summarize `quarantineHealthEvent`, `nvsentinel.nvidia.com/pending-validation-handoff` and `validation-session`. B denotes the second fault and its request. The rule adds `example.com/quarantined=true` to a node without that key. Assume LM may remove the cordon and the `NoSchedule` taint when no hold remains.

```mermaid
sequenceDiagram
    participant FQ
    participant N as Node
    participant VR as ValidationRequest
    participant LM
    Note over N,VR: A Running, B recovers<br/>fault=B, pending=none, session=[A]<br/>quarantined=true, cordoned, taint present
    FQ->>VR: Create B
    FQ->>N: Clear fault and remove rule label
    Note over N,VR: B not yet registered<br/>fault=none, pending=none, session=[A]<br/>label absent, still cordoned and tainted
    LM->>N: A passes, remove A and release gates
    LM->>VR: Mark A Succeeded
    Note over N,VR: B has not run<br/>fault=none, pending=none, session=empty<br/>label absent, uncordoned, taint absent
```

## Decision

Before creating a `ValidationRequest` for fault B, FQ marks the current quarantine as recovered and awaiting handoff using a new Node annotation, `nvsentinel.nvidia.com/pending-validation-handoff`. The annotation holds one entry per pending handoff. FQ adds B's entry with the Node UID, the quarantine session ID, the recovery event ID, the name it will use for the request and the state `creating`.

For example, before FQ creates the request for `gpu-node-17`, the annotation could look like this:

```yaml
metadata:
  name: gpu-node-17
  annotations:
    nvsentinel.nvidia.com/pending-validation-handoff: |
      {
        "entries": [
          {
            "nodeUID": "907ce91c-03c4-4c1d-841d-728aaaf197a1",
            "quarantineSessionID": "q-42",
            "recoveryID": "675e9c52a0f31d0e1c0a6001",
            "requestName": "validate-gpu-node-17-q42",
            "state": "creating"
          }
        ]
      }
```

Once FQ confirms that request B exists, it adds the request UID and applied label records to B's entry, sets its state to `confirmed` and clears `quarantineHealthEvent` for that quarantine in the same Node update. The pending entry keeps the node cordoned and tainted. In one Node update, LM adds B to `validation-session`, merges B's label records into its per-node snapshot and removes B's pending entry.

If a new fault arrives before FQ confirms B, FQ sets B's entry to `suspended`. Once all outstanding faults clear, FQ records the new recovery ID alongside the original one and sets the state back to `creating`.

This changes the handoff in [ADR-049](049-node-validation.md): the marker prevents release without treating a recovered fault as a failed check.

### Proposed: the marker holds the node until LM registers B

```mermaid
sequenceDiagram
    participant FQ
    participant N as Node
    participant VR as ValidationRequest
    participant LM
    Note over N,VR: A Running, B recovers<br/>fault=B, pending=none, session=[A]<br/>quarantined=true, cordoned, taint present
    FQ->>N: Mark this recovery before creating B
    Note over N,VR: fault=B, pending=[B creating], session=[A]<br/>B has no request UID yet
    FQ->>VR: Create B
    LM->>N: A passes during creation, keep gates closed
    N-->>LM: Matching recovery, defer release without failing A
    FQ->>N: Record B's UID and labels, clear only the recovered fault
    Note over N,VR: fault=none, pending=[B confirmed], session=[A]<br/>quarantined=true, cordoned, taint present
    LM->>N: Retire A but keep gates for B
    LM->>VR: Mark A Succeeded and verify B
    LM->>N: Register B, merge labels and clear B's marker in one patch
    Note over N,VR: B Pending, then Running<br/>fault=none, pending=none, session=[B]<br/>quarantined=true, cordoned, taint present
    LM->>N: B passes, no other holds, release gates and snapshot
    LM->>VR: Mark B Succeeded
    Note over N,VR: fault=none, pending=none, session=empty<br/>label absent, uncordoned, taint absent
```

## Implementation

The first implementation covers database-backed FQ with native validation. Custom validators and the [NodeHealth path](067-nodehealth-remediation-without-a-database.md) keep their existing behavior. NodeHealth does not require a database recovery ID.

### Transferring the hold

1. FQ evaluates the whole quarantine session. If an earlier fault required a test, include it even if the last fault required none. If no validation is needed, clean up only this quarantine's restrictions, respecting labels held by pending or registered requests.
2. Before creating B, FQ writes a `creating` entry with the Node UID, quarantine session ID, recovery ID and deterministic request name. Keep the recovered record. Retry an uncertain create with that identity after restart only while the entry is still `creating`.
3. Verify B's Node owner and original recovery identity. Confirm only if the entry is still `creating` and the current recovery ID matches the one this attempt started with. In one patch, record B's UID and applied labels, mark the entry `confirmed` and clear only the matching recovered record. Never clear a newer fault. FQ does not wait for LM.
4. LM watches Node markers and requests and reconciles existing markers on startup. Before claiming the node for B, check the current marker even if the default quarantine criterion is disabled. While B is `creating` or `suspended`, leave the request Pending without consuming a retry. Once confirmed, LM registers B, merges its label records and removes only B's marker in one patch. LM alone writes `validation-session`.
5. During running checks and final release, only a valid `creating` entry matching the entire recovered quarantine on the same Node snapshot exempts that record from the default quarantine check. Defer release without failing A or consuming a retry. Unmatched faults, other readiness failures, failed tests and timeouts retain normal handling. Never release gates while any quarantine, pending entry or session hold remains, even on request deletion or without the default criterion. Guard each transition with the Node's `resourceVersion` and recheck on conflict.

### A new fault before confirmation

If fault C arrives before FQ confirms B, FQ changes B's entry from `creating` to `suspended` in the same Node patch that records C. This suspends the handoff, not the ValidationRequest. Keep B's original identity, request UID if known, and label history. A late create response cannot confirm B or hide C. Running requests still see C as a real fault.

Only a fresh recovery covering all outstanding faults can resume the handoff. FQ records that recovery separately from B's original identity, returns the entry to `creating` and rechecks the session's tests. Reuse the matching unstarted B, or finish creating it under its original name if creation was interrupted. If C adds tests, also protect the aggregate request before clearing quarantine. Confirm both requests so neither stays Pending indefinitely. This may repeat a test but cannot skip one.

### Rule labels across quarantines

FQ rules are the only source of rule labels.

1. Before first applying a key, FQ records whether it existed and its original value alongside the winning rule value in `quarantineHealthEventAppliedLabels`. Capture this in the same version-checked Node update as the label. Retries and later rule matches must not replace the original value.
2. When FQ confirms a handoff, it saves the label records and request identity in `nvsentinel.nvidia.com/validation-rule-labels` in the same patch. This snapshot survives removal of the pending entry by an older LM. At registration, LM verifies the identity, merges the records and retires only that request's saved identity. Preserve the earliest baseline and latest applied value in quarantine order, even if requests reconcile out of order. Never recompute them from current rules.
3. If a later quarantine changes a held value and recovers without validation, FQ restores the held value only if the key still has the value that quarantine wrote. Preserve external edits and deletions. Guard the patch with the Node's `resourceVersion` and repeat the comparison after a conflict. If the later quarantine requires validation, transfer the new winning value while preserving the original baseline. Finishing one request must not discard the snapshot while another hold remains.
4. At final release, LM removes keys that FQ introduced and restores pre-existing values. Skip keys whose current value no longer matches the handed-off value. Remove the snapshot in the same `resourceVersion`-guarded Node patch as the permitted taint and cordon changes. If quarantine still blocks release, retain the snapshot and recheck on Node updates, even if no further request is created.
5. If an operator deletes the last successful request while it waits for a new quarantine to end, LM sets `cleanupPending` in the snapshot as it removes the session entry. Node updates then trigger label cleanup without that request. Recheck readiness and all holds before restoring only the labels. A new registration or manual quarantine cancellation clears the retry flag.

## Rationale and alternatives considered

Using the fault record as a hold until registration makes a recovered node look faulty to an older LM. Blocking FQ startup on LM readiness delays new quarantines during an LM outage. A separate marker lets FQ keep processing faults while LM owns the decision to release gates.

## Consequences and verification

### Rolling upgrades

We accept two risks during a mixed-version rollout. An older FQ emits no marker. An older LM ignores the marker and can release A's gates before registering B. Reconciliation cannot undo scheduling that already occurred.

Before new FQ confirms B, an older LM can also mistake the retained `quarantineHealthEvent` for an active fault. During validation, A's attempt follows the existing retry policy. At final release, a failed readiness check marks A Failed with `ReleaseBlocked`. Upgrading LM does not turn that failure into success.

The exposure lasts until both controllers are upgraded, including if the rollout stalls. Operators who need to avoid running new FQ with old LM should finish upgrading LM first.

LM v1.38.0 consumes the marker without saving label records. On upgrade, use the confirmed marker or the pending identity in the label snapshot. Verify the Node and request UIDs, recovery identity and tests before acting. If the old LM already removed both the marker and the successful request's session entry, restore only eligible labels. Do not undo a later cordon or taint. Handle terminal requests before the usual test-object cleanup:

- **Pending or running:** complete the normal transfer, even if the older LM already registered the request.
- **Succeeded:** do not rerun or re-register B. Merge its label records, retire any stale registration for B and clear its marker in one guarded patch. Apply normal release checks in that patch. If another hold remains, keep the snapshot until final release.
- **Failed:** preserve the failed validation hold and label records before retiring the marker. Never treat completion alone as success.
- **Missing, mismatched or unreadable:** keep the hold. Retry transient errors and surface unresolved identities for operator review. A same-name replacement is not proof of success.

#### Old LM completed B before the upgrade

This example isolates marker cleanup. No other request or fault is active, and the rule label has not changed.

```mermaid
sequenceDiagram
    participant FQ as New FQ
    participant N as Node
    participant VR as ValidationRequest
    participant Old as Old LM
    participant New as New LM
    FQ->>N: Record B's recovery as creating
    FQ->>VR: Create B
    FQ->>N: Confirm B and save label records, clear recovered fault
    Old->>N: Register B and consume the marker
    Note over N,VR: B Running<br/>fault=none, pending=none, session=[B]<br/>label snapshot retains B's identity
    Old->>N: B passes, remove B and release cordon and taint
    Old->>VR: Mark B Succeeded
    Note over N,VR: fault=none, pending=none, session=empty<br/>quarantined=true, uncordoned, taint absent
    New->>N: Find B in the label snapshot on startup
    New->>VR: Check identity and result
    VR-->>New: Matching B already Succeeded
    New->>N: Recheck holds, clear snapshot and remove unchanged label
    Note over N,VR: B stays Succeeded, no rerun<br/>fault=none, pending=none, session=empty<br/>label absent, uncordoned, taint absent
```

Test both rollout orders. With new FQ and old LM, let the old LM complete B before the new LM starts. Restart LM without sending another health event. Verify that a matching success clears the marker exactly once, restores eligible labels and never releases a newer quarantine. Repeat with a failed request, a replacement UID and a second restart.

### Downgrades

Rolling downgrades across this protocol boundary are unsupported: older controllers can discard the original label values. Let all affected quarantines, handoffs and validation sessions finish with compatible controllers. Stop FQ and keep it stopped while rechecking every affected Node. Do not start an older LM or FQ unless the check confirms that no active quarantine, pending handoff, validation session, label baseline or snapshot remains.

An accidental rollback can leave a node cordoned or labels stale, or allow premature scheduling. Restore compatible controllers and verify the fault, request identity and gate ownership before manually correcting residual restrictions. Keep uncertain nodes isolated.

### Migration and recovery checks

**Label ownership.** No second label list is needed. For in-flight quarantines that lack a recorded baseline, do not infer ownership from a matching value. Preserve the label for operator review. Use dedicated keys because an identical rewrite by another controller is indistinguishable from the original write.

With A running and zero retries, pause FQ after creating B but before confirmation. A must not fail or release gates, and B must not start. Restart FQ before and after creation and verify that one recovery produces one request. Test overlapping pending entries, no-validation recovery and unchanged NodeHealth behavior.

Inject a same-device fault C before confirmation. Let LM observe B first, then repeat with the suspension observed first. Restart while suspended and replay the old recovery and create response. Neither may start B or mask C. After a fresh recovery, verify reuse of B with unchanged tests and completion of both requests when C adds tests. Repeat without the default quarantine criterion.

In particular, let A's tests pass before B registers, with different tests for B. Run once with the default readiness criteria and once without the quarantine criterion: neither run may release early or require operator cleanup after both pass. Repeat with a real failed test to confirm the failure is preserved.

Verify that a second quarantine reusing the same label cannot remove it on recovery without validation. If LM holds X and FQ writes Y, restore X only while Y remains. An external write of Z or deletion between read and patch must survive the retry. Repeat with overlapping requests, finish the first request and restart LM. Only final release may remove the label. Test pre-existing identical and different values, a missing baseline and a conflicting Node update during release.

## References

- [ADR-049: Node Validation](049-node-validation.md) — only its quarantine handoff order is proposed for replacement.

Implementation discussions: [handoff order (#2593)](https://github.com/NVIDIA/NVSentinel/pull/2593) and [rule labels (#2591)](https://github.com/NVIDIA/NVSentinel/pull/2591).
