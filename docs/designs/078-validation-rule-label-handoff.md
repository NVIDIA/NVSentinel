# ADR-078: Fault Management — Retain Rule Labels Through Validation

Status: Proposed for upstream review.

## Context

Fault-quarantine keeps taints and cordon when it creates a ValidationRequest, but removes rule labels. External controllers that use these labels can release isolation before validation completes. Issue #2523 reports this mismatch.

ADR-049 assigns validation gate release to lifecycle-manager. Labels need the same release contract as taints, without another coordination mechanism.

## Decision

Retain rule labels when fault-quarantine creates a ValidationRequest. Lifecycle-manager removes configured matches through the existing validation-session and scheduling-gate release path.

Configuration authorizes removal; lifecycle-manager does not track label ownership. Do not add ownership tokens, snapshots, or request-specific label state.

## Implementation

```mermaid
flowchart TD
    A[Last fault recovers] --> B{Create validation request?}
    B -->|No| C[Existing FQ cleanup]
    B -->|Yes| D[Retain labels, taints, and cordon]
    D --> E[Existing validation and readiness checks]
    E -->|Release permitted| F[Release configured gates in one version-protected Node patch]
    E -->|Release blocked| G[Retain gates]
```

- Add optional `schedulingGate.labels` entries with `key`, `value`, and `remove`. Delete only exact matches with `remove: true`.
- Default the label list to empty and `remove` to false. Lifecycle-manager does not create these labels.
- Validate keys and values with Kubernetes helpers at configuration load. Invalid entries prevent startup; empty values remain valid.
- Preserve existing failed-request, deletion, supersession, and session-end rules. FQ cleanup without validation remains unchanged.
- Protect metadata-only Node patches with optimistic locking. Retry conflicts with a live read and readiness evaluation.
- Count label removal in FQ only when FQ performs the cleanup, not when it retains labels for validation.

See [Validation Configuration](../configuration/validation.md#lifecycle-managerconfigschedulinggate) for configuration details.

## Rationale

- Labels and taints serve the same return-to-service decision and need one release point.
- Existing validation sessions and Kubernetes resource versions provide coordination without additional persisted state or dependencies.

## Consequences

### Positive

- Label-based isolation remains in place until the existing validation policy permits release.
- One scheduling-gate path releases labels, taints, and cordon.

### Negative

- Matching pre-existing labels are also removed. An external same-value write does not establish separate ownership.
- Missing removal configuration leaves labels on the node. Invalid label configuration prevents startup, even with `remove: false`.
- Version checks can add conflict retries. Atomicity covers one Node, not a batch or a Node and its ValidationRequest.

### Mitigations

- Configure removal only for dedicated isolation labels. Leave shared labels unconfigured or set `remove: false`.
- Keep the not-under-quarantine readiness criterion. Configure lifecycle-manager removal entries before enabling FQ validation.

## Alternatives Considered

- **Retain labels without an LM release setting:** rejected because labels can remain indefinitely.

## Notes

Verify configuration validity, exact matching, overlapping requests, failure and deletion paths, and idempotency. Use envtest to verify metadata-only conflicts with new quarantine and external value changes.

Existing manual cleanup and dry-run behavior remain unchanged. Label matching adds no per-label API call; fleet-scale performance requires separate validation.

## References

- [Issue #2523](https://github.com/NVIDIA/NVSentinel/issues/2523)
- [ADR-049: Node Validation](049-node-validation.md)
- [ADR-062: Release Quarantine Actions Only at Session End](062-fault-quarantine-release-at-session-end.md)
