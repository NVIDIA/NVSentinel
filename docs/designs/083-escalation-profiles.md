# ADR-083: Fault Management — Escalation Profiles for Remediation

Status: Proposed (tracking issue [#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)). Supersedes the [Escalation ladder](070-vendor-neutral-core.md#escalation-ladder) section of ADR-070, and answers its open question [Who owns the escalation ladder?](070-vendor-neutral-core.md#who-owns-the-escalation-ladder).

## Table of Contents

1. [Context](#context)
   - [How a fault is repaired today](#how-a-fault-is-repaired-today)
   - [Constraints](#constraints)
   - [Possible designs](#possible-designs)
2. [Decision](#decision)
   - [What the operator configures](#what-the-operator-configures)
   - [What happens when a repair fails](#what-happens-when-a-repair-fails)
3. [Implementation](#implementation)
   - [Profiles](#profiles)
   - [Selecting a profile](#selecting-a-profile)
   - [Detecting the three signals](#detecting-the-three-signals)
   - [Starting the next tier](#starting-the-next-tier)
   - [State and watches](#state-and-watches)
   - [Clearing](#clearing)
   - [Changes in other components](#changes-in-other-components)
   - [Backwards compatibility](#backwards-compatibility)
4. [Rationale](#rationale)
5. [Consequences](#consequences)
   - [Positive](#positive)
   - [Negative](#negative)
   - [Mitigations](#mitigations)
6. [Alternatives Considered](#alternatives-considered)
7. [Notes](#notes)
8. [References](#references)

## Context

A health event names one action. When that action does not fix the fault, NVSentinel has no next repair to try. Operators want an ordered set of repairs instead, for example a GPU reset, then a power cycle, then a support ticket ([#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)). This ADR calls each repair in that order a tier.

### How a fault is repaired today

```mermaid
flowchart LR
    HM[Health monitor] -->|unhealthy event: action A,<br/>later the healthy event| PC[platform-connectors]
    PC --> Store[(Event store)]
    Store --> FQ[fault-quarantine<br/>cordon]
    Store --> ND[node-drainer<br/>drain for action A]
    Store --> FR[fault-remediation<br/>CR for action A]
    FR --> CRC[CR controller<br/>for example janitor]
    CRC -->|condition True / False| FR
    FR -->|fault persists after<br/>maxRemediationAttempts| Stop([remediation-failed:<br/>operator takes over])
    FQ -.->|healthy event clears the fault,<br/>after a full drain| VR[ValidationRequest]
    VR -.->|Failed| Hold([node held for operator])
```

Three facts about this flow shape the design:

- **One event, one action, one drain.** node-drainer decides the drain from the event's action before fault-remediation runs. A GPU reset can drain only the pods of that GPU ([ADR-071](071-device-scope-from-configuration.md)).
- **A CR reports whether the repair ran, not whether the fault is gone.** fault-remediation reads one condition of each CR, named by `completeConditionType`: `True` is success, `False` is failure. The CR controller retries transient errors inside the CR, so `False` means it gave up. For example, a GPU reset can complete, and the fault that it was meant to fix can still be there.
- **Two checks can show that the fault is gone.** The monitor sends a healthy event. Then, if the fault matches a validation rule set of fault-quarantine and the node was fully drained, fault-quarantine creates a ValidationRequest ([ADR-049](049-node-validation.md)) with the tests of that rule set. Today a failed ValidationRequest holds the node for an operator.

So a tier of an escalation can fail in three ways, and each is visible at a different time:

```mermaid
flowchart LR
    S([Tier starts]) --> CR{CR result}
    CR -->|False| F1[["Signal 1: repair failed"]]
    CR -->|True| M{Monitor reports<br/>healthy within timeout?}
    M -->|no| F2[["Signal 2: fault persists"]]
    M -->|yes| V{Validation<br/>rule matches and<br/>full drain?}
    V -->|no| OK([Fixed])
    V -->|yes| VR{ValidationRequest}
    VR -->|Succeeded| OK
    VR -->|Failed| F3[["Signal 3: validation failed"]]
```

### Constraints

Any design must answer these questions. Each answer is a constraint on the design.

1. **Does each tier go through quarantine, drain and remediation again?** Yes. A full-node repair must not run after the partial drain of a device repair. fault-remediation already rejects a CR whose repair reaches beyond the drain.
2. **Who owns the policy?** The operator. The monitor reports the fault, and the operator decides how to repair it. The order of repairs can differ by node group, for example a power cycle on bare metal and a VM replacement on a VM, and the monitor does not know the node group. The operator must be able to change the order in one place, without changing monitors. A protobuf field can never be removed, so policy must not go into the schema.
3. **What moves a fault to the next tier?** The three signals. The CR result and the validation result are definitive. The other signal, the monitor still reporting the fault a set time after the CR succeeded, is only a fallback, because a monitor can be slow to report a device healthy.
4. **What can the design rely on?** Only the core. janitor is a plugin, CR kinds are configurable, and an external orchestrator ([ADR-040](040-external-remediation-request.md)) is optional. The design can rely only on the CR condition that fault-remediation already reads.
5. **Does it work in Kubernetes mode?** Yes. With the datastore of [ADR-067](067-nodehealth-remediation-without-a-database.md), there is no event store to query, and the health-events-analyzer does not run. State must live on the Node.
6. **How do modules coordinate?** Through shared state, never by calling each other. They read and write health events in the event store, or NodeHealth in Kubernetes mode, Node annotations and conditions, and custom resources such as maintenance CRs and ValidationRequests.
7. **Does it scale to large fleets?** It must. Watches use informers, with no polling and no API calls in a loop.
8. **How many nodes can it disrupt at once?** A bounded number. The fault-quarantine circuit breaker counts nodes that it cordons. An escalation runs on a node that is already cordoned, so the breaker does not limit it, and the design needs its own limit.
9. **What changes for installs that do not use it?** Nothing. It is off by default.

### Possible designs

| Design | Own drain per tier? | Operator owns policy? | Acts on all three signals? | Needs only the core? | Works in Kubernetes mode? |
|---|---|---|---|---|---|
| A. fault-remediation moves to the next action in the same event (ADR-070) | ✗ | ✗ | ✓ | ✓ | ✓ |
| B. fault-quarantine picks the tier before the drain, in the event status | ✓ | ✓ | ✗ | ✓ | ✓ |
| C. health-events-analyzer rules | ✓ | ✓ | ✗ | ✓ | ✗ |
| D. Only an external orchestrator, through ExternalRemediationRequest | ✓ | ✓ | ✓ | ✗ | ✓ |
| E. fault-remediation publishes the next tier as a new event | ✓ | ✓ | ✓ | ✓ | ✓ |
| F. A controller in lifecycle-manager publishes the next tier as a new event | ✓ | ✓ | ✓ | ✓ | ✓ |

Every design can meet constraints 6 to 9, so the table leaves them out.

- **A**: the health event carries the list of repairs, and fault-remediation moves to the next repair when one fails. The next repair runs without its own drain, so a power cycle can run when only one GPU was drained. The monitor also sets the list, so the operator cannot change the policy in one place.
- **B**: fault-quarantine picks the next repair when it quarantines the node, and writes it in the event status. node-drainer and fault-remediation then read the action from that status instead of from the event. fault-quarantine does not see CR or validation results, so it cannot tell that a repair failed.
- **C**: a health-events-analyzer rule sees the repeated fault in the event store and publishes an event with the next repair. The store does not hold CR or validation results, so the rule can only count repeats. Kubernetes mode has no event store, and the analyzer does not run there.
- **D**: NVSentinel hands the node to an external system through an ExternalRemediationRequest, and that system decides the next repair. Installs without such a system get no escalation. A profile can still use it as its last tier.
- **E**: when a repair fails, fault-remediation publishes a new health event with the next repair. It meets the constraints, but fault-remediation would then feed its own input. It would also need new watches on ValidationRequests and Nodes, and its own publisher, token and allowlist entry.
- **F**: a controller in lifecycle-manager watches for the three signals and publishes a new health event with the next repair. lifecycle-manager already publishes health events, owns ValidationRequests and watches Nodes, so the controller reuses what is already there.

## Decision

Design F. lifecycle-manager gets an escalation controller, off by default.

### What the operator configures

- A **profile** is a named, ordered list of repairs in the controller's configuration, for example a GPU reset, then a power cycle, then a support ticket. Each repair in the list is a tier.
- **Rule sets** pick the profile for a fault, by the event and the node, in the format of [ADR-064](064-node-and-device-selection.md). If no rule set matches, the controller uses the profile that the event names in its `escalationProfile` metadata key. A monitor or an override ([ADR-021](021-health-event-property-overrides.md)) can set that key. The event never carries the list of repairs.

### What happens when a repair fails

1. A tier fails on the first of three signals: its CR fails, the monitor still reports the fault `timeout` after the CR succeeded, or the post-remediation ValidationRequest fails.
2. The controller publishes a new health event with the action of the next tier. The event goes through quarantine, drain and remediation like any other, so the next repair gets its own drain and CR.
3. A tier with `CONTACT_SUPPORT`, or with an action that creates an ExternalRemediationRequest, is the last tier. The node then stays with the operator or the external system.

For a fault under a profile, a failed ValidationRequest starts the next tier, instead of holding the node for an operator. This changes ADR-049 only for those faults. Other failed ValidationRequests still hold the node.

## Implementation

### Profiles

```yaml
lifecycle-manager:
  controllers:
    escalation:
      enabled: false
      maxConcurrentNodes: 10
      profiles:
        gpu-device:
          tiers:
            - action: COMPONENT_RESET
            - action: RESTART_BM
              timeout: 45m
            - action: CONTACT_SUPPORT
      ruleSets:
        - name: gpu-device-reset
          priority: 0
          match:
            all:
              - kind: HealthEvent
                expression: 'action == "COMPONENT_RESET" && event.componentClass == "GPU"'
          escalation:
            profile: gpu-device
```

```mermaid
flowchart LR
    R[COMPONENT_RESET<br/>GPU drained] -->|CR failed or fault persists| B[RESTART_BM<br/>full drain]
    B -->|CR failed, fault persists<br/>or validation failed| C([CONTACT_SUPPORT<br/>operator])
    B -.->|or a custom action| E([ExternalRemediation-<br/>Request<br/>external system])
```

- **Actions.** Each tier names an action, either a standard action such as `COMPONENT_RESET` or the name of a custom action. The chart fails if the action has no `maintenance.actions` entry. `CONTACT_SUPPORT` needs no entry.
- **One equivalence group per tier.** fault-remediation counts repair attempts per equivalence group, so two tiers in one group would share a count. The chart fails if two tiers of a profile use the same group.
- **Where a fault starts.** A fault starts at the tier whose action matches the event's action. For example, a fault with `RESTART_BM` starts at the second tier of `gpu-device`. If no tier matches, the fault does not escalate, and the controller logs it and increments a metric.
- **Device tiers.** The escalated event keeps the entities of the original fault, for example one GPU. So a tier that repairs one device must repair the same kind of device as the tier before it. A full-node tier can follow any tier.
- **Timeout.** `timeout` defaults to 45 minutes. Set it longer than the monitor needs to report the device healthy after a repair. Otherwise a repair that worked still escalates.
- **Validation tests.** A profile does not list tests. The validation rule sets of fault-quarantine already say which tests show that a fault is gone, and escalation uses the same rule sets.

The chart ships the `gpu-device` profile and its rule set with the NVIDIA plugin.

### Selecting a profile

Escalation rule sets have the same format as the rule sets of node-drainer and fault-remediation. Each one either names a profile, `escalation: {profile: gpu-device}`, or turns escalation off for the faults it matches, `escalation: {stop: true}`. A rule can match on the event, for example its action and component class, and on the node, for example bare metal or VM. So an operator can give bare-metal nodes a power cycle after a GPU reset, and VM nodes a VM replacement.

The controller selects a profile once, when a fault first fails:

1. It evaluates the rule sets in order of `priority`, and the first one that matches wins. If a rule set before the winner cannot be evaluated, the controller tries again later, so a lower-priority rule set never wins because of an error.
2. If no rule set matches, it uses the profile that the event names in `escalationProfile`. The default is a metadata key, not a new `HealthEvent` field, because the profile name is policy and a protobuf field can never be removed. A key also needs no matching NodeHealth field, and it can be retired later without breaking older monitors.
3. If that gives no profile, or the name is unknown, the fault does not escalate. The controller logs it and increments a metric.

Later tiers follow the profile and tier in the controller's record, without evaluating the rule sets again.

Rules read the event from the controller's own copy, because fault-quarantine removes its annotation before a ValidationRequest can fail. The controller copies each event when its fault enters the quarantine annotation. When it starts, it copies the entries that are already there. If it has no copy of a fault, a failed ValidationRequest holds the node for an operator. Rules read the Node from the informer cache. CEL reads enum fields as numbers, so rules get an `action` variable with the action's name.

### Detecting the three signals

```mermaid
sequenceDiagram
    participant FR as fault-remediation
    participant CRC as CR controller
    participant N as Node annotations
    participant FQ as fault-quarantine
    participant VR as ValidationRequest
    participant EC as escalation controller
    FR->>CRC: create CR for the tier
    CRC-->>FR: condition False (gave up)
    FR->>N: group result: Failed
    N-->>EC: signal 1
    Note over EC,N: or: result Succeeded, and the fault<br/>is still in the quarantine annotation<br/>after timeout (signal 2)
    FQ->>VR: fault cleared: create ValidationRequest
    VR-->>EC: phase Failed (signal 3)
    EC->>EC: next tier: publish a new event
```

1. **The CR failed.** fault-remediation adds `result` and `completedAt` to each equivalence group in its `latestFaultRemediationState` annotation when the CR reaches a terminal condition. The controller matches the fault's effective equivalence group, which includes the entity for a device action, and uses only a result whose `completedAt` is after the start of the tier. The CR controller has already retried inside the CR, so one failed CR fails the tier.
2. **The fault persists.** The CR succeeded, and the monitor's entry is still in the fault-quarantine annotation `timeout` after `completedAt`.
3. **Validation failed.** The monitor reported the fault healthy, fault-quarantine ended the session and created a ValidationRequest, and its phase is `Failed`. This signal exists only for a tier with a full drain, because fault-quarantine creates a ValidationRequest only after one. Device-level tiers rely on signals 1 and 2.

If a tier has no CR result, for example because a fault-remediation rule set stopped the action, the controller does not escalate. It logs the fault and increments a metric. Without a definitive signal, it does nothing.

### Starting the next tier

```mermaid
sequenceDiagram
    participant EC as escalation controller
    participant PC as platform-connectors
    participant S as Event store or NodeHealth
    participant FQ as fault-quarantine
    participant ND as node-drainer
    participant FR as fault-remediation
    EC->>EC: take the node claim lease, check maxConcurrentNodes
    EC->>PC: event: action of tier k+1, agent lifecycle-manager
    PC->>S: write the event
    S-->>FQ: read: own annotation entry, AlreadyQuarantined or a new session
    S-->>ND: read: drain for the new action
    S-->>FR: read: after the drain, create the CR of tier k+1
```

**The escalated event** is a copy of the fault's event with these changes:

| Field | Value |
|---|---|
| `agent` | `lifecycle-manager` |
| `recommendedAction`, `customRecommendedAction` | The action of the next tier |
| `id` | A new ID |
| `generatedTimestamp` | The time of publishing |
| `metadata` | Sets `escalationProfile`, adds `escalationTier` and `escalatedFrom` with the monitor's agent and action, and adds all three keys to `keepMetadata` |

fault-quarantine keys each annotation entry by agent, check, entity and other fields, so the escalated event gets its own entry. With the monitor's agent, each new monitor event would write the original action back into the shared entry. When the controller is on, the fault-quarantine chart renders a rule set that matches `agent == "lifecycle-manager"` with a non-empty `escalationProfile`, like the bundled MaintenanceRequest rule set.

**A lost publish.** A tier starts when the fault-quarantine annotation has an entry with the fault's key and the tier's `escalationTier`. The fault's key is the quarantine key of the monitor's entry without the agent: its component class, check, entities and error code. fault-quarantine replaces the event ID with the ID of the store record, so the controller does not match by ID. If the entry is not there within 5 minutes, the controller publishes the event again. A late duplicate has the same quarantine key, so it updates that entry and does not start or advance the tier again.

**After a failed validation**, the fault-quarantine annotation is gone, so the controller publishes from the copy of the event in its own record. fault-quarantine starts a new session. When the new entry is in the fault-quarantine annotation, the controller deletes the failed ValidationRequest. Deleting a ValidationRequest skips it, so it does not block the uncordon at the end. The escalation record keeps its name and failure reason. The request does not say which fault's test failed, so the controller escalates only when the session had one fault, and that fault has a profile. Otherwise the node stays with an operator.

**Earlier tiers stop.** The monitor keeps sending events with the original action. fault-remediation skips an event whose fault the escalation annotation has moved past the event's action, so it does not run the old tier again.

**Handoff tiers** do not time out. After `CONTACT_SUPPORT`, the node stays with the operator. After an ExternalRemediationRequest tier, the external system owns the node, and the controller does not publish for a node with the release taint `nvsentinel.nvidia.com/external-remediation`.

**Several faults on one node.** The controller tracks each fault on its own. If two faults reach a full-node tier, fault-remediation holds the second event while a CR of the same equivalence group runs, and the result of that CR closes it. janitor also takes a per-node lock for each reboot, terminate and GPU reset. CRs of different equivalence groups that a CR controller other than janitor handles can still run at once, as they can today.

**A limit for the fleet.** `maxConcurrentNodes` limits how many nodes can be in a tier after the first. At the limit, the controller waits and increments a metric. Handoff tiers do not count.

**Node claim.** Before it publishes, the controller takes the per-node claim lease that the MaintenanceRequest and ValidationRequest controllers share. Planned maintenance wins.

### State and watches

The controller keeps one record for each fault in its node annotation, `nvsentinel.dgxc.nvidia.com/escalation`, keyed by the fault's key. A record holds the profile, the current tier, the tier's start time and a copy of the fault's event. The record survives restarts and leader changes, and it stays while a ValidationRequest of the node's validation session is pending or running.

The controller shares lifecycle-manager's Node informer. A predicate enqueues only Nodes with the `dgxc.nvidia.com/nvsentinel-state` label, a validation session, or an escalation annotation. The controller reads the annotations from the cache and ValidationRequests from lifecycle-manager's own cache, with no API calls in a loop. The cache drops `managedFields` from Nodes to reduce memory.

### Clearing

```mermaid
sequenceDiagram
    participant HM as Health monitor
    participant PC as platform-connectors
    participant S as Event store or NodeHealth
    participant FQ as fault-quarantine
    participant N as Node annotations
    participant EC as escalation controller
    Note over N: two entries for the fault: the monitor's,<br/>and lifecycle-manager's with the current tier
    alt the monitor reports the fault healthy
        HM->>PC: healthy event
        PC->>S: write the event
        S-->>FQ: read
        FQ->>N: remove the monitor's entry
        N-->>EC: the monitor's entry is gone
    else after a failed validation, the monitor's entry is already gone
        N-->>EC: the CR of the new tier succeeded
    end
    EC->>PC: healthy event, agent lifecycle-manager
    PC->>S: write the event
    S-->>FQ: read
    FQ->>N: remove the escalated entry, end the session
    Note over FQ: creates a ValidationRequest<br/>if a validation rule set matches
    EC->>N: delete the escalation record when the node<br/>returns to service or validation succeeds
```

The controller clears its entry with a healthy event for that entry, with the same key. When it does that depends on the case:

- **The monitor reports the fault healthy.** The monitor's entry leaves the fault-quarantine annotation, and the controller clears its own entry. If the CR of the tier is still running, the controller waits until it finishes, so the node is not released during a repair. If the tier has no CR yet, the controller clears at once, and node-drainer stops the drain.
- **After a failed validation.** The monitor's entry is already gone, because fault-quarantine creates a ValidationRequest only after every entry has cleared. The controller clears its entry when the CR of the new tier succeeds, and the next ValidationRequest checks the repair.
- **An operator ends the quarantine.** The controller publishes nothing.

When no entries are left, fault-quarantine ends the session. The controller deletes its record when the node returns to service or the post-remediation ValidationRequest succeeds, or at once if an operator ended the quarantine.

### Changes in other components

- **fault-remediation** records `result` and `completedAt` for each equivalence group, and skips events of a tier that the escalation has moved past.
- **platform-connectors**: deduplication must not treat an escalated event of a deduplicated check, such as `SysLogsXIDError`, as a repeat of the monitor's event. Otherwise fault-quarantine never sees it. [#2697](https://github.com/NVIDIA/NVSentinel/issues/2697) adds `recommendedAction` and `customRecommendedAction` to the key. An event or override that sets `escalationProfile` also gets it in `keepMetadata`, so Kubernetes mode keeps it.
- **fault-quarantine** selects validation tests for an escalated event with the agent and action in `escalatedFrom`. The validation rule sets then select the same tests as for the monitor's event, including the test that failed. It also compares the effective action, not only `recommendedAction`, when it decides whether an event replaces an existing entry. Today an entry that moves between two custom actions keeps the old one.
- **data-models** documents the three metadata keys in the comments of `HealthEvent`. No field changes.
- **commons** adds the `escalation` outcome and the `action` CEL variable.
- **lifecycle-manager** adds the controller, its flag and its configuration. In the chart, the projected token, the allowlist entry and the socket mount follow "any controller that publishes is on".

### Backwards compatibility

The controller is off by default. The event schema does not change, and the new metadata keys, annotation fields and metrics are additive. Without `result` and `completedAt` from an older fault-remediation, signals 1 and 2 are missing, and signal 3 still works. The chart releases all components together, so an operator turns the controller on after the upgrade.

## Rationale

- **Safety.** Every tier goes through quarantine, drain and the scope check. The controller acts only on a definitive signal, and `maxConcurrentNodes` limits disruptive tiers across the fleet.
- **Fast and correct escalation.** A failed CR or a failed validation starts the next tier at once. The timeout is only the fallback.
- **The operator owns the policy.** Profiles and rule sets change in one place, and rule sets come before the profile that a monitor names.
- **Reuse.** The controller reuses the publisher and node claim of the MaintenanceRequest controller, the rule set format of node-drainer and fault-remediation, and the validation rule sets and ValidationRequests of fault-quarantine.
- **It works with external orchestrators.** A profile can try the cheap repairs in NVSentinel and then hand the node to an external system.

## Consequences

### Positive

- Monitors stay simple: they report a fault and one action, and can name a default profile.
- Each tier has its own event, source and drain, so the event history shows each tier.

### Negative

- Escalation needs lifecycle-manager.
- Escalation depends on the CR condition. A CR controller that reports success for a failed repair, as janitor once did for GPU resets (#2293), hides signal 1. Signals 2 and 3 still catch the fault, later.
- Device-level tiers have no validation signal, because validation needs a full drain.
- During a later tier, the node can show `remediation-failed` from the first tier. Operators can mistake an escalation in progress for a node that needs them.
- A fault that comes back in a later quarantine session, after a validation succeeded, starts the profile from the beginning.
- If an operator turns the controller off while an escalation is open, nothing clears the escalated entry.

### Mitigations

- The documentation states the CR condition contract for each CR kind, and explains how to size the timeout.
- The escalation annotation and metrics show the profile, rule set, tier and signal of each node. The documentation tells operators to check the annotation before they act on `remediation-failed`.
- In database mode, the `MultipleRemediations` analyzer rule covers faults that come back across sessions. An external orchestrator can track repeat failures by a stable hardware ID.
- Before turning the controller off, wait until no node has an escalation annotation.

## Alternatives Considered

The designs that were considered and rejected, A to E, are compared in [Possible designs](#possible-designs).

## Notes

- **Non-goals:** escalation across quarantine sessions after a successful validation, and repairs that cover more than one node, such as a rack.
- **A retry contract in the CR.** The CR condition says only success or failure. A later change can add a reason that says whether the failure is permanent, so a profile can skip tiers that cannot help.
- **Names.** The annotation and metadata keys use the existing `nvsentinel.dgxc.nvidia.com` prefix. [#2423](https://github.com/NVIDIA/NVSentinel/issues/2423) covers neutral names.

## References

- [ADR-070: Vendor-Neutral Core and Vendor Plugins](070-vendor-neutral-core.md), whose escalation ladder section this record supersedes
- [ADR-049: Node Validation](049-node-validation.md), whose recommendation for failed validations this record changes for faults under a profile
- [ADR-071: Device Scope for Partial Drains and Scoped Remediation](071-device-scope-from-configuration.md)
- [ADR-064: Node and Device Selection in Each Component](064-node-and-device-selection.md)
- [ADR-067: Kubernetes-Native Remediation Without a Database](067-nodehealth-remediation-without-a-database.md)
- [ADR-051: MaintenanceRequest](051-maintenance-request.md)
- [ADR-040: External Remediation Request](040-external-remediation-request.md)
- [#2359: Escalation ladder support](https://github.com/NVIDIA/NVSentinel/issues/2359)
- [#2247: Make NVSentinel vendor neutral](https://github.com/NVIDIA/NVSentinel/issues/2247)
