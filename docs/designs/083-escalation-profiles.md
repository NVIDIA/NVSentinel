# ADR-083: Fault Management — Escalation Ladders for Remediation

Status: Proposed (tracking issue [#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)). Defines the [escalation ladder](070-vendor-neutral-core.md#escalation-ladder) that ADR-070 left to a follow-up ADR: the list of actions in `HealthEvent`, and how fault-remediation moves to the next action. It also answers the ADR-070 open question [Who owns the escalation ladder?](070-vendor-neutral-core.md#who-owns-the-escalation-ladder)

## Table of Contents

1. [Context](#context)
   - [How a fault is repaired today](#how-a-fault-is-repaired-today)
   - [Scope](#scope)
   - [Constraints](#constraints)
   - [Possible designs](#possible-designs)
2. [Decision](#decision)
3. [Implementation](#implementation)
   - [The list in the health event](#the-list-in-the-health-event)
   - [The EscalationRequest](#the-escalationrequest)
   - [Detecting a failed tier](#detecting-a-failed-tier)
   - [Starting the next tier](#starting-the-next-tier)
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

A health event names one action. When that action does not fix the fault, NVSentinel has no next repair to try. Operators want an ordered set of repairs instead, for example a GPU reset, then a power cycle, then a support ticket ([#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)). This ADR calls each repair in that order a tier, and the whole order a ladder.

### How a fault is repaired today

```mermaid
flowchart LR
    HM[Health monitor] -->|unhealthy event: action A,<br/>later the healthy event| PC[platform-connectors]
    PC --> Store[(Event store<br/>or NodeHealth)]
    Store --> FQ[fault-quarantine<br/>cordon]
    Store --> ND[node-drainer<br/>drain for action A]
    Store --> FR[fault-remediation<br/>CR for action A]
    FR --> CRC[CR controller<br/>for example janitor]
    CRC -->|condition True / False| FR
    FR -->|fault persists after<br/>maxRemediationAttempts| Stop([remediation-failed:<br/>operator takes over])
```

Two facts about this flow shape the design:

- **One event, one action, one drain.** node-drainer decides the drain from the event's action before fault-remediation runs. A GPU reset can drain only the pods of that GPU ([ADR-071](071-device-scope-from-configuration.md)).
- **fault-remediation already sees both ways a repair can fail.** A CR reports only whether the repair ran: fault-remediation reads one condition, named by `completeConditionType`, where `True` is success and `False` is failure. The CR controller retries transient errors inside the CR, so `False` means it gave up. A CR can also succeed while the fault stays, for example a GPU reset that completes and leaves the fault in place. The monitor then sends a new unhealthy event for the same fault. Today fault-remediation repeats the same action in both cases, up to `maxRemediationAttempts`.

So a tier ends in one of four ways, and two of them are failures:

```mermaid
flowchart LR
    S([Tier starts]) --> CR{CR result}
    CR -->|False| F1[["Repair failed"]]
    CR -->|True| M{What does the<br/>monitor send next?}
    M -->|unhealthy event| F2[["Fault came back"]]
    M -->|healthy event| OK([Fixed])
    M -->|nothing| Q([Stays quarantined:<br/>out of scope])
```

### Scope

This ADR covers two failures: the repair failed, and the fault came back. Two other cases keep today's behaviour, and [Notes](#notes) lists them as later work:

- The CR succeeds and the monitor sends nothing more. The node stays quarantined.
- A post-remediation ValidationRequest ([ADR-049](049-node-validation.md)) fails. It holds the node for an operator.

### Constraints

Any design must answer these questions:

1. **Does each tier go through quarantine, drain and remediation again?** Yes. A full-node repair must not run after the partial drain of a device repair. fault-remediation already rejects a CR whose repair reaches beyond the drain.
2. **Who sets the ladder?** The monitor proposes it, and the operator can change it. The monitor knows which repairs can fix each fault. The operator knows which repairs the platform supports, for example a power cycle on bare metal and a VM replacement on a VM. The operator must be able to change the ladder for a platform without changing monitors.
3. **What moves a fault to the next tier?** A failed CR, or a new unhealthy event for the same fault after the CR succeeded.
4. **What can the design rely on?** Only the core. janitor is a plugin, CR kinds are configurable, and an external orchestrator ([ADR-040](040-external-remediation-request.md)) is optional. The design can rely only on the CR condition that fault-remediation already reads.
5. **Does it work in Kubernetes mode?** Yes. With the datastore of [ADR-067](067-nodehealth-remediation-without-a-database.md), there is no event store to query, and the health-events-analyzer does not run. State must live in the Kubernetes API.

### Possible designs

| Design | Own drain per tier? | Acts on both failures? | Needs only the core? | Works in Kubernetes mode? |
|---|---|---|---|---|
| A. The event carries the ladder, and fault-remediation runs the next action for the same event | ✗ | ✓ | ✓ | ✓ |
| B. fault-quarantine picks the next action when it quarantines the node | ✓ | ✗ | ✓ | ✓ |
| C. A health-events-analyzer rule publishes the next action | ✓ | ✗ | ✓ | ✗ |
| D. Only an external orchestrator, through ExternalRemediationRequest | ✓ | ✓ | ✗ | ✓ |
| E. fault-remediation publishes the next tier as a new event | ✓ | ✓ | ✓ | ✓ |
| F. A controller in lifecycle-manager watches fault-remediation and publishes the next tier | ✓ | ✓ | ✓ | ✓ |
| G. fault-remediation creates an EscalationRequest, and lifecycle-manager publishes the next tier | ✓ | ✓ | ✓ | ✓ |

E, F and G answer every question. G is chosen because:

- **E** would give fault-remediation its own publisher, token and socket mount, and its decisions would leave no object that other components or operators can read.
- **F** would have a second component rebuild fault-remediation's view of each remediation, and act at the same moment as fault-remediation, which repeats the same action when the next event arrives.

## Decision

Design G, with the ladder in the health event. Escalation is off by default.

1. **The monitor proposes the ladder.** `HealthEvent` gets an optional list of action names, `escalationActions`, in order from the first tier. A monitor sets either `recommendedAction` for one action, or `escalationActions` for a ladder with `recommendedAction` set to the new value `USE_ESCALATION_LADDER`.
2. **The operator can change it.** An override ([ADR-021](021-health-event-property-overrides.md)) can set or replace the list for a platform. fault-remediation drops each tier whose action has no `maintenance.actions` entry, because the platform does not support it.
3. **A tier fails** when its CR fails, or when a new unhealthy event for the same fault arrives after its CR finished.
4. **fault-remediation does not repeat the same action.** It creates an EscalationRequest for the next tier.
5. **lifecycle-manager publishes a health event** with the action of that tier. The event goes through quarantine, drain and remediation like any other, so the next repair gets its own drain and CR.
6. **A handoff ends the ladder.** A tier with `CONTACT_SUPPORT`, or with an action that creates an ExternalRemediationRequest, is the last tier. The node then stays with the operator or the external system.
7. **When the fault clears**, fault-remediation deletes the fault's EscalationRequests, and lifecycle-manager publishes the healthy event that clears the escalation.

## Implementation

### The list in the health event

```protobuf
message HealthEvent {
  // ...
  // The actions to try, in order, from the first tier. Each entry is the
  // name of a RecommendedAction value or of a custom action. Set only when
  // recommendedAction is USE_ESCALATION_LADDER.
  repeated string escalationActions = 19;
}

enum RecommendedAction {
  // ...
  USE_ESCALATION_LADDER = 28; // the actions are in escalationActions
}
```

For example, a monitor that reports an Xid with `recommendedAction: USE_ESCALATION_LADDER` and `escalationActions: [COMPONENT_RESET, RESTART_BM, CONTACT_SUPPORT]` proposes a GPU reset, then a power cycle, then a support ticket.

```mermaid
flowchart LR
    R[COMPONENT_RESET<br/>GPU drained] -->|repair failed or<br/>fault came back| B[RESTART_BM<br/>full drain]
    B -->|repair failed or<br/>fault came back| C([CONTACT_SUPPORT<br/>operator])
    B -.->|or a custom action| E([ExternalRemediation-<br/>Request<br/>external system])
```

- **Entries** are action names only. An entry that is not a `RecommendedAction` value becomes `CUSTOM`, with the entry as `customRecommendedAction`. A repair that runs too long is the CR controller's to report as failed, and the drain of each action comes from configuration, so a tier needs nothing else.
- **Filtering.** fault-remediation drops an entry whose action has no `maintenance.actions` entry, except `CONTACT_SUPPORT`. The escalated event keeps the entities of the original fault, so it also drops a device tier that repairs a different kind of device than the tier before it. A full-node tier can follow any tier. Each drop is logged and counted in a metric.
- **Attempts.** The attempt cap of an equivalence group does not apply to escalated tiers, so `COMPONENT_RESET` and `RESTART_BM`, both in `restart`, do not block each other.
- **Overrides** set `escalationActions` with the same rules that set `recommendedAction` today.
- **The first tier** is the first entry of the list. Components that read the action of an event read the first entry when `recommendedAction` is `USE_ESCALATION_LADDER`.

fault-remediation reads the list once, from the event of the fault's first tier, and copies it into each EscalationRequest of the fault. Later tiers follow the copy, so a monitor event with a different list does not change an escalation that has started.

fault-remediation's configuration has the switch, the fleet limit and the template of the request:

```yaml
fault-remediation:
  escalation:
    enabled: false
    maxConcurrentNodes: 10
    templateFileName: escalation-request.yaml
    completeConditionType: TierEventPublished
```

### The EscalationRequest

```yaml
apiVersion: nvsentinel.nvidia.com/v1alpha1
kind: EscalationRequest
metadata:
  name: escalation-node-a-6f1b9c    # the node and the ID of the event that failed tier 1
  labels:
    nvsentinel.nvidia.com/fault: 3f9c2e    # a hash of the fault's key
spec:
  nodeName: node-a
  actions: [COMPONENT_RESET, RESTART_BM, CONTACT_SUPPORT]
  tier: 2                # RESTART_BM
  reason: FaultCameBack  # or RepairFailed
  healthEvent:           # the fault's event, with the action of tier 2
    checkName: GpuXidError
    componentClass: GPU
    errorCode: ["79"]
    entitiesImpacted: [{entityType: GPU_UUID, entityValue: GPU-1234}]
    recommendedAction: RESTART_BM
status:
  conditions:
    - type: TierEventPublished
      status: "True"
```

fault-remediation manages the request as it manages every CR it creates today:

- **One request for each tier, written once.** fault-remediation renders it from its template, as it renders a maintenance CR or an ExternalRemediationRequest, and never changes its `spec`. The name comes from the node and the record ID of the stored event that failed the tier before it, as maintenance CR names do, so a retry finds the existing request. In Kubernetes mode, the record ID is the UID of the NodeHealth object and the sequence number of the fault.
- **The result is a condition.** lifecycle-manager sets `TierEventPublished` when it has published the event of the tier. fault-remediation reads it through `completeConditionType` and records it in its node annotation, as for any CR.
- **The owner is the Node**, so deleting the Node deletes the request.
- **The history of a fault is its requests.** Each carries a label with a hash of the fault's key, so `kubectl get escalationrequests -l nvsentinel.nvidia.com/fault=3f9c2e` lists its tiers in order. The fault's key is the quarantine key of the monitor's entry without the agent: its component class, check, entities and error code.

### Detecting a failed tier

```mermaid
sequenceDiagram
    participant HM as Health monitor
    participant S as Event store or NodeHealth
    participant FR as fault-remediation
    participant CRC as CR controller
    participant K as Kubernetes API
    FR->>CRC: create CR for the tier
    alt repair failed
        CRC-->>FR: condition False
    else fault came back
        CRC-->>FR: condition True
        HM->>S: new unhealthy event for the same fault
        S-->>FR: read the event
    end
    FR->>K: create the EscalationRequest<br/>of the next tier
```

At both points where fault-remediation repeats the action today, it moves the fault to the next tier instead:

1. **The repair failed:** the CR condition is `False`.
2. **The fault came back:** the CR succeeded, and NVSentinel stored an unhealthy event for the same fault after the CR finished. An event from during the repair does not count, so it cannot start a more disruptive tier.

In database mode, fault-remediation compares the time the store recorded the event with the `lastTransitionTime` of the CR's condition. Both come from cluster services, not from the monitor's node. An event recorded less than 30 seconds after the transition counts as from during the repair, to absorb clock skew between the two.

In database mode, deduplication marks a repeat within its suppression window, 3 minutes by default, as `STORE_AND_ANALYSE`, and fault-remediation does not see it. Escalation then waits for a later repeat. If the monitor reports the fault only once, the node stays quarantined, as when a monitor sends nothing after a repair. In Kubernetes mode, NodeHealth stores a repeat only when the fault changes or a consumer asks for a report again. So fault-remediation asks for a report again when the CR of a tier finishes, and NodeHealth stores the next repeat of the fault. A repeat with a sequence number above that request came after the CR finished, so Kubernetes mode compares no times.

If a tier has no CR result, for example because a fault-remediation rule set stopped the action, fault-remediation does not escalate. It logs the fault and increments a metric.

Under a ladder, fault-remediation sets the node state label `remediation-failed` only when the last tier fails. While a later tier runs, the node does not look like it needs an operator.

### Starting the next tier

```mermaid
sequenceDiagram
    participant K as Kubernetes API
    participant LM as lifecycle-manager
    participant PC as platform-connectors
    participant S as Event store or NodeHealth
    participant FQ as fault-quarantine
    participant ND as node-drainer
    participant FR as fault-remediation
    K-->>LM: watch: EscalationRequest created
    LM->>LM: take the node claim lease
    LM->>PC: event: action of the tier, agent lifecycle-manager
    PC->>S: write the event
    LM->>K: status: TierEventPublished
    S-->>FQ: read: own annotation entry
    S-->>ND: read: drain for the new action
    S-->>FR: read: after the drain, create the CR of the tier
```

**The escalated event** is the `healthEvent` of the request, with these changes:

| Field | Value |
|---|---|
| `agent` | `lifecycle-manager` |
| `escalationActions` | Empty, because the request holds the ladder |
| `generatedTimestamp` | The time of publishing |
| `metadata` | Adds `escalationTier` and `escalationRequest`, and adds both keys to `keepMetadata` |

fault-quarantine keys each annotation entry by agent and the fault's key, so the escalated event gets its own entry, separate from the monitor's. Every tier of a fault has the same quarantine key, so each tier replaces the entry of the tier before it. When escalation is on, the fault-quarantine chart renders a rule set that matches `agent == "lifecycle-manager"` with a non-empty `escalationRequest`, like the bundled MaintenanceRequest rule set.

**Publishing.** The reconciler publishes once for each tier and tries again if the publish fails. A repeated publish has the same quarantine key, so it updates the same entry.

**Monitor events stop starting repairs.** Once a fault has a request, a monitor event for it only tells fault-remediation that the fault came back. Only events with `escalationTier` start a repair. So a ladder can repeat an action, for example two GPU resets in a row.

**Handoff tiers.** After `CONTACT_SUPPORT`, the node stays with the operator. After an ExternalRemediationRequest tier, the external system owns the node. fault-remediation creates no request after a handoff tier.

**Several faults on one node.** Each fault has its own requests. Repairs on one node are held back as they are today.

**A limit for the fleet.** The fault-quarantine circuit breaker counts only nodes that it cordons, and an escalation runs on a node that is already cordoned. So fault-remediation counts the distinct nodes that have a request, including requests it created that its cache does not show yet, and `maxConcurrentNodes` limits that number. fault-remediation runs with leader election, so one process makes this check. Several faults on one node count once. When a new request would add a node past the limit, fault-remediation keeps today's behaviour for that fault and increments a metric. A node that already has a request can move to its next tier. Once a fault reaches a handoff tier, none of its requests count.

**Node claim.** Before it publishes, the reconciler takes the per-node claim lease that the MaintenanceRequest and ValidationRequest controllers share. Planned maintenance wins, and the reconciler waits until the claim is free.

### Clearing

```mermaid
sequenceDiagram
    participant HM as Health monitor
    participant S as Event store or NodeHealth
    participant FR as fault-remediation
    participant K as Kubernetes API
    participant LM as lifecycle-manager
    participant PC as platform-connectors
    participant FQ as fault-quarantine
    HM->>S: healthy event for the fault
    S-->>FR: read
    FR->>K: delete the fault's EscalationRequests,<br/>after the CR of the tier finishes
    K-->>LM: watch: deletion, finalizer
    LM->>PC: healthy event, agent lifecycle-manager
    PC->>S: write the event
    S-->>FQ: read: remove the escalated entry
    LM->>K: remove the finalizer
```

fault-remediation deletes the fault's requests in two cases:

- **The monitor reports the fault healthy.** If the CR of the tier is still running, fault-remediation waits until it finishes, so the node is not released during a repair.
- **The node returns to service**, for example because an operator ended the quarantine. fault-remediation clears its own state at that point.

Deleting a request is the one step that fault-remediation does not do for other CRs today. A finalizer holds each request until lifecycle-manager has published the healthy event for the escalated entry. Every tier of a fault has the same quarantine key, so one healthy event clears it, and a second one changes nothing. When no entries are left, fault-quarantine ends the session.

### Changes in other components

- **data-models** adds `escalationActions` to `HealthEvent` and `USE_ESCALATION_LADDER` to `RecommendedAction`, and documents the two metadata keys in its comments.
- **store-client** adds `escalationActions` and `escalationTier` to the fault of NodeHealth, so Kubernetes mode keeps the list. A new `escalationTier` counts as a change, so NodeHealth stores each tier event with a new sequence number, even when the tier repeats the action of the tier before it.
- **platform-connectors**:
  - Override rules can set `escalationActions`.
  - Deduplication must not treat an escalated event of a deduplicated check, such as `SysLogsXIDError`, as a repeat of the monitor's event. Otherwise fault-quarantine never sees it. [#2697](https://github.com/NVIDIA/NVSentinel/issues/2697) adds `recommendedAction` and `customRecommendedAction` to the key.
- **fault-remediation** adds the switch and `maxConcurrentNodes`. It reads and filters the list, creates EscalationRequests from a template, deletes them when the fault clears, records when each CR finished, treats monitor events of an escalating fault only as signs that it came back, and sets `remediation-failed` only after the last tier. Only fault-remediation can create and delete EscalationRequests. lifecycle-manager can update their status and finalizers.
- **lifecycle-manager** adds the CRD and the reconciler. The reconciler publishes with the publisher of the MaintenanceRequest controller.
- **fault-quarantine** compares the effective action, not only `recommendedAction`, when it decides whether an event replaces an existing entry. Today an entry that moves between two custom actions keeps the old one.
- **Health monitors** can set `escalationActions` for each fault, for example for each Xid in a catalog. Each monitor adds its ladders in its own change.

### Backwards compatibility

Escalation is off by default, and a fault without `escalationActions` is repaired as it is today. The new field, the CRD, the metadata keys and the metrics are additive. A component that does not know the field ignores it, so the fault is repaired as it is today. The chart releases the core components together. A monitor sets the field only after the core supports it, and an operator turns escalation on after the upgrade. A later release can deprecate `recommendedAction` in favour of `escalationActions`.

## Rationale

- **The decision sits where the failures are seen.** fault-remediation reads the CR result and decides what a returning fault means. Escalation changes what it does at those two points, instead of a second component rebuilding that view. Every tier still goes through quarantine and drain, and `maxConcurrentNodes` limits escalations across the fleet.
- **The monitor proposes, the operator changes.** The monitor knows which repairs can fix each fault, so it sets the ladder with the fault. The operator changes it for a platform with the overrides that already change `recommendedAction`, and fault-remediation drops actions that the platform does not support.
- **Escalation is visible.** Each escalation is a Kubernetes object. `kubectl get escalationrequests` shows every open escalation with its ladder and tiers, and external tools can watch it.
- **It works with external orchestrators.** A ladder can try the cheap repairs in NVSentinel and then hand the node to an external system.

## Consequences

### Positive

- A monitor that knows how to repair a fault can say so with the fault.
- Each tier has its own event, source and drain, so the event history shows each tier.
- Faults without a ladder are repaired as they are today.

### Negative

- A new field in `HealthEvent` and in NodeHealth. Once monitors send it, its shape is hard to change.
- A new CRD and reconciler to maintain.
- Escalation needs lifecycle-manager.
- Escalation depends on the CR condition. A CR controller that reports success for a failed repair, as janitor once did for GPU resets (#2293), hides the failure. The tier moves on only if the monitor reports the fault again. Otherwise the node stays quarantined, as when a monitor sends nothing after a repair.
- A fault that comes back in a later quarantine session starts the ladder from the beginning.
- If an operator turns escalation off while requests are open, nothing deletes them, and their entries keep the nodes quarantined.

### Mitigations

- The documentation states the CR condition contract for each CR kind.
- In database mode, the `MultipleRemediations` analyzer rule covers faults that come back across sessions. An external orchestrator can track repeat failures by a stable hardware ID.
- Before turning escalation off, delete the open EscalationRequests. Each deletion clears its entry.

## Alternatives Considered

The designs that were considered and rejected, A to F, are compared in [Possible designs](#possible-designs). Three more choices inside design G:

**The ladder in fault-remediation's configuration.** Named profiles and rule sets would select a ladder for each fault, and the event would name at most a default profile. This keeps the API unchanged, but it moves the knowledge of how to repair each fault from the monitor into every platform's configuration. Overrides give per-platform control, and fault-remediation knows which actions a platform supports.

**One EscalationRequest per fault, updated at each tier.** One object would show the whole escalation in one place. But fault-remediation creates each CR once and never changes it, and a request per tier keeps that pattern.

**Reuse MaintenanceRequest instead of a new CRD.** lifecycle-manager already turns a MaintenanceRequest into a health event, so fault-remediation could create one for each tier. A MaintenanceRequest means that planned maintenance is coming, and its requester outside NVSentinel owns it. It also wins the node claim. A tier can itself lead to a MaintenanceRequest, and the two would then be hard to tell apart. A separate kind keeps the intent, the RBAC and the history of an escalation clear.

## Notes

- **Non-goals, for later work:**
  - A failed ValidationRequest as a reason to move to the next tier.
  - A timeout for a monitor that sends nothing after a successful repair.
  - Escalation across quarantine sessions.
  - Repairs that cover more than one node, such as a rack.
- **A retry contract in the CR.** The CR condition says only success or failure. A later change can add a reason that says whether the failure is permanent, so a ladder can skip tiers that cannot help.
- **Names.** The CRD uses the `nvsentinel.nvidia.com` group of ValidationRequest. [#2423](https://github.com/NVIDIA/NVSentinel/issues/2423) covers neutral names.

## References

- [ADR-070: Vendor-Neutral Core and Vendor Plugins](070-vendor-neutral-core.md), whose escalation ladder this record defines
- [ADR-021: Health Event Property Overrides](021-health-event-property-overrides.md)
- [ADR-051: MaintenanceRequest](051-maintenance-request.md), whose reconciler pattern the EscalationRequest follows
- [ADR-049: Node Validation](049-node-validation.md)
- [ADR-071: Device Scope for Partial Drains and Scoped Remediation](071-device-scope-from-configuration.md)
- [ADR-067: Kubernetes-Native Remediation Without a Database](067-nodehealth-remediation-without-a-database.md)
- [ADR-040: External Remediation Request](040-external-remediation-request.md)
- [#2359: Escalation ladder support](https://github.com/NVIDIA/NVSentinel/issues/2359)
- [#2247: Make NVSentinel vendor neutral](https://github.com/NVIDIA/NVSentinel/issues/2247)
- [#2697: Platform connector dedup suppresses an event that asks for a different action](https://github.com/NVIDIA/NVSentinel/issues/2697)
