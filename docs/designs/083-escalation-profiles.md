# ADR-083: Fault Management — Escalation Profiles for Remediation

Status: Proposed (tracking issue [#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)). Supersedes the [Escalation ladder](070-vendor-neutral-core.md#escalation-ladder) section of ADR-070, and answers its open question [Who owns the escalation ladder?](070-vendor-neutral-core.md#who-owns-the-escalation-ladder).

## Table of Contents

1. [Context](#context)
   - [How a fault is repaired today](#how-a-fault-is-repaired-today)
   - [Scope](#scope)
   - [Constraints](#constraints)
   - [Possible designs](#possible-designs)
2. [Decision](#decision)
   - [What the operator configures](#what-the-operator-configures)
   - [What happens when a repair fails](#what-happens-when-a-repair-fails)
3. [Implementation](#implementation)
   - [Profiles](#profiles)
   - [Selecting a profile](#selecting-a-profile)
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

A health event names one action. When that action does not fix the fault, NVSentinel has no next repair to try. Operators want an ordered set of repairs instead, for example a GPU reset, then a power cycle, then a support ticket ([#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)). This ADR calls each repair in that order a tier.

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

Three facts about this flow shape the design:

- **One event, one action, one drain.** node-drainer decides the drain from the event's action before fault-remediation runs. A GPU reset can drain only the pods of that GPU ([ADR-071](071-device-scope-from-configuration.md)).
- **A CR reports whether the repair ran, not whether the fault is gone.** fault-remediation reads one condition of each CR, named by `completeConditionType`: `True` is success, `False` is failure. The CR controller retries transient errors inside the CR, so `False` means it gave up. A GPU reset can also complete, and the fault that it was meant to fix can still be there.
- **fault-remediation already sees when a repair did not work.** When a CR fails, fault-remediation drops the remediation, and the next event of the fault starts a new CR. When a CR succeeds and the monitor later sends a new unhealthy event for the same fault, fault-remediation treats it as a new remediation. Both count against `maxRemediationAttempts`, and today both repeat the same action.

So a tier can fail in two ways:

```mermaid
flowchart LR
    S([Tier starts]) --> CR{CR result}
    CR -->|False| F1[["Repair failed"]]
    CR -->|True| M{New unhealthy event<br/>for the same fault?}
    M -->|yes| F2[["Fault came back"]]
    M -->|no| OK([Done])
```

### Scope

This ADR covers the two failures above. Two other cases are out of scope, and [Notes](#notes) lists them as later work:

- The CR succeeds and the monitor sends nothing more, neither healthy nor unhealthy. The node stays quarantined, as it does today.
- A post-remediation ValidationRequest ([ADR-049](049-node-validation.md)) fails. It still holds the node for an operator, as it does today.

### Constraints

Any design must answer these questions:

1. **Does each tier go through quarantine, drain and remediation again?** Yes. A full-node repair must not run after the partial drain of a device repair. fault-remediation already rejects a CR whose repair reaches beyond the drain.
2. **Who owns the policy?** The operator. The monitor reports the fault, and the operator decides how to repair it. The order of repairs can differ by node group, for example a power cycle on bare metal and a VM replacement on a VM, and the monitor does not know the node group. The operator must be able to change the order in one place, without changing monitors. A protobuf field can never be removed, so policy must not go into the schema.
3. **What moves a fault to the next tier?** A failed CR, or a new unhealthy event for the same fault after the CR succeeded.
4. **What can the design rely on?** Only the core. janitor is a plugin, CR kinds are configurable, and an external orchestrator ([ADR-040](040-external-remediation-request.md)) is optional. The design can rely only on the CR condition that fault-remediation already reads.
5. **Does it work in Kubernetes mode?** Yes. With the datastore of [ADR-067](067-nodehealth-remediation-without-a-database.md), there is no event store to query, and the health-events-analyzer does not run. State must live in the Kubernetes API.

### Possible designs

| Design | Own drain per tier? | Operator owns policy? | Acts on both failures? | Needs only the core? | Works in Kubernetes mode? |
|---|---|---|---|---|---|
| A. fault-remediation moves to the next action in the same event (ADR-070) | ✗ | ✗ | ✓ | ✓ | ✓ |
| B. fault-quarantine picks the tier before the drain, in the event status | ✓ | ✓ | ✗ | ✓ | ✓ |
| C. health-events-analyzer rules | ✓ | ✓ | ✗ | ✓ | ✗ |
| D. Only an external orchestrator, through ExternalRemediationRequest | ✓ | ✓ | ✓ | ✗ | ✓ |
| E. fault-remediation publishes the next tier as a new event | ✓ | ✓ | ✓ | ✓ | ✓ |
| F. A controller in lifecycle-manager watches fault-remediation and publishes the next tier | ✓ | ✓ | ✓ | ✓ | ✓ |
| G. fault-remediation creates an EscalationRequest, and lifecycle-manager publishes the next tier | ✓ | ✓ | ✓ | ✓ | ✓ |

- **A**: the health event carries the list of repairs, and fault-remediation moves to the next repair when one fails. The next repair runs without its own drain, so a power cycle can run when only one GPU was drained. The monitor also sets the list, so the operator cannot change the policy in one place.
- **B**: fault-quarantine picks the next repair when it quarantines the node, and writes it in the event status. node-drainer and fault-remediation then read the action from that status instead of from the event. fault-quarantine does not see CR results, so it cannot tell that a repair failed.
- **C**: a health-events-analyzer rule sees the repeated fault in the event store and publishes an event with the next repair. The store does not hold CR results, so the rule can only count repeats. Kubernetes mode has no event store, and the analyzer does not run there.
- **D**: NVSentinel hands the node to an external system through an ExternalRemediationRequest, and that system decides the next repair. Installs without such a system get no escalation. A profile can still use it as its last tier.
- **E**: when a tier fails, fault-remediation publishes a new health event with the next repair. fault-remediation would need its own publisher, token, allowlist entry and socket mount, and it would feed its own input with no record outside its own annotation.
- **F**: a controller in lifecycle-manager reads fault-remediation's state and publishes the next repair. It would have to rebuild fault-remediation's view of which event belongs to which remediation, and it would race fault-remediation, which repeats the same action as soon as the next event arrives.
- **G**: fault-remediation decides, because it already sees both failures. It records the decision in an EscalationRequest, a new custom resource. lifecycle-manager turns the request into the next tier's health event, as it does for a MaintenanceRequest.

## Decision

Design G. fault-remediation owns the escalation and creates an EscalationRequest for each fault that escalates. lifecycle-manager reconciles the request and publishes the health event of each tier. Escalation is off by default.

### What the operator configures

- A **profile** is a named, ordered list of repairs in fault-remediation's configuration, for example a GPU reset, then a power cycle, then a support ticket. Each repair in the list is a tier.
- **Rule sets** pick the profile for a fault, by the event and the node, in the format of [ADR-064](064-node-and-device-selection.md). If no rule set matches, fault-remediation uses the profile that the event names in its `escalationProfile` metadata key. A monitor or an override ([ADR-021](021-health-event-property-overrides.md)) can set that key. The event never carries the list of repairs.

### What happens when a repair fails

1. A tier fails when its CR fails, or when a new unhealthy event for the same fault arrives after its CR succeeded.
2. fault-remediation does not repeat the same action. It creates the fault's EscalationRequest, or moves it to the next tier.
3. lifecycle-manager publishes a health event with the action of that tier. The event goes through quarantine, drain and remediation like any other, so the next repair gets its own drain and CR.
4. A tier with `CONTACT_SUPPORT`, or with an action that creates an ExternalRemediationRequest, is the last tier. The node then stays with the operator or the external system.
5. When the fault clears, fault-remediation deletes the EscalationRequest, and lifecycle-manager publishes the healthy event that clears the escalation.

## Implementation

### Profiles

```yaml
fault-remediation:
  escalation:
    enabled: false
    maxConcurrentNodes: 10
    profiles:
      gpu-device:
        tiers:
          - action: COMPONENT_RESET
          - action: RESTART_BM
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
    R[COMPONENT_RESET<br/>GPU drained] -->|repair failed or<br/>fault came back| B[RESTART_BM<br/>full drain]
    B -->|repair failed or<br/>fault came back| C([CONTACT_SUPPORT<br/>operator])
    B -.->|or a custom action| E([ExternalRemediation-<br/>Request<br/>external system])
```

- **Actions.** Each tier names an action, either a standard action such as `COMPONENT_RESET` or the name of a custom action. The chart fails if the action has no `maintenance.actions` entry. `CONTACT_SUPPORT` needs no entry.
- **One equivalence group per tier.** fault-remediation counts repair attempts per equivalence group, so two tiers in one group would share a count. The chart fails if two tiers of a profile use the same group.
- **Where a fault starts.** A fault starts at the tier whose action matches the event's action. For example, a fault with `RESTART_BM` starts at the second tier of `gpu-device`. If no tier matches, the fault does not escalate, and fault-remediation logs it and increments a metric.
- **Device tiers.** The escalated event keeps the entities of the original fault, for example one GPU. So a tier that repairs one device must repair the same kind of device as the tier before it. A full-node tier can follow any tier.
- **Attempts.** Under a profile, one failed CR or one returning fault fails the tier. `maxRemediationAttempts` still applies to faults without a profile.

The chart ships the `gpu-device` profile and its rule set with the NVIDIA plugin.

### Selecting a profile

Escalation rule sets have the same format as the other rule sets of fault-remediation. Each one either names a profile, `escalation: {profile: gpu-device}`, or turns escalation off for the faults it matches, `escalation: {stop: true}`. A rule can match on the event, for example its action and component class, and on the node, for example bare metal or VM. So an operator can give bare-metal nodes a power cycle after a GPU reset, and VM nodes a VM replacement.

fault-remediation selects a profile once, when a tier of a fault first fails:

1. It evaluates the rule sets in order of `priority`, and the first one that matches wins. If a rule set before the winner cannot be evaluated, fault-remediation tries again later, so a lower-priority rule set never wins because of an error.
2. If no rule set matches, it uses the profile that the event names in `escalationProfile`. The default is a metadata key, not a new `HealthEvent` field, because the profile name is policy and a protobuf field can never be removed. A key also needs no matching NodeHealth field, and it can be retired later without breaking older monitors.
3. If that gives no profile, or the name is unknown, the fault does not escalate. fault-remediation logs it, increments a metric, and keeps today's behaviour for the fault.

The EscalationRequest records the profile, and later tiers follow it without evaluating the rule sets again. Rules read the event that fault-remediation is processing, and the Node from the informer cache. CEL reads enum fields as numbers, so rules get an `action` variable with the action's name.

### The EscalationRequest

```yaml
apiVersion: nvsentinel.nvidia.com/v1alpha1
kind: EscalationRequest
metadata:
  name: node-a-3f9c2e    # the node and a hash of the fault's key
spec:
  nodeName: node-a
  profile: gpu-device
  tier: 2                # RESTART_BM
  reason: FaultCameBack  # or RepairFailed
  healthEvent:           # the fault's event, with the action of tier 2
    checkName: GpuXidError
    componentClass: GPU
    errorCode: ["79"]
    entitiesImpacted: [{entityType: GPU_UUID, entityValue: GPU-1234}]
    recommendedAction: RESTART_BM
status:
  tiers:
    - {tier: 1, action: COMPONENT_RESET, reason: FaultCameBack, endedAt: "2026-12-14T08:00:00Z"}
  conditions:
    - type: TierEventPublished
      status: "True"
      observedGeneration: 2
```

- **One request for each fault.** The name comes from the node and the fault's key. The fault's key is the quarantine key of the monitor's entry without the agent: its component class, check, entities and error code. A second create for the same fault finds the existing request, so a retry cannot start a second escalation.
- **fault-remediation writes `spec`.** It creates the request at the first failed tier, and increments `spec.tier` at each later failed tier, with the reason.
- **lifecycle-manager writes `status`.** It records each tier that ended and whether it published the event of the current tier.
- The request has an owner reference to its Node, so deleting the Node deletes the request.
- The CRD uses the `nvsentinel.nvidia.com` group of ValidationRequest, and its chart is lifecycle-manager's.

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
    FR->>K: create the EscalationRequest,<br/>or move it to the next tier
```

fault-remediation already reaches both decision points today:

1. **The repair failed.** The CR condition is `False`. Today fault-remediation drops the remediation and starts a new CR of the same action at the next event. Under a profile, it moves the fault to the next tier instead.
2. **The fault came back.** The CR succeeded, and an unhealthy event for the same fault arrives with a creation time after the CR finished. Today fault-remediation treats an event created after the start of the CR as a new remediation of the same action. Under a profile, it moves the fault to the next tier only for an event created after the CR finished, so a report from during the repair does not start a more disruptive tier.

If a tier has no CR result, for example because a fault-remediation rule set stopped the action, fault-remediation does not escalate. It logs the fault and increments a metric.

Under a profile, fault-remediation sets the node state label `remediation-failed` only when the last tier fails. While a later tier runs, the node does not look like it needs an operator.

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
    K-->>LM: watch: EscalationRequest created or tier changed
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
| `generatedTimestamp` | The time of publishing |
| `metadata` | Sets `escalationProfile`, adds `escalationTier` and `escalationRequest`, and adds all three keys to `keepMetadata` |

fault-quarantine keys each annotation entry by agent and the fault's key, so the escalated event gets its own entry, separate from the monitor's. Every tier of a fault has the same quarantine key, so each tier replaces the entry of the tier before it. When escalation is on, the fault-quarantine chart renders a rule set that matches `agent == "lifecycle-manager"` with a non-empty `escalationProfile`, like the bundled MaintenanceRequest rule set.

**Publishing.** The reconciler publishes when it sees a new request or a new `spec.tier`, and it compares `metadata.generation` with the `observedGeneration` of its condition. A publish returns only after platform-connectors has stored the event. If it fails, the reconciler tries again. A repeated publish has the same quarantine key, so it updates the same entry.

**Earlier tiers stop.** The monitor keeps sending events with the original action. fault-remediation reads the fault's request from its informer cache and skips an event whose action belongs to a tier that the request has moved past.

**Handoff tiers.** After `CONTACT_SUPPORT`, the node stays with the operator. After an ExternalRemediationRequest tier, the external system owns the node. fault-remediation does not move a request past a handoff tier.

**Several faults on one node.** Each fault has its own request. If two faults reach a full-node tier, fault-remediation holds the second event while a CR of the same equivalence group runs, and the result of that CR closes it. janitor also takes a per-node lock for each reboot, terminate and GPU reset. CRs of different equivalence groups that a CR controller other than janitor handles can still run at once, as they can today.

**A limit for the fleet.** The fault-quarantine circuit breaker counts only nodes that it cordons, and an escalation runs on a node that is already cordoned. So fault-remediation counts the distinct nodes that have a request in its cache, and `maxConcurrentNodes` limits that number. Several faults on one node count once. At the limit, fault-remediation waits, keeps today's behaviour for the fault, and increments a metric. Requests at a handoff tier do not count.

**Node claim.** Before it publishes, the reconciler takes the per-node claim lease that the MaintenanceRequest and ValidationRequest controllers share. Planned maintenance wins. A tier's action can itself create a MaintenanceRequest, for example to schedule a hardware repair. The two requests stay separate objects.

**Watches.** fault-remediation and lifecycle-manager each watch EscalationRequests through an informer, with no polling.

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
    FR->>K: delete the EscalationRequest,<br/>after the CR of the tier finishes
    K-->>LM: watch: deletion, finalizer
    LM->>PC: healthy event, agent lifecycle-manager
    PC->>S: write the event
    S-->>FQ: read: remove the escalated entry
    LM->>K: remove the finalizer
```

fault-remediation deletes the request in two cases:

- **The monitor reports the fault healthy.** If the CR of the tier is still running, fault-remediation waits until it finishes, so the node is not released during a repair.
- **The node returns to service**, for example because an operator ended the quarantine. fault-remediation already clears its own state at that point.

A finalizer holds the request until lifecycle-manager has published the healthy event for the escalated entry. When no entries are left, fault-quarantine ends the session.

### Changes in other components

- **fault-remediation** adds the profiles, the rule sets and `maxConcurrentNodes`. It creates, updates and deletes EscalationRequests, records when each CR finished, skips events of earlier tiers, and sets `remediation-failed` only after the last tier. Its RBAC gains access to EscalationRequests.
- **lifecycle-manager** adds the CRD, the reconciler and a validating webhook. The webhook accepts `spec` changes only from fault-remediation's service account. The reconciler publishes with the publisher of the MaintenanceRequest controller.
- **platform-connectors**: deduplication must not treat an escalated event of a deduplicated check, such as `SysLogsXIDError`, as a repeat of the monitor's event. Otherwise fault-quarantine never sees it. [#2697](https://github.com/NVIDIA/NVSentinel/issues/2697) adds `recommendedAction` and `customRecommendedAction` to the key. An event or override that sets `escalationProfile` also gets it in `keepMetadata`, so Kubernetes mode keeps it.
- **fault-quarantine** compares the effective action, not only `recommendedAction`, when it decides whether an event replaces an existing entry. Today an entry that moves between two custom actions keeps the old one.
- **data-models** documents the three metadata keys in the comments of `HealthEvent`. No field changes.
- **commons** adds the `escalation` outcome and the `action` CEL variable.

### Backwards compatibility

Escalation is off by default. The event schema does not change. The CRD, the metadata keys and the metrics are new and additive. The chart installs the CRD with lifecycle-manager and releases all components together, so an operator turns escalation on after the upgrade. Without escalation, fault-remediation behaves as it does today.

## Rationale

- **Safety.** Every tier goes through quarantine, drain and the scope check. fault-remediation escalates only on a failed CR or a fault that came back, and `maxConcurrentNodes` limits escalations across the fleet.
- **The decision sits where the failures are seen.** fault-remediation already reads the CR result and already decides what a returning fault means. Escalation changes what it does at those two points, instead of a second component rebuilding that view.
- **Escalation is visible.** Each escalation is a Kubernetes object. `kubectl get escalationrequests` shows every open escalation with its profile, tier and history, and external tools can watch it.
- **The operator owns the policy.** Profiles and rule sets change in one place, and rule sets come before the profile that a monitor names.
- **Reuse.** lifecycle-manager already turns a MaintenanceRequest into a health event with the same publisher, finalizer and node claim. fault-remediation already uses the rule set format.
- **It works with external orchestrators.** A profile can try the cheap repairs in NVSentinel and then hand the node to an external system.

## Consequences

### Positive

- Monitors stay simple: they report a fault and one action, and can name a default profile.
- Each tier has its own event, source and drain, so the event history shows each tier.

### Negative

- A new CRD, reconciler and webhook to maintain.
- Escalation needs lifecycle-manager.
- Escalation depends on the CR condition. A CR controller that reports success for a failed repair, as janitor once did for GPU resets (#2293), hides a failed repair. A returning fault still moves the tier on, if the monitor reports it again.
- A monitor that reports a fault once and sends nothing after a successful repair never triggers escalation. The node stays quarantined, as it does today.
- A failed ValidationRequest still holds the node for an operator, even for a fault under a profile.
- A fault that comes back in a later quarantine session starts the profile from the beginning.
- If an operator turns escalation off while requests are open, nothing deletes them, and their entries keep the nodes quarantined.

### Mitigations

- The documentation states the CR condition contract for each CR kind.
- In database mode, the `MultipleRemediations` analyzer rule covers faults that come back across sessions. An external orchestrator can track repeat failures by a stable hardware ID.
- Before turning escalation off, delete the open EscalationRequests. Each deletion clears its entry.

## Alternatives Considered

The designs that were considered and rejected, A to F, are compared in [Possible designs](#possible-designs). One more choice inside design G:

**Reuse MaintenanceRequest instead of a new CRD.** lifecycle-manager already turns a MaintenanceRequest into a health event, so fault-remediation could create one for each tier. A MaintenanceRequest means that planned maintenance is coming, and its requester outside NVSentinel owns it. It also wins the node claim. A tier can itself lead to a MaintenanceRequest, and the two would then be hard to tell apart. A separate kind keeps the intent, the RBAC and the history of an escalation clear.

## Notes

- **Non-goals, for later work:**
  - A failed ValidationRequest as a reason to move to the next tier.
  - A timeout for a monitor that sends nothing after a successful repair.
  - Escalation across quarantine sessions.
  - Repairs that cover more than one node, such as a rack.
- **A retry contract in the CR.** The CR condition says only success or failure. A later change can add a reason that says whether the failure is permanent, so a profile can skip tiers that cannot help.
- **Names.** The metadata keys use the existing `nvsentinel.dgxc.nvidia.com` prefix. [#2423](https://github.com/NVIDIA/NVSentinel/issues/2423) covers neutral names.

## References

- [ADR-070: Vendor-Neutral Core and Vendor Plugins](070-vendor-neutral-core.md), whose escalation ladder section this record supersedes
- [ADR-051: MaintenanceRequest](051-maintenance-request.md), whose reconciler pattern the EscalationRequest follows
- [ADR-049: Node Validation](049-node-validation.md)
- [ADR-071: Device Scope for Partial Drains and Scoped Remediation](071-device-scope-from-configuration.md)
- [ADR-064: Node and Device Selection in Each Component](064-node-and-device-selection.md)
- [ADR-067: Kubernetes-Native Remediation Without a Database](067-nodehealth-remediation-without-a-database.md)
- [ADR-040: External Remediation Request](040-external-remediation-request.md)
- [#2359: Escalation ladder support](https://github.com/NVIDIA/NVSentinel/issues/2359)
- [#2247: Make NVSentinel vendor neutral](https://github.com/NVIDIA/NVSentinel/issues/2247)
- [#2697: Platform connector dedup suppresses an event that asks for a different action](https://github.com/NVIDIA/NVSentinel/issues/2697)
