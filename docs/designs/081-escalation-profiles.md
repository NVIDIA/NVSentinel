# ADR-081: Fault Management — Escalation Profiles for Remediation

Status: Proposed (tracking issue [#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)). Supersedes the [Escalation ladder](070-vendor-neutral-core.md#escalation-ladder) section of ADR-070, and answers its open question [Who owns the escalation ladder?](070-vendor-neutral-core.md#who-owns-the-escalation-ladder).

## Context

A health event names one action. When that action does not fix the fault, NVSentinel has no next step. fault-remediation retries the action until it reaches `maxRemediationAttempts`, then labels the node `remediation-failed` and leaves it for an operator. Operators want an ordered set of repairs instead, for example a GPU reset, then a power cycle, then a support ticket ([#2359](https://github.com/NVIDIA/NVSentinel/issues/2359)).

ADR-070 planned this as an ordered list of actions in `HealthEvent`. The monitor would fill in a default, and an override could replace it. Working through that design showed three problems:

- **The list is policy, and it repeats in every event.** To change it, a platform would change every monitor, or write an override for each check.
- **Moving to the next step inside the same event breaks the drain.** node-drainer decides the drain from the action of the event before fault-remediation runs. If fault-remediation moved from a GPU reset to a power cycle on its own, the drain would be partial and the repair would cover the full node. The [scope check](071-device-scope-from-configuration.md#scope-check) of ADR-071 rejects that event.
- **It puts configuration in the schema**, and a protobuf field can never be removed.

Something has to notice that a step failed and start the next one through the normal pipeline, so that each step gets its own drain and CR. lifecycle-manager's MaintenanceRequest controller ([ADR-051](051-maintenance-request.md)) already publishes health events for any node.

External orchestrators can also own escalation. They take a node from NVSentinel through an ExternalRemediationRequest ([ADR-040](040-external-remediation-request.md)) and run their own sequence of repairs and checks. The core must still escalate without one.

## Decision

lifecycle-manager gets an escalation controller. A profile in its configuration is a named, ordered list of repairs. When a repair fails, the controller publishes a new health event with the next action of the profile.

1. **Profiles are named and live in configuration**, so a platform changes its policy in one place.
2. **Rule sets select the profile, and the event can name a default.** Rule sets in the format of [ADR-064](064-node-and-device-selection.md) select by the event and the node, and come first. If none matches, the profile in the metadata key `escalationProfile` applies. The event carries only the name, never the steps. An override ([ADR-021](021-health-event-property-overrides.md)) can also set it.
3. **Each step after the first is a new health event** from lifecycle-manager, with the action of the step. Every component keeps acting on one action per event, and each step gets the drain it needs.
4. **A handoff ends the profile.** A step with `CONTACT_SUPPORT`, or with an action that creates an ExternalRemediationRequest, is the last step. The controller does not time it out.
5. **The controller is off by default.** Installs that do not turn it on behave as today.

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
          steps:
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

- Each step names an action as `GetEffectiveActionName` returns it: a built-in action, or a custom action name. The chart fails if a step names an action with no `maintenance.actions` entry, except `CONTACT_SUPPORT`, which ends the profile on the existing `remediation-failed` path.
- Each step after the first has a `timeout`, 45 minutes by default (see [When a step fails](#when-a-step-fails)).
- fault-remediation runs the event's own action, as today. The fault enters the profile at the step with that action, and the controller starts the steps after it. If the profile has no step with that action, the fault does not escalate, and the controller logs it and increments a metric.
- A step that repairs one device must use the same entity type as the step before it, or a full-node action, because the escalated event keeps the entities of the original fault.

The chart ships the `gpu-device` profile and its rule set for the NVIDIA plugin of ADR-070.

### Selecting a profile

The escalation rule sets use the shared rule set schema of ADR-064 from `commons`, with a new outcome key, `escalation`: `profile: <name>` or `stop: true`. All other fields mean the same as in node-drainer and fault-remediation. Node rules let a platform choose the ladder for each group of nodes. For example, bare-metal nodes can go from a GPU reset to a power cycle, and VM nodes from a GPU reset to a VM replacement.

When fault-remediation first gives up on a fault, the controller selects a profile:

1. The first enabled rule set that matches, in order of `priority`, wins. `stop: true` means the fault does not escalate, even if the event names a profile.
2. If no rule set matches, the fault follows the event's `escalationProfile`.
3. Otherwise, the fault does not escalate.

A profile name that does not exist stops the escalation, with a log line and a metric. As in ADR-064, if a rule set before the winner cannot be evaluated, the controller does not decide, and tries again. The controller records the selected profile in its node annotation, so a label or configuration change does not move a fault to another profile in the middle of an escalation.

**Inputs.** lifecycle-manager does not read the event store. `HealthEvent` rules read the copy of the event in the quarantine annotation of the node, which fault-quarantine keeps until the fault clears. `Node` rules read the Node from the informer cache. CEL reads enum fields as numbers, so the shared CEL environment gets an `action` variable with the effective action name, which fault-remediation rule sets can use too.

### When a step fails

**The first step** fails when fault-remediation gives up on its equivalence group at `maxRemediationAttempts`. fault-remediation records the give-up as `exhaustedAt` (see [Changes in other components](#changes-in-other-components)). The `remediation-failed` label is not enough: fault-remediation also writes it for a CR that it cannot create, and other components stamp it again as new events arrive. The controller needs the cap, so the chart fails if the controller is on and `maxRemediationAttempts` is `0`.

**A later step** fails when the fault is still active `timeout` after the step started, or when fault-remediation gives up on the step's group. The fault is active while the monitor's entry stays in the fault-quarantine annotation, so the monitor is the check after each repair. The timeout must cover the repair and the time the monitor needs to report the device healthy again.

A step starts when its escalated event is in the fault-quarantine annotation, not when the controller publishes it. A publish can be lost, so if the event is not in the annotation within 5 minutes, the controller publishes it again with the same ID.

**A handoff step** does not time out. After a `CONTACT_SUPPORT` step, the node stays with the operator. After an ExternalRemediationRequest step, the external system owns the node. The controller does not publish for a node with the release taint of ADR-040, and it deletes its record when the node comes back.

**Several faults on one node.** The controller tracks each fault on its own. If two faults reach a full-node step, fault-remediation does not start a second CR in the same equivalence group while one is running, and janitor takes a per-node lock for each reboot, terminate and GPU reset. So the repairs never overlap. A full-node repair that fixes both faults clears both.

**A limit for the fleet.** The circuit breaker of fault-quarantine counts nodes that it cordons. A later step runs on a node that is already cordoned, so the breaker does not limit escalations. `maxConcurrentNodes` limits how many nodes can be in a step after the first. At the limit, the controller waits and increments a metric. Handoff steps do not count.

**State.** The controller records the profile and the current step for each escalated fault in its node annotation, `nvsentinel.dgxc.nvidia.com/escalation`. The record survives restarts and leader changes. The controller deletes it after the fault clears, so the next quarantine session starts the profile from the beginning.

**Watching nodes.** The controller shares lifecycle-manager's Node informer. A predicate enqueues only Nodes with the `dgxc.nvidia.com/nvsentinel-state` label or an escalation annotation, and the controller reads both annotations from the cache, with no API calls in a loop. The cache drops `managedFields` from Nodes to reduce memory.

**Node claim.** Before it publishes, the controller takes the per-node claim lease that the MaintenanceRequest and ValidationRequest controllers share. If a MaintenanceRequest holds the node, the controller waits: planned maintenance wins.

### The escalated event

The controller copies the fault-quarantine annotation entry of the fault, and changes these fields:

| Field | Value |
|---|---|
| `agent` | `lifecycle-manager` |
| `recommendedAction`, `customRecommendedAction` | The action of the next step |
| `id` | Derived from the node, the fault key, the profile and the step, so a retried publish has the same ID |
| `generatedTimestamp` | The time of publishing |
| `metadata` | Sets `escalationProfile`, and adds `escalationStep` and `escalatedFrom` (the ID of the original event). Adds all three keys to `keepMetadata` |

The check name, component class, version, entities, error codes, `isFatal` and processing strategy stay the same.

**Why its own agent.** fault-quarantine keys each annotation entry by agent, check, entity and other fields. With its own agent, the escalated event gets its own entry. With the monitor's agent, each new monitor event would write the original action back into the shared entry, and fault-remediation would run it again.

**Drain and repair.** On a quarantined node, fault-quarantine gives the event the status `AlreadyQuarantined`, and node-drainer decides the drain from the new action. So a full-node step after a partial drain gets a full drain.

**Quarantine rule.** When the controller is on, the fault-quarantine chart renders a rule set that matches `agent == "lifecycle-manager"` with a non-empty `escalationProfile`, like the bundled MaintenanceRequest rule set.

### Clearing

When the monitor's entry leaves the fault-quarantine annotation, the controller publishes a healthy event for its own entry. That event has the same agent, check and entities, so it clears only that entry. If the fault-quarantine annotation is gone, for example because an operator ended the quarantine, the controller deletes its record and publishes nothing.

platform-connectors keys node conditions by check name, so both events write the same condition. This is harmless, because the controller clears its entry only after the monitor reports the device healthy.

### Kubernetes mode

The design reads no event store, so it works with the Kubernetes datastore of [ADR-067](067-nodehealth-remediation-without-a-database.md). ADR-067 identifies a fault by its agent, check, component class and version, so the escalated fault is its own fault there too. Two things differ: the metadata keys reach the consumers only through `keepMetadata`, and the health-events-analyzer does not run.

### Changes in other components

- **fault-remediation** adds `exhaustedAt` to the equivalence-group state in its `latestFaultRemediationState` node annotation.
- **platform-connectors** adds `recommendedAction` and `customRecommendedAction` to the deduplication key. Otherwise the escalated event of a deduplicated check such as `SysLogsXIDError` matches the monitor's events and is stored with no action. An override that sets `escalationProfile` also adds it to `keepMetadata`.
- **fault-quarantine** compares the effective action, not only `recommendedAction`, when it decides whether an event replaces an existing entry. Today an entry that moves between two custom actions keeps the old one, because both are `CUSTOM`.
- **data-models** documents the three metadata keys in the comments of `HealthEvent`. No field changes.
- **commons** adds the `escalation` outcome and the `action` CEL variable.
- **lifecycle-manager** adds the controller, its `--enable-escalation-controller` flag and its configuration. In the chart, the projected token, the cross-node allowlist entry and the socket mount now follow "any controller that publishes is on", not only `maintenanceRequest`. The chart also fails if a rule set names a profile that does not exist.

### Backwards compatibility

The controller is off by default. The event schema does not change, and the new metadata keys, annotation fields and metrics are additive. Without `exhaustedAt` from an older fault-remediation, the controller does not escalate, so mixed versions during an upgrade fail closed.

## Rationale

- **Safety.** Every step goes through quarantine, drain and the scope check, so a power cycle never runs after a partial drain. The controller fails closed: without a clear give-up signal, it does nothing. `maxConcurrentNodes` limits disruptive steps across the fleet.
- **The platform owns the policy.** A platform changes its escalation by editing profiles and rule sets, not monitors. Its rule sets come before the profile that a monitor names, and `stop: true` turns escalation off for some nodes or faults. This answers the open question of ADR-070.
- **One rule format.** Operators learn no new format.
- **It works with external orchestrators.** A profile can try the cheap repairs in NVSentinel and then hand the node to an external system, which owns the rest.
- **Small changes to the pipeline.** node-drainer does not change, and modules still coordinate only through the event store and the Kubernetes API.
- **Testability.** The controller reuses the publisher and node claim of the MaintenanceRequest controller, and envtest and KWOK cover it without GPUs.

## Consequences

### Positive

- Monitors stay simple: they report a fault and one action, and can name a default profile.
- A platform can use a different ladder for each group of nodes.
- Each step has its own event, its own source and its own drain, so the event history shows each step.

### Negative

- Escalation needs lifecycle-manager.
- The chart cannot see that two rule sets match the same fault, or that a profile has no step with the event's action. These show only at run time, in a log line and a metric.
- A later step fails on a timeout. Other remediation systems move on as soon as a check after the repair fails. Here the monitor is the check, and a monitor that is slow to report a device healthy needs a long timeout. A timeout that is too short starts the next step early, and one that is too long keeps a broken node out of service longer.
- During a later step, the node can show `remediation-failed` from the first step. Operators can mistake an escalation in progress for a node that needs them.
- A fault that a repair clears, and that comes back in a later session, starts the profile from the beginning.
- If an operator turns the controller off while an escalation is open, nothing clears the escalated entry, and the node stays quarantined until an operator ends the quarantine.

### Mitigations

- The documentation explains how to size the timeout. The default covers a power cycle and a monitor restart.
- The escalation annotation and metrics show the profile, rule set and step of each node. The documentation tells operators to check the annotation before they act on `remediation-failed`.
- In database mode, the `MultipleRemediations` analyzer rule covers faults that come back across sessions within its window. An external orchestrator can track repeat failures by a stable hardware ID.
- Before turning the controller off, wait until no node has an escalation annotation, or end those quarantines by hand.

## Alternatives Considered

### An ordered list of actions in each health event

This is the design of ADR-070. **Rejected** for the reasons in [Context](#context). ADR-070 rejected configuration-only ladders because the monitor knows the safe order of repairs. Default profiles in the chart answer this: whoever ships the monitor ships the profile.

### Escalation only in an external orchestrator

fault-remediation would hand every unfixed fault to an external system through an ExternalRemediationRequest, and that system would run the ladder. **Rejected** as the only path, because the core must escalate without an external system. It stays supported: a profile can end with the handoff, and an install can leave the controller off and route faults straight to the external system.

### Next step chosen inside fault-remediation

fault-remediation would replace "give up" with "use the next action". **Rejected** because the drain was decided for the first action, so a step from a device repair to a full-node repair fails the scope check of ADR-071.

### Step chosen before the drain and recorded on the event

**Rejected** because it changes three modules and the event status schema, and fault-quarantine would need fault-remediation's attempt history.

### Escalation as health-events-analyzer rules

The `MultipleRemediations` rule already sends `CONTACT_SUPPORT` after repeated repairs. **Rejected** because the core-only profile of ADR-070 can run without the analyzer, and the event store does not show when fault-remediation gives up.

### The profile name in a new `HealthEvent` field

**Rejected** because the NodeHealth object of ADR-067 keeps only some fields of each fault, so the field would not reach fault-quarantine or lifecycle-manager in Kubernetes mode. A metadata key in `keepMetadata` works in both modes, without a schema change.

### Escalated event with the monitor's agent

The monitor's healthy event would then clear it. **Rejected** for the reasons in [The escalated event](#the-escalated-event).

## Notes

- **Non-goals:**
  - escalation across quarantine sessions;
  - escalation after a failed post-remediation validation, which would change the recommendation of [ADR-049](049-node-validation.md) to keep such nodes for an operator. A failed ValidationRequest could later replace the timeout as the signal for a later step;
  - repairs that cover more than one node, such as a rack.
- **Limits per step.** The first step uses the global `maxRemediationAttempts`, and each later step gets one attempt. A per-action attempt limit in fault-remediation would allow "reset three times, then power cycle once". It is a separate change.
- **Names.** The annotation and metadata keys use the existing `nvsentinel.dgxc.nvidia.com` prefix. [#2423](https://github.com/NVIDIA/NVSentinel/issues/2423) covers neutral names.

## References

- [ADR-070: Vendor-Neutral Core and Vendor Plugins](070-vendor-neutral-core.md), whose escalation ladder section this record supersedes
- [ADR-071: Device Scope for Partial Drains and Scoped Remediation](071-device-scope-from-configuration.md)
- [ADR-064: Node and Device Selection in Each Component](064-node-and-device-selection.md)
- [ADR-067: Kubernetes-Native Remediation Without a Database](067-nodehealth-remediation-without-a-database.md)
- [ADR-051: MaintenanceRequest](051-maintenance-request.md)
- [ADR-049: Node Validation](049-node-validation.md)
- [ADR-040: External Remediation Request](040-external-remediation-request.md)
- [#2359: Escalation ladder support](https://github.com/NVIDIA/NVSentinel/issues/2359)
- [#2247: Make NVSentinel vendor neutral](https://github.com/NVIDIA/NVSentinel/issues/2247)
