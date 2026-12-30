<!--
Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->


# ADR-073: Fault Quarantine — Circuit Breaker Limits for Node Groups and Failure Domains

Status: Proposed (tracking issue [#2203](https://github.com/NVIDIA/NVSentinel/issues/2203))

## Table of Contents

1. [Context](#context)
   - [Options](#options)
2. [Decision](#decision)
   - [User journeys](#user-journeys)
3. [Implementation](#implementation)
   - [Configuration](#configuration)
   - [Membership](#membership)
   - [Counting](#counting)
   - [State, metrics, and reset](#state-metrics-and-reset)
   - [Validation](#validation)
   - [Failure domains](#failure-domains)
   - [Code](#code)
   - [Compatibility](#compatibility)
   - [Rollout](#rollout)
4. [Rationale](#rationale)
5. [Consequences](#consequences)
6. [Alternatives Considered](#alternatives-considered)
7. [Notes](#notes)
8. [References](#references)

## Context

fault-quarantine has one circuit breaker for the cluster. [#2203](https://github.com/NVIDIA/NVSentinel/issues/2203) describes two problems with this.

**One breaker for all node types.** The breaker measures its percentages against the nodes that match `gpuNodeLabel` ([#1228](https://github.com/NVIDIA/NVSentinel/issues/1228), [#1482](https://github.com/NVIDIA/NVSentinel/pull/1482)). But it counts the quarantines of every node that fault-quarantine quarantines. Some clusters have more than one node type, for example GPU nodes and nodes with LPU accelerators (LPU nodes). There, this has two effects:

- **The counts are mixed.** The quarantines of all node types count together against one set of limits. Thus a burst of quarantines on one node type can trip the breaker with limits that were sized for a different type. The types also share one set of limits, although they can fail in different ways.
- **A trip stops all nodes.** A trip stops the event stream, so no node of any type is quarantined or released until the reset.

This ADR is about the first effect. The second effect does not change: see [Decision](#decision) and [Future work](#future-work).

[ADR-070](070-vendor-neutral-core.md) lists the `gpuNodeLabel` count as GPU logic in a core component. The vendor-neutral work in [#2247](https://github.com/NVIDIA/NVSentinel/issues/2247) continues from there, and [#2421](https://github.com/NVIDIA/NVSentinel/issues/2421) moves the `gpuNodeLabel` default out of the core chart. This ADR supports that work: a node group gives the breaker a way to count nodes that does not depend on a vendor label, and the cluster breaker keeps `gpuNodeLabel` with no change until #2421 moves it.

**Failure domains.** Some nodes fail together. On a rack-scale system, one switch or power fault can make every node of the rack fail at the same time. The comments on [#2203](https://github.com/NVIDIA/NVSentinel/issues/2203) describe such failures. A breaker that is sized to stop a bad signal across the cluster trips on one failed rack. Limits that let a full rack be quarantined weaken the protection against all other failures.

[ADR-064](064-node-and-device-selection.md) defines how node-drainer and fault-remediation select groups of nodes with `Node` rules. It lists breaker limits for each group as a Non-goal. This ADR adds them, as a [separate ADR](https://github.com/NVIDIA/NVSentinel/pull/2026#issuecomment-6480632987).

### Options

1. A breaker for each node group, with optional failure domains (this ADR).
2. A fault-quarantine deployment for each node type.
3. A breaker for each fault-quarantine rule set.
4. A breaker for each `componentClass` or check.
5. Higher limits for the cluster breaker.
6. A static node group for each failure domain.

## Decision

fault-quarantine gets an optional list of node groups. A node group has the common part of the ADR-064 rule set schema, with only `Node` rules. It has one outcome key, `circuitBreaker`, which holds the limits of the group. Each node group has its own counts, limits, and metrics. A node in no group uses the cluster breaker. A node group can also count failure domains, one domain for each value of a node label.

The scope is small:

- Node groups change when a breaker trips. They do not change what a trip stops. A trip of any breaker still stops the event stream for all nodes, and the reset does not change. There is one ordered event stream with one resume position, so a trip that holds only the events of its own group is a larger change. It is in [Future work](#future-work).
- Fault-quarantine rule sets do not change.
- The design fails closed. If a rule error stops the placement of a node, a fallback breaker with its own limits counts the node. fault-quarantine does not use the limits of a later group or of the cluster breaker for the node.

### User journeys

1. **Two node types.** An operator has GPU nodes and LPU nodes in one cluster. The operator adds one node group for the LPU nodes, with its own limits. The operator also sets `maxNodes` on the cluster breaker, because node groups need a positive value and the chart default is 0. A burst of quarantines on the LPU nodes then counts only against the LPU limits, and the GPU nodes keep the cluster limits. A trip then needs the LPU nodes to reach their own limits. Such a trip still stops the event stream for all nodes, as today.
2. **No change.** An operator with one node type adds no node groups. The configuration, the breaker state, and the behaviour stay as they are today.
3. **A trip.** A breaker trips. The operator reads which breaker tripped, and which bound, from the `circuit-breaker` ConfigMap and from the metrics. The operator resets the breaker with the procedure of today.
4. **A new node type.** An operator adds nodes of a new type. Until the operator adds a node group for them, the cluster breaker covers them, as it does today.
5. **A failed rack.** An operator of a rack-scale system gives a node group a failure domain label. With a domain bound of 2, one rack can then be quarantined completely with no trip and no manual reset. A second rack with a quarantine in the same window trips the breaker.

## Implementation

### Configuration

```yaml
# The cluster breaker. No change to the keys. With node groups, each of its bounds counts only the nodes that match no enabled group.
circuitBreaker:
  enabled: true
  percentage: 50
  maxNodes: 10
  duration: "5m"

nodeGroups:                     # new, optional
  - name: lpu                   # required. Unique DNS-1123 label. "default" and "unplaced" are reserved
    enabled: true               # optional. Default: true
    priority: 10                # optional. Default: 0
    match:                      # required. Exactly one of all or any. Only kind: Node
      all:
        - kind: Node
          expression: >-
            "example.com/accelerator" in node.metadata.labels &&
            node.metadata.labels["example.com/accelerator"] == "lpu"
    circuitBreaker:             # the outcome. The limit keys of the cluster breaker
      percentage: 25
      maxNodes: 5
      maxCordonedNodes: 20
      duration: "15m"

unplacedCircuitBreaker:         # new, optional. The fallback breaker. Used only with node groups
  maxNodes: 2                   # optional. Default: 2
  maxCordonedNodes: 4           # optional. Default: 0, which turns it off
  duration: "5m"                # optional. Default: the duration of the cluster breaker
```

The values are examples.

- `name`, `enabled`, `priority`, and `match` have the meaning that ADR-064 gives them. This includes `enabled: true` as the default, and exactly one of `all` and `any`.
- The outcome is under one key, as in ADR-064. The limit keys in `circuitBreaker` have the meaning that they have for the cluster breaker. An omitted bound is 0, which turns it off. Validation requires some bounds (see [Validation](#validation)).
- A node group accepts only `kind: Node` rules, because a node group is a set of nodes.
- `circuitBreaker.enabled: false` at the top level turns off every breaker, as today. fault-quarantine still validates the node groups. A node group cannot turn off only its own breaker.
- The key is `nodeGroups` in the Helm values and in the TOML configuration. Node groups are set when `nodeGroups` has one or more entries, enabled or not.
- `unplacedCircuitBreaker` holds the limits of the fallback breaker. The fallback breaker counts each node with a placement error (see [Membership](#membership)). It exists when node groups are set, also when the key is omitted. With no node groups, fault-quarantine ignores the key and logs a warning. The key has the same name in the Helm values and in the TOML configuration.
- The fallback breaker has only the two absolute bounds and the window. It has no `match`, no percentage bounds, and no failure domains, because the number of nodes with a placement error is not a stable number to measure a percentage against. A bound of 1 is not valid, because the first quarantine would trip it.
- `maxNodes` of the fallback breaker is always on. Its default is 2, the smallest valid value: one node with a placement error can be quarantined with no trip, and a second such node in the same window trips the breaker.
- `maxCordonedNodes` of the fallback breaker is off by default, as an omitted bound of a node group is. A rule error on nodes that are already quarantined moves their standing count to the fallback breaker (see [Membership](#membership)), so a standing bound there can trip with no new quarantine. An operator who sets it accepts that trip.

A node group is the one place in fault-quarantine that defines a node type. ADR-064 deferred named selectors, and it said that `match` can accept a reference to one later. This ADR defines node groups only in fault-quarantine, and only the breaker reads them. [Future work](#future-work) lists a reference from a rule set to a node group.

### Membership

- A node belongs to one node group. It is the first enabled group that matches, in order of `priority`, the highest first. For equal priorities, the first group in the configuration wins. This is the "one winner" rule of ADR-064.
- A node that matches no enabled group uses the cluster breaker. `enabled: false` on a group moves its nodes to the next group that matches, or to the cluster breaker.
- fault-quarantine evaluates the rules with `commons/pkg/celrule` ([#2299](https://github.com/NVIDIA/NVSentinel/pull/2299)), with the same `node` variable as the `Node` rules of its rule sets. The node informer places each node when the node is added or changes.
- The node cache keeps the label and annotation keys that the group rules read, and the `topologyKey` label of each group.
- When fault-quarantine starts a quarantine, the log names the breaker that counts the node. A gauge reports the node count of each breaker.
- Match on labels that a node cannot change for itself. A node that can change its own labels can move itself to a group with other limits. It can also cause a rule error for itself, and the fallback breaker then counts the node.

Errors follow ADR-064, with two differences. Startup is stricter, and a fallback breaker counts a node with a rule error:

- An error in a group before the winner stops the placement of the node. The node then has a placement error. It does not fall through to a later group or to the cluster breaker, because those can have weaker limits. The fallback breaker counts the node until a change of the node, or a restart with a corrected rule, gives it a placement.
- Startup fails for a rule that does not compile. Startup also fails for a rule that reads a label or an annotation with no test for the key. ADR-064 logs a warning for such a rule, because its components can try again. Startup also fails for a rule that reads the status of the node, or that uses the node as a whole. The node cache of fault-quarantine does not keep the status. Such a rule would give an error on every node, and the fallback breaker would count them all, or it would never match. The key analysis in `commons/pkg/nodecache` already reports such a rule. After the node informer has synced, startup places every node. A rule error at this step does not stop startup, for one node or for many nodes. fault-quarantine handles it as a rule error at run time, so that an error on a node cannot stop a restart.
- node-drainer and fault-remediation try a failed decision again. The live event stream of fault-quarantine has no retry for one event, and a stop of the stream is a stop for all nodes. A monitor can also report a fault one time only, so an event that fault-quarantine does not act on can leave a node with a fault in service. Thus fault-quarantine does not wait for a placement. When a rule error stops the placement of a node, fault-quarantine logs an error that names the group, the rule, and the node, and it increments a counter of the rule errors of each group. An event that would start a quarantine for the node is then processed as for each other node. A cordon rule set that matches has made the decision to quarantine the node, and the placement error changes only the breaker that counts it. The check before the event reads the fallback breaker with the other breakers. If no breaker has reached a bound, the quarantine starts, the fallback breaker counts it, and the log of the quarantine names the fallback breaker and the placement error, so that the operator can correct the label or the rule. A forced quarantine counts in the standing count of the fallback breaker, as in each breaker. A fallback breaker that reaches a bound trips as each other breaker does.
- The fallback breaker counts only while the breaker is on. With `circuitBreaker.enabled: false` or in dry run, no breaker counts a node, so a rule error changes only the log and the counter.
- For a node that is quarantined when the rule fails, the rules for a node that moves apply (see [Counting](#counting)). The window entries of the node stay where they were recorded, with their domain results. The standing count of the node moves to the fallback breaker, because the standing count follows the placement. The node counts again in the breaker of its next placement. Its other events are processed as today: a later unhealthy event is added to the quarantine with no new cordon, and a healthy event releases the node.

### Counting

- **Window.** The window of a group counts each node that received a quarantine that is not forced while it was in the group. A node counts once, as today.
- **Standing bounds.** `maxCordonedNodes` and `maxCordonedPercentage` of a group count the nodes of the group that NVSentinel holds cordoned, with the rule of today. A node in `drain-stopped` or `remediation-stopped` (ADR-064) is still quarantined, so it counts.
- **Forced quarantines and manual changes.** These count as they do today. A forced quarantine does not count in the window, and it counts in the standing bounds. A node that an operator uncordons leaves the standing count.
- **Percentages.** A group measures its percentages against its own nodes. A group does not use `gpuNodeLabel`.
- **Caps.** The window node bounds of a group are capped at the number of nodes of the group, as those of the cluster breaker are today. The standing bounds of a group have no cap, as those of the cluster breaker have none today. A cap on a standing bound would trip a small group when all its nodes are cordoned, and it would trip again after each reset until a node is uncordoned. Thus a `maxCordonedNodes` that is more than the number of nodes of the group never trips. Startup logs a warning for such a bound. Use `maxCordonedPercentage` for a group whose size changes. A `maxCordonedPercentage` above 100 is not valid in a group. In the cluster breaker it is limited to the node count, as today.
- **The lowest threshold.** The threshold of a bound is the count at which it trips. When node groups are set, fault-quarantine computes each threshold as today: the lower of the percentage bound and the absolute bound, and then the cap for a window bound. If the result is 1, the threshold is 2. This applies to the window threshold and to the standing threshold of each breaker. A bound that is off stays off, and the rule for a group with no nodes applies first. A threshold of 1 trips at the first quarantine, and that trip stops all nodes. Examples are a group of four nodes with `percentage: 25`, and a cluster breaker that covers two nodes with `percentage: 50`. The domain bound and the fallback breaker have the same lowest value, 2, by validation, and an absolute bound of 1 is not valid (see [Validation](#validation)).
  - When the rule applies, the `bound` label and `trippedBy` name the bound that gave the value before the rule applied, for example `percentage` or `fleetSize`, and the threshold metric shows 2.
  - fault-quarantine logs a warning at startup. At run time, it logs a warning when the rule starts to apply to a bound, and not again while it still applies.
  - The cost: the quarantine of the only node of a breaker cannot trip that breaker, and a breaker with two nodes trips only after both nodes are quarantined. This is accepted, because the other choice is a trip at the first quarantine, which stops all nodes.
  - The rule of #2273 is not a node bound, and it is the one exception: when no node of the cluster matches `gpuNodeLabel`, one quarantine in the window of the cluster breaker still trips it, with the bound `noGPUNodes`, as today (see below).
  - With no node groups, the cluster breaker does not change.
- **The cluster breaker.** When node groups are set, the cluster breaker covers the nodes that match no enabled group. Each of its bounds, in the window and standing, counts only these nodes. It measures its percentages against the nodes that it covers and that match `gpuNodeLabel`, as today. Thus a node group for LPU nodes does not change the limits of the GPU nodes.
- **The total.** No bound applies across the breakers. The quarantine that makes a count reach a threshold also starts, and the trip stops the next event. Thus one breaker with a window threshold of T lets T quarantines start. With more than one breaker, a bad signal on all node types can start the sum of T - 1 for all breakers, plus 1. Each breaker counts in its own window. In the example in [Configuration](#configuration), with 20 or more LPU nodes and 20 or more GPU nodes, this is 4 + 9 + 1 = 14. With one breaker and `maxNodes: 10`, it is 10. The fallback breaker adds its threshold minus 1 when nodes have a placement error. The standing bounds add in the same way. Thus each node group raises the total, so keep the number of groups small. An operator who wants the total of today sets the bounds so that this sum is not more than the bound of today. Lower bounds on the cluster breaker have an effect after a rollback (see [Compatibility](#compatibility)). [Future work](#future-work) lists a bound across all breakers.
- **A node that moves.** If a label change moves a node to another group, its window entries stay where they were recorded, with their domain results. Its standing count moves with the node. For the domain bound of the new group, the rules for the domain of a node in [Failure domains](#failure-domains) apply.
- **The fallback breaker.** The fallback breaker covers the nodes with a placement error (see [Membership](#membership)). Such a node is in the node count of no other breaker: not of a node group, and not of the cluster breaker. Thus no percentage and no cap of those breakers includes it. The window and the standing bound of the fallback breaker count as those of a group do. Its bounds have no cap. The fallback breaker usually has very few nodes, and a cap at that number would trip it at the first quarantine. The rule for a group with no nodes does not apply to it: an entry in its window counts until it expires, also after the node gets a placement or is deleted.
- **A breaker that loses nodes.** A breaker computes its percentages and its cap from its node count at the time of each check, as the cluster breaker does today. The node count of a breaker decreases when a node moves to a different breaker, which includes the fallback breaker, or is deleted. The node count of the cluster breaker also decreases when a node loses `gpuNodeLabel`. The window entries of such a node stay, and they still count, until they expire or until the breaker forgets a deleted node. Thus, when the node count of a breaker decreases, the entries in its window can reach a node bound with no new quarantine, and the breaker then trips. This is by design, and the cluster breaker does the same today. fault-quarantine cannot tell a planned change from a fault that changes labels, so the breaker fails closed, and a label change cannot remove a quarantine from the window. A standing percentage bound follows the node count in the same way. When nodes that are not cordoned leave a breaker, its standing count can reach that bound with no new quarantine, and the breaker then trips. If every node leaves a node group, the group has no node count to compute a limit from, and the rule for a group with no nodes applies: the group does not trip. A new quarantine of a node that left counts in the breaker of its new placement. The window entries of the group stay, unless its last node was deleted, and they count again when a node comes back to the group before they expire. The cluster breaker is different: the rules for a breaker with no nodes apply to it (see below).

A breaker with no nodes:

- With no node groups, the cluster breaker keeps the rule of [#2273](https://github.com/NVIDIA/NVSentinel/pull/2273). When no node matches `gpuNodeLabel`, a quarantine in the window of a node that is still in the cluster trips the breaker. The rule finds a `gpuNodeLabel` that matches no node.
- With node groups, the rule of #2273 reads the same count as today: the nodes of the full cluster that match `gpuNodeLabel`, whichever breaker counts them. When no node of the cluster matches, the rule applies as today, and a quarantine in the window of the cluster breaker trips it. Thus a `gpuNodeLabel` that matches no node is still found, at the first quarantine of a node that is in no group. While every quarantined node is in a group, the label is not used and the rule does not trip. On a cluster with no GPU nodes, the operator puts every node in a group, or sets `gpuNodeLabel` to a label that the nodes have.
- With node groups, the cluster breaker can also cover no node that matches `gpuNodeLabel` by design: nodes of the cluster match the label, and the cluster breaker covers none of them. The rule of #2273 then does not apply, because the label is correct. The percentage bounds of the cluster breaker do not apply, and its absolute bounds apply to the nodes that it covers, with no cap. Thus an absolute bound that is more than the number of covered nodes never trips. When a node that matches `gpuNodeLabel` joins the cluster breaker, the percentage and the cap apply again, and the threshold can go down to 2. Startup logs a warning when the cluster breaker covers nodes and none of them matches `gpuNodeLabel`. Put such nodes in a group. Thus, when node groups are set, validation requires a positive `maxNodes` on the cluster breaker, so that the cluster breaker keeps a window bound. Validation also requires a positive `maxCordonedNodes` when `maxCordonedPercentage` is positive, so that the cluster breaker keeps a standing bound.
- A node group with no nodes does not trip. This is also true when its window has entries of nodes that left the group. A node counts in a group only because it matches the group. Thus a rule that matches no node gives an empty group, not a quarantine that is not counted. Startup logs a warning for each group with no nodes.
- Deleted nodes. The cluster breaker keeps its rule of today: it forgets the window entries of deleted nodes when the last node of the full cluster that matches `gpuNodeLabel` is deleted. This is the count that the rule of #2273 reads. A node group forgets the window entries of its deleted nodes when the last node of the group is deleted. A group that has no nodes because its nodes moved to a different group, or to the fallback breaker, forgets nothing. In each other case, the entry of a deleted node stays until it expires.

### State, metrics, and reset

- The `circuit-breaker` ConfigMap keeps its keys and their meaning. `status: TRIPPED` halts the event stream for all nodes. `cursor` stays one key, because there is one stream.
- When node groups are set and a breaker trips, fault-quarantine also writes a new key, `trippedBy`. It writes `trippedBy` in the ConfigMap update that sets `status` to `TRIPPED`, so a write that fails cannot leave a trip with no cause. A `TRIPPED` status with no `trippedBy` means that an operator or an older version set it. The key names the breaker and the bound, for example `lpu/maxNodes`, `unplaced/maxNodes` for the fallback breaker, or `default/percentage` and `default/noGPUNodes` for the cluster breaker. The bound names are those of the `bound` label of `fault_quarantine_breaker_threshold_nodes` today, and `maxDomains`. `fleetSize` names a bound that the node count limits, as today. In a node group it is always a window bound. In the cluster breaker it can also be a standing bound, with a `maxCordonedPercentage` above 100, as today. The `bound` label keeps the names of today, and no value of it changes. If more than one breaker has reached a bound at the same check, `trippedBy` names the first one in the order of membership, then the fallback breaker, with the cluster breaker last. In one breaker, the order is: the window node bounds, `maxDomains`, the standing node bounds. The window bounds come before the standing bounds, as today. fault-quarantine removes the key when `status` is `CLOSED` at startup.
- The reset is the reset of [ADR-022](022-circuit-breaker-reset-mechanism.md). The runbook gets one new step: read `trippedBy`.
- `fault_quarantine_breaker_state`, `fault_quarantine_breaker_utilization`, and `fault_quarantine_breaker_threshold_nodes` get a `group` label. The cluster breaker uses `group="default"`, and the fallback breaker uses `group="unplaced"`. The label is always present. On a trip, only the breaker that `trippedBy` names reports `state="TRIPPED"`. The other breakers keep `state="CLOSED"`, although the event stream is halted for all nodes. After a restart while tripped, the breaker that `trippedBy` names reports `TRIPPED`. If the key is absent, or it names a group that is not in the configuration, `group="default"` reports it. Thus the documented alert `fault_quarantine_breaker_state{state="TRIPPED"} == 1` still matches. Do not use the `CLOSED` series of one group to show that events are processed. A breaker with a node count of 0 reports a utilization of 0. The fallback breaker has no percentage bound, and it reports no utilization.
- Each breaker sets and deletes only its own series. Today the setters of the state and threshold metrics reset the full vector.
- A new counter reports the rule errors of each group. New gauges report the node count of each breaker, and the standing count and the standing threshold of each breaker that has a standing bound. The threshold metric of today shows only the bound that applies to the window, so these gauges show how near a breaker is to its standing bound before a trip. The node count of the fallback breaker is the number of nodes with a placement error. With failure domains, they also report the domain counts and the domain limits. No metric has a label for the domain.

### Validation

When node groups are set, startup fails when:

- a group has a `HealthEvent` rule, or a rule that does not compile,
- a rule reads a label or an annotation with no test for the key,
- a rule reads the status of the node, or uses the node as a whole,
- a `match` has neither or both of `all` and `any`, or an empty list,
- two groups have the same name, or a group is named `default` or `unplaced`,
- a group has an outcome key that is not `circuitBreaker`,
- a bound or the window of a group is not valid, with the checks of the cluster breaker,
- a group has no positive node bound,
- `maxNodes` or `maxCordonedNodes` is 1, in a group or in the cluster breaker,
- `maxCordonedPercentage` of a group is more than 100,
- the cluster breaker has a positive standing bound, and an enabled group has no positive `maxCordonedPercentage` or `maxCordonedNodes`,
- `failureDomains` has no `topologyKey`, or a `topologyKey` that is not a valid label key,
- `maxDomains` of `failureDomains` is omitted, negative, 0, or 1,
- a group has `failureDomains` and no positive `percentage` or `maxNodes`,
- a group has `failureDomains` and no positive `maxCordonedPercentage` or `maxCordonedNodes`,
- the cluster breaker has no positive `maxNodes`, or it has a positive `maxCordonedPercentage` and no positive `maxCordonedNodes`,
- `maxNodes` of the fallback breaker is less than 2, its `maxCordonedNodes` is negative or 1, or its window is not valid.

Validation reads only the configuration. A rule that depends on a node count applies at run time, and fault-quarantine logs a warning for it.

A node that moves into a group leaves the standing bound of the cluster breaker. The rule for the standing bound of a group makes sure that the node gets a standing bound in its group. A node with a placement error is the exception: the standing bound of the fallback breaker is off by default (see [Configuration](#configuration)), so only its window bound limits such nodes. Startup logs a warning when the cluster breaker has a standing bound and the fallback breaker has none. The startup error for a cluster breaker with no positive `maxCordonedNodes` names the key to set, because the Kubernetes mode of ADR-067 sets only `maxCordonedPercentage` by default (see [Future work](#future-work)).

A rule error on a node does not stop startup (see [Membership](#membership)). Startup logs the node count of each breaker, which includes the fallback breaker. In dry run, fault-quarantine does not build the breaker, as today. It still validates the node groups, and it logs a rule error on a node as a warning, because no breaker counts the node.

### Failure domains

A node group can count failure domains. This is step 2 of the [rollout](#rollout).

```yaml
nodeGroups:
  - name: racks
    match:
      all:
        - kind: Node
          expression: >-
            "nvidia.com/gpu.present" in node.metadata.labels &&
            node.metadata.labels["nvidia.com/gpu.present"] == "true"
    circuitBreaker:
      maxNodes: 40                      # safety net. (maxDomains - 1) domains, and a small margin
      maxCordonedNodes: 120             # standing bound. Three domains, and a small margin
      duration: "5m"
      failureDomains:
        topologyKey: example.com/rack   # one failure domain for each value of this label
        maxDomains: 2                   # a second domain with a quarantine in the window trips
```

- `topologyKey` works like `topologyKey` in Kubernetes topology spread constraints. Each value of the label is one domain.
- `maxDomains` limits the number of different domain results among the window entries of the group. A domain counts once, however many of its nodes have an entry.
- There is no domain bound for the standing count. The standing node bounds are the only standing bounds of a group with failure domains. A count of the domains that have a cordoned node would trip on single nodes that wait for repair in different racks, which is a usual state of a large cluster. [Future work](#future-work) lists a standing domain bound.
- A domain has no limit of its own, so a full domain can be quarantined. The window node bounds of the group apply to all its domains together, as a safety net. A `maxDomains` of N lets N - 1 full domains be quarantined. A node bound trips when the count reaches it. Thus each window node bound must be more than `maxDomains` - 1 times the size of the largest domain, by one node or more. Set `maxNodes` to that product plus a small margin, and not higher. The lower of the percentage bound and the absolute bound applies, as today. Thus, if the group also sets `percentage`, the threshold that the percentage gives (the percentage of the node count of the group, rounded up) must also be more than that product. If not, the percentage bound trips before a full domain is quarantined. Example: 10 domains of 36 nodes with `percentage: 10` give a threshold of 36, and one full domain trips. The cap applies in each case: the node count of the group must be more than that product. A percentage follows the node count of the group, so check it again when the group changes size, or omit it. Validation cannot make this check, because the size of a domain is not known at startup. With correct labels, a higher node bound gives no benefit, because the domain bound stops the next domain. A higher node bound also weakens the protection for nodes with a missing or wrong domain label. The example is for domains of 36 nodes.
- Set `maxCordonedNodes` for the number of full domains that can be quarantined at one time, plus a small margin. If it is not more than the size of one domain, one failed domain trips the breaker.
- `maxDomains` trips when the count reaches it, as `maxNodes` does. A value of 1 is not valid, because the first quarantine would trip it.
- A domain bound is not a node bound. If the domain labels are wrong or missing, the node bounds stop a bad signal. Thus `maxDomains` needs a positive `percentage` or `maxNodes`, and a positive standing bound (see [Validation](#validation)).

With `maxDomains: 2`, one failed domain does not trip, and it needs no reset. A bad signal that hits nodes in many domains trips at the second domain. Two faults in two domains in the same window, which are not related, also trip. On a large cluster, single faults in two domains in one window can be usual, and each such pair trips the breaker. Thus set `maxDomains` above the number of domains that usually get a quarantine in one window, or use a short window, and size `maxNodes` for the `maxDomains` - 1 full domains that this permits.

`maxDomains` counts only the domains in one window. A bad signal that reaches one domain in each window never reaches it. An example is a change that is rolled out rack by rack and that causes faults. With the sizing above, the window node bounds do not trip either. Only a standing bound stops such a signal, after it has quarantined some full domains. Thus validation requires a positive `maxCordonedPercentage` or `maxCordonedNodes` in each group that has `failureDomains`.

The domain of a node:

- A domain result has one of two kinds: a label value, or no label. No label is its own kind, and it is not a label value. Thus a node whose label has the value `unknown` is in an ordinary domain with that name. A label with an empty value counts as no label.
- fault-quarantine fixes the domain of a node when it starts the quarantine. It reads the label of the `topologyKey` of the group one time, at that time, and it stores the result in a new quarantine annotation. It does this for each quarantine, also for a forced quarantine and for a quarantine with no cordon. A later change, loss, or arrival of the label does not change a stored result, and a restart does not change it. [#2203](https://github.com/NVIDIA/NVSentinel/issues/2203) asked for this rule.
- **The annotation.** The annotation is `quarantineHealthEventFailureDomains`. It holds one result for each `topologyKey`, with its kind, for example `{"example.com/rack": {"value": "r1"}}` and `{"example.com/rack": {"noLabel": true}}`. A stored result does not change while the quarantine continues. At the start of a quarantine, fault-quarantine replaces the full annotation. If the breaker of the node has no `topologyKey`, it removes the annotation. It does this in the node update that writes the other quarantine annotations, so a quarantine that this version starts has a stored result from its start. When the quarantine ends, fault-quarantine removes the annotation with the other quarantine annotations. It also removes the annotation when an operator uncordons the node. Thus a quarantine that this version starts never uses a result from an earlier quarantine of the node. [Compatibility](#compatibility) gives the one exception, after a rollback.
- **A missing result.** A quarantined node can have no stored result for the `topologyKey` of its group. Examples: the quarantine started before the group had failure domains, the `topologyKey` of the group changed, or the node moved from a group with a different `topologyKey` or with no failure domains. fault-quarantine then reads the label of that key when it first needs the result of the node in that group, and it adds the result for that key to the annotation. It does not replace or use a result for a different key. It also does not replace a result that is already stored for the same key: if a different writer stored one first, fault-quarantine uses that result. If the write fails, fault-quarantine counts the node with the result that it read, and it tries to write that result again. Thus a rack value never counts as a domain in a group that counts zones, and quarantines in many racks that are older than the domain bound do not count as one domain. Until a write succeeds, the result that fault-quarantine read is only in memory, and a new window entry of the node uses it. A restart does not keep it. After a restart, the node still has no stored result, and this rule applies again: fault-quarantine reads the label at that time, and the domain bound counts the node with the result of that read. That result can be different from the result before the restart. The node bounds apply with no change.
- **The window.** `maxDomains` counts the results of the window entries of the group. As today, fault-quarantine records a node in the window when a quarantine that is not forced starts, and when a later event adds the cordon to a node that is already quarantined. Each time, the entry holds the result of the node for the `topologyKey` of the group at that time: its stored result, or the result in memory while a write has not succeeded (see **A missing result**). The window is in memory, as today, and a restart does not keep it. An entry does not change after it is recorded: a later change of the annotation, the end of the quarantine, or a quarantine in a different group does not change it. A node has one entry in a window, as today: when fault-quarantine records the node again in the same group and the same window, the new entry replaces the first one. Thus, if the label of the node changed between two quarantines, the window counts the node in its new domain only. A node is in one domain, and its latest result is that domain. An entry stays until it expires, or until the breaker forgets a deleted node ([Counting](#counting)).
- A node with the result no label counts in one shared domain for its group, the unknown domain. The name is not a label value. fault-quarantine logs a warning and reports these nodes in a metric. One domain for each such node would count a rack without labels as many domains, and a failed rack would trip.
- The unknown domain has a cost. Nodes without a label can be in different racks, but they all count as one domain, so the domain bound cannot find the second rack. Only the node bounds protect against a failure or a bad signal on such nodes. The breaker then trips at the node bound. With labels, it trips at the domain bound, which is the first quarantine in the domain that reaches the bound. The metric for nodes without a domain label shows this exposure before a fault occurs.
- Match the group on a stable label, not on the domain label. A node then stays in its group when it loses its domain label.
- A static rack label is the most stable key. `nvidia.com/gpu.clique` and the [Topograph](../INTEGRATIONS.md#topology-awareness-topograph) domain label are also valid keys, and a cluster with no rack label can use them. A discovery component computes these labels, so they can change or disappear during a fault. A rack that is divided into NVLink partitions has one `nvidia.com/gpu.clique` value for each partition. A failed rack then counts as more than one domain, and it can trip `maxDomains`. On such a cluster, use a rack label, or set `maxDomains` to the number of partitions of a rack plus 1. The stored result covers a node from the start of its quarantine. It does not cover a node that loses or changes its label before its quarantine, and it does not cover a result that fault-quarantine reads later because it was missing.
- fault-quarantine cannot verify the domain label. A label that is missing, wrong, or changed before the quarantine can make the domain bound count too many domains or too few. Too many: a node of a failed domain counts in the unknown domain or in a new domain, one failed domain counts as two, and the breaker can trip early. Too few: a node gets the label value of a different domain, two domains count as one, and the domain bound does not find the second domain. In each case the node bounds apply with no change, and they are the protection. `trippedBy`, the domain annotations, and the metric for nodes without a domain label show the cause of a trip. A static label prevents these cases. [Future work](#future-work) lists ways to keep the domain of a node.

A cluster that is one domain gets no benefit from a domain bound. A failure of the full domain and a bad signal on every node give the same counts there. The window node bounds are capped at the number of nodes of the group, so the breaker trips when every node is quarantined in one window. A group of one node is the exception (see **The lowest threshold** in [Counting](#counting)). The operator chooses between that trip and `circuitBreaker.enabled: false`.

### Code

- The node group type is a small type in fault-quarantine with the field names of the ADR-064 common part. It uses `commons/pkg/celrule` and the common part and the validation of `commons/pkg/ruleset` ([#2209](https://github.com/NVIDIA/NVSentinel/issues/2209), [#2409](https://github.com/NVIDIA/NVSentinel/pull/2409)). Both are on main. This ADR adds no second rule set layer to `commons`.
- The breaker gets one instance for each node group and one for the cluster. The check before each event reads the counters of every breaker. Fault-quarantine rule sets and their evaluator do not change.
- This work does not change the files of the ADR-064 implementation, except the node cache key list in fault-quarantine.

### Compatibility

- With no node groups, the configuration, the state, and the behaviour do not change. There are no group rules, so no node has a rule error, and there is no fallback breaker.
- **The cluster breaker when node groups are set.** Its keys do not change, but these rules are new: it covers only the nodes in no group, `maxNodes` must be positive (the chart default is 0), a bound of 1 is not valid, a positive `maxCordonedPercentage` needs a positive `maxCordonedNodes`, and a threshold that would be 1 is 2. Thus a configuration that is valid with no node groups can stop startup when the first group is added.
- **A known change to the metrics.** The three breaker metrics gain the `group` label, with `group="default"` for the cluster breaker. This is the only change to a metric that exists today. No metric and no label is renamed or removed, and no label value changes, so this follows the additive path of the compatibility rule of the repository. But a new label on a metric of today can still change a query, so this ADR records it as a known change for the maintainers to accept. The reason for the label: the series of a node group and the series of the cluster breaker are the same measurement, and one metric must have one set of label names. The other option is a second set of metrics for the node groups, and each dashboard and alert would then read two metrics for one breaker state. The effects on a query of today:
  - A selector with no `group` matcher still matches, and with no node groups each metric has the same number of series as today.
  - At the upgrade, and again at a rollback, each series gets a new identity. A query over a range that includes that time reads two series, and an alert that fires at that time resolves and fires again.
  - An operation between a breaker metric and a metric with no `group` label needs `ignoring(group)` or `on(...)`.
  - After node groups are set, each metric has one series for each breaker. A query that reads `fault_quarantine_breaker_utilization` or `fault_quarantine_breaker_threshold_nodes` as one series must select `group="default"`, or aggregate by `group`. An aggregation that drops `group` adds the breakers together.
- A `status` of `TRIPPED` at upgrade time halts every breaker, as today.
- An older version reads `status` with the same meaning. It ignores `trippedBy`, the domain annotation, `nodeGroups`, and `unplacedCircuitBreaker`, and its cluster breaker then covers all nodes. Thus only the limits of the cluster breaker apply after a rollback. Before a rollback, make sure that these limits fit all nodes. An older version counts every quarantined node of the cluster against the standing bounds of the cluster breaker. If that count has already reached a bound, the older version trips at its first event, and again after each reset. This is likely if the bounds of the cluster breaker were lowered for the node groups. An older version does not write, change, or remove `trippedBy`. If an older version trips, a `trippedBy` from an earlier trip can stay in the ConfigMap and name the wrong cause. Thus remove the `trippedBy` key after a rollback. An older version does not remove the domain annotation when a quarantine ends. At startup, a newer version removes the domain annotation from each node that is not quarantined. One case remains: a node that an older version quarantined again keeps the result of its earlier quarantine until the quarantine ends. The domain bound can then count that node in the wrong domain, and the node bounds apply with no change. To prevent this case, remove the `quarantineHealthEventFailureDomains` annotation from all nodes after a rollback.
- A running pod reads the breaker state from the ConfigMap only at startup. During a rolling update, the old and the new pod can each process events with their own configuration for a short time. This is true today for each change to the breaker configuration. Turn on node groups in a separate rollout, after the new version runs.

### Rollout

1. Node groups with node bounds: the configuration, membership and its rule errors, the fallback breaker, counting, `trippedBy`, the `group` label, the rule error, node count, and standing count metrics, and validation, with their documentation.
2. Failure domains: `failureDomains`, the domain annotation, and the domain metrics, with their documentation.

Each step is a separate PR. A cluster with no node groups does not change at either step, except for the `group` label on the three breaker metrics (see [Compatibility](#compatibility)). Step 2 changes only fault-quarantine. It adds no shared code and it does not change the files of the ADR-064 implementation, so step 1 can merge and release without it. The documentation that changes is the [configuration](../configuration/fault-quarantine.md), the [circuit breaker documentation](../circuit-breaker.md), the [runbook](../runbooks/circuit-breaker.md), and [METRICS.md](../METRICS.md).

Tests:

- Unit tests: the winner, equal priorities, a disabled group, and a rule error before and after the winner. A node with a rule error before the winner has a placement error: an event for it starts the quarantine, the fallback breaker counts it in its window and in its standing count, and no node group and not the cluster breaker counts it. A forced quarantine of such a node counts only in the standing count of the fallback breaker. The rule error counter of the group increases, and the node count of the fallback breaker includes the node until it gets a placement. With the default `maxNodes`, a second node with a placement error that is quarantined in the same window trips the fallback breaker, and `trippedBy` names it. A quarantined node that gets a placement error: its window entries stay with their domain results, its standing count moves to the fallback breaker, a later unhealthy event adds no cordon, and a healthy event releases it. When the node gets a placement again, it counts in the standing count of that breaker, and its entry in the window of the fallback breaker stays until it expires. Quarantined nodes that get a placement error while `maxCordonedNodes` of the fallback breaker is set: the breaker trips when its standing count reaches the bound, with no new quarantine. With `maxCordonedNodes` omitted, they do not trip it. A rule error at startup, for one node and for every node, does not stop startup. With the breaker off, a rule error does not change a quarantine. The validation of the fallback breaker: a `maxNodes` of 0 and of 1, a `maxCordonedNodes` of 1, and a group named `unplaced`. With no node groups, the key is ignored with a warning. The window and the standing count of each group. A group with no nodes. The cluster breaker when node groups are set: with no node of the cluster that matches `gpuNodeLabel`, a quarantine in its window trips it, and with every node that matches in a group, the rule of #2273 does not apply. A window percentage, a cap, and a standing percentage that give a threshold of 1, in a group and in the cluster breaker: the threshold is 2, the `bound` label keeps the name of the bound, and a warning is logged one time. A breaker with one node: the quarantine of that node does not trip it. With no node groups, a threshold of 1 stays 1. With node groups and no node of the cluster that matches `gpuNodeLabel`, one quarantine still trips, and `trippedBy` is `default/noGPUNodes`. A group whose every node is cordoned: the standing bound has no cap, and the breaker trips only at the configured bound. Only the breaker that `trippedBy` names reports `TRIPPED`. Startup removes `trippedBy` when `status` is `CLOSED`. `trippedBy` and `status` are in one ConfigMap update. The series of each group. The domain of a node at quarantine, stored, and unknown. A node with no label and a node whose label has the value `unknown` count as two domains. A label with an empty value counts as no label. A quarantined node with no stored result for the `topologyKey` of its group: an older quarantine, a changed key, and a move to a group with a different key. After a move, the window entries of the first group keep their domain. A node that is quarantined in one group, released, and quarantined in a second group with the same `topologyKey` and a different label value: the window entry of the first group keeps the first value, and the second quarantine stores the second value. A second record of a node in the same group and window replaces its entry. When the label of the node changed between the two quarantines, the domain count has only the new result. A forced quarantine stores a result and has no window entry. A quarantine with no cordon that gets a cordon later: the new entry holds the stored result, also when the label changed. A quarantined node that moves between groups with the same `topologyKey` keeps its stored result. A quarantined node that moves from a group with no failure domains gets a result when it is first needed. The start of a quarantine replaces a domain annotation that remains from an earlier quarantine, and removes it when the breaker of the node has no `topologyKey`. Startup removes the domain annotation from a node that is not quarantined. A manual uncordon removes the domain annotation. A missing result that a different writer stored first is used, and a failed write is tried again with the same result. A failed write and then a restart, with a label that changed in that time: fault-quarantine reads the label again, and the node counts with the result of the new read. `trippedBy` for a domain bound, and for two breakers that reach a bound at the same check. A group forgets the entries of deleted nodes when its last node is deleted. A breaker whose node count decreases while it has window entries, by a move, by a rule error, and by a deletion: the entries stay, the percentages and the cap follow the smaller node count, and the breaker trips when the entries reach a node bound. A group whose nodes that are not cordoned leave: the breaker trips when the standing count reaches the standing percentage bound. A group whose every node moves to a different group while it has window entries: the group does not trip, and the entries count again when a node comes back before they expire. `trippedBy` for each of the three bound kinds in one breaker, in order. `trippedBy` for a window bound that the cap sets: the value is `fleetSize`. The validation of `failureDomains`, which includes `maxDomains` with no positive `percentage` or `maxNodes`. A signal that reaches one domain in each window: `maxDomains` does not trip, and the standing bound trips. A node that is quarantined with no label keeps the unknown domain when its label appears and after a restart. Nodes without a domain label, some in one rack and some in a second rack: they count as one domain, and the node bound trips. A node that loses its label before the quarantine counts in the unknown domain. A node whose label changes to the value of a different domain counts in that domain. The node bounds for a domain bound of 2 and of 3, with `maxNodes` and with `percentage`: a full domain is quarantined with no trip only when each window node bound is more than the size of the domains that the domain bound permits. The validation of the cluster breaker when node groups are set: no positive `maxNodes`, and a positive `maxCordonedPercentage` with no positive `maxCordonedNodes`. A `maxNodes` of 1 and a `maxCordonedNodes` of 1 in the cluster breaker. The validation of a group: a rule that reads the status of the node, a rule that uses the node as a whole, a `maxNodes` of 1, a `maxCordonedNodes` of 1, a `maxCordonedPercentage` above 100, no standing bound while the cluster breaker has one, `failureDomains` with `maxDomains` omitted or 0, and `failureDomains` with no standing bound. The gauges for the standing count and the standing threshold of each breaker that has a standing bound.
- E2E tests: a burst on one node type trips by the limits of its group. A full domain is quarantined with no trip, and a second domain trips. A restart while tripped restores `trippedBy` and the series. A rule error on one node: that node is quarantined and the fallback breaker counts it, a second node is quarantined in its group, and a restart completes. With no node groups, nothing changes except the `group` label.

## Rationale

- **One way to select nodes.** A node group uses the `Node` rules and the common part of ADR-064, so operators write one type of rule.
- **One definition of a node type.** The node group is the one place in fault-quarantine that says what a node type is.
- **Small scope.** The effect of a trip, the reset, and the rule sets do not change. There is still one event stream with one resume position. The work uses only shared code that is on main.
- **Opt-in.** A cluster with no node groups does not change, except for the `group` label on the three breaker metrics.
- **Fail closed.** A rule error never moves a node to the limits of a later group or of the cluster breaker. A fallback breaker with its own limits counts a node with a rule error, so a node with a fault is still quarantined. A node with a missing or wrong domain label keeps the node bounds of its group. Only the domain bound can count such nodes incorrectly, and the node bounds limit that case.
- **One deployment.** One component owns the quarantine annotations of each node and reads the event stream.

## Consequences

### Positive

- A burst of quarantines on a node type that has its own node group counts only against the limits of that group. It does not count against the limits of the other node types.
- Each node type gets limits that fit how it fails.
- One failed domain, for example a rack, can be quarantined completely with no trip and no manual reset.
- The reset is the reset of today, and `trippedBy` names the breaker that tripped.

### Negative

- A trip of any breaker still stops quarantines and releases for all nodes.
- The limits of a breaker follow its node count. When the node count of a breaker decreases, by a label change, a rule error, or a deletion, the breaker can trip with no new quarantine (see [Counting](#counting)). The operator then resets the breaker as today.
- Operators have more configuration and more metrics.
- No bound applies across the breakers. Each node group raises the number of quarantines that a bad signal on all node types can start before a trip (see [Counting](#counting)).
- `maxDomains` does not stop a bad signal that reaches one domain in each window. Only a standing bound stops it, so a group with failure domains must have one.
- A node with a placement error has no standing bound by default, because the standing bound of the fallback breaker is off by default.
- When node groups are set, the quarantine of the only node of a breaker cannot trip that breaker, because the lowest threshold is 2.
- Startup rejects a rule that does not compile or that reads a key with no test (see [Validation](#validation)). But a rule can still fail at run time, for one node or for many nodes. The fallback breaker then counts those nodes until the rule or the nodes are corrected, and its window bound is small by default. Thus a rule error on many nodes, together with faults on some of them, can trip the fallback breaker, and that trip stops the event stream for all nodes. If the operator sets `maxCordonedNodes` on the fallback breaker, a rule error on nodes that are quarantined can trip it with no new quarantine, because their standing count moves to it (see [Membership](#membership)). While a node has a placement error, a new quarantine of the node has no entry in the window of a group. Thus the domain bound does not cover such a node.
- The bounds of a group with domains depend on the size of a domain, so each cluster needs its own values.
- On a cluster that is one domain, the breaker cannot tell a failed domain from a bad signal on every node.
- For nodes without a domain label, the domain bound is weaker, because it counts them as one domain. The node bounds limit that case.
- With a domain label that a discovery component computes, a label that disappears or changes during a fault can make the domain bound count too many domains or too few. The node bounds limit both cases.
- The membership rule (one winner) is different from the fault-quarantine rule sets (every match applies).
- A node type is defined in two places: the `Node` rules of the quarantine rule sets and the node group. If the two differ, the quarantines of those nodes count against a different breaker than the operator expects. A node always counts against one breaker: the group that the node matches, the cluster breaker, or the fallback breaker. A group whose nodes no quarantine rule set covers never counts a node.

### Mitigations

- Startup rejects a rule that does not compile or that reads a key with no test, so most incorrect rules stop startup before the first event.
- The node count of the fallback breaker shows the nodes with a placement error, and the documentation gives an alert for a value above zero. The rule error counter shows the group, and the log names the node. Thus the operator can correct a rule or a label before the fallback breaker reaches a bound.
- The `group` label lets operators make an alert for each group.
- The documentation gives sizing rules for groups with domains.
- The documentation states the membership rule, with a link to ADR-064.
- The node count of each breaker, in the startup log and in the metrics, shows a difference between the two definitions of a node type. A reference from a rule set to a node group removes the second definition (see [Future work](#future-work)).

## Alternatives Considered

### Approach

#### A fault-quarantine deployment for each node type

**Rejected** because: two deployments in one cluster share state with fixed names. These are the `circuit-breaker` ConfigMap, the resume position, and the quarantine annotations on the nodes. The standing bounds of each deployment would count the nodes of the other.

#### A breaker for each fault-quarantine rule set

The limits go on each quarantine rule set, and the breaker needs no rules of its own.

**Rejected** because:

- A quarantine has no single owner. Every rule set that matches an event applies, and the breaker records the node once.
- Rule sets select events, not node types. A rule set usually covers every node type, so its breaker would measure against the full cluster.
- One node type usually has more than one rule set. A bad signal would divide its count between their breakers.

#### A breaker for each `componentClass` or check

**Rejected** because: the breaker protects capacity, and capacity is a property of nodes. A node with events of two classes would count in two breakers.

#### Higher limits for the cluster breaker

**Rejected** because: limits that fit a large node group remove the protection for a small one. Limits that let a full rack be quarantined weaken the protection against a bad signal across racks.

#### A static node group for each failure domain

**Rejected** because: a cluster can have many racks. The groups would be written by hand, and no bound would apply across the racks. In this ADR, `maxDomains` and the node bounds of a group apply across the domains of the group.

### Details

#### Limit keys next to `match`

**Rejected** because: ADR-064 puts the outcome under one key that names the stage. The node group follows that form.

#### Treat a group rule error as no match

**Rejected** because: the node then falls through to a later group or to the cluster breaker, which can have weaker limits.

#### Stop the event stream on a group rule error

**Rejected** because: an error on one node would then stop the quarantine and the release of all nodes.

#### Skip the event of a node with a group rule error

fault-quarantine does not quarantine a node with a rule error until the node has a placement, and it skips each event that would start a quarantine for the node.

**Rejected** because: a cordon rule set that matches has made the decision to quarantine the node, and the rule error changes only the breaker that counts it. A monitor can report a fault one time only. A skipped event then leaves a node with a fault in service, with no later event to start the quarantine.

## Notes

### Non-goals

- Drain and remediation limits for each node group. ADR-064 rule sets select the drain and the remediation.
- A definition of node groups that other components share.
- A change to the fault-quarantine rule sets.
- A trip that holds only the events of its own group.

### Future work

- **A reference from a rule set to a node group.** A quarantine rule set could name node groups, for example `nodeGroups: [lpu]`, in place of a `Node` rule of its own. The operator would then define a node type one time for the quarantine rules and for the breaker. This is the named selector that ADR-064 deferred. It is not in this ADR, because it changes the rule set layer while the ADR-064 work on that layer is in progress.
- **A trip that holds only its own group.** A held event needs its own recorded status. A replay needs a rule for a node that has recovered in the meantime. A follow-up ADR can design this.
- **A bound across all breakers.** A limit on the sum of the counts of all breakers would keep the total of today when node groups are added. It needs a rule for the nodes of the fallback breaker, and a name in `trippedBy`.
- **A standing domain bound.** A limit on the number of domains that have cordoned nodes would stop a bad signal that reaches one domain in each window, before the standing node bound. A domain must count only when it has more than a set number of cordoned nodes. If not, single nodes that wait for repair in different racks reach the bound. This needs a second key and its own sizing rules.
- **Failure domains on the cluster breaker.** To use domains, a cluster with one node type needs a node group that matches every node. `failureDomains` on the top-level `circuitBreaker` would remove that need.
- **The domain of a node that loses or changes its label before its quarantine.** This ADR counts the node in the unknown domain or in the domain of the new value, so the domain bound can count too many domains or too few. A later change can correct this in one of two ways. In the first, fault-quarantine writes the domain to an annotation on each node of the group when it first reads the label. The value is visible and a restart does not change it, but fault-quarantine then writes to nodes that are not quarantined. In the second, the domain bound does not count the unknown domain, and only the node bounds apply to its nodes. This needs no state, but the domain bound is weaker for a node without a label.
- **A report in dry run.** A report-only evaluation in dry run could show the counts of each group. Operators could then size the limits before a live run.
- **Automatic reset.** A trip latches by design, and the operator chooses between replay and discard at the reset (ADR-022). [#2203](https://github.com/NVIDIA/NVSentinel/issues/2203) asks for a reset with no operator action after the nodes recover. A follow-up ADR can propose one.
- **The reconcile loop of ADR-067.** [ADR-067](067-nodehealth-remediation-without-a-database.md) adds a reconcile loop to fault-quarantine, next to the loop on the event stream. The circuit breaker limits the quarantines in that loop as today. The node groups, the counting, and the fallback breaker of this ADR do not depend on the event stream, so they apply to that loop with no change. The text of this ADR on the event stream and its resume position is for the loop of today. In its Kubernetes mode, ADR-067 sets `maxCordonedPercentage` to 10 by default, with no `maxCordonedNodes`, and it sizes etcd with that limit. With node groups, [Validation](#validation) rejects that default: the operator sets `maxCordonedNodes` on the cluster breaker, and a standing bound in each group. The number of nodes that NVSentinel holds cordoned at one time is then limited by the sum of the standing bounds of all breakers, and the etcd sizing of ADR-067 must use that sum. The standing bound of the fallback breaker is off by default, so an operator who needs a fixed limit for the sizing also sets it.
- **Rolling update.** `strategy: Recreate` on the fault-quarantine Deployment would stop two pods from processing events at the same time during a rollout.

## References

- [#2203](https://github.com/NVIDIA/NVSentinel/issues/2203): circuit breaker limits for each node group, and the input on failure domains
- [#1903](https://github.com/NVIDIA/NVSentinel/issues/1903): heterogeneous cluster support
- [ADR-064](064-node-and-device-selection.md): node and device selection in each component
- [ADR-070](070-vendor-neutral-core.md): vendor-neutral core
- [#2247](https://github.com/NVIDIA/NVSentinel/issues/2247), [#2421](https://github.com/NVIDIA/NVSentinel/issues/2421): the vendor-neutral work, and the move of the `gpuNodeLabel` default
- [ADR-022](022-circuit-breaker-reset-mechanism.md): circuit breaker reset mechanism
- [ADR-067](067-nodehealth-remediation-without-a-database.md): remediation without a database, and the reconcile loop of fault-quarantine
- [#1228](https://github.com/NVIDIA/NVSentinel/issues/1228), [#1482](https://github.com/NVIDIA/NVSentinel/pull/1482): the GPU nodes as the breaker fleet
- [#2272](https://github.com/NVIDIA/NVSentinel/issues/2272), [#2273](https://github.com/NVIDIA/NVSentinel/pull/2273): the breaker on a cluster with no GPU nodes
- [#2299](https://github.com/NVIDIA/NVSentinel/pull/2299): the shared CEL rule evaluators
- [#2209](https://github.com/NVIDIA/NVSentinel/issues/2209), [#2409](https://github.com/NVIDIA/NVSentinel/pull/2409): the shared rule set package
- [Circuit breaker documentation](../circuit-breaker.md) and [runbook](../runbooks/circuit-breaker.md)
