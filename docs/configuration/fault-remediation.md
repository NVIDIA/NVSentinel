# Fault Remediation Configuration

## Overview

The Fault Remediation module creates maintenance Custom Resources (CRs). These CRs trigger external repair systems to fix faulty nodes. This document gives all the Helm configuration options and extension points for system administrators.

## Configuration Reference

### Module Enable/Disable

Controls whether the Helm chart deploys the fault-remediation module in the cluster.

```yaml
global:
  faultRemediation:
    enabled: true
```

> Note: This module depends on the results from fault-quarantine and node-drainer. It also needs an enabled datastore. Therefore, also enable the datastore and the other modules.

### Resources

Defines CPU and memory resource requests and limits for the fault-remediation pod.

```yaml
fault-remediation:
  resources:
    limits:
      cpu: "200m"
      memory: "300Mi"
    requests:
      cpu: "200m"
      memory: "300Mi"
```

### Scheduling

The fault-remediation pod is placed like the other control-plane components. `global.systemNodeSelector` and `global.systemNodeTolerations` take precedence when they are not empty. Otherwise the pod uses its own values:

```yaml
fault-remediation:
  nodeSelector: {}
  affinity: {}
  tolerations: []
```

With no tolerations, the pod does not schedule onto tainted nodes, such as GPU nodes with a `nvidia.com/gpu` taint. It also gets the API server's default tolerations for `node.kubernetes.io/not-ready` and `node.kubernetes.io/unreachable`, 300 seconds each. When its node goes down, for example for a reboot that fault-remediation requested, Kubernetes evicts the pod after 300 seconds and the Deployment starts a new one on another node.

If every node that its node selector and affinity allow is tainted, the pod stays `Pending`: give it tolerations for those taints, in `global.systemNodeTolerations` or `fault-remediation.tolerations`, rather than a key-less `operator: Exists`, which also tolerates `not-ready` and `unreachable` without a time limit.

These values do not apply to the log-collector Job. That Job runs on the faulty node and has its own tolerations. See [tolerations](#tolerations) under Log Collector Configuration.

### Logging

Sets the verbosity level for fault-remediation logs.

```yaml
fault-remediation:
  logLevel: info  # Options: debug, info, warn, error
```

### Leader Election

The chart enables leader election. fault-remediation retries a lease renewal every 5 seconds for up to 60 seconds, so it keeps the lease during a short API server stall. When the leader pod stops or restarts, the next leader waits until the lease expires, about 90 to 100 seconds. janitor and lifecycle-manager use the same durations.

Three flags set these durations: `--leader-elect-lease-duration`, `--leader-elect-renew-deadline` and `--leader-elect-retry-period`. If you set only some of them, the flags that you do not set use shorter defaults. These are 15 seconds for the lease duration, 10 seconds for the renew deadline and 2 seconds for the retry period. The lease duration must be longer than the renew deadline. The renew deadline must be longer than 1.2 times the retry period. fault-remediation does not start with other values.

### Change Stream Resume Token

> **Important**: In step 4, start only one replica. If two replicas start at the same time, both can run the reset. The second reset can then discard the resume token that the first replica saved.

To make fault-remediation skip the accumulated health events and start from the current stream head, do these steps:

1. If a GitOps controller, such as Argo CD, manages NVSentinel, stop its reconciliation, as in [Stop reconciliation](../runbooks/mongodb-bitnami-to-percona-migration.md#step-2-stop-reconciliation-gitops-managed-installations-only). A running controller can restore the replicas during this procedure.
2. Scale fault-remediation to zero. Wait until no pod of fault-remediation exists.
3. Set the key of fault-remediation in the shared resume-control ConfigMap to `CREATE`.
4. Scale fault-remediation to one replica.
5. After fault-remediation sets the key back to `RESUME`, restore the replicas of fault-remediation.
6. If you stopped the reconciliation in step 1, start it again.

During the startup in step 4, fault-remediation does these actions:

- It resets only its own resume token. With MongoDB, it deletes the token. With PostgreSQL, it sets the token to the current head.
- It records a cold-start cutoff timestamp.
- It skips the startup cold-start recovery for that run.
- It resets the key to `RESUME`.

Later restarts still run the cold-start recovery, but only for records newer than the recorded cutoff.

These commands do steps 2 to 5. Run them one at a time. If a `kubectl wait` command fails, find the cause before you continue.

```bash
REPLICAS=$(kubectl -n nvsentinel get deployment fault-remediation -o jsonpath='{.spec.replicas}')
kubectl -n nvsentinel scale deployment/fault-remediation --replicas=0
kubectl -n nvsentinel rollout status deployment/fault-remediation --timeout=180s
kubectl -n nvsentinel wait --for=delete pod -l app.kubernetes.io/name=fault-remediation --timeout=180s
kubectl -n nvsentinel get configmap resume-control >/dev/null 2>&1 || \
  kubectl -n nvsentinel create configmap resume-control
kubectl -n nvsentinel patch configmap resume-control \
  --type merge \
  -p '{"data":{"fault-remediation":"CREATE"}}'
kubectl -n nvsentinel scale deployment/fault-remediation --replicas=1
kubectl -n nvsentinel rollout status deployment/fault-remediation --timeout=180s
kubectl -n nvsentinel wait configmap/resume-control \
  --for=jsonpath='{.data.fault-remediation}'=RESUME --timeout=180s && \
  kubectl -n nvsentinel scale deployment/fault-remediation --replicas="${REPLICAS:-1}"
kubectl -n nvsentinel rollout status deployment/fault-remediation --timeout=180s
```

## Maintenance Resource Configuration

Defines the Custom Resource that fault-remediation creates to trigger remediation actions.

### Configuration Structure

```yaml
fault-remediation:
  maintenance:
    actions:
      "COMPONENT_RESET":
        apiGroup: "janitor.dgxc.nvidia.com"
        version: "v1alpha1"
        kind: "GPUReset"
        scope: "Cluster"
        completeConditionType: "Succeeded"
        templateFileName: "gpureset-template.yaml"
        equivalenceGroup: "reset"
        supersedingEquivalenceGroups: ["restart"]
        impactedEntityScope: "GPU_UUID"

    templates:
      "gpureset-template.yaml": |
        apiVersion: {{.ApiGroup}}/{{.Version}}
        kind: GPUReset
        metadata:
          name: maintenance-{{ .HealthEvent.NodeName }}-{{ .HealthEventID }}
        spec:
          nodeName: {{ .HealthEvent.NodeName }}
          selector:
            uuids:
              - {{ .ImpactedEntityScopeValue }}
```

### Parameters

#### apiGroup

API group of the maintenance CRD that your maintenance operator installs.

#### version

API version of the maintenance CRD.

#### kind

Kubernetes Kind of the maintenance CRD.

#### scope

Determines whether the maintenance CRD is cluster-scoped or namespaced.

#### completeConditionType

The type of the status condition that gives the outcome of the maintenance. Fault-remediation reads this condition before it creates a new CR for the same equivalence group.

- If the status is `True`, the maintenance succeeded.
- If the status is `False`, the maintenance failed, and fault-remediation can create a new CR.
- If the condition is absent or its status is `Unknown`, the maintenance is in progress.

For `GPUReset`, use `Succeeded`. Janitor sets the `Complete` condition of a GPUReset to `True` when the GPUReset ends, also when the reset failed. Thus, `Complete` cannot show the difference between a failed reset and a successful reset.

#### namespace

Kubernetes namespace in which fault-remediation creates the maintenance CRs.

#### equivalenceGroup

Defines which remediation actions are equivalent for deduplication. The actions in the same group deduplicate against each other, even if the CRD types are different. If a previous CR of the group is in progress, fault-remediation creates no new CR. If that CR succeeded, fault-remediation creates no new CR for a health event that arrived before the CR. It marks that health event as remediated. A health event that arrives later can get a new CR.

#### supersedingEquivalenceGroups

Defines additional equivalence groups that are equivalent for deduplication. For example, the COMPONENT_RESET action in the reset group deduplicates with the RESTART_VM action in the restart group. The reason is that a node reboot has the same effect as a GPU reset. The inverse is not true.

#### impactedEntityScope

Set the impacted entity scope for an action that repairs one device, such as a GPU reset. Only `COMPONENT_RESET` and custom actions can have it. The value is an entity type in [`global.partialRemediationEntityTypes`](node-drainer.md#partial-drain), such as `GPU_UUID`. fault-remediation fails to start if the entity type is not there.

Each entity then has its own equivalence group: fault-remediation appends the value of the impacted entity to the equivalence group name. For example, each GPU that needs a reset is in its own equivalence group, with a name such as reset-`{GPU_UUID}`. The template gets the value as the impacted entity, so the CR acts on that device only.

#### Partial drains

When partial drains are on, node-drainer evicts only the pods that use one device for each action in `scopedActions`. The repair must then act on that device only. A reboot, for example, would stop the pods that were not drained.

- The chart fails the install or upgrade if a scoped action has no `maintenance.actions` entry, or if its entry does not set `impactedEntityScope` to the entity type that lists the action. For example, with partial drains on, map `COMPONENT_RESET` to a `GPUReset` with `impactedEntityScope: GPU_UUID`, not to the default `RebootNode`.
- At run time, fault-remediation compares the action with the drain that node-drainer recorded on the event. If the drain was partial and the action acts on the full node or on another device, fault-remediation creates no CR. It logs both scopes, increments `fault_remediation_processing_errors_total` with `error_type="drain_scope_mismatch"`, and retries the event with backoff. Fix the configuration of the action, and the next retry continues.

A full drain followed by a repair of one device is allowed. Events drained by a version that did not record the drain are not checked.

fault-remediation selects the first impacted entity of `impactedEntityScope` with a non-empty value, in health event order. This value names both the equivalence group and the device in the maintenance CR. If no such entity exists, fault-remediation creates no maintenance CR and retries the health event with backoff. It logs the error and increments `fault_remediation_processing_errors_total` with `error_type="impacted_entity_selection_error"`. The retries continue while the event still needs remediation; an event that is already remediated, has no recommended action, or whose quarantine has ended is acknowledged instead. If fault-remediation cannot read the node to check its quarantine, it retries the event and counts `error_type="quarantine_state_check_error"` instead. While such an event is retried, a healthy event for another device on the node does not set `remediation-failed` for it. A persistent count for one node means its monitor published an event without a usable entity. Check the monitor's event, then let the node recover through a healthy event or remediate it manually.

The template sets the name of the maintenance CR. The default templates name the CR after the node and the health event ID. fault-remediation then adds a dash and an 8-character hash of the request's target: the selected value of `impactedEntityScope`, or no value for an action without it. So each target of an event gets a CR of its own, also when the target changes between two tries of the event, for example after an upgrade or a change of `impactedEntityScope`. A CR that already has the name is the CR of the same request, and fault-remediation reuses it without reading it. When the name is longer than 253 characters, fault-remediation shortens the rendered part and keeps the hash.

A CR that an earlier version created keeps its name. fault-remediation records the name of each CR on the node, so it finds such a CR after the upgrade and does not create a second one for the same request. If the node has no record of the CR, for example because the node update failed before the upgrade, fault-remediation reuses a CR that has the name that the template renders, with no hash.

For a partial GPU drain, set `impactedEntityScope` to `GPU_UUID`. node-drainer uses the same selection rule for `GPU_UUID`, so the drain and the reset target the same GPU.

#### templates

Go template that generates the maintenance CR YAML. See the Template Extension Point section below.

## Template Extension Point

The maintenance template is a Go template that generates the Kubernetes CR YAML for remediation actions.

### Available Template Variables

- `.NodeName` (string) - Name of the node that needs maintenance
- `.HealthEventID` (string) - Unique ID of the triggering health event
- `.HealthEvent` (HealthEvent) - The entire content of the triggering health event
- `.RecommendedAction` (int) - Numeric code of the action that the CR runs (see [RecommendedAction Enum](../health-event-data-model.md#recommendedaction-enum)), or `27` (`CUSTOM`) for a custom action. This is the action of the health event, the tier of an escalation ladder, or the action that a [rule set](#rule-sets) selects
- `.RecommendedActionName` (string) - Name of the action that the CR runs: the action of the health event, the tier of an escalation ladder, or the action that a rule set selects. The action of the health event itself is in `.HealthEvent`
- `.ImpactedEntityScopeValue` (string) - The GPU_UUID used in COMPONENT_RESET remediation actions
- `.TraceID` (string) - Trace ID from the health event metadata
- `.SpanID` (string) - Span ID of the fault-remediation span
- `.ApiGroup` (string) - Value from `maintenance.actions.<ACTION>.apiGroup`
- `.Version` (string) - Value from `maintenance.actions.<ACTION>.version`
- `.Kind` (string) - Value from `maintenance.actions.<ACTION>.kind`
- `.Namespace` (string) - Value from `maintenance.actions.<ACTION>.namespace`

### Template Examples

#### Example 1: Basic Reboot Template

```yaml
maintenance:
  actions:
    "RESTART_VM":
      apiGroup: "janitor.dgxc.nvidia.com"
      version: "v1alpha1"
      kind: "RebootNode"
      scope: "Cluster"
      completeConditionType: "NodeReady"
      templateFileName: "rebootnode-template.yaml"
      equivalenceGroup: "restart"

  templates:
    "rebootnode-template.yaml": |
      apiVersion: janitor.dgxc.nvidia.com/v1alpha1
      kind: RebootNode
      metadata:
        name: maintenance-{{ .NodeName }}-{{ .HealthEventID }}
      spec:
        nodeName: {{ .NodeName }}
```

#### Example 2: Template with Conditional Logic

```yaml
maintenance:
  actions:
    "RESTART_VM":
      apiGroup: "maintenance.example.com"
      version: "v1"
      kind: "NodeMaintenance"
      scope: "Cluster"
      completeConditionType: "NodeReady"
      templateFileName: "maintenance-template.yaml"
      equivalenceGroup: "maintenance"

  templates:
    "maintenance-template.yaml": |
      apiVersion: maintenance.example.com/v1
      kind: NodeMaintenance
      metadata:
        name: maintenance-{{ .NodeName }}-{{ .HealthEventID }}
      spec:
        nodeName: {{ .NodeName }}
        {{- if eq .RecommendedAction 15 }}
        action: reboot
        {{- else if eq .RecommendedAction 25 }}
        action: terminate
        {{- else }}
        action: investigate
        {{- end }}
```

### Template Guidelines

1. **Unique Names**: Use `.NodeName` and `.HealthEventID` in the CR name to make the name unique
2. **Owner Reference**: The module automatically adds the Node as the owner, for automatic cleanup
3. **Action Codes**: Use conditional logic on `.RecommendedAction` for different repair types
4. **Names in Kubernetes mode**: In [Kubernetes mode](./kubernetes-mode.md), the template must render `metadata.name`, and the name must not use `.TraceID` or `.SpanID`. fault-remediation refuses a template with only `generateName`, and it sets `remediation-failed`

## Maximum Remediation Attempts

Sets the maximum number of attempts that fault-remediation makes for one equivalence group, for example `restart`, before the node returns to service.

```yaml
fault-remediation:
  maxRemediationAttempts: 0
```

Fault-remediation counts attempts, not retries:

- `1` allows one attempt and no retry.
- `3` allows two retries after the first attempt.
- `0` is the default and removes the cap.

When a node reaches the cap, fault-remediation sets the state label of the node to `remediation-failed` and stops. It leaves the node for an operator. This stops the remediation loop of a node when remediation never fixes the underlying fault.

With post-remediation validation, the quarantine ends when fault-quarantine gives the node to validation. But the node stays out of service until validation passes. Fault-remediation keeps the spent counts for requests in a pending hand-off or in the node's validation session. If a new fault starts a quarantine while one of those requests still holds the node, that quarantine keeps the count even if validation finishes later.

If the quarantine ends with no pending or registered request, fault-remediation clears its state. The count for the next fault starts from zero.

After validation releases the node, the count for the next fault also starts from zero. Fault-remediation drops the kept counts when that fault occurs. Thus, the `latestFaultRemediationState` annotation stays on the node until then. A cancellation of the quarantine resets the count immediately.

After the cap, the health monitors can send more health events for the same fault. Fault-remediation closes each of these health events before the log collector starts. Thus, a capped node gets no more log-collector Jobs.

If an unattended loop is worse than an unremediated node in your cluster, set a cap. With `0`, fault-remediation never sets `remediation-failed` because of a loop. Thus, an operator who watches only that state does not see the loop. If an operator detects remediation loops by other means, you can keep the value at `0`. Otherwise, set a cap.

In [Kubernetes mode](./kubernetes-mode.md), a quarantine session keeps at most 256 remediation records. When the list is full, fault-remediation sets `remediation-failed`, also with `0`.

## Escalation Ladders

A health event can have an escalation ladder. Its `recommendedAction` is then `USE_ESCALATION_LADDER`, and `escalationActions` lists the actions to try, in order. Each action is a tier of the ladder.

```yaml
fault-remediation:
  escalation:
    enabled: false
```

When `escalation.enabled` is `false`, fault-remediation runs the first action of the ladder, as for a health event with that single action.

When it is `true`, fault-remediation does not repeat an action that did not fix a fault. It runs the next tier in these cases:

- The maintenance CR of the current tier failed, or the CR was deleted.
- The CR succeeded, and the datastore stored an unhealthy health event for the same fault more than 30 seconds after the complete condition of the CR changed. A health event that the datastore stored during the repair does not count.

Two health events are for the same fault when they have the same component class, check, entities and error codes.

fault-remediation reads the ladder once, from the health event that starts the first tier. A later health event with another ladder does not change it. fault-remediation drops each tier that it cannot run, logs it, and increments `fault_remediation_escalation_tiers_dropped_total`:

- A tier whose action has no entry in `maintenance.actions`, except `CONTACT_SUPPORT`.
- A tier that repairs another kind of device than the tier before it, for example a NIC tier after a GPU tier. Every tier repairs the entities of the original fault.
- A tier that repairs a kind of device that the fault has no entity of, for example a NIC tier for a GPU fault.
- Each tier after a handoff tier.

A handoff tier is the last tier of a ladder. `CONTACT_SUPPORT` gives the node to the operator. An action that creates an ExternalRemediationRequest gives the node to an external system. When a ladder ends at `CONTACT_SUPPORT`, or its last tier fails, fault-remediation sets the node state label to `remediation-failed`. The node stays cordoned. The label stays `remediation-failed` when another fault on the node recovers.

When an ExternalRemediationRequest tier succeeds, or someone deletes the request, the external system gives the node back. If the fault is still there, fault-remediation creates a new ExternalRemediationRequest, as for a health event without a ladder. After a request that succeeded, a health event that the datastore stored while the request was open does not count.

`maxRemediationAttempts` counts only the first tier and each tier that runs again.

Each tier runs on the drain of the fault. If node-drainer drained only the device of the fault and the next tier repairs the full node, fault-remediation runs the current tier again. It then increments `fault_remediation_escalations_held_total` with the reason `narrow_drain`.

When the health monitor reports the fault healthy, fault-remediation clears the ladder of the fault after the CR of the current tier finishes. A healthy health event without an error code clears the fault for every error code. A healthy health event with error codes clears the fault only when it lists every error code of the fault. A healthy health event without entities clears the fault for every entity of the check. When the node returns to service, fault-remediation clears the ladders of all faults. It keeps the ladders in the `latestFaultRemediationState` annotation of the node.

Only database mode escalates. In [Kubernetes mode](./kubernetes-mode.md), fault-remediation runs the first tier of each ladder.

A [rule set](#rule-sets) that selects an action takes precedence over the ladder of the health event.

## Rule Sets

A rule set selects health events, and it either stops the remediation or selects the action.

- When a health event matches a stop rule set, fault-remediation does not remediate the node for that health event. It creates no maintenance CR. The node stays cordoned. Use a stop rule set to turn off remediation for a group of nodes, or for a type of fault.
- When a health event matches a rule set with `action`, fault-remediation uses that entry of `maintenance.actions` in place of the action of the health event. Use an action rule set to repair a group of nodes in a different way, for example to replace a VM where other nodes reset the GPU.

```yaml
fault-remediation:
  ruleSets:
    - name: hold-for-investigation
      priority: 100
      match:
        all:
          - kind: Node
            expression: >-
              "example.com/hold" in node.metadata.labels &&
              node.metadata.labels["example.com/hold"] == "investigate"
      remediation:
        stop: true
    - name: no-reboot-for-xid-79
      match:
        any:
          - kind: HealthEvent
            expression: "event.errorCode != null && '79' in event.errorCode"
      remediation:
        stop: true
    - name: partner-repair
      match:
        all:
          - kind: Node
            expression: >-
              "example.com/repair" in node.metadata.labels &&
              node.metadata.labels["example.com/repair"] == "partner"
      remediation:
        action: EXTERNAL_REPAIR
```

The first rule set stops remediation for a node with the label `example.com/hold=investigate`. The second stops remediation for every health event with XID 79. A health event without an error code has a null `errorCode`, so the rule tests for null first. The third sends each health event of a node with the label `example.com/repair=partner` to the `EXTERNAL_REPAIR` entry of `maintenance.actions`. Other health events use the entry for their own action.

`ruleSets: []` is the default.

### Fields

| Field | Required | Meaning |
| --- | --- | --- |
| `name` | Yes | A unique DNS-1123 label in fault-remediation. Use at most 63 characters. |
| `enabled` | No | Set this to `false` to skip the rule set. The default is `true`. |
| `priority` | No | The highest number wins. The default is `0`. Equal numbers keep the list order. |
| `match` | Yes | Set `all` or `any`. Do not set both. Each list needs at least one rule. |
| `remediation.stop` | One of `stop` and `action` | Set this to `true` to stop the remediation. |
| `remediation.action` | One of `stop` and `action` | A key of `maintenance.actions`. Fault-remediation uses this entry in place of the action of the health event. |

`match.all` matches when every rule matches. `match.any` matches when one rule matches.

A rule has `kind` and `expression`. The expression is CEL, and it must return `true` or `false`:

- `kind: Node` tests the Node as `node`. Fault-remediation reads the Node from the API server, so a rule sees the current labels.
- `kind: HealthEvent` tests the health event as `event`, as in the [fault-quarantine rule sets](./fault-quarantine.md#rule-sets).

Test for a label key before you read the value. A missing key makes the rule fail. If the failure decides the result, fault-remediation retries the health event and does not remediate the node. This continues until you fix the rule, the node gets the label, or the quarantine ends. A rule without the key test can prevent the remediation of each node that does not have the label.

In an `all` list, a rule that returns `false` decides the result, even if another rule fails. In an `any` list, a rule that returns `true` decides the result. Refer to [Evaluation errors](#evaluation-errors).

Helm checks the structure of each rule set, and that each `action` is a key of `maintenance.actions`. It fails the install or upgrade on an error. Fault-remediation checks the same at startup, and also checks the syntax of each expression at startup and does not start on an error. Use `helm upgrade --wait` to wait for the new pod to become ready.

### What a stop does

Fault-remediation evaluates the rule sets once for each health event, after node-drainer drains the node. It skips a health event with the action `NONE` and a health event that is already remediated. It evaluates before it reads the action, so a stop also applies to an action with no entry in `maintenance.actions`.

For a match, fault-remediation:

- Records the stop on the health event, with the name of the rule set. A retry of the same health event keeps the stop, and it does not evaluate the rule sets again.
- Creates no maintenance CR.
- Runs the log collector, if `logCollector.enabled` is `true`. When the node already reads `remediation-stopped`, the log collector does not run again.
- Sets the node label `dgxc.nvidia.com/nvsentinel-state` to `remediation-stopped` when it is `drain-succeeded` or already `remediation-stopped`. When it is `remediation-succeeded` or `remediation-failed`, fault-remediation computes the label again from the active failures of the node. A `remediating` label stays, because another health event of the node is being remediated.
- Closes the health event as not remediated. A stop does not count against `maxRemediationAttempts`, and a health-events-analyzer rule that counts remediations does not count it.

A health event that already has a recorded action keeps it. A rule set that you add later does not stop it.

### What an action does

Fault-remediation evaluates the rule sets at the same point as for a stop. For a match, the entry that the rule set selects replaces the action of the health event in each later step:

- The check for an action that has no entry. A rule set can select an entry for a health event whose own action has no entry, so the node is remediated and does not read `remediation-failed`.
- The equivalence group, the check for an existing maintenance CR, and the `maxRemediationAttempts` count of the entry.
- The maintenance CR and its template. `.RecommendedAction` and `.RecommendedActionName` in the template are the selected entry. Refer to [Available Template Variables](#available-template-variables).

Fault-remediation records the name of the rule set and the selected entry on the health event, before it runs the log collector. A retry of the same health event keeps the entry, and it does not evaluate the rule sets again. So if you change a node label or a rule set while a maintenance CR runs, that CR continues.

A rule set takes precedence over an [escalation ladder](#escalation-ladders). When a health event with a ladder matches a rule set with `action`, fault-remediation runs the selected entry and does not start the ladder for that health event. If the fault is already on its ladder, the rule set does not interrupt a repair that has the node:

- While the maintenance CR of the current tier runs, the health event waits. A health event from the time of a successful repair is closed as remediated.
- After `CONTACT_SUPPORT`, or after a failed `ExternalRemediationRequest` that nobody deleted, the node stays with the operator or the external system. Fault-remediation does not run the selected entry.

**Partial drains.** With `partialDrainEnabled`, node-drainer evicts only the pods that use the failed GPU for a `COMPONENT_RESET` health event. If a rule set selects an entry that acts on the full node for such a health event, for example a reboot or a VM replacement, the drain does not cover the action. Fault-remediation does not create the maintenance CR, because it would stop pods that were not evicted. It retries the health event until the configuration changes or the quarantine ends. Select an entry with the same `impactedEntityScope` for these health events, or match a rule only on health events that get a full drain.

A health event that an older node-drainer drained has no record of the drain scope. If the action of such a health event can get a partial drain, fault-remediation treats the drain as partial when a rule set selects the entry.

**Rollback.** A fault-remediation version without action rule sets ignores the recorded rule set name. If a health event with a ladder has a recorded entry but no maintenance CR yet, the older version can run a tier of the ladder instead. Before you roll back, remove the action rule sets, and wait until the health events that they matched have their maintenance CRs.

A health event that a [node-drainer stop rule set](./node-drainer-rule-sets.md) stopped never reaches fault-remediation, because node-drainer does not drain the node.

### When the stop ends

The node stays `remediation-stopped` until the quarantine ends, or until a later health event changes the node state. Fault-quarantine removes the state label when the last failure of the node recovers, or when you cancel the quarantine.

A stopped health event stays stopped. If you remove the label that a rule matched, a later health event of the node can be remediated.

### Metrics

- `fault_remediation_current_remediation_stopped_nodes` is `1` for each node in `remediation-stopped`.
- `fault_remediation_events_processed_total` counts a stopped health event with `cr_status="stopped"`.
- `nvsentinel_rule_set_matches_total` counts the winning rule set, with `service="fault-remediation"` and the rule set name in `rule_set`.
- `nvsentinel_rule_set_errors_total` counts a rule set that cannot be evaluated, with the same labels.

### Evaluation errors

Fault-remediation checks the enabled rule sets by priority. The first match wins. Fault-remediation does not check the rule sets after the winner.

If a rule set fails before a match, fault-remediation records nothing, does not change the node label, and retries the health event. If it cannot read the Node, it also retries, and the rule set error counter does not change.

## Update Retry Configuration

Controls the retry behavior when fault-remediation updates node annotations after it creates maintenance CRs.

```yaml
fault-remediation:
  updateRetry:
    maxRetries: 5
    retryDelaySeconds: 10
```

### Parameters

#### maxRetries

Maximum number of retry attempts if an annotation update fails because of conflicts or network issues.

#### retryDelaySeconds

Base delay in seconds between retry attempts. Fault-remediation uses exponential backoff.

## Log Collector Configuration

Fault-remediation can collect diagnostic logs from nodes before remediation. This feature is optional.

### Configuration

```yaml
fault-remediation:
  logCollector:
    enabled: false
    image:
      repository: ghcr.io/nvidia/nvsentinel/log-collector
      pullPolicy: IfNotPresent
    tolerations:
      - operator: Exists
    uploadURL: "http://nvsentinel-incluster-file-server.nvsentinel.svc.cluster.local/upload"
    gpuOperatorNamespaces: "gpu-operator"
    enableGcpSosCollection: false
    enableAwsSosCollection: false
    timeout: "10m"
    env: {}
```

### Parameters

#### enabled

Enables or disables automatic log collection before fault-remediation creates maintenance CRs.

#### image.repository

Container image for the log collector.

#### image.pullPolicy

Pull policy for the log collector image.

#### tolerations

Tolerations of the log-collector Job. The Job runs on the faulty node, which can carry any taint, for example the taints that fault-quarantine sets. The default tolerates every taint. Before this value existed, the Job used `fault-remediation.tolerations`. If you set that value to change the tolerations of the Job, set `logCollector.tolerations` instead.

#### uploadURL

HTTP endpoint to which the log collector uploads the collected logs.

#### gpuOperatorNamespaces

Comma-separated list of the namespaces that contain GPU operator components, for log collection.

#### enableGcpSosCollection

Enables the collection of GCP-specific SOS reports.

#### enableAwsSosCollection

Enables the collection of AWS-specific SOS reports.

#### timeout

Maximum time that fault-remediation waits for the log collection job to complete.

#### env

Additional environment variables to pass to the log collector container.

## Integration with External Operators

The fault-remediation module integrates with external maintenance operators:

1. **CR Creation**: Fault-remediation creates a maintenance CR from your template
2. **Operator Detection**: Your maintenance operator watches for new CRs
3. **Remediation Execution**: The operator does the remediation, for example a reboot or a termination
4. **Status Update**: The operator updates the CR status with completion or failure information
5. **Completion Detection**: Fault-remediation checks `completeConditionType` to detect completion

### Operator Requirements

Your maintenance operator must:

- Watch for CRs that match your configured `apiGroup`, `version`, and `kind`
- Update the CR status with a condition that matches `completeConditionType`
- Set the condition status to `True` on success and to `False` on failure
- Set `lastTransitionTime` on the condition when its status changes. With escalation enabled, fault-remediation compares it with the time of a later health event. If a `True` condition has no valid RFC 3339 `lastTransitionTime`, fault-remediation marks each later health event of the fault as remediated.
- Handle node reboots, terminations, or other remediation actions

### Example Operator Status Update

```yaml
status:
  conditions:
    - type: NodeReady
      status: "True"
      reason: RebootComplete
      message: Node successfully rebooted and returned to Ready state
      lastTransitionTime: "2025-11-28T10:30:00Z"
```
