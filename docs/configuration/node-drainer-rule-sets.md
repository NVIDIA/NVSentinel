# Stop a Drain with Rule Sets

A rule set selects nodes. When a node matches a stop rule set, node-drainer does not drain the node for that health event. node-drainer does not evict pods for that health event. fault-remediation does not create a maintenance CR for that health event.

node-drainer does not change the cordon or the taints that fault-quarantine applies. A `NoExecute` taint from fault-quarantine still evicts pods, because Kubernetes evicts them and not node-drainer.

## Fields

`ruleSets` is a list under `node-drainer`. Each entry has the fields below.

| Field | Required | Meaning |
| --- | --- | --- |
| `name` | Yes | A unique DNS-1123 label in node-drainer. Use at most 63 characters. |
| `enabled` | No | Set this to `false` to skip the rule set. The default is `true`. |
| `priority` | No | The highest number wins. The default is `0`. Equal numbers keep the list order. |
| `match` | Yes | Set `all` or `any`. Do not set both. |
| `drain.stop` | Yes | Set this to `true`. This stops the drain. |

Use `ruleSets: []` when no rules are needed. Helm treats a null value as unset.

Helm accepts integer priorities from `-9007199254740991` through `9007199254740991`.

`match.all` matches when every rule matches. `match.any` matches when one rule matches. Each list needs at least one rule.

A rule has `kind` and `expression`. Set `kind` to `Node`. CEL is the language that the rule uses to test the Node as `node`. The expression must return `true` or `false`.

A stop rule set accepts only `Node` rules. A `HealthEvent` rule fails the Helm install. It also fails startup.

Helm checks the structure of the rule. node-drainer checks the syntax of the expression at startup. It also rejects an expression with a known type that is not a boolean. A field read, such as `node.metadata.name`, has no known type at startup. node-drainer checks the result of that read when the rule runs, and a result that is not a boolean is a rule error. Use `helm upgrade --wait` to wait for the new pod to become ready.

Test for a label key before you read the value. A missing key makes the rule fail. If the failure decides the result, node-drainer retries the health event and does not drain the node. This continues until you fix the rule, the node gets the label, or the quarantine ends. A rule without the key test can prevent the drain on each node that does not have the label.

In an `all` list, a rule that returns `false` decides the result, even if another rule fails. In an `any` list, a rule that returns `true` decides the result. Refer to [Evaluation errors](#evaluation-errors).

```yaml
node-drainer:
  ruleSets:
    - name: quarantine-only
      priority: 100
      match:
        all:
          - kind: Node
            expression: >-
              "example.com/pool" in node.metadata.labels &&
              node.metadata.labels["example.com/pool"] == "quarantine-only"
      drain:
        stop: true
```

A node with the label `example.com/pool=quarantine-only` matches this rule set. node-drainer does not drain that node. Other nodes use their configured drain behavior.

## What a stop does

node-drainer records the health event status as `Stopped`. It sets the node label `dgxc.nvidia.com/nvsentinel-state` to `drain-stopped` when that label is `quarantined` or already `drain-stopped`. It does not evict pods. It does not create a custom drain CR.

The gauge `node_drainer_current_drain_stopped_nodes` is 1 for that node. The series is absent when the label has another value. The counter `node_drainer_events_processed_total` uses `drain_status="stopped"` for the health event. The counter `nvsentinel_rule_set_matches_total` counts the winning rule set. Its `service` label is `node-drainer`. Its `rule_set` label is the rule set name.

A stop does not end a drain that another health event already started. node-drainer records the stop on this health event. It leaves the node label as it is.

node-drainer evaluates rule sets for eligible health events with no stored drain decision. A health event with a stored decision keeps that decision.

`drainOverrides.skip` is a different result. node-drainer does not evaluate rule sets for that health event. It records the drain as already complete. fault-remediation can continue for that health event.

## When the stop ends

The node stays in `drain-stopped` until the quarantine ends, or until a later health event changes the node state. fault-quarantine removes the state label when the last failure recovers. It also removes the label when you remove the quarantine.

A health event that node-drainer stopped stays stopped. If you remove the matched label, node-drainer does not drain the node for that health event. A later health event can drain the node after the matched label is gone. Remove that label only when you want later health events to drain the node.

## A stop that a fault triggers

A stop rule set reads only the Node. For a stop that a fault triggers, use a node label that fault-quarantine adds for that fault.

1. In the existing `fault-quarantine.ruleSets` list, set `label` on the rule set for the fault. Use a label key that no other fault-quarantine rule set uses.
2. In `node-drainer.ruleSets`, add a stop rule set that matches that label.

If another fault-quarantine rule set sets the same label key to a different value, that value can replace the value that the stop rule set tests. The stop rule set then does not match, and node-drainer uses the configured drain behavior.

Set the `label` field of the fault-quarantine rule set as follows:

```yaml
label:
  key: example.com/hold
  value: investigate
```

Use this entry in `node-drainer.ruleSets`:

```yaml
- name: hold-for-investigation
  match:
    all:
      - kind: Node
        expression: >-
          "example.com/hold" in node.metadata.labels &&
          node.metadata.labels["example.com/hold"] == "investigate"
  drain:
    stop: true
```

fault-quarantine removes that label when the last failure of the quarantine recovers. After you uncordon the node yourself, fault-quarantine leaves the label on the node. The label then stops later health events. Remove the label when you want those events to drain.

fault-quarantine adds the label again for each later health event that matches its rule set. node-drainer then stops that health event, even if you removed the label before. node-drainer does not stop a health event with `drainOverrides.skip`, because it does not evaluate rule sets for that health event.

## Evaluation errors

node-drainer checks the enabled rule sets by priority. The highest priority is first. The first match wins. node-drainer does not check the rule sets after the winner.

If a rule set fails before a match, node-drainer makes no decision. It does not change the node label. It retries the decision. The first delay is `requeueBackoffBase`. Each later delay doubles. No delay is longer than 2 minutes, even if `requeueBackoffBase` is longer.

`nvsentinel_rule_set_errors_total` counts each failed attempt. The `rule_set` label is the rule set that failed. The `service` label is `node-drainer`.

If node-drainer cannot read the Node, it makes no decision and does not run the rule sets. It logs an error and retries with the same delays as a failed rule set. This failure does not increase `nvsentinel_rule_set_errors_total`.

A rule that reads a label without a test for the key fails on a node that does not have the label.

## Node cache

To decide a stop, node-drainer reads the Node from the API server. It reads the Node each time that it evaluates a health event with no stored drain decision. A rule therefore sees a label that fault-quarantine adds when it quarantines the node.

node-drainer gives a rule the same Node fields that its Node cache keeps. When an expression uses a fixed key, the cache keeps that label or annotation. An example is `node.metadata.labels["example.com/pool"]`. Reading the whole map or using a variable key keeps all entries of that map for every node. This increases memory use.

The cache drops `node.status`, and a rule does not see it. node-drainer logs a startup warning if a rule reads `node.status` or needs all labels or annotations.
