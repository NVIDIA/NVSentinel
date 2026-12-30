# Runbook: Circuit Breaker Troubleshooting

## Overview

This runbook shows how to investigate and reset a tripped circuit breaker. The circuit breaker automatically trips when NVSentinel cordons too many nodes within a short time window. Then it blocks new remediation actions until someone resets it manually.

This is the canonical reset procedure. The [circuit breaker overview](../circuit-breaker.md) explains the concepts, and refers you to the steps here.

**Key points:**

- The circuit breaker does NOT reset automatically. It needs manual intervention
- Remediation in progress continues, but NVSentinel takes no new actions
- Processing halts for **all** health events, including healthy ones. Thus, while the breaker is tripped, fault quarantine does not uncordon recovered nodes automatically
- Resetting the breaker does not uncordon anything. Uncordon recovered nodes yourself in step 6
- Reset the breaker only after you investigate and fix the root cause

On a cluster with one or two GPU nodes, the default 50% threshold trips on the first cordon. If that is the cause, reset the breaker as described below. Then change the breaker configuration, so that a single cordon does not trip the breaker again. On a cluster with one GPU node, disable the breaker. On a cluster with two GPU nodes, set `percentage` to `100` and `maxNodes` to `0`. See [Small clusters](../circuit-breaker.md#small-clusters).

## Procedure

### 1. Verify Status

```bash
kubectl get cm circuit-breaker -n nvsentinel -o jsonpath='{.data.status}'
```

- `TRIPPED` = protection mode active
- `CLOSED` = normal operation

### 2. Identify Cordoned Nodes

```bash
# List cordoned nodes
kubectl get nodes | grep SchedulingDisabled

# Count affected nodes
kubectl get nodes | grep SchedulingDisabled | wc -l
```

### 3. Investigate Root Cause

Check each cordoned node:

```bash
kubectl describe node {NODE_NAME}
```

Examine the **Conditions** and **Events** sections for hardware failures.

### 4. Analyze the Pattern

- **Same error on all nodes?** → Configuration issue or infrastructure problem
- **Specific node group affected?** → Likely a deployment issue or a rack level infrastructure problem
- **Issues resolved?** → Temporary infrastructure problem

### 5. Check for Flapping Health Checks

Query kube-state-metrics to see historic node conditions:

```promql
# Count condition transitions over the last hour (flapping = frequent changes)
changes(kube_node_status_condition{condition=~"Gpu.*|SysLogs.*", status="true"}[1h]) > 0

# View current GPU/Syslog conditions across all nodes
kube_node_status_condition{condition=~"Gpu.*|SysLogs.*", status="true"} == 1
```

If health checks flap, this typically shows an infrastructure issue that resolves itself (short network outages, storage latency and other transient issues). Such an issue needs a deeper investigation of the underlying infrastructure.

### 6. Uncordon Affected Nodes

Uncordon the nodes that are healthy again. This step is manual for two reasons:

- A tripped breaker stops fault quarantine from processing the healthy events that normally uncordon the nodes.
- Resetting the breaker in step 7 does not retroactively uncordon anything.

Find the nodes whose condition cleared, but that are still cordoned:

```bash
kubectl get nodes | grep SchedulingDisabled

# List the node's Gpu/SysLog conditions that are still True. Every one must clear
# before you uncordon. The lookup has to succeed first: an empty result from a
# failed kubectl call is indistinguishable from a healthy node.
if CONDITIONS=$(kubectl get node {NODE_NAME} \
     -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type}{"\n"}{end}'); then
  echo "$CONDITIONS" | grep -E "^(Gpu|SysLog)" || echo "no Gpu/SysLog condition is True"
else
  echo "node lookup failed - do not uncordon"
fi
```

Do not uncordon a node while any `Gpu` or `SysLog` condition is still `True`. A match on the condition name alone is not enough, because a present condition can be in either state. If you uncordon a node whose fault is still active, the scheduler immediately puts workloads onto broken hardware again.

Then uncordon each one:

```bash
kubectl uncordon {NODE_NAME}
```

### 7. Reset Circuit Breaker

⚠️ **Reset the breaker only after you fix the root cause**

Choose the appropriate reset mode based on your situation:

#### Option A: Apply the current state of accumulated events (recommended)

Use `cursor: RESUME`, also after a long trip. Set the cursor explicitly: if an earlier `CREATE` reset was interrupted, the cursor can still be `CREATE`, and a patch of the status alone leaves it there. Fault quarantine applies the current state of the health events that accumulated while the breaker was tripped, not their history. Faults that recovered during the trip are not replayed, and faults that are still present are quarantined. The one exception is a MongoDB resume token that expired or is invalid while fault quarantine has no cold-start cutoff stored yet. See [Resetting the Circuit Breaker](../circuit-breaker.md#resetting-the-circuit-breaker).

Faults that are still present can trip the breaker again. Before you reset, check how many nodes still have a fault (for example, their node conditions). If they would reach the threshold, repair them first, or raise the threshold (see [Configuration](../circuit-breaker.md#configuration)).

```bash
kubectl patch cm circuit-breaker -n nvsentinel \
  -p '{"data":{"status":"CLOSED","cursor":"RESUME"}}'
kubectl rollout restart deploy fault-quarantine -n nvsentinel
kubectl rollout status deploy fault-quarantine -n nvsentinel
```

#### Option B: Discard accumulated events

Use `cursor: CREATE` only when you deliberately abandon the backlog, for example because its health events are wrong. Fault quarantine discards the health events that accumulated while the breaker was tripped, and starts from the latest. Faults that started during the trip, and are still present, are never quarantined, because health monitors do not report them again. Before the reset, find the nodes that still have a fault (for example, from their node conditions), and cordon them yourself. Otherwise workloads keep landing on them.

In [Kubernetes mode](../kubernetes-mode.md), `CREATE` asks for the next report of each open fault on each node that fault quarantine does not quarantine. Such a fault counts only after its monitor reports it again.

A manual cordon only stops new scheduling. NVSentinel does not quarantine or remediate the node until its fault is reported again. For a fault from the Kubernetes object monitor, a restart of the monitor alone does not report it again: the monitor keeps the match in the `nvsentinel.nvidia.com/k8s-object-monitor-policy-matches` node annotation, and on startup it checks saved matches only for recovery. After the reset, remove that match's key from the annotation's JSON map (keep the other keys), then restart the monitor. It then reports the fault again.

```bash
kubectl patch cm circuit-breaker -n nvsentinel \
  -p '{"data":{"status":"CLOSED","cursor":"CREATE"}}'
kubectl rollout restart deploy fault-quarantine -n nvsentinel
kubectl rollout status deploy fault-quarantine -n nvsentinel
```

> **Note:** The cursor automatically resets to `RESUME` after startup. You do not need to change it back manually.

### 8. Verify Normal Operation

Monitor for 15-30 minutes:

```bash
# Watch circuit breaker status
kubectl get cm circuit-breaker -n nvsentinel -o jsonpath='{.data.status}'

# Monitor nodes
kubectl get nodes -w
```

> **Note:** If you also watch the `fault_quarantine_event_backlog_count` gauge, its value can be `-1`, which means unknown. After the step-7 restart, it is possible that nothing is left to count (a `CREATE` cursor skipped the backlog). On PostgreSQL, the watcher does not support counting at all, so the gauge stays `-1` there.
