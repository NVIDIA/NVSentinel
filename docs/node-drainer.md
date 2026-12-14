# Node Drainer

## Overview

The Node Drainer module is the evacuation coordinator of NVSentinel. When the Fault Quarantine module quarantines nodes because of hardware faults, Node Drainer safely evacuates the eligible workloads from the affected nodes. Kubernetes then reschedules the workloads on healthy nodes. Some pods stay on the node, for example system pods, DaemonSet pods and pods outside your drain configuration.

Node Drainer acts as an evacuation coordinator. Before repairs on a building start, an evacuation makes sure that everyone exits safely and in an orderly manner. In the same way, Node Drainer makes sure that the eligible workloads leave the faulty nodes safely before maintenance or repairs occur.

### Why Do You Need This?

When the Fault Quarantine module cordons a node, the cordon only stops the scheduler from placing *new* workloads there. Existing workloads continue to run on the faulty hardware. This can cause these problems:

- **Continued failures**: Training jobs continue to crash on faulty GPUs
- **Data corruption**: Computation results become unreliable
- **Resource waste**: Other nodes in distributed jobs wait for the slow or faulty node
- **Delayed repairs**: You cannot fix the hardware while workloads still run on it

Node Drainer solves these problems in these ways:

- **Evicts pods gracefully** from quarantined nodes
- **Respects pod disruption budgets** to keep applications available
- **Handles different workload types** with appropriate eviction strategies
- **Gives status updates**, so that you can track the drain progress
- **Works with Kubernetes**, so that Kubernetes reschedules the workloads on healthy nodes
- **Does partial drains**, to drain only the pods that use unhealthy GPUs (when possible)

## How It Works

Node Drainer watches the datastore for quarantined nodes, and safely evacuates their workloads. It does these steps:

1. Receives the health events of quarantined nodes from the datastore
2. Decides if a full drain or a partial drain is necessary
3. Determines the eviction mode from the namespace configuration or pod policies (labels or owner kind)
4. Evicts pods with the Kubernetes Eviction API (respects PodDisruptionBudgets)
5. Monitors the progress, and handles stuck or slow-terminating pods
6. Updates the status when the drain is complete

Node Drainer skips pods in system namespaces. It typically does not evict DaemonSets, because they are system-critical.

## Configuration

Configure the Node Drainer module through Helm values:

```yaml
node-drainer:
  enabled: true
  dryRun: false          # Test mode - logs actions without executing
  
  evictionTimeoutInSeconds: "60"     # Max time to wait for pod termination
  systemNamespaces: "^(nvsentinel|kube-system|gpu-operator)$"  # Namespaces to skip
  deleteAfterTimeoutMinutes: 60      # Force delete after this timeout
  notReadyTimeoutMinutes: 5          # Timeout for stuck pods
  drainOnlyConfiguredDevicePods: false  # Only drain pods that use a configured device
  
  userNamespaces:
    - name: "*"                      # Pattern matching namespaces
      mode: "AllowCompletion"        # Eviction mode

  podDrainPolicies: []               # Alternative to userNamespaces
  
  partialDrainEnabled: true
```

### Eviction Modes

Node Drainer supports three eviction modes for different workload types:

**AllowCompletion**: Wait until the pods exit by themselves

- Does not evict the pods, and waits with no time limit
- A pod that does not exit by itself, such as a Deployment or StatefulSet pod, stays on the node, and the drain does not complete
- In a full drain, Node Drainer does not wait for a pod that stays NotReady for longer than `notReadyTimeoutMinutes`. The drain can then complete, and Fault Remediation can create a maintenance CR while this pod stays on the node
- Best for Jobs and batch workloads that exit by themselves

**Immediate**: Evict pods immediately without waiting

- Uses `evictionTimeoutInSeconds` (60 seconds by default) as the grace period
- Use for stateless workloads

**DeleteAfterTimeout**: Wait for the configured timeout, then force delete

- Waits up to `deleteAfterTimeoutMinutes` from the creation time of the health event, or from the start of the drain in [Kubernetes mode](kubernetes-mode.md)
- Force deletes the remaining pods after the timeout
- Use for training jobs that need time to checkpoint

### Configuration Options

- **Dry Run**: Test drain behavior without evicting pods. Node Drainer sends evictions, deletions and custom drain CRs as dry-run requests, and does not set the `dgxc.nvidia.com/nvsentinel-state` label. It logs `Not setting node state label in dry run` with the value that it would set. A label written outside dry run stays on the node when a dry-run drain succeeds, fails or stops. Node Drainer still removes the label when the quarantine is cancelled or ends
- **Eviction Timeout**: How long to wait for individual pod eviction (in seconds)
- **System Namespaces**: Regex pattern for namespaces to skip (system pods)
- **Delete Timeout**: Minutes to wait before force deleting pods
- **Not Ready Timeout**: Minutes before Node Drainer considers a pod stuck
- **Drain GPU Pods**: When enabled, drains only pods that request GPU resources. CPU-only workloads stay on the node
- **User Namespaces**: Define eviction mode per namespace pattern (supports `*` wildcard)
- **Pod Drain Policies**: Select eviction modes by pod labels or owner kind. Mutually exclusive with `userNamespaces`
- **Partial Drain**: Enable or disable partial drain functionality
- **Stop rule sets**: Stop the drain for selected nodes. node-drainer does not evict pods for the stopped health event. See [Stop a Drain with Rule Sets](configuration/node-drainer-rule-sets.md)

## Key Features

### Namespace or Pod-Based Eviction Modes

Configure how Node Drainer evacuates different workloads:

- **AllowCompletion**: No eviction, for Jobs and batch workloads that exit by themselves
- **Immediate**: Fast eviction for stateless services
- **DeleteAfterTimeout**: Wait for training jobs to checkpoint, then force delete

### Pod Drain Policies

If workloads in the same namespace need different eviction modes, use `podDrainPolicies`. To clear the default namespace rule, set `userNamespaces: []`. If you set both lists, NVSentinel rejects the configuration.

```yaml
node-drainer:
  userNamespaces: []
  podDrainPolicies:
    - name: finish-training
      namespace: training-*
      podSelector: "example.com/drain-mode=finish"
      mode: AllowCompletion
    - name: replaceable-workers
      podSelector: "example.com/drain-mode=immediate"
      mode: Immediate
```

The first matching policy wins. Each policy needs these items:

- a unique name
- a Kubernetes label selector, a list of controller `ownerKinds`, or both
- an eviction mode

The optional `namespace` glob limits where the policy applies. Pods that match no policy are outside the drain scope, and do not block completion. Thus, your selectors must cover every workload that you want Node Drainer to drain.

The exclusions for system namespaces and DaemonSets still apply. GPU-only filtering and the partial GPU drain scope also still apply. Force drain changes the selected pods to `Immediate`, but does not include unmatched pods. You cannot combine custom drain with policies, unless `customDrain.nodeSelector` limits custom drain to part of the cluster.

For selector syntax, owner kinds, label updates and timeout behavior, see [Pod Drain Policies configuration](configuration/node-drainer.md#pod-drain-policies).

### Graceful Eviction

- Uses the Kubernetes Eviction API
- Respects PodDisruptionBudgets
- Uses `evictionTimeoutInSeconds` as the grace period of each eviction
- Skips system pods automatically

### Timeout Handling

Multiple timeout mechanisms prevent stuck drains:

- Eviction timeout for individual pods
- NotReady timeout for unhealthy pods
- DeleteAfterTimeout for long-running workloads

### Cold Start Recovery

Node Drainer automatically resumes drain operations after restarts. It queries the datastore for drains in progress, and continues from where it stopped.

### Partial Drain Functionality

For faults whose action repairs one device, such as a GPU reset, Node Drainer drains only the pods that use the unhealthy device. `global.partialRemediationEntityTypes` lists these actions and the devices they cover. By default, it covers `COMPONENT_RESET` for NVIDIA GPUs. For faults that need a node reboot, it drains all eligible pods on the node. The configured namespace rules or pod policies select these pods. See [Partial Drain](configuration/node-drainer.md#partial-drain).

### Drain Only Pods That Use Configured Devices

If you set `drainOnlyConfiguredDevicePods: true`, Node Drainer evicts only the pods that use a device listed in `global.partialRemediationEntityTypes`. By default, these devices are NVIDIA GPUs. A pod uses a device if it has the device annotation from the pod device mapper, or if it requests the device through a container limit or a DRA ResourceClaim. Default is `false`. `drainGPUPods` is the deprecated old name of this value, and it still works. See [Drain Only Pods That Use Configured Devices](configuration/node-drainer.md#drain-only-pods-that-use-configured-devices).
