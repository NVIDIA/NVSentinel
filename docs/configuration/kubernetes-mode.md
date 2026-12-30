# Kubernetes Mode Configuration

## Overview

This page tells how to configure Kubernetes mode. It gives the Helm values, the refusals of the chart, the CRD, the permissions, the circuit breaker and the sizes. In Kubernetes mode, NodeHealth objects take the place of a datastore. For how Kubernetes mode works, see [Kubernetes Mode](../kubernetes-mode.md). To switch an install that runs a datastore, see [Runbook: Kubernetes Mode](../runbooks/kubernetes-mode.md).

## Enable Kubernetes Mode

For a new install, use these values. The bundled datastores and the components that need a datastore stay disabled.

```yaml
global:
  datastore:
    provider: kubernetes
  k8sdatastoreCrds:
    enabled: true
  faultQuarantine:
    enabled: true
  nodeDrainer:
    enabled: true
  faultRemediation:
    enabled: true
  # Kubernetes mode does not use the bundled MongoDB.
  mongodbStore:
    enabled: false
  # These components need a datastore, so they stay disabled in Kubernetes mode.
  healthEventsAnalyzer:
    enabled: false
  eventExporter:
    enabled: false
  cspHealthMonitor:
    enabled: false

# Kubernetes mode does not use the bundled PostgreSQL.
postgresql:
  enabled: false
```

To act on the maintenance CRs of fault-remediation, also enable janitor. See [Janitor](../janitor.md).

```bash
NVSENTINEL_VERSION="<the version you are deploying>"

helm upgrade --install nvsentinel oci://ghcr.io/nvidia/nvsentinel \
  --version "$NVSENTINEL_VERSION" \
  --namespace nvsentinel \
  --create-namespace \
  -f kubernetes-mode-values.yaml
```

In Kubernetes mode, the chart adds the annotation `nvsentinel.dgxc.nvidia.com/datastore-provider: kubernetes` to the pods of fault-quarantine, node-drainer and fault-remediation. Thus, a switch of the provider in either direction restarts these modules.

## Refusals

The chart refuses the values that Kubernetes mode cannot run with. It names all problems in one message, for example:

```text
global.datastore.provider is "kubernetes", but Kubernetes mode cannot run with these values: set global.k8sdatastoreCrds.enabled to true, because Kubernetes mode needs the NodeHealth CRD; set global.mongodbStore.enabled to false, because Kubernetes mode runs with no database.
```

| Condition | Clause of the message |
|---|---|
| `global.k8sdatastoreCrds.enabled` is not `true` | `set global.k8sdatastoreCrds.enabled to true, because Kubernetes mode needs the NodeHealth CRD` |
| `global.mongodbStore.enabled` is not `false` | `set global.mongodbStore.enabled to false, because Kubernetes mode runs with no database` |
| `postgresql.enabled` is not `false` | `set postgresql.enabled to false, because Kubernetes mode runs with no database` |
| `global.cspHealthMonitor.enabled` is not `false` | `set global.cspHealthMonitor.enabled to false, because csp-health-monitor needs a database` |
| `global.eventExporter.enabled` is not `false` | `set global.eventExporter.enabled to false, because event-exporter needs a database` |
| `global.healthEventsAnalyzer.enabled` is not `false` | `set global.healthEventsAnalyzer.enabled to false, because health-events-analyzer needs a database` |

Helm deploys a subchart unless its value is `false`. Thus, for each value that must be `false`, an empty value or `null` also counts as enabled.

To fix each problem, set the value that its clause names.

The chart also refuses a `global.datastore.kubernetes` key when `global.datastore.provider` is empty:

```text
global.datastore.kubernetes is set, but global.datastore.provider is empty. Set global.datastore.provider to "kubernetes", or remove global.datastore.kubernetes. To use the bundled MongoDB, remove all of global.datastore.
```

A key under `global.datastore` makes the modules read their datastore settings from the datastore ConfigMap. With no provider, that ConfigMap has no settings. Thus, the modules cannot connect to the bundled MongoDB.

## Helm Values

The chart applies the defaults below. Set a key only to change it, and only with the provider `kubernetes`.

```yaml
global:
  datastore:
    provider: kubernetes
    kubernetes:
      copyIdleTime: "10m"
      objectIdleTime: "60m"
```

### copyIdleTime

platform-connectors keeps a copy of the NodeHealth object of each node that it gets health events for, to save reads. `global.datastore.kubernetes.copyIdleTime` sets how long it keeps the copy of a node that gets no health event. The default is `10m`. A value of `0` or less selects `10m`. A value that is not a Go duration, such as `10`, stops platform-connectors at start.

### objectIdleTime

`global.datastore.kubernetes.objectIdleTime` sets how long a NodeHealth object that holds no work stays unchanged before nvsentinel-ttl-controller deletes it. The default is `60m`. The value must be a Go duration of at least `1m`. With a smaller value, nvsentinel-ttl-controller exits at start.

### Values of janitor That Also Set nvsentinel-ttl-controller

nvsentinel-ttl-controller runs the janitor image. These Helm values of janitor also set nvsentinel-ttl-controller, with janitor enabled or disabled:

- `janitor.image.repository`, `janitor.image.tag` and `janitor.image.pullPolicy`.
- `janitor.imagePullSecrets`, when `global.imagePullSecrets` is empty.
- `janitor.resources`.
- `janitor.logLevel`.

If you set `janitor.image.tag`, use the tag of the chart release. An image with no nvsentinel-ttl-controller mode restarts with `flag provided but not defined: -mode`.

The placement values of janitor, `janitor.nodeSelector`, `janitor.affinity`, `janitor.tolerations` and `janitor.priorityClassName`, do not set nvsentinel-ttl-controller. For its placement, see [nvsentinel-ttl-controller](#nvsentinel-ttl-controller).

### Retries of the DaemonSet

`platformConnector.mongodbStore.maxRetries` and `platformConnector.postgresqlStore.retryWindow` also set the retries of NodeHealth writes in the platform-connectors DaemonSet. The DaemonSet keeps a failed write until it used its retries and the retry window passed. The window starts at the first attempt of the write. A new fault that finds no room in a full NodeHealth object gets only the retries. The deployment platform connector writes in the request, so these values do not apply there.

### maxCordonedPercentage

In Kubernetes mode, `fault-quarantine.circuitBreaker.maxCordonedPercentage` is `10` by default. See [Circuit Breaker](#circuit-breaker).

## CRDs

Helm installs CRDs only at install. Before each upgrade that enables or keeps Kubernetes mode, apply the NodeHealth CRD of the target release. `helm template` renders the chart with its CRDs, and `yq` keeps only the NodeHealth CRD:

```bash
NVSENTINEL_VERSION="<the version you are deploying>"

helm template nvsentinel oci://ghcr.io/nvidia/nvsentinel --version "$NVSENTINEL_VERSION" \
  --include-crds --set global.k8sdatastoreCrds.enabled=true \
  | yq 'select(.metadata.name == "nodehealths.healthevents.dgxc.nvidia.com")' \
  | kubectl apply -f -
# Expected: customresourcedefinition.apiextensions.k8s.io/nodehealths.healthevents.dgxc.nvidia.com created, configured or unchanged
```

platform-connectors, fault-quarantine, node-drainer and fault-remediation check the CRD at start. If the CRD is not there, or if it does not have a field that the module writes, the module stops at start. The log line names the problem.

## Permissions

In Kubernetes mode, the chart adds these rules to the ClusterRoles. The CRD rule names only `nodehealths.healthevents.dgxc.nvidia.com`.

| ClusterRole | `nodehealths` | `nodehealths/status` | NodeHealth CRD | Other |
|---|---|---|---|---|
| `platform-connectors` (DaemonSet) | `get`, `create`, `patch` | None | `get` | None |
| `platform-connector-deployment` | `get`, `create`, `patch` | None | `get` | None |
| `fault-quarantine`, `node-drainer`, `fault-remediation` | `get`, `list`, `watch` | `patch` | `get` | None |
| `nvsentinel-ttl-controller` | `get`, `list`, `watch`, `delete` | None | None | `get` on `nodes` |

platform-connectors never lists or watches NodeHealth objects. RBAC cannot keep one consumer out of the section of another consumer. Each consumer writes only its own section.

## nvsentinel-ttl-controller

In Kubernetes mode, the chart deploys the Deployment `nvsentinel-ttl-controller` in the release namespace, with janitor enabled or disabled. nvsentinel-ttl-controller runs the janitor image with `--mode=ttl-controller`, in one pod with the `Recreate` strategy and no leader election. It exposes its metrics on `global.metricsPort`. It also uses `global.podAnnotations`, `global.auditLogging` and `global.tracing`.

For its placement, the pod of nvsentinel-ttl-controller uses only `global.systemNodeSelector`, `global.affinity`, `global.systemNodeTolerations` and `global.systemPriorityClassName`. If these values are empty, the scheduler can put the pod on any node without a taint, for example a GPU node. To keep nvsentinel-ttl-controller with the other system pods, set `global.systemNodeSelector` and `global.systemNodeTolerations`. These values also place the other system pods. `global.affinity` also applies to the health monitor DaemonSets on the GPU nodes. Do not use it to select a system node pool.

nvsentinel-ttl-controller deletes a NodeHealth object when the object stays unchanged for `objectIdleTime` and holds no work. An object holds work when one of these conditions is true:

- The object has an open fault.
- A quarantine session holds the node, with the state `Quarantined` or `WouldQuarantine`.
- node-drainer or fault-remediation has a record or a decision in its section.
- The Node has the quarantine annotation of fault-quarantine.
- The remediation annotation of fault-remediation on the Node has an equivalence group, or nvsentinel-ttl-controller cannot read the annotation.
- The Node has a `dgxc.nvidia.com/nvsentinel-state` label value of fault-remediation, such as `remediation-failed`, and the object has the section of fault-remediation. fault-remediation removes the value when the session ends.

Before the delete, nvsentinel-ttl-controller reads the object and the Node from the API server and checks them again. The delete is conditional on the version that it checked. If a module writes the object in between, the delete fails, and the idle time starts again.

nvsentinel-ttl-controller keeps an object that has a field that it does not know. Thus, an older nvsentinel-ttl-controller does not delete the records of a newer release. It then logs `The NodeHealth object stays, because this build cannot read all its fields`.

nvsentinel-ttl-controller keeps the idle time in memory. A restart of nvsentinel-ttl-controller only delays the deletes. `janitor_ttl_deletions_total{kind="NodeHealth"}` counts the deletes. janitor deletes its own maintenance CRs with the `janitor.ttl` values in each mode.

To stop all idle deletes, scale `deployment/nvsentinel-ttl-controller` to zero. The idle objects then stay, and they hold no node. The next `helm upgrade` sets one replica again.

The cache of nvsentinel-ttl-controller holds each NodeHealth object. At the caps, 1,900 objects use about 0.2 GB. If you set `janitor.resources`, make it large enough for both janitor and nvsentinel-ttl-controller.

## Circuit Breaker

In Kubernetes mode, `fault-quarantine.circuitBreaker.maxCordonedPercentage` is `10` by default. A value that you set, `0` included, replaces this default in each mode. In Kubernetes mode, the standing limit that this percentage gives is at least 2 nodes. For the standing limits, see [Circuit Breaker](./fault-quarantine.md#circuit-breaker).

| GPU nodes | Quarantined nodes that trip the breaker, with the default |
|---|---|
| 3 to 20 | 2 |
| 21 to 30 | 3 |
| 55 | 6 |
| 1,900 | 190 |

- On 3 GPU nodes or more, one quarantine and its release do not trip the breaker.
- On up to 20 GPU nodes, two quarantines that overlap trip the breaker. Both releases then wait. A reset alone trips the breaker again at the first release, because both nodes still count. Before the reset, uncordon the nodes whose faults cleared, as in [Uncordon Affected Nodes](../runbooks/circuit-breaker.md#6-uncordon-affected-nodes), or set a larger `maxCordonedPercentage`.
- On 1 or 2 GPU nodes, the rate bound, `percentage` (50 by default), trips the breaker at the first cordon, as with a datastore. For these clusters, see [Small clusters](../circuit-breaker.md#small-clusters).
- In Kubernetes mode, the floor of 2 nodes applies to each limit that the percentage gives, also to a value that you set. An explicit `maxCordonedNodes` below the floor still binds.
- If you set only `maxCordonedNodes`, also set `maxCordonedPercentage: 0`. Otherwise, the default of 10 also applies, and the lower limit binds.
- When the number of quarantined nodes is at the limit, the next pass with work trips the breaker. A release is also such a pass. A datastore install works in the same way.
- The sizes in [Scale and etcd](#scale-and-etcd) assume the default limit.

## Scale and etcd

Kubernetes mode supports up to about 1,900 nodes with a 16 GB etcd and the default standing limit. All sizes and node counts on this page are estimates. They are JSON sizes, where KB, MB and GB are powers of 1,000.

The caps of an object have room for a full failure of a common GPU node. In the next table, every GPU, every NVSwitch path to a GPU and every NIC port fails at the same time.

| Node with everything failed | Device entries | Faults | Object with all records | Annotation of fault-quarantine |
|---|---|---|---|---|
| HGX A100: 8 GPUs, 6 NVSwitches, 10 NICs with 12 ports | 123 | 235 | 59 KB | 121 KB |
| HGX H100: 8 GPUs, 4 NVSwitches, 10 NICs with 12 ports | 107 | 203 | 51 KB | 104 KB |
| HGX B200: 8 GPUs, 2 NVLink switch chips, 10 NICs with 12 ports | 91 | 171 | 44 KB | 88 KB |
| GB200 NVL72 compute tray: 4 GPUs, 5 NICs with 6 ports | 38 | 70 | 21 KB | 36 KB |
| Any node at the caps, with 8 entities in each device entry | 128 | 256 | 97 KB | 136 KB |

The next table gives the largest cluster whose worst case fits in half of the etcd space that the Node objects leave. The worst case counts each live object at the caps and the old versions that etcd keeps for 10 to 15 minutes.

| etcd size | Largest cluster with no standing limit | Largest cluster with the default standing limit |
|---|---|---|
| 2 GiB | About 170 to 230 nodes | About 280 to 310 nodes |
| 8 GB | About 640 to 870 nodes | About 1,000 to 1,100 nodes |
| 16 GB | About 1,300 to 1,700 nodes | About 2,100 to 2,300 nodes |

Quarantines that end and start again within the etcd history use more space. With them, the largest cluster with a 16 GB etcd and the default standing limit is about 1,900 nodes. To find how close your install is to the limit, compare its number of nodes with these tables.

## Metrics and Alerts

nvsentinel-ttl-controller exports two gauges for each agent and check with an open fault:

- `nvsentinel_nodehealth_open_faults`: the number of open faults.
- `nvsentinel_nodehealth_open_fault_oldest_age_seconds`: the seconds since the last written health event of the oldest open fault.

A fault is stale when no monitor can send the healthy event that clears it. The age of a fault counts from its last write, so the age of a stale fault grows. A real fault that waits for a repair gets old in the same way. An example is a fault with the action `CONTACT_SUPPORT`, which fault-remediation does not remediate by default.

Thus, an alert on the age finds the faults that had no write for a long time, and only some of them are stale. Set the threshold above the usual repair time of your cluster. This example uses one day:

```promql
max by (agent, check_name) (nvsentinel_nodehealth_open_fault_oldest_age_seconds) > 86400
```

The gauges have no node label. To find the nodes of the open faults of one check, oldest first, run these commands:

```bash
AGENT=syslog-health-monitor
CHECK=SysLogsXIDError
kubectl get nodehealths -o json | jq -r --arg agent "$AGENT" --arg check "$CHECK" '
  [.items[] | .metadata.name as $node
   | .spec.checks[]? | select(.agent == $agent and .check == $check)
   | .devices[] | ((.entities // []) | map(.type + "=" + .value) | join(",")) as $entities
   | .faults[] | [.generatedTimestamp, $node, (.errorCode // "-"), $entities]]
  | sort | .[] | @tsv'
```

To remove a stale fault, see [Remove a Stale Fault](../runbooks/kubernetes-mode.md#remove-a-stale-fault). For the other metrics of Kubernetes mode, see the [Metrics Reference](../METRICS.md).
