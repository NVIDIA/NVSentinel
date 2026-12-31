# Kubernetes Mode

## Overview

Kubernetes mode lets fault-quarantine, node-drainer and fault-remediation run with no datastore. The Helm value `global.datastore.provider: kubernetes` selects it. Kubernetes mode is off by default.

In Kubernetes mode, NodeHealth objects take the place of a datastore. Each node with faults has one NodeHealth object, which keeps the open faults of the node. A fault is one error code that one check reports for one device. The object keeps no history of health events.

Kubernetes mode is for small clusters. It supports up to about 1,900 nodes with a 16 GB etcd and the default standing limit of the circuit breaker. Larger clusters use a datastore.

This page tells how Kubernetes mode works. For the Helm values, the refusals of the chart and the sizes, see [Kubernetes Mode Configuration](configuration/kubernetes-mode.md). To switch an install that runs a datastore, see [Runbook: Kubernetes Mode](runbooks/kubernetes-mode.md).

## How It Works

```mermaid
flowchart LR
  mon["Health monitors"] -->|"health events"| pc["platform-connectors"]
  pc -->|"new, changed and cleared faults"| nh[("NodeHealth object of the node<br/>spec: open faults<br/>status: one section for each consumer")]
  pc -->|"node conditions and Kubernetes Events"| node["Node"]
  nh <--> fq["fault-quarantine"]
  nh <--> nd["node-drainer"]
  nh <--> fr["fault-remediation"]
  fq -->|"cordon, taints and annotation"| node
  nd -->|"evictions"| pods["Pods"]
  fr -->|"maintenance CRs"| jan["janitor"]
  ttl["nvsentinel-ttl-controller"] -->|"deletes idle objects"| nh
```

1. Health monitors send health events to platform-connectors, as with a datastore. platform-connectors also updates the node conditions and the Kubernetes Events, as with a datastore.
2. platform-connectors compares each health event with the open faults of its node. It writes the NodeHealth object only when a fault opens, changes or clears, or when a consumer or a monitor asks for a repeat.
3. fault-quarantine, node-drainer and fault-remediation, the consumers, watch the NodeHealth objects. For each node, a consumer compares the open faults with its own records and does the work that is left.
4. Each consumer records its decisions in its own section of `status`. The next consumer reads these records.
5. nvsentinel-ttl-controller deletes a NodeHealth object that holds no work after the object stays unchanged for an idle time.

## NodeHealth Objects

platform-connectors creates the NodeHealth object of a node when it writes the first fault of the node. The object has the name of the Node, and the Node is its owner. Thus, Kubernetes deletes the object when it deletes the Node. Only platform-connectors writes `spec`, which holds the open faults. Each consumer writes only its own section of `status`.

NodeHealth objects are cluster-scoped, and their short name is `nh`. To list them, run this command:

```bash
kubectl get nh
```

The output shows `SEQ`, the last write number, and `SESSION`, the number of the latest quarantine session. It also shows `QUARANTINE`, the state of that session, and `AGE`. A quarantine session is one quarantine of a node, from its start to its release or its cancel. To show the open faults and the records of one node, run `kubectl describe nh gpu-node-17`.

### Size and Caps

An object with one fault is about 1.7 KB. An object holds at most 256 faults in at most 128 device entries. All health monitors of the node share these caps. The caps have room for the faults of a full failure of a common GPU node. A device entry holds the faults of one check that have the same identity entities, and it keeps at most 8 entities.

A clear, a repeat and a change of an open fault need no room. A new fault needs room for one fault, and for one device entry when its device is new. When a new fault finds no room, platform-connectors does these actions:

- The deployment platform connector rejects the health event with the gRPC code `RESOURCE_EXHAUSTED`. The monitor sends the health event again for up to 5 minutes, and its later health events wait.
- For ordinary batches, the platform-connectors DaemonSet tries the write again `platformConnector.mongodbStore.maxRetries` times, with no retry window. Then it drops the new fault, and `platform_connector_nodehealth_dropped_faults_total` counts it.

Each stored fault is fatal or forces a quarantine. Thus, a full object usually holds its node in quarantine already.

## Which Health Events Change the Object

platform-connectors writes only health events with the processing strategy `EXECUTE_REMEDIATION`, healthy or unhealthy. It skips an unhealthy health event that is not fatal, unless the health event sets `quarantineOverrides.force`. Kubernetes mode keeps no record of `STORE_ONLY` and `STORE_AND_ANALYSE` health events.

With the default pipeline, the metadata augmentor sets the health events of a node with the label `nvsentinel.dgxc.nvidia.com/managed=false` to `STORE_ONLY`. Thus, Kubernetes mode keeps no health event of such a node. To record the health events that Kubernetes mode does not keep, forward them with the [gRPC sink connector](configuration/platform-connectors.md#grpc-sink-connector).

A custom gRPC client must send all health events of one connection to one replica of the deployment platform connector. A Kubernetes Service and the default gRPC client do this.

## Fault Identity and the Clear Rule

platform-connectors uses two rules of the health event data model. The rules tell which health events report the same fault, and which faults a healthy event clears.

Two health events report the same fault when all of these items are the same:

- The check entry: `agent`, `checkName`, `componentClass` and `version`.
- The error code, or no error code. A health event reports one fault for each of its error codes.
- The identity entities. These are the entities of the health event, except the entity types that its `detailEntities` metadata key lists. platform-connectors keeps the first 8 identity entities, in their order.

A healthy event clears an open fault when all of these conditions are true:

- The healthy event and the fault have the same check entry.
- The healthy event has the error code of the fault, or no error code.
- The healthy event has no entities, or it names each identity entity of the fault. The entity types that the healthy event lists in `detailEntities` do not count. When the healthy event has entities, at least one entity of a type that `detailEntities` does not list must match.

Thus, a healthy event with no entities and no error code clears each fault of its check. A healthy event that names only some identity entities of a fault leaves the fault open. With a datastore, the node also stays quarantined in this case.

These examples come from syslog-health-monitor:

- An XID 74 health event names the PCI address, the GPU UUID, the NVLink and the registers `REG0` to `REG6`. Its `detailEntities` key lists the registers. Thus, two XID 74 health events on the same NVLink of one GPU, with other register values, report one fault. The healthy event that syslog-health-monitor sends after a GPU reset names no NVLink. Thus, it does not clear an XID 74 fault.
- An SXID health event names the NVSwitch, its PCI address, the NVLink, the GPU and the GPU UUID. Its `detailEntities` key lists `NVLINK`. Thus, SXIDs with one error code on different NVLinks between one NVSwitch and one GPU report one fault. After a reboot, syslog-health-monitor sends a healthy event with no entities for each check, which clears these faults. The NIC driver check clears only the faults that a reboot fixes, see [Clearing NIC driver conditions](syslog-health-monitor.md#clearing-nic-driver-conditions).

### Replaced GPUs

A new GPU can take the place of a GPU in the same slot. The faults of the old GPU name its GPU UUID, which the new GPU does not report. gpu-health-monitor keeps an inventory of its GPUs on the node. After a start, it sends healthy events with the entities that it reported for a replaced GPU, so that the faults of that GPU clear. For more information, see [Moved and Replaced GPUs](gpu-health-monitor.md#moved-and-replaced-gpus).

gpu-health-monitor cannot find a GPU that someone replaced before the monitor stored its first inventory. The fault of such a GPU stays open until you remove it, as in [Remove a Stale Fault](runbooks/kubernetes-mode.md#remove-a-stale-fault). A datastore install has the same limit.

nvhv-health-monitor also keeps an inventory of its GPUs on the node. After a start, it clears the `NVHVGpu*Watch` and `NVHVGpuDcgmCollectionFailure` faults of a replaced GPU, once the new GPU reports. For more information, see [Moved and Replaced GPUs](nvhv-health-monitor.md#moved-and-replaced-gpus). If the GPU was replaced before the monitor stored its first inventory, remove the faults that stay open, as in [Remove a Stale Fault](runbooks/kubernetes-mode.md#remove-a-stale-fault).

## Metadata Keys

A health monitor can set four metadata keys on a health event that needs other treatment. A key that lists items separates them with commas. A datastore saves these keys with the other metadata. The deduplication check distinguishes different values of `targetNodeUID`.

| Key | What platform-connectors does in Kubernetes mode | Shipped components that set it |
|---|---|---|
| `forcePublish` | With the value `"true"`, it writes this repeat of an open fault. It does this one time for each fault on each connection of the monitor. A later repeat with the key writes nothing, but platform-connectors first checks that a Node with the same name has not replaced the Node of the object | gpu-health-monitor, on each unhealthy health event (after a start, it sends open faults again except `GpuDcgmUnresponsive` and `GpuDcgmConnectivityFailure`). nvhv-health-monitor, on each unhealthy DCGM health event (after a restart, it sends persistent watch faults again, not saved DCGM outages). nic-health-monitor, on each fault that it reports again because the Node object was recreated under the same name |
| `detailEntities` | It removes the listed entity types from the identity of the fault, and it does not store their entities | syslog-health-monitor: `NVLINK` on SXID health events, `REG0` to `REG6` on XID 74, and `GPC`, `TPC` and `SM` on XID 13. nvhv-health-monitor: `GPC`, `TPC` and `SM` on XID 13 |
| `keepMetadata` | It stores the listed metadata keys with the fault. A change of only these values does not change the fault | lifecycle-manager: `maintenanceRequestName`, which the bundled `MaintenanceRequest ruleset` of fault-quarantine reads |
| `targetNodeUID` | platform-connectors checks the UID of the live Node before it applies a fault or a clear. A different UID fails the request. | kubernetes-object-monitor, for changes of node association and recovery |

platform-connectors checks the current object before it ignores a repeat. If another connector cleared the fault, the new report opens it again.

platform-connectors writes a repeat of an open fault in two cases only. Either the health event sets `forcePublish`, or a consumer asked for the next report of the fault. A consumer asks after a failed drain, after a remediation attempt, after a cancel and after a `CREATE` reset of the circuit breaker. platform-connectors sees such a request within about one minute.

A tool that forces a quarantine with `quarantineOverrides.force` must list `creator_id` in `keepMetadata`. Then the `cordon-by` label of the node shows the creator.

## What Changes for Rules and Templates

The consumers give each open fault to their rule sets and templates as a health event, with the fields of the fault. In Kubernetes mode, rules and templates cannot read these items:

- The message of the health event. The `cordon-reason` label of a forced quarantine shows the check name.
- The metadata keys that the health event does not list in `keepMetadata`. These include the Node labels and the provider ID that the metadata augmentor adds.
- The entities that the health event lists in `detailEntities`, and the identity entities after the first 8.
- Two error codes of one health event together. Each error code is a fault of its own.

Other differences for rules and templates:

- **Health events that are not fatal.** Kubernetes mode keeps no unhealthy health event that is not fatal. If your rule sets act on such health events, mark them fatal with an override rule of platform-connectors.
- **slurm-drain-monitor.** It sends its default health events with `isFatal: false`, so Kubernetes mode keeps none of them. Set `isFatal: true` on the pattern, or mark the health events fatal with an override rule.
- **MaintenanceRequests.** A MaintenanceRequest must set `isFatal: true`. A request with `isFatal: false` has no effect in Kubernetes mode. Such a request also does not hold a node that another fault quarantined. fault-quarantine releases the node when that fault clears.
- **Changed rules and labels.** A changed rule set or Node label applies to an open fault at the next pass for its node. With a datastore, the change applies only at the next health event of the fault.
- **Rule set metrics.** `fault_quarantine_ruleset_evaluations_total` counts only matches.
- **Metadata in rules.** In each pass, fault-quarantine evaluates again each open fault that no rule matched. A rule that reads a metadata key with no check fails for a fault without that key. Thus, each pass counts `fault_quarantine_processing_errors_total` with `error_type="ruleset_evaluation_error"`. Check the key first, as in `has(event.metadata.zone) && event.metadata.zone == 'a'`.

This example marks the unhealthy health events of slurm-drain-monitor as fatal. Copy the full `pipeline` list, because Helm replaces a list as one value. For the rule format, see [Override Transformer Configuration](configuration/platform-connectors.md#override-transformer-configuration).

```yaml
platformConnector:
  pipeline:
    - name: MetadataAugmentor
      enabled: true
      config: /etc/config/metadata.toml
    - name: OverrideTransformer
      enabled: true
      config: /etc/config/overrides.toml
  transformers:
    OverrideTransformer:
      rules:
        - name: "slurm-drains-are-fatal"
          when: 'event.agent == "slurm-drain-monitor" && !event.isHealthy'
          override:
            isFatal: true
```

## Differences That You Can See

- **No history.** An object keeps only the open faults. A fault that opens and clears before fault-quarantine reads it leaves no record. To examine a past fault, use the logs, the node conditions and the Kubernetes Events.
- **No shared trace.** The consumers do not join one trace for a fault. Each consumer starts its own trace.
- **Drain timeout.** node-drainer counts `deleteAfterTimeoutMinutes` from the start of the drain. `node_drainer_awaiting_completion_event_timestamp_seconds` also holds the start of the drain. With a datastore, both use the creation time of the health event.
- **Drain method.** node-drainer selects the built-in drain or the custom drain one time for each quarantine session.
- **Custom drains.** A custom drain has the name `drain-<node>-<object UID>-<seq>`, and the Node is its owner. node-drainer runs one custom drain at a time on a node. It checks a custom drain that is not complete again after a delay.
- **Maintenance CRs.** The shipped templates render `maintenance-<node>-<object UID>-<seq>`. fault-remediation appends a dash and an eight-character hash for the request. It shortens long names before it appends the hash. Read `status.faultRemediation.remediations[].request` on the NodeHealth object for the actual name. A maintenance template must render `metadata.name` without `.TraceID` and `.SpanID`. fault-remediation refuses a template with only `generateName`, and it sets `remediation-failed`.
- **Remediation records.** The Node label `remediation-succeeded` can indicate that fault-remediation created a maintenance CR. Check the maintenance CR conditions and the remediation record for the result of the repair. A quarantine session keeps at most 256 remediation records. When the list is full, fault-remediation sets `remediation-failed`.
- **Health events without the scoped entity.** A health event can have no entity of the `impactedEntityScope` of its action. For such a fault, fault-remediation creates no maintenance CR and sets no label, and the node does not become `remediation-stopped`. It counts `fault_remediation_processing_errors_total` with `error_type="impacted_entity_selection_error"` in each pass, as with a datastore. node-drainer retries the drain and counts `node_drainer_processing_errors_total` with `error_type="evaluate_event_error"`. With a datastore, node-drainer counts `error_type="impacted_entity_selection_error"`.
- **`resume-control`.** Kubernetes mode keeps no resume token, so the consumers do not read the `resume-control` ConfigMap.
- **The end of a quarantine.** To end a quarantine, uncordon the node. Do not remove the fault-quarantine annotations from the Node. If you remove them, fault-quarantine quarantines the node again at once for its open faults.
- **Queued writes.** The platform-connectors DaemonSet acknowledges an ordinary batch when it queues the batch. For health events with `targetNodeUID`, it waits for each required NodeHealth write. When the NodeHealth or Node condition queue is full, the request waits for space for up to five seconds. If the queue stays full, platform-connectors returns `UNAVAILABLE` so the monitor can retry. A crash or an API outage that exceeds the shutdown timeout can still cause data loss.
- **Rollouts.** During a rollout, two pods of a module can run for a short time, as with a datastore. Each write is conditional on the version that the pod read. Thus, the second pod fails its write and reads the object again.
- **Metrics.** The consumers do not emit some metrics of a datastore install. The [Metrics Reference](METRICS.md) names them.

## Components That Do Not Run

health-events-analyzer, event-exporter and csp-health-monitor need a datastore. The chart refuses Kubernetes mode while one of them is enabled. Thus, in Kubernetes mode, nothing finds patterns over time, such as an XID that comes back many times. The `maxRemediationAttempts` option of fault-remediation works as with a datastore, because fault-remediation keeps its attempt counts in a Node annotation.

## Security

- **RBAC.** platform-connectors can read, create and patch NodeHealth objects, but it cannot write `status`. The consumers can read NodeHealth objects and patch `status`, but they cannot write `spec`. RBAC cannot keep one consumer out of the section of another consumer. Each consumer writes only its own section. For the rules, see [Permissions](configuration/kubernetes-mode.md#permissions).
- **Node binding.** Kubernetes mode relies on node binding, as a datastore install does. Keep `global.platformConnectorAuth.enabled: true` and `global.platformConnectorAuth.mode: enforce`, which are the chart defaults. With node binding off or in `audit` mode, a caller on the socket of platform-connectors can report faults for any node. See [Authentication Configuration](configuration/authentication.md).
- **nvsentinel-ttl-controller.** nvsentinel-ttl-controller can delete each NodeHealth object. fault-quarantine releases no node whose object is gone. Thus, a wrong delete keeps the node quarantined until you uncordon it.
