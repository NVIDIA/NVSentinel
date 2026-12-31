# Platform Connectors Configuration

## Overview

The platform-connectors module is the central communication hub of NVSentinel. It receives health events from health monitors through gRPC and processes them through a transformer pipeline. Then it stores them in the datastore and propagates them to Kubernetes. This document covers all Helm configuration options for system administrators.

## Configuration Reference

### Resources

Defines CPU and memory resource requests and limits for the platform-connectors pod.

```yaml
platformConnector:
  resources:
    limits:
      cpu: 200m
      memory: 512Mi
    requests:
      cpu: 200m
      memory: 512Mi
```

### Logging

Sets the verbosity level for platform-connectors logs.

```yaml
platformConnector:
  logLevel: info  # Options: debug, info, warn, error
```

### Scheduling

Controls the nodes on which Kubernetes can schedule platform-connectors pods.

```yaml
platformConnector:
  tolerations: []
  affinity: {}
```

## Kubernetes API Permissions

`platformConnector.k8sConnector.enabled` controls the Kubernetes sink in both platform-connectors roles. When it is disabled, their ClusterRoles omit the `nodes/status` and `events` permissions. When it is enabled, the sink can update node conditions and create or update Kubernetes Events. Neither role needs `pods/eviction`, because node-drainer owns workload eviction.

Authentication still needs `create` on `tokenreviews`. The Metadata Augmentor needs `get` on `nodes`. The node-local role keeps its read permissions for node and pod discovery. Other components, including labeler, nvidia-labeler, metadata-collector and the enabled action controllers, have separate permissions. A disabled Kubernetes sink does not make the whole installation read-only. It also does not remove host access.

In [Kubernetes mode](./kubernetes-mode.md#permissions), both ClusterRoles also get `get`, `create` and `patch` on `nodehealths`, and `get` on the NodeHealth CRD. They give no access to `nodehealths/status`, and no `list` or `watch` on `nodehealths`.

## Event Processing Pipeline

Configures the event processing pipeline. This pipeline processes health events before platform-connectors stores them and propagates them to Kubernetes. Transformers change the health events in order, before the fan-out to the connectors.

```yaml
platformConnector:
  pipeline:
    - name: MetadataAugmentor
      enabled: false
      config: /etc/config/metadata.toml
    - name: OverrideTransformer
      enabled: false
      config: /etc/config/overrides.toml
  
  dedup:
    enabled: true
    suppressionWindow: "3m"
    cleanupInterval: "60s"
    includeChecks:
      - SysLogsXIDError
      - SysLogsSXIDError
      - NVHVXIDError

  transformers:
    MetadataAugmentor:
      cacheSize: 50
      cacheTTLSeconds: 3600
      allowedLabels:
        - "topology.kubernetes.io/zone"
    
    OverrideTransformer:
      rules: []
```

### Parameters

#### pipeline

Array of transformer stages to run in order:

- **name**: Transformer identifier (`MetadataAugmentor`, `OverrideTransformer`)
- **enabled**: Enable or disable the transformer
- **config**: Path to the transformer-specific configuration file

The chart appends the `Deduplicator` transformer stage from `platformConnector.dedup`. You normally configure deduplication through the `dedup` block, not by a manual addition of the stage to `pipeline`.

#### dedup

Deduplication transformer configuration. See [Deduplication Transformer Configuration](#deduplication-transformer-configuration).

#### transformers

Transformer-specific configurations, nested by transformer name.

**Note:** Transformers run sequentially. Put `MetadataAugmentor` first, so that it supplies node metadata to the transformers after it.

## Metadata Augmentor Configuration

Adds node labels and metadata from Kubernetes to health events.

```yaml
platformConnector:
  transformers:
    MetadataAugmentor:
      cacheSize: 50
      cacheTTLSeconds: 3600
      allowedLabels:
        - "topology.kubernetes.io/zone"
        - "topology.kubernetes.io/region"
        - "node.kubernetes.io/instance-type"
```

### Parameters

#### cacheSize

Number of node metadata entries to cache in memory.

#### cacheTTLSeconds

Time-to-live for cached node metadata entries in seconds.

#### allowedLabels

List of node label keys to include in health event enrichment. The Metadata Augmentor reads only the labels in this list from nodes, and adds them to health events.

> Note: `distros/kubernetes/nvsentinel/values.yaml` defines the complete default list.

#### skipNodeLabel

Node label, as `key=value`, that marks a node that NVSentinel must not act on. The Metadata Augmentor downgrades the health events from a node with this label to `STORE_ONLY`. NVSentinel records these health events for audit, but does no remediation and causes no Kubernetes side effects.

```yaml
platformConnector:
  transformers:
    MetadataAugmentor:
      skipNodeLabel: "nvsentinel.dgxc.nvidia.com/managed=false"
```

To disable the behavior, leave it empty. Do not set a different value, because janitor, labeler and nvidia-labeler also use this label with a fixed key and value. Only the exact value excludes a node. With any other value, including an absent label or a typo, NVSentinel manages the node normally.

To give a node to another owner, label the node. The owner can be a hardware team that works on the node, or an external remediation system. NVSentinel stays enabled for the rest of the fleet.

A new label takes effect within the metadata cache time, after platform-connectors can read the node. For each health event of an excluded node, platform-connectors reads the node again. As a result, the removal of the label takes effect on the next health event of the node. If that read fails, the node stays excluded.

> **Important:** `MetadataAugmentor` enforces this gate. If you remove the transformer from `transformers` while `skipNodeLabel` still has a value, the gate stops. In this case, platform-connectors logs a warning at startup, and the remediation of excluded nodes continues.

### Example

```yaml
platformConnector:
  transformers:
    MetadataAugmentor:
      cacheSize: 100
      cacheTTLSeconds: 3600
      allowedLabels:
        - "topology.kubernetes.io/zone"
        - "topology.kubernetes.io/region"
        - "custom.company.com/rack-id"
```

## Override Transformer Configuration

Applies CEL-based rules to change the properties of health events (isFatal, isHealthy, recommendedAction, customRecommendedAction, escalationActions).

```yaml
platformConnector:
  transformers:
    OverrideTransformer:
      rules:
        - name: "suppress-xid-109"
          when: 'event.agent == "syslog-health-monitor" && "109" in event.errorCode'
          override:
            isFatal: false
            recommendedAction: "NONE"
```

### Parameters

#### rules

Array of override rules that the transformer evaluates in order (the first match wins):

- **name**: Human-readable rule name for logging
- **when**: CEL expression that evaluates to a boolean
- **override**: Properties to change (isFatal, isHealthy, recommendedAction, customRecommendedAction, escalationActions)

To send a fault to a custom remediation action, set `recommendedAction: "CUSTOM"` and set `customRecommendedAction` to the action name. Each of the two needs the other: platform-connectors does not start if a rule sets only one of them, or sets an empty name. An override to a built-in action clears the `customRecommendedAction` of the health event.

To set an escalation ladder, set `recommendedAction: "USE_ESCALATION_LADDER"` and set `escalationActions` to the actions to try, in order, from the first tier. Each of the two needs the other, as for a custom action. An override to any other action clears the `escalationActions` of the health event. fault-remediation acts on the first entry only.

### CEL Expression Context

CEL expressions can use the `event` object, which has these fields:

| Field | Type | Description |
|-------|------|-------------|
| `event.nodeName` | string | Node where the health event occurred |
| `event.agent` | string | Health monitor that generated the health event |
| `event.componentClass` | string | Component class (for example, "GPU" or "Network") |
| `event.checkName` | string | Name of the health check |
| `event.message` | string | Human-readable error message |
| `event.errorCode` | []string | Array of error codes |
| `event.entitiesImpacted` | []Entity | Affected entities (for example, GPUs and NICs) |
| `event.isFatal` | bool | Whether the error is fatal |
| `event.isHealthy` | bool | Overall health status |
| `event.recommendedAction` | string | Recommended remediation action. For an escalation ladder, the first tier: its name, or `CUSTOM` for a custom action |
| `event.customRecommendedAction` | string | Custom action name, as sent. For an escalation ladder whose first tier is a custom action, the name of that action. Also check `event.recommendedAction == 'CUSTOM'`, because a health event with a built-in action can also carry a name |
| `event.escalationActions` | []string | The escalation ladder, in order from the first tier. Empty for a health event without a ladder |
| `event.metadata` | map | Node metadata from MetadataAugmentor |
| `event.generatedTimestamp` | timestamp | Time when the health monitor generated the health event |
| `event.processingStrategy` | string | Processing strategy, the enum name such as `EXECUTE_REMEDIATION` or `UNSPECIFIED` |

**Entity fields:** Each entity in `entitiesImpacted` has:

- `entityType` - Type of entity (for example, "GPU" or "NIC")
- `entityValue` - Entity identifier (for example, a GPU UUID or a PCI address)

You can also use these functions on `event`:

- `event.entities('GPU_UUID')` returns the values of all entities of a type, in event order, or an empty list.
- `event.entity('NVLINK')` returns the value of the first entity of a type, or `null`.
- `sets.intersects(list1, list2)` is true when the lists have a value in common.

### Examples

**Suppress known errors:**

```yaml
transformers:
  OverrideTransformer:
    rules:
      - name: "suppress-xid-109"
        when: 'event.agent == "syslog-health-monitor" && "109" in event.errorCode'
        override:
          isFatal: false
          recommendedAction: "NONE"
```

**Send a fault to a custom action:**

```yaml
transformers:
  OverrideTransformer:
    rules:
      - name: "nvlink-to-hardware-repair"
        when: 'event.checkName == "GpuNvlinkWatch" && event.isFatal == true'
        override:
          recommendedAction: "CUSTOM"
          customRecommendedAction: "hardware-repair"
```

fault-remediation must have an entry for the action name in `maintenance.actions`. See [Custom remediation plugin](../tutorials/plugin-custom-remediation.md).

**Set an escalation ladder:**

```yaml
transformers:
  OverrideTransformer:
    rules:
      - name: "nvlink-reset-then-reboot"
        when: 'event.checkName == "GpuNvlinkWatch" && event.isFatal == true'
        override:
          recommendedAction: "USE_ESCALATION_LADDER"
          escalationActions: ["COMPONENT_RESET", "RESTART_BM", "CONTACT_SUPPORT"]
```

## Deduplication Transformer Configuration

Downgrades repeated unhealthy health events within a burst window to `STORE_AND_ANALYSE`. The downgraded health events still reach the datastore, so deduplication does not reduce the datastore writes. For these health events, platform-connectors creates no node conditions and no Kubernetes Events. The deduplicator derives the dedup key from:

```text
(nodeName, checkName, canonical entitiesImpacted, canonical errorCode, processingStrategy, isHealthy, recommendedAction, customRecommendedAction, escalationActions)
```

`customRecommendedAction` is part of the key only when `recommendedAction` is `CUSTOM`. `escalationActions` is part of the key, in order, only when `recommendedAction` is `USE_ESCALATION_LADDER`.

`message`, `pid`, timestamps, and other fields outside the key do not distinguish health events. If a producer needs those fields to create distinct faults, it must include them in `entitiesImpacted` or `errorCode`. The key includes `processingStrategy`, so that a `STORE_ONLY` observation cannot suppress a later `EXECUTE_REMEDIATION` health event for the same fault identity. The key includes `recommendedAction`, so that a health event that asks for a different action, a different custom action or a different escalation ladder is not suppressed. A healthy event clears the matching entries regardless of the action fields.

```yaml
platformConnector:
  dedup:
    enabled: true
    suppressionWindow: "3m"
    cleanupInterval: "60s"
    includeChecks:
      - SysLogsXIDError
      - SysLogsSXIDError
      - NVHVXIDError
```

### Parameters

#### enabled

Enables the deduplication transformer. When it is disabled, every health event that reaches platform-connectors keeps its original processing strategy.

#### suppressionWindow

Go duration string that controls how long the deduplicator downgrades repeated health events with the same key to `STORE_AND_ANALYSE`. After the window expires, the next matching health event stays `EXECUTE_REMEDIATION`.

#### cleanupInterval

Go duration string that controls how often the in-memory tracker removes expired keys that did not recur.

#### includeChecks

List of `checkName` values that platform-connectors can deduplicate. Keep this list focused on high-volume repeated signal streams, such as `SysLogsXIDError`, `SysLogsSXIDError` and `NVHVXIDError`. If the list has entries, every other check passes through unchanged. If the list is empty, platform-connectors can deduplicate every check.

### Healthy Event Behavior

Deduplication does not downgrade healthy events. Before they continue downstream, they clear unhealthy entries from the in-memory tracker of the same node and check by the rule of fault-quarantine. A healthy event with entities clears an entry when it names every entity of the entry, except the entity types in the `detailEntities` metadata of the entry. It can name more entities. A healthy event with error codes clears only entries with one of those codes. A healthy event with neither clears every entry of its check. A repeat of a cleared fault then quarantines the node again, even within the suppression window. This keeps recovery and baseline events reliable, even when a previous healthy event did not update every downstream consumer. The deduplicator still deduplicates repeated unhealthy fault observations.

### Operational Notes

- Dedup state is in memory only. A restart of the platform-connectors pod clears it.
- A healthy event that matches one error code of an entry with several codes clears the whole entry, while fault-quarantine keeps the other codes active. The next repeat of that fault is then not suppressed.
- Each platform-connectors replica keeps its own tracker. A healthy event clears entries only on the replica that receives it.
- platform-connectors exposes the dedup counter as `nvsentinel_platform_connector_dedup_store_and_analyse_total{check,err_code}`. It carries no node label, because the deployment platform connector runs the transformer for the whole fleet. The node is in the log line.
- For the key, the deduplicator canonicalizes `entitiesImpacted` and `errorCode` as sets. Differences in order do not create distinct health events.

## Prometheus Connector

Records every health event that reaches platform-connectors as a Prometheus counter. It has no sink and no external dependency. It only observes, so it cannot fail or block the connectors that share the event fan-out with it.

```yaml
platformConnector:
  promConnector:
    enabled: false
```

### Parameters

#### enabled

Registers `health_events_total{node, agent, check_name, recommended_action, is_fatal, is_healthy}` on the existing metrics endpoint. The default is `false`, as for the other optional connectors.

### When to use it

Every monitor publishes through platform-connectors, so one connector covers `gpu-health-monitor`, `syslog-health-monitor`, `nic-health-monitor`, `csp-health-monitor`, `kubernetes-object-monitor` and `health-events-analyzer` at the same time.

This counter measures the volume of health events over time. It also counts healthy and non-actionable health events. It does not show which faults are active, because a health event stays in the count after its fault recovers. To find new actionable health events without a query to the datastore, use `increase(health_events_total{is_healthy="false",recommended_action!="NONE"}[5m]) > 0`. To see the last reported fault state of a node, examine its node conditions. For the label rationale and example queries, see [Prometheus Connector Metrics](../METRICS.md#prometheus-connector-metrics).

## gRPC Sink Connector

Forwards each health event to an external gRPC server. The server receives the full `HealthEvent` proto, with no truncation. The server implements the existing `PlatformConnector.HealthEventOccurredV1` RPC, so you need no new proto definitions. Use the connector to send health events to an organization-specific remediation or analytics pipeline. It runs in addition to the store and Kubernetes connectors.

```yaml
platformConnector:
  grpcSinkConnector:
    enabled: false
    target: ""        # gRPC server address, e.g. "my-service.example.com:50051"
    maxRetries: 3
    tokenPath: ""
```

### Parameters

#### enabled

Enables the connector. It is disabled by default, as are the other optional connectors.

#### target

Address of the receiving gRPC server, as `host:port`. Required when you enable the connector.

#### maxRetries

Retry attempts with exponential backoff before the connector drops the health event. The total number of send attempts is `1 + maxRetries`. The per-RPC timeout is fixed at 10 seconds. If the target does not answer in that time, the attempt counts as a failure, and the connector retries it.

The connector holds a failed batch and retries it before it takes the next batch. As a result, a newer batch cannot overtake a pending fault or recovery. The connector also retries a batch that fails while the queues drain at shutdown.

If the target refuses a batch with InvalidArgument, PermissionDenied or Unimplemented, it gives the same answer on every attempt. As a result, the connector does not retry such a batch. It drops the batch at once and logs it at Error.

If its loop is not finished 10 seconds after the shutdown starts, the connector logs at Error the number of batches still in its queue. The store connector does the same. The deployment platform connector does not use this queue. It sends each batch one time, so `maxRetries` has no effect there.

#### tokenPath

Path to a projected Kubernetes ServiceAccount token. If you set it, the connector attaches the token as a Bearer header on every RPC. The receiving server validates the token with the TokenReview API. An empty value disables authentication.

> **Warning:** The connector does not use TLS. If you set `tokenPath`, the connector sends the token in plaintext on every RPC. An observer on the network path to the target can read the token and use it again. A network policy does not encrypt this traffic. Set `tokenPath` only if you trust the whole network path to the target.

```yaml
platformConnector:
  grpcSinkConnector:
    tokenPath: "/var/run/secrets/nvsentinel/grpcsink/token"
```

The target must be an external sink, not another NVSentinel platform-connectors pod. A receiving platform-connectors pod accepts health events only for the node that the token of the sending pod names. It rejects health events about other nodes (`node_mismatch`). As a result, chained platform-connectors pods cannot forward the health events of the whole cluster. Fan-in belongs to the datastore, which every platform-connectors pod already writes to.

Use a network policy to restrict which pods can reach the target.

## Datastore Client Certificates

Where each store client looks for its TLS client certificate. The paths must match the paths for which the datastore chart issues certificates.

```yaml
platformConnector:
  mongodbStore:
    enabled: false
    clientCertMountPath: "/etc/ssl/mongo-client"
    maxRetries: 3
  postgresqlStore:
    clientCertMountPath: "/etc/ssl/client-certs"
    retryWindow: 5m
```

If a PostgreSQL client certificate is mounted, platform-connectors first runs a `fix-cert-permissions` init container. The reason is that the PostgreSQL client rejects a key file that is group-readable or world-readable. `mongodbStore.maxRetries` limits the retries of a failed store write before the store connector drops the health event.

On PostgreSQL, the store connector also retries until `postgresqlStore.retryWindow` has passed since the first attempt of the write. The default is `5m`. A write to a PostgreSQL that is down fails at once, so the 3 default retries end after about 3.5 seconds. The window keeps the write through a restart or a failover of PostgreSQL. A MongoDB write waits up to 5 minutes for a reachable server, so the window does not apply to MongoDB.

If you omit `retryWindow` or set a zero duration, the default applies. Negative and invalid durations are rejected. Retry delays start at 500 milliseconds and double after each failure, up to a maximum of 3 seconds. If a write still fails when the connector has used its retries, the connector drops the batch and logs `Max retries exceeded, dropping health events permanently` at Error. `platform_connector_workqueue_retries_total_databaseStore` counts each retry.

The store connector holds a failed batch and retries it before it takes the next batch. As a result, a newer batch cannot overtake a pending fault or recovery. Newer batches wait in memory while the connector retries. There is no persistent queue and no ingress memory limit.

The datastore can reject a health event for its content, for example a check name that is longer than its PostgreSQL column. Such a health event gets the same answer on every attempt. The store connector does not retry it. It drops that health event, logs it at Error, and stores the health events after it in the batch.

At shutdown, the loops get up to 10 seconds to finish before the datastore client closes, and `retryWindow` does not extend this time. The store connector logs at Error each batch that it drops during a write. It logs the batches that are still in the queue when its loop stops as one Error line with their count. Shutdown does not wait for a connector that does not stop within 5 seconds after that. Shutdown then closes the connections and logs at Error the number of batches that the connector still holds.

The deployment platform connector does not use this queue. It writes each batch one time per request, so the retries above, `mongodbStore.maxRetries` and `postgresqlStore.retryWindow` do not apply there.

In [Kubernetes mode](./kubernetes-mode.md), the store connector writes NodeHealth objects in place of a datastore. The DaemonSet keeps a failed write until it used the `mongodbStore.maxRetries` retries and the `postgresqlStore.retryWindow` passed, as for PostgreSQL. A new fault that finds no room in a full NodeHealth object gets only the retries. When the DaemonSet drops a batch, it logs `Max retries exceeded before the batch was written to NodeHealth objects` at Error.

In Kubernetes mode, `platform_connector_workqueue_retries_total_nodeHealth` counts each retry. `global.datastore.kubernetes.copyIdleTime` sets how long the store connector keeps its copy of the object of a node. See [Helm Values](./kubernetes-mode.md#helm-values).

To rotate certificates without a restart of the pods, see [Client Certificate Rotation](./README.md#client-certificate-rotation).

## Kubernetes Connector

Configures the Kubernetes API client that creates node conditions and Kubernetes events.

```yaml
platformConnector:
  k8sConnector:
    enabled: true
    maxRetries: 25
    maxRetryDuration: 1m
    maxNodeConditionMessageLength: 1024
    qps: 5.0
    burst: 10
```

### Parameters

#### enabled

Enables the Kubernetes connector, which creates node conditions and Kubernetes events.

#### maxRetries

Maximum retries for each failed Kubernetes write, after its initial attempt. If you omit it or set `0`, the value is `25`. A positive integer overrides the default. Negative and non-integer values are rejected.

On the node-local DaemonSet, these settings control the Kubernetes queue. The deployment platform connector retries each write the same way inside the request. But it retries only up to the `ConditionUpdateTimeout` of the `deployment` object in its config.json, and `maxRetryDuration` cannot extend this time. If a write still fails, the deployment platform connector counts it in `platform_connector_best_effort_failures_total{connector="kubernetes"}` and `k8s_platform_connector_dropped_writes_total`. It acknowledges the batch anyway.

Each node status update and each Kubernetes Event write has its own retry state. If one write fails, the connector does not repeat the successful writes. The connector skips permanent errors, and the other writes can still retry. A node status update applies all condition changes for that node together.

Event retries keep the stable fault name. After an uncertain response, they check the persisted timestamp. The connector accepts an occurrence that is already persisted, and does not increase its count. Later reports refresh the existing Event after suppression expires or recovery clears it. Event timestamps have one-second precision. The count of the Kubernetes Event does not include every monitor report.

Retry delays start at 500 milliseconds and double after each failure, up to a maximum of 3 seconds. Both the count limit and `maxRetryDuration` apply. The limit that the connector reaches first stops that write.

#### maxRetryDuration

Maximum processing time for the whole batch, including Kubernetes API calls and inner retry delays. The default is `1m`. If you omit it or set a zero duration, the default applies. Positive duration strings up to `5m` are valid. Negative, invalid, and larger durations are rejected.

The connector holds the current batch while it retries. Newer batches cannot overtake a pending fault or recovery. This pauses the consumption of the Kubernetes queue, while the other connector queues continue independently. Cancellation interrupts API calls and backoff.

At shutdown, the connector writes the batches that its queue holds, as the other connectors do. If the loops are not finished after 10 seconds, shutdown interrupts the API calls and the backoff. This is true even when the queue is empty. The reason is that the loop can still have a write in progress for a batch that it already took from the queue.

For a five-minute outage window, configure both limits:

```yaml
platformConnector:
  k8sConnector:
    maxRetries: 200
    maxRetryDuration: 5m
```

The default count of 25 allows 69.5 seconds of outer backoff, but the default one-minute deadline stops retries sooner. The five-minute example raises both limits, so that its deadline controls the window. API calls and client-go retries also use the time budget. All writes of a large batch share one deadline.

The connector discards a write that uses all its retries. Other writes can still run within the batch deadline. When the deadline expires, the connector discards the remaining writes and goes to the next batch. A lost healthy recovery can therefore still leave a condition set.

These bounded retries do not guarantee delivery through longer outages or pod restarts. Newer batches collect in memory during backpressure. There is no persistent queue and no ingress memory limit.

#### Drop metrics

- `k8s_platform_connector_dropped_writes_total{operation,reason,is_healthy}` counts each discarded write, including writes that the connector did not try before the deadline or the shutdown.
- `k8s_platform_connector_dropped_batches_total{reason}` counts each affected batch one time per reason. A batch with more than one failure reason increments more than one series.

The `operation` label is `node_condition` or `node_event`. The `reason` label is `permanent_error`, `retry_exhausted`, `retry_timeout`, or `shutdown`. The `is_healthy` label is `true` if the discarded write contains at least one recovery, and `false` if it contains none. A lost recovery can leave a fault in place with nothing to clear it. The next change reports a lost fault again.

For example, alert when the connector discards writes outside a shutdown:

```promql
sum(increase(k8s_platform_connector_dropped_writes_total{reason!="shutdown"}[5m])) > 0
```

The connector explicitly discards a failed queue item. This operation does not add the item to the queue again. Monitor the drop counters together with the Kubernetes queue depth, to find exhausted retry windows and growing backlogs.

#### maxNodeConditionMessageLength

Maximum length of node condition messages in characters.

#### compactedHealthEventMsgLen

Budget, in bytes, for the part of the message of each health event that comes before its recommended action. The default is `72`, and the value must be greater than zero.

One node condition message can carry several health events. The connector compacts the message only when their combined length exceeds `maxNodeConditionMessageLength`. First, it drops messages with a duplicate identity (same error code, entity and recommended action). Then it shortens the free-text diagnostic of each remaining message to this budget. It keeps the entity identifiers that recovery needs.

If the result still does not fit, the connector removes diagnostic text. It also shortens GPU UUID values to 8 characters plus `...` when the same entry also has a GPU or PCI identifier. This form keeps the error code, entity tokens and recommended action. The connector uses this form only when it saves bytes.

A healthy event with entities clears an entry when it names every identity entity of the entry. Other entities in the event do not matter. The identity entities are the entity tokens of the entry, except the detail entities: the entity types that the health event listed in its `detailEntities` metadata, which the entry writes as `TYPE=VALUE`, such as `GPC=0 TPC=1 SM=0` for an XID 13. Kubernetes Events keep `TYPE:VALUE`. So a recovery that names only `PCI` and `GPU_UUID` clears an XID 13 entry that recorded its detail entities, and a recovery for another GPU, or without the GPU UUID, does not. A repeat of the fault with `detailEntities` replaces an entry written earlier as `GPC:0 TPC:1 SM:0`. Such an entry that never repeats still needs every entity named. If the event has error codes, the entry must also have one of them. A healthy event with no entities clears every entry, whatever its error codes. A shortened UUID in an entry matches the full UUID of the event by its prefix. An entry cut at the byte level (by a connector before this release, or when no single entry fits), which has lost its recommended action, keeps the earlier rule: it clears when it contains every entity of the healthy event.

If the list still exceeds the limit, the connector keeps the entries that fit whole, in order, and appends `;...` to mark that others were omitted. An omitted entry does not hold the condition `True`: once the kept entries recover, the condition clears. Only when no single entry fits does the connector cut the first entry at the byte level. Lower this value to fit more health events into one condition. Raise it to keep more of the original text of each health event.

#### qps

Queries per second allowed to the Kubernetes API server.

#### burst

Maximum burst of queries allowed to the Kubernetes API server.

### Example

```yaml
platformConnector:
  k8sConnector:
    enabled: true
    maxNodeConditionMessageLength: 1024
    qps: 10.0
    burst: 20
```

## Deployment Platform Connector

The platform-connectors binary can also run as a central Deployment (`--mode=deployment`). This page calls it the deployment platform connector. A publisher on `publishTo: deployment` sends its health events directly to the deployment platform connector over TLS, with a bearer token. It does not use the socket of the node-local DaemonSet.

The deployment platform connector is disabled by default. To move to it, do these steps in this order:

1. Set `platformConnector.deployment.enabled: true` on the umbrella chart. Keep every publisher on `publishTo: socket`. The chart then renders the Deployment, its Service, its certificate and its network policy. The replicas need the idempotency index. The datastore setup creates it, like every other index. On MongoDB, the setup Job creates it. On PostgreSQL, the components that create the tables also create the index when they start: fault-quarantine, fault-remediation, health-events-analyzer and node-drainer. Unlike these components, platform-connectors does not create it. A replica exits after it waits five minutes for the index. Thus a missing index shows as CrashLoopBackOff, not as a pod that is quietly not ready. The replica tries again after each restart until the index exists. Wait until the replicas are ready.
2. Move the publishers to the deployment platform connector. Then disable the DaemonSet:
   1. Set `publishTo: deployment` on each enabled monitor subchart: `gpu-health-monitor`, `syslog-health-monitor`, `nic-health-monitor`, `nvhv-health-monitor`, `kubernetes-object-monitor`, `slurm-drain-monitor`, `csp-health-monitor`, `nvcre-certification-monitor` and `health-events-analyzer`.
   2. If the MaintenanceRequest controller of lifecycle-manager is enabled, set `lifecycle-manager.publishTo: deployment`. See [Lifecycle Manager](lifecycle-manager.md#maintenancerequest-controller).
   3. If preflight is enabled, set `preflight.publishTo: deployment`. The webhook then gives each injected check the target, the token path and the CA bundle. It also puts the publisher label on the tenant pod. The preflight controller keeps a copy of the CA bundle in a ConfigMap named `nvsentinel-platform-connector-ca`, in each namespace that it injects into. It updates the copies when the CA changes. See [Preflight](preflight.md#publishing-to-the-deployment-platform-connector).
   4. Set `platformConnector.daemonset.enabled: false` last. This removes the DaemonSet and its RBAC. The chart refuses this value while an enabled publisher still uses `publishTo: socket`. Also, gpu-health-monitor still mounts the socket directory `/var/run/nvsentinel` of the node, and this directory must exist. The DaemonSet creates it. After a node restart, the directory is gone, because `/var/run` is not persistent. Thus, while gpu-health-monitor runs, keep the DaemonSet or create the directory on each node in another way.

A publisher on `publishTo: deployment` gets its connection settings from the chart as `HEALTH_PUBLISH_*` environment variables: the target, the token path and the CA bundle. With `global.platformConnectorDeployment.tls.mode: insecureDevelopmentMode`, the publisher gets `HEALTH_PUBLISH_INSECURE=true` instead of the CA bundle. The token is the same projected token that the publisher uses on the socket path. See [Authentication](authentication.md#deployment-platform-connector). The client in the publisher works as follows:

- The retry window is 5 minutes. This is a client default. To change it, set `HEALTH_PUBLISH_RETRY_WINDOW` on the pod.
- The request timeout is fixed at 30 seconds.
- The client sends one batch at a time. Its publish call returns only after the deployment platform connector stores the batch. Thus a monitor marks a health event as reported only after the deployment platform connector stores it. The node-local socket connector, by contrast, acknowledges a batch when it queues it.
- If the deployment platform connector is unreachable, the client retries until the retry window ends. Then it drops the batch and reports the failure. The monitor sends the health event again on its next cycle.
- The pause between two attempts is at most 30 seconds. The client retries the connection at most 10 seconds apart. Thus the client delivers a batch within about 30 seconds after the deployment platform connector is available again.
- A monitor can stop waiting earlier, because its context ended or its own timeout expired. The client then withdraws the batch at once, even when the batch is already on the wire.
- An attempt can be cut or can time out after the deployment platform connector stores the batch. This can leave a duplicate next to the health event that the monitor sends again. The deployment platform connector tolerates this duplicate.
- The deployment platform connector can refuse a batch permanently. It does this if the batch is invalid, or if the datastore rejects the batch for its content. It also does this if the batch names a node that the monitor has no permission to report on. The client then reports the batch as rejected at once and does not retry. If the datastore rejects a health event for its content, the health events before it in the batch can already be in the datastore. The deployment platform connector does not store the health events after it. For each permanent rejection, syslog-health-monitor skips the journal entry. Both nic-health-monitor and health-events-analyzer drop the health event and count it. nvhv-health-monitor records the faults of the batch as reported, moves its Xid window on, and counts the batch in `nvhv_health_monitor_publish_failures_total`.
- `nvsentinel_health_events_publisher_dropped_total` counts the drops by reason. See [METRICS.md](../METRICS.md#health-event-publisher).

The deployment platform connector has its own network policy for the gRPC port. The metrics port is open through the `metrics-access` policy of the chart, as for the other components. The gRPC port admits these pods:

- Every pod in the release namespace.
- Pods with the label `nvsentinel.nvidia.com/health-publisher: "true"` in the namespace of each entry in `global.platformConnectorAuth.crossNodeServiceAccounts`. A publisher that this chart does not ship must put the label on its pods itself.
- Pods with the same label in the namespaces that the preflight webhook injects into, while `preflight.publishTo` is `deployment`. The policy uses `preflight.namespaceSelector`, so the webhook and the policy select the same namespaces. The webhook puts the label on the tenant pods.

Three publishers can run on the host network:

- gpu-health-monitor, when `useHostNetworking` is set or the DCGM mode (`global.dcgm.mode`) is `external-hostengine`.
- nvhv-health-monitor, when `nvhv-health-monitor.dcgm.enabled` is `true` and the DCGM mode is `external-hostengine`.
- The preflight checks, when their workload pods use the host network (`preflight.hostNetworkWorkloads: true`).

A CNI that enforces network policies identifies such a pod by its node, not by its labels. Thus, while such a publisher uses the deployment platform connector, the chart opens the gRPC rule to every source. The chart annotates the policy to say so. It also prints the same note at install and upgrade time. In all cases, the token of the caller decides who can publish. On a CNI that does not enforce network policies, the policy has no effect.

The server settings are under `platformConnector.deployment` in `values.yaml`. The chart puts them in three places:

- The Deployment spec gets the replicas, the placement and the resources.
- The `DATASTORE_MAX_CONNECTIONS` environment variable gets the datastore pool size, `datastore.maxPoolSize`.
- The config file of the deployment platform connector, in the ConfigMap `platform-connector-deployment`, gets the other settings:
  - the TokenReview cache and rate limit
  - the condition update timeout
  - the connection ages and buffers
  - the Kubernetes client rate limit
  - the node metadata cache

The chart renders this config file from the same template as the config file of the DaemonSet, so both roles read the same keys. The file of the deployment platform connector has fleet sizing and a `deployment` object with its own settings. The gRPC port and the TLS mode are under `global.platformConnectorDeployment` (`grpcPort`, `tls.mode`), because the publisher subcharts read them too. The container args carry only these values:

- `--mode=deployment`
- the config path
- the metrics port
- the listener settings (`--listen-addr`, and `--tls-cert-dir` or `--tls-insecure-development-mode`)
- the datastore client certificate flag

The replicas verify the idempotency index one time, before they become ready. To restore the datastore from a backup:

1. If a GitOps controller, such as Argo CD, manages NVSentinel, stop its reconciliation, as in [Stop reconciliation](../runbooks/mongodb-bitnami-to-percona-migration.md#step-2-stop-reconciliation-gitops-managed-installations-only). A running controller can restore the replicas during this procedure.
2. Scale the Deployment to zero. Wait until no pod of the Deployment exists.
3. For the other components that use the datastore, do what your restore method requires. Then restore the datastore.
4. Run the datastore setup again, so that the index exists. On MongoDB, delete the completed setup Job. Then run a Helm upgrade, or a manual sync of the GitOps application. On PostgreSQL, restart a component that creates the tables.
5. Scale the Deployment up again. The replicas verify the index again when they start.
6. If you stopped the reconciliation in step 1, start it again.

### Server Certificate

With `global.platformConnectorDeployment.tls.mode: required`, the deployment platform connector serves TLS with a certificate from a Secret. Each component that sends health events to it checks this certificate against the CA in the `ca.crt` key of the same Secret.

```yaml
global:
  platformConnectorDeployment:
    tls:
      mode: required
      certProvider: cert-manager # or user-supplied
      userSuppliedCert:
        secretName: ""
```

- `cert-manager` (default): the chart creates a CA and the server certificate with cert-manager, and cert-manager renews them.
- `user-supplied`: you create the Secret. The chart creates no cert-manager objects for the deployment platform connector. Other NVSentinel components can still need cert-manager.

#### Use your own certificate

The steps below are for a new install, or for a release where the deployment platform connector is off. If it already runs with cert-manager, follow [Switch an existing install to user-supplied](#switch-an-existing-install-to-user-supplied) instead.

1. Create a certificate for the Service. Publishers connect to `platform-connector-deployment.<namespace>.svc.<cluster domain>` and check that name, so the certificate must list it in its subject alternative names. With the release namespace `nvsentinel` and the default cluster domain, use these names:
   - `platform-connector-deployment.nvsentinel.svc.cluster.local` (required)
   - `platform-connector-deployment` and `platform-connector-deployment.nvsentinel.svc` (optional, the short forms that the cert-manager certificate also contains)
2. Check the certificate against the CA, check its names, and check that the key belongs to the certificate:

   ```bash
   openssl verify -partial_chain -purpose sslserver -trusted ca.crt -untrusted tls.crt tls.crt
   openssl x509 -in tls.crt -noout -ext subjectAltName
   openssl x509 -in tls.crt -noout -pubkey | openssl sha256
   openssl pkey -in tls.key -pubout | openssl sha256
   ```

   The first command must print `tls.crt: OK`. The second must list the required name. The last two must print the same hash.
3. Put the certificate, its key and the CA in a Secret in the release namespace. Do not use the name `platform-connector-deployment-grpc-cert`, because the cert-manager provider uses it:

   ```bash
   kubectl create secret generic platform-connector-deployment-user-tls -n nvsentinel \
     --from-file=tls.crt --from-file=tls.key --from-file=ca.crt
   ```

4. Give the chart the Secret name. On a new install, also pass the values that you install with:

   ```bash
   helm upgrade --install nvsentinel <chart> -n nvsentinel --reset-then-reuse-values \
     --set global.platformConnectorDeployment.tls.certProvider=user-supplied \
     --set global.platformConnectorDeployment.tls.userSuppliedCert.secretName=platform-connector-deployment-user-tls
   ```

The chart fails to render if the Secret name is missing. It cannot check the Secret itself. If the Secret has no `ca.crt` key, the publisher pods do not start. This includes preflight and lifecycle-manager, whose webhooks then reject new pods or requests.

#### Renew the certificate

You renew the certificate yourself. The deployment platform connector loads a new certificate and key from the Secret without a restart. The publishers read `ca.crt` again when they open a new connection. Check each new certificate as in step 2 above before you put it in the Secret.

If the new certificate has the same CA, replace `tls.crt` and `tls.key` in the Secret. Nothing else changes:

```bash
kubectl create secret generic platform-connector-deployment-user-tls -n nvsentinel \
  --from-file=tls.crt --from-file=tls.key --from-file=ca.crt \
  --dry-run=client -o yaml | kubectl apply -f -
```

If the new certificate has a different CA, change the Secret three times, so that the publishers trust the new CA before the server uses it:

1. Put both the old and the new CA in `ca.crt`. Leave `tls.crt` and `tls.key` as they are. The commands below expect the new CA in `new-ca.crt`:

   ```bash
   kubectl get secret platform-connector-deployment-user-tls -n nvsentinel -o jsonpath='{.data.ca\.crt}' | base64 -d > old-ca.crt
   if grep -q "BEGIN CERTIFICATE" old-ca.crt && grep -q "BEGIN CERTIFICATE" new-ca.crt; then
     { cat old-ca.crt; echo; cat new-ca.crt; } > both-ca.crt
     kubectl patch secret platform-connector-deployment-user-tls -n nvsentinel --type merge \
       -p "{\"data\":{\"ca.crt\":\"$(base64 < both-ca.crt | tr -d '\n')\"}}"
   else
     echo "Could not read old-ca.crt or new-ca.crt. The Secret is unchanged."
   fi
   ```

2. Wait at least 4 minutes. With the default kubelet settings, a running pod sees a change to a mounted Secret or ConfigMap within about 90 seconds. Tenant pods of preflight take up to twice as long, because the preflight controller copies the CA into a ConfigMap in their namespace after its own pod sees the change. Then put the new `tls.crt` and `tls.key` in the Secret, and keep both CAs:

   ```bash
   kubectl create secret generic platform-connector-deployment-user-tls -n nvsentinel \
     --from-file=tls.crt --from-file=tls.key --from-file=ca.crt=both-ca.crt \
     --dry-run=client -o yaml | kubectl apply -f -
   ```

3. Check that every replica serves the new certificate. The loop below prints the fingerprint that each replica serves, and then the fingerprint of the new certificate:

   ```bash
   for pod in $(kubectl get pods -n nvsentinel -l app.kubernetes.io/name=platform-connector-deployment --field-selector=status.phase=Running -o name); do
     kubectl port-forward -n nvsentinel --address 127.0.0.1 "$pod" :50051 > pf.log 2>&1 & pf=$!
     sleep 3
     port=$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) .*/\1/p' pf.log)
     if [ -z "$port" ]; then echo "$pod: port-forward failed"; cat pf.log; kill "$pf" 2>/dev/null; break; fi
     echo "$pod $(openssl s_client -connect "127.0.0.1:$port" </dev/null 2>/dev/null | openssl x509 -noout -fingerprint -sha256)"
     kill "$pf"; wait "$pf" 2>/dev/null
   done
   openssl x509 -in tls.crt -noout -fingerprint -sha256
   ```

   Continue only when every replica shows the fingerprint of `tls.crt`. If a replica still shows the old fingerprint after a few minutes, run `kubectl rollout restart deployment/platform-connector-deployment -n nvsentinel`, wait for `kubectl rollout status`, and check again. If the loop fails for a pod that no longer exists, run it again.
4. Put only the new CA in `ca.crt`:

   ```bash
   kubectl create secret generic platform-connector-deployment-user-tls -n nvsentinel \
     --from-file=tls.crt --from-file=tls.key --from-file=ca.crt=new-ca.crt \
     --dry-run=client -o yaml | kubectl apply -f -
   ```

Publishers that this chart does not ship need the same CA changes in their own copy of the CA.

If a publisher does not trust the server certificate yet, its connection fails. The publisher retries for up to 5 minutes. Then it drops the batch, and the monitor sends the health event again on its next cycle.

#### Switch an existing install to user-supplied

To switch from cert-manager without failed connections, first move the deployment platform connector to a Secret that you own, with the certificate and CA that it uses now. Then change the certificate as in [Renew the certificate](#renew-the-certificate).

1. Copy the current certificate, key and CA into a Secret that you own:

   ```bash
   src=platform-connector-deployment-grpc-cert
   kubectl create secret generic platform-connector-deployment-user-tls -n nvsentinel \
     --from-file=tls.crt=<(kubectl get secret $src -n nvsentinel -o jsonpath='{.data.tls\.crt}' | base64 -d) \
     --from-file=tls.key=<(kubectl get secret $src -n nvsentinel -o jsonpath='{.data.tls\.key}' | base64 -d) \
     --from-file=ca.crt=<(kubectl get secret $src -n nvsentinel -o jsonpath='{.data.ca\.crt}' | base64 -d)
   ```

2. Switch to `user-supplied` with that Secret, as in step 4 of [Use your own certificate](#use-your-own-certificate). The server and the publishers restart, because they mount a different Secret. They still use the same certificate and CA. Then list the pods that still mount the old Secret:

   ```bash
   kubectl get pods -n nvsentinel -o json | jq -r '.items[]
     | select(.status.phase != "Failed" and .status.phase != "Succeeded")
     | select(any(.spec.volumes[]?; .secret.secretName == "platform-connector-deployment-grpc-cert"))
     | .metadata.name'
   ```

   Continue only when the list is empty. Delete any pod that remains, for example one of a DaemonSet with the `OnDelete` update strategy.
3. Replace the certificate with yours. If your CA is different, use the steps for a different CA in [Renew the certificate](#renew-the-certificate).

cert-manager stops renewing the copied certificate after step 2, so finish the switch before it expires. After the switch, you can delete the old `platform-connector-deployment-grpc-cert` and `platform-connector-deployment-ca` Secrets.

## Kubernetes Authentication

platform-connectors uses in-cluster Kubernetes authentication by default. In that mode, it authenticates with the pod ServiceAccount and needs no extra flags.

For host-managed deployments, pass a kubeconfig file explicitly:

```bash
platform-connectors \
  --socket=/var/run/nvsentinel.sock \
  --config=/etc/config/config.json \
  --kubeconfig=/var/lib/kubelet/kubeconfig
```

If you set `--kubeconfig`:

- The Kubernetes connector uses that kubeconfig instead of `InClusterConfig()`
- `MetadataAugmentor` uses the same kubeconfig for node metadata lookups

If you do not set `--kubeconfig`, both use the in-cluster configuration.

The bundled Helm chart uses in-cluster authentication and does not set this flag.
