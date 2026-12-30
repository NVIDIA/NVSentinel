# Runbook: Kubernetes Mode

## Overview

This runbook has the procedures for Kubernetes mode, in which NodeHealth objects take the place of a datastore. It tells how to switch an install to Kubernetes mode and back, and how to upgrade it. It also tells how to remove a stale fault, how to recover after an etcd restore, and how to find the cause of a problem.

The commands use the release `nvsentinel` in the namespace `nvsentinel`, and the sample node `gpu-node-17`. If your names are different, change them. For how Kubernetes mode works, see [Kubernetes Mode](../kubernetes-mode.md). For the Helm values, see [Kubernetes Mode Configuration](../configuration/kubernetes-mode.md).

## Switch to Kubernetes Mode

Kubernetes mode has no data migration. After the switch, no NodeHealth object exists, and the modules do not continue the work that started before the switch. A fault from before the switch counts only when its monitor sends it again.

Before you start, set `NVSENTINEL_VERSION` to the chart version that you deploy.

### Step 1: Prepare the Install

1. Wait until the maintenance of each open MaintenanceRequest ends. Then delete the request. lifecycle-manager sends the health event of a request only one time, so Kubernetes mode never sees a request from before the switch.

   ```bash
   kubectl get maintenancerequests
   ```

2. Do not create a MaintenanceRequest until [Step 2](#step-2-enable-kubernetes-mode) ends.
3. Wait until fault-quarantine handles each health event. With MongoDB, `fault_quarantine_event_backlog_count` is then `0`, or it counts only health events that fault-quarantine does not act on, such as `STORE_ONLY` health events. The gauge is `-1` until fault-quarantine handles its first health event after a start. With PostgreSQL, the gauge is always `-1`. In Kubernetes mode, `nvsentinel_node_queue_length{service="fault-quarantine"}` is then `0`.
4. Wait until no drain and no maintenance CR is in progress. Make sure that no node has the state `draining` or `remediating`, and that each maintenance CR is complete:

   ```bash
   kubectl get nodes -L dgxc.nvidia.com/nvsentinel-state
   kubectl get rebootnodes,gpuresets,terminatenodes
   kubectl get externalremediationrequests
   ```

   Wait until each ExternalRemediationRequest shows a `CompletionTime`. Do not delete a request that has no result yet. The delete gives the node back to NVSentinel during the repair. If `maintenance.actions` of fault-remediation names another kind, also check the CRs of that kind. If `kubectl` reports that the server has no resource type, no CR of that type exists.

   A request with `ExternalRemediationComplete=False` never gets a `CompletionTime`. For such a request, make sure that the external system does no more work on the node. Then delete the request, as in [Integrating External Remediation](../tutorials/integrating-external-remediation.md).

5. Stop fault-quarantine. While it does not run, NVSentinel quarantines no node. node-drainer and fault-remediation continue the work that started. The `helm upgrade` of the switch starts fault-quarantine again. A fault that arrives while fault-quarantine does not run counts as a fault from before the switch.

   ```bash
   kubectl -n nvsentinel scale deployment/fault-quarantine --replicas=0
   kubectl -n nvsentinel wait --for=delete pod -l app.kubernetes.io/name=fault-quarantine --timeout=180s
   ```

   Then do the checks of item 4 again. A quarantine from just before the stop can still start a drain. If you cancel the switch, start fault-quarantine again:

   ```bash
   kubectl -n nvsentinel scale deployment/fault-quarantine --replicas=1
   ```

6. Make sure that the circuit breaker is not tripped. The status must be `CLOSED`:

   ```bash
   kubectl -n nvsentinel get configmap circuit-breaker -o custom-columns=STATUS:.data.status
   ```

7. Count the quarantined nodes. If the mode that you switch to has a standing limit, the count must be less than this limit. If the count is equal to the limit or more, set `fault-quarantine.circuitBreaker.maxCordonedPercentage` for the switch. For the limits, see [Circuit Breaker](../configuration/kubernetes-mode.md#circuit-breaker) for Kubernetes mode and [Circuit Breaker](../configuration/fault-quarantine.md#circuit-breaker) for a datastore.

   ```bash
   kubectl get nodes -o json | jq -r '.items[] | select((.metadata.annotations.quarantineHealthEvent // "[]") | . != "[]" and . != "") | .metadata.name'
   ```

8. List the NodeHealth objects. If the command lists objects from an earlier period in Kubernetes mode, delete them. Such an object can hold a fault that cleared while the install used a datastore. In Kubernetes mode, fault-quarantine quarantines the node for that fault, and node-drainer drains it.

   ```bash
   kubectl get nodehealths
   kubectl delete nodehealths --all
   ```

   If `kubectl` reports that the server has no resource type `nodehealths`, the CRD is not installed, and no object exists.

### Step 2: Enable Kubernetes Mode

1. Apply the NodeHealth CRD of the release that you deploy, as in [CRDs](../configuration/kubernetes-mode.md#crds).
2. Edit your values file. Set the values of [Enable Kubernetes Mode](../configuration/kubernetes-mode.md#enable-kubernetes-mode). Remove the other keys of `global.datastore`, such as `connection`.
3. Run `helm upgrade` with your values file. With `--reuse-values`, also set `fault-quarantine.circuitBreaker.maxCordonedPercentage`, for example to the default `10`. Helm can keep a `maxCordonedPercentage: 0` from the values of the release, which disables the standing limit.

   ```bash
   helm upgrade nvsentinel oci://ghcr.io/nvidia/nvsentinel --version "$NVSENTINEL_VERSION" --namespace nvsentinel -f values.yaml
   ```

4. Check that fault-quarantine, node-drainer and fault-remediation restarted in Kubernetes mode. Each command must show one line:

   ```bash
   kubectl -n nvsentinel logs deployment/fault-quarantine | grep 'Reconciling the nodes from their NodeHealth objects'
   kubectl -n nvsentinel logs deployment/node-drainer | grep 'Draining the nodes from their NodeHealth objects'
   kubectl -n nvsentinel logs deployment/fault-remediation | grep 'Running in Kubernetes mode'
   ```

5. Check that nvsentinel-ttl-controller is ready:

   ```bash
   kubectl -n nvsentinel rollout status deployment/nvsentinel-ttl-controller
   ```

6. Wait until the rollout of the platform-connectors DaemonSet completes. Until then, a platform-connectors pod that uses a datastore replies OK to a health event that it cannot store.

   ```bash
   kubectl -n nvsentinel rollout status daemonset/platform-connectors
   kubectl -n nvsentinel logs daemonset/platform-connectors | grep 'Initialized the Kubernetes store connector'
   ```

   If you set `platformConnector.deployment.enabled: true`, also wait for the deployment platform connector:

   ```bash
   kubectl -n nvsentinel rollout status deployment/platform-connector-deployment
   ```

7. Report the open faults again, as in [Report Lost Faults Again](#report-lost-faults-again). Kubernetes mode then also gets the faults from before the switch and the faults that the rollout lost.

8. After the switch, create each MaintenanceRequest with `isFatal: true`.

### Step 3: Release the Nodes That Stay Quarantined

When a node has no NodeHealth object, fault-quarantine does not release it. Thus, each node that was quarantined before the switch stays quarantined until you release it.

> **Warning:** Do not release a node with `True` condition `GpuDcgmUnresponsive`, `GpuDcgmConnectivityFailure`, `NVHVDcgmConnectivityFailure` or `NVHVGpuDcgmCollectionFailure`. For gpu-health-monitor, keep the node quarantined until it reboots. After the reboot, gpu-health-monitor reports the check again if it still fails. For nvhv-health-monitor, saved DCGM outages survive a reboot. Keep the node quarantined until the outage recovers or you verify node health.

1. List the nodes that are still quarantined, with the command of item 7 of [Step 1](#step-1-prepare-the-install).
2. For each node, make sure that the node is healthy. For the node conditions, see [Node Conditions](node-conditions.md).
3. Uncordon or untaint the node. fault-quarantine then removes its annotations from the Node, as for each cancel.

   ```bash
   kubectl uncordon gpu-node-17
   ```

   After a cancel, the taints and the labels of the rules of fault-quarantine stay on the Node. Remove them with `kubectl taint` and `kubectl label`.

4. Remove the annotation `latestFaultRemediationState` of fault-remediation from the Node:

   ```bash
   kubectl annotate node gpu-node-17 latestFaultRemediationState-
   ```

### After the Switch

The datastore workload is gone, but its PersistentVolumeClaims stay. If you do not need the history of health events, delete them. To list them, run `kubectl -n nvsentinel get pvc`.

## Switch Back to a Datastore

> **Warning:** Do not use `helm rollback` to leave Kubernetes mode. A rollback skips [Step 1](#step-1-prepare-the-install) and [Step 3](#step-3-release-the-nodes-that-stay-quarantined) of the switch, and it brings back the earlier datastore with its old health events.

1. Do [Step 1](#step-1-prepare-the-install) of the switch to Kubernetes mode, but keep the NodeHealth objects. Do not create a MaintenanceRequest until step 5 of this procedure ends.
2. Make sure that the datastore is empty. The consumers act on each health event that stays in the datastore. For a bundled datastore, delete its PersistentVolumeClaims from an earlier period.
3. Edit your values file. Set the values of your datastore, as in [MongoDB Store](../configuration/mongodb-store.md) or [PostgreSQL Store](../configuration/postgresql-store.md). Remove `global.datastore.kubernetes`. For the bundled MongoDB, remove all of `global.datastore`. The chart refuses a `global.datastore.kubernetes` key with no provider.
4. Set `NVSENTINEL_VERSION` to the chart version that you deploy. Do not use `--reuse-values`. With it, Helm keeps the keys of `global.datastore` from the release, also after `--set global.datastore=null`. With `--reset-then-reuse-values`, Helm keeps each key that you removed from the values file. Remove such a key with `--set`, such as `--set global.datastore=null`.

   Run `helm upgrade` with your values file:

   ```bash
   helm upgrade nvsentinel oci://ghcr.io/nvidia/nvsentinel --version "$NVSENTINEL_VERSION" --namespace nvsentinel -f values.yaml
   ```

5. Wait until the rollout of the platform-connectors DaemonSet completes. Make sure that the Deployment `nvsentinel-ttl-controller` does not exist, because only Kubernetes mode deploys it:

   ```bash
   kubectl -n nvsentinel rollout status daemonset/platform-connectors
   kubectl -n nvsentinel get deployment nvsentinel-ttl-controller
   # Expected: Error from server (NotFound): deployments.apps "nvsentinel-ttl-controller" not found
   ```

   If you set `platformConnector.deployment.enabled: true`, also wait for the deployment platform connector:

   ```bash
   kubectl -n nvsentinel rollout status deployment/platform-connector-deployment
   ```

   Then save the open faults of the NodeHealth objects, and delete the objects. A later switch to Kubernetes mode reads the objects, so they must go. The list also keeps the faults that a platform-connectors pod of Kubernetes mode wrote during the rollout. The command writes the list `nodehealth-faults-at-switch-back.txt` only after the listing and the parse succeed, and it deletes the objects only after that:

   ```bash
   (test ! -e nodehealth-faults-at-switch-back.txt || (echo 'The list nodehealth-faults-at-switch-back.txt exists. Nothing was saved or deleted.'; false)) &&
     kubectl get nodehealth -o json > nodehealth-at-switch-back.json &&
     jq -r '.items[] | .metadata.name as $node | .spec.checks[]? | . as $check | .devices[]? | .faults[]? | "\($node)\t\($check.agent)\t\($check.check)\t\(.errorCode // "-")"' nodehealth-at-switch-back.json > nodehealth-faults-at-switch-back.tmp &&
     mv nodehealth-faults-at-switch-back.tmp nodehealth-faults-at-switch-back.txt &&
     kubectl delete nodehealths --all
   ```

   If the command fails before the list exists, run it again. The command stops if the list exists, so it does not overwrite a saved list. If only the delete failed, run `kubectl delete nodehealths --all` again. If an earlier switch back saved the list, move the file away, and run the command again.

6. Restart each GPU monitor that runs on the cluster, as in step 1 of [Report Lost Faults Again](#report-lost-faults-again). If both gpu-health-monitor and nvhv-health-monitor with DCGM checks run, restart both before step 7.
7. The datastore does not get the other faults of the file again. This command lists them: the faults of the other monitors, `GpuDcgmUnresponsive`, `GpuDcgmConnectivityFailure`, and non-watch nvhv-health-monitor faults such as DCGM outages and XID errors. Run this command only after you restart each GPU monitor whose watch faults the command excludes. If a fault-quarantine rule matches a listed fault, taint its node. Follow step 4 of [Report Lost Faults Again](#report-lost-faults-again).

   ```bash
   awk -F'\t' '($2 != "gpu-health-monitor" && !($2 == "nvhv-health-monitor" && $3 ~ /^NVHVGpu.*Watch$/)) || $3 == "GpuDcgmUnresponsive" || $3 == "GpuDcgmConnectivityFailure"' nodehealth-faults-at-switch-back.txt
   ```

8. Do [Step 3](#step-3-release-the-nodes-that-stay-quarantined) of the switch to Kubernetes mode.

## Upgrade an Install in Kubernetes Mode

1. Apply the NodeHealth CRD of the target release, as in [CRDs](../configuration/kubernetes-mode.md#crds).
2. If you set `janitor.image.tag`, set it to the tag of the target release.
3. Run `helm upgrade`.

## Remove a Stale Fault

A fault is stale when no monitor can send the healthy event that clears it. These are the usual causes:

- Someone removed a monitor, a check or a policy of kubernetes-object-monitor.
- An upgrade changed the name of a check or an error code.
- A Slurm drain ended while slurm-drain-monitor restarted.
- An etcd restore opened again a fault that cleared after the backup.

If a rule matched a stale fault, the node stays quarantined. An uncordon ends the quarantine session, but the fault stays open. The alert of [Metrics and Alerts](../configuration/kubernetes-mode.md#metrics-and-alerts) finds each fault whose last write is more than one day old. Such a fault can be stale, or it can be a real fault that waits for a repair or for support.

> **Warning:** Remove a fault only if one of the causes above applies to it. fault-quarantine treats a removal as a clear, so it can release a node that still has a real fault.

> **Warning:** Do not delete the whole NodeHealth object to remove a fault. The delete also removes the records of fault-quarantine, node-drainer and fault-remediation.

1. Show the UID and the write number of the object, and the path and the write number of each fault:

   ```bash
   kubectl get nodehealth gpu-node-17 -o json | jq -r '"metadata.uid: \(.metadata.uid)", "spec.seq: \(.spec.seq)",
     (.spec.checks | to_entries[] | .key as $c | .value as $check
      | $check.devices | to_entries[] | .key as $d | .value as $device
      | $device.faults | to_entries[]
      | ["/spec/checks/\($c)/devices/\($d)/faults/\(.key)", "seq=\(.value.seq)", $check.agent, $check.check,
         (.value.errorCode // "-"), (($device.entities // []) | map(.type + "=" + .value) | join(",")),
         "faults=\($device.faults | length)", "devices=\($check.devices | length)"] | @tsv)'
   ```

2. Find the line of the stale fault, and select the path to remove. A device entry must have one fault or more, and a check entry must have one device entry or more.
   - If the line shows `faults=1`, remove the device entry. Its path is the path of the fault without the end `/faults/0`.
   - If the line also shows `devices=1`, remove the check entry, such as `/spec/checks/1`.
3. Remove the path with a JSON patch, as in the next example. In the first test, use the `metadata.uid` value of your listing. In the second test, use the `spec.seq` value of your listing. In the third test, use the `seq` value of the line, and its path with `/seq` at the end. For example, for the check entry `/spec/checks/1` of the line `/spec/checks/1/devices/0/faults/0`, test the path `/spec/checks/1/devices/0/faults/0/seq`.

```bash
kubectl patch nodehealth gpu-node-17 --type json \
  -p '[{"op":"test","path":"/metadata/uid","value":"5f0c9d2e-7a41-4b8e-9c3d-2e6f8a1b4c70"},{"op":"test","path":"/spec/seq","value":53},{"op":"test","path":"/spec/checks/0/devices/0/faults/1/seq","value":48},{"op":"remove","path":"/spec/checks/0/devices/0/faults/1"}]'
```

The first test fails if a new object replaced the object after your listing. The second test fails if platform-connectors wrote the object after your listing. The third test fails if the path names another fault. If a test fails, the patch changes nothing. Then start again at step 1.

Remove one path with each patch. A removal moves each later entry of the same list, so the paths of your listing can then be wrong. Before the next patch, start again at step 1.

fault-quarantine treats the removal as a clear. If no other fault holds the node, fault-quarantine releases the node.

## Delete an Object That Has No Node Owner

If a NodeHealth object has no Node as its owner, platform-connectors does not write the health events of its node. It logs `the NodeHealth object has no Node as its owner`. A delete of a Node that keeps its dependents, such as `kubectl delete node --cascade=orphan`, leaves such an object. The garbage collector never deletes it.

1. Check the owners of the object. The `OWNERS` column must not show `Node`.

   ```bash
   kubectl get nodehealth gpu-node-17 -o 'custom-columns=NAME:.metadata.name,OWNERS:.metadata.ownerReferences[*].kind'
   ```

2. Delete the object. The next health event that opens a fault of the node creates a new object.

   ```bash
   kubectl delete nodehealth gpu-node-17
   ```

3. Report the open faults of the node again, as in [Report Lost Faults Again](#report-lost-faults-again). platform-connectors did not write the health events of the node while the object had no Node owner.

## After an etcd Restore

A restore of etcd brings back older NodeHealth objects. It also opens again each fault that cleared after the backup, because no monitor sends the clear again.

1. If you restore etcd yourself, use the `--bump-revision` and `--mark-compacted` options of `etcdutl snapshot restore`, such as `--bump-revision 1000000000 --mark-compacted`. The value of `--bump-revision` must be larger than the number of writes to etcd after the backup.
2. If you restored etcd without these options, restart fault-quarantine, node-drainer, fault-remediation and nvsentinel-ttl-controller:

   ```bash
   kubectl -n nvsentinel rollout restart deployment/fault-quarantine deployment/node-drainer deployment/fault-remediation deployment/nvsentinel-ttl-controller
   ```

3. Report the faults that opened after the backup, as in [Report Lost Faults Again](#report-lost-faults-again). The restore removes these faults and their quarantines.
4. Find each fault that cleared after the backup, and remove it, as in [Remove a Stale Fault](#remove-a-stale-fault). A removal can release the node. So keep the stale faults of a node that has a lost fault from step 3, until the node reboots.

## Report Lost Faults Again

platform-connectors can lose a health event. For example, a platform-connectors pod that uses a datastore replies OK during the switch to Kubernetes mode. platform-connectors also drops a health event after its retries, for example for a full object or an object with no Node owner. An etcd restore removes the faults that opened after the backup. A monitor sends each fault one time, so it does not send a lost fault again.

1. Restart each running GPU monitor so that it reports each open GPU watch fault again. If both gpu-health-monitor and nvhv-health-monitor with DCGM checks run, restart both.

   If you run gpu-health-monitor, restart it:

   ```bash
   kubectl -n nvsentinel rollout restart daemonset/gpu-health-monitor-dcgm-4.x
   kubectl -n nvsentinel rollout status daemonset/gpu-health-monitor-dcgm-4.x
   ```

   For one node, delete only the gpu-health-monitor pod of that node:

   ```bash
   kubectl -n nvsentinel delete pod -l app.kubernetes.io/name=gpu-health-monitor --field-selector spec.nodeName=gpu-node-17
   ```

   If you run nvhv-health-monitor with DCGM checks, restart it:

   ```bash
   kubectl -n nvsentinel rollout restart daemonset/nvhv-health-monitor
   kubectl -n nvsentinel rollout status daemonset/nvhv-health-monitor
   ```

   For one node, delete only the nvhv-health-monitor pod of that node:

   ```bash
   kubectl -n nvsentinel delete pod -l app.kubernetes.io/name=nvhv-health-monitor --field-selector spec.nodeName=gpu-node-17
   ```

2. Find the faults that the monitors do not report again. gpu-health-monitor does not report `GpuDcgmUnresponsive` and `GpuDcgmConnectivityFailure` again. nvhv-health-monitor does not report saved `NVHVDcgmConnectivityFailure` and `NVHVGpuDcgmCollectionFailure` outages or `NVHVXIDError` faults again. syslog-health-monitor does not report its XID and SXID errors again. Other monitors also do not always report a fault again. platform-connectors sets a node condition for each fatal health event, also when it cannot write the NodeHealth object. The message of the condition names the error code of each fault of its check. These commands list each node, check and error code that a node condition shows and the NodeHealth object of the node does not keep. A dash is a fault with no error code:

   ```bash
   kubectl get nodes -o json > nodes.json &&
     kubectl get nodehealth -o json > nodehealths.json &&
     jq -r '.items[] | .metadata.name as $node | .status.conditions[]? | select(.status == "True" and ((.reason // "") | endswith("IsNotHealthy"))) | .type as $check | (.message // "") | split(";")[] | select(test("[^ ]")) | ([scan("ErrorCode:([^ ]+)")[]] | if length == 0 then ["-"] else . end)[] | "\($node)\t\($check)\t\(.)"' nodes.json > node-condition-faults.txt &&
     jq -r '.items[] | .metadata.name as $node | .spec.checks[]? | .check as $check | .devices[]? | .faults[]? | "\($node)\t\($check)\t\(.errorCode // "-")"' nodehealths.json > nodehealth-faults.txt &&
     sort -u -o node-condition-faults.txt node-condition-faults.txt &&
     sort -u -o nodehealth-faults.txt nodehealth-faults.txt &&
     comm -23 node-condition-faults.txt nodehealth-faults.txt &&
     echo "The comparison is complete"
   ```

   The last line must be `The comparison is complete`. If it is not, a command failed, and the list is not complete. Run the commands again.

   The list does not show a lost fault with the same check and error code as a kept fault, for example on another GPU. platform-connectors also cuts the message of a condition at `maxNodeConditionMessageLength`, 1024 characters by default. If a node has more than one fault of a check, compare the message of the condition with the faults of the object. List these faults as in step 1 of [Remove a Stale Fault](#remove-a-stale-fault). If you are not sure that the object keeps each fault, taint the node as in step 4.

3. After an etcd restore, the node conditions are also from the backup, so step 2 does not show the faults that opened after the backup. Find these faults in three other places:
   - gpu-health-monitor keeps its `GpuDcgmUnresponsive` and `GpuDcgmConnectivityFailure` faults in a file of its pod until the node reboots. This command lists each node, check and error code in these files, with the strategy of the error code. A line with `EXECUTE_REMEDIATION` is a fault that fault-quarantine acts on. A line with `STORE_ONLY` is a fault that NVSentinel only records. A node with no file has no such fault.

     ```bash
     for pod in $(kubectl -n nvsentinel get pods -l app.kubernetes.io/name=gpu-health-monitor -o name); do
       node=$(kubectl -n nvsentinel get "$pod" -o json | jq -r .spec.nodeName)
       if state=$(kubectl -n nvsentinel exec "$pod" -c gpu-health-monitor -- sh -c 'test ! -e /var/run/statefile.dcgm-state || cat /var/run/statefile.dcgm-state'); then
         echo "$state" | jq -r --arg node "$node" 'to_entries[]? | .key as $check | .value as $r | select($r.error_codes) | $r.error_codes[] as $code | "\($node)\t\($check)\t\($code)\t\($r.error_strategies[$code] // $r.strategy)"'
       else
         printf '%s\tREAD FAILED\n' "$node"
       fi
     done
     ```

     A line with `READ FAILED` is a node whose file the command cannot read. Examine such a node, or taint it as in step 4.

   - If you run nvhv-health-monitor with DCGM checks, it saves raised `EXECUTE_REMEDIATION` outages (`dcgmConnectivity` and `dcgmGpuCollection`) in `state.json`. The file lives under `stateHostPath` (`/var/lib/nvsentinel/nvhv-health-monitor` by default) and survives a node reboot. Check `nvhv_health_monitor_dcgm_active_faults` for `NVHVDcgmConnectivityFailure` or `NVHVGpuDcgmCollectionFailure`, or inspect `state.json` on the node.

   - Examine the kernel log of each node for XID and SXID errors after the time of the backup.

4. If a rule of fault-quarantine matches such a fault, taint its node until the node reboots. Use a taint key that NVSentinel does not use. NVSentinel removes only the taints that it adds, so this taint stays. A cordon is not enough. If fault-quarantine quarantines the node, it uncordons the node when its own faults clear.

   ```bash
   kubectl taint nodes gpu-node-17 lost-fault=true:NoSchedule
   ```

   For a saved nvhv-health-monitor DCGM outage, a reboot does not clear `state.json`. If the outage still fails after the reboot, nvhv-health-monitor keeps `nvhv_health_monitor_dcgm_active_faults` at `1` and does not report the outage again. Keep the taint until the outage recovers (`nvhv_health_monitor_dcgm_active_faults` returns to `0`) or you verify node health.

   After the reboot (and, for a saved nvhv-health-monitor DCGM outage, after recovery or health verification), remove the taint:

   ```bash
   kubectl taint nodes gpu-node-17 lost-fault=true:NoSchedule-
   ```

## Troubleshooting

| Symptom | Cause and action |
|---|---|
| A module logs `read the NodeHealth CRD nodehealths.healthevents.dgxc.nvidia.com` and `not found` | The CRD is not installed. Apply it, as in [CRDs](../configuration/kubernetes-mode.md#crds) |
| A module logs `read the NodeHealth CRD nodehealths.healthevents.dgxc.nvidia.com` and `forbidden` | The ClusterRole of the module has no rules of Kubernetes mode. Make sure that the release sets `global.datastore.provider: kubernetes` |
| A module logs `the installed NodeHealth CRD has no field` and `apply the CRDs of the chart` | The CRD is older than the module. Apply the CRD of the release, as in [CRDs](../configuration/kubernetes-mode.md#crds) |
| nvsentinel-ttl-controller restarts after `if kind is a CRD, it should be installed before calling Start` | The CRD is not installed. Apply it, as in [CRDs](../configuration/kubernetes-mode.md#crds) |
| nvsentinel-ttl-controller restarts after `flag provided but not defined: -mode` | `janitor.image.tag` names an image with no nvsentinel-ttl-controller mode. Use the tag of the chart release |
| nvsentinel-ttl-controller restarts after `the idle time of NodeHealth objects must be at least 1m0s` | Set `global.datastore.kubernetes.objectIdleTime` to `1m` or more |
| The ReplicaSet of nvsentinel-ttl-controller reports `FailedCreate` because of a quota | Set `janitor.resources` |
| nvsentinel-ttl-controller logs `The NodeHealth object stays, because this build cannot read all its fields` | nvsentinel-ttl-controller is older than the CRD. Upgrade it to the image of the chart release |
| platform-connectors logs `Max retries exceeded before the batch was written to NodeHealth objects` | The API server refused the writes for longer than the retry window, or a new fault found no room. The monitor does not send the faults again. Report them again, as in [Report Lost Faults Again](#report-lost-faults-again) |
| `platform_connector_nodehealth_rejected_faults_total` or `platform_connector_nodehealth_dropped_faults_total` increases | A NodeHealth object is full. Find the stale faults of the node, and remove them, as in [Remove a Stale Fault](#remove-a-stale-fault). Then report the faults that the full object dropped, as in [Report Lost Faults Again](#report-lost-faults-again) |
| platform-connectors logs `the NodeHealth object belongs to an earlier Node with the same name` | The garbage collector deletes the object of the earlier Node. Wait for the delete |
| platform-connectors logs `the NodeHealth object has no Node as its owner` | See [Delete an Object That Has No Node Owner](#delete-an-object-that-has-no-node-owner) |
| A node stays cordoned with the annotation `quarantineHealthEvent`, and the node has no NodeHealth object | fault-quarantine does not release a node with no object. Release the node, as in [Step 3](#step-3-release-the-nodes-that-stay-quarantined) |
| A MaintenanceRequest has no effect | The request sets `isFatal: false`. Delete the request. Then create it again with `isFatal: true` |
| fault-quarantine logs `Circuit breaker TRIPPED` with two quarantined nodes on up to 20 GPU nodes | The default standing limit is 2 nodes there. A reset alone trips the breaker again at the first release, because both nodes still count. Before the reset, uncordon the nodes whose faults cleared, as in [Uncordon Affected Nodes](circuit-breaker.md#6-uncordon-affected-nodes), or set a larger `maxCordonedPercentage`. Then reset the breaker, as in the [circuit breaker runbook](circuit-breaker.md) |
