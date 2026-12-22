# Runbook: MongoDB Connection Error

## Overview

NVSentinel uses MongoDB to persist health events for 30 days. Health monitors, such as syslog-health-monitor and gpu-health-monitor, create these health events. The fault-handling modules, such as fault-quarantine, node-drainer and fault-remediation, connect to MongoDB to process these events. Then they cordon, uncordon or remediate the node. When MongoDB pods crash or fail to start, all event processing in NVSentinel stops.

## Common Causes

These causes can make the MongoDB connection fail:

### 1. **TLS Certificates Not Installed or Expired**
   - Missing `mongo-root-ca-secret`, `mongo-ca-secret`, `mongo-server-cert-0`, `mongo-server-cert-1`, `mongo-server-cert-2` or `mongo-app-client-cert-secret` secrets
   - Expired certificates

### 2. **Initialization Job Not Completed**
   - `create-mongodb-database-<seconds>-<hash>` Job failed or is still in progress (`-l app.kubernetes.io/name=create-mongodb-database`)
   - The Job creates the required database, collections, and indexes
   - If the Job does not complete successfully, the MongoDB pod cannot initialize correctly

### 3. **Storage Class Is Missing**
   - PersistentVolumeClaims (PVCs) use a StorageClass to provision volumes dynamically. Without a valid StorageClass, PVCs cannot bind to storage. MongoDB pods cannot start without bound PVCs

### 4. **Open-File Limit Too Low**
   - The node gives containers a soft open-file limit below 64000, for example 1024
   - When the number of client connections grows with the cluster, mongod has no free file descriptors and crashes

### 5. **MongoDB Data Volume Is Full**
   - The data PVC is full, so mongod cannot write and exits
   - The chart default is an 8Gi volume. A long-running cluster can fill it with HealthEvents and the oplog

## Quick Diagnosis

Run these commands to identify the issue:

```bash
# 1. Check pod status
kubectl -n nvsentinel get pods -l app.kubernetes.io/name=mongodb

# Common statuses and their meanings:
# - Pending → Scheduling issue (resources, node selector, tolerations)
# - ImagePullBackOff → Can't pull the image
# - CrashLoopBackOff → Pod starts but crashes repeatedly
# - Error → Container exited with non-zero code
# - OOMKilled → Ran out of memory
# - Init:Error → Init container failed

# 2. Check pod events for errors
kubectl -n nvsentinel describe pod -l app.kubernetes.io/name=mongodb | grep -A 20 "Events:"

# 3. Check pod logs
kubectl -n nvsentinel logs -l app.kubernetes.io/name=mongodb --tail=100
# Look for these error patterns:
# - TLS/certificate errors: "certificate", "TLS handshake", "x509"
# - Authentication errors: "Authentication failed", "SCRAM", "auth"
# - Connection errors: "connection refused", "network error"
# - Initialization errors: "waiting for initialization", "replica set"
# - Storage errors: "WiredTiger", "disk space", "I/O error"
# - Memory errors: "out of memory", "OOM"
# - Open-file limit errors: "Too many open files", "Soft rlimits for open file descriptors too low"

# 4. Check PVC status
kubectl -n nvsentinel get pvc | grep mongodb
# STATUS should be "Bound" (not "Pending" or "Lost")

# 5. Check if initialization job completed
kubectl -n nvsentinel get jobs -l app.kubernetes.io/name=create-mongodb-database
kubectl -n nvsentinel get jobs -l app.kubernetes.io/name=create-mongodb-database -o yaml | grep -A 5 "status:"

# 6. Check certificates exist
kubectl -n nvsentinel get secrets | grep mongo
# Expected secrets:
# mongo-app-client-cert-secret (client authentication)
# mongo-root-ca-secret (root CA)
# mongo-server-cert-0, mongo-server-cert-1, mongo-server-cert-2 (server certs for each replica)
# mongo-ca-secret (CA secret)
# mongodb (MongoDB credentials)

# 7. Check StatefulSet status
kubectl -n nvsentinel get statefulset mongodb -o wide
# Expected output:
# mongodb   3/3     12d
# READY should show "3/3" meaning all 3 replicas are ready
# If it shows "2/3" or "0/3", some pods are not ready
```

## Detailed Troubleshooting

### Issue 1: Expired Certificates/Secrets

**Diagnosis:**
```bash
# Step 1: Check if secrets exist in nvsentinel namespace
kubectl -n nvsentinel get secret | grep mongo
# Expected secrets:
# - mongo-app-client-cert-secret (for application client authentication)
# - mongo-root-ca-secret (root certificate authority)
# - mongo-server-cert-0, mongo-server-cert-1, mongo-server-cert-2 (server certs for MongoDB replicas)
# - mongo-ca-secret (CA secret)
# - mongodb (MongoDB credentials)

# Step 2: Check Certificate resources
kubectl -n nvsentinel get certificates
# Expected certificates:
# - mongo-app-client-cert
# - mongo-root-ca
# - mongo-server-cert-0, mongo-server-cert-1, mongo-server-cert-2
# All should show READY=True

# Step 3: If certificates don't exist or show READY=False, check cert-manager webhook
kubectl -n cert-manager get secret cert-manager-webhook-ca -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -dates
# Expected output:
# The current date should be BETWEEN notBefore and notAfter
# If current date is AFTER notAfter, the cert is EXPIRED

# Step 4: Check certificate expiration dates (if secrets exist)
kubectl -n nvsentinel get secret mongo-app-client-cert-secret -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -dates
kubectl -n nvsentinel get secret mongo-server-cert-0 -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -dates

# Step 5: Check MongoDB logs for certificate errors
kubectl -n nvsentinel logs -l app.kubernetes.io/name=mongodb --tail=50 | grep -i "certificate\|tls\|ssl"
```

**Solution:**

**Scenario A: Mongo secrets do NOT exist (cert-manager webhook is the problem)**

If Step 1 showed no mongo secrets, or if Step 3 showed that cert-manager-webhook-ca is expired, do these steps:

```bash
# Step 1: Fix cert-manager
# Delete the expired webhook CA secret
kubectl -n cert-manager delete secret cert-manager-webhook-ca

# Step 2: Re-sync cert-manager application from ArgoCD
# This recreates cert-manager with a fresh webhook certificate

# Step 3: Delete the NVSentinel app from ArgoCD
# This cleans up all NVSentinel resources

# Step 4: Delete MongoDB PVCs to ensure fresh connection
kubectl -n nvsentinel delete pvc -l app.kubernetes.io/name=mongodb

# Step 5: Re-sync NVSentinel application from ArgoCD
# This reinstalls NVSentinel with fresh certificates
```

**Scenario B: Mongo secrets exist but are expired (cert-manager is healthy)**

If all of these conditions are true, do the steps in the code block below:

- Step 1 showed that the mongo secrets exist.
- Step 4 showed that they are expired.
- Step 3 showed that the cert-manager webhook is healthy.

```bash
# Step 1: Delete the expired mongo secrets
kubectl -n nvsentinel delete secret mongo-app-client-cert-secret mongo-root-ca-secret
kubectl -n nvsentinel delete secret mongo-server-cert-0 mongo-server-cert-1 mongo-server-cert-2

# Step 2: Cert-manager will automatically recreate them
# Verify secrets were recreated
kubectl -n nvsentinel get secret | grep mongo

# Step 3: Delete the NVSentinel app from ArgoCD
# This cleans up all NVSentinel resources

# Step 4: Delete MongoDB PVCs to ensure fresh connection
kubectl -n nvsentinel delete pvc -l app.kubernetes.io/name=mongodb

# Step 5: Re-sync NVSentinel application from ArgoCD
```

### Issue 2: Initialization Job Failed

```bash
# Check job status (name is create-mongodb-database-<seconds>-<hash>)
kubectl -n nvsentinel get job -l app.kubernetes.io/name=create-mongodb-database

# Check job logs
kubectl -n nvsentinel logs -l app.kubernetes.io/name=create-mongodb-database

# Check if job completed successfully
kubectl -n nvsentinel get job -l app.kubernetes.io/name=create-mongodb-database -o jsonpath='{.items[-1:].status.succeeded}'
# Should return "1" if successful

# If job failed, delete the job and mongodb stateful set
kubectl delete -n nvsentinel statefulset.apps/mongodb
kubectl delete -n nvsentinel job -l app.kubernetes.io/name=create-mongodb-database

# Re-sync the nvsentinel application. ArgoCD will recreate the job
```

### Issue 3: Storage Class Is Missing

```bash
# Check PVC status
kubectl -n nvsentinel get pvc | grep mongodb
# Status should be "Bound", not "Pending"

# Check PVC details and look for errors in Events section
kubectl -n nvsentinel describe pvc -l app.kubernetes.io/name=mongodb

# Look for these issues in the output:
# - Status: Should be "Bound" (not "Pending" or "Lost")
# - Events section: Check for errors like:
#   - "FailedBinding" - no PV available or StorageClass issue
#   - "ProvisioningFailed" - StorageClass provisioner error
# - StorageClass field shows which storage class the PVC is trying to use

# Check what storage class the PVC is requesting
kubectl -n nvsentinel get pvc -l app.kubernetes.io/name=mongodb -o jsonpath='{.items[*].spec.storageClassName}'

# Verify that storage class exists in the cluster
kubectl get storageclass
# If required storage class doesn't exists then upgrade the cluster with correctly configured storage class
```

### Issue 4: Open-File Limit Too Low

mongod uses one file descriptor for each client connection. Each platform-connectors pod has its own connection pool, so the number of connections grows with the number of nodes. If the node gives containers a low soft open-file limit, mongod uses all of its file descriptors and crashes. This usually occurs after the cluster grows, for example from 50 to 500 nodes.

**Symptoms:**

- MongoDB pods are in `CrashLoopBackOff`. mongod can exit with code 139.
- MongoDB does not become ready. With Bitnami, the `mongodb` StatefulSet shows fewer than 3 ready replicas, for example `0/3`. Because of the `OrderedReady` policy, the last replica can fail to start. With the Percona Operator, `kubectl -n nvsentinel get perconaservermongodb` does not show `ready`.
- fault-quarantine, node-drainer and fault-remediation crash with `ReplicaSetNoPrimary` or `connection refused`.

**Diagnosis:**

```bash
# Step 1: Look for open-file limit errors in the log of the crashed container
# Bitnami
kubectl -n nvsentinel logs mongodb-0 -c mongodb --previous | grep -i -E "too many open files|soft rlimits"
# Percona Operator
kubectl -n nvsentinel logs mongodb-rs0-0 -c mongod --previous | grep -i -E "too many open files|soft rlimits"
# "Soft rlimits for open file descriptors too low" shows the soft limit in "currentValue"

# Step 2: Check the exit code of the last crash
# Bitnami
kubectl -n nvsentinel get pod mongodb-0 -o jsonpath='{.status.containerStatuses[?(@.name=="mongodb")].lastState.terminated.exitCode}'
# Percona Operator
kubectl -n nvsentinel get pod mongodb-rs0-0 -o jsonpath='{.status.containerStatuses[?(@.name=="mongod")].lastState.terminated.exitCode}'

# Step 3: Find the nodes that run MongoDB
# Bitnami
kubectl -n nvsentinel get pods -l app.kubernetes.io/name=mongodb -o wide
# Percona Operator
kubectl -n nvsentinel get pods -l app.kubernetes.io/component=mongod -o wide

# Step 4: On each of those nodes, check the limit that the container runtime gives to containers
systemctl show containerd --property=LimitNOFILESoft --property=LimitNOFILE
# LimitNOFILESoft below 64000 (for example 1024) confirms this issue
```

If a MongoDB pod runs, you can also read the limit of mongod directly:

```bash
# Bitnami
kubectl -n nvsentinel exec mongodb-0 -c mongodb -- bash -c 'grep "Max open files" /proc/$(pgrep -x mongod)/limits'
# Percona Operator
kubectl -n nvsentinel exec mongodb-rs0-0 -c mongod -- bash -c 'grep "Max open files" /proc/$(pgrep -x mongod)/limits'
```

**Solution:**

```bash
# Step 1: On every node that can run MongoDB, raise the limit of the container runtime
sudo mkdir -p /etc/systemd/system/containerd.service.d
printf '[Service]\nLimitNOFILE=1048576\n' | sudo tee /etc/systemd/system/containerd.service.d/limit-nofile.conf
sudo systemctl daemon-reload
sudo systemctl restart containerd
# For nodes built with kubernetes-sigs/image-builder, also rebuild the image with
# containerd_enable_limit_no_file: true, so that new nodes get the limit

# Step 2: Delete the MongoDB pods, so that they are created again. The new limit applies only to pods that are
# created after the change. A container that restarts in an existing pod keeps the old limit.
# If all MongoDB pods are crashing, there is no primary to keep, so delete them all:
# Bitnami
kubectl -n nvsentinel delete pod -l app.kubernetes.io/name=mongodb
# Percona Operator
kubectl -n nvsentinel delete pod -l app.kubernetes.io/component=mongod

# If some MongoDB pods are still running, keep the majority of the replica set:
#   1. First delete the crashing pods, one at a time, lowest number first. With the OrderedReady policy
#      (the Bitnami default), the StatefulSet does not create a pod again while a pod with a lower number
#      is not ready. If you delete a running pod first, it does not come back, and the replica set can
#      lose its majority.
#   2. Then delete the running pods, one at a time, highest number first.
# For each pod, wait until its replacement exists and is ready before you do the next pod.
# The replacement can take a few seconds to appear, so wait for it to exist first (kubectl 1.31 or later).
# Example for one pod. Bitnami (pods mongodb-0, mongodb-1, mongodb-2):
kubectl -n nvsentinel delete pod mongodb-2
kubectl -n nvsentinel wait --for=create pod/mongodb-2 --timeout=10m
kubectl -n nvsentinel wait --for=condition=Ready pod/mongodb-2 --timeout=10m
# Percona Operator (pods mongodb-rs0-0, mongodb-rs0-1, mongodb-rs0-2):
kubectl -n nvsentinel delete pod mongodb-rs0-2
kubectl -n nvsentinel wait --for=create pod/mongodb-rs0-2 --timeout=10m
kubectl -n nvsentinel wait --for=condition=Ready pod/mongodb-rs0-2 --timeout=10m

# Step 3: Verify the limit on every replica
# Bitnami
for pod in $(kubectl -n nvsentinel get pods -l app.kubernetes.io/name=mongodb -o name); do
  echo "$pod"
  kubectl -n nvsentinel exec "$pod" -c mongodb -- bash -c 'grep "Max open files" /proc/$(pgrep -x mongod)/limits'
done
# Percona Operator
for pod in $(kubectl -n nvsentinel get pods -l app.kubernetes.io/component=mongod -o name); do
  echo "$pod"
  kubectl -n nvsentinel exec "$pod" -c mongod -- bash -c 'grep "Max open files" /proc/$(pgrep -x mongod)/limits'
done
# Each pod must print a line. The soft limit (first number) must be at least 64000.

# Step 4: Verify that MongoDB is ready
# Bitnami: READY must show 3/3
kubectl -n nvsentinel get statefulset mongodb
# Percona Operator: STATUS must show ready
kubectl -n nvsentinel get perconaservermongodb
```

If a MongoDB pod moves to a node that you did not change, it fails again. Change every node that can run MongoDB, or keep MongoDB on nodes that you changed. For Bitnami, refer to [Node Placement](../configuration/mongodb-store.md#node-placement). For the Percona Operator, refer to [Pod placement (Percona)](../configuration/mongodb-store.md#pod-placement-percona).

fault-quarantine, node-drainer and fault-remediation reconnect when the replica set has a primary. If MongoDB was down for a long time, refer to [Stale Events](stale-events.md).

To find this problem before mongod fails, monitor the connection capacity of mongod. Refer to [Open-file limit](../configuration/mongodb-store.md#open-file-limit-node-prerequisite).

### Issue 5: MongoDB Data Volume Is Full

When the data volume fills up, mongod cannot write to its data files or its log file and exits. The replica set loses its primary. fault-quarantine, node-drainer and fault-remediation cannot reach the datastore, so NVSentinel stops quarantining and remediating until the volume is fixed. This usually occurs on a long-running cluster that keeps the 8Gi default volume.

**Symptoms:**

- MongoDB pods are in `CrashLoopBackOff`. With the Percona Operator, `kubectl -n nvsentinel get perconaservermongodb` does not show `ready`.
- The log of the crashed container shows `No space left on device` or `Writing to log file failed, aborting application`.
- fault-quarantine, node-drainer and fault-remediation crash with `ReplicaSetNoPrimary` or `connection refused`.

**Diagnosis:**

```bash
# Step 1: Look for disk errors in the log of the crashed container
# Bitnami
kubectl -n nvsentinel logs mongodb-0 -c mongodb --previous | grep -i -E "no space left|writing to log file failed"
# Percona Operator
kubectl -n nvsentinel logs mongodb-rs0-0 -c mongod --previous | grep -i -E "no space left|writing to log file failed"

# Step 2: Check the size of the volumes
kubectl -n nvsentinel get pvc | grep mongodb

# Step 3: If a MongoDB pod still runs, check how full its volume is. Use% at 100% confirms this issue
# Bitnami
kubectl -n nvsentinel exec mongodb-0 -c mongodb -- df -h /bitnami/mongodb
# Percona Operator
kubectl -n nvsentinel exec mongodb-rs0-0 -c mongod -- df -h /data/db

# Step 4: Check that the storage class allows volume expansion. The EXPANSION column must show true
kubectl get storageclass -o custom-columns=NAME:.metadata.name,EXPANSION:.allowVolumeExpansion
kubectl -n nvsentinel get pvc -l app.kubernetes.io/name=mongodb -o jsonpath='{.items[*].spec.storageClassName}'
```

If the storage class does not allow expansion, you cannot grow the existing volumes in place. Set `allowVolumeExpansion: true` on the storage class if your storage provider supports it. Otherwise, refer to [Volume size](../configuration/mongodb-store.md#volume-size) and restore the data to larger volumes.

**Solution:**

Set the new size in the Helm values and let the operator apply it. Do not edit the PerconaServerMongoDB resource or the PVCs by hand. The next sync puts the old size back, and the operator stops reconciling with `requested storage is less than actual storage`. Size the volume as described in [PVC and oplog](../configuration/mongodb-store.md#pvc-and-oplog). Never choose a size smaller than the current one.

For the Percona Operator:

```yaml
mongodb-store:
  psmdb-db:
    storageScaling:
      enableVolumeScaling: true
    replsets:
      rs0:
        volumeSpec:
          pvc:
            resources:
              requests:
                storage: "32Gi"
```

```bash
# Step 1: Apply the values with your normal Helm upgrade or Argo CD sync.
# Without storageScaling.enableVolumeScaling, a changed size does not grow an existing PVC.

# Step 2: Watch the PVCs grow. The CAPACITY column shows the new size on every PVC.
# If a PVC keeps its old size, stop the watch and go to Step 3 to check its FileSystemResizePending condition
kubectl -n nvsentinel get pvc -w | grep mongodb

# Step 3: Check that the filesystem of each member grew. A PVC can show the new size before the
# filesystem does. A FileSystemResizePending condition means that the pod must restart to finish
kubectl -n nvsentinel get pvc mongod-data-mongodb-rs0-0 -o jsonpath='{.status.conditions}'
kubectl -n nvsentinel exec mongodb-rs0-0 -c mongod -- df -h /data/db
# If a filesystem did not grow, restart the pods as described in "Restarting the pods" below

# Step 4: Watch the replica set recover. STATUS must show ready
kubectl -n nvsentinel get perconaservermongodb
kubectl -n nvsentinel get pods -l app.kubernetes.io/component=mongod
```

For Bitnami:

```bash
# Step 1: Grow the data PVC of every member. Name the PVCs, one per member: a label selector also
# matches the mongodb-mongodump PVC when backups are enabled. The loop stops at the first error.
# The size must not be smaller than the current size
for i in 0 1 2; do
  kubectl -n nvsentinel patch pvc "datadir-mongodb-$i" -p '{"spec":{"resources":{"requests":{"storage":"32Gi"}}}}' || break
done

# Step 2: Check that every PVC accepted the new size. REQUEST must show 32Gi on every PVC.
# If a patch failed, fix the cause and run Step 1 again. Do not continue until every PVC shows the new size
kubectl -n nvsentinel get pvc datadir-mongodb-0 datadir-mongodb-1 datadir-mongodb-2 \
  -o custom-columns=NAME:.metadata.name,REQUEST:.spec.resources.requests.storage,CAPACITY:.status.capacity.storage

# Step 3: If Argo CD syncs nvsentinel automatically, turn off automated sync (or use the Argo CD UI).
# With self-heal, Argo CD creates the StatefulSet again from the old values within seconds, and the next
# sync fails with the same volumeClaimTemplates error. If a parent application manages this Application,
# turn off automated sync on the parent as well, so that it does not turn it on again
kubectl -n argocd patch application <application> --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}'

# Step 4: Set the same size in the Helm values: mongodb-store.mongodb.persistence.size: "32Gi".
# The StatefulSet does not allow changes to its volume claim templates. Delete the StatefulSet
# but keep its pods and PVCs, then apply the values with your normal Helm upgrade or Argo CD sync
kubectl -n nvsentinel delete statefulset mongodb --cascade=orphan

# Step 5: Verify that every pod is ready. Then turn automated sync on again with your previous settings,
# for example: kubectl -n argocd patch application <application> --type merge \
#   -p '{"spec":{"syncPolicy":{"automated":{"selfHeal":true}}}}'
kubectl -n nvsentinel get statefulset mongodb

# Step 6: Check that the filesystem of each member grew. The pods kept running, so a pod can still
# have the old filesystem size. A FileSystemResizePending condition means that the pod must restart
kubectl -n nvsentinel get pvc datadir-mongodb-0 -o jsonpath='{.status.conditions}'
kubectl -n nvsentinel exec mongodb-0 -c mongodb -- df -h /bitnami/mongodb
# If a filesystem did not grow, restart the pods as described in "Restarting the pods" below
```

**Connecting to a running member:**

The steps below use `mongosh`. The helper script in [Datastore Connection](datastore-connection.md) is not enough here. It connects only to `mongodb-0`, and its application certificate has `readWrite` access only to the NVSentinel database, so `rs.status()` and the oplog checks fail with `Unauthorized`. Instead, run `mongosh` inside a member that is running, as a user that can read the replica set status:

```bash
# Bitnami: the root user. The chart creates no read-only user that can read the replica set status
# (the metrics exporter also uses root). The password stays inside the pod. Use any member that is running
kubectl -n nvsentinel exec -it mongodb-1 -c mongodb -- bash -c 'mongosh "mongodb://localhost:27017/admin?directConnection=true" --tls --tlsCAFile /certs/mongodb-ca-cert --tlsCertificateKeyFile /certs/mongodb.pem --tlsAllowInvalidHostnames -u "$MONGODB_ROOT_USER" -p "$MONGODB_ROOT_PASSWORD" --authenticationDatabase admin'

# Percona Operator: the read-only clusterMonitor user that the operator creates. The operator mounts its
# credentials in the pod, so they stay inside the pod. Use any member that is running
kubectl -n nvsentinel exec -it mongodb-rs0-1 -c mongod -- bash -c 'cat /etc/mongodb-ssl/tls.crt /etc/mongodb-ssl/tls.key > /tmp/client.pem && mongosh "mongodb://localhost:27017/admin?directConnection=true" --tls --tlsCAFile /etc/mongodb-ssl/ca.crt --tlsCertificateKeyFile /tmp/client.pem --tlsAllowInvalidHostnames -u "$(cat /etc/users-secret/MONGODB_CLUSTER_MONITOR_USER)" -p "$(cat /etc/users-secret/MONGODB_CLUSTER_MONITOR_PASSWORD)" --authenticationDatabase admin'
```

The server certificate is issued for the DNS name of the pod, not for `localhost`, so `--tlsAllowInvalidHostnames` is needed. The certificate is still checked against the CA. Both users can run every `mongosh` check in this section. The Bitnami root user can also change data, so use it only to read.

**Restarting the pods:**

Restart the MongoDB pods one at a time, in the same order as in [Issue 4](#issue-4-open-file-limit-too-low), so that the replica set keeps a majority:

1. First restart the pods that are crashing, one at a time, lowest number first. Both Bitnami and the Percona Operator use the OrderedReady policy, so the StatefulSet does not create a pod again while a pod with a lower number is not ready. If you delete a healthy `mongodb-2` while `mongodb-0` is still crashing, `mongodb-2` does not come back, and the replica set can lose its primary.
2. Before you restart a healthy pod, check in `mongosh` that one member is `PRIMARY` and the other members are `SECONDARY`. A pod that shows `Ready` can still be rejoining the replica set.
3. Then restart the healthy pods, one at a time, highest number first.

Example for one pod. Bitnami (for the Percona Operator, use `mongodb-rs0-*`):

```bash
kubectl -n nvsentinel delete pod mongodb-2
kubectl -n nvsentinel wait --for=create pod/mongodb-2 --timeout=10m
kubectl -n nvsentinel wait --for=condition=Ready pod/mongodb-2 --timeout=10m
# In mongosh, connected to another member as described in "Connecting to a running member":
#   rs.status().members.map(m => m.name + " " + m.stateStr)
# Continue with the next pod only when one member shows PRIMARY and the others show SECONDARY
```

**Recovering the replica set:**

After the volumes grow, the crashed members restart, rejoin the replica set and elect a primary. No manual step is usually needed. Check that every MongoDB pod is `Running` and ready, and that the Percona resource shows `ready` or the Bitnami StatefulSet shows `3/3`.

A member can be in `RECOVERING` while it starts, finishes a rollback or catches up, so do not resync it at once. A resync is only for a member that cannot catch up from the oplog. The lag alone does not show this: it can stay flat while the member applies writes as fast as the primary receives them, and for a member that cannot sync it can show a meaningless value, such as a negative number. Run `rs.status()` and `rs.printSecondaryReplicationInfo()` in `mongosh` (refer to "Connecting to a running member" above), and search the log of the member:

```bash
kubectl -n nvsentinel logs mongodb-rs0-2 -c mongod | grep -i "too stale"
# For Bitnami: kubectl -n nvsentinel logs mongodb-2 -c mongodb | grep -i "too stale"
```

Resync a member only when its log shows that it cannot sync from any member: `Too stale to catch up. Entering maintenance mode.` Such a member stays in `RECOVERING` and its pod is not ready. A message about one sync source, such as `We are too stale to use candidate as a sync source`, is not enough, because the member can still sync from another member. If the evidence is not clear, keep the PVC and investigate further. Resync it only while the other members are healthy and one of them is the primary. A resync copies all data from the primary and leaves the replica set with less redundancy until it finishes. Delete its PVC and pod, so that it does an initial sync from the primary:

```bash
# Example for the Percona Operator member mongodb-rs0-2. For Bitnami, use mongodb-2 and its datadir PVC
kubectl -n nvsentinel delete pvc mongod-data-mongodb-rs0-2 --wait=false
kubectl -n nvsentinel delete pod mongodb-rs0-2
```

**Check the init Job and the TTL index:**

A failed `create-mongodb-database` Job does not run again by itself. If the Job failed while the volume was full, delete only the Job and apply the chart again. Do not delete the StatefulSet. That step in [Issue 2](#issue-2-initialization-job-failed) restarts the MongoDB pods that you just recovered.

```bash
kubectl -n nvsentinel get job -l app.kubernetes.io/name=create-mongodb-database
kubectl -n nvsentinel delete job -l app.kubernetes.io/name=create-mongodb-database
# Re-sync the nvsentinel application with Argo CD, or run a Helm upgrade. The Job is created again
```

Then connect with `mongosh` as described in "Connecting to a running member" and check that the TTL index exists:

```javascript
db.HealthEvents.getIndexes()
// An index on createdAt must show expireAfterSeconds.
// With fault-quarantine enabled, the value is four times collectionExpirySeconds.
```

**Preventing a repeat:**

Find what uses the space, then lower the retention or grow the volume. Run this in `mongosh`:

```javascript
db.stats()
db.HealthEvents.stats()                              // storageSize shows what HealthEvents uses
db.getSiblingDB("local").oplog.rs.stats()            // the oplog size is also part of the volume
```

- If HealthEvents holds most of the space, lower `collectionExpirySeconds`. Refer to [HealthEvents TTL](../configuration/mongodb-store.md#healthevents-ttl).
- If the oplog holds most of the space, or the volume is too small for both, refer to [Oplog size](../configuration/mongodb-store.md#oplog-size) and [PVC and oplog](../configuration/mongodb-store.md#pvc-and-oplog). Raise the volume size before you raise `oplogSizeMB`.
