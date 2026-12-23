# Runbook: Connecting to the Datastore

## Overview

This runbook tells you how to connect to the NVSentinel MongoDB datastore. Then you can query health events and troubleshoot data-related issues.

**Prerequisites:**

- `kubectl` access to the cluster
- `mongosh` (MongoDB Shell) installed locally
- Access to the `nvsentinel` namespace

## Procedure

### 1. Verify MongoDB is Running

Check the MongoDB pods:

```bash
kubectl get pods -n nvsentinel -l app.kubernetes.io/name=mongodb
```

All pods must be in the `Running` state. The default deployment has 3 replicas: `mongodb-0`, `mongodb-1`, `mongodb-2`.

### 2. Connect Using the Helper Script

Use the provided script to connect:

```bash
cd scripts
./mongodb-shell.sh
```

The script automatically does these steps:

- Selects a MongoDB member that is ready, for both Bitnami (`mongodb-*`) and the Percona Operator (`mongodb-rs0-*`)
- Starts port forwarding to MongoDB
- Extracts client certificates from Kubernetes secrets
- Connects with TLS authentication
- Stops the port forwarding and deletes the extracted certificates on exit

To connect to a specific member, set `POD_NAME`, for example `POD_NAME=mongodb-1 ./mongodb-shell.sh`. To use another namespace, set `NAMESPACE`.

The script connects with the application certificate. That identity has `readWrite` access only to the NVSentinel database. For replica set checks, refer to the next section.

### 3. Connect for Replica Set Checks

`rs.status()`, `rs.printSecondaryReplicationInfo()` and the oplog statistics fail with `Unauthorized` for the application certificate. For these checks, run `mongosh` inside a member that is ready, as a user that can read the replica set status. The credentials stay inside the pod.

**Bitnami:**

```bash
POD=$(kubectl -n nvsentinel get pods -l app.kubernetes.io/name=mongodb,app.kubernetes.io/component=mongodb \
  -o jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | awk '$2 == "True" {print $1; exit}')
# With TLS (the default)
kubectl -n nvsentinel exec -it "$POD" -c mongodb -- bash -c 'mongosh "mongodb://localhost:27017/admin?directConnection=true" --tls --tlsCAFile /certs/mongodb-ca-cert --tlsCertificateKeyFile /certs/mongodb.pem --tlsAllowInvalidHostnames -u "$MONGODB_ROOT_USER" -p "$MONGODB_ROOT_PASSWORD" --authenticationDatabase admin'
# With mongodb.tls.enabled: false. The pod has no /certs mount
kubectl -n nvsentinel exec -it "$POD" -c mongodb -- bash -c 'mongosh "mongodb://localhost:27017/admin?directConnection=true" -u "$MONGODB_ROOT_USER" -p "$MONGODB_ROOT_PASSWORD" --authenticationDatabase admin'
```

The Bitnami chart creates no read-only user that can read the replica set status. Its metrics exporter also uses `root`. The root user can also change data, so use it only to read.

**Percona Operator:**

```bash
POD=$(kubectl -n nvsentinel get pods -l app.kubernetes.io/component=mongod \
  -o jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | awk '$2 == "True" {print $1; exit}')
kubectl -n nvsentinel exec -it "$POD" -c mongod -- bash -c 'umask 077; PEM=$(mktemp); trap "rm -f $PEM" EXIT; cat /etc/mongodb-ssl/tls.crt /etc/mongodb-ssl/tls.key > "$PEM" && mongosh "mongodb://localhost:27017/admin?directConnection=true" --tls --tlsCAFile /etc/mongodb-ssl/ca.crt --tlsCertificateKeyFile "$PEM" --tlsAllowInvalidHostnames -u "$(cat /etc/users-secret/MONGODB_CLUSTER_MONITOR_USER)" -p "$(cat /etc/users-secret/MONGODB_CLUSTER_MONITOR_PASSWORD)" --authenticationDatabase admin'
```

This uses the read-only `clusterMonitor` user that the operator creates. The operator mounts its credentials in the pod. `mongosh` needs the certificate and key in one file, so the command writes them to a private temporary file and removes it when `mongosh` exits.

The server certificate is issued for the DNS name of the pod, not for `localhost`, so `--tlsAllowInvalidHostnames` is needed. The certificate is still checked against the CA.

### 4. Query Health Events

After you connect, you can query the datastore. The helper script selects `HealthEventsDatabase`. The sessions in section 3 start in `admin`, so run `use HealthEventsDatabase` first:

**Count total health events:**

```javascript
db.HealthEvents.countDocuments()
```

**Find unhealthy events:**

```javascript
db.HealthEvents.find({"healthevent.ishealthy": false}).limit(10).pretty()
```

**Find events for a specific node:**

```javascript
db.HealthEvents.find({"healthevent.nodename": "{NODE_NAME}"}).pretty()
```

**Find fatal events:**

```javascript
db.HealthEvents.find({"healthevent.isfatal": true}).limit(10).pretty()
```
