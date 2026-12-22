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
kubectl -n nvsentinel exec -it "$POD" -c mongodb -- bash -c 'mongosh "mongodb://localhost:27017/admin?directConnection=true" --tls --tlsCAFile /certs/mongodb-ca-cert --tlsCertificateKeyFile /certs/mongodb.pem --tlsAllowInvalidHostnames -u "$MONGODB_ROOT_USER" -p "$MONGODB_ROOT_PASSWORD" --authenticationDatabase admin'
```

The Bitnami chart creates no read-only user that can read the replica set status. Its metrics exporter also uses `root`. The root user can also change data, so use it only to read, or create the read-only user described below.

**Percona Operator:**

```bash
POD=$(kubectl -n nvsentinel get pods -l app.kubernetes.io/component=mongod \
  -o jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | awk '$2 == "True" {print $1; exit}')
kubectl -n nvsentinel exec -it "$POD" -c mongod -- bash -c 'cat /etc/mongodb-ssl/tls.crt /etc/mongodb-ssl/tls.key > /tmp/client.pem && mongosh "mongodb://localhost:27017/admin?directConnection=true" --tls --tlsCAFile /etc/mongodb-ssl/ca.crt --tlsCertificateKeyFile /tmp/client.pem --tlsAllowInvalidHostnames -u "$(cat /etc/users-secret/MONGODB_CLUSTER_MONITOR_USER)" -p "$(cat /etc/users-secret/MONGODB_CLUSTER_MONITOR_PASSWORD)" --authenticationDatabase admin'
```

This uses the read-only `clusterMonitor` user that the operator creates. The operator mounts its credentials in the pod.

The server certificate is issued for the DNS name of the pod, not for `localhost`, so `--tlsAllowInvalidHostnames` is needed. The certificate is still checked against the CA.

**Optional: a read-only user for Bitnami**

To avoid `root`, create a read-only user once, before you need it. The user can read the replica set status, the oplog statistics and the NVSentinel database, but cannot change data. It is stored in the database, so create it again if you install with new volumes.

```bash
# 1. Store a password for the user
kubectl -n nvsentinel create secret generic mongodb-monitor --from-literal=password="$(openssl rand -hex 24)"

# 2. Create the user as root. The replica set URI sends the command to the primary.
#    If your cluster domain is not cluster.local, change it in the URI
kubectl -n nvsentinel get secret mongodb-monitor -o jsonpath='{.data.password}' | base64 -d | \
  kubectl -n nvsentinel exec -i "$POD" -c mongodb -- bash -c 'IFS= read -r PW; mongosh "mongodb://mongodb-headless.nvsentinel.svc.cluster.local:27017/admin?replicaSet=rs0" --quiet --tls --tlsCAFile /certs/mongodb-ca-cert --tlsCertificateKeyFile /certs/mongodb.pem -u "$MONGODB_ROOT_USER" -p "$MONGODB_ROOT_PASSWORD" --authenticationDatabase admin --eval "db.createUser({user: \"nvsentinel-monitor\", pwd: \"$PW\", roles: [{role: \"clusterMonitor\", db: \"admin\"}, {role: \"read\", db: \"HealthEventsDatabase\"}]})"'

# 3. Connect as that user. mongosh asks for the password, which this command prints:
#    kubectl -n nvsentinel get secret mongodb-monitor -o jsonpath='{.data.password}' | base64 -d; echo
kubectl -n nvsentinel exec -it "$POD" -c mongodb -- mongosh "mongodb://localhost:27017/admin?directConnection=true" --tls --tlsCAFile /certs/mongodb-ca-cert --tlsCertificateKeyFile /certs/mongodb.pem --tlsAllowInvalidHostnames -u nvsentinel-monitor --authenticationDatabase admin
```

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
