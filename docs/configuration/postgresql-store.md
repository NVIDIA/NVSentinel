# PostgreSQL Store Configuration

## Overview

NVSentinel can use PostgreSQL instead of MongoDB as the health-events datastore. With `postgresql.enabled: true`, the chart deploys an in-cluster Bitnami PostgreSQL instance.

For architecture, schema, TLS modes, and MongoDB migration, refer to [PostgreSQL Provider](../postgresql-provider.md).

To use an external or cloud-managed PostgreSQL server, set `postgresql.enabled: false` and set `global.datastore.connection` to the address of that server.

## Enable in-cluster PostgreSQL

```yaml
global:
  datastore:
    provider: "postgresql"
    connection:
      host: "nvsentinel-postgresql"
      port: 5432
      database: "nvsentinel"
      username: "postgres"
      sslmode: "verify-full"
      sslcert: "/etc/ssl/client-certs/tls.crt"
      sslkey: "/etc/ssl/client-certs/tls.key"
      sslrootcert: "/etc/ssl/client-certs/ca.crt"

  mongodbStore:
    enabled: false

postgresql:
  enabled: true
```

Full example: `distros/kubernetes/nvsentinel/values-postgresql.yaml`

```bash
helm upgrade --install nvsentinel {chart-path} \
  -f distros/kubernetes/nvsentinel/values-postgresql.yaml \
  --namespace nvsentinel \
  --create-namespace
```

## Configuration keys

| Area | Helm keys |
| ---- | --------- |
| Datastore provider | `global.datastore.*` |
| In-cluster PostgreSQL | `postgresql.*` |

Server TLS is under `postgresql.tls.*`, and `pg_hba` is under `postgresql.primary.*` (see the example values file). The modules create the schema when they start, so the example sets no init script.

### The `postgresql` subchart is upstream

All keys under `postgresql.`, except `postgresql.enabled`, belong to the vendored Bitnami PostgreSQL chart (chart 15.5.38, PostgreSQL 16.4.0), not to NVSentinel. For its full value reference, refer to the documentation of the upstream chart and to `distros/kubernetes/nvsentinel/charts/postgresql/values.yaml`. This page does not repeat that reference.

The NVSentinel example values file sets these keys:

| Key | Purpose |
|---|---|
| `postgresql.enabled` | Deploys the in-cluster instance. Set `false` for an external or cloud-managed server |
| `postgresql.auth.database` | The database that the modules connect to. Must match `global.datastore.connection.database` |
| `postgresql.auth.postgresPassword` | Password for the `postgres` user. Supply it through `auth.existingSecret`, not in values. Refer to [Secrets](#secrets) below |
| `postgresql.tls.*` | Server certificate, key and CA, and the Secret that holds them |
| `postgresql.primary.pgHbaConfiguration` | Client authentication rules. These rules enforce certificate authentication |

The upstream chart also offers other features, such as replication, backups, resource presets, `ldap`, `audit` and network policy. These features are available and unmodified. But NVSentinel does not test them, and the NVSentinel version does not pin your use of them.

### Pod priority

`global.priorityClassName` and `global.systemPriorityClassName` do not apply to the PostgreSQL pods. The subchart does not read the NVSentinel `global` values. Thus, if you set only those global values, the PostgreSQL StatefulSet has no `priorityClassName`.

Use the upstream key instead:

```yaml
postgresql:
  primary:
    priorityClassName: system-cluster-critical
  # readReplicas:
  #   priorityClassName: system-cluster-critical   # only with architecture: replication
```

The default `architecture` of the chart is `standalone`. Thus, `primary` is the only key that matters, unless you change to `replication`.

Give the datastore at least the priority of the modules that depend on it. A preempted datastore stops fault detection for the whole cluster. The health monitors continue to run at their own higher priority, but they cannot persist what they find.

For the settings that apply to the NVSentinel components, refer to [Pod Priority](./README.md#pod-priority).

### Secrets

Do not put a password in your values file. Create a Secret. Then set the chart to use it:

```yaml
postgresql:
  auth:
    existingSecret: "postgresql-credentials"
    secretKeys:
      adminPasswordKey: "postgres-password"
```

The example values file ships `postgresPassword: "changeme"`, so that a first install works. Replace it before any real deployment.

For the connection of the modules, set `global.datastore.credentialsFromSecret.name` to a Secret that defines `DATASTORE_PASSWORD`. Do not put the password in values. For the full credential model, refer to [External Datastore](../external-datastore.md).

## Certificates

Without `global.datastore.credentialsFromSecret`, the components log in to PostgreSQL with a client certificate. Two Secrets hold the certificates:

- The client Secret has the client certificate and key in `tls.crt` and `tls.key`, and the CA that verifies the server in `ca.crt`. Every component that uses the datastore mounts it.
- The server Secret of the in-cluster PostgreSQL, set in `postgresql.tls.certificatesSecret`, has the server certificate and key, and the CA that verifies the client certificates in `ca.crt`.

```yaml
global:
  datastore:
    auth:
      clientCertSecretName: "" # your client Secret
```

- Empty (default): the chart creates a CA, the server Secret `postgresql-server-cert` and the client Secret `postgresql-client-cert` with cert-manager. It creates them only when `global.clusterType` is `standalone` or `mgmt`.
- Set: you create the Secrets. The chart creates no cert-manager objects for PostgreSQL. Other NVSentinel components can still need cert-manager. MongoDB x509 authentication uses the same value for its client Secret.

The components and the in-cluster PostgreSQL copy the certificates when their pods start. A running pod does not see a change to a Secret. After you change a Secret, restart the pods that use it.

### Use your own certificates

The steps below are for a new install. If PostgreSQL already uses the cert-manager certificates, follow [Switch an existing install from cert-manager](#switch-an-existing-install-from-cert-manager) instead.

1. Create a client certificate. PostgreSQL compares its common name with the database user, so set the common name to `global.datastore.connection.username`.
2. For the in-cluster PostgreSQL, also create a server certificate. The components connect to `global.datastore.connection.host`, and with `sslmode: verify-full` they check that name, so the certificate must list it in its subject alternative names. The readiness probe of the in-cluster PostgreSQL connects with the server certificate as its client certificate, so the certificate must also allow client authentication: set no extended key usage, or both `serverAuth` and `clientAuth`. For the same reason, `ca.crt` of the server Secret must also hold the CA that signed the server certificate. For an external server, its owner provides the server certificate.
3. Check each certificate against the CA that verifies it, check the names, and check that each key belongs to its certificate:

   ```bash
   openssl verify -purpose sslclient -trusted ca.crt -untrusted client.crt client.crt
   openssl x509 -in client.crt -noout -subject
   openssl verify -purpose sslserver -trusted ca.crt -untrusted server.crt server.crt
   openssl verify -purpose sslclient -trusted ca.crt -untrusted server.crt server.crt
   openssl x509 -in server.crt -noout -ext subjectAltName
   for pair in client server; do
     echo "$pair: $(openssl x509 -in $pair.crt -noout -pubkey | openssl sha256) $(openssl pkey -in $pair.key -pubout | openssl sha256)"
   done
   ```

   `ca.crt` must hold the root CA, and any intermediate CAs. PostgreSQL does not accept an intermediate CA as the end of the chain. Each `openssl verify` must print `OK`. The subject must show the database user as `CN`, and the names must include the host. On each line of the loop, the two hashes must be the same.
4. Create the client Secret, and the server Secret for the in-cluster PostgreSQL, in the release namespace. Do not use the names `postgresql-client-cert` or `postgresql-server-cert`, because the cert-manager provider uses them:

   ```bash
   kubectl create secret generic postgresql-client-user-tls -n nvsentinel \
     --from-file=tls.crt=client.crt --from-file=tls.key=client.key --from-file=ca.crt=ca.crt
   kubectl create secret generic postgresql-server-user-tls -n nvsentinel \
     --from-file=tls.crt=server.crt --from-file=tls.key=server.key --from-file=ca.crt=ca.crt
   ```

5. Give the chart the Secret names. On a new install, also pass the values that you install with:

   ```bash
   helm upgrade --install nvsentinel <chart> -n nvsentinel --reset-then-reuse-values \
     --set global.datastore.auth.clientCertSecretName=postgresql-client-user-tls \
     --set postgresql.tls.certificatesSecret=postgresql-server-user-tls
   ```

   For an external server, leave out the last `--set`.

The chart refuses to render if the in-cluster PostgreSQL still names `postgresql-server-cert`. It cannot check the Secrets themselves. If a Secret is missing, the pods that mount it do not start.

### Renew the certificates

You renew the certificates yourself. Check each new certificate as in step 3 above. Then replace it in its Secret, for example:

```bash
kubectl create secret generic postgresql-client-user-tls -n nvsentinel \
  --from-file=tls.crt=client.crt --from-file=tls.key=client.key --from-file=ca.crt=ca.crt \
  --dry-run=client -o yaml | kubectl apply -f -
```

Then restart the pods that use the Secret:

- For the server Secret, restart the in-cluster PostgreSQL. The database is not available until its pod is ready again:

  ```bash
  kubectl rollout restart statefulset/nvsentinel-postgresql -n nvsentinel
  kubectl rollout status statefulset/nvsentinel-postgresql -n nvsentinel
  ```

- For the client Secret, restart every workload that mounts it. The loop skips DaemonSets with the `OnDelete` update strategy, so delete their pods yourself:

  ```bash
  for w in $(kubectl get deployments,daemonsets -n nvsentinel -o json | jq -r '.items[]
      | select(any(.spec.template.spec.volumes[]?; .secret.secretName == "postgresql-client-user-tls"))
      | select(.spec.updateStrategy.type != "OnDelete")
      | "\(.kind | ascii_downcase)/\(.metadata.name)"'); do
    kubectl rollout restart "$w" -n nvsentinel && kubectl rollout status "$w" -n nvsentinel --timeout=10m \
      || { echo "STOPPED: $w did not finish its rollout"; break; }
  done
  ```

  If the loop prints `STOPPED`, fix that workload and run the loop again before you continue.

If the new certificates have the same CA, the order does not matter.

If they have a different CA, keep both CAs trusted during the change, so that the server and the components always trust each other:

1. Put both the old and the new CA in `ca.crt` of the client Secret, and of the server Secret for the in-cluster PostgreSQL. For an external server, its owner makes it trust both CAs for client certificates. Keep the old certificates and keys. Restart PostgreSQL, then the components.
2. Put the new certificates and keys in the Secrets, and keep both CAs. Restart PostgreSQL, then the components.
3. Put only the new CA in `ca.crt`. If the new CA did not sign the server certificate, for example on an external server, also keep the CA that verifies the server certificate in `ca.crt` of the client Secret. Restart PostgreSQL, then the components.

### Switch an existing install from cert-manager

To switch from cert-manager, first move PostgreSQL and the components to Secrets that you own, with the certificates that they use now. Then change the certificates as in [Renew the certificates](#renew-the-certificates).

1. Copy the current certificates into Secrets that you own:

   ```bash
   for pair in postgresql-client-cert:postgresql-client-user-tls postgresql-server-cert:postgresql-server-user-tls; do
     src=${pair%%:*}; dst=${pair##*:}
     kubectl get secret $src -n nvsentinel -o json \
       | jq --arg n $dst '{apiVersion, kind, type, metadata: {name: $n}, data: (.data | {"tls.crt", "tls.key", "ca.crt"})}' \
       | kubectl create -n nvsentinel -f -
   done
   kubectl get secret postgresql-client-user-tls postgresql-server-user-tls -n nvsentinel
   ```

   Continue only when the last command lists both Secrets without an error.

2. Give the chart these Secrets, as in step 5 of [Use your own certificates](#use-your-own-certificates). PostgreSQL and the components restart, because they mount different Secrets. They still use the same certificates. Then list the pods that still mount the old Secrets:

   ```bash
   kubectl get pods -n nvsentinel -o json | jq -r '.items[]
     | select(.status.phase != "Failed" and .status.phase != "Succeeded")
     | select(.metadata.deletionTimestamp == null)
     | select(any(.spec.volumes[]?; .secret.secretName == "postgresql-client-cert" or .secret.secretName == "postgresql-server-cert"))
     | .metadata.name'
   ```

   Continue only when the list is empty. Delete any pod that remains, for example one of a DaemonSet with the `OnDelete` update strategy.
3. Replace the certificates with yours. If your CA is different, use the three steps for a different CA in [Renew the certificates](#renew-the-certificates).

cert-manager stops renewing the copied certificates after step 2, so finish the switch before they expire. After the switch, you can delete the old `postgresql-client-cert`, `postgresql-server-cert` and `postgresql-root-ca-secret` Secrets.

## Health event retention

[MongoDB health event expiry](mongodb-store.md#expiry-with-fault-quarantine) uses `collectionExpirySeconds`, which defaults to 30 days. PostgreSQL has no TTL, so by default the `health_events` table keeps every event for the life of the cluster. To delete events older than a retention, set `global.datastore.healthEventsCleanup.retention`:

```yaml
global:
  datastore:
    healthEventsCleanup:
      retention: "720h"     # 30 days, the MongoDB default
      # interval: "1h"      # how often a cleanup runs
      # batchSize: 10000    # expired events examined per transaction
      # maxBatches: 100     # batches per run
```

The chart passes these to the components as `DATASTORE_HEALTH_EVENTS_RETENTION`, `DATASTORE_HEALTH_EVENTS_CLEANUP_INTERVAL`, `DATASTORE_HEALTH_EVENTS_CLEANUP_BATCH_SIZE` and `DATASTORE_HEALTH_EVENTS_CLEANUP_MAX_BATCHES`. A component reads them when it starts.

- Retention is off by default. The value is a Go duration: `720h` is valid, `30d` is not. The minimum is `168h` (7 days), the window of health-events-analyzer's default `MultipleRemediations` rule, and the interval must be at least `1m`. An invalid value logs a warning and leaves retention off; it never stops a component.
- As with the MongoDB TTL, an event expires by the time it was stored. The cleanup keeps three kinds of expired events:
  - the event of a drain in progress (`healtheventstatus.userpodsevictionstatus.status` is `InProgress`). It stays until the drain ends, so a node-drainer restart can resume it;
  - the `UnQuarantined` and `Cancelled` events of a node whose kept drain started before them. node-drainer's cold start needs them to cancel that drain;
  - the `Quarantined` and `AlreadyQuarantined` events of a node whose quarantine has not ended (no later `UnQuarantined` or `Cancelled` event), while that node has any event newer than the retention. fault-remediation's pending remediations are such events. A quarantined node that is deleted gets no end event, so its events expire one retention after its last event.

  When the events of a quarantine session are gone, fault-quarantine reads the node's state label to tell whether the node was drained before it runs the post-remediation validation (see [Validation](validation.md)). Choose a retention longer than the longest window of your health-events-analyzer rules.
- The components that open the store run the cleanup: fault-quarantine, node-drainer, fault-remediation and health-events-analyzer. An advisory lock keeps it to one run at a time. Each batch examines the next `batchSize` expired events in insert order, kept or not, and deletes those that are not kept. A run examines at most `batchSize` × `maxBatches` events, and the next run continues where it stopped, so a large backlog, or many kept events, drains over several runs. A run that reaches the newest expired event starts the next one at the oldest again.
- The deletes are not kept in `datastore_changelog`, and they send no `NOTIFY`, so a batch does not flood the change stream watchers. No component acts on a delete, and the changelog has no cleanup yet ([#2170](https://github.com/NVIDIA/NVSentinel/issues/2170)).
- Each batch runs with a `lock_timeout` of 5 seconds and a `statement_timeout` of 60 seconds. A batch that waits on a row lock ends the run, and the next run tries again.
- The first run builds two indexes with `CREATE INDEX CONCURRENTLY`, so they do not block writes: `idx_health_events_quarantine_ends` and `idx_health_events_node_created`. They keep the check for open quarantines fast on a node with many events. The builds hold the setup lock, so a component that starts meanwhile waits for them before it sets the tables up; while a component is setting up, the builds wait for the next run. If a build fails, the next run drops the invalid index and builds it again.
- New events reuse the space of deleted ones, but the table file does not shrink. To return the space of a large backlog to the operating system, use `pg_repack`, or `VACUUM FULL health_events` in a maintenance window (it locks the table).

## Verify after install

```bash
kubectl get statefulset -n {namespace} -l app.kubernetes.io/name=postgresql
kubectl get pods -n {namespace} -l app.kubernetes.io/name=postgresql
```

The in-cluster service hostname is usually `{RELEASE_NAME}-postgresql`. For example, it is `nvsentinel-postgresql` when the release name is `nvsentinel`.

## Connections

PostgreSQL accepts a limited number of client connections. Its `max_connections` setting sets this limit. The in-cluster PostgreSQL keeps the PostgreSQL default of 100. If all connections are in use, PostgreSQL refuses a new connection with `sorry, too many clients already`.

Each node runs its own platform-connectors pod. The pod uses one connection while it writes health events. It closes the connection when it did not use the connection for `global.datastore.connMaxIdleTime`, 10 seconds by default. Thus the nodes that write in the same 10 seconds set the number of these connections, not the number of nodes.

A pod that writes after such a pause needs a new connection. If PostgreSQL refuses this connection, the pod retries the write until `platformConnector.postgresqlStore.retryWindow` has passed since the first attempt, 5 minutes by default. For the retries, refer to [Platform Connectors](platform-connectors.md#datastore-client-certificates).

The other components that use PostgreSQL also close a pooled connection after this idle time. Each of them uses up to 25 pooled connections while it works, and `DATASTORE_MAX_CONNECTIONS` sets this limit. fault-quarantine, node-drainer, fault-remediation and health-events-analyzer also keep one connection open for their change stream. Each replica of the deployment platform connector uses up to `platformConnector.deployment.datastore.maxPoolSize` connections.

If PostgreSQL refuses the connection of a platform-connectors pod when the pod starts, the pod tries again. The first pause is between 5 and 8 seconds. Each pause after it is about twice as long, and no pause is longer than 45 seconds. After 5 minutes, the pod exits, and Kubernetes restarts it. event-exporter and csp-health-monitor do the same. fault-quarantine, node-drainer, fault-remediation and health-events-analyzer exit at the first refusal, and Kubernetes restarts them.

Set `max_connections` above the sum of these numbers:

- The pooled connections and change stream connections of the components that you enable.
- The number of nodes that can write health events in the same 10 seconds.
- 10 or more for administration and for pods that restart.

For an external PostgreSQL, set `max_connections` on the server. PostgreSQL keeps `superuser_reserved_connections` for superusers. If NVSentinel connects as a user that is not a superuser, these connections are not available to it.

To raise the limit of the in-cluster PostgreSQL, set `max_connections` in `postgresql.primary.extendedConfiguration`. Also raise the memory of the PostgreSQL pod. The upstream chart gives the pod the `nano` resource preset, which has 150m of CPU and a memory limit of 192 MiB. With 100 connections open, PostgreSQL uses about 175 MiB of this limit. If many pods connect at the same time, PostgreSQL can reach the limit, and the kernel then stops a PostgreSQL process. PostgreSQL then restarts and closes all connections.

```yaml
postgresql:
  primary:
    extendedConfiguration: |
      max_connections = 300
    resources:
      requests:
        memory: 512Mi
      limits:
        memory: 1Gi
```

To change the idle time, set `global.datastore.connMaxIdleTime`, for example to `30s`. A longer time keeps more connections open between writes. The value `0s` keeps idle connections open, so then each platform-connectors pod holds one connection.
