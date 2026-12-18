# Lifecycle Manager Configuration

## Overview

lifecycle-manager hosts the controllers that manage the transitions of a node into and out of service. It runs two independent controllers, and each controller has its own feature gate:

- **ValidationRequest controller** — runs validation tests against a node, and keeps the node gated until the tests pass. It is enabled by default.
- **MaintenanceRequest controller** — prepares a node for upcoming maintenance. It releases the node after the deletion of the request. It is disabled by default.

The two controllers are independent at runtime. You can enable one without the other.

## Module Enable/Disable

```yaml
global:
  lifecycleManager:
    enabled: true
```

## Logging

This value sets the verbosity level of the lifecycle-manager logs.

```yaml
lifecycle-manager:
  logLevel: info  # Options: debug, info, warn, error
```

---

## Webhook Certificate

lifecycle-manager runs admission webhooks for `ValidationRequest` and `MaintenanceRequest`. The API server calls them over HTTPS, so lifecycle-manager needs a TLS certificate. The API server verifies that certificate with the CA bundle in each webhook configuration. If it cannot verify the certificate, it rejects every create and update of a `ValidationRequest` or `MaintenanceRequest`.

```yaml
lifecycle-manager:
  webhook:
    certProvider: cert-manager # or openshift-service-ca, user-supplied
    userSuppliedCert:
      secretName: ""
      caCert: ""
```

- `cert-manager` (default): cert-manager issues the certificate and injects the CA bundle.
- `openshift-service-ca`: the OpenShift service CA issues the certificate and injects the CA bundle.
- `user-supplied`: you create the certificate and give the chart its CA. The chart creates no cert-manager objects for lifecycle-manager, so lifecycle-manager does not need cert-manager. Other NVSentinel components can still need it.

When `metrics.tls.enabled` is `true`, the metrics server also serves HTTPS. With `cert-manager`, it gets its own certificate. With the other providers, it uses the webhook certificate.

### Use your own webhook certificate

The steps below are for a new install, or for a release where lifecycle-manager is off. If lifecycle-manager already runs with another provider, follow [Switch an existing install to user-supplied](#switch-an-existing-install-to-user-supplied) instead. That procedure keeps requests from being rejected during the change, and it fills the Secret with the current certificate first.

1. Create a certificate for the webhook service. The API server connects to lifecycle-manager at `<service>.<namespace>.svc`, so the certificate must list that name in its subject alternative names. With the default service name `lifecycle-manager` and the release namespace `nvsentinel`, use these names:
   - `lifecycle-manager.nvsentinel.svc` (required)
   - `lifecycle-manager` and `lifecycle-manager.nvsentinel` (optional, the short forms that the cert-manager certificate also contains)
2. Put the certificate and its key in a Secret in the release namespace. Do not use the name `lifecycle-manager-webhook-cert`, because cert-manager and the OpenShift service CA use it:

   ```bash
   kubectl create secret tls lifecycle-manager-webhook-user-tls -n nvsentinel --cert=tls.crt --key=tls.key
   ```

3. Give the chart the Secret name and the PEM certificate of the CA:

   ```bash
   helm upgrade --install nvsentinel <chart> -n nvsentinel --reset-then-reuse-values \
     --set global.lifecycleManager.enabled=true \
     --set lifecycle-manager.webhook.certProvider=user-supplied \
     --set lifecycle-manager.webhook.userSuppliedCert.secretName=lifecycle-manager-webhook-user-tls \
     --set-file lifecycle-manager.webhook.userSuppliedCert.caCert=ca.crt
   ```

The API server uses `caCert` to verify the webhooks, so it must hold the CA that signed the certificate in the Secret. It can hold more than one CA certificate, but never a private key. The chart fails to render if the Secret name or the CA is missing, or if `caCert` contains a private key.

#### Renew the certificate

You renew the certificate yourself. lifecycle-manager loads a new certificate and key from the Secret without a restart. Each pod logs `Updated current TLS certificate` when it loads them, which can take a minute or two after the Secret changes.

Before you put a new certificate in the Secret, check it against the CA certificates that `caCert` holds when the change is done (`ca.crt` below), and check its names. `-untrusted tls.crt` uses the intermediate CAs in `tls.crt`, as the API server does:

```bash
openssl verify -partial_chain -purpose sslserver -trusted ca.crt -untrusted tls.crt tls.crt
openssl x509 -in tls.crt -noout -ext subjectAltName
```

The first command must print `tls.crt: OK`. The second must list `lifecycle-manager.nvsentinel.svc`. Once the pods load a certificate that fails these checks, the API server rejects every `ValidationRequest` and `MaintenanceRequest`.

If the new certificate has the same CA, replace the certificate and key in the Secret. Nothing else changes.

If the new certificate has a different CA, keep both CAs trusted during the change. Each `helm upgrade` below changes only `caCert`. Keep the other values of the release, either with `--reset-then-reuse-values` as shown, or by passing the same values files and `--set` flags as before. Without them, the upgrade resets `certProvider` to `cert-manager`. `--reset-then-reuse-values` also takes the defaults of a newer chart, which `--reuse-values` does not.

1. Run `helm upgrade` with both the old and the new CA in `caCert`:

   ```bash
   { cat old-ca.crt; echo; cat new-ca.crt; } > both-ca.crt
   helm upgrade nvsentinel <chart> -n nvsentinel --reset-then-reuse-values \
     --set-file lifecycle-manager.webhook.userSuppliedCert.caCert=both-ca.crt
   ```

   Wait at least one minute before the next step. Each API server takes a few seconds to load the new webhook configurations.

2. Replace the certificate and key in the Secret with the ones that the new CA signed:

   ```bash
   kubectl create secret tls lifecycle-manager-webhook-user-tls -n nvsentinel --cert=tls.crt --key=tls.key \
     --dry-run=client -o yaml | kubectl apply -f -
   ```

3. Restart lifecycle-manager, so that every pod loads the new certificate, and wait for the rollout:

   ```bash
   kubectl rollout restart deployment/lifecycle-manager -n nvsentinel
   kubectl rollout status deployment/lifecycle-manager -n nvsentinel
   ```

4. Check that every pod serves the new certificate. A finished rollout does not show this: a new pod can start with an old copy of the Secret. The loop below prints the fingerprint that each pod serves, and then the fingerprint of the new certificate:

   ```bash
   for pod in $(kubectl get pods -n nvsentinel -l app.kubernetes.io/name=lifecycle-manager --field-selector=status.phase=Running -o name); do
     kubectl port-forward -n nvsentinel --address 127.0.0.1 "$pod" :9443 > pf.log 2>&1 & pf=$!
     sleep 3
     port=$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) .*/\1/p' pf.log)
     if [ -z "$port" ]; then echo "$pod: port-forward failed"; cat pf.log; kill "$pf" 2>/dev/null; break; fi
     echo "$pod $(openssl s_client -connect "127.0.0.1:$port" </dev/null 2>/dev/null | openssl x509 -noout -fingerprint -sha256)"
     kill "$pf"; wait "$pf" 2>/dev/null
   done
   openssl x509 -in tls.crt -noout -fingerprint -sha256
   ```

   Continue only when every pod shows the fingerprint of `tls.crt`. If a pod still shows the old fingerprint after a few minutes, run the `kubectl rollout restart` from step 3 again and check again. The restart starts a new pod before it stops the old one, so the webhook stays available. Right after a restart, the list can still contain an old pod that is stopping. If the loop fails for a pod that no longer exists, run it again.

5. Run `helm upgrade` with only the new CA in `caCert`:

   ```bash
   helm upgrade nvsentinel <chart> -n nvsentinel --reset-then-reuse-values \
     --set-file lifecycle-manager.webhook.userSuppliedCert.caCert=new-ca.crt
   ```

From step 2 on, do not roll back the release to a revision whose `caCert` does not hold the new CA. A rollback does not change the Secret, so lifecycle-manager keeps serving the new certificate, and the API server rejects every `ValidationRequest` and `MaintenanceRequest`.

#### Switch an existing install to user-supplied

To switch from `cert-manager` or `openshift-service-ca` without rejected requests, first move lifecycle-manager to a Secret that you own, with the certificate that it serves now. Then change the certificate as in [Renew the certificate](#renew-the-certificate). This way, lifecycle-manager never serves a certificate that the webhooks do not trust yet, even if an upgrade fails halfway.

1. Save the CA that the webhooks trust now:

   ```bash
   kubectl get validatingwebhookconfiguration lifecycle-manager-validating-webhook \
     -o jsonpath='{.webhooks[0].clientConfig.caBundle}' | base64 -d > old-ca.crt
   ```

2. Copy the current certificate into a Secret that you own:

   ```bash
   kubectl create secret tls lifecycle-manager-webhook-user-tls -n nvsentinel \
     --cert=<(kubectl get secret lifecycle-manager-webhook-cert -n nvsentinel -o jsonpath='{.data.tls\.crt}' | base64 -d) \
     --key=<(kubectl get secret lifecycle-manager-webhook-cert -n nvsentinel -o jsonpath='{.data.tls\.key}' | base64 -d)
   ```

3. Switch to `user-supplied` with that Secret. Put the old CA and your new CA in `caCert`:

   ```bash
   { cat old-ca.crt; echo; cat new-ca.crt; } > both-ca.crt
   helm upgrade nvsentinel <chart> -n nvsentinel --reset-then-reuse-values \
     --set lifecycle-manager.webhook.certProvider=user-supplied \
     --set lifecycle-manager.webhook.userSuppliedCert.secretName=lifecycle-manager-webhook-user-tls \
     --set-file lifecycle-manager.webhook.userSuppliedCert.caCert=both-ca.crt
   kubectl rollout status deployment/lifecycle-manager -n nvsentinel
   ```

   The lifecycle-manager pods restart, because they mount a different Secret. They still serve the old certificate, which the old CA trusts.

   On a release that uses server-side apply, such as one first installed with Helm 4, this upgrade fails with a conflict on the `caBundle` field. cert-manager or the OpenShift service CA still owns that field. Run the upgrade again with `--force-conflicts` to let Helm take ownership. The flag applies to every object in the upgrade, so use it only for this upgrade. Do not use it on a release that uses client-side apply, such as one first installed with Helm 3. Helm 4 rejects the flag there, and the upgrade succeeds without it.

4. Wait at least one minute, so that every API server trusts both CAs. Then check your certificate, replace the certificate in the Secret with yours, restart lifecycle-manager, check that every pod serves it, and remove the old CA from `caCert`. These are the certificate check and steps 2 to 5 of [Renew the certificate](#renew-the-certificate).

cert-manager and the OpenShift service CA stop renewing the copied certificate after step 3, so finish the switch before it expires. After the switch, you can delete the old `lifecycle-manager-webhook-cert` Secret.

---

## MaintenanceRequest Controller

A `MaintenanceRequest` is a cluster-scoped resource that carries a health event. When you create one, the controller publishes that health event into the NVSentinel pipeline, and NVSentinel prepares the node. When you delete one, the controller publishes the matching clearing event, and NVSentinel releases the node. **Presence means active, absence means cleared.** The deletion of the resource is the instruction, not only a cleanup.

### Enabling

```yaml
lifecycle-manager:
  controllers:
    maintenanceRequest:
      enabled: true
```

The controller is disabled by default.

This setting does more than enable the reconciler. It also:

- registers the mutating and validating webhooks for `MaintenanceRequest`
- grants RBAC for the resource, its status and its finalizers
- mounts the platform-connector socket into the pod
- projects a ServiceAccount token into the pod, if authentication is enabled
- adds this ServiceAccount to the cross-node allowlist of platform-connector

While the gate is off, the validating webhook rejects any `MaintenanceRequest` at admission. As a result, you cannot create a request that the controller then ignores silently.

> **Operational note:** the allowlist is in the ConfigMap of platform-connector. The chart writes the checksum of that ConfigMap on the DaemonSet pod template. As a result, when you enable this controller, platform-connector gets a rolling update on every node. The same is true when you enable any cross-node publisher, not only this one. Schedule this change deliberately.

By default, the controller publishes through the socket. With `lifecycle-manager.publishTo: deployment`, it publishes to the [deployment platform connector](./platform-connectors.md#deployment-platform-connector) instead. The chart then sets the `HEALTH_PUBLISH_*` environment variables on the pod. The controller presents the same projected token as on the socket path. The socket mount stays in the pod, but the controller does not use it.

### Authentication

This part is the easiest to miss. A `MaintenanceRequest` can name **any** node, but lifecycle-manager is a Deployment that runs on one node. Also, platform-connector pins a publisher to its own node, unless the publisher is on the cross-node allowlist and presents a valid token. For this reason, both of these items are necessary:

- the pod gets a projected ServiceAccount token, minted for `global.platformConnectorAuth.audience`, and the process gets the token through `--platform-connector-token-path`
- the umbrella chart adds `system:serviceaccount:<namespace>:lifecycle-manager` to `AuthCrossNodeServiceAccounts`

The chart derives both items from the feature gate above, so you do not configure anything more. Do **not** add lifecycle-manager to `global.platformConnectorAuth.crossNodeServiceAccounts` manually. That list is for publishers that this chart does not ship. A manual entry with the wrong namespace renders without errors, but then platform-connector rejects every event at runtime.

With `global.platformConnectorAuth.enabled: false`, the chart projects no token and adds no allowlist entry. This matches the unauthenticated behaviour of every other publisher.

For the full node-binding model, see [Authentication](./authentication.md). If platform-connector rejects events, watch the `platform_connector_auth_violations_total` metric.

### Quarantine Rule

The publication of the health event is only half of the result. If no fault-quarantine ruleset matches the health event, fault-quarantine does not cordon the node. The bundled `MaintenanceRequest ruleset` in the fault-quarantine chart matches on the `maintenanceRequestName` metadata key. The mutating webhook puts this key on every health event that this controller publishes. If you remove or narrow that ruleset, the API server still accepts MaintenanceRequests, but they have no effect. The resource exists and its condition reports success, but fault-quarantine never cordons the node.

The controller also lists `maintenanceRequestName` in the `keepMetadata` metadata key of the health event. Thus, [Kubernetes mode](../kubernetes-mode.md#metadata-keys) keeps the key with the fault, and the bundled ruleset still matches.

### Example

```yaml
apiVersion: nvsentinel.dgxc.nvidia.com/v1
kind: MaintenanceRequest
metadata:
  name: csp-maintenance-ip-10-0-31-7
spec:
  healthEvent:
    version: 1
    agent: csp-maintenance-integration
    componentClass: Node
    checkName: ScheduledHostMaintenance
    nodeName: ip-10-0-31-7
    isHealthy: false
    isFatal: false
    recommendedAction: RESTART_VM
    message: "Host maintenance scheduled by the cloud provider"
```

The webhook changes `agent` to `lifecycle-manager` before it stores the object. It keeps `csp-maintenance-integration` in `healthEvent.metadata.maintenanceRequestRequesterAgent`.

In Kubernetes mode, set `isFatal: true`. A request with `false` has no effect in that mode.

### Validation Rules

The validating webhook rejects a request that:

- omits `spec.healthEvent` or `spec.healthEvent.nodeName`
- sets `isHealthy: true`, because an MR describes the start of work, not a recovery
- leaves `version` at zero
- names a node that does not exist
- sets `startTime` in the past
- names a node that already has an open MR
- changes any stored field of `healthEvent` after creation

If `id` and `generatedTimestamp` are absent, the mutating webhook sets them. It sets the publishing agent to `lifecycle-manager`, and it keeps the supplied agent in `maintenanceRequestRequesterAgent`. It always sets the `maintenanceRequestName` metadata key.

### Status and Deletion

When platform-connector accepts the opening event, the controller sets a `HealthEventEmitted` condition. It also adds a finalizer to the resource. On deletion, the controller publishes the clearing event and releases its leases. It removes the finalizer only after these steps. As a result, if the clearing publish fails, the object stays in `Terminating`, and the controller retries. The controller does not lose the clearing event, and the node does not stay cordoned indefinitely.

The controller uses two Lease objects in the lifecycle-manager namespace:

- **Claim** (`mr-claim.<node-name>`): the MR takes it before the opening event and holds it until deletion, so a node has at most one open MR. If a second MR for the node passes the webhook, the controller sets `HealthEventEmitted=False` with reason `Rejected`. It does not retry this MR. If the node name is too long for a Lease name, the controller replaces the end of the name with a short hash.
- **Janitor node lock** (`<node-name>`): the lock that janitor operations, such as RebootNode, share. The MR holds it only while it publishes the opening event, so the event does not start maintenance while a janitor operation runs. If another holder has the lock, the controller sets reason `Blocked` and retries every 30 seconds. The MR releases the lock immediately after it publishes, so the janitor operation that its event starts can take the lock.

If the controller can never deliver the clearing event, the resource stays in `Terminating`. As a last resort, remove the finalizer manually. But then the node stays cordoned until an operator clears it.
