# GPU Health Monitor: DCGM 3.x Support Removal

The GPU Health Monitor supports DCGM 4.x only. DCGM 3.x support is removed.

| Field | Value |
|---|---|
| Status | Removed |
| Component | GPU Health Monitor |
| Removal | 30 November 2026 |
| Removal PR | [PR #2102](https://github.com/NVIDIA/NVSentinel/pull/2102) |

## Reason

DCGM 3.x is end-of-life. The [DCGM product lifecycle](https://github.com/NVIDIA/DCGM/blob/master/docs/support_EOL.md) supports each minor release for one year. After that, the release becomes a legacy release, and DCGM creates no more patch releases for it. DCGM 3.3.9 and all earlier releases are legacy releases. The last update to the 3.3.x branch was about two years ago. The branch gets no security fixes, and it does not support newer GPU platforms.

## Impact

NVSentinel does not detect faults on nodes that have the label `nvsentinel.dgxc.nvidia.com/dcgm.version=3.x`. These nodes run no GPU Health Monitor pod, and nothing reports an error. The label decides this, not the DCGM version on the node. In `external-hostengine` and `embedded-mode`, you manage the label, and a node keeps the label `3.x` after a DCGM upgrade. Change the label to `4.x` on each of these nodes. The removal does not affect nodes with the label `4.x`.

## Required Action

Find the nodes that run DCGM 3.x:

```bash
kubectl get nodes -l nvsentinel.dgxc.nvidia.com/dcgm.version=3.x
```

Before you upgrade NVSentinel to the release that removes DCGM 3.x support, do the steps for your `global.dcgm.mode`.

### Operator Service Mode

In `operator-service` mode, the GPU Operator runs DCGM. Make the change in the GPU Operator, not in NVSentinel. Follow [GPU Driver and GPU Operator Upgrades](../runbooks/driver-upgrades.md) during the change. Otherwise, NVSentinel can quarantine nodes while the DCGM pods restart. Record which nodes already have `k8saas.nvidia.com/ManagedByNVSentinel=false` before you start, and keep that label on those nodes afterward. Do one of these steps:

- Set the GPU Operator `dcgm.version` Helm value to a DCGM 4.x image.
- Upgrade to a GPU Operator release that includes DCGM 4.x.

Labeler reads the new DCGM pod image and changes the node label to `4.x`.

### External Hostengine Mode

In `external-hostengine` mode, you manage the hostengine. Remove the `3.x` label before you upgrade the hostengine. Otherwise, the DCGM 3.x GPU Health Monitor pod fails to connect to the upgraded hostengine. Under the default `fault-quarantine` rules, that fatal health event quarantines the node. Replace `my-node` with the name of your node in the steps below.

1. Remove the `nvsentinel.dgxc.nvidia.com/dcgm.version` label from the node to stop the DCGM 3.x GPU Health Monitor pod:

   ```bash
   kubectl label node my-node nvsentinel.dgxc.nvidia.com/dcgm.version-
   ```

2. Confirm that no GPU Health Monitor pod runs on the node:

   ```bash
   kubectl get pods -A -l app.kubernetes.io/name=gpu-health-monitor --field-selector spec.nodeName=my-node
   ```

3. Upgrade the hostengine on the node to DCGM 4.x.
4. Label the node `4.x` so NVSentinel schedules the DCGM 4.x GPU Health Monitor pod:

   ```bash
   kubectl label node my-node nvsentinel.dgxc.nvidia.com/dcgm.version=4.x --overwrite
   ```

### Embedded Mode

In `embedded-mode`, the GPU Health Monitor image contains DCGM. Change the node label to `4.x`. The GPU Health Monitor then runs its DCGM 4.x image on the node:

```bash
kubectl label node <node-name> nvsentinel.dgxc.nvidia.com/dcgm.version=4.x --overwrite
```
