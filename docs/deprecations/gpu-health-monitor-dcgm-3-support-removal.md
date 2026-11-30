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

A separate 3.x image and DaemonSet for an unsupported DCGM version cost build, test and publish time in each release. With one DCGM major version, new DCGM features need to support only DCGM 4.x.

## Impact

NVSentinel does not detect faults on nodes that have the label `nvsentinel.dgxc.nvidia.com/dcgm.version=3.x`. These nodes run no GPU Health Monitor pod, and nothing reports an error. The label decides this, not the DCGM version on the node. In `external-hostengine` and `embedded-mode`, you manage the label, and a node keeps the label `3.x` after a DCGM upgrade. Change the label to `4.x` on each of these nodes. The removal does not affect nodes with the label `4.x`.

## Required Action

Find the nodes that run DCGM 3.x:

```bash
kubectl get nodes -l nvsentinel.dgxc.nvidia.com/dcgm.version=3.x
```

Upgrade DCGM on these nodes to 4.x before you upgrade NVSentinel to the release that removes DCGM 3.x support. The steps depend on `global.dcgm.mode`.

### Operator Service Mode

In `operator-service` mode, the GPU Operator runs DCGM. Make the change in the GPU Operator, not in NVSentinel. Do one of these steps:

- Set the GPU Operator `dcgm.version` Helm value to a DCGM 4.x image.
- Upgrade to a GPU Operator release that includes DCGM 4.x.

Labeler reads the new DCGM pod image and changes the node label to `4.x`.

### External Hostengine Mode

In `external-hostengine` mode, you manage the hostengine.

1. Upgrade the hostengine on the node to DCGM 4.x.
2. Change the node label to `4.x`:

   ```bash
   kubectl label node <node-name> nvsentinel.dgxc.nvidia.com/dcgm.version=4.x --overwrite
   ```

The GPU Health Monitor image must match the major version of the hostengine. Change the label immediately after the hostengine upgrade.

### Embedded Mode

In `embedded-mode`, the GPU Health Monitor image contains DCGM. Change the node label to `4.x`. The GPU Health Monitor then runs its DCGM 4.x image on the node:

```bash
kubectl label node <node-name> nvsentinel.dgxc.nvidia.com/dcgm.version=4.x --overwrite
```

## Feedback

If you have concerns, give your feedback in [PR #2102](https://github.com/NVIDIA/NVSentinel/pull/2102).
