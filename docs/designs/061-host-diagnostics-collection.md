# ADR-061: Fault Management — Host Diagnostics as an Independent Log Collector

Status: Proposed for upstream review (tracking issue #1955). Maintainer acceptance is pending; no implementation lands before it.

## Context

When fault-remediation handles an event with a supported action on a node that node-drainer has already drained, it starts a log-collector Job on it (`docs/log-collection.md`). The remediation waits for that Job: `runLogCollectorAndRemediate` requeues the event until the Job completes, fails, or reaches `logCollector.timeout` (default 10 minutes), and only then creates the remediation CR (`fault-remediation/pkg/reconciler/reconciler.go`, `fault-remediation/pkg/remediation/remediation.go`). Every second the Job runs therefore delays the remediation.

`log-collector/entrypoint.sh` runs a fixed sequence under `set -e`:

1. `nvidia-bug-report`, from the GCP COS path or from the GPU Operator driver pod;
2. a SOS report, only inside the GCP and AWS detection branches;
3. optionally, GPU Operator must-gather (cluster-scoped, off by default);
4. one upload step for everything at the end.

This has four consequences:

- **The steps depend on each other.** If step 1 fails, for example on a node without a GPU Operator driver pod, the script exits and nothing else is collected.
- **On-prem nodes get no host report.** The host report is the first artifact OS support teams ask for. SUSE support works from `supportconfig` archives, which are not in the current artifact set.
- **A timeout loses everything.** Artifacts are uploaded only at the end, so a slow step loses the artifacts that already finished.
- **The Job can outlive the wait.** After `logCollector.timeout`, fault-remediation proceeds to remediation. The Job has no `activeDeadlineSeconds` and is not deleted, so it keeps running while the node is rebooted or replaced.

Log collection is also listed in [ADR-070](070-vendor-neutral-core.md) as vendor code inside a core component. The fault-remediation row of its component classification moves the log-collector Job template and its GPU Operator settings to a plugin ([#2421](https://github.com/NVIDIA/NVSentinel/issues/2421)). A host report is not vendor-specific, so it should not depend on the NVIDIA step that runs before it.

Options considered:

1. Distro-specific branches (`if SUSE then supportconfig`), next to the cloud branches.
2. One more fixed step after `nvidia-bug-report`, with tool auto-detection and a runtime profile. This was the first revision of this ADR.
3. An ordered list of independent collectors. The host report is one collector in the core, and vendors contribute their own collectors.
4. A free-form "run this command and collect this glob" hook.

## Decision

The log collector runs an ordered list of **independent collectors**, each with its own deadline. A collector failing, timing out, or being skipped never stops the others. Each collector's artifacts are uploaded as soon as it finishes. Host diagnostics is a **vendor-neutral core collector** (`host-report`). It runs the host's own `supportconfig` or `sos`, has a `minimal` (default) and a `full` profile, and is off by default. `nvidia-bug-report` and GPU Operator must-gather become NVIDIA collectors that move to the NVIDIA plugin under ADR-070. The GCP and AWS SOS collection keep their flags and behaviour as collectors of their own.

## Implementation

### Collector runner (`log-collector/entrypoint.sh`)

- **Collector contract.** A collector is a function or script that writes only to its own artifact directory. It ends in one of four ways:
  - `ok`: exit 0.
  - `skipped`: exit 0 with a `SKIP:<reason>` line, for example "disabled" or "neither supportconfig nor sos is installed on the host".
  - `failed`: any other exit code.
  - `timeout`: killed at its deadline.
- **Isolation.** Each collector runs in its own process under `timeout --kill-after`. For a local collector, `timeout` signals the collector's whole process group, so children such as `supportconfig` workers do not outlive the deadline. `set -e` applies inside a collector, never across collectors.
- **Remote work.** A collector that starts work in another container is not covered by that process group. The `nvidia-bug-report` collector in the driver pod is one: it runs the report through `kubectl exec`, and `timeout` stops only the local `kubectl` client. Such a collector must bound the remote command itself, as `timeout --kill-after=10 <seconds> <command>` inside the remote shell. The seconds are the Job's `activeDeadlineSeconds`, which fault-remediation also passes to the Job as an environment variable, so the remote process stops no later than the Job. If the remote container has no `timeout` binary, which can happen in a minimal driver image (the SUSE precompiled driver image already lacks `tar`, see [#2681](https://github.com/NVIDIA/NVSentinel/issues/2681)), the remote process can outlive the deadline. The effect is bounded: it uses driver-container CPU and disk and can write a late report. It does not delay the Job or the remediation, which stay within `logCollector.timeout`.
- **Deadlines.**
  - **The Job is bounded by the platform.** Fault-remediation sets `activeDeadlineSeconds` on the Job it creates, from `logCollector.timeout`, and a short `terminationGracePeriodSeconds` (10 s). The runner keeps no clock of its own.
  - **Deadline value.** `activeDeadlineSeconds` is `logCollector.timeout` minus the grace period minus a 30 s margin. Kubernetes counts it from the Job's `status.startTime`, which is about 1 s after the `creationTimestamp` that fault-remediation's wait uses, and the final `Failed` condition appears only after the pod ends, so the margin makes the Job end before the wait does. We measured both effects (see Prototype validation).
  - **No retries.** The Job template sets `backoffLimit: 0`. Without it Kubernetes starts up to 6 pods after a failed one, and each would run every collector again, including a heavy host report. A failed collector is recorded in the manifest and the Job exits non-zero once.
  - **Per-collector deadlines apply to the new collectors only.** `host-report` has its own deadline (`logCollector.hostDiagnostics.timeout`). `nvidia-bug-report` and GPU Operator must-gather keep today's behaviour: no deadline of their own, bounded by `logCollector.timeout`, which the documentation already tells users to raise when must-gather is on.
  - **Collectors are on or off.** The runner does not skip or shorten a collector because of time. If the Job deadline arrives, the Job is stopped and the collectors that already finished have already uploaded.
- **Incremental upload.** After each collector, the runner uploads that collector's artifacts.
- **Manifest.** After each collector, the runner updates a `collectors.json` manifest in the same file-server directory: name, status, seconds, reason, and artifact names. Someone who opens the directory sees what is missing and why.
- **Exit status.** The Job exits non-zero if any enabled collector failed or timed out, after all collectors ran. Skipped collectors do not count. The existing `success`/`failure` metrics keep their meaning; a failure no longer means "nothing was collected".
- **Order.** The list order is the run order; it does not create a dependency. The default is `nvidia-bug-report, gpu-operator-must-gather, gcp-sos, aws-sos, host-report`, so the short vendor reports are on the file server before the longer host report starts.

### Host-report collector (core)

- **Tool.** It runs the host's own binaries through the existing privileged `/host` mount. NVSentinel ships no diagnostic tool, image, or sidecar.
  - `tool: auto` picks `supportconfig`, then `sos`. If neither is installed, the collector is skipped with that reason.
  - `supportconfig`
    - minimal: `-m -Q -k -c -q -R <dir>`
    - full: `-Q -k -c -q -R <dir>`
    - artifacts: `scc_*.txz` and `.md5`
  - `sos`: `sos report --batch --tmp-dir=<dir>`, plus `--all-logs` for `full`. Artifact: `sosreport-*.tar.*`.
  - `extraArgs` are appended verbatim.
- **Per-run directory.** It writes to `/var/tmp/nvsentinel-host-report-<run id>` on the host and removes it however the collector ends. This avoids the time-window glob the cloud branches use.
- **Hostname.** The Job has its own UTS namespace, so a tool run through `chroot /host` records the **pod name** as the hostname: in the archive name, in `uname -a`, and in `summary.xml`. Support teams index reports by hostname. The collector runs the tool in a private UTS namespace whose hostname is the node's (`unshare --uts`, hostname from `/host/etc/hostname`, falling back to `NODE_NAME`). Only that command's namespace changes; the host and the rest of the pod do not. The cloud SOS collectors use the same wrapper.
- **Stale `supportconfig` lock.** `supportconfig` refuses to start while `/run/supportconfig/supportconfig.pid` names a live PID. A run killed at its deadline leaves that file behind. The PID in it comes from the Job's PID namespace, so on the host it can name an unrelated live process: we saw `kswapd0`. Every later run on that node then fails until a reboot clears `/run`. After the collector ends, the runner removes the file only if this run wrote it (modified after the collector started). A file it did not write is left alone, and the collector reports `failed` with the tool's own message, `Error: A supportconfig instance is already running, PID <n>`.
- **Scrub.** `scrub: true` adds `supportconfig -j` or `sos report --clean`.
  - The collector first checks that the scrubber is installed (`supportutils-scrub` for `-j`). If scrubbing is requested and the scrubber is missing, the collector fails and uploads nothing, so an unscrubbed archive is never presented as scrubbed.
  - Scrubbing is best effort, done by the host tool with its own defaults, and the docs say so. Scrubbed archives must still be treated as sensitive. See the measured results below.

### Helm (`charts/fault-remediation`)

The values are passed to the Job as environment variables, like the existing log-collector settings. Existing keys keep their names and defaults.

```yaml
logCollector:
  timeout: "10m"            # existing: how long remediation waits; also sets the Job's activeDeadlineSeconds
  collectors: [nvidia-bug-report, gpu-operator-must-gather, gcp-sos, aws-sos, host-report]
  hostDiagnostics:
    enabled: false
    tool: auto              # auto | supportconfig | sos
    profile: minimal        # minimal | full
    scrub: false
    timeout: "5m"           # this collector's deadline
    extraArgs: []
```

With ADR-070, the core chart's default list is `[host-report]`, and the NVIDIA plugin chart adds its collectors. How a plugin ships collector scripts is part of [#2421](https://github.com/NVIDIA/NVSentinel/issues/2421), for example a ConfigMap mounted into the Job. Until then, all collectors ship in the log-collector image and the default list reproduces today's artifacts.

### Tests

- Entrypoint mock mode gets mock `supportconfig`/`sos` and cases for:
  - a failing first collector;
  - a collector killed at its deadline (process tree gone, per-run directory and PID file removed);
  - the Job template renders `backoffLimit: 0` and the deadline arithmetic;
  - the manifest contents.
- helm-unittest covers the env wiring and the defaults-off render. The default render stays byte-identical apart from the new env variables.

## Rationale

- **Independent collectors** address both review points: a missing driver pod no longer stops the host report, and no collector sits behind a vendor step. This is the ADR-070 split: the runner and `host-report` are core, and vendor collectors plug in.
- **Bounded time.** The Job deadline set by fault-remediation bounds the remediation delay by configuration rather than by tool behaviour, and Kubernetes enforces it. Incremental upload means a timeout costs only the collector that timed out.
- **The `minimal` profile fits the existing budget.** It took 11–15 s on SLES 16 nodes, measured below. A full report is one setting away when support asks for it, with its cost stated in the docs.
- **Host tools.** Using the host's own tool keeps the report identical to what the distribution's support team expects, and adds no image to build, scan, or keep in step with the host. `-k` stops `supportconfig` from loading kernel modules on the node being diagnosed, and `-c` skips update-server checks that stall on air-gapped nodes.

## Consequences

### Positive
- On-prem clusters get the host report support teams ask for first, captured before remediation destroys the evidence.
- A failure in one collector no longer discards the others.
- Each run says what was collected and why something is missing.
- Vendors add collectors without editing a shared fixed sequence.

### Negative
- **Remediation delay.** Every enabled collector adds its runtime to the delay before remediation, because the Job runs between the drain and the remediation. `full` host reports took 160 s and 283 s on the test VMs and 598 s on a bare-metal node.
- **Sensitive data.** Host reports can contain configuration and logs. Scrubbing reduces this but does not remove it.
- **Tool versions.** The report depends on the tool version installed on each host.
- **More moving parts.** The runner is more code than a straight script.

### Mitigations
- Everything new is off by default, and `minimal` is the default profile.
- The Job deadline keeps the Job inside `logCollector.timeout`, `backoffLimit: 0` prevents reruns, and the docs state the delay of `full`.
- The upload to the file server is plain HTTP by default, as today. The docs say so for host reports and recommend serving the file server over HTTPS when they are enabled.
- Artifacts go to the existing in-cluster file server with its existing access controls. Scrubbing fails closed when the scrubber is missing.
- The runner is covered by mock-mode tests, including timeouts.

## Prototype validation

We ran a prototype of the runner and the `host-report` collector (about 380 lines of bash) on two single-node RKE2 clusters on SLES 16.0 arm64 VMs. Both had 32 vCPUs, SELinux enforcing (RKE2 `selinux: true`), and GPU Operator v26.7 with the SUSE precompiled driver; one ran RKE2 1.34, the other 1.36. The Job used the released `log-collector:v1.35.0` image with the prototype entrypoint mounted, the same spec as `charts/fault-remediation/files/log-collector-job.yaml`, and the chart's `incluster-file-server`. NVSentinel remediation was not installed, so no node was cordoned or rebooted.

| Scenario | Result |
|---|---|
| Current entrypoint, both clusters | Job failed and uploaded nothing. `kubectl cp` needs `tar` in the driver container, and the SUSE precompiled driver image does not ship it. Tracked in [#2681](https://github.com/NVIDIA/NVSentinel/issues/2681); the prototype streams the report with `kubectl exec … cat` instead. |
| Current entrypoint, no driver pod on the node | Job exits at step 1 and collects nothing. |
| `minimal` profile | Bug report in 5 s, host report in 11–15 s, both uploaded; Job complete in about 25 s. |
| No driver pod, `minimal` profile | `nvidia-bug-report` failed, the host report was still collected and uploaded, and the Job reported failure. |
| `full` profile | Host report in 160 s and 283 s on the two VMs. An earlier measurement on an 80-core bare-metal node with a btrfs root took 598 s. |
| `full` with a 45–60 s deadline | Killed on time. The bug report was already uploaded, and no `supportconfig` process, per-run directory, or PID file was left on the host. The next run succeeded. |
| Job `activeDeadlineSeconds` of 40 and 45 s on a test cluster (not a design prototype) | `FailureTarget` appeared exactly at `startTime` plus the deadline, even while the image was still being pulled. The final `Failed` condition came about 31 s later, after the pod's 30 s grace period. |
| Job that exits 1, no `backoffLimit` | Kubernetes started a new pod each time (4 pods in 100 s; `backoffLimit` 6). |
| Host without `supportconfig` or `sos` (SLES 16 minimal image) | `host-report` skipped with that reason. |
| `scrub: true` without `supportutils-scrub` | Failed closed; nothing uploaded from that collector. |
| `scrub: true` with `supportutils-scrub` 1.5 defaults | IPv4 occurrences went from 77 to 6. The remaining 6 were embedded in tokens such as `cn-<ip>`. Hostname, MAC addresses, and domain names remained. |
| Without the UTS wrapper | Archive name, `uname -a`, and `summary.xml` showed the pod name. With it, they showed the node's hostname. |

The SLES 16 repositories on the test nodes provide `supportconfig` (`supportutils`) and `supportutils-scrub`, but not `sos`. `sos` remains the tool on distributions that ship it.

## Alternatives Considered

### SUSE-specific branch next to the GCP/AWS branches
**Rejected** because it multiplies vendor branches in the entrypoint, and on-prem `sos` users would still get nothing.

### One more fixed step after `nvidia-bug-report` (first revision of this ADR)
**Rejected** because it keeps a vendor-neutral collector behind an NVIDIA step under `set -e`, so a node without a driver pod never reaches it. It also keeps the single upload at the end, so a slow host report can lose the bug report.

### Run collectors in parallel
**Deferred.** It would shorten the delay to the slowest collector. But on a node that was just drained after a fault, two heavy tools at once compete for the same resources, and the order of artifacts on the file server is less predictable. The runner can add bounded concurrency later without changing the collector contract.

### Free-form command + glob hook
**Rejected** as the primary interface because a raw `chroot /host <command>` setting is an unbounded privileged surface, and every user would have to know each tool's flags and output names. `extraArgs` keeps the useful flexibility, and plugin collectors cover vendor-specific needs.

### Running `supportconfig` with default options
**Rejected** as the default because it took 598 s on an idle bare-metal node, which exceeds the 10-minute budget under realistic load.

## Open Questions

1. **Collector packaging.** How do plugin collectors ship (#2421): scripts in a ConfigMap mounted into the Job, or a plugin-provided image per collector?
2. **`hostPID` for `host-report`.** Should the collector also join the host PID namespace? `supportconfig`'s PID-file check would then compare PIDs from the same namespace. The cleanup above handles our own runs without it.

## Notes

- Non-goal: parsing these reports for detection. They are evidence for humans.
- The GCP/AWS SOS flags keep their current meaning.
- Future work, as a separate ADR: optional Rancher support bundle collection (`rancher/support-bundle-kit`) for Kubernetes objects and pod logs, which host reports do not cover. It would run as its own short-lived pod that collects through the Kubernetes API, not as a sidecar or on the host. Because log-collector Jobs run on many nodes at once, a cluster-wide rate limit would need a coordinator, such as a Kubernetes Lease, so that only one Job creates a bundle per interval.

## References

- Tracking issue: #1955
- [ADR-070](070-vendor-neutral-core.md) (vendor-neutral core) and [#2421](https://github.com/NVIDIA/NVSentinel/issues/2421) (vendor plugin charts)
- `docs/log-collection.md`, `log-collector/entrypoint.sh`, `fault-remediation/pkg/reconciler/reconciler.go` (`runLogCollectorAndRemediate`), `fault-remediation/pkg/remediation/remediation.go` (`checkLogCollectorTimedOut`)
- supportutils `supportconfig -h` (3.2.14): `-m`, `-Q`, `-k`, `-c`, `-q`, `-R`, `-j`, `-x`; run lock in `/run/supportconfig/supportconfig.pid` (exit code 10)
- `supportconfig(8)`: `-j` requires `supportutils-scrub` 1.2 or later
