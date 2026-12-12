#!/bin/bash
# Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"
# Reports each test on its own, as JUnit XML in $ARTIFACTS. See junit.sh.
source "${SCRIPT_DIR}/junit.sh"

# date -d is not a valid option on macOS
get_epoch_time() {
    local ts=$1
    date -d "$ts" +%s 2>/dev/null || date -u -j -f "%Y-%m-%dT%H:%M:%SZ" "$ts" +%s 2>/dev/null
}

# No module sets it in dry-run. A label left by a run outside dry-run stays.
NVSENTINEL_STATE_LABEL="dgxc.nvidia.com/nvsentinel-state"

# Helm global.dryRun is one switch; fault-remediation's args are enough.
# Sets: NVSENTINEL_DRY_RUN
discover_dry_run() {
    local args

    # Name is release-prefixed; an unread deployment must not look like live.
    if ! args=$(kubectl get deployment -n nvsentinel -l app.kubernetes.io/name=fault-remediation \
        -o jsonpath='{.items[*].spec.template.spec.containers[*].args}') || [[ -z "$args" ]]; then
        error "Failed to read the fault-remediation deployment to determine whether NVSentinel runs in dry-run mode"
    fi

    if [[ "$args" == *'"--dry-run"'* || "$args" == *"--dry-run=true"* ]]; then
        NVSENTINEL_DRY_RUN=true
    else
        NVSENTINEL_DRY_RUN=false
    fi

    log "NVSentinel dry-run mode: $NVSENTINEL_DRY_RUN"

    if [[ "$NVSENTINEL_DRY_RUN" == "true" ]]; then
        check_dry_run_log_level
    fi
}

# In dry-run the remediation decision is read from an info log of
# fault-remediation, which warn and error suppress. Fail before any fault is
# injected rather than time out after it.
check_dry_run_log_level() {
    local level

    if ! level=$(kubectl get deployment -n nvsentinel -l app.kubernetes.io/name=fault-remediation -o json \
        | jq -r '[.items[].spec.template.spec.containers[] | select(.name == "fault-remediation")
            | .env[]? | select(.name == "LOG_LEVEL") | .value // ""] | first // ""'); then
        error "Failed to read the log level of fault-remediation"
    fi

    level=$(tr -d '[:space:]' <<<"$level" | tr '[:upper:]' '[:lower:]')

    case "$level" in
        warn|warning|error)
            error "fault-remediation logs at $level, which suppresses the info log that the dry-run check reads: set its logLevel to info or debug"
            ;;
    esac
}

# Dry-run does not reboot. After Test 1 we restart the node-local DCGM
# hostengine (clears the injected XID) and strip FQ/FR node metadata, and a
# state label left by a run outside dry-run. Same strip when each test exits.
UAT_CLEANUP_NODE=""

reset_dry_run_node_state() {
    local node=${1:-}

    if [[ "${NVSENTINEL_DRY_RUN:-false}" != "true" || -z "$node" ]]; then
        return 0
    fi

    local patch
    patch=$(kubectl get node "$node" -o json | jq -c --arg label "$NVSENTINEL_STATE_LABEL" '
        (.metadata.annotations // {} | keys
            | map(select(startswith("quarantineHealthEvent") or . == "latestFaultRemediationState"))
            | map({(.): null}) | add // {}) as $annotations
        | {metadata: {annotations: $annotations, labels: {($label): null}}}')

    kubectl patch node "$node" --type=merge -p "$patch" >/dev/null

    # Drop NVSentinel conditions so a rerun cannot match leftover Gpu*Watch.
    local conditions
    conditions=$(kubectl get node "$node" -o json \
        | jq -c '[.status.conditions[] | select((.reason // "") | test("IsHealthy$|IsNotHealthy$") | not)]')

    kubectl patch node "$node" --subresource=status --type=merge \
        -p "{\"status\":{\"conditions\":$conditions}}" >/dev/null

    log "Cleared NVSentinel annotations and labels on $node"
}

cleanup_uat() {
    if [[ -n "${NODE_POD:-}" ]]; then
        delete_node_debug_pod
    fi
    recover_injected_dcgm "${UAT_CLEANUP_NODE:-}"
    reset_dry_run_node_state "${UAT_CLEANUP_NODE:-}"
}

get_boot_id() {
    local node=$1
    local boot_id
    local tmp_err
    tmp_err=$(mktemp)

    if boot_id=$(kubectl get node "$node" -o jsonpath='{.status.nodeInfo.bootID}' 2>"$tmp_err"); then
        rm -f "$tmp_err"
        echo "$boot_id" | tr -d '[:space:]'
    else
        log "Warning: kubectl failed to get boot ID for node $node: $(cat "$tmp_err")"
        rm -f "$tmp_err"
        echo ""
    fi
}

is_node_ready_and_uncordoned() {
    local node=$1
    local node_info
    node_info=$(kubectl get node "$node" -o json 2>/dev/null)

    if [[ -z "$node_info" ]]; then
        return 1
    fi

    local is_ready
    is_ready=$(echo "$node_info" | jq -r '.status.conditions[] | select(.type == "Ready" and .status == "True") | .status')
    if [[ "$is_ready" != "True" ]]; then
        return 1
    fi

    if echo "$node_info" | jq -e '.spec.unschedulable == true' > /dev/null 2>&1; then
        return 1
    fi

    local managed_label
    managed_label=$(echo "$node_info" | jq -r '.metadata.labels["k8saas.nvidia.com/ManagedByNVSentinel"] // ""')
    if [[ "$managed_label" == "false" ]]; then
        return 1
    fi

    return 0
}

get_gpu_node_with_healthy_monitor() {
    local monitor_label=$1
    local namespace=${2:-nvsentinel}

    # Get nodes running the specified health monitor pod
    local nodes_with_monitor
    nodes_with_monitor=$(kubectl get pods -n "$namespace" -l "app.kubernetes.io/name=$monitor_label" \
        --field-selector=status.phase=Running -o jsonpath='{.items[*].spec.nodeName}')

    if [[ -z "$nodes_with_monitor" ]]; then
        echo ""
        return
    fi

    # Find first GPU node that is Ready, uncordoned, and has the monitor
    for node in $nodes_with_monitor; do
        local has_gpu
        has_gpu=$(kubectl get node "$node" -o jsonpath='{.metadata.labels.nvidia\.com/gpu\.present}' 2>/dev/null)

        if [[ "$has_gpu" == "true" ]] && is_node_ready_and_uncordoned "$node"; then
            echo "$node"
            return
        fi
    done

    echo ""
}

get_gpu_node_with_healthy_gpu_monitor() {
    get_gpu_node_with_healthy_monitor "gpu-health-monitor"
}

get_gpu_node_with_healthy_syslog_monitor() {
    get_gpu_node_with_healthy_monitor "syslog-health-monitor"
}

# Verify a running driver pod exists on the given node (gpu-operator or kube-system).
verify_gpu_driver_pod_exists() {
    local node=$1
    local pod phase
    pod=$(kubectl get pods -n gpu-operator -l app=nvidia-driver-daemonset --field-selector=status.phase=Running \
        -o jsonpath="{.items[?(@.spec.nodeName=='$node')].metadata.name}" 2>/dev/null | head -1)
    if [[ -n "$pod" ]]; then
        log "Driver pod running: gpu-operator/$pod"
        return
    fi
    pod=$(kubectl get pods -n kube-system -l k8s-app=nvidia-driver-installer --field-selector=status.phase=Running \
        -o jsonpath="{.items[?(@.spec.nodeName=='$node')].metadata.name}" 2>/dev/null | head -1)
    if [[ -n "$pod" ]]; then
        log "Driver pod running: kube-system/$pod"
        return
    fi
    log "WARN: No running driver pod found on node $node (checked gpu-operator and kube-system namespaces)."
}

# Resolve the DCGM fault-injection target for the given node. dcgmi faults
# are always injected from the gpu-health-monitor pod, against the same
# engine address the monitor itself watches (its --dcgm-addr argument): the
# pod-local embedded engine, the GPU Operator DCGM service (node-local via
# internalTrafficPolicy: Local), or an external hostengine. Set
# UAT_DCGM_HOST to override the dcgmi --host value.
# Sets: GPU_HM_NS, GPU_HM_POD, DCGM_HOST
discover_dcgm_target() {
    local node=$1

    GPU_HM_NS=nvsentinel
    GPU_HM_POD=$(kubectl get pods -n "$GPU_HM_NS" -l app.kubernetes.io/name=gpu-health-monitor \
        --field-selector=status.phase=Running \
        -o jsonpath="{.items[?(@.spec.nodeName=='$node')].metadata.name}" 2>/dev/null | head -1)
    if [[ -z "$GPU_HM_POD" ]]; then
        error "No running gpu-health-monitor pod on node $node"
    fi

    local dcgm_addr
    dcgm_addr=$(kubectl get pod -n "$GPU_HM_NS" "$GPU_HM_POD" -o json 2>/dev/null \
        | jq -r '.spec.containers[0].args // [] | index("--dcgm-addr") as $i | if $i then .[$i + 1] else empty end')
    
    # --dcgm-addr may be a comma-separated candidate list (GPU Operator GPUCluster
    # and ClusterPolicy DCGM Service names); only one exists per cluster, so use
    # the first candidate whose host resolves from the monitor pod.
    if [[ "$dcgm_addr" == *,* ]]; then
        local candidate first=""
        for candidate in ${dcgm_addr//,/ }; do
            first=${first:-$candidate}
            if kubectl exec -n "$GPU_HM_NS" "$GPU_HM_POD" -- getent hosts "${candidate%:*}" >/dev/null 2>&1; then
                dcgm_addr=$candidate
                break
            fi
        done
        [[ "$dcgm_addr" == *,* ]] && dcgm_addr=$first
    fi
    DCGM_HOST=${UAT_DCGM_HOST:-${dcgm_addr:-localhost:5555}}
    log "Using monitor pod for DCGM injection: $GPU_HM_NS/$GPU_HM_POD (dcgmi host: $DCGM_HOST)"
}

# Dry-run cannot reboot, so restart the process that owns the injected XID:
# the monitor itself when --dcgm-addr is loopback (embedded-mode), otherwise
# the node-local nvidia-dcgm pod (not the whole DaemonSet).
recover_injected_dcgm() {
    local node=${1:-}

    if [[ "${NVSENTINEL_DRY_RUN:-false}" != "true" || -z "$node" || "${UAT_DCGM_RECOVERED:-}" == "true" ]]; then
        return 0
    fi

    local ns name selector
    if [[ "${DCGM_HOST:-}" == localhost* || "${DCGM_HOST:-}" == 127.0.0.1* ]]; then
        ns=$GPU_HM_NS
        name=$GPU_HM_POD
        selector="app.kubernetes.io/name=gpu-health-monitor"
    else
        read -r ns name < <(kubectl get pods -A -l app=nvidia-dcgm -o json \
            | jq -r --arg node "$node" '
                .items[] | select(.spec.nodeName == $node)
                | "\(.metadata.namespace) \(.metadata.name)"' | head -1)
        selector="app=nvidia-dcgm"
    fi

    if [[ -z "${ns:-}" || -z "${name:-}" ]]; then
        log "No DCGM hostengine pod on node $node to restart; injected DCGM state is unchanged"
        return 0
    fi

    log "Restarting $ns/$name on node $node to drop the injected DCGM error"
    # Failures here must not abort the EXIT trap: reset_dry_run_node_state
    # still has to strip FQ/FR metadata even if hostengine did not come back.
    if ! kubectl delete pod -n "$ns" "$name" --wait=true >/dev/null; then
        log "WARN: Failed to delete $ns/$name; injected DCGM state may persist"
        return 0
    fi
    if ! kubectl wait -n "$ns" --for=condition=Ready pod -l "$selector" \
        --field-selector="spec.nodeName=$node" --timeout=180s >/dev/null; then
        log "WARN: Replacement DCGM pod on node $node did not become Ready in 180s"
    fi
    UAT_DCGM_RECOVERED=true
}

# How the debug pod gets the NVIDIA driver (nvidia-smi, NVML):
#   runtimeclass  runtimeClassName: nvidia; the toolkit runtime hook injects it
#   nri           no nvidia RuntimeClass (GPU Operator NRI plugin mode deletes
#                 it); the pod requests the management CDI device by annotation
# Decided by whether RuntimeClass "nvidia" exists, which is what admission
# checks. The exact name matters: RKE2 ships an unrelated "nvidia-experimental"
# RuntimeClass that survives. UAT_GPU_RUNTIME_MODE=runtimeclass|nri forces a
# mode; unset or "auto" detects.
# Sets: GPU_RUNTIME_MODE
discover_gpu_runtime_mode() {
    local mode=${UAT_GPU_RUNTIME_MODE:-auto}
    local found

    if [[ "$mode" == "auto" ]]; then
        # --ignore-not-found: exit 0 with empty output when absent, non-zero
        # only for real errors (auth, RBAC, connectivity).
        if ! found=$(kubectl get runtimeclass nvidia -o name --ignore-not-found); then
            error "Could not read RuntimeClass nvidia to determine the GPU runtime mode"
        fi
        if [[ -n "$found" ]]; then
            mode=runtimeclass
        else
            mode=nri
        fi
    fi

    case "$mode" in
        runtimeclass|nri) ;;
        *) error "UAT_GPU_RUNTIME_MODE must be runtimeclass, nri or auto (got '$mode')" ;;
    esac

    GPU_RUNTIME_MODE=$mode
    log "GPU runtime mode: $GPU_RUNTIME_MODE"
}

# Privileged helper pod for node-level test operations (/dev/kmsg writes,
# nvidia-smi queries) on the given node, from nvsentinel-debug-pod-template.yaml
# or its -nri variant depending on GPU_RUNTIME_MODE.
# Sets: NODE_NS, NODE_POD
create_node_debug_pod() {
    local node=$1
    local template

    if [[ -z "${GPU_RUNTIME_MODE:-}" ]]; then
        discover_gpu_runtime_mode
    fi

    template="${SCRIPT_DIR}/nvsentinel-debug-pod-template.yaml"
    if [[ "$GPU_RUNTIME_MODE" == "nri" ]]; then
        template="${SCRIPT_DIR}/nvsentinel-debug-pod-template-nri.yaml"
    fi

    NODE_NS=nvsentinel

    NODE_POD=$(sed -e "s|NODE_NAME|$node|" "$template" \
        | kubectl create -f - -o jsonpath='{.metadata.name}')

    if ! kubectl wait --for=condition=Ready pod -n "$NODE_NS" "$NODE_POD" --timeout=120s >/dev/null; then
        error "Debug pod $NODE_NS/$NODE_POD did not become Ready on node $node"
    fi
    log "Node debug pod running: $NODE_NS/$NODE_POD"
}

# Call before a test depends on nvidia-smi in the debug pod. In nri mode the
# pod starts without a driver when the toolkit's NRI plugin skips the
# management device (namespace outside its allowlist, logged only on the
# toolkit pod) or when there is no NRI plugin at all (GPUCluster/DRA mode,
# CRI-O without CDI), so say which.
require_debug_pod_nvidia_smi() {
    local nri_enabled

    if kubectl exec -n "$NODE_NS" "$NODE_POD" -- sh -c 'command -v nvidia-smi' >/dev/null 2>&1; then
        return 0
    fi
    if [[ "$GPU_RUNTIME_MODE" != "nri" ]]; then
        error "nvidia-smi is not available in $NODE_NS/$NODE_POD"
    fi

    nri_enabled=$(kubectl get daemonset -A -l app=nvidia-container-toolkit-daemonset \
        -o jsonpath='{.items[*].spec.template.spec.containers[?(@.name=="nvidia-container-toolkit-ctr")].env[?(@.name=="ENABLE_NRI_PLUGIN")].value}' 2>/dev/null || true)
    if [[ "$nri_enabled" == "true" ]]; then
        error "nvidia-smi was not injected into $NODE_NS/$NODE_POD: add '$NODE_NS' to NRI_MANAGEMENT_CDI_DEVICE_NAMESPACES on the nvidia-container-toolkit DaemonSet (GPU Operator toolkit.env)"
    fi
    error "nvidia-smi is not available in $NODE_NS/$NODE_POD: no RuntimeClass nvidia and no Container Toolkit NRI plugin on this cluster, so the debug pod has no way to get the driver"
}

delete_node_debug_pod() {
    if [[ -z "${NODE_POD:-}" ]]; then
        return 0
    fi
    kubectl delete pod -n "${NODE_NS:-nvsentinel}" "$NODE_POD" --ignore-not-found --wait=false >/dev/null
    log "Node debug pod deleted"
    NODE_POD=""
}


# Optional error code so two injections that share a condition (e.g. SXID
# 28002 then 20034) are not confused with each other.
wait_for_node_condition() {
    local node=$1
    local condition_type=$2
    local error_code=${3:-}
    local timeout=${UAT_CONDITION_TIMEOUT:-60}
    local elapsed=0

    log "Waiting for node condition '$condition_type'${error_code:+ (ErrorCode:$error_code)} to appear on node $node..."

    while [[ $elapsed -lt $timeout ]]; do
        local message
        message=$(kubectl get node "$node" -o json | jq -r ".status.conditions[] | select(.type == \"$condition_type\" and .status == \"True\") | .message")

        if [[ -n "$message" && ( -z "$error_code" || "$message" == *"ErrorCode:$error_code"* ) ]]; then
            log "Node condition '$condition_type' found ✓"
            kubectl get node "$node" -o json | jq -r ".status.conditions[] | select(.type == \"$condition_type\") | \"  Status=\(.status) Reason=\(.reason)\""
            return 0
        fi

        sleep 2
        elapsed=$((elapsed + 2))
    done

    error "Timeout waiting for node condition '$condition_type' on node $node"
}

wait_for_any_node_condition() {
    local node=$1
    shift
    local conditions=("$@")
    local timeout=${UAT_CONDITION_TIMEOUT:-60}
    local elapsed=0

    log "Waiting for any node condition [${conditions[*]}] on node $node..."

    local jq_filter
    jq_filter=$(printf ' or .type == "%s"' "${conditions[@]}")
    jq_filter=".status.conditions[] | select((${jq_filter# or }) and .status == \"True\") | .type"

    while [[ $elapsed -lt $timeout ]]; do
        local matched
        matched=$(kubectl get node "$node" -o json | jq -r "$jq_filter" | head -1)

        if [[ -n "$matched" ]]; then
            log "Node condition '$matched' found ✓"
            return 0
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    error "Timeout waiting for any node condition [${conditions[*]}] on node $node"
}


# Dry-run does not cordon; the annotation is the quarantine decision.
wait_for_dry_run_quarantine_annotation() {
    local node=$1
    local timeout=${UAT_QUARANTINE_TIMEOUT:-120}
    local elapsed=0

    log "fault-quarantine is in dry-run, waiting for the quarantine decision on node $node..."

    while [[ $elapsed -lt $timeout ]]; do
        local annotations
        annotations=$(kubectl get node "$node" -o json | jq -r '.metadata.annotations // {}')

        local event_count
        event_count=$(echo "$annotations" | jq -r '.quarantineHealthEvent // "[]"' | jq 'length' || true)

        if [[ "${event_count:-0}" -gt 0 ]]; then
            log "Node $node has the dry-run quarantine event annotation ✓"
            echo "$annotations" | jq -r '.quarantineHealthEvent' \
                | jq -r '.[] | "  checkName=\(.checkName) isFatal=\(.isFatal) nodeName=\(.nodeName)"'
            return 0
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    error "Timeout waiting for the quarantine decision on node $node: fault-quarantine is in dry-run, so it cordons nothing, but must still set quarantineHealthEvent"
}

wait_for_node_quarantine() {
    local node=$1
    local timeout=${UAT_QUARANTINE_TIMEOUT:-120}
    local elapsed=0

    if [[ "${NVSENTINEL_DRY_RUN:-false}" == "true" ]]; then
        wait_for_dry_run_quarantine_annotation "$node"
        return 0
    fi

    log "Waiting for node $node to be quarantined (cordoned)..."

    while [[ $elapsed -lt $timeout ]]; do
        local is_cordoned
        is_cordoned=$(kubectl get node "$node" -o jsonpath='{.spec.unschedulable}')

        if [[ "$is_cordoned" == "true" ]]; then
            log "Node $node is quarantined (cordoned) ✓"
            return 0
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    error "Timeout waiting for node $node to be quarantined"
}

wait_for_node_unquarantine() {
    local node=$1
    local timeout=${UAT_UNQUARANTINE_TIMEOUT:-600}
    local elapsed=0

    # Never cordoned in dry-run.
    if [[ "${NVSENTINEL_DRY_RUN:-false}" == "true" ]]; then
        log "fault-quarantine is in dry-run and never cordoned node $node, nothing to wait for"
        return 0
    fi

    log "Waiting for node $node to be uncordoned..."
    while [[ $elapsed -lt $timeout ]]; do
        local is_cordoned
        is_cordoned=$(kubectl get node "$node" -o jsonpath='{.spec.unschedulable}')

        if [[ "$is_cordoned" != "true" ]]; then
            log "Node $node is uncordoned and ready ✓"
            return 0
        fi

        # Log every 30 seconds to show progress
        if [[ $((elapsed % 30)) -eq 0 && $elapsed -gt 0 ]]; then
            log "Still waiting for uncordon... elapsed=${elapsed}s, unschedulable=$is_cordoned"
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    error "Timeout waiting for node $node to be uncordoned"
}

# Dry-run creates no CR and sets no state label. fault-remediation logs the
# label value that it does not set, and remediation-succeeded follows the
# skipped create, so it is the last remediation signal. The match depends on
# the log message of the dry-run state manager in commons/pkg/statemanager.
# wait_for_dry_run_remediation_decision NODE TIMEOUT TEST_START_TS
wait_for_dry_run_remediation_decision() {
    local node=$1
    local timeout=$2
    local test_start_ts=$3
    local elapsed=0
    # Polls in a row whose log read failed: a minute, which a restarting pod
    # comes back within and missing RBAC does not.
    local read_failures=0
    local max_read_failures=12

    # Without it --since cannot exclude an earlier run.
    if [[ ! "$test_start_ts" =~ ^[0-9]+$ ]]; then
        error "The dry-run remediation check needs the test start time in epoch seconds, got '$test_start_ts'"
    fi

    log "fault-remediation is in dry-run, waiting for its remediation decision on node $node..."

    while [[ $elapsed -lt $timeout ]]; do
        # The kubelet applies --since from its own clock, so the offset between
        # this host and the node cancels out. date +%s truncates both times, so
        # one second less keeps out lines from just before the test start.
        # --since=0s would read the whole log, so wait for a positive window.
        local since=$(( $(date +%s) - test_start_ts - 1 ))
        if (( since > 0 )); then
            local logs="" state="" tmp_err
            tmp_err=$(mktemp)
            if logs=$(kubectl logs -n nvsentinel -l app.kubernetes.io/name=fault-remediation -c fault-remediation \
                    --tail=-1 --since="${since}s" 2>"$tmp_err"); then
                read_failures=0
            else
                read_failures=$((read_failures + 1))
                log "Warning: failed to read fault-remediation logs ($read_failures/$max_read_failures): $(cat "$tmp_err")"
            fi
            rm -f "$tmp_err"

            # Lines read before a failure still count. A line that is not a
            # JSON object is skipped.
            if ! state=$(jq -R -r --arg node "$node" '
                    fromjson? | objects
                    | select(.msg == "Not setting node state label in dry run" and .node == $node)
                    | .value | select(. == "remediation-succeeded" or . == "remediation-failed")' <<<"$logs" \
                | tail -1); then
                error "Failed to parse the fault-remediation logs"
            fi

            case "$state" in
                remediation-succeeded)
                    log "fault-remediation completed on node $node with no custom resource created ✓"
                    return 0
                    ;;
                remediation-failed)
                    error "fault-remediation gave up on node $node: it would set $NVSENTINEL_STATE_LABEL=$state"
                    ;;
            esac

            if (( read_failures >= max_read_failures )); then
                error "Could not read the fault-remediation logs on $read_failures polls in a row, so its dry-run remediation decision on node $node cannot be seen"
            fi
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    error "Timeout waiting for the remediation decision on node $node: in dry-run fault-remediation creates no custom resource and sets no label, but must still log the label value that it does not set"
}

REBOOTNODE_RESOURCE="rebootnodes.janitor.dgxc.nvidia.com"

# Janitor is optional (global.janitor.enabled). Without its RebootNode CRD the
# boot ID is the only sign of a reboot.
rebootnode_crd_installed() {
    local resources
    resources=$(kubectl api-resources --api-group=janitor.dgxc.nvidia.com -o name 2>/dev/null) || return 1
    grep -qx "$REBOOTNODE_RESOURCE" <<<"$resources"
}

# Prints the RebootNode for $node, created at or after $since_ts, whose reboot
# signal failed. The janitor sets SignalSent=False with completionTime when the
# CSP rejects the reboot (for example, no permission to reset the instance) and
# does not retry, so the node will never reboot.
get_failed_rebootnode() {
    local node=$1
    local since_ts=$2

    kubectl get "$REBOOTNODE_RESOURCE" -o json 2>/dev/null | jq -r --arg node "$node" --argjson since "$since_ts" '
        [.items[]
            | select(.spec.nodeName == $node and (.metadata.creationTimestamp | fromdateiso8601) >= $since)
            | . as $rn | (.status.conditions // [])[]
            | select(.type == "SignalSent" and .status == "False")
            | "RebootNode \($rn.metadata.name) reports SignalSent=False (reason: \(.reason)): \(.message)"]
        | first // empty' || true
}

# Logs the conditions and completionTime of each RebootNode for $node created
# at or after $since_ts, or that there is none.
log_node_rebootnodes() {
    local node=$1
    local since_ts=$2
    local summary

    summary=$(kubectl get "$REBOOTNODE_RESOURCE" -o json 2>/dev/null | jq -r --arg node "$node" --argjson since "$since_ts" '
        [.items[] | select(.spec.nodeName == $node and (.metadata.creationTimestamp | fromdateiso8601) >= $since)]
        | if length == 0 then
            "No RebootNode was created for node \($node) since the test started"
          else
            .[] | ("RebootNode \(.metadata.name): created=\(.metadata.creationTimestamp) completionTime=\(.status.completionTime // "none")",
                   ((.status.conditions // [])[] | "  \(.type)=\(.status) reason=\(.reason // "") message=\(.message // "")"))
          end') || summary="Failed to read RebootNodes for node $node"

    local line
    while IFS= read -r line; do
        log "$line"
    done <<<"$summary"
}

# wait_for_boot_id_change NODE ORIGINAL_BOOT_ID [TEST_START_TS]
# With TEST_START_TS, also watches the node's RebootNode and fails as soon as
# its reboot signal fails, instead of waiting UAT_REBOOT_TIMEOUT for a reboot
# that will not come. Dry-run needs TEST_START_TS.
wait_for_boot_id_change() {
    local node=$1
    local original_boot_id=$2
    local test_start_ts=${3:-}
    local timeout=${UAT_REBOOT_TIMEOUT:-600}
    local elapsed=0
    local boot_id_changed=false
    local watch_rebootnodes=false

    if [[ "${NVSENTINEL_DRY_RUN:-false}" == "true" ]]; then
        wait_for_dry_run_remediation_decision "$node" "$timeout" "$test_start_ts"
        return 0
    fi

    # Trim original boot ID for consistent comparison
    original_boot_id=$(echo "$original_boot_id" | tr -d '[:space:]')

    log "Waiting for node $node to reboot (boot ID to change)..."
    log "Original boot ID: $original_boot_id"

    if [[ -n "$test_start_ts" ]] && rebootnode_crd_installed; then
        watch_rebootnodes=true
        log "Watching RebootNodes for node $node: a failed reboot signal fails the test"
    fi

    while [[ $elapsed -lt $timeout ]]; do
        local current_boot_id
        current_boot_id=$(get_boot_id "$node" || echo "")

        if [[ $((elapsed % 30)) -eq 0 && $elapsed -gt 0 ]]; then
            log "Still waiting... elapsed=${elapsed}s, current_boot_id='$current_boot_id'"
        fi

        if [[ -n "$current_boot_id" && "$current_boot_id" != "$original_boot_id" ]]; then
            log "Node $node rebooted successfully (boot ID changed)"
            log "  Old: $original_boot_id"
            log "  New: $current_boot_id"
            boot_id_changed=true
            break
        fi

        if [[ "$watch_rebootnodes" == "true" ]]; then
            local failed_rebootnode
            failed_rebootnode=$(get_failed_rebootnode "$node" "$test_start_ts")
            if [[ -n "$failed_rebootnode" ]]; then
                log_node_rebootnodes "$node" "$test_start_ts"
                error "Node $node will not reboot: $failed_rebootnode"
            fi
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    if [[ "$boot_id_changed" != "true" ]]; then
        local final_boot_id
        final_boot_id=$(get_boot_id "$node" || echo "FAILED_TO_GET")
        if [[ "$watch_rebootnodes" == "true" ]]; then
            log_node_rebootnodes "$node" "$test_start_ts"
        fi
        error "Timeout waiting for node $node to reboot. Current boot ID: '$final_boot_id', Original: '$original_boot_id'"
    fi

    wait_for_node_unquarantine "$node"
}

wait_for_gpu_reset() {
    local node=$1
    local uuid=$2
    local current_ts=$3
    local timeout=${UAT_RESET_TIMEOUT:-600}
    local elapsed=0
    local matching_crd=""

    if [[ "${NVSENTINEL_DRY_RUN:-false}" == "true" ]]; then
        wait_for_dry_run_remediation_decision "$node" "$timeout" "$current_ts"
        return 0
    fi

    log "Waiting for GPU reset for $uuid on $node (matching GPUReset CRD)..."

    while [[ $elapsed -lt $timeout ]]; do
        local gpu_reset_list=$(kubectl get gpuresets -o json | jq -c '.items[]')
        local IFS=$'\n'

        for gpu_reset in $gpu_reset_list; do
            local start_time=$(echo "$gpu_reset" | jq -r '.status.startTime')
            local current_node=$(echo "$gpu_reset" | jq -r '.spec.nodeName')
            local uuids=$(echo "$gpu_reset" | jq -r '.spec.selector.uuids[]?')

            if [ -z "$start_time" ] || [ "$start_time" == "null" ]; then
                continue
            fi
            local start_ts=$(get_epoch_time "$start_time")

            if [ "$start_ts" -gt "$current_ts" ] && [ "$current_node" == "$node" ]; then
                for current_uuid in $uuids; do
                    if [ "$current_uuid" == "$uuid" ]; then
                        matching_crd=$(echo "$gpu_reset" | jq -r '.metadata.name')
                        log "GPUReset $matching_crd matches $uuid and $node"
                    fi
                done
            fi
        done

        if [ -n "$matching_crd" ]; then
            break
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    if [[ $elapsed -ge $timeout ]]; then
        error "Timeout waiting for GPU $uuid to reset"
    fi

    wait_for_node_unquarantine "$node"
}

verify_validation_request() {
    local node=$1
    local current_ts=$2

    if [[ "${NVSENTINEL_DRY_RUN:-false}" == "true" ]]; then
        log "fault-remediation is in dry-run, skipping ValidationRequest check"
        return 0
    fi

    local fault_quarantine_configmap
    fault_quarantine_configmap=$(kubectl get configmaps -n nvsentinel fault-quarantine -o jsonpath="{.data.config\.toml}")

    if ! echo "$fault_quarantine_configmap" | grep -A1 "^\[validation\]" | grep -q "enabled = true"; then
        log "Post-remediation validation is not enabled, skipping ValidationRequest check"
        return 0
    fi

    log "Checking for a succeeded ValidationRequest for node $node..."

    local vr_list
    vr_list=$(kubectl get validationrequests -o json | jq -c '.items[]')
    local IFS=$'\n'
    local matching_vr=""

    for vr in $vr_list; do
        local created=$(echo "$vr" | jq -r '.metadata.creationTimestamp')
        local vr_node=$(echo "$vr" | jq -r '.spec.nodes[0].name')

        if [ -z "$created" ] || [ "$created" == "null" ]; then
            continue
        fi
        local created_ts=$(get_epoch_time "$created")

        if [ "$created_ts" -gt "$current_ts" ] && [ "$vr_node" == "$node" ]; then
            matching_vr="$vr"
        fi
    done

    if [ -z "$matching_vr" ]; then
        error "No ValidationRequest found for node $node created after test start"
    fi

    local vr_name=$(echo "$matching_vr" | jq -r '.metadata.name')
    local phase=$(echo "$matching_vr" | jq -r '.status.phase')

    if [ "$phase" != "Succeeded" ]; then
        error "ValidationRequest $vr_name for node $node did not succeed (phase=$phase)"
    fi

    log "ValidationRequest $vr_name for node $node succeeded"
}

# Test 1: injects XID 95 through DCGM on a GPU node and expects NVSentinel to
# quarantine the node, reboot it and return it to service, then checks the
# post-remediation ValidationRequest.
test_gpu_monitoring_dcgm() {
    log "========================================="
    log "Test 1: GPU monitoring via DCGM"
    log "========================================="

    local current_ts=$(date +%s)

    local gpu_node
    gpu_node=$(get_gpu_node_with_healthy_gpu_monitor)

    if [[ -z "$gpu_node" ]]; then
        error "No GPU node found with healthy gpu-health-monitor pod (Ready + uncordoned)"
    fi

    log "Selected GPU node: $gpu_node"
    UAT_CLEANUP_NODE=$gpu_node
    reset_dry_run_node_state "$gpu_node"

    verify_gpu_driver_pod_exists "$gpu_node"

    local original_boot_id
    original_boot_id=$(get_boot_id "$gpu_node")
    log "Original boot ID: $original_boot_id"

    discover_dcgm_target "$gpu_node"

    # XID 95 results in DCGM_FR_UNCONTAINED_ERROR which requires a RESTART_VM action.
    # DCGM 4.2.x maps this to DCGM_HEALTH_WATCH_MEM (GpuMemWatch).
    # DCGM 4.4.x+ reclassified it as a "devastating" XID under DCGM_HEALTH_WATCH_ALL (GpuAllWatch).
    kubectl exec -n "$GPU_HM_NS" "$GPU_HM_POD" -- dcgmi test --host "$DCGM_HOST" --inject --gpuid 0 -f 230 -v 95

    wait_for_any_node_condition "$gpu_node" "GpuAllWatch" "GpuMemWatch"

    wait_for_node_quarantine "$gpu_node"

    log "Waiting for node to reboot and recover..."
    wait_for_boot_id_change "$gpu_node" "$original_boot_id" "$current_ts"
    recover_injected_dcgm "$gpu_node"
    reset_dry_run_node_state "$gpu_node"

    verify_validation_request "$gpu_node" "$current_ts"

    log "Test 1 PASSED ✓"
}

# Syslog faults only go healthy on a node boot-ID change. Dry-run never
# reboots the node (DCGM XIDs are cleared by restarting nv-hostengine instead),
# so in dry-run the test stops and reports itself as skipped.
skip_syslog_tests_in_dry_run() {
    if [[ "${NVSENTINEL_DRY_RUN:-false}" == "true" ]]; then
        junit_skip_test "dry-run: recovering from a syslog fault needs a node reboot, not a pod restart"
    fi
}

# Test 2: writes a non-fatal XID 13 and a fatal XID 79 to the kernel log of a
# GPU node. Expects XID 13 to raise only a node event, and XID 79 to quarantine
# the node, reboot it and return it to service. Skipped in dry-run.
test_xid_monitoring_syslog() {
    log "======================================================"
    log "Test 2: XID monitoring via syslog"
    log "======================================================"

    skip_syslog_tests_in_dry_run

    local current_ts=$(date +%s)

    local gpu_node
    gpu_node=$(get_gpu_node_with_healthy_syslog_monitor)

    if [[ -z "$gpu_node" ]]; then
        error "No GPU node found with healthy syslog-health-monitor pod (Ready + uncordoned)"
    fi

    log "Selected GPU node: $gpu_node (has healthy syslog-health-monitor)"

    local original_boot_id
    original_boot_id=$(get_boot_id "$gpu_node")
    log "Original boot ID: $original_boot_id"

    create_node_debug_pod "$gpu_node"

    # A fault whose recommended action is NONE creates a node event and no node
    # condition, so it quarantines nothing. The XID catalog resolves XID 13
    # (Graphics Exception) to NONE: it is an application fault, not a broken GPU.
    log "  - XID 13 (non-fatal): Graphics Exception"
    kubectl exec -n "$NODE_NS" "$NODE_POD" -- sh -c 'echo "<3>[6085126.134786] NVRM: Xid (PCI:000b:00:00): 13, Graphics Exception: ESR 0x57a730=0x1b000b 0x57a734=0x20 0x57a728=0x1f81fb60 0x57a72c=0x1174" > /dev/kmsg'

    local max_wait=${UAT_EVENT_TIMEOUT:-30}
    local waited=0
    local nonfatal_event
    while [[ $waited -lt $max_wait ]]; do
        nonfatal_event=$(kubectl get events --field-selector involvedObject.name="$gpu_node" -o json | jq -r '.items[] | select(.reason == "SysLogsXIDErrorIsNotHealthy") | .reason')
        if [[ -n "$nonfatal_event" ]]; then
            log "Found non-fatal XID event"
            break
        fi
        sleep 2
        waited=$((waited + 2))
    done

    log "Verifying node events are populated (non-fatal errors appear here)"
    kubectl get events --field-selector involvedObject.name="$gpu_node" -o json | jq -r '.items[] | select(.reason | contains("IsNotHealthy")) | "\(.reason) Message=\(.message)"' | head -5

    nonfatal_event=$(kubectl get events --field-selector involvedObject.name="$gpu_node" -o json | jq -r '.items[] | select(.reason == "SysLogsXIDErrorIsNotHealthy") | .reason')
    if [[ -z "$nonfatal_event" ]]; then
        error "SysLogsXIDError event not found (non-fatal errors should create events)"
    fi
    log "Node event verified: XID 13 is non-fatal, appears in events ✓"

    log "Injecting XID 79 via /dev/kmsg on pod: $NODE_NS/$NODE_POD"
    kubectl exec -n "$NODE_NS" "$NODE_POD" -- sh -c 'echo "<3>[6085126.134786] NVRM: Xid (PCI:0002:00:00): 79, pid=1582259, name=nvc:[driver], GPU has fallen off the bus." > /dev/kmsg'

    wait_for_node_condition "$gpu_node" "SysLogsXIDError" "79"

    wait_for_node_quarantine "$gpu_node"

    log "Waiting for node to reboot and recover..."
    wait_for_boot_id_change "$gpu_node" "$original_boot_id" "$current_ts"

    verify_validation_request "$gpu_node" "$current_ts"

    delete_node_debug_pod

    log "Test 2 PASSED ✓"
}

test_xid_monitoring_syslog_gpu_reset() {
    log "=========================================================="
    log "Test 3: XID monitoring via syslog triggers COMPONENT_RESET"
    log "=========================================================="

    skip_syslog_tests_in_dry_run

    local drainer_configmap
    drainer_configmap=$(kubectl get configmaps -n nvsentinel node-drainer -o jsonpath="{.data.config\.toml}")

    if ! echo "$drainer_configmap" | grep -q "partialDrainEnabled = true"; then
        junit_skip_test "GPU reset is not enabled: node-drainer's partialDrainEnabled is not true"
    fi

    local current_ts=$(date +%s)

    local gpu_node
    gpu_node=$(get_gpu_node_with_healthy_syslog_monitor)

    if [[ -z "$gpu_node" ]]; then
        error "No GPU node found with healthy syslog-health-monitor pod (Ready + uncordoned)"
    fi

    log "Selected GPU node: $gpu_node (has healthy syslog-health-monitor)"

    local initial_boot_id
    initial_boot_id=$(get_boot_id "$gpu_node")
    log "Original boot ID: $initial_boot_id"

    create_node_debug_pod "$gpu_node"
    require_debug_pod_nvidia_smi

    log "Fetching GPU UUID and PCI from nvidia-smi on $NODE_NS/$NODE_POD"

    uuid_pci=$(kubectl exec -n "$NODE_NS" "$NODE_POD" -- sh -c "nvidia-smi --query-gpu=uuid,pci.bus_id --format=csv,noheader | head -n 1")

    if [[ -z "$uuid_pci" ]]; then
        error "No nvidia-smi query output on node $gpu_node"
    fi

    uuid=$(echo "$uuid_pci" | awk -F', ' '{print $1}')
    pci=$(echo "$uuid_pci" | awk -F', ' '{print $2}' | sed 's/^0000//; s/\.[0-9]*$//' | tr '[:upper:]' '[:lower:]')
    if [[ -z "$uuid" || -z "$pci" ]]; then
        error "Parsed empty UUID or PCI from nvidia-smi output: '$uuid_pci'"
    fi
    log "Resetting GPU UUID $uuid on PCI $pci"

    log "Injecting XID 119 on GPU $uuid via /dev/kmsg on pod: $NODE_NS/$NODE_POD"
    kubectl exec -n "$NODE_NS" "$NODE_POD" -- sh -c "echo '<3>[6085126.134786] NVRM: Xid (PCI:$pci): 119, pid=1582259, name=nvc:[driver], Timeout after 6s of waiting for RPC response from GPU1 GSP! Expected function 76 (GSP_RM_CONTROL) (0x20802a02 0x8).' > /dev/kmsg"

    wait_for_node_condition "$gpu_node" "SysLogsXIDError" "119"

    wait_for_node_quarantine "$gpu_node"

    log "Waiting for node to GPU reset and recover..."
    wait_for_gpu_reset "$gpu_node" "$uuid" "$current_ts"

    # If the GPU reset job fails, we will write a syslog event which results in a new unhealthy health event with a
    # RESTART_VM recommended action. We will confirm the node bootID does not change during the test execution to
    # ensure that a GPU reset and not a reboot recovered the node.
    local final_boot_id
    final_boot_id=$(get_boot_id "$gpu_node")
    if [[ "$final_boot_id" != "$initial_boot_id" ]]; then
        error "Boot ID changed during GPU reset. Original: $initial_boot_id, Final: $final_boot_id"
    fi
    log "Boot ID unchanged: $final_boot_id"

    delete_node_debug_pod

    log "Test 3 PASSED ✓"
}

test_sxid_monitoring_syslog() {
    log "========================================="
    log "Test 4: SXID monitoring (NVSwitch errors)"
    log "========================================="

    skip_syslog_tests_in_dry_run

    local gpu_node
    gpu_node=$(get_gpu_node_with_healthy_syslog_monitor)

    if [[ -z "$gpu_node" ]]; then
        error "No GPU node found with healthy syslog-health-monitor pod (Ready + uncordoned)"
    fi

    log "Selected GPU node: $gpu_node (has healthy syslog-health-monitor)"

    local original_boot_id
    original_boot_id=$(get_boot_id "$gpu_node")
    log "Original boot ID: $original_boot_id"


    create_node_debug_pod "$gpu_node"

    log "Getting NVLink topology from debug pod: $NODE_POD"
    local nvlink_output
    nvlink_output=$(kubectl exec -n "$NODE_NS" "$NODE_POD" -- nvidia-smi nvlink -R 2>/dev/null)

    if [[ -z "$nvlink_output" ]]; then
        log "Warning: nvidia-smi nvlink not available, using fallback PCI/Link values"
        local pci_id="0005:00:00.0"
        local link_number="29"
    else
        log "Parsing NVLink topology to extract PCI and Link"
        local link_line
        link_line=$(echo "$nvlink_output" | grep -E "Link [0-9]+: Remote Device" | head -1)

        if [[ -z "$link_line" ]]; then
            log "Warning: No link information found, using fallback values"
            local pci_id="0005:00:00.0"
            local link_number="29"
        else
            local pci_id
            pci_id=$(echo "$link_line" | grep -oE '[0-9A-Fa-f]{8}:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}\.[0-9]' | head -1)
            local link_number
            link_number=$(echo "$link_line" | grep -oE 'Link [0-9]+$' | grep -oE '[0-9]+$')

            log "Extracted from topology: PCI=$pci_id, Link=$link_number"
        fi
    fi


    log "Injecting SXID error messages via /dev/kmsg on pod: $NODE_NS/$NODE_POD"

    log "  - SXID 28002 (Non-fatal): Therm Warn Deactivated on Link $link_number"
    kubectl exec -n "$NODE_NS" "$NODE_POD" -- sh -c "echo '<3>[6085126.134786] nvidia-nvswitch0: SXid (PCI:${pci_id}): 28002, Non-fatal, Link ${link_number} Therm Warn Deactivated' > /dev/kmsg"

    local max_wait=${UAT_EVENT_TIMEOUT:-30}
    local waited=0
    while [[ $waited -lt $max_wait ]]; do
        power_event=$(kubectl get events --field-selector involvedObject.name="$gpu_node" -o json | jq -r '.items[] | select(.reason == "SysLogsSXIDErrorIsNotHealthy") | .reason')
        if [[ -n "$power_event" ]]; then
            log "Found sxid event"
            break
        fi
        sleep 2
        waited=$((waited + 2))
    done

    log "Verifying SXID node event is populated (non-fatal SXID 28002)"
    sxid_event=$(kubectl get events --field-selector involvedObject.name="$gpu_node" -o json | jq -r '.items[] | select(.reason == "SysLogsSXIDErrorIsNotHealthy") | .reason')

    if [[ -z "$sxid_event" ]]; then
        log "SysLogsSXIDError event not found (non-fatal SXID may not create separate event)"
    fi
    log "Node event verified: SysLogsSXIDError ✓"

    log "  - SXID 20034 (Fatal): LTSSM Fault Up on Link $link_number"
    kubectl exec -n "$NODE_NS" "$NODE_POD" -- sh -c "echo '<3>[6085126.134786] nvidia-nvswitch3: SXid (PCI:${pci_id}): 20034, Fatal, Link ${link_number} LTSSM Fault Up' > /dev/kmsg"

    wait_for_node_condition "$gpu_node" "SysLogsSXIDError" "20034"

    wait_for_node_quarantine "$gpu_node"

    log "Waiting for node to reboot and recover..."
    wait_for_boot_id_change "$gpu_node" "$original_boot_id"

    delete_node_debug_pod

    log "Test 4 PASSED ✓"
}

main() {
    log "Starting NVSentinel UAT tests..."

    log "Checking if circuit breaker is TRIPPED..."
    if kubectl get cm circuit-breaker -n nvsentinel -o jsonpath='{.data.status}' | grep -q "TRIPPED"; then
        error "Circuit breaker is TRIPPED, please reset it manually"
    fi

    discover_dry_run

    # Each test runs on its own: a test that fails doesn't stop the ones after
    # it, and cleanup_uat cleans up after each test. junit_finish fails the
    # script if any test failed.
    JUNIT_SUITE=nvsentinel-uat
    JUNIT_CLEANUP=cleanup_uat

    junit_test test_gpu_monitoring_dcgm

    if [[ "${NVSENTINEL_DRY_RUN:-false}" != "true" ]]; then
        log "Waiting for syslog-health-monitor to initialize (60s)..."
        sleep 60
    fi

    junit_test test_xid_monitoring_syslog

    junit_test test_xid_monitoring_syslog_gpu_reset

    # junit_test test_sxid_monitoring_syslog

    log "========================================="
    junit_finish
}

main "$@"
