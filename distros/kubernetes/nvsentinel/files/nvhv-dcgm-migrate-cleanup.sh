#!/bin/bash
# Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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

# One-time cleanup after switching DCGM passive health monitoring from
# gpu-health-monitor to nvhv-health-monitor.
#
# Run this script ONLY after gpu-health-monitor pods have terminated and
# nvhv-health-monitor pods are ready with healthy DCGM baselines.
#
# 1. Removes retired gpu-health-monitor condition types from Node.status.conditions
#    using node-condition-cleanup.sh.
# 2. When the Kubernetes datastore NodeHealth CRD is installed, removes matching
#    gpu-health-monitor check entries from each NodeHealth spec.checks without
#    lowering spec.seq or deleting the NodeHealth object.
#
# Optional environment variables:
#   EXTRA_DEPRECATED_CONDITIONS - comma-separated additional retired check names
#     (for example: GpuImexWatch,GpuThermalMarginWatch,GpuPowerBrakeWatch,GpuUptimeLimitWatch,GpuDcgmUnresponsive)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

BASE_CONDITIONS="GpuPcieWatch,GpuNvlinkWatch,GpuMemWatch,GpuInforomWatch,GpuThermalWatch,GpuPowerWatch,GpuDriverWatch,GpuAllWatch,GpuPmuWatch,GpuMcuWatch,GpuSmWatch,GpuNvswitchNonfatalWatch,GpuNvswitchFatalWatch,GpuDcgmConnectivityFailure"
if [ -n "${EXTRA_DEPRECATED_CONDITIONS:-}" ]; then
  ALL_CONDITIONS="${BASE_CONDITIONS},${EXTRA_DEPRECATED_CONDITIONS}"
else
  ALL_CONDITIONS="${BASE_CONDITIONS}"
fi

DEPRECATED_CONDITIONS="${ALL_CONDITIONS}" bash "${SCRIPT_DIR}/node-condition-cleanup.sh"

crd_output=""
if ! crd_output=$(kubectl get crd nodehealths.healthevents.dgxc.nvidia.com -o name 2>&1); then
  if grep -q "^Error from server (NotFound):" <<< "$crd_output"; then
    echo "NodeHealth CRD not installed; skipping NodeHealth spec.checks cleanup."
    exit 0
  fi
  echo "ERROR: failed to check NodeHealth CRD: $crd_output" >&2
  exit 1
fi

echo "NodeHealth cleanup: removing retired gpu-health-monitor checks (${ALL_CONDITIONS})..."

patch_nodehealth() {
  local name=$1
  local max_retries=5
  local attempt=0

  while true; do
    local nh_json rv current_checks filtered_checks patch_json patch_output
    if ! nh_json=$(kubectl get nodehealth "$name" -o json --ignore-not-found); then
      echo "WARN $name: failed to get NodeHealth"
      return 1
    fi

    if [ -z "$nh_json" ]; then
      return 0
    fi

    if ! rv=$(jq -r '.metadata.resourceVersion // empty' <<< "$nh_json") || [ -z "$rv" ]; then
      echo "WARN $name: failed to read metadata.resourceVersion from NodeHealth JSON"
      return 1
    fi

    if ! current_checks=$(jq -c '.spec.checks // []' <<< "$nh_json"); then
      echo "WARN $name: failed to read spec.checks from NodeHealth JSON"
      return 1
    fi

    if ! filtered_checks=$(jq -c --arg checks "$ALL_CONDITIONS" '
      ($checks | split(",") | map(select(length > 0))) as $retired |
      [.[] | select((.agent == "gpu-health-monitor" and (.check as $c | $retired | index($c) != null)) | not)]
    ' <<< "$current_checks"); then
      echo "WARN $name: failed to filter spec.checks"
      return 1
    fi

    if [ "$current_checks" = "$filtered_checks" ]; then
      return 0
    fi

    if ! patch_json=$(jq -cn --arg rv "$rv" --argjson checks "$filtered_checks" '
      [{"op":"replace","path":"/metadata/resourceVersion","value":$rv},
       {"op":"replace","path":"/spec/checks","value":$checks}]
    '); then
      echo "WARN $name: failed to build JSON patch"
      return 1
    fi

    if patch_output=$(kubectl patch nodehealth "$name" --type=json -p="$patch_json" 2>&1); then
      echo "OK $name: removed retired gpu-health-monitor entries from NodeHealth spec.checks"
      return 0
    fi

    if grep -q "^Error from server (NotFound):" <<< "$patch_output"; then
      echo "- $name: NodeHealth deleted before patch, skipping"
      return 0
    fi

    if grep -qiE "conflict|the object has been modified" <<< "$patch_output"; then
      attempt=$((attempt + 1))
      if [ "$attempt" -lt "$max_retries" ]; then
        sleep 0.2
        continue
      fi
    fi

    echo "WARN $name: failed to patch NodeHealth - $patch_output"
    return 1
  done
}

nh_names=$(kubectl get nodehealths -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')

failed=0
while IFS= read -r nh_name; do
  [ -z "$nh_name" ] && continue
  if ! patch_nodehealth "$nh_name"; then
    failed=$((failed + 1))
  fi
done <<< "$nh_names"

if [ "$failed" -gt 0 ]; then
  echo "NodeHealth cleanup failed for $failed object(s)."
  exit 1
fi

echo "Migration cleanup completed. Uncordon only nodes that have no active faults across any remaining monitor."
