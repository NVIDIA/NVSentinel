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

# Checks files/nvhv-dcgm-migrate-cleanup.sh and files/nvhv-dcgm-rollback-cleanup.sh
# with a stubbed kubectl. Requires bash and jq.
#
# Run automatically by `make helm-test`.

set -euo pipefail

FILES_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../files" && pwd)"
MIGRATE_SCRIPT="${FILES_DIR}/nvhv-dcgm-migrate-cleanup.sh"
ROLLBACK_SCRIPT="${FILES_DIR}/nvhv-dcgm-rollback-cleanup.sh"

STUB_DIR="$(mktemp -d)"
trap 'rm -rf "$STUB_DIR"' EXIT

cat > "$STUB_DIR/kubectl" <<'STUB'
#!/bin/bash
LOG_FILE="${PATCH_LOG:?}"
ATTEMPT_FILE="${ATTEMPT_FILE:?}"

case "$1" in
get)
  case "$2" in
  nodes)
    echo "node-a"
    ;;
  node)
    echo '{"status":{"conditions":[{"type":"Ready","status":"True"},{"type":"GpuMemWatch","status":"False"},{"type":"GpuImexWatch","status":"False"},{"type":"NVHVGpuMemWatch","status":"False"}]}}'
    ;;
  crd)
    case "${CRD_MODE:-ok}" in
    ok)
      echo "customresourcedefinition.apiextensions.k8s.io/nodehealths.healthevents.dgxc.nvidia.com"
      ;;
    notfound)
      echo 'Error from server (NotFound): customresourcedefinitions.apiextensions.k8s.io "nodehealths.healthevents.dgxc.nvidia.com" not found' >&2
      exit 1
      ;;
    forbidden)
      echo 'Error from server (Forbidden): customresourcedefinitions.apiextensions.k8s.io "nodehealths.healthevents.dgxc.nvidia.com" is forbidden' >&2
      exit 1
      ;;
    esac
    ;;
  nodehealths)
    if [ "${LIST_NH_FAIL:-}" = "1" ]; then
      echo 'Error from server (Forbidden): nodehealths.healthevents.dgxc.nvidia.com is forbidden' >&2
      exit 1
    fi
    echo "node-a"
    ;;
  nodehealth)
    if [ "${NH_JSON_CORRUPT:-}" = "1" ]; then
      echo '{broken-json'
      exit 0
    fi
    echo '{"metadata":{"name":"node-a","resourceVersion":"42"},"spec":{"seq":9,"checks":[{"agent":"gpu-health-monitor","check":"GpuMemWatch"},{"agent":"gpu-health-monitor","check":"GpuImexWatch"},{"agent":"nvhv-health-monitor","check":"NVHVGpuMemWatch"},{"agent":"nvhv-health-monitor","check":"NVHVGpuXid48"},{"agent":"syslog-health-monitor","check":"SysLogsXIDError"}]}}'
    ;;
  esac
  ;;
patch)
  if [ "$2" = "node" ]; then
    echo "NODE_PATCH $*" >> "$LOG_FILE"
    exit 0
  fi
  if [ "$2" = "nodehealth" ]; then
    echo "NH_PATCH $*" >> "$LOG_FILE"
    if [ "${NH_PATCH_MODE:-ok}" = "notfound" ]; then
      echo 'Error from server (NotFound): nodehealths.healthevents.dgxc.nvidia.com "node-a" not found' >&2
      exit 1
    fi
    if [ "${NH_PATCH_MODE:-ok}" = "conflict-once" ]; then
      count=$(cat "$ATTEMPT_FILE" 2>/dev/null || echo 0)
      count=$((count + 1))
      echo "$count" > "$ATTEMPT_FILE"
      if [ "$count" -eq 1 ]; then
        echo 'Error from server (Conflict): Operation cannot be fulfilled on nodehealths.healthevents.dgxc.nvidia.com "node-a": the object has been modified; please apply your changes to the latest version and try again' >&2
        exit 1
      fi
    fi
    exit 0
  fi
  ;;
esac
STUB
chmod +x "$STUB_DIR/kubectl"

run_script() {
  local script=$1
  PATCH_LOG="$STUB_DIR/patches.log"
  ATTEMPT_FILE="$STUB_DIR/attempts"
  rm -f "$PATCH_LOG" "$ATTEMPT_FILE"
  PATH="$STUB_DIR:$PATH" PATCH_LOG="$PATCH_LOG" ATTEMPT_FILE="$ATTEMPT_FILE" \
    CRD_MODE="${CRD_MODE:-ok}" LIST_NH_FAIL="${LIST_NH_FAIL:-}" \
    NH_PATCH_MODE="${NH_PATCH_MODE:-ok}" NH_JSON_CORRUPT="${NH_JSON_CORRUPT:-}" \
    EXTRA_DEPRECATED_CONDITIONS="${EXTRA_DEPRECATED_CONDITIONS:-}" \
    bash "$script"
}

# 1. Forward migration removes only gpu-health-monitor checks (including EXTRA_DEPRECATED_CONDITIONS),
#    uses op=replace on /metadata/resourceVersion, and preserves nvhv/syslog checks.
status=0
output=$(EXTRA_DEPRECATED_CONDITIONS="GpuImexWatch" run_script "$MIGRATE_SCRIPT") || status=$?
if [ "$status" -ne 0 ]; then
  echo "FAIL: migrate happy path exited $status"
  echo "$output"
  exit 1
fi
nh_patch=$(grep '^NH_PATCH ' "$STUB_DIR/patches.log")
if ! grep -q '"op":"replace","path":"/metadata/resourceVersion","value":"42"' <<< "$nh_patch"; then
  echo "FAIL: expected op=replace on /metadata/resourceVersion in migrate patch: $nh_patch"
  exit 1
fi
if grep -q '"check":"GpuMemWatch"\|"check":"GpuImexWatch"' <<< "$nh_patch"; then
  echo "FAIL: retired gpu-health-monitor checks remained in migrate patch: $nh_patch"
  exit 1
fi
if ! grep -q '"check":"NVHVGpuMemWatch"' <<< "$nh_patch" || ! grep -q '"check":"SysLogsXIDError"' <<< "$nh_patch"; then
  echo "FAIL: active non-retired checks were dropped in migrate patch: $nh_patch"
  exit 1
fi

# 2. Rollback removes only nvhv-health-monitor DCGM checks and preserves NVHVGpuXid48 + gpu-health-monitor.
status=0
output=$(run_script "$ROLLBACK_SCRIPT") || status=$?
if [ "$status" -ne 0 ]; then
  echo "FAIL: rollback happy path exited $status"
  echo "$output"
  exit 1
fi
nh_patch=$(grep '^NH_PATCH ' "$STUB_DIR/patches.log")
if grep -q '"check":"NVHVGpuMemWatch"' <<< "$nh_patch"; then
  echo "FAIL: retired NVHV DCGM check remained in rollback patch: $nh_patch"
  exit 1
fi
if ! grep -q '"check":"NVHVGpuXid48"' <<< "$nh_patch" || ! grep -q '"check":"GpuMemWatch"' <<< "$nh_patch"; then
  echo "FAIL: non-DCGM NVHV or gpu-health-monitor check was dropped in rollback patch: $nh_patch"
  exit 1
fi

# 3. CRD NotFound skips NodeHealth cleanup cleanly with exit 0.
status=0
output=$(CRD_MODE=notfound run_script "$MIGRATE_SCRIPT") || status=$?
if [ "$status" -ne 0 ] || grep -q '^NH_PATCH ' "$STUB_DIR/patches.log" 2>/dev/null; then
  echo "FAIL: expected exit 0 and no NodeHealth patch when CRD is NotFound (status=$status)"
  echo "$output"
  exit 1
fi

# 4. CRD Forbidden must fail non-zero (must NOT silently skip).
for script in "$MIGRATE_SCRIPT" "$ROLLBACK_SCRIPT"; do
  status=0
  output=$(CRD_MODE=forbidden run_script "$script" 2>&1) || status=$?
  if [ "$status" -eq 0 ]; then
    echo "FAIL: expected non-zero exit when get crd is Forbidden for $script"
    echo "$output"
    exit 1
  fi
done

# 5. Failing `kubectl get nodehealths` must fail non-zero.
for script in "$MIGRATE_SCRIPT" "$ROLLBACK_SCRIPT"; do
  status=0
  output=$(LIST_NH_FAIL=1 run_script "$script" 2>&1) || status=$?
  if [ "$status" -eq 0 ]; then
    echo "FAIL: expected non-zero exit when list nodehealths fails for $script"
    echo "$output"
    exit 1
  fi
done

# 6. Conflict on NodeHealth patch retries and succeeds on second attempt.
status=0
output=$(NH_PATCH_MODE=conflict-once run_script "$MIGRATE_SCRIPT") || status=$?
if [ "$status" -ne 0 ] || [ "$(cat "$STUB_DIR/attempts")" -ne 2 ]; then
  echo "FAIL: expected conflict retry to succeed on attempt 2 (status=$status)"
  echo "$output"
  exit 1
fi

# 7. NodeHealth deleted before patch (NotFound) skips cleanly with exit 0.
status=0
output=$(NH_PATCH_MODE=notfound run_script "$ROLLBACK_SCRIPT") || status=$?
if [ "$status" -ne 0 ]; then
  echo "FAIL: expected exit 0 when NodeHealth disappears before patch (status=$status)"
  echo "$output"
  exit 1
fi

# 8. Corrupt NodeHealth JSON must fail non-zero (not silently return 0).
status=0
output=$(NH_JSON_CORRUPT=1 run_script "$MIGRATE_SCRIPT" 2>&1) || status=$?
if [ "$status" -eq 0 ]; then
  echo "FAIL: expected non-zero exit on corrupt NodeHealth JSON"
  echo "$output"
  exit 1
fi

echo "PASS"
