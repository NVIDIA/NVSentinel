#!/bin/sh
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

# POSIX sh with kubectl, awk, grep, sed, wc, tr and sleep only (no bash, no jq),
# so it runs in the same alpine/kubectl image as the mongodb-store helpers.

set -ef

if [ -z "$DEPRECATED_CONDITIONS" ]; then
  echo "No deprecated conditions configured"
  exit 0
fi

# One condition type per line, kept exactly as configured (the list is comma-separated).
conditions=$(printf '%s\n' "$DEPRECATED_CONDITIONS" | tr ',' '\n' | sed '/^$/d')
if [ -z "$conditions" ]; then
  echo "No deprecated conditions configured"
  exit 0
fi
# printf, not echo: some shells' echo expands backslashes in the configured types.
printf 'Node Condition Cleanup: Removing %s\n' "$(printf '%s\n' "$conditions" | tr '\n' ' ' | sed 's/ $//')"

nodes=$(kubectl get nodes -o jsonpath='{.items[*].metadata.name}')
node_count=$(echo "$nodes" | wc -w | tr -d ' ')
echo "Processing $node_count nodes (up to 5 in parallel)..."

# Runs in a background subshell, so its variables don't leak between nodes.
process_node() {
  node=$1
  MAX_RETRIES=3
  BASE_DELAY=0.1
  retry=0

  while true; do
    # The resourceVersion, then one line per condition type in the order of
    # .status.conditions (refetched on each retry to resolve conflicts). Only
    # stdout is read; warnings and errors on stderr go straight to the job log.
    if ! node_info=$(kubectl get node "$node" --ignore-not-found \
      -o jsonpath='{.metadata.resourceVersion}{"\n"}{range .status.conditions[*]}{.type}{"\n"}{end}'); then
      echo "⚠ $node: get failed"
      return 1
    fi
    # A node deleted since the listing has nothing left to clean up.
    if [ -z "$node_info" ]; then
      echo "- $node: deleted before cleanup, skipping"
      return 0
    fi

    resource_version=$(printf '%s\n' "$node_info" | sed -n 1p)
    types=$(printf '%s\n' "$node_info" | sed 1d)
    if [ -z "$types" ]; then
      if [ "$retry" -eq 0 ]; then
        echo "- $node: no conditions found"
      fi
      return 0
    fi

    # The index of each deprecated condition, highest first, so removing one
    # entry doesn't shift the ones still to remove. The configured types reach
    # awk through the environment, so they are compared exactly as configured.
    matches=$(printf '%s\n' "$types" | WANT="$conditions" awk '
      BEGIN { want = "\n" ENVIRON["WANT"] "\n" }
      index(want, "\n" $0 "\n") { m[++n] = NR - 1 }
      END { while (n > 0) print m[n--] }')
    if [ -z "$matches" ]; then
      return 0
    fi

    found=""
    found_count=0
    old_ifs=$IFS
    IFS='
'
    for condition in $conditions; do
      if printf '%s\n' "$types" | grep -qxF -e "$condition"; then
        found="$found $condition"
        found_count=$((found_count + 1))
      fi
    done
    IFS=$old_ifs

    # Remove only those entries. The resourceVersion makes the API server
    # reject the patch with a conflict if the node changed since the get, so
    # the indexes can't point at other entries; the retry starts from a fresh get.
    patch=$(echo "$matches" | awk -v rv="$resource_version" '
      BEGIN { printf "[{\"op\":\"replace\",\"path\":\"/metadata/resourceVersion\",\"value\":\"%s\"}", rv }
      { printf ",{\"op\":\"remove\",\"path\":\"/status/conditions/%d\"}", $1 }
      END { printf "]" }')

    if patch_output=$(kubectl patch node "$node" --type=json -p="$patch" \
      --subresource=status 2>&1); then
      printf '✓ %s: removed %s condition(s):%s\n' "$node" "$found_count" "$found"
      return 0
    fi

    # Check if this is a conflict error that warrants retry
    if printf '%s\n' "$patch_output" | grep -qi "conflict"; then
      retry=$((retry + 1))

      if [ "$retry" -lt "$MAX_RETRIES" ]; then
        delay=$(awk "BEGIN {print $BASE_DELAY * (2 ^ ($retry - 1))}")
        sleep "$delay"
        continue
      fi

      printf '⚠ %s: conflict persists after %s attempts - %s\n' "$node" "$MAX_RETRIES" "$patch_output"
      return 1
    fi

    # The node was deleted between the get and the patch: nothing left to clean up.
    if printf '%s\n' "$patch_output" | grep -q "^Error from server (NotFound):"; then
      echo "- $node: deleted before patch, skipping"
      return 0
    fi

    # Non-retriable error
    printf '⚠ %s: patch failed - %s\n' "$node" "$patch_output"
    return 1
  done
}

worker_pids=""
running=0
max_parallel=5
processed=0
failed=0

for node in $nodes; do
  process_node "$node" &
  worker_pids="$worker_pids $!"
  running=$((running + 1))
  processed=$((processed + 1))

  if [ "$running" -ge "$max_parallel" ]; then
    # Wait for the oldest worker, then drop it from the list.
    # shellcheck disable=SC2086 # split the PID list into the positional parameters
    set -- $worker_pids
    if ! wait "$1"; then
      failed=$((failed + 1))
    fi
    shift
    worker_pids="$*"
    running=$((running - 1))
  fi

  if [ $((processed % 10)) -eq 0 ]; then
    echo "[$processed/$node_count nodes started]"
  fi
done

# Waiting by PID retrieves the status even if the worker has already exited.
for pid in $worker_pids; do
  if ! wait "$pid"; then
    failed=$((failed + 1))
  fi
done

if [ "$failed" -gt 0 ]; then
  echo "Cleanup failed: $failed of $node_count nodes failed"
  exit 1
fi

echo "Cleanup completed for $node_count nodes"
