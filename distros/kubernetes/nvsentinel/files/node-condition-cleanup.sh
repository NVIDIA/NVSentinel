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

# Types are matched in the Go-quoted form kubectl prints (see below), which this
# script reproduces for printable characters and tabs only. A type with another
# control character (a line break, a carriage return, ...) could never match, so
# it fails the hook before anything is patched instead of being skipped silently.
if [ "$(printf '%s' "$DEPRECATED_CONDITIONS" | wc -c)" != \
  "$(printf '%s' "$DEPRECATED_CONDITIONS" | tr -d '\001-\010\012-\037\177' | wc -c)" ]; then
  echo "Invalid deprecated conditions: a condition type contains a control character other than a tab"
  exit 1
fi

# One condition type per line, kept exactly as configured.
conditions=$(printf '%s\n' "$DEPRECATED_CONDITIONS" | tr ',' '\n' | sed '/^$/d')
if [ -z "$conditions" ]; then
  echo "No deprecated conditions configured"
  exit 0
fi
# The same types Go-quoted, the way kubectl's printf "%q" prints a node's types
# below: backslash, double quote and tab escaped, then wrapped in quotes.
tab=$(printf '\t')
quoted_conditions=$(printf '%s\n' "$conditions" |
  sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e "s/$tab/\\\\t/g" -e 's/^/"/' -e 's/$/"/')

# printf, not echo: some shells' echo expands backslashes in the configured types.
printf 'Node Condition Cleanup: Removing %s\n' "$(printf '%s\n' "$conditions" | tr '\n' ' ' | sed 's/ $//')"

nodes=$(kubectl get nodes -o jsonpath='{.items[*].metadata.name}')
node_count=$(echo "$nodes" | wc -w | tr -d ' ')
echo "Processing $node_count nodes (up to 5 in parallel)..."

# Runs in a background subshell, so its variables don't leak between nodes.
process_node() {
  node=$1
  MAX_RETRIES=3
  retry=0

  while true; do
    # The resourceVersion, then each condition type in the order of
    # .status.conditions, Go-quoted (printf "%q"), so every type is exactly one
    # line even if it contains a line break (refetched on each retry). Only
    # stdout is read; warnings and errors on stderr go straight to the job log.
    if ! node_info=$(kubectl get node "$node" --ignore-not-found -o go-template='{{.metadata.resourceVersion}}{{"\n"}}{{range .status.conditions}}{{printf "%q" .type}}{{"\n"}}{{end}}'); then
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

    # "I <index>" for each deprecated condition, highest index first, so removing
    # one entry doesn't shift the ones still to remove, then "F <type>" for each
    # configured type that was found. Types are compared in their quoted form.
    result=$(printf '%s\n' "$types" | WANT="$conditions" WANT_QUOTED="$quoted_conditions" awk '
      BEGIN {
        n_want = split(ENVIRON["WANT_QUOTED"], quoted, "\n")
        split(ENVIRON["WANT"], plain, "\n")
        for (i = 1; i <= n_want; i++) wanted[quoted[i]] = 1
      }
      ($0 in wanted) { m[++n] = NR - 1; present[$0] = 1 }
      END {
        while (n > 0) print "I " m[n--]
        for (i = 1; i <= n_want; i++) if (quoted[i] in present) print "F " plain[i]
      }')
    matches=$(printf '%s\n' "$result" | sed -n 's/^I //p')
    if [ -z "$matches" ]; then
      return 0
    fi
    found_count=$(printf '%s\n' "$result" | awk '/^F / { n++ } END { print n + 0 }')
    found=$(printf '%s\n' "$result" | sed -n 's/^F / /p' | tr -d '\n')

    # Remove only those entries. The resourceVersion makes the API server
    # reject the patch if the node changed since the get, so the indexes can't
    # point at other entries; the retry below starts from a fresh get.
    patch=$(echo "$matches" | awk -v rv="$resource_version" '
      BEGIN { printf "[{\"op\":\"replace\",\"path\":\"/metadata/resourceVersion\",\"value\":\"%s\"}", rv }
      { printf ",{\"op\":\"remove\",\"path\":\"/status/conditions/%d\"}", $1 }
      END { printf "]" }')

    if patch_output=$(kubectl patch node "$node" --type=json -p="$patch" \
      --subresource=status 2>&1); then
      printf '✓ %s: removed %s condition(s):%s\n' "$node" "$found_count" "$found"
      return 0
    fi

    # The node was deleted between the get and the patch: nothing left to clean up.
    if printf '%s\n' "$patch_output" | grep -q "^Error from server (NotFound):"; then
      echo "- $node: deleted before patch, skipping"
      return 0
    fi

    # A missing permission is final, however busy the node is.
    if printf '%s\n' "$patch_output" | grep -q "^Error from server (Forbidden):"; then
      printf '⚠ %s: patch failed - %s\n' "$node" "$patch_output"
      return 1
    fi

    # A conflict means the node changed since the get. A patch built from a stale
    # get can also fail validation first (e.g. an index past the end after
    # another writer removed a condition), so any other failure is retried too
    # when the node's resourceVersion moved; otherwise it is final.
    changed=false
    conflict=false
    if printf '%s\n' "$patch_output" | grep -q "^Error from server (Conflict):"; then
      changed=true
      conflict=true
    elif current_version=$(kubectl get node "$node" --ignore-not-found \
      -o jsonpath='{.metadata.resourceVersion}' 2>/dev/null); then
      if [ -z "$current_version" ]; then
        echo "- $node: deleted before patch, skipping"
        return 0
      fi
      if [ "$current_version" != "$resource_version" ]; then
        changed=true
      fi
    fi

    if [ "$changed" = true ]; then
      retry=$((retry + 1))

      if [ "$retry" -lt "$MAX_RETRIES" ]; then
        # 0.1s, then 0.2s, as before
        if [ "$retry" -eq 1 ]; then sleep 0.1; else sleep 0.2; fi
        continue
      fi

      if [ "$conflict" = true ]; then
        printf '⚠ %s: conflict persists after %s attempts - %s\n' "$node" "$MAX_RETRIES" "$patch_output"
      else
        printf '⚠ %s: patch failed after %s attempts while the node kept changing - %s\n' "$node" "$MAX_RETRIES" "$patch_output"
      fi
      return 1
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
