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

# Checks files/node-condition-cleanup.sh with a stubbed kubectl: the exit status, the
# summary lines and the JSON patch it sends. The script runs with sh (POSIX, no bash
# and no jq, like in the alpine/kubectl image); set SH to try another shell, e.g.
# SH="busybox sh".
#
# Run by `make helm-test` (and therefore by the helm-charts job in lint-test.yml), so it is
# exercised on every PR that runs the chart tests.
#
# Usage: node-condition-cleanup_test.sh

set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../files" && pwd)/node-condition-cleanup.sh"
SH="${SH:-sh}"
STUB_DIR="$(mktemp -d)"
export STUB_DIR
trap 'rm -rf "$STUB_DIR"' EXIT

# Stub kubectl: three nodes at resourceVersion 7, each with the condition types in TYPES
# (default "Ready Old"). Every patch is appended to $STUB_DIR/patches as "<node> <patch>".
# A patch fails for the nodes listed in FAIL_NODES (space separated); with PATCH_ERR=notfound
# the failure is a NotFound (node deleted mid-run), with PATCH_ERR=conflict it is a Conflict
# on the first patch of that node only. A get fails for the nodes in GET_FAIL_NODES, with
# GET_ERR=notfound for a NotFound (silent success under --ignore-not-found, as in kubectl)
# and a Forbidden error otherwise. With GET_WARN set, a successful get also writes a server
# warning to stderr. NODES overrides the node list.
cat > "$STUB_DIR/kubectl" <<'STUB'
#!/bin/sh
case "$1" in
get)
  if [ "$2" = "nodes" ]; then
    echo "${NODES:-node-a node-b node-c}"
  else
    for n in $GET_FAIL_NODES; do
      if [ "$3" = "$n" ]; then
        if [ "$GET_ERR" = "notfound" ]; then
          case " $* " in *" --ignore-not-found "*) exit 0 ;; esac
          echo "Error from server (NotFound): nodes \"$n\" not found" >&2
        else
          echo "Error from server (Forbidden): nodes \"$n\" is forbidden" >&2
        fi
        exit 1
      fi
    done
    if [ -n "$GET_WARN" ]; then
      echo "Warning: v1 Node is deprecated" >&2
    fi
    echo 7
    for t in ${TYPES:-Ready Old}; do
      printf '%s\n' "$t"
    done
  fi
  ;;
patch)
  # kubectl patch node <name> --type=json -p=<patch> --subresource=status
  echo "$3 ${5#-p=}" >> "$STUB_DIR/patches"
  for n in $FAIL_NODES; do
    if [ "$3" = "$n" ]; then
      if [ "$PATCH_ERR" = "notfound" ]; then
        echo "Error from server (NotFound): nodes \"$n\" not found" >&2
        exit 1
      elif [ "$PATCH_ERR" = "conflict" ]; then
        if mkdir "$STUB_DIR/conflicted-$n" 2>/dev/null; then
          echo "Error from server (Conflict): Operation cannot be fulfilled on nodes \"$n\": the object has been modified; please apply your changes to the latest version and try again" >&2
          exit 1
        fi
      else
        echo "Error from server (Forbidden): nodes/status \"$n\" is forbidden" >&2
        exit 1
      fi
    fi
  done
  ;;
esac
STUB
chmod +x "$STUB_DIR/kubectl"

run_cleanup() {
  rm -rf "$STUB_DIR/patches" "$STUB_DIR"/conflicted-*
  PATH="$STUB_DIR:$PATH" DEPRECATED_CONDITIONS="${DEPRECATED:-Old}" FAIL_NODES="$1" \
    GET_FAIL_NODES="${2:-}" GET_ERR="${GET_ERR:-}" GET_WARN="${GET_WARN:-}" \
    NODES="${NODES:-}" PATCH_ERR="${PATCH_ERR:-}" TYPES="${TYPES:-}" $SH "$SCRIPT"
}

fail() {
  echo "FAIL: $1"
  echo "$output"
  exit 1
}

status=0
output=$(run_cleanup "") || status=$?
[ "$status" -eq 0 ] || fail "expected exit 0 when every node is patched, got $status"
# Only the deprecated entry is removed, guarded by the resourceVersion read with it.
expected='node-a [{"op":"replace","path":"/metadata/resourceVersion","value":"7"},{"op":"remove","path":"/status/conditions/1"}]'
grep -qxF "$expected" "$STUB_DIR/patches" || fail "expected the patch $expected, got $(cat "$STUB_DIR/patches")"

# Several deprecated conditions are removed from the highest index down, so the earlier
# removals don't shift the later ones; other types, including ones that only share a
# prefix, are kept.
status=0
output=$(DEPRECATED="OldA,OldB" TYPES="OldB Ready OldAX OldA Keep" NODES="node-a" run_cleanup "") || status=$?
expected='node-a [{"op":"replace","path":"/metadata/resourceVersion","value":"7"},{"op":"remove","path":"/status/conditions/3"},{"op":"remove","path":"/status/conditions/0"}]'
if [ "$status" -ne 0 ] || ! grep -qxF "$expected" "$STUB_DIR/patches" ||
  ! grep -q "node-a: removed 2 condition(s): OldA OldB" <<< "$output"; then
  fail "expected one patch removing indexes 3 and 0 (status $status), got $(cat "$STUB_DIR/patches")"
fi

# A node without any deprecated condition is not patched.
status=0
output=$(TYPES="Ready" run_cleanup "") || status=$?
if [ "$status" -ne 0 ] || [ -e "$STUB_DIR/patches" ]; then
  fail "expected no patch when no node has a deprecated condition (status $status)"
fi

# Types are matched exactly as configured: a leading dash is not read as a grep option and
# an underscore or a backslash is not special.
status=0
output=$(DEPRECATED='-Dash,Old_A,Back\tick' TYPES='Ready -Dash Old_A OldA Back\tick' NODES="node-a" run_cleanup "") || status=$?
expected='node-a [{"op":"replace","path":"/metadata/resourceVersion","value":"7"},{"op":"remove","path":"/status/conditions/4"},{"op":"remove","path":"/status/conditions/2"},{"op":"remove","path":"/status/conditions/1"}]'
if [ "$status" -ne 0 ] || ! grep -qxF "$expected" "$STUB_DIR/patches" ||
  ! grep -qF 'node-a: removed 3 condition(s): -Dash Old_A Back\tick' <<< "$output"; then
  fail "expected indexes 4, 2 and 1 removed (status $status), got $(cat "$STUB_DIR/patches" 2>/dev/null)"
fi

status=0
output=$(run_cleanup "node-b") || status=$?
[ "$status" -ne 0 ] || fail "expected a non-zero exit when a node patch fails"
grep -q "1 of 3 nodes failed" <<< "$output" || fail "expected the failure summary '1 of 3 nodes failed'"

status=0
output=$(run_cleanup "node-a node-b node-c") || status=$?
if [ "$status" -eq 0 ] || ! grep -q "3 of 3 nodes failed" <<< "$output"; then
  fail "expected exit 1 and '3 of 3 nodes failed' when every patch fails (status $status)"
fi

# A conflict (the node changed since the get) is retried with a fresh get.
status=0
output=$(PATCH_ERR=conflict run_cleanup "node-b") || status=$?
if [ "$status" -ne 0 ] || [ "$(grep -c '^node-b ' "$STUB_DIR/patches")" -ne 2 ]; then
  fail "expected exit 0 and two patches for node-b after one conflict (status $status)"
fi

# A node deleted between the get and the patch must not fail the hook.
status=0
output=$(PATCH_ERR=notfound run_cleanup "node-b") || status=$?
[ "$status" -eq 0 ] || fail "expected exit 0 when a node disappears before the patch, got $status"

# A node already gone at get time is skipped too.
status=0
output=$(GET_ERR=notfound run_cleanup "" "node-b") || status=$?
[ "$status" -eq 0 ] || fail "expected exit 0 when a node disappears before the get, got $status"

# A get that fails for any other reason (e.g. RBAC) must fail the hook, not read as "no conditions".
status=0
output=$(run_cleanup "" "node-b") || status=$?
if [ "$status" -eq 0 ] || ! grep -q "1 of 3 nodes failed" <<< "$output"; then
  fail "expected exit 1 and '1 of 3 nodes failed' when a get is forbidden (status $status)"
fi

# A warning on stderr from a successful get must not be mixed into the condition types.
status=0
output=$(GET_WARN=1 run_cleanup "") || status=$?
if [ "$status" -ne 0 ] || [ "$(grep -c "removed 1 condition" <<< "$output")" -ne 3 ]; then
  fail "expected all three nodes cleaned when get emits a warning (status $status)"
fi

# A node whose name contains "notfound" must not turn a Forbidden patch into a skip.
status=0
output=$(NODES="worker-notfound" run_cleanup "worker-notfound") || status=$?
if [ "$status" -eq 0 ] || ! grep -q "1 of 1 nodes failed" <<< "$output"; then
  fail "expected exit 1 when patching 'worker-notfound' is forbidden (status $status)"
fi

# Delay the first wait so workers can finish before their statuses are collected. wait is
# a regular built-in, so a function of the same name runs instead; the script is sourced
# so the function is defined in its shell.
status=0
output=$(
  rm -rf "$STUB_DIR/patches"
  # shellcheck disable=SC2016 # expanded by the inner shell
  PATH="$STUB_DIR:$PATH" DEPRECATED_CONDITIONS="Old" FAIL_NODES="" GET_FAIL_NODES="" GET_ERR="" \
    GET_WARN="" NODES="" PATCH_ERR="" TYPES="" $SH -c '
    wait() {
      if [ -z "${WAIT_DELAYED:-}" ]; then
        WAIT_DELAYED=1
        sleep 1
      fi
      command wait "$@"
    }
    . "$1"' sh "$SCRIPT"
) || status=$?
if [ "$status" -ne 0 ] || ! grep -q "Cleanup completed for 3 nodes" <<< "$output"; then
  fail "expected all three successful workers to be collected (status $status)"
fi

echo "PASS"
