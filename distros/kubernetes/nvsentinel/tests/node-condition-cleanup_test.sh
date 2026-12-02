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
# (default "Ready Old"), printed Go-quoted one per line like kubectl's printf "%q" does.
# TYPES_RAW replaces them with lines copied from a real kubectl (e.g. "X\nOldA" for a type
# that contains a line break, "" for an empty type). Every patch is
# appended to $STUB_DIR/patches as "<node> <patch>". A patch fails for the nodes listed in
# FAIL_NODES (space separated); with PATCH_ERR=notfound the failure is a NotFound (node
# deleted mid-run), with PATCH_ERR=conflict it is a Conflict on the first patch of that node
# only, with PATCH_ERR=invalid it is the API server's validation error for a stale index on
# the first patch only, after which the node is at resourceVersion 8 (another writer removed
# a condition), with PATCH_ERR=invalid-same it is that error every time while the node
# stays at 7, with PATCH_ERR=invalid-moving it is that error every time and the node moves
# to a new resourceVersion each time, with PATCH_ERR=invalid-gone it is that error and
# the node is deleted right after it, and with PATCH_ERR=forbidden-moving it is a Forbidden
# while the node moves to a new resourceVersion each time, and with PATCH_ERR=internal it is
# a server error that names the node. A get fails for the nodes in GET_FAIL_NODES, with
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
    if [ -e "$STUB_DIR/gone-$3" ]; then
      case " $* " in *" --ignore-not-found "*) exit 0 ;; esac
      echo "Error from server (NotFound): nodes \"$3\" not found" >&2
      exit 1
    fi
    rv=7
    [ -e "$STUB_DIR/changed-$3" ] && rv=8
    [ -e "$STUB_DIR/moves-$3" ] && rv=$((10 + $(wc -l < "$STUB_DIR/moves-$3")))
    case " $* " in
      *" -o go-template="*)
        echo "$rv"
        if [ -n "$TYPES_RAW" ]; then
          printf '%s\n' "$TYPES_RAW"
        else
          for t in ${TYPES:-Ready Old}; do
            printf '%s\n' "$t" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/^/"/' -e 's/$/"/'
          done
        fi
        ;;
      *) echo "$rv" ;;
    esac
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
      elif [ "$PATCH_ERR" = "internal" ]; then
        echo "Error from server (InternalError): Internal error occurred: nodes \"$n\" could not be patched" >&2
        exit 1
      elif [ "$PATCH_ERR" = "forbidden-moving" ]; then
        echo x >> "$STUB_DIR/moves-$n"
        echo "Error from server (Forbidden): nodes/status \"$n\" is forbidden" >&2
        exit 1
      elif [ "$PATCH_ERR" = "invalid-moving" ] || [ "$PATCH_ERR" = "invalid-gone" ]; then
        echo x >> "$STUB_DIR/moves-$n"
        [ "$PATCH_ERR" = "invalid-gone" ] && : > "$STUB_DIR/gone-$n"
        echo "The request is invalid: the server rejected our request due to an error in our request" >&2
        exit 1
      elif [ "$PATCH_ERR" = "invalid" ] || [ "$PATCH_ERR" = "invalid-same" ]; then
        if [ "$PATCH_ERR" = "invalid-same" ] || mkdir "$STUB_DIR/changed-$n" 2>/dev/null; then
          echo "The request is invalid: the server rejected our request due to an error in our request" >&2
          exit 1
        fi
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
  rm -rf "$STUB_DIR/patches" "$STUB_DIR"/conflicted-* "$STUB_DIR"/changed-* "$STUB_DIR"/moves-* \
    "$STUB_DIR"/gone-*
  PATH="$STUB_DIR:$PATH" DEPRECATED_CONDITIONS="${DEPRECATED:-Old}" FAIL_NODES="$1" \
    GET_FAIL_NODES="${2:-}" GET_ERR="${GET_ERR:-}" GET_WARN="${GET_WARN:-}" \
    NODES="${NODES:-}" PATCH_ERR="${PATCH_ERR:-}" TYPES="${TYPES:-}" \
    TYPES_RAW="${TYPES_RAW:-}" $SH "$SCRIPT"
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

# Another writer removed a condition after the get, so the stale index fails validation
# (not a Conflict); the resourceVersion moved, so the node is retried from a fresh get.
status=0
output=$(PATCH_ERR=invalid run_cleanup "node-b") || status=$?
if [ "$status" -ne 0 ] || [ "$(grep -c '^node-b ' "$STUB_DIR/patches")" -ne 2 ] ||
  ! grep -qF 'node-b [{"op":"replace","path":"/metadata/resourceVersion","value":"8"}' "$STUB_DIR/patches"; then
  fail "expected exit 0 and a second patch for node-b at resourceVersion 8 (status $status)"
fi

# The same error while the node did not change is final.
status=0
output=$(PATCH_ERR=invalid-same run_cleanup "node-b") || status=$?
if [ "$status" -eq 0 ] || [ "$(grep -c '^node-b ' "$STUB_DIR/patches")" -ne 1 ] ||
  ! grep -q "1 of 3 nodes failed" <<< "$output"; then
  fail "expected exit 1 after one patch for node-b when the node did not change (status $status)"
fi

# Types are compared whole, as kubectl prints them Go-quoted: a type with a line break
# ("X\nOldA"), an empty type and a type that contains a quote are not split or matched by
# accident, and the indexes after them stay right. These lines are what kubectl printed for
# such a node.
status=0
output=$(DEPRECATED='OldA,Back\tick' TYPES_RAW='"Ready"
"X\nOldA"
"Q\"OldA"
""
"OldA"
"Back\\tick"
"Keep"' NODES="node-a" run_cleanup "") || status=$?
expected='node-a [{"op":"replace","path":"/metadata/resourceVersion","value":"7"},{"op":"remove","path":"/status/conditions/5"},{"op":"remove","path":"/status/conditions/4"}]'
if [ "$status" -ne 0 ] || ! grep -qxF "$expected" "$STUB_DIR/patches" ||
  ! grep -qF 'node-a: removed 2 condition(s): OldA Back\tick' <<< "$output"; then
  fail "expected only indexes 5 and 4 removed (status $status), got $(cat "$STUB_DIR/patches" 2>/dev/null)"
fi

# A real tab and a real double quote in a configured type are quoted the way kubectl prints
# them ("Tab\there", "Q\"x"), so those types match and nothing else does.
tab=$(printf '\t')
status=0
output=$(DEPRECATED="Tab${tab}here,Q\"x" TYPES_RAW='"Ready"
"Tab here"
"Tab\there"
"Qx"
"Q\"x"' NODES="node-a" run_cleanup "") || status=$?
expected='node-a [{"op":"replace","path":"/metadata/resourceVersion","value":"7"},{"op":"remove","path":"/status/conditions/4"},{"op":"remove","path":"/status/conditions/2"}]'
if [ "$status" -ne 0 ] || ! grep -qxF "$expected" "$STUB_DIR/patches"; then
  fail "expected indexes 4 and 2 removed for a tab and a quote (status $status), got $(cat "$STUB_DIR/patches" 2>/dev/null)"
fi

# Another control character in a configured type (here a carriage return) could never match
# kubectl's quoted output, so it fails the hook before anything is patched.
status=0
output=$(DEPRECATED="Old$(printf '\r')" run_cleanup "") || status=$?
if [ "$status" -eq 0 ] || [ -e "$STUB_DIR/patches" ] || ! grep -q "control character" <<< "$output"; then
  fail "expected exit 1 and no patch for a configured type with a carriage return (status $status)"
fi

# A configured condition type with a line break fails the hook before anything is patched.
status=0
output=$(DEPRECATED="Old
Ready" run_cleanup "") || status=$?
if [ "$status" -eq 0 ] || [ -e "$STUB_DIR/patches" ]; then
  fail "expected exit 1 and no patch for a configured type with a line break (status $status)"
fi

# A node deleted between a failed patch and the refetch of its resourceVersion is skipped.
status=0
output=$(PATCH_ERR=invalid-gone run_cleanup "node-b") || status=$?
if [ "$status" -ne 0 ] || ! grep -q "node-b: deleted before patch, skipping" <<< "$output"; then
  fail "expected exit 0 and a skip when node-b is deleted after its failed patch (status $status)"
fi

# A non-conflict error while the node keeps changing gives up after 3 attempts and says so,
# without calling it a conflict.
status=0
output=$(PATCH_ERR=invalid-moving run_cleanup "node-b") || status=$?
if [ "$status" -eq 0 ] || [ "$(grep -c '^node-b ' "$STUB_DIR/patches")" -ne 3 ] ||
  ! grep -q "node-b: patch failed after 3 attempts while the node kept changing" <<< "$output"; then
  fail "expected exit 1 after 3 patches for node-b and the 'kept changing' message (status $status)"
fi

# A missing permission is final even when the node keeps changing: one patch, no retry.
status=0
output=$(PATCH_ERR=forbidden-moving run_cleanup "node-b") || status=$?
if [ "$status" -eq 0 ] || [ "$(grep -c '^node-b ' "$STUB_DIR/patches")" -ne 1 ] ||
  ! grep -q "node-b: patch failed - Error from server (Forbidden)" <<< "$output"; then
  fail "expected exit 1 after one patch for node-b when it is forbidden on a busy node (status $status)"
fi

# A node whose name contains "conflict" must not turn another error into a conflict retry.
status=0
output=$(PATCH_ERR=internal NODES="gpu-conflict-7" run_cleanup "gpu-conflict-7") || status=$?
if [ "$status" -eq 0 ] || [ "$(grep -c '^gpu-conflict-7 ' "$STUB_DIR/patches")" -ne 1 ] ||
  grep -q "conflict persists" <<< "$output"; then
  fail "expected exit 1 after one patch for 'gpu-conflict-7' without a conflict retry (status $status)"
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
    GET_WARN="" NODES="" PATCH_ERR="" TYPES="" TYPES_RAW="" $SH -c '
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
