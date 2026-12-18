// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package reconciler

import (
	"context"
	"math"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// The crash tests stop fault-quarantine at each crash point of a pass. A failed write or a lost reply stands for the
// crash. The restarted fault-quarantine finishes the step, with one session, one record and one ValidationRequest.

// fault-quarantine stops after the Node update of a start and before its record. The annotation is on the Node, and
// no session holds the node. After the restart, step 1 records the start once (ADR-067, "The passes").
func TestNodeStoreLoop_CrashAfterStartNodeUpdate_RecordsTheSessionOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	node := scenarioNode(t, "crash-start")
	rules := sessionEndRules()

	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	writes.Fail.Store(math.MaxInt32)

	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules, Faults: []*testutils.Faults{writes}})

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0")))
	require.Eventually(t, func() bool { return writes.Count(http.MethodPatch) > 0 },
		eventuallyTimeout, eventuallyPollInterval, "the record of the start fails")

	n := getTestNode(ctx, t, node)
	require.True(t, n.Spec.Unschedulable, "the Node update of the start comes before its record")
	require.True(t, scenarioIsAnnotated(n))
	require.Nil(t, s.section(node), "no session holds the node")

	s.restart(t, nodeStoreOptions{TomlConfig: rules})

	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the restart records the start")

	assert.True(t, getTestNode(ctx, t, node).Spec.Unschedulable)
	assert.ElementsMatch(t, scenarioFaultIDs(t, s, node), scenarioEntryIDs(node), "the annotation has the fault once")
}

// An uncordon cancels session 1. Then fault-quarantine stops after the Node update of the next start and before its
// record, and the operator uncordons the node before the restart. The recorded cancel does not cover the fault of the
// new annotation. So the restart records Cancelled with the next session number and reportAgainUpTo at Latest, cleans
// the node, and never cordons it again. No recorded session holds the node, so the cancel takes the next session
// number.
func TestNodeStoreLoop_CrashAfterStartThenUncordon_CancelsAndNeverCordons(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	node := scenarioNode(t, "crash-uncordon")
	rules := cordonOnFatalXidRules()
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules, Faults: []*testutils.Faults{writes}})

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0")))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the first fault starts session 1")

	updateTestNode(ctx, t, node, uncordonTestNode)

	first := scenarioSeq(t, s, node)
	require.Eventually(t, scenarioSectionIs(s, node, scenarioCancelled(1, first)),
		eventuallyTimeout, eventuallyPollInterval, "the uncordon cancels session 1")
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool { return !scenarioIsAnnotated(n) }),
		eventuallyTimeout, eventuallyPollInterval, "the cancel removes the annotations")

	writes.Fail.Store(math.MaxInt32)
	tries := writes.Count(http.MethodPatch)
	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("1")))
	require.Eventually(t, func() bool { return writes.Count(http.MethodPatch) > tries },
		eventuallyTimeout, eventuallyPollInterval, "the record of the second start fails")

	n := getTestNode(ctx, t, node)
	require.True(t, n.Spec.Unschedulable, "the Node update of the second start comes before its record")
	require.True(t, scenarioIsAnnotated(n))

	s.stop()
	updateTestNode(ctx, t, node, uncordonTestNode)
	s.restart(t, nodeStoreOptions{TomlConfig: rules})

	latest := scenarioSeq(t, s, node)
	require.Greater(t, latest, first)
	require.Eventually(t, scenarioSectionIs(s, node, scenarioCancelled(2, latest)),
		eventuallyTimeout, eventuallyPollInterval, "the restart records the cancel with the next session number")
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool { return !scenarioIsAnnotated(n) }),
		eventuallyTimeout, eventuallyPollInterval, "the cancel removes the annotations")

	// A fault that no rule matches queues the node, so a pass runs with both GPU faults open. The control node comes
	// after it in the queue.
	s.apply(t, scenarioUnhealthy(node, scenarioCheck("ScenarioUnmatched"), scenarioGPU("2")))
	scenarioControl(t, s)

	require.Never(t, scenarioNodeIs(node, func(n *corev1.Node) bool {
		return n.Spec.Unschedulable || scenarioIsAnnotated(n)
	}), neverTimeout, neverPollInterval, "the cancelled faults count only from their next report")
	assert.Equal(t, new(scenarioCancelled(2, latest)), s.section(node))
}

// fault-quarantine stops after it creates the ValidationRequest and before the release update, so the annotations
// stay. After the restart, the same decision creates the request again. The name of the request comes from the IDs of
// the faults, so the API server already has it. One request exists (ADR-067 safety rule "Safe restarts"). At the
// restart, the quarantined node has no open fault, as after a clear while fault-quarantine is stopped. Only the first
// list of the NodeHealth objects queues the node.
func TestNodeStoreLoop_CrashAfterValidationRequest_CreatesOneRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	scenarioDeleteValidationRequests(t)

	node := scenarioNode(t, "crash-validation")
	rules := scenarioValidationRules()
	patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules, Faults: []*testutils.Faults{patches}})
	gpu0 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}

	s.apply(t, scenarioUnhealthy(node, gpu0...))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the fault quarantines the node")
	s.seedDrain(t, node, scenarioDrained(1))

	patches.Fail.Store(math.MaxInt32)
	tries := patches.Count(http.MethodPatch)
	s.apply(t, scenarioHealthy(node, gpu0...))
	require.Eventually(t, func() bool {
		return patches.Count(http.MethodPatch) > tries && scenarioRequested(node)
	}, eventuallyTimeout, eventuallyPollInterval, "the release creates the request, and then its Node update fails")
	require.Len(t, listValidationRequestTests(ctx, t, node), 1, "the release creates one request")
	require.True(t, scenarioIsAnnotated(getTestNode(ctx, t, node)), "the annotations stay")
	require.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node))

	s.restart(t, nodeStoreOptions{TomlConfig: rules})

	require.Eventually(t, scenarioSectionIs(s, node, scenarioReleased(1, scenarioSeq(t, s, node))),
		eventuallyTimeout, eventuallyPollInterval, "the restart releases the node")

	assert.Equal(t, [][]string{{"dcgm-diag-test"}}, listValidationRequestTests(ctx, t, node),
		"one ValidationRequest exists for the node")

	n := getTestNode(ctx, t, node)
	assert.True(t, n.Spec.Unschedulable, "the ValidationRequest keeps the cordon")
	assert.False(t, scenarioIsAnnotated(n))
}

// fault-quarantine stops after the release update and before its record. The annotation is gone, and the session is
// still Quarantined. After the restart, step 1 records Released (ADR-067, "The passes"), which raises endedUpTo.
func TestNodeStoreLoop_CrashAfterReleaseNodeUpdate_RecordsReleased(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	node := scenarioNode(t, "crash-release")
	rules := sessionEndRules()
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules, Faults: []*testutils.Faults{writes}})
	gpu0 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}

	s.apply(t, scenarioUnhealthy(node, gpu0...))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the fault quarantines the node")

	writes.Fail.Store(math.MaxInt32)
	tries := writes.Count(http.MethodPatch)
	s.apply(t, scenarioHealthy(node, gpu0...))
	require.Eventually(t, func() bool { return writes.Count(http.MethodPatch) > tries },
		eventuallyTimeout, eventuallyPollInterval, "the record of the release fails")

	n := getTestNode(ctx, t, node)
	require.False(t, n.Spec.Unschedulable, "the release update comes before its record")
	require.False(t, scenarioIsAnnotated(n))
	require.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node))

	s.restart(t, nodeStoreOptions{TomlConfig: rules})

	require.Eventually(t, scenarioSectionIs(s, node, scenarioReleased(1, scenarioSeq(t, s, node))),
		eventuallyTimeout, eventuallyPollInterval, "the restart records Released")

	n = getTestNode(ctx, t, node)
	assert.False(t, n.Spec.Unschedulable)
	assert.False(t, nodeHasTaint(n, sessionEndTaintKey))
	assert.False(t, scenarioIsAnnotated(n))
}

// fault-quarantine stops after it records a cancel and before it removes its annotations (ADR-067, "Rules for every
// write"). Then the operator cordons the node again. The recorded cancel covers the annotation, so the restart only
// removes the annotations. It records no second cancel, and it keeps the cordon of the operator.
func TestNodeStoreLoop_CrashAfterCancelRecord_CleansWithoutASecondRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	node := scenarioNode(t, "crash-cancel")
	rules := sessionEndRules()
	patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules, Faults: []*testutils.Faults{patches}})

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0")))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the fault quarantines the node")

	patches.Fail.Store(math.MaxInt32)
	tries := patches.Count(http.MethodPatch)
	updateTestNode(ctx, t, node, uncordonTestNode)

	cancelled := scenarioCancelled(1, scenarioSeq(t, s, node))
	require.Eventually(t, func() bool { return patches.Count(http.MethodPatch) > tries },
		eventuallyTimeout, eventuallyPollInterval, "the cleanup after the record fails")
	require.Equal(t, &cancelled, s.section(node), "the record of the cancel comes before the cleanup")
	require.True(t, scenarioIsAnnotated(getTestNode(ctx, t, node)))

	s.stop()
	updateTestNode(ctx, t, node, func(n *corev1.Node) { n.Spec.Unschedulable = true })
	s.restart(t, nodeStoreOptions{TomlConfig: rules})

	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool { return !scenarioIsAnnotated(n) }),
		eventuallyTimeout, eventuallyPollInterval, "the restart removes the annotations")
	assert.Equal(t, &cancelled, s.section(node), "the restart records no second cancel")

	n := getTestNode(ctx, t, node)
	assert.True(t, n.Spec.Unschedulable, "fault-quarantine keeps the cordon of the operator")
	assert.Equal(t, common.QuarantinedNodeUncordonedManuallyAnnotationValue,
		n.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey])
}

// The reply of a Node update is lost after the API server applied the update. The update changes the taints and
// the cordon, so it carries the resourceVersion of the Node. The retry gets a conflict, reads the Node again, finds
// the change and writes nothing more. A restart then finds nothing to do: one session, one key and one taint for each
// fault.
func TestNodeStoreLoop_LostNodePatchReply_AppliesOnce(t *testing.T) {
	tests := []struct {
		name string
		// before is the check of a fault that starts the session before the lost reply. Empty starts no session.
		before string
		taints []config.Taint
	}{
		{name: "start of a session", taints: []config.Taint{scenarioNICTaint}},
		{name: "join of a session", before: "GpuFault", taints: []config.Taint{scenarioGPUTaint, scenarioNICTaint}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
			defer cancel()

			node := scenarioNode(t, "crash-reply")
			rules := sessionActionsTestConfig(true)
			patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
			s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules, Faults: []*testutils.Faults{patches}})

			if tt.before != "" {
				s.apply(t, scenarioUnhealthy(node, scenarioCheck(tt.before), scenarioGPU("0")))
				require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
					eventuallyTimeout, eventuallyPollInterval, "the first fault starts the session")
			}

			patches.Drop.Store(1)
			s.apply(t, scenarioUnhealthy(node, scenarioCheck("NicFault"), scenarioGPU("1")))

			require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
				eventuallyTimeout, eventuallyPollInterval, "session 1 holds the node")
			require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool {
				return n.Spec.Unschedulable && nodeHasTaint(n, scenarioNICTaint.Key)
			}), eventuallyTimeout, eventuallyPollInterval, "the update with the lost reply applies the NIC fault")
			require.Zero(t, patches.Drop.Load(), "the reply of the Node update is lost")
			require.Eventually(t, func() bool {
				return getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, node) == 1
			}, eventuallyTimeout, eventuallyPollInterval, "the gauge counts the node before a restart sets it again")

			s.restart(t, nodeStoreOptions{TomlConfig: rules})
			scenarioControl(t, s)

			n := getTestNode(ctx, t, node)
			assert.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node), "one session holds the node")
			assert.Len(t, scenarioEntries(node), len(tt.taints), "one key for each fault")
			assert.ElementsMatch(t, tt.taints, sessionAppliedTaints(t, n), "the annotation lists each taint once")

			// The API server taints each new Node node.kubernetes.io/not-ready, so only the taints of the rules count.
			var onNode []config.Taint

			for _, taint := range n.Spec.Taints {
				if taint.Key == scenarioGPUTaint.Key || taint.Key == scenarioNICTaint.Key {
					onNode = append(onNode, config.Taint{Key: taint.Key, Value: taint.Value, Effect: string(taint.Effect)})
				}
			}

			assert.ElementsMatch(t, tt.taints, onNode, "the Node has each taint once")
		})
	}
}

// The CREATE sweep fails at its second write, so the start fails and the cursor stays CREATE. The next start sweeps
// again and writes the request of each node, as the Known limit of resetForCreate says.
func TestNodeStoreLoop_CreateCursor_SweepsAgainAfterAFailedWrite(t *testing.T) {
	nodes := []string{scenarioNode(t, "crash-sweep"), scenarioNode(t, "crash-sweep")}
	rules := sessionEndRules()
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules})
	s.stop()

	s.apply(t, scenarioUnhealthy(nodes[0], scenarioCheck("GpuXidError"), scenarioGPU("0")),
		scenarioUnhealthy(nodes[1], scenarioCheck("GpuXidError"), scenarioGPU("0")))
	scenarioSetBreaker(t, scenarioBreakerName(t), breaker.StateClosed, breaker.CursorModeCreate)

	// The breaker never trips by itself in this test.
	cb := &breaker.Config{Window: 5 * time.Minute, TripMaxCordonedNodes: 100}

	var writes, failed atomic.Int32

	failSecondWrite := func(next http.RoundTripper) http.RoundTripper {
		return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
			sweep := req.Method == http.MethodPatch &&
				(req.URL.Path == scenarioStatusPath(nodes[0]) || req.URL.Path == scenarioStatusPath(nodes[1]))
			if !sweep || writes.Add(1) != 2 {
				return next.RoundTrip(req)
			}

			failed.Add(1)

			_ = req.Body.Close()

			return scenarioErrorResponse(req, http.StatusInternalServerError)
		})
	}

	run := scenarioLaunch(t, s, nodeStoreOptions{TomlConfig: rules, Breaker: cb, Wrap: failSecondWrite})

	require.Eventually(t, run.ended, eventuallyTimeout, eventuallyPollInterval, "the failed sweep ends the start")
	require.Error(t, run.err)
	require.EqualValues(t, 1, failed.Load(), "the second write of the sweep fails, and Start returns: %v", run.err)
	assert.Equal(t, string(breaker.CursorModeCreate), scenarioBreakerData(scenarioBreakerName(t))["cursor"],
		"the cursor stays CREATE")

	// requested reports whether the report-again request of fault-quarantine covers each open fault of node.
	requested := func(node string) bool {
		object := scenarioObject(t, s, node)

		return object != nil && object.Status.FaultQuarantine != nil &&
			object.Status.FaultQuarantine.ReportAgainUpTo == object.Spec.Seq
	}

	written := 0

	for _, node := range nodes {
		if requested(node) {
			written++
		}
	}

	assert.Equal(t, 1, written, "the sweep writes the request of one node before it fails")

	s.restart(t, nodeStoreOptions{TomlConfig: rules, Breaker: cb})

	assert.Equal(t, string(breaker.CursorModeResume), scenarioBreakerData(scenarioBreakerName(t))["cursor"])

	for _, node := range nodes {
		assert.True(t, requested(node), "the next start writes the request of node %s", node)
	}
}
