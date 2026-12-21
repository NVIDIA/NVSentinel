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
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// A start of a quarantine is one Node update (ADR-067 step 2). The update applies the cordon, the taints, the labels
// and the annotations. It also removes the markers of an earlier manual uncordon and untaint. Then fault-quarantine
// records session 1. Each annotation entry has the ID of its fault: the UID of the object, a dash and the seq of the
// fault.
func TestNodeStoreLoop_MatchingFaults_QuarantineInOneNodeUpdate(t *testing.T) {
	tests := []struct {
		name   string
		faults func(node string) []*protos.HealthEvent
		taints []config.Taint
	}{
		{
			name: "one fault",
			faults: func(node string) []*protos.HealthEvent {
				return []*protos.HealthEvent{scenarioUnhealthy(node, scenarioCheck("NicFault"), scenarioGPU("1"))}
			},
			taints: []config.Taint{scenarioNICTaint},
		},
		{
			name: "two faults in one write",
			faults: func(node string) []*protos.HealthEvent {
				return []*protos.HealthEvent{
					scenarioUnhealthy(node, scenarioCheck("GpuFault"), scenarioGPU("0")),
					scenarioUnhealthy(node, scenarioCheck("NicFault"), scenarioGPU("1")),
				}
			},
			taints: []config.Taint{scenarioGPUTaint, scenarioNICTaint},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
			defer cancel()

			node := "start-" + generateShortTestID()
			createE2ETestNode(ctx, t, node, map[string]string{
				common.QuarantinedNodeUncordonedManuallyAnnotationKey:  common.QuarantinedNodeUncordonedManuallyAnnotationValue,
				common.QuarantinedNodeIsUntaintedManuallyAnnotationKey: common.QuarantinedNodeIsUntaintedManuallyAnnotationValue,
			}, nil, nil, false)
			scenarioDeleteAtEnd(t, node)

			patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
			s := startNodeStore(t, nodeStoreOptions{
				TomlConfig: sessionActionsTestConfig(true), Faults: []*testutils.Faults{patches},
			})

			s.apply(t, tt.faults(node)...)

			require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
				eventuallyTimeout, eventuallyPollInterval, "fault-quarantine records session 1")

			n := getTestNode(ctx, t, node)
			assert.Equal(t, 1, patches.Count(http.MethodPatch), "one Node update applies the faults of the pass")
			assert.True(t, n.Spec.Unschedulable)
			verifyAppliedTaintsAnnotation(t, n, tt.taints)
			verifyNodeTaintsMatch(t, n, tt.taints)
			verifyQuarantineLabels(t, n, "nic-fault", string(statemanager.QuarantinedLabelValue))
			assert.NotContains(t, n.Annotations, common.QuarantinedNodeUncordonedManuallyAnnotationKey)
			assert.NotContains(t, n.Annotations, common.QuarantinedNodeIsUntaintedManuallyAnnotationKey)
			assert.ElementsMatch(t, scenarioFaultIDs(t, s, node), scenarioEntryIDs(node))
		})
	}
}

// A fault that matches during a session joins it in one Node update (ADR-067 step 2): its key, its taint and its
// cordon. The session stays 1. The circuit breaker counts the cordon of the join, so with a bound of one node, the
// next pass with work trips the breaker. fault-quarantine gets the breaker at a restart after the start, so only the
// join can count the node.
func TestNodeStoreLoop_SecondFault_JoinsInOneNodeUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	node, control := scenarioNode(t, "join"), scenarioNode(t, "join-control")
	rules := sessionActionsTestConfig(true)

	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules})

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuFault"), scenarioGPU("0")))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the GPU fault starts session 1")
	require.False(t, getTestNode(ctx, t, node).Spec.Unschedulable, "the rule of the GPU fault does not cordon")

	patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
	s.restart(t, nodeStoreOptions{
		TomlConfig: rules, Breaker: &breaker.Config{Window: 5 * time.Minute, TripMaxNodes: 1},
		Faults: []*testutils.Faults{patches},
	})

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("NicFault"), scenarioGPU("1")))
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool {
		return n.Spec.Unschedulable && nodeHasTaint(n, scenarioNICTaint.Key)
	}), eventuallyTimeout, eventuallyPollInterval, "the NIC fault joins the session")

	assert.Equal(t, 1, patches.Count(http.MethodPatch), "the key, the taint and the cordon of the join are one update")
	assert.Len(t, scenarioEntries(node), 2)
	assert.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node), "a join records no new session")

	// The pass of the control node has work, so it reads the breaker. The join counted the node, which is the bound.
	s.apply(t, scenarioUnhealthy(control, scenarioCheck("GpuFault"), scenarioGPU("0")))
	require.Eventually(t, func() bool {
		return scenarioBreakerData(scenarioBreakerName(t))["status"] == string(breaker.StateTripped)
	}, eventuallyTimeout, eventuallyPollInterval, "the cordon of the join counts in the circuit breaker")
	assert.Empty(t, scenarioEntries(control), "the tripped breaker stops the start on the control node")
}

// One Node update holds all the faults of a pass. When the API server or an admission webhook refuses its content with
// 422, 400 or 403, fault-quarantine applies each fault in its own update. So a refused fault does not hold back the
// other faults of the node. A pass with a refused update counts taint_and_cordon_error once.
func TestNodeStoreLoop_RefusedFault_DoesNotHoldBackOtherFaults(t *testing.T) {
	const refusedLabel = "scenario.nvsentinel.example.com/refused"

	rules := sessionEndRules()
	rules.RuleSets = append(rules.RuleSets, config.QuarantineRuleSet{
		RuleSetMeta: config.RuleSetMeta{
			Enabled: true, Name: "scenario-refused-label", Version: "1", Priority: 10,
			Match: config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "event.checkName == 'LabelFault'"}}},
		},
		Label: config.Label{Key: refusedLabel, Value: "true"},
	})

	labelFault := func(node string) *protos.HealthEvent {
		return scenarioUnhealthy(node, scenarioCheck("LabelFault"), scenarioGPU("1"))
	}

	// webhook refuses with code each Node update of node that sets the rule label, as an admission webhook does.
	webhook := func(node string, code int) func(http.RoundTripper) http.RoundTripper {
		return func(next http.RoundTripper) http.RoundTripper {
			return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodPatch || req.URL.Path != scenarioNodePath(node) {
					return next.RoundTrip(req)
				}

				body, err := io.ReadAll(req.Body)
				_ = req.Body.Close()

				if err != nil {
					return nil, fmt.Errorf("read the body of the Node update: %w", err)
				}

				if bytes.Contains(body, []byte(refusedLabel)) {
					return scenarioErrorResponse(req, code)
				}

				req = req.Clone(req.Context())
				req.Body = io.NopCloser(bytes.NewReader(body))

				return next.RoundTrip(req)
			})
		}
	}

	tests := []struct {
		name    string
		refused func(node string) *protos.HealthEvent
		// code is the HTTP status with which the webhook refuses the rule label. Zero means no webhook.
		code int
	}{
		{
			name:    "fault whose rule label the API server refuses with 422",
			refused: labelFault,
			code:    http.StatusUnprocessableEntity,
		},
		{
			name:    "fault whose rule label an admission webhook refuses with 400",
			refused: labelFault,
			code:    http.StatusBadRequest,
		},
		{
			name:    "fault whose rule label an admission webhook refuses with 403",
			refused: labelFault,
			code:    http.StatusForbidden,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
			defer cancel()

			node := scenarioNode(t, "refused")

			opts := nodeStoreOptions{TomlConfig: rules}
			if tt.code != 0 {
				opts.Wrap = webhook(node, tt.code)
			}

			s := startNodeStore(t, opts)
			refusals := getCounterVecValue(t, metrics.ProcessingErrors, "taint_and_cordon_error")

			other := scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0"))
			s.apply(t, tt.refused(node), other)

			require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
				eventuallyTimeout, eventuallyPollInterval, "the other fault quarantines the node")
			require.Eventually(t, func() bool {
				return getCounterVecValue(t, metrics.ProcessingErrors, "taint_and_cordon_error") > refusals
			}, eventuallyTimeout, eventuallyPollInterval, "the refused update counts taint_and_cordon_error")

			n := getTestNode(ctx, t, node)
			assert.True(t, n.Spec.Unschedulable)
			assert.True(t, nodeHasTaint(n, sessionEndTaintKey))
			assert.NotContains(t, n.Labels, refusedLabel)
			assert.True(t, scenarioAnnotated(n, other))
		})
	}
}

// The Node has room for either fault but not both. The join must not discard an open fault to fit.
// Once the first fault clears, the second must replace it without ending the session.
func TestNodeStoreLoop_AnnotationLimit_ClearedFaultMakesRoomForJoin(t *testing.T) {
	node := scenarioNode(t, "annotation-limit")

	var refused atomic.Bool

	wrap := func(next http.RoundTripper) http.RoundTripper {
		return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(req)
			if req.URL.Path == scenarioNodePath(node) && resp != nil && resp.StatusCode == http.StatusUnprocessableEntity {
				refused.Store(true)
			}

			return resp, err
		})
	}

	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Wrap: wrap})
	first := scenarioUnhealthy(node, scenarioGPU("0"))
	second := scenarioUnhealthy(node, scenarioGPU("1"))
	s.apply(t, first)
	scenarioWaitQuarantined(t, s, node)

	// Reserve space for the first entry and a little variation in the timestamp of its replacement.
	const other = "example.com/other"

	n := getTestNode(t.Context(), t, node)
	space := validation.TotalAnnotationSizeLimitB - len(other) - 32
	for key, value := range n.Annotations {
		space -= len(key) + len(value)
	}

	require.Positive(t, space)

	padding := strings.Repeat("x", space)
	n.Annotations[other] = padding
	_, err := e2eTestClient.CoreV1().Nodes().Update(t.Context(), n, metav1.UpdateOptions{})
	require.NoError(t, err)

	s.apply(t, second)
	require.Eventually(t, refused.Load, eventuallyTimeout, eventuallyPollInterval, "the API server must refuse the join")
	require.Equal(t, 2, scenarioOpenFaults(t, s, node))
	require.True(t, scenarioInSession(s, node, 1))
	require.True(t, scenarioAnnotated(getTestNode(t.Context(), t, node), first))

	s.apply(t, scenarioHealthy(node, scenarioGPU("0")))
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool {
		return n.Spec.Unschedulable && scenarioAnnotated(n, second) && !scenarioAnnotated(n, first)
	}), eventuallyTimeout, eventuallyPollInterval, "only the open fault must remain in the annotation")
	assert.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node))
	assert.Equal(t, padding, getTestNode(t.Context(), t, node).Annotations[other])

	s.apply(t, scenarioHealthy(node, scenarioGPU("1")))
	scenarioWaitReleased(t, s, node)
}

// A clear removes only the key of its fault. Another open fault keeps the node quarantined. The last clear releases
// the node as today, and fault-quarantine records Released (ADR-067 step 3). Clears have no delay, so a fault that
// opens again starts session 2 (ADR-067, "How faults clear").
func TestNodeStoreLoop_TwoFaultsClearOneByOne_KeepsTheCordonThenReleases(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
	defer cancel()

	node := scenarioNode(t, "clear")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules()})

	gpu0 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}
	gpu1 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("1")}

	s.apply(t, scenarioUnhealthy(node, gpu0...), scenarioUnhealthy(node, gpu1...))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "both faults quarantine the node")
	require.Len(t, scenarioEntries(node), 2)

	s.apply(t, scenarioHealthy(node, gpu0...))
	require.Eventually(t, func() bool { return len(scenarioEntries(node)) == 1 },
		eventuallyTimeout, eventuallyPollInterval, "the clear removes the key of its fault")

	n := getTestNode(ctx, t, node)
	assert.True(t, n.Spec.Unschedulable, "the open fault on GPU 1 keeps the cordon")
	assert.True(t, nodeHasTaint(n, sessionEndTaintKey))
	assert.True(t, scenarioAnnotated(n, scenarioUnhealthy(node, gpu1...)))
	assert.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node))

	// A release keeps the report-again request and raises endedUpTo to the Latest of its view.
	s.apply(t, scenarioHealthy(node, gpu1...))
	latest := scenarioSeq(t, s, node)
	require.Eventually(t, scenarioSectionIs(s, node, scenarioReleased(1, latest)),
		eventuallyTimeout, eventuallyPollInterval, "the last clear releases the node")

	n = getTestNode(ctx, t, node)
	assert.False(t, n.Spec.Unschedulable)
	assert.False(t, nodeHasTaint(n, sessionEndTaintKey))
	assert.NotContains(t, n.Annotations, common.QuarantineHealthEventAnnotationKey)
	verifyUnquarantineLabels(t, n)

	session2 := scenarioQuarantined(2, 0)
	session2.EndedUpTo = latest

	s.apply(t, scenarioUnhealthy(node, gpu0...))
	require.Eventually(t, scenarioSectionIs(s, node, session2),
		eventuallyTimeout, eventuallyPollInterval, "the fault that opens again starts session 2")
	assert.True(t, getTestNode(ctx, t, node).Spec.Unschedulable)
	assert.ElementsMatch(t, scenarioFaultIDs(t, s, node), scenarioEntryIDs(node),
		"the entry has the ID of the fault that opened again")
}

// A node that database mode quarantined has an annotation with database IDs and no NodeHealth object (ADR-067,
// "Change an install to Kubernetes mode"). Kubernetes mode never releases it, because no object proves that a fault
// cleared. An uncordon is a cancel with nothing to record: fault-quarantine removes its annotations, keeps its taint
// and creates no object.
func TestNodeStoreLoop_DatabaseEraAnnotation_StaysUntilUncordon(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
	defer cancel()

	node := createQuarantinedTestNode(ctx, t, generateTestID(), false)
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules()})

	// A change of an annotation of fault-quarantine queues the node, so a pass runs for it with no object.
	updateTestNode(ctx, t, node, func(n *corev1.Node) {
		n.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey] = "[]"
	})
	require.Eventually(t, func() bool {
		cached, err := s.r.k8sClient.NodeInformer.GetNode(node)

		return err == nil && cached.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey] == "[]"
	}, eventuallyTimeout, eventuallyPollInterval, "the Node cache of fault-quarantine has the change")
	scenarioControl(t, s)

	require.Never(t, scenarioNodeIs(node, func(n *corev1.Node) bool {
		return !n.Spec.Unschedulable || !scenarioIsAnnotated(n)
	}), neverTimeout, neverPollInterval, "no object proves that the fault of the annotation cleared")

	updateTestNode(ctx, t, node, uncordonTestNode)
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool { return !scenarioIsAnnotated(n) }),
		eventuallyTimeout, eventuallyPollInterval, "the uncordon removes the annotations")

	n := getTestNode(ctx, t, node)
	for _, key := range manualUnquarantineAnnotationKeys {
		assert.NotContains(t, n.Annotations, key)
	}

	assert.Equal(t, common.QuarantinedNodeUncordonedManuallyAnnotationValue,
		n.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey])
	assert.True(t, nodeHasTaint(n, sessionEndTaintKey), "a cancel keeps the taints")

	err := s.nh.Get(ctx, crclient.ObjectKey{Name: node}, &v1alpha1.NodeHealth{})
	assert.True(t, apierrors.IsNotFound(err), "fault-quarantine never creates a NodeHealth object, got %v", err)
}

// The connector writes a fault again with a new seq when its recommended action changes. The annotation entry is
// older and has the old action, so the fault joins the session again. Its entry gets the new action and the new ID
// (ADR-067, "The input of the decision code").
func TestNodeStoreLoop_EscalatedAction_UpdatesTheAnnotationEntry(t *testing.T) {
	node := scenarioNode(t, "escalate")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules()})
	gpu0 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}

	s.apply(t, scenarioUnhealthy(node, append(gpu0, scenarioAction(protos.RecommendedAction_COMPONENT_RESET))...))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the fault quarantines the node")

	s.apply(t, scenarioUnhealthy(node, append(gpu0, scenarioAction(protos.RecommendedAction_RESTART_BM))...))

	require.Eventually(t, func() bool {
		var actions []protos.RecommendedAction
		for _, entry := range scenarioEntries(node) {
			actions = append(actions, entry.GetRecommendedAction())
		}

		return slices.Equal(actions, []protos.RecommendedAction{protos.RecommendedAction_RESTART_BM})
	}, eventuallyTimeout, eventuallyPollInterval, "the entry gets the new action")

	assert.ElementsMatch(t, scenarioFaultIDs(t, s, node), scenarioEntryIDs(node),
		"the entry has the ID of the escalated fault")
	assert.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node), "a join records no new session")
}

// A view has no event message, so the cordon-reason label of a forced quarantine gets the check name. The cordon-by
// label is the agent and the creator_id that the fault keeps (ADR-067, "The input of the decision code"). The circuit
// breaker never counts a forced quarantine, as in database mode. So with a bound of one node, the control fault still
// quarantines its node.
func TestNodeStoreLoop_ForcedFault_UsesCheckNameAsCordonReason(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
	defer cancel()

	node := scenarioNode(t, "forced")
	s := startNodeStore(t, nodeStoreOptions{
		TomlConfig: sessionEndRules(), Breaker: &breaker.Config{Window: 5 * time.Minute, TripMaxNodes: 1},
	})

	forced := scenarioUnhealthy(node, scenarioCheck("ForcedCheck"), scenarioGPU("0"), scenarioNotFatal, scenarioForced,
		scenarioMetadata("creator_id", "alice", model.MetadataKeepMetadata, "creator_id"))
	forced.Agent = "scenario-tool"
	s.apply(t, forced)

	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the forced fault quarantines the node")

	n := getTestNode(ctx, t, node)
	assert.True(t, n.Spec.Unschedulable)
	assert.Equal(t, "scenario-tool-alice", n.Labels["k8s.nvidia.com/cordon-by"])
	assert.Equal(t, "ForcedCheck", n.Labels["k8s.nvidia.com/cordon-reason"])

	scenarioControl(t, s)
}

// The connector writes a fault again with a new seq when only its override flags change. A held fault that becomes
// forced adds the cordon to a quarantine that has none, as its health event does in database mode. The join records
// the cordon, so the passes after it have no work: they write nothing and do not read the Node live.
func TestNodeStoreLoop_HeldFaultBecomesForced_AddsTheCordonOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	node := scenarioNode(t, "forced-held")
	reads := &testutils.Faults{Method: http.MethodGet, Path: scenarioNodePath(node)}
	opts := nodeStoreOptions{TomlConfig: scenarioRules(), Faults: []*testutils.Faults{reads}}
	s := startNodeStore(t, opts)
	gpu0 := []scenarioEventOpt{scenarioCheck("GpuFault"), scenarioGPU("0"),
		scenarioMetadata("creator_id", "alice", model.MetadataKeepMetadata, "creator_id")}

	s.apply(t, scenarioUnhealthy(node, gpu0...))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the GPU fault starts session 1")
	require.False(t, getTestNode(ctx, t, node).Spec.Unschedulable, "the rule of the GPU fault does not cordon")

	s.apply(t, scenarioUnhealthy(node, append(gpu0, scenarioForced)...))
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool { return n.Spec.Unschedulable }),
		eventuallyTimeout, eventuallyPollInterval, "the forced fault adds the cordon")

	n := getTestNode(ctx, t, node)
	assert.Equal(t, common.QuarantineHealthEventIsCordonedAnnotationValueTrue,
		n.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey])
	assert.Equal(t, "syslog-health-monitor-alice", n.Labels["k8s.nvidia.com/cordon-by"])
	assert.Equal(t, "GpuFault", n.Labels["k8s.nvidia.com/cordon-reason"])
	assert.Equal(t, new(scenarioQuarantined(1, 0)), s.section(node), "a join records no new session")

	// The control node proves that the pass after the join ran. A restart then passes the node again.
	scenarioControl(t, s)

	before, gets := scenarioFootprints(t, s, node), reads.Count(http.MethodGet)

	s.restart(t, opts)
	scenarioControl(t, s)

	scenarioNeverWrites(t, s, before)
	require.Equal(t, gets, reads.Count(http.MethodGet), "a pass with no work must not read the Node live")
}

// When an operator turns off dry run, fault-quarantine cancels each session of dry run (ADR-067 safety rule
// "Dry run"). The WouldQuarantine session holds the node, so the cancel keeps its number. The cancel removes only the
// annotations.
func TestNodeStoreLoop_DryRunTurnedOff_CancelsTheDryRunSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	node := scenarioNode(t, "dry-run-off")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules(), DryRun: true})

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0")))
	require.Eventually(t, scenarioSectionIs(s, node, v1alpha1.FaultQuarantineStatus{
		Session: 1, State: v1alpha1.QuarantineStateWouldQuarantine,
	}), eventuallyTimeout, eventuallyPollInterval, "dry run records WouldQuarantine")

	n := getTestNode(ctx, t, node)
	require.Equal(t, common.QuarantineHealthEventDryRunAnnotationValue,
		n.Annotations[common.QuarantineHealthEventDryRunAnnotationKey])
	require.False(t, n.Spec.Unschedulable)

	s.restart(t, nodeStoreOptions{TomlConfig: sessionEndRules()})

	require.Eventually(t, scenarioSectionIs(s, node, scenarioCancelled(1, scenarioSeq(t, s, node))),
		eventuallyTimeout, eventuallyPollInterval, "the live start cancels the dry-run session")
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool { return !scenarioIsAnnotated(n) }),
		eventuallyTimeout, eventuallyPollInterval, "the cancel removes the annotations")

	n = getTestNode(ctx, t, node)
	assert.NotContains(t, n.Annotations, common.QuarantineHealthEventDryRunAnnotationKey)
	assert.False(t, n.Spec.Unschedulable)
	assert.False(t, nodeHasTaint(n, sessionEndTaintKey))
}

// node-drainer recorded a drain of the whole node that succeeded in the session. So the release creates the
// ValidationRequest, and it keeps the cordon, the taint and the cordon-by labels (ADR-067, "Changes in each
// component"). The remediation duration without the drain counts the released fault once (ADR-067, "Times").
func TestNodeStoreLoop_FullDrainRecord_CreatesValidationRequestAndKeepsCordon(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
	defer cancel()

	scenarioDeleteValidationRequests(t)

	node := scenarioNode(t, "validation")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioValidationRules()})

	// The fault is ten minutes old and the drain took one second, so the duration without the drain is positive.
	gpu0 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}
	fault := scenarioUnhealthy(node, append(gpu0, scenarioAction(protos.RecommendedAction_RUN_DCGMEUD))...)
	fault.GeneratedTimestamp = timestamppb.New(time.Now().Add(-10 * time.Minute))
	s.apply(t, fault)

	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the fault quarantines the node")
	require.NotEmpty(t, getTestNode(ctx, t, node).Annotations[common.QuarantineValidationHealthEventAnnotationKey])

	s.seedDrain(t, node, scenarioDrained(1))

	excludingDrain := getHistogramVecChildCount(t, metrics.NodeRemediationDurationExcludingDrainSeconds,
		protos.RecommendedAction_RUN_DCGMEUD.String())

	s.apply(t, scenarioHealthy(node, gpu0...))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioReleased(1, scenarioSeq(t, s, node))),
		eventuallyTimeout, eventuallyPollInterval, "the clear releases the session")

	assert.Equal(t, [][]string{{"dcgm-diag-test"}}, listValidationRequestTests(ctx, t, node))

	n := getTestNode(ctx, t, node)
	assert.True(t, n.Spec.Unschedulable, "the ValidationRequest keeps the cordon")
	verifyFQTaintPresent(t, n, sessionEndTaintKey)
	assert.Equal(t, common.ServiceName, n.Labels["k8s.nvidia.com/cordon-by"])
	assert.NotContains(t, n.Labels, statemanager.NVSentinelStateLabelKey)
	assert.NotContains(t, n.Annotations, common.QuarantineHealthEventAnnotationKey)
	assert.NotContains(t, n.Annotations, common.QuarantineValidationHealthEventAnnotationKey)
	assert.Equal(t, excludingDrain+1, getHistogramVecChildCount(t, metrics.NodeRemediationDurationExcludingDrainSeconds,
		protos.RecommendedAction_RUN_DCGMEUD.String()))
}

// A Node rule cannot read a Node that the cache does not have yet, which a retry can fix. The pass then applies no
// action of the fault. When the cache has the Node, the next pass applies all the actions in one update.
func TestNodeStoreLoop_TransientRuleError_AppliesNothingThenAll(t *testing.T) {
	const poolLabel = "scenario.nvsentinel.example.com/pool"

	ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
	defer cancel()

	poolTaint := config.Taint{Key: "nvidia.com/scenario-pool", Value: "true", Effect: "NoSchedule"}
	rules := sessionEndRules()
	rules.RuleSets = append(rules.RuleSets, config.QuarantineRuleSet{
		RuleSetMeta: config.RuleSetMeta{
			Enabled: true, Name: "scenario-pool", Version: "1", Priority: 10,
			Match: config.Match{All: []config.Rule{
				{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
				{Kind: "Node", Expression: "'" + poolLabel + "' in node.metadata.labels && " +
					"node.metadata.labels['" + poolLabel + "'] == 'a'"},
			}},
		},
		Taint: poolTaint,
	})

	// The control node exists before the start, so the Node cache has it, and its Node rule works.
	control := "rule-control-" + generateShortTestID()
	createE2ETestNode(ctx, t, control, nil, map[string]string{poolLabel: "a"}, nil, false)
	scenarioDeleteAtEnd(t, control)

	gate := &scenarioWatchGate{}
	node := "rule-" + generateShortTestID()
	patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules, NodeWatch: gate.wrap, Faults: []*testutils.Faults{patches}})
	t.Cleanup(gate.resume) // the cleanups run in reverse order, so the gate opens before fault-quarantine stops

	// The Node cache lags, so it does not get this Node.
	gate.pause()
	createE2ETestNode(ctx, t, node, nil, map[string]string{poolLabel: "a"}, nil, false)
	scenarioDeleteAtEnd(t, node)

	ruleErrors := getCounterVecValue(t, metrics.ProcessingErrors, "ruleset_evaluation_error")
	gpu0 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}

	// One worker runs the passes in queue order, so the quarantine of the control node proves that the pass of the
	// node ran.
	s.apply(t, scenarioUnhealthy(node, gpu0...))
	s.apply(t, scenarioUnhealthy(control, gpu0...))
	require.Eventually(t, scenarioNodeIs(control, scenarioIsAnnotated),
		eventuallyTimeout, eventuallyPollInterval, "fault-quarantine quarantines the control node")
	require.Greater(t, getCounterVecValue(t, metrics.ProcessingErrors, "ruleset_evaluation_error"), ruleErrors,
		"the Node rule fails for the Node that the cache does not have")

	require.Never(t, scenarioNodeIs(node, func(n *corev1.Node) bool {
		return n.Spec.Unschedulable || nodeHasTaint(n, sessionEndTaintKey) || nodeHasTaint(n, poolTaint.Key) ||
			scenarioIsAnnotated(n)
	}), neverTimeout, neverPollInterval, "a rule error that a retry can fix applies no action")
	require.Zero(t, patches.Count(http.MethodPatch))

	gate.resume()

	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the retry quarantines the node")

	n := getTestNode(ctx, t, node)
	assert.True(t, n.Spec.Unschedulable)
	verifyNodeTaintsMatch(t, n, []config.Taint{{Key: sessionEndTaintKey, Value: "true", Effect: "NoSchedule"}, poolTaint})
	assert.Equal(t, 1, patches.Count(http.MethodPatch), "one Node update applies every action of the fault")
}

// A fault that no rule matches is open when session 1 ends. The record of the release keeps reportAgainUpTo, so each
// later pass evaluates the fault again (ADR-067, "The difference that a consumer can see"). A Node label then makes a
// rule match the fault. The next pass quarantines the node with the same event of the fault, with no new report.
func TestNodeStoreLoop_OpenFaultAtARelease_QuarantinesWhenALabelMatchesIt(t *testing.T) {
	const poolLabel = "scenario.nvsentinel.example.com/pool"

	ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
	defer cancel()

	rules := sessionEndRules()
	rules.RuleSets = append(rules.RuleSets, config.QuarantineRuleSet{
		RuleSetMeta: config.RuleSetMeta{
			Enabled: true, Name: "scenario-pool", Version: "1", Priority: 10,
			Match: config.Match{All: []config.Rule{
				{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemWatch'"},
				{Kind: "Node", Expression: "'" + poolLabel + "' in node.metadata.labels"},
			}},
		},
		Cordon: config.Cordon{ShouldCordon: true},
	})

	node := scenarioNode(t, "label-later")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules})

	xid := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}

	s.apply(t, scenarioUnhealthy(node, xid...), scenarioUnhealthy(node, scenarioCheck("GpuMemWatch"), scenarioGPU("1")))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the XID quarantines the node")
	require.Len(t, scenarioEntries(node), 1, "no rule matches the memory fault yet")

	s.apply(t, scenarioHealthy(node, xid...))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioReleased(1, scenarioSeq(t, s, node))),
		eventuallyTimeout, eventuallyPollInterval, "the clear of the XID releases the node")

	memory := scenarioFaultIDs(t, s, node)
	require.Len(t, memory, 1, "the memory fault stays open")

	updateTestNode(ctx, t, node, func(n *corev1.Node) { n.Labels[poolLabel] = "a" })
	require.Eventually(t, func() bool {
		n, err := s.r.k8sClient.NodeInformer.GetNode(node)

		return err == nil && n.Labels[poolLabel] == "a"
	}, eventuallyTimeout, eventuallyPollInterval, "the Node cache has the label")

	// A label change queues no pass, so a fault that no rule matches writes the object and queues one.
	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuNvlinkWatch"), scenarioGPU("2")))
	require.Eventually(t, func() bool { return scenarioInSession(s, node, 2) },
		eventuallyTimeout, eventuallyPollInterval, "the label makes the rule match the memory fault")
	assert.Equal(t, memory, scenarioEntryIDs(node), "session 2 holds the memory fault with its first event")
}

// A pass for a Node that the cache does not have yet reads the Node from the API server and quarantines it. It does
// not wait for the resync.
func TestNodeStoreLoop_NodeMissingFromCache_ReadsLiveAndQuarantines(t *testing.T) {
	gate := &scenarioWatchGate{}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules(), NodeWatch: gate.wrap})
	t.Cleanup(gate.resume) // the cleanups run in reverse order, so the gate opens before fault-quarantine stops

	// The Node cache lags, so it does not get this Node.
	gate.pause()

	node := scenarioNode(t, "uncached")

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0")))
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "fault-quarantine quarantines the Node that the cache lacks")

	assert.True(t, getTestNode(t.Context(), t, node).Spec.Unschedulable)

	_, err := s.r.k8sClient.NodeInformer.GetNode(node)
	assert.True(t, apierrors.IsNotFound(err), "the Node cache still lacks the Node, got %v", err)
}

// Someone deletes a Node and creates it again with the same name while the Node cache lags. The pass for the fault of
// the new Node runs on the earlier Node, so it finds no view of its own and no work. The cache then gets the new Node,
// which queues the node again, and the next pass quarantines it. It does not wait for the resync or a second write.
func TestNodeStoreLoop_NodeCreatedAgainBehindTheCache_QuarantinesWhenTheCacheCatchesUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
	defer cancel()

	gate := &scenarioWatchGate{}
	node := scenarioNode(t, "recreated")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules(), NodeWatch: gate.wrap})
	t.Cleanup(gate.resume) // the cleanups run in reverse order, so the gate opens before fault-quarantine stops

	earlier := getTestNode(ctx, t, node).UID
	cachedUID := func() types.UID {
		n, err := s.r.k8sClient.NodeInformer.GetNode(node)
		if err != nil {
			return ""
		}

		return n.UID
	}
	require.Eventually(t, func() bool { return cachedUID() == earlier },
		eventuallyTimeout, eventuallyPollInterval, "the Node cache has the earlier Node")

	// The Node cache lags, so it keeps the earlier Node.
	gate.pause()

	require.NoError(t, e2eTestClient.CoreV1().Nodes().Delete(ctx, node, metav1.DeleteOptions{}))
	createE2ETestNode(ctx, t, node, nil, nil, nil, false)

	// One worker runs the passes in queue order, so the quarantine of the control node proves that the pass of the
	// node ran on the earlier Node.
	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0")))
	scenarioControl(t, s)
	require.Equal(t, earlier, cachedUID(), "the pass ran while the Node cache had the earlier Node")
	require.False(t, getTestNode(ctx, t, node).Spec.Unschedulable, "the pass on the earlier Node found no work")

	gate.resume()

	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the new Node in the cache queues a pass that quarantines it")
	assert.True(t, getTestNode(ctx, t, node).Spec.Unschedulable)
}

// An operator removes the quarantine annotation and keeps the cordon. The annotation change queues the node, and step
// 1 records Released. Step 2 then quarantines the open fault again. It records the cordon and the taint as
// pre-existing, so a later release keeps them.
func TestNodeStoreLoop_OperatorRemovesTheAnnotation_RecordsReleasedThenQuarantinesAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, time.Minute)
	defer cancel()

	node := scenarioNode(t, "annotation")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules()})

	fault := scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0"))
	s.apply(t, fault)
	require.Eventually(t, scenarioSectionIs(s, node, scenarioQuarantined(1, 0)),
		eventuallyTimeout, eventuallyPollInterval, "the fault quarantines the node")

	// The watch starts before the change, so it gets each write of the section in order.
	object := scenarioObject(t, s, node)
	require.NotNil(t, object)

	w, err := e2eTestDynamicClient.Resource(scenarioNodeHealths).Watch(ctx, metav1.ListOptions{
		FieldSelector: "metadata.name=" + node, ResourceVersion: object.ResourceVersion,
	})
	require.NoError(t, err)

	defer w.Stop()

	updateTestNode(ctx, t, node, func(n *corev1.Node) {
		delete(n.Annotations, common.QuarantineHealthEventAnnotationKey)
	})

	// The record of the release raises endedUpTo to the spec.seq that it read, and session 2 keeps it.
	seq := scenarioSeq(t, s, node)
	session2 := scenarioQuarantined(2, 0)
	session2.EndedUpTo = seq
	want := []v1alpha1.FaultQuarantineStatus{scenarioReleased(1, seq), session2}

	var sections []v1alpha1.FaultQuarantineStatus

	for event := range w.ResultChan() { // the end of ctx closes the channel
		u, ok := event.Object.(*unstructured.Unstructured)
		if !ok {
			continue
		}

		var nh v1alpha1.NodeHealth
		require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.UnstructuredContent(), &nh))

		section := nh.Status.FaultQuarantine
		if section != nil && (len(sections) == 0 || sections[len(sections)-1] != *section) {
			sections = append(sections, *section)
		}

		if len(sections) > 0 && sections[len(sections)-1] == want[1] {
			break
		}
	}

	require.Equal(t, want, sections, "fault-quarantine records Released and then starts session 2")

	n := getTestNode(ctx, t, node)
	assert.True(t, n.Spec.Unschedulable)
	assert.True(t, scenarioAnnotated(n, fault))
	assert.Equal(t, common.QuarantineHealthEventCordonPreExistingAnnotationValue,
		n.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey])
	assert.Contains(t, sessionAppliedTaints(t, n),
		config.Taint{Key: sessionEndTaintKey, Value: "true", Effect: "NoSchedule", PreExisting: true})
}

// fault-quarantine is ready only after the NodeHealth cache synced and the CREATE sweep ended. While the sweep writes
// the report-again request of a node, readiness fails.
func TestStart_KubernetesProvider_ReadyAfterSyncAndCreateSweep(t *testing.T) {
	node := scenarioNode(t, "ready")
	rules := sessionEndRules()
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules})
	s.stop()

	s.apply(t, scenarioUnhealthy(node, scenarioCheck("GpuXidError"), scenarioGPU("0")))
	scenarioSetBreaker(t, scenarioBreakerName(t), breaker.StateClosed, breaker.CursorModeCreate)

	// The first write of the sweep waits until the test releases it.
	var held atomic.Bool

	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node), Before: func() {
		held.Store(true)
		<-release
	}}

	run := scenarioLaunch(t, s, nodeStoreOptions{
		TomlConfig: rules, Breaker: &breaker.Config{Window: 5 * time.Minute, TripMaxCordonedNodes: 100},
		Faults: []*testutils.Faults{writes},
	})
	t.Cleanup(releaseOnce) // the cleanups run in reverse order, so the write goes on before fault-quarantine stops

	require.Eventually(t, func() bool { return held.Load() || run.ended() },
		eventuallyTimeout, eventuallyPollInterval, "the CREATE sweep writes the request of the node")

	if run.ended() {
		require.FailNow(t, "Start returned before the CREATE sweep", "error: %v", run.err)
	}

	require.Error(t, run.ready.Ready(t.Context()), "fault-quarantine is not ready while the sweep runs")

	releaseOnce()

	require.Eventually(t, func() bool { return run.ready.Ready(t.Context()) == nil },
		eventuallyTimeout, eventuallyPollInterval, "fault-quarantine is ready after the sweep")

	section := s.section(node)
	require.NotNil(t, section)
	assert.Equal(t, scenarioSeq(t, s, node), section.ReportAgainUpTo)
	assert.Equal(t, string(breaker.CursorModeResume), scenarioBreakerData(scenarioBreakerName(t))["cursor"])

	// The queue registers its gauges with the label service in the registry of DataStoreConfig.MetricsRegisterer.
	got, err := s.r.config.DataStoreConfig.MetricsRegisterer.(prometheus.Gatherer).Gather()
	require.NoError(t, err)

	i := slices.IndexFunc(got, func(f *dto.MetricFamily) bool { return f.GetName() == "nvsentinel_node_queue_length" })
	require.GreaterOrEqual(t, i, 0, "fault-quarantine must register the queue length")
	assert.Equal(t, "fault-quarantine", got[i].GetMetric()[0].GetLabel()[0].GetValue(), "the label service")
}
