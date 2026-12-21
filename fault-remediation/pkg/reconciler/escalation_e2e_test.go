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
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	fqcommon "github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	fqannotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/escalation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/fleetlimit"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// These tests drive escalation ladders through the reconciler of database mode against envtest. Both tiers of the
// ladder are RebootNode actions on the full node, so every tier runs on the drain of the fault.

const (
	ladderAgent = "gpu-health-monitor"
	ladderClass = "GPU"
	ladderCheck = "GpuXidError"
)

var testLadder = []string{"RESTART_VM", "RESTART_BM"}

// ladderFault is the fault of the events of these tests.
var ladderFault = &protos.HealthEvent{Agent: ladderAgent, ComponentClass: ladderClass, CheckName: ladderCheck}

// testFleetLimit is a fleet limit that no test reaches, except the tests of the limit.
const testFleetLimit = 1000

func newEscalationReconciler(t *testing.T, enabled bool, maxAttempts int) *FaultRemediationReconciler {
	t.Helper()

	return newEscalationReconcilerWith(t, ctrlRuntimeClient, enabled, maxAttempts)
}

// newEscalationReconcilerWith is newEscalationReconciler with the client of the remediation client.
func newEscalationReconcilerWith(t *testing.T, c ctrlclient.Client, enabled bool,
	maxAttempts int) *FaultRemediationReconciler {
	t.Helper()

	return newLimitedEscalationReconciler(t, c, enabled, maxAttempts, testFleetLimit)
}

// newLimitedEscalationReconciler is newEscalationReconcilerWith with a fleet limit of maxNodes, which watches the
// nodes of envtest until the test ends.
func newLimitedEscalationReconciler(t *testing.T, c ctrlclient.Client, enabled bool,
	maxAttempts, maxNodes int) *FaultRemediationReconciler {
	t.Helper()

	tomlConfig := config.TomlConfig{
		Template:               config.Template{MountPath: "./templates"},
		RemediationActions:     restartRemediationActions,
		MaxRemediationAttempts: maxAttempts,
		Escalation:             config.Escalation{Enabled: enabled, MaxConcurrentNodes: maxNodes},
	}

	remediationClient, err := remediation.NewRemediationClient(c, false, tomlConfig)
	require.NoError(t, err)

	metadataClient, err := metadata.NewForConfig(testRestConfig)
	require.NoError(t, err)

	limiter := fleetlimit.New(metadataClient, maxNodes, CountsAgainstFleetLimit(tomlConfig.RemediationActions))
	limiterCtx, stopLimiter := context.WithCancel(testContext)
	t.Cleanup(stopLimiter)

	go func() { _ = limiter.Run(limiterCtx) }()

	require.Eventually(t, limiter.HasSynced, 10*time.Second, 20*time.Millisecond, "the fleet limit must read the nodes")

	store := &MockHealthEventStore{}
	store.UpdateHealthEventStatusFn = func(context.Context, string, datastore.HealthEventStatus) error {
		return nil
	}

	return NewFaultRemediationReconciler(nil, NewMockChangeStreamWatcher(), store, ReconcilerConfig{
		RemediationClient: remediationClient,
		StateManager:      statemanager.NewStateManager(testClient),
		NodeReader:        ctrlRuntimeAPIReader,
		UpdateMaxRetries:  3,
		UpdateRetryDelay:  100 * time.Millisecond,
		FleetLimit:        limiter,
	}, false)
}

// prepareLadderNode creates a node that fault-quarantine quarantined for the fault of these tests.
func prepareLadderNode(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName string) {
	t.Helper()

	prepareLadderNodeFor(ctx, t, r, &protos.HealthEvent{Agent: ladderAgent, ComponentClass: ladderClass,
		CheckName: ladderCheck, NodeName: nodeName, IsFatal: true})
}

// prepareLadderNodeFor creates the node of the event, which fault-quarantine quarantined for the event and the others.
func prepareLadderNodeFor(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, he *protos.HealthEvent,
	others ...*protos.HealthEvent) {
	t.Helper()

	nodeName := he.GetNodeName()
	quarantined := fqannotation.NewHealthEventsAnnotationMap()

	for _, event := range append([]*protos.HealthEvent{he}, others...) {
		quarantined.AddOrUpdateEvent(event)
	}

	value, err := json.Marshal(quarantined)
	require.NoError(t, err)

	createTestNode(ctx, nodeName, map[string]string{fqcommon.QuarantineHealthEventAnnotationKey: string(value)},
		map[string]string{"test": "label"})
	cleanupNodeAnnotations(ctx, t, nodeName)
	applyQuarantineLabels(ctx, t, r, nodeName)

	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})
}

// reconcileFaultEvent feeds one event of the fault through the reconciler. A nil ladder sends the single action
// RESTART_VM.
func reconcileFaultEvent(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName, eventID string,
	ladder []string, storedAt time.Time, healthy bool) {
	t.Helper()

	reconcileCheckEvent(ctx, t, r, nodeName, eventID, ladderCheck, ladder, storedAt, healthy)
}

// reconcileCheckEvent is reconcileFaultEvent for an event of the check.
func reconcileCheckEvent(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName, eventID,
	check string, ladder []string, storedAt time.Time, healthy bool) {
	t.Helper()

	require.NoError(t, tryReconcileCheckEvent(ctx, r, nodeName, eventID, check, ladder, storedAt, healthy))
	syncRemediationState(ctx, t, r, nodeName)
}

// syncRemediationState waits until the reconciler reads the remediation state annotation of the node that the API
// server holds. The reconciler reads the node through the cache, which can lag a write.
func syncRemediationState(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName string) {
	t.Helper()

	node, err := testClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	want := node.Annotations[annotation.AnnotationKey]

	require.Eventually(t, func() bool {
		_, cached, err := r.annotationManager.GetRemediationState(ctx, nodeName)

		return err == nil && cached != nil && cached.Annotations[annotation.AnnotationKey] == want
	}, 10*time.Second, 50*time.Millisecond, "the cache must hold the remediation state of node %s", nodeName)
}

// tryReconcileCheckEvent is reconcileCheckEvent that returns the error of the reconcile.
func tryReconcileCheckEvent(ctx context.Context, r *FaultRemediationReconciler, nodeName, eventID, check string,
	ladder []string, storedAt time.Time, healthy bool) error {

	action := protos.RecommendedAction_RESTART_VM
	if ladder != nil {
		action = protos.RecommendedAction_USE_ESCALATION_LADDER
	}

	event := createQuarantineEventCreatedAt(eventID, nodeName, action, storedAt)
	he := event["fullDocument"].(map[string]any)["healthevent"].(map[string]any)
	he["agent"], he["componentclass"], he["checkname"] = ladderAgent, ladderClass, check
	he["isfatal"], he["ishealthy"] = !healthy, healthy

	if ladder != nil {
		he["escalationactions"] = ladder
	}

	_, err := r.reconcileEvent(ctx, &datastore.EventWithToken{Event: map[string]any(event), ResumeToken: []byte(eventID)})

	return err
}

func escalationState(ctx context.Context, t *testing.T, r *FaultRemediationReconciler,
	nodeName string) (annotation.EscalationState, bool) {
	t.Helper()

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)

	current, ok := state.Escalations[escalation.Key(ladderFault)]

	return current, ok
}

// rebootNodesOf returns the names of the RebootNode CRs of the node.
func rebootNodesOf(ctx context.Context, t *testing.T, nodeName string) []string {
	t.Helper()

	list, err := testDynamic.Resource(rebootNodeGVR).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)

	var names []string

	for _, cr := range list.Items {
		if spec, ok := cr.Object["spec"].(map[string]any); ok && spec["nodeName"] == nodeName {
			names = append(names, cr.GetName())
		}
	}

	t.Cleanup(func() {
		for _, name := range names {
			_ = testDynamic.Resource(rebootNodeGVR).Delete(context.Background(), name, metav1.DeleteOptions{})
		}
	})

	return names
}

// restartAction returns the action of the CR that the node annotation records for the restart group.
func restartAction(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName string) string {
	t.Helper()

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)

	return state.EquivalenceGroups["restart"].ActionName
}

func TestEscalation_FailedTier_StartsNextTierThenEndsLadder(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	// A cap of one attempt shows that the second tier is not counted against it.
	r := newEscalationReconciler(t, true, 1)
	nodeName := "test-node-escalation-failed"
	prepareLadderNode(ctx, t, r, nodeName)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-failed-1", testLadder, time.Now(), false)

	first, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok, "the first tier must record the ladder")
	assert.Equal(t, 1, first.Tier)
	assert.Equal(t, testLadder, first.Ladder)
	require.NotEmpty(t, first.Request())
	assert.Equal(t, "RESTART_VM", restartAction(ctx, t, r, nodeName))

	setTierCRStatus(ctx, t, r, first.Request(), "Failed")
	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-failed-2", testLadder, time.Now(), false)

	second, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)
	assert.Equal(t, 2, second.Tier, "a failed tier must start the next tier")
	require.NotEmpty(t, second.Request())
	assert.NotEqual(t, first.Request(), second.Request(), "each tier must get its own CR")
	assert.Equal(t, "RESTART_BM", restartAction(ctx, t, r, nodeName), "the CR must run the action of the tier")
	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 2)

	setTierCRStatus(ctx, t, r, second.Request(), "Failed")
	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-failed-3", testLadder, time.Now(), false)

	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 2, "no tier may follow the last tier")
	assert.Equal(t, string(statemanager.RemediationFailedLabelValue), nodeStateLabel(ctx, t, nodeName),
		"a failed last tier must leave the node to the operator")
}

func TestEscalation_SucceededTier_OnlyAnEventAfterTheRepairEscalates(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newEscalationReconciler(t, true, 0)
	nodeName := "test-node-escalation-came-back"
	prepareLadderNode(ctx, t, r, nodeName)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-back-1", testLadder, time.Now(), false)

	first, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)

	setTierCRStatus(ctx, t, r, first.Request(), "Succeeded")

	// An event stored within the margin after the repair finished comes from the repair.
	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-back-2", testLadder, time.Now().Add(10*time.Second), false)

	current, _ := escalationState(ctx, t, r, nodeName)
	assert.Equal(t, 1, current.Tier, "an event from the repair must not start the next tier")
	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 1)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-back-3", testLadder, time.Now().Add(time.Minute), false)

	current, _ = escalationState(ctx, t, r, nodeName)
	assert.Equal(t, 2, current.Tier, "the fault came back, so the next tier must start")
	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 2)
}

func TestEscalation_HealthyEvent_ClearsTheFaultAfterItsCRFinishes(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newEscalationReconciler(t, true, 0)
	nodeName := "test-node-escalation-healthy"
	prepareLadderNode(ctx, t, r, nodeName)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-healthy-1", testLadder, time.Now(), false)

	first, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)

	setTierCRStatus(ctx, t, r, first.Request(), "InProgress")
	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-healthy-2", nil, time.Now(), true)

	_, ok = escalationState(ctx, t, r, nodeName)
	assert.True(t, ok, "the state must stay while the CR of the tier runs")

	setTierCRStatus(ctx, t, r, first.Request(), "Succeeded")
	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-healthy-3", nil, time.Now(), true)

	_, ok = escalationState(ctx, t, r, nodeName)
	assert.False(t, ok, "a healthy event must clear the fault once its CR finished")
}

// TestEscalation_WithoutEscalation_RepeatsTheAction shows that a fault is repaired as before when escalation is off,
// and when the fault has no ladder: a failed CR is followed by a CR for the same action.
func TestEscalation_WithoutEscalation_RepeatsTheAction(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		ladder  []string
	}{
		{name: "escalation off", enabled: false, ladder: testLadder},
		{name: "no ladder", enabled: true, ladder: nil},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
			defer cancel()

			r := newEscalationReconciler(t, tt.enabled, 0)
			nodeName := []string{"test-node-escalation-off", "test-node-escalation-no-ladder"}[i]
			prepareLadderNode(ctx, t, r, nodeName)

			reconcileFaultEvent(ctx, t, r, nodeName, nodeName+"-1", tt.ladder, time.Now(), false)

			crName1 := currentCR(ctx, t, r, nodeName)
			require.NotEmpty(t, crName1)
			setTierCRStatus(ctx, t, r, crName1, "Failed")

			reconcileFaultEvent(ctx, t, r, nodeName, nodeName+"-2", tt.ladder, time.Now(), false)

			_, ok := escalationState(ctx, t, r, nodeName)
			assert.False(t, ok, "no escalation state may be recorded")

			assert.Len(t, rebootNodesOf(ctx, t, nodeName), 2)
			assert.Equal(t, "RESTART_VM", restartAction(ctx, t, r, nodeName),
				"the fault must repeat the first action of its ladder")
		})
	}
}

// setRemediationAnnotation writes the remediation state annotation of the node back to value. It stands in for a
// write of the annotation that failed.
func setRemediationAnnotation(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName,
	value string) {
	t.Helper()

	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node, err := testClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}

		node.Annotations[annotation.AnnotationKey] = value
		_, err = testClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})

		return err
	})
	require.NoError(t, err)
	syncRemediationState(ctx, t, r, nodeName)
}

// TestEscalation_LostRecordOfATier_DoesNotCreateASecondCR shows that when the record of a tier on the node is lost
// after its CR was created, the next health event of the fault finds that CR and does not create another.
func TestEscalation_LostRecordOfATier_DoesNotCreateASecondCR(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newEscalationReconciler(t, true, 0)
	nodeName := "test-node-escalation-lost-record"
	prepareLadderNode(ctx, t, r, nodeName)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-1", testLadder, time.Now(), false)

	first, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)
	setTierCRStatus(ctx, t, r, first.Request(), "Failed")

	node, err := testClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	beforeSecondTier := node.Annotations[annotation.AnnotationKey]

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-2", testLadder, time.Now(), false)

	second, _ := escalationState(ctx, t, r, nodeName)
	require.Equal(t, 2, second.Tier)

	setRemediationAnnotation(ctx, t, r, nodeName, beforeSecondTier)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-3", testLadder, time.Now(), false)

	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 2, "the second tier must keep one CR")

	again, _ := escalationState(ctx, t, r, nodeName)
	assert.Equal(t, 2, again.Tier)
	assert.Equal(t, second.Request(), again.Request(), "the record must name the CR that the second tier created")
}

// TestEscalation_EndedLadder_StaysFailedWhenAnotherFaultRecovers shows that the recovery of another fault on the node
// keeps the label remediation-failed of a fault whose ladder ended, although its first health event was remediated.
func TestEscalation_EndedLadder_StaysFailedWhenAnotherFaultRecovers(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newEscalationReconciler(t, true, 0)
	nodeName := "test-node-escalation-ended"
	firstEventID := "ladder-ended-1"

	prepareLadderNodeFor(ctx, t, r, &protos.HealthEvent{Id: firstEventID, Agent: ladderAgent,
		ComponentClass: ladderClass, CheckName: ladderCheck, NodeName: nodeName, IsFatal: true,
		RecommendedAction: protos.RecommendedAction_USE_ESCALATION_LADDER, EscalationActions: testLadder})

	reconcileFaultEvent(ctx, t, r, nodeName, firstEventID, testLadder, time.Now(), false)

	for i, tier := range []int{1, 2} {
		current, ok := escalationState(ctx, t, r, nodeName)
		require.True(t, ok)
		require.Equal(t, tier, current.Tier)
		setTierCRStatus(ctx, t, r, current.Request(), "Failed")
		reconcileFaultEvent(ctx, t, r, nodeName, firstEventID+"-again-"+string(rune('a'+i)), testLadder, time.Now(),
			false)
	}

	require.Equal(t, string(statemanager.RemediationFailedLabelValue), nodeStateLabel(ctx, t, nodeName))

	// The store holds the first health event of the fault as remediated: its first tier created a CR.
	remediated := true
	r.healthEventStore.(*MockHealthEventStore).FindHealthEventsByQueryFn = func(context.Context,
		datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
		return []datastore.HealthEventWithStatus{{HealthEventStatus: datastore.HealthEventStatus{
			FaultRemediated:     &remediated,
			RemediationDecision: &datastore.RemediationDecision{Action: testLadder[0]},
		}}}, nil
	}

	reconcileCheckEvent(ctx, t, r, nodeName, "other-fault-recovered", "OtherCheck", nil, time.Now(), true)

	assert.Equal(t, string(statemanager.RemediationFailedLabelValue), nodeStateLabel(ctx, t, nodeName),
		"the ended ladder must keep the node remediation-failed")
}

// setTierCRStatus sets the status of the RebootNode CR, then waits until the status checker of the reconciler reads
// it. The checker reads through the cache, which can lag the write.
func setTierCRStatus(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, crName, status string) {
	t.Helper()

	updateRebootNodeStatus(ctx, t, crName, status)

	want := map[string]crstatus.CRState{
		"Succeeded":  crstatus.CRStateSucceeded,
		"Failed":     crstatus.CRStateFailed,
		"InProgress": crstatus.CRStateInProgress,
	}[status]

	require.Eventually(t, func() bool {
		state, _, err := r.Config.RemediationClient.GetStatusChecker().GetCRResult(ctx, "RESTART_VM", crName, "")

		return err == nil && state == want
	}, 10*time.Second, 50*time.Millisecond, "the status checker must read status %s of CR %s", status, crName)
}

// failingUpdateClient fails each update for which fail returns true.
type failingUpdateClient struct {
	ctrlclient.Client
	fail func(obj ctrlclient.Object) bool
}

func (c *failingUpdateClient) Update(ctx context.Context, obj ctrlclient.Object,
	opts ...ctrlclient.UpdateOption) error {
	if c.fail(obj) {
		return errors.New("injected failure of the update")
	}

	return c.Client.Update(ctx, obj, opts...)
}

// TestEscalation_LostRecordOfATier_HealthyEventWaitsForItsCR shows that when the record of the second tier fails after
// its CR was created, a healthy event of the fault still waits for that CR before it clears the ladder.
func TestEscalation_LostRecordOfATier_HealthyEventWaitsForItsCR(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	// While armed, the write that records the second tier on the node fails. The second tier runs RESTART_BM.
	var failTierRecord atomic.Bool

	c := &failingUpdateClient{Client: ctrlRuntimeClient, fail: func(obj ctrlclient.Object) bool {
		return failTierRecord.Load() && strings.Contains(obj.GetAnnotations()[annotation.AnnotationKey],
			`"actionName":"RESTART_BM"`)
	}}

	r := newEscalationReconcilerWith(t, c, true, 0)
	nodeName := "test-node-escalation-lost-record-healthy"
	prepareLadderNode(ctx, t, r, nodeName)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-healthy-1", testLadder, time.Now(), false)

	first, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)
	setTierCRStatus(ctx, t, r, first.Request(), "Failed")

	failTierRecord.Store(true)
	require.Error(t, tryReconcileCheckEvent(ctx, r, nodeName, "ladder-lost-healthy-2", ladderCheck, testLadder,
		time.Now(), false))
	failTierRecord.Store(false)
	syncRemediationState(ctx, t, r, nodeName)

	recorded, _ := escalationState(ctx, t, r, nodeName)
	require.Equal(t, 1, recorded.Tier, "the record of the second tier must have failed")
	require.NotNil(t, recorded.Pending)

	crs := rebootNodesOf(ctx, t, nodeName)
	require.Len(t, crs, 2, "the CR of the second tier must exist")
	setTierCRStatus(ctx, t, r, recorded.Pending.Request, "InProgress")

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-healthy-3", nil, time.Now(), true)

	current, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok, "the ladder must stay while the CR of the second tier runs")
	assert.Equal(t, 2, current.Tier, "the CR of the second tier must be recorded")
	assert.Equal(t, recorded.Pending.Request, current.Request())
	assert.Nil(t, current.Pending)

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)
	assert.Equal(t, recorded.Pending.Request, state.EquivalenceGroups["restart"].MaintenanceCR,
		"the equivalence group must name the CR, so events of other faults in the group find it")
	assert.Equal(t, "RESTART_BM", state.EquivalenceGroups["restart"].ActionName)

	setTierCRStatus(ctx, t, r, current.Request(), "Succeeded")
	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-healthy-4", nil, time.Now(), true)

	_, ok = escalationState(ctx, t, r, nodeName)
	assert.False(t, ok, "the healthy event must clear the ladder once the CR finished")
}

// TestEscalation_LostRecordOfATier_KeepsTheRunningCROfAnotherFault shows that when the record of the second tier fails
// after its CR was created, and another fault then creates a CR in the same equivalence group, the later adoption of
// the second tier keeps the group on the CR of the other fault while that CR runs.
func TestEscalation_LostRecordOfATier_KeepsTheRunningCROfAnotherFault(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	// While armed, the write that records the second tier on the node fails. The second tier runs RESTART_BM.
	var failTierRecord atomic.Bool

	c := &failingUpdateClient{Client: ctrlRuntimeClient, fail: func(obj ctrlclient.Object) bool {
		return failTierRecord.Load() && strings.Contains(obj.GetAnnotations()[annotation.AnnotationKey],
			`"actionName":"RESTART_BM"`)
	}}

	r := newEscalationReconcilerWith(t, c, true, 0)
	nodeName := "test-node-escalation-lost-record-other-fault"
	prepareLadderNodeFor(ctx, t, r, &protos.HealthEvent{Agent: ladderAgent, ComponentClass: ladderClass,
		CheckName: ladderCheck, NodeName: nodeName, IsFatal: true},
		&protos.HealthEvent{Agent: ladderAgent, ComponentClass: ladderClass, CheckName: "OtherCheck",
			NodeName: nodeName, IsFatal: true})

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-other-1", testLadder, time.Now(), false)

	first, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)
	setTierCRStatus(ctx, t, r, first.Request(), "Failed")

	failTierRecord.Store(true)
	require.Error(t, tryReconcileCheckEvent(ctx, r, nodeName, "ladder-lost-other-2", ladderCheck, testLadder,
		time.Now(), false))
	failTierRecord.Store(false)
	syncRemediationState(ctx, t, r, nodeName)

	recorded, _ := escalationState(ctx, t, r, nodeName)
	require.NotNil(t, recorded.Pending, "the record of the second tier must have failed")

	// The group no longer records the failed CR of the first tier, so another fault of the group creates its own CR.
	reconcileCheckEvent(ctx, t, r, nodeName, "other-fault-1", "OtherCheck", nil, time.Now(), false)

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)

	other := state.EquivalenceGroups["restart"].MaintenanceCR
	require.NotEqual(t, first.Request(), other, "the other fault must have created a CR")
	require.NotEqual(t, recorded.Pending.Request, other)
	setTierCRStatus(ctx, t, r, other, "InProgress")
	setTierCRStatus(ctx, t, r, recorded.Pending.Request, "InProgress")

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-lost-other-3", testLadder, time.Now(), false)

	current, _ := escalationState(ctx, t, r, nodeName)
	assert.Equal(t, 2, current.Tier, "the CR of the second tier must be recorded")
	assert.Equal(t, recorded.Pending.Request, current.Request())
	assert.Equal(t, "restart", current.Group)

	state, _, err = r.annotationManager.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)
	assert.Equal(t, other, state.EquivalenceGroups["restart"].MaintenanceCR,
		"the equivalence group must keep the running CR of the other fault")

	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 3, "the adoption must not create a CR")
}

// TestEscalation_FaultNoLongerQuarantined_DoesNotEndTheLadder shows that a late event of a fault that fault-quarantine
// no longer holds does not end its ladder or label the node remediation-failed, while another fault holds the node.
func TestEscalation_FaultNoLongerQuarantined_DoesNotEndTheLadder(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newEscalationReconciler(t, true, 0)
	nodeName := "test-node-escalation-not-quarantined"
	prepareLadderNode(ctx, t, r, nodeName)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-gone-1", testLadder, time.Now(), false)

	first, _ := escalationState(ctx, t, r, nodeName)
	setTierCRStatus(ctx, t, r, first.Request(), "Failed")
	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-gone-2", testLadder, time.Now(), false)

	second, _ := escalationState(ctx, t, r, nodeName)
	require.Equal(t, 2, second.Tier)
	setTierCRStatus(ctx, t, r, second.Request(), "Failed")

	// fault-quarantine now holds the node only for another fault.
	quarantined := fqannotation.NewHealthEventsAnnotationMap()
	quarantined.AddOrUpdateEvent(&protos.HealthEvent{Agent: ladderAgent, ComponentClass: ladderClass,
		CheckName: "OtherCheck", NodeName: nodeName, IsFatal: true})

	value, err := json.Marshal(quarantined)
	require.NoError(t, err)

	err = retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node, err := testClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}

		node.Annotations[fqcommon.QuarantineHealthEventAnnotationKey] = string(value)
		_, err = testClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})

		return err
	})
	require.NoError(t, err)

	before := nodeStateLabel(ctx, t, nodeName)
	require.NotEqual(t, string(statemanager.RemediationFailedLabelValue), before)

	reconcileFaultEvent(ctx, t, r, nodeName, "ladder-gone-3", testLadder, time.Now(), false)

	assert.Equal(t, before, nodeStateLabel(ctx, t, nodeName), "the label must not change")

	current, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)
	assert.False(t, current.Ended, "the ladder must not end")
}

// TestEscalation_FleetLimit_HoldsANewNodeUntilAPlaceIsFree shows that a fault on a node past the limit repeats its
// tier, and that it moves to the next tier once the ladder of the counted node ended.
func TestEscalation_FleetLimit_HoldsANewNodeUntilAPlaceIsFree(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newLimitedEscalationReconciler(t, ctrlRuntimeClient, true, 0, 1)
	limiter, ok := r.Config.FleetLimit.(*fleetlimit.Limiter)
	require.True(t, ok)

	first, second := "test-node-fleet-limit-a", "test-node-fleet-limit-b"
	prepareLadderNode(ctx, t, r, first)
	prepareLadderNode(ctx, t, r, second)

	failFirstTier := func(nodeName, eventID string) {
		t.Helper()

		reconcileFaultEvent(ctx, t, r, nodeName, eventID+"-1", testLadder, time.Now(), false)

		current, ok := escalationState(ctx, t, r, nodeName)
		require.True(t, ok)
		setTierCRStatus(ctx, t, r, current.Request(), "Failed")
	}

	failFirstTier(first, "fleet-a")
	reconcileFaultEvent(ctx, t, r, first, "fleet-a-2", testLadder, time.Now(), false)

	current, _ := escalationState(ctx, t, r, first)
	require.Equal(t, 2, current.Tier, "the first node is under the limit")

	failFirstTier(second, "fleet-b")
	reconcileFaultEvent(ctx, t, r, second, "fleet-b-2", testLadder, time.Now(), false)

	held, _ := escalationState(ctx, t, r, second)
	assert.Equal(t, 1, held.Tier, "the second node is past the limit, so its fault must stay on its tier")
	assert.Equal(t, "RESTART_VM", restartAction(ctx, t, r, second), "the fault must repeat its current tier")
	assert.Len(t, rebootNodesOf(ctx, t, second), 2)

	// The last tier of the first node fails, so its ladder ends and its place is free.
	setTierCRStatus(ctx, t, r, current.Request(), "Failed")
	reconcileFaultEvent(ctx, t, r, first, "fleet-a-3", testLadder, time.Now(), false)

	require.Eventually(t, func() bool {
		admitted, err := limiter.Admit(second)

		return err == nil && admitted
	}, 10*time.Second, 50*time.Millisecond, "the ended ladder must free its place")

	setTierCRStatus(ctx, t, r, held.Request(), "Failed")
	reconcileFaultEvent(ctx, t, r, second, "fleet-b-3", testLadder, time.Now(), false)

	current, _ = escalationState(ctx, t, r, second)
	assert.Equal(t, 2, current.Tier, "the second node must move to its next tier once a place is free")
}
