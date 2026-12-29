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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/managed"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

func TestTryClearEscalation_DeletedNode_LeavesTheEventToTheRecoveryHandler(t *testing.T) {
	nodeName := "deleted-node"

	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{
		annotationManagerOverride: &MockNodeAnnotationManager{getRemediationStateErr: nodeNotFoundErr(nodeName)},
		configOverride:            &config.TomlConfig{Escalation: config.Escalation{Enabled: true}},
	}}, false)

	doc := &events.HealthEventDoc{HealthEvent: &protos.HealthEvent{NodeName: nodeName, IsHealthy: true}}

	result, err := r.tryClearEscalation(context.Background(), doc)
	require.NoError(t, err)
	assert.True(t, result.IsZero())
}

// TestContinueLadder_ExternalRequestTier_RepeatsAfterTheNodeReturns shows that a fault that is still there after an
// ExternalRemediationRequest tier gave the node back gets a new request, as without a ladder, and that an event
// stored during the request is marked remediated.
func TestContinueLadder_ExternalRequestTier_RepeatsAfterTheNodeReturns(t *testing.T) {
	const crName = "tier-2-cr"

	finishedAt := time.Now().Add(-time.Hour)

	tests := []struct {
		name       string
		state      crstatus.CRState
		storedAt   time.Time
		wantRepeat bool
	}{
		{name: "succeeded, fault came back", state: crstatus.CRStateSucceeded, storedAt: time.Now(), wantRepeat: true},
		{name: "succeeded, event stored during the request", state: crstatus.CRStateSucceeded,
			storedAt: finishedAt.Add(10 * time.Second), wantRepeat: false},
		{name: "deleted", state: crstatus.CRStateNotFound, storedAt: time.Now(), wantRepeat: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{
				configOverride: &config.TomlConfig{
					Escalation:         config.Escalation{Enabled: true},
					RemediationActions: externalLadderActions,
				},
				mockStatusChecker: &mockStatusChecker{
					stateByCR:  map[string]crstatus.CRState{crName: tt.state},
					finishedAt: map[string]time.Time{crName: finishedAt},
				},
			}}, false)

			var statuses []datastore.HealthEventStatus

			e := externalLadderEvent(tt.storedAt, &statuses)
			current := annotation.EscalationState{Ladder: []string{"RESTART_VM", "EXTERNAL"}, Tier: 2,
				Requests: []string{"tier-1-cr", crName}}

			res, err, done := r.continueLadder(context.Background(), e, "fault", current)
			require.NoError(t, err)
			assert.Equal(t, !tt.wantRepeat, done)

			if !tt.wantRepeat {
				assert.True(t, res.IsZero(), "the event must be finished, not requeued")
				assert.Nil(t, e.doc.Escalation, "an event stored during the request must not start a request")
				require.Len(t, statuses, 1)
				require.NotNil(t, statuses[0].FaultRemediated)
				assert.True(t, *statuses[0].FaultRemediated, "the event must be marked remediated")

				return
			}

			assert.Equal(t, "EXTERNAL", e.doc.Action)
			require.NotNil(t, e.doc.Escalation)
			assert.Equal(t, 2, e.doc.Escalation.Tier, "the request must repeat the handoff tier")
			assert.Equal(t, crName, e.doc.Escalation.Follows, "the new request must get its own name")
			assert.False(t, e.doc.Escalated, "the attempt cap must count the new request")
		})
	}
}

// TestContinueLadder_EndedLadder_DeletedExternalRequestRepeatsItsTier shows that deleting a failed
// ExternalRemediationRequest gives the node back to NVSentinel after the ladder ended: the fault gets a new request.
func TestContinueLadder_EndedLadder_DeletedExternalRequestRepeatsItsTier(t *testing.T) {
	const crName = "tier-2-cr"

	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{
		configOverride: &config.TomlConfig{
			Escalation:         config.Escalation{Enabled: true},
			RemediationActions: externalLadderActions,
		},
		mockStatusChecker: &mockStatusChecker{stateByCR: map[string]crstatus.CRState{crName: crstatus.CRStateNotFound}},
	}}, false)

	e := externalLadderEvent(time.Now(), nil)
	current := annotation.EscalationState{Ladder: []string{"RESTART_VM", "EXTERNAL"}, Tier: 2,
		Requests: []string{"tier-1-cr", crName}, Ended: true}

	_, err, done := r.continueLadder(context.Background(), e, "fault", current)
	require.NoError(t, err)
	assert.False(t, done, "the event must go on to create the new request")
	assert.Equal(t, "EXTERNAL", e.doc.Action)
	require.NotNil(t, e.doc.Escalation)
	assert.Equal(t, 2, e.doc.Escalation.Tier)
	assert.Equal(t, crName, e.doc.Escalation.Follows)
}

// TestHoldForTier shows when a tier of the ladder of the fault keeps an event whose action a rule set selected.
func TestHoldForTier(t *testing.T) {
	const crName = "tier-cr"

	finishedAt := time.Now().Add(-time.Hour)
	external := annotation.EscalationState{Ladder: []string{"EXTERNAL"}, Tier: 1, Requests: []string{crName}}
	ended := external
	ended.Ended = true
	reboot := annotation.EscalationState{Ladder: []string{"RESTART_VM"}, Tier: 1, Requests: []string{crName}}
	endedReboot := reboot
	endedReboot.Ended = true

	tests := []struct {
		name     string
		current  annotation.EscalationState
		state    crstatus.CRState
		storedAt time.Time
		wantHold bool
		wait     bool
	}{
		{name: "running tier", current: reboot, state: crstatus.CRStateInProgress, wantHold: true, wait: true},
		{name: "running external request", current: external, state: crstatus.CRStateInProgress, wantHold: true, wait: true},
		{name: "event from the repair", current: reboot, state: crstatus.CRStateSucceeded,
			storedAt: finishedAt, wantHold: true},
		{name: "failed external request", current: external, state: crstatus.CRStateFailed, wantHold: true},
		{name: "failed external request, ended", current: ended, state: crstatus.CRStateFailed, wantHold: true},
		{name: "contact support", wantHold: true,
			current: annotation.EscalationState{Ladder: []string{"CONTACT_SUPPORT"}, Tier: 1, Ended: true}},
		{name: "deleted external request, ended", current: ended, state: crstatus.CRStateNotFound},
		{name: "external request returned the node", current: external, state: crstatus.CRStateSucceeded},
		{name: "failed tier", current: reboot, state: crstatus.CRStateFailed},
		{name: "failed last tier, ended", current: endedReboot, state: crstatus.CRStateFailed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storedAt := tt.storedAt
			if storedAt.IsZero() {
				storedAt = time.Now()
			}

			var statuses []datastore.HealthEventStatus

			e := externalLadderEvent(storedAt, &statuses)
			e.doc.RuleSet, e.doc.Action = "partner-repair", "RESTART_BM"

			r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{
				RemediationClient: &MockK8sClient{
					annotationManagerOverride: &MockNodeAnnotationManager{},
					configOverride: &config.TomlConfig{
						Escalation:         config.Escalation{Enabled: true},
						RemediationActions: externalLadderActions,
					},
					mockStatusChecker: &mockStatusChecker{
						stateByCR:  map[string]crstatus.CRState{crName: tt.state},
						finishedAt: map[string]time.Time{crName: finishedAt},
					},
				},
				NodeReader: activeNodeReader(t, e.doc),
				StateManager: &statemanager.MockStateManager{
					UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
						statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
						return true, nil
					},
				},
			}, false)

			res, err, done := r.holdForTier(context.Background(), e, "fault", tt.current)
			require.NoError(t, err)
			assert.Equal(t, tt.wantHold, done)
			assert.Equal(t, tt.wait, !res.IsZero(), "only a running CR queues the event again")
			assert.Equal(t, tt.wantHold && !tt.wait, len(statuses) == 1, "a tier that is not running closes the event")
			assert.Equal(t, "RESTART_BM", e.doc.Action, "the ladder does not replace the action of the rule set")
			assert.Nil(t, e.doc.Escalation)
		})
	}
}

// TestReturnedByExternalSystem_OnlyASucceededOrDeletedRequest shows which tiers return the node to NVSentinel. A
// failed request leaves the node with the external system, and an automated tier or CONTACT_SUPPORT never does.
func TestReturnedByExternalSystem_OnlyASucceededOrDeletedRequest(t *testing.T) {
	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{
		configOverride: &config.TomlConfig{RemediationActions: externalLadderActions},
	}}, false)

	tests := []struct {
		action string
		state  crstatus.CRState
		want   bool
	}{
		{action: "EXTERNAL", state: crstatus.CRStateSucceeded, want: true},
		{action: "EXTERNAL", state: crstatus.CRStateNotFound, want: true},
		{action: "EXTERNAL", state: crstatus.CRStateFailed, want: false},
		{action: "EXTERNAL", state: crstatus.CRStateInProgress, want: false},
		{action: "RESTART_BM", state: crstatus.CRStateSucceeded, want: false},
		{action: "RESTART_BM", state: crstatus.CRStateNotFound, want: false},
		{action: "CONTACT_SUPPORT", state: crstatus.CRStateNotFound, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.action+"/"+string(tt.state), func(t *testing.T) {
			assert.Equal(t, tt.want, r.returnedByExternalSystem(tt.action, tt.state))
		})
	}
}

var externalLadderActions = map[string]config.MaintenanceResource{
	"RESTART_VM": {EquivalenceGroup: "restart"},
	"RESTART_BM": {EquivalenceGroup: "restart"},
	"EXTERNAL":   {EquivalenceGroup: "restart", ApiGroup: managed.ExtRRApiGroup, Kind: managed.ExtRRKind},
}

// externalLadderEvent returns an event of the fault, stored at storedAt. The status updates of the event are appended
// to statuses when it is not nil.
func externalLadderEvent(storedAt time.Time, statuses *[]datastore.HealthEventStatus) ladderEvent {
	return ladderEvent{
		doc: &events.HealthEventDoc{HealthEventWithStatus: model.HealthEventWithStatus{
			CreatedAt:   storedAt,
			HealthEvent: &protos.HealthEvent{NodeName: "node-a"},
		}},
		eventWithToken: datastore.EventWithToken{
			Event:       testRawHealthEvent("event-id", "node-a", protos.RecommendedAction_USE_ESCALATION_LADDER),
			ResumeToken: []byte("token"),
		},
		watcher: NewMockChangeStreamWatcher(),
		store: &MockHealthEventStore{
			UpdateHealthEventStatusFn: func(_ context.Context, _ string, status datastore.HealthEventStatus) error {
				if statuses != nil {
					*statuses = append(*statuses, status)
				}

				return nil
			},
		},
	}
}
