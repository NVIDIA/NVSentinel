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

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// selectedActionConfig configures two actions in two equivalence groups, so a test can tell which action an event
// was handled by.
func selectedActionConfig() *config.TomlConfig {
	return &config.TomlConfig{
		RemediationActions: map[string]config.MaintenanceResource{
			protos.RecommendedAction_RESTART_BM.String(): {EquivalenceGroup: "restart"},
			"EXTERNAL_REPAIR": {EquivalenceGroup: "repair"},
		},
	}
}

// testRawDecidedHealthEvent returns testRawHealthEvent with an action that fault-remediation recorded.
func testRawDecidedHealthEvent(id, nodeName string, action protos.RecommendedAction,
	recordedAction string) datastore.Event {
	event := testRawHealthEvent(id, nodeName, action)
	event["healtheventstatus"].(map[string]any)["remediationdecision"] = map[string]any{"action": recordedAction}

	return event
}

// TestHandleRemediationEvent_RecordedActionWins checks that a pass reads the recorded action of the event, not the
// action of the event, for the equivalence group, the unsupported check, the decision and the CR.
func TestHandleRemediationEvent_RecordedActionWins(t *testing.T) {
	const (
		nodeName = "test-node"
		recordID = "decided-event"
	)

	tests := []struct {
		name string
		// recordedAction is the action of the remediation decision on the event, or "" for no decision.
		recordedAction string
		wantCRAction   string
		wantCRGroup    string
		wantDecision   []string
		wantRemediated []bool
	}{
		{
			name:           "no recorded action uses the action of the event and records it",
			wantCRAction:   "RESTART_BM",
			wantCRGroup:    "restart",
			wantDecision:   []string{"RESTART_BM"},
			wantRemediated: []bool{true},
		},
		{
			name:           "a recorded action wins over the action of the event",
			recordedAction: "EXTERNAL_REPAIR",
			wantCRAction:   "EXTERNAL_REPAIR",
			wantCRGroup:    "repair",
			wantRemediated: []bool{true},
		},
		{
			name:           "a recorded action with no configuration is unsupported",
			recordedAction: "UNCONFIGURED_ACTION",
			wantRemediated: []bool{false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			var (
				crActions []string
				crGroups  []string
			)

			mockK8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(_ context.Context, data *events.HealthEventData,
					groupConfig *common.EquivalenceGroupConfig) (string, error) {
					crActions = append(crActions, data.Action)
					crGroups = append(crGroups, groupConfig.EffectiveEquivalenceGroup)

					return "maintenance-cr", nil
				},
				annotationManagerOverride: &MockNodeAnnotationManager{},
				mockStatusChecker:         &mockStatusChecker{stateByCR: map[string]crstatus.CRState{}},
				configOverride:            selectedActionConfig(),
			}

			cfg := ReconcilerConfig{
				RemediationClient: mockK8sClient,
				StateManager: &statemanager.MockStateManager{
					UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
						statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
						return true, nil
					},
				},
				NodeReader: newMockNodeReader(quarantineAnnotationForTest(t, testAnnotationHealthEvent(
					recordID, nodeName, protos.RecommendedAction_RESTART_BM, "GPU-test"))),
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			var (
				decisions  []string
				remediated []bool
			)

			mockStore := &MockHealthEventStore{
				FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) (
					[]datastore.HealthEventWithStatus, error) {
					quarantined := datastore.Quarantined
					return []datastore.HealthEventWithStatus{{
						HealthEventStatus: datastore.HealthEventStatus{NodeQuarantined: &quarantined},
					}}, nil
				},
				UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
					assert.Equal(t, recordID, id)

					if status.RemediationDecision != nil {
						decisions = append(decisions, status.RemediationDecision.Action)
					}

					if status.FaultRemediated != nil {
						remediated = append(remediated, *status.FaultRemediated)
					}

					return nil
				},
			}

			status := &protos.HealthEventStatus{
				NodeQuarantined:        string(model.Quarantined),
				UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.AlreadyDrained)},
			}
			if tt.recordedAction != "" {
				status.RemediationDecision = &protos.RemediationDecision{Action: tt.recordedAction}
			}

			healthEventDoc := &events.HealthEventDoc{
				ID:                recordID,
				CreatedAt:         time.Now(),
				HealthEvent:       testAnnotationHealthEvent("", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-test"),
				HealthEventStatus: status,
			}
			eventWithToken := datastore.EventWithToken{
				Event:       testRawHealthEvent(recordID, nodeName, protos.RecommendedAction_RESTART_BM),
				ResumeToken: []byte("resume-token"),
			}

			_, err := r.handleRemediationEvent(ctx, healthEventDoc, eventWithToken, &MockChangeStreamWatcher{}, mockStore)
			require.NoError(t, err)

			if tt.wantCRAction == "" {
				assert.Empty(t, crActions, "an unsupported action must not get a CR")
			} else {
				assert.Equal(t, []string{tt.wantCRAction}, crActions, "the CR uses the selected action")
				assert.Equal(t, []string{tt.wantCRGroup}, crGroups, "the CR uses the group of the selected action")
			}

			assert.Equal(t, tt.wantDecision, decisions, "only an event without a recorded action records one")
			assert.Equal(t, tt.wantRemediated, remediated)
		})
	}
}

// TestCloseStaleEquivalentEvents_RecordedAction checks that the session cleanup finds the group of another event of
// the node from the action recorded on that event.
func TestCloseStaleEquivalentEvents_RecordedAction(t *testing.T) {
	const nodeName = "test-node"

	rawEvents := []datastore.Event{
		// The action of the event has no configuration, but the event was decided as a restart.
		testRawDecidedHealthEvent("decided-restart", nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "RESTART_BM"),
		// The action of the event is a restart, but the event was decided as a repair, which the restart CR does
		// not cover.
		testRawDecidedHealthEvent("decided-repair", nodeName, protos.RecommendedAction_RESTART_BM, "EXTERNAL_REPAIR"),
	}

	updates := make(map[string]datastore.HealthEventStatus)
	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryBatchedFn: func(_ context.Context, _ datastore.QueryBuilder, _ int,
			fn func([]datastore.HealthEventWithStatus) error) error {
			batch := make([]datastore.HealthEventWithStatus, 0, len(rawEvents))
			for _, rawEvent := range rawEvents {
				batch = append(batch, datastore.HealthEventWithStatus{RawEvent: rawEvent})
			}

			return fn(batch)
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			updates[id] = status
			return nil
		},
	}

	cfg := ReconcilerConfig{RemediationClient: &MockK8sClient{configOverride: selectedActionConfig()}}
	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)

	state := &annotation.RemediationStateAnnotation{
		EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
			"restart": {MaintenanceCR: "maintenance-test-node-event-a", ActionName: "RESTART_BM"},
		},
	}

	err := r.closeStaleEquivalentEvents(context.Background(), nodeName, model.UnQuarantined, time.Time{}, state, mockStore)
	require.NoError(t, err)

	require.Contains(t, updates, "decided-restart", "the restart CR covers the event decided as a restart")
	require.NotNil(t, updates["decided-restart"].FaultRemediated)
	assert.True(t, *updates["decided-restart"].FaultRemediated)
	assert.NotContains(t, updates, "decided-repair", "the restart CR does not cover the event decided as a repair")
}

// TestActiveEventForcesRemediationFailed_RecordedAction checks that partial recovery decides whether an active event
// is supported from the action recorded on that event.
func TestActiveEventForcesRemediationFailed_RecordedAction(t *testing.T) {
	const (
		nodeName = "test-node"
		eventID  = "active-event"
	)

	tests := []struct {
		name           string
		eventAction    protos.RecommendedAction
		recordedAction string
		wantFailed     bool
	}{
		{
			name:           "an unconfigured recorded action forces remediation-failed",
			eventAction:    protos.RecommendedAction_RESTART_BM,
			recordedAction: "UNCONFIGURED_ACTION",
			wantFailed:     true,
		},
		{
			name:           "a configured recorded action does not, though the action of the event has no configuration",
			eventAction:    protos.RecommendedAction_CONTACT_SUPPORT,
			recordedAction: "RESTART_BM",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			remediated := true
			mockStore := &MockHealthEventStore{
				FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) (
					[]datastore.HealthEventWithStatus, error) {
					return []datastore.HealthEventWithStatus{{
						HealthEventStatus: datastore.HealthEventStatus{
							FaultRemediated:     &remediated,
							RemediationDecision: &datastore.RemediationDecision{Action: tt.recordedAction},
						},
					}}, nil
				},
			}

			cfg := ReconcilerConfig{RemediationClient: &MockK8sClient{configOverride: selectedActionConfig()}}
			r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)

			activeEvent := testAnnotationHealthEvent(eventID, nodeName, tt.eventAction, "GPU-test")

			var (
				sawSuccess bool
				stopped    int
			)

			failed, err := r.activeEventForcesRemediationFailed(context.Background(), nodeName, activeEvent,
				&annotation.RemediationStateAnnotation{}, mockStore, &sawSuccess, &stopped)
			require.NoError(t, err)
			assert.Equal(t, tt.wantFailed, failed)
			assert.Equal(t, !tt.wantFailed, sawSuccess, "a supported, remediated event counts as a success")
		})
	}
}
