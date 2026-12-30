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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// activeEventStatus is the status that the store holds for one active event of the node.
type activeEventStatus struct {
	action     protos.RecommendedAction
	stopped    bool
	remediated *bool
}

func boolPtr(value bool) *bool {
	return &value
}

// TestPartialRecoveryRecomputesWithStoppedEvents covers the label that a partial recovery computes
// from the remaining active failures when a rule set stopped some of them.
func TestPartialRecoveryRecomputesWithStoppedEvents(t *testing.T) {
	tests := []struct {
		name         string
		currentLabel statemanager.NVSentinelStateLabelValue
		active       map[string]activeEventStatus
		wantLabels   []statemanager.NVSentinelStateLabelValue
	}{
		{
			// The unsupported action proves that the stop is read before the action.
			name:         "every remaining failure is stopped",
			currentLabel: statemanager.RemediationSucceededLabelValue,
			active: map[string]activeEventStatus{
				"event-a": {action: protos.RecommendedAction_RESTART_BM, stopped: true, remediated: boolPtr(false)},
				"event-b": {action: protos.RecommendedAction_CONTACT_SUPPORT, stopped: true, remediated: boolPtr(false)},
			},
			wantLabels: []statemanager.NVSentinelStateLabelValue{statemanager.RemediationStoppedLabelValue},
		},
		{
			name:         "a stopped failure and a remediated failure",
			currentLabel: statemanager.RemediationFailedLabelValue,
			active: map[string]activeEventStatus{
				"event-a": {action: protos.RecommendedAction_RESTART_BM, stopped: true, remediated: boolPtr(false)},
				"event-b": {action: protos.RecommendedAction_RESTART_BM, remediated: boolPtr(true)},
			},
			wantLabels: []statemanager.NVSentinelStateLabelValue{statemanager.RemediationSucceededLabelValue},
		},
		{
			name:         "a stopped failure and a failed failure",
			currentLabel: statemanager.RemediationSucceededLabelValue,
			active: map[string]activeEventStatus{
				"event-a": {action: protos.RecommendedAction_RESTART_BM, stopped: true, remediated: boolPtr(false)},
				"event-b": {action: protos.RecommendedAction_RESTART_BM, remediated: boolPtr(false)},
			},
			wantLabels: []statemanager.NVSentinelStateLabelValue{statemanager.RemediationFailedLabelValue},
		},
		{
			name:         "remediation-stopped is recomputed",
			currentLabel: statemanager.RemediationStoppedLabelValue,
			active: map[string]activeEventStatus{
				"event-b": {action: protos.RecommendedAction_RESTART_BM, remediated: boolPtr(true)},
			},
			wantLabels: []statemanager.NVSentinelStateLabelValue{statemanager.RemediationSucceededLabelValue},
		},
		{
			name:         "a stopped failure and a pending failure",
			currentLabel: statemanager.RemediationFailedLabelValue,
			active: map[string]activeEventStatus{
				"event-a": {action: protos.RecommendedAction_RESTART_BM, stopped: true, remediated: boolPtr(false)},
				"event-b": {action: protos.RecommendedAction_RESTART_BM},
			},
			wantLabels: []statemanager.NVSentinelStateLabelValue{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			nodeName := "test-node"
			recoveryEventID := "event-recovered"
			targetLabels := make([]statemanager.NVSentinelStateLabelValue, 0)

			activeEvents := make([]*protos.HealthEvent, 0, len(tt.active))
			for id, status := range tt.active {
				activeEvents = append(activeEvents, testAnnotationHealthEvent(id, nodeName, status.action, "GPU-"+id))
			}

			mockAnnotationManager := &MockNodeAnnotationManager{
				nodeAnnotations: quarantineAnnotationForTest(t, activeEvents...),
				nodeLabels: map[string]string{
					statemanager.NVSentinelStateLabelKey: string(tt.currentLabel),
				},
			}

			cfg := ReconcilerConfig{
				RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
				StateManager: &statemanager.MockStateManager{
					UpdateNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, _ string,
						newStateLabelValue statemanager.NVSentinelStateLabelValue,
						expectedValues ...statemanager.NVSentinelStateLabelValue) (bool, error) {
						assert.Equal(t, []statemanager.NVSentinelStateLabelValue{tt.currentLabel}, expectedValues)
						targetLabels = append(targetLabels, newStateLabelValue)

						return true, nil
					},
				},
			}

			mockStore := &MockHealthEventStore{
				FindHealthEventsByQueryFn: func(_ context.Context,
					builder datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
					id, isIDQuery := documentIDFromQuery(builder)
					require.True(t, isIDQuery)

					active, ok := tt.active[id]
					require.True(t, ok, "unexpected lookup of event %s", id)

					status := datastore.HealthEventStatus{FaultRemediated: active.remediated}
					if active.stopped {
						status.RemediationDecision = &datastore.RemediationDecision{RuleSet: "stop", Stopped: true}
					}

					return []datastore.HealthEventWithStatus{{HealthEventStatus: status}}, nil
				},
				UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
					assert.Equal(t, recoveryEventID, id)

					return nil
				},
			}

			r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
			mockWatcher := &MockChangeStreamWatcher{}
			eventWithToken := datastore.EventWithToken{
				Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
				ResumeToken: []byte("resume-token"),
			}

			result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

			require.NoError(t, err)
			assert.True(t, result.IsZero())
			assert.Equal(t, tt.wantLabels, targetLabels)
		})
	}
}
