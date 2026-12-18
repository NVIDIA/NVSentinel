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

// TestTierFailed_SucceededTier_HandoffIsNotJudged shows that after an ExternalRemediationRequest tier succeeded, a
// later health event of the fault does not count as a failed tier, while it does after an automated tier.
func TestTierFailed_SucceededTier_HandoffIsNotJudged(t *testing.T) {
	tests := []struct {
		name       string
		action     string
		wantFailed bool
	}{
		{name: "external request", action: "EXTERNAL", wantFailed: false},
		{name: "automated repair", action: "RESTART_BM", wantFailed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const crName = "tier-2-cr"

			r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{
				configOverride: &config.TomlConfig{
					Escalation: config.Escalation{Enabled: true},
					RemediationActions: map[string]config.MaintenanceResource{
						"RESTART_VM": {EquivalenceGroup: "restart"},
						"RESTART_BM": {EquivalenceGroup: "restart"},
						"EXTERNAL": {EquivalenceGroup: "restart", ApiGroup: managed.ExtRRApiGroup,
							Kind: managed.ExtRRKind},
					},
				},
				mockStatusChecker: &mockStatusChecker{
					stateByCR:  map[string]crstatus.CRState{crName: crstatus.CRStateSucceeded},
					finishedAt: map[string]time.Time{crName: time.Now().Add(-time.Hour)},
				},
			}}, false)

			store := &MockHealthEventStore{
				UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error { return nil },
			}
			e := ladderEvent{
				doc: &events.HealthEventDoc{HealthEventWithStatus: model.HealthEventWithStatus{
					CreatedAt:   time.Now(),
					HealthEvent: &protos.HealthEvent{NodeName: "node-a"},
				}},
				eventWithToken: datastore.EventWithToken{
					Event:       testRawHealthEvent("event-id", "node-a", protos.RecommendedAction_USE_ESCALATION_LADDER),
					ResumeToken: []byte("token"),
				},
				watcher:        NewMockChangeStreamWatcher(),
				store:          store,
			}
			current := annotation.EscalationState{Ladder: []string{"RESTART_VM", tt.action}, Tier: 2,
				Requests: []string{"tier-1-cr", crName}}

			failed, _, err, _ := r.tierFailed(context.Background(), e, current)
			require.NoError(t, err)
			assert.Equal(t, tt.wantFailed, failed)
		})
	}
}
