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
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// newDryRunTestReconciler builds a reconciler with the stop rule sets compiled, and dry run on or off for both the
// remediation client and the reconciler, as the initializer does.
func newDryRunTestReconciler(t *testing.T, dryRun bool,
	ruleSets ...config.RemediationRuleSet) (*FaultRemediationReconciler, *stopTestStore) {
	t.Helper()

	remediationClient, err := remediation.NewRemediationClient(ctrlRuntimeClient, dryRun, config.TomlConfig{
		Template:           config.Template{MountPath: "./templates"},
		RemediationActions: restartRemediationActions,
	})
	require.NoError(t, err)

	evaluator, err := ruleset.Compile(ruleSets)
	require.NoError(t, err)

	cfg := ReconcilerConfig{
		RemediationClient: remediationClient,
		StateManager:      statemanager.NewStateManager(testClient),
		NodeReader:        ctrlRuntimeAPIReader,
		UpdateMaxRetries:  3,
		UpdateRetryDelay:  100 * time.Millisecond,
		RuleSets:          evaluator,
	}

	store := newStopTestStore()

	return NewFaultRemediationReconciler(nil, NewMockChangeStreamWatcher(), store, cfg, dryRun), store
}

// TestReconciler_DryRunStateLabel runs each event once outside dry run and once in dry run. The run outside dry run
// is the guard that the event changes the label. Dry run sets no node state label, with a plain set or with a set
// that checks the current value, and records the same decision and outcome for the event as outside dry run. A
// removal still clears a label left on the node.
func TestReconciler_DryRunStateLabel(t *testing.T) {
	tests := []struct {
		name       string
		label      statemanager.NVSentinelStateLabelValue // the state label on the node before the event; "" for none
		nodeLabels map[string]string
		event      func(eventID, nodeName string) datastore.Event
		wantLive   string // "" means no label
		wantDryRun string
	}{
		{
			name:  "remediation of a drained node",
			label: statemanager.DrainSucceededLabelValue,
			event: func(eventID, nodeName string) datastore.Event {
				return createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM)
			},
			wantLive:   string(statemanager.RemediationSucceededLabelValue),
			wantDryRun: string(statemanager.DrainSucceededLabelValue),
		},
		{
			name: "remediation of a node without the label",
			event: func(eventID, nodeName string) datastore.Event {
				return createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM)
			},
			wantLive: string(statemanager.RemediationSucceededLabelValue),
		},
		{
			name:  "unsupported action on a drained node",
			label: statemanager.DrainSucceededLabelValue,
			event: func(eventID, nodeName string) datastore.Event {
				return createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT)
			},
			wantLive:   string(statemanager.RemediationFailedLabelValue),
			wantDryRun: string(statemanager.DrainSucceededLabelValue),
		},
		{
			name:       "stop of a drained node",
			label:      statemanager.DrainSucceededLabelValue,
			nodeLabels: remediationOffLabels,
			event: func(eventID, nodeName string) datastore.Event {
				return createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM)
			},
			wantLive:   string(statemanager.RemediationStoppedLabelValue),
			wantDryRun: string(statemanager.DrainSucceededLabelValue),
		},
		{
			name:  "unquarantine removes a remediation label",
			label: statemanager.RemediationSucceededLabelValue,
			event: func(_, nodeName string) datastore.Event {
				return createUnquarantineEvent(nodeName)
			},
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stores := map[bool]*stopTestStore{}

			for _, dryRun := range []bool{false, true} {
				ctx := t.Context()
				mode := "live"
				want := tt.wantLive

				if dryRun {
					mode = "dry-run"
					want = tt.wantDryRun
				}

				nodeName := fmt.Sprintf("dry-run-label-%s-%d", mode, i)
				eventID := fmt.Sprintf("dry-run-label-%d-event", i)
				r, store := newDryRunTestReconciler(t, dryRun, remediationOffRuleSet())

				nodeLabels := map[string]string{"test": "label"}
				if tt.label != "" {
					nodeLabels[statemanager.NVSentinelStateLabelKey] = string(tt.label)
				}

				maps.Copy(nodeLabels, tt.nodeLabels)
				createTestNode(ctx, nodeName, quarantinedNodeAnnotations(nodeName), nodeLabels)
				t.Cleanup(func() {
					require.NoError(t, testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{}))
				})

				_, err := reconcileStopEvent(ctx, r, tt.event(eventID, nodeName), eventID)
				require.NoError(t, err, mode)

				assert.Equal(t, want, nodeStateLabel(ctx, t, nodeName), mode)

				stores[dryRun] = store
			}

			assert.Equal(t, stores[false].decisions, stores[true].decisions, "decision in dry run")
			assert.Equal(t, stores[false].remediated, stores[true].remediated, "outcome in dry run")
		})
	}
}
