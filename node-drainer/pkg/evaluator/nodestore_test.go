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

package evaluator

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
)

// unitNode is the node of the Kubernetes-mode tables.
const unitNode = "unit-node"

// unitBuiltIn returns an evaluator with the built-in drain only.
func unitBuiltIn(t *testing.T) *NodeDrainEvaluator {
	t.Helper()

	e, _ := newDecisionEvaluator(t, false, "", []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
		map[string]*v1.Node{unitNode: labelledNode(unitNode, nil)})

	return e
}

// unitPartial returns unitBuiltIn with partial drains on.
func unitPartial(t *testing.T) *NodeDrainEvaluator {
	t.Helper()

	e := unitBuiltIn(t)
	e.config.PartialDrainEnabled = true

	return e
}

// unitSelector returns an evaluator whose custom drain selects unitNode.
func unitSelector(t *testing.T) *NodeDrainEvaluator {
	t.Helper()

	e, _ := newNodeSelectorEvaluator(t, "pool=custom",
		map[string]*v1.Node{unitNode: labelledNode(unitNode, map[string]string{"pool": "custom"})})

	return e
}

// unitSelectorCacheLags returns an evaluator whose custom drain selects nodes with pool=custom. Its Node cache shows
// unitNode with no labels, as a cache that has not seen the label yet.
func unitSelectorCacheLags(t *testing.T) *NodeDrainEvaluator {
	t.Helper()

	e, _ := newNodeSelectorEvaluator(t, "pool=custom", map[string]*v1.Node{unitNode: labelledNode(unitNode, nil)})

	return e
}

// unitStop returns a builder of an evaluator with one stop rule set, on unitNode with labels.
func unitStop(rule, expression string, labels map[string]string) func(t *testing.T) *NodeDrainEvaluator {
	return func(t *testing.T) *NodeDrainEvaluator {
		t.Helper()

		return newStopEvaluator(t, rule, expression, map[string]*v1.Node{unitNode: labelledNode(unitNode, labels)})
	}
}

// unitRequireNoReads checks that an evaluation of Kubernetes mode read no pod and listed no custom drain of the
// node. node-drainer records a decision before any drain, and it reads a custom drain only by the name in its record.
// It also checks that the evaluation read no Node from the API server, because the pass gives its live Node.
func unitRequireNoReads(t *testing.T, e *NodeDrainEvaluator) {
	t.Helper()

	assert.Zero(t, e.informers.(*nodeSelectorInformers).podChecks, "the decision evaluates no pod")
	assert.Zero(t, e.informers.(*nodeSelectorInformers).liveReads, "the decision reads only the Node of the pass")

	if client, ok := e.customDrainClient.(*countingCustomDrainClient); ok {
		assert.Zero(t, client.existsCalls, "Kubernetes mode reads no custom drain of the node")
	}
}

// EvaluateFault decides a fault in the order of database mode and writes nothing (ADR-067, "Drain decision"). The
// decision of a session keeps its recorded method, and a recorded method that the configuration cannot run waits. A
// skip and a stop come before a join, as they come before the check for a drain that covers the event. The stop rule
// sets and customDrain.nodeSelector read the live Node of the pass, also when the Node cache shows other labels.
func TestEvaluateFault_Faults_DecideWithoutWriting(t *testing.T) {
	gpuReset := &protos.HealthEvent{
		NodeName: unitNode, RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
		EntitiesImpacted: []*protos.Entity{{EntityType: "NIC", EntityValue: "eth0"}},
	}

	tests := []struct {
		name      string
		evaluator func(t *testing.T) *NodeDrainEvaluator
		event     *protos.HealthEvent // nil is a fault of unitNode with no overrides
		method    string              // the method of the session
		ruleSet   string              // the rule set of the session
		joins     bool                // the fault joins a drain record of the session
		// passLabels are the labels of the live Node that the pass read. nil gives the Node of the cache.
		passLabels map[string]string
		// wantMethod and wantRuleSet are the decision. With no wantMethod, the result is an early result.
		wantMethod  string
		wantRuleSet string
		wantAction  DrainAction
		wantErr     bool
		wantCounted string // a processing error type that the evaluation counts once
	}{
		{
			name: "skip gives AlreadyDrained with the skip label values", evaluator: unitBuiltIn,
			event:      &protos.HealthEvent{NodeName: unitNode, DrainOverrides: &protos.BehaviourOverrides{Skip: true}},
			joins:      true,
			wantAction: ActionMarkAlreadyDrained,
		},
		{
			name:       "a stop rule match gives a stop",
			evaluator:  unitStop("unit-stop-match", stopPoolExpression, map[string]string{"pool": "quarantine-only"}),
			joins:      true,
			wantAction: ActionStop,
		},
		{
			name:       "a stop rule set reads the live Node of the pass, not the cache",
			evaluator:  unitStop("unit-stop-pass", stopPoolExpression, nil),
			passLabels: map[string]string{"pool": "quarantine-only"},
			wantAction: ActionStop,
		},
		{
			name:      "a stop rule error gives an error",
			evaluator: unitStop("unit-stop-error", stopBrokenExpression, map[string]string{"other": "value"}),
			wantErr:   true,
		},
		{
			name: "a scoped action without its entity gives an error", evaluator: unitPartial,
			event: gpuReset, wantErr: true,
		},
		{
			name: "a session with no method takes the custom drain of the node selector", evaluator: unitSelector,
			wantMethod: model.DrainMethodCustom, wantRuleSet: model.CustomDrainNodeSelectorRuleSet,
		},
		{
			name: "customDrain.nodeSelector reads the live Node of the pass, not the cache", evaluator: unitSelectorCacheLags,
			passLabels: map[string]string{"pool": "custom"},
			wantMethod: model.DrainMethodCustom, wantRuleSet: model.CustomDrainNodeSelectorRuleSet,
		},
		{
			name: "the recorded method of the session is kept", evaluator: unitSelector,
			method: model.DrainMethodBuiltIn, wantMethod: model.DrainMethodBuiltIn,
		},
		{
			name: "a recorded custom drain with custom drain off waits and counts", evaluator: unitBuiltIn,
			method: model.DrainMethodCustom, wantAction: ActionWait,
			wantCounted: metrics.ErrorTypeRecordedCustomDrainUnavailable,
		},
		{
			name: "a recorded built-in rule set that is gone keeps the method and counts", evaluator: unitBuiltIn,
			method: model.DrainMethodBuiltIn, ruleSet: "removed",
			wantMethod: model.DrainMethodBuiltIn, wantRuleSet: "removed",
			wantCounted: metrics.ErrorTypeRecordedRuleSetMissing,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := tt.evaluator(t)

			event := tt.event
			if event == nil {
				event = &protos.HealthEvent{NodeName: unitNode}
			}

			var countedBefore float64
			if tt.wantCounted != "" {
				countedBefore = counterValue(t, metrics.ProcessingErrors, tt.wantCounted, unitNode)
			}

			node, err := e.informers.GetNode(unitNode)
			require.NoError(t, err)

			if tt.passLabels != nil {
				node = labelledNode(unitNode, tt.passLabels)
			}

			decision, early, err := e.EvaluateFault(t.Context(), event, node, tt.method, tt.ruleSet,
				func(*protos.Entity) bool { return tt.joins })
			unitRequireNoReads(t, e)

			if tt.wantErr {
				require.Error(t, err)
				require.Nil(t, decision)
				require.Nil(t, early)

				return
			}

			require.NoError(t, err)

			if tt.wantMethod != "" {
				require.Nil(t, early)
				require.Equal(t, tt.wantMethod, decision.GetMethod())
				require.Equal(t, tt.wantRuleSet, decision.GetRuleSet())

				if tt.wantCounted != "" {
					require.Equal(t, countedBefore+1, counterValue(t, metrics.ProcessingErrors, tt.wantCounted, unitNode))
				}

				return
			}

			require.Nil(t, decision, "an early result comes with no decision")
			require.Equal(t, tt.wantAction, early.Action)

			switch tt.wantAction {
			case ActionMarkAlreadyDrained:
				require.Equal(t, drainSkippedFrom, early.DrainSucceededFrom)
			case ActionStop:
				require.True(t, early.DrainDecision.GetStopped())
			}

			if tt.wantCounted != "" {
				require.Equal(t, countedBefore+1, counterValue(t, metrics.ProcessingErrors, tt.wantCounted, unitNode))
			}
		})
	}
}

// EvaluateRecordedDrain returns the next step of a Running drain record (ADR-067, "Drain result"). A custom drain gets
// the step that creates it, and node-drainer then reads the custom drain only by the name in the record. The step
// lists no namespace, because node-drainer lists the namespaces only before a create.
func TestEvaluateRecordedDrain_RecordedMethods_GiveTheNextStepOfTheRecord(t *testing.T) {
	gpu0 := &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-0"}

	tests := []struct {
		name        string
		evaluator   func(t *testing.T) *NodeDrainEvaluator
		decision    *protos.DrainDecision
		wantAction  DrainAction
		wantCounted string // a processing error type that the evaluation counts once
	}{
		{
			name: "a built-in drain with no pod left succeeds", evaluator: unitBuiltIn,
			decision: &protos.DrainDecision{Method: model.DrainMethodBuiltIn}, wantAction: ActionUpdateStatus,
		},
		{
			name: "a custom drain gets the scope of its create and lists no namespace", evaluator: unitSelector,
			decision: &protos.DrainDecision{Method: model.DrainMethodCustom, Scope: gpu0}, wantAction: ActionCreateCR,
		},
		{
			name: "a recorded custom drain with custom drain off waits and counts", evaluator: unitBuiltIn,
			decision:   &protos.DrainDecision{Method: model.DrainMethodCustom},
			wantAction: ActionWait, wantCounted: metrics.ErrorTypeRecordedCustomDrainUnavailable,
		},
		{
			name: "a recorded built-in rule set that is gone drains and counts", evaluator: unitBuiltIn,
			decision:   &protos.DrainDecision{Method: model.DrainMethodBuiltIn, RuleSet: "removed"},
			wantAction: ActionUpdateStatus, wantCounted: metrics.ErrorTypeRecordedRuleSetMissing,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := tt.evaluator(t)

			var countedBefore float64
			if tt.wantCounted != "" {
				countedBefore = counterValue(t, metrics.ProcessingErrors, tt.wantCounted, unitNode)
			}

			// The event has an ID, so the database path reaches the client of the custom drains of the node.
			action, err := e.EvaluateRecordedDrain(t.Context(), &protos.HealthEvent{NodeName: unitNode, Id: "uid-1"},
				tt.decision)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, action.Action)

			if client, ok := e.customDrainClient.(*countingCustomDrainClient); ok {
				assert.Zero(t, client.existsCalls, "Kubernetes mode reads no custom drain of the node")
			}

			if tt.wantAction == ActionCreateCR {
				require.Nil(t, action.Namespaces)
				require.Zero(t, e.informers.(*nodeSelectorInformers).namespaceLists, "a poll lists no namespace")
				require.Equal(t, gpu0, action.PartialDrainEntity)
			}

			if tt.wantCounted != "" {
				require.Equal(t, countedBefore+1, counterValue(t, metrics.ProcessingErrors, tt.wantCounted, unitNode))
			}
		})
	}
}
