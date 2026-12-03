// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/model/modeltest"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
)

const (
	// stopPoolExpression matches a node only when the pool label is present and has the stop value.
	stopPoolExpression = `"pool" in node.metadata.labels && node.metadata.labels["pool"] == "quarantine-only"`
	// stopBrokenExpression fails on a node that has no pool label. The rule did not test for the key.
	stopBrokenExpression = `node.metadata.labels["pool"] == "quarantine-only"`
)

func TestEvaluateEventWithDatabase_StopRule(t *testing.T) {
	matchNode := labelledNode("match-node", map[string]string{"pool": "quarantine-only"})
	plainNode := labelledNode("plain-node", map[string]string{"other": "value"})

	tests := []struct {
		name       string
		expression string
		nodeName   string
		nodes      map[string]*v1.Node
		event      model.HealthEventWithStatus
		wantAction DrainAction
		wantStatus model.Status
		wantMatch  float64
		wantError  float64
		wantErr    bool
	}{
		{
			name:       "match stops and does not record from the evaluator",
			expression: stopPoolExpression,
			nodeName:   "match-node",
			nodes:      map[string]*v1.Node{"match-node": matchNode},
			event:      quarantinedEvent("match-node"),
			wantAction: ActionStop,
			wantStatus: model.Stopped,
			wantMatch:  1,
		},
		{
			name:       "no match continues to the drain",
			expression: stopPoolExpression,
			nodeName:   "plain-node",
			nodes:      map[string]*v1.Node{"plain-node": plainNode},
			event:      quarantinedEvent("plain-node"),
			wantAction: ActionUpdateStatus,
			wantStatus: model.StatusSucceeded,
		},
		{
			name:       "missing node waits and is not a rule error",
			expression: stopPoolExpression,
			nodeName:   "absent-node",
			nodes:      map[string]*v1.Node{},
			event:      quarantinedEvent("absent-node"),
			wantAction: ActionWait,
		},
		{
			name:       "evaluation error does not decide",
			expression: stopBrokenExpression,
			nodeName:   "plain-node",
			nodes:      map[string]*v1.Node{"plain-node": plainNode},
			event:      quarantinedEvent("plain-node"),
			wantError:  1,
			wantErr:    true,
		},
		{
			name:       "recorded decision is kept",
			expression: stopPoolExpression,
			nodeName:   "match-node",
			nodes:      map[string]*v1.Node{"match-node": matchNode},
			event:      eventWithDecision("match-node", &protos.DrainDecision{Method: model.DrainMethodBuiltIn}),
			wantAction: ActionUpdateStatus,
			wantStatus: model.StatusSucceeded,
		},
		{
			name:       "recorded stop restores the terminal status",
			expression: stopPoolExpression,
			nodeName:   "match-node",
			nodes:      map[string]*v1.Node{"match-node": matchNode},
			event:      eventWithStoppedDrainDecision("match-node"),
			wantAction: ActionStop,
			wantStatus: model.Stopped,
		},
		{
			name:       "drainOverrides.skip still skips",
			expression: stopPoolExpression,
			nodeName:   "match-node",
			nodes:      map[string]*v1.Node{"match-node": matchNode},
			event:      skippedEvent("match-node"),
			wantAction: ActionMarkAlreadyDrained,
			wantStatus: model.AlreadyDrained,
		},
		{
			name:       "healthy event does not stop",
			expression: stopPoolExpression,
			nodeName:   "match-node",
			nodes:      map[string]*v1.Node{"match-node": matchNode},
			event:      healthyEvent("match-node"),
			wantAction: ActionMarkAlreadyDrained,
			wantStatus: model.AlreadyDrained,
		},
		{
			name:       "stopped status is terminal",
			expression: stopPoolExpression,
			nodeName:   "match-node",
			nodes:      map[string]*v1.Node{"match-node": matchNode},
			event:      eventWithEvictionStatus("match-node", model.Stopped),
			wantAction: ActionSkip,
		},
		{
			name:       "stale quarantine is cancelled",
			expression: stopPoolExpression,
			nodeName:   "match-node",
			nodes:      map[string]*v1.Node{"match-node": matchNode},
			event:      alreadyQuarantinedEvent("match-node"),
			wantAction: ActionCancel,
			wantStatus: model.Cancelled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ruleName := "unit-" + sanitizeRuleName(tt.name)
			evaluator := newStopEvaluator(t, ruleName, tt.expression, tt.nodes)
			recorder := &decisionRecorder{}

			matchesBefore := ruleSetCounter("nvsentinel_rule_set_matches_total", ruleName)
			errorsBefore := ruleSetCounter("nvsentinel_rule_set_errors_total", ruleName)

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), tt.event, nil, nil, recorder.record)
			if tt.wantErr {
				require.Error(t, err)
				require.Nil(t, result)
				require.Empty(t, recorder.decisions)
				require.Equal(t, errorsBefore+tt.wantError, ruleSetCounter("nvsentinel_rule_set_errors_total", ruleName))
				require.Equal(t, matchesBefore, ruleSetCounter("nvsentinel_rule_set_matches_total", ruleName))

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Equal(t, tt.wantStatus, result.Status)
			require.Equal(t, matchesBefore+tt.wantMatch, ruleSetCounter("nvsentinel_rule_set_matches_total", ruleName))
			require.Equal(t, errorsBefore, ruleSetCounter("nvsentinel_rule_set_errors_total", ruleName))

			if tt.wantAction == ActionStop {
				require.True(t, result.DrainDecision.GetStopped())
				require.Empty(t, result.DrainDecision.GetMethod())
				require.Empty(t, recorder.decisions, "the reconciler records the stop after the label write")

				if tt.wantMatch > 0 {
					require.Equal(t, ruleName, result.DrainDecision.GetRuleSet())
				}
			}

			if tt.wantAction == ActionWait {
				require.Equal(t, time.Minute, result.WaitDelay)
				require.Empty(t, recorder.decisions)
			}
		})
	}
}

func TestEvaluateEventWithDatabase_StopRule_KeepsPartialScope(t *testing.T) {
	const nodeName = "partial-stop-node"

	node := labelledNode(nodeName, map[string]string{"pool": "quarantine-only"})
	evaluator := newStopEvaluator(t, "partial-stop", stopPoolExpression, map[string]*v1.Node{nodeName: node})
	evaluator.config.PartialDrainEnabled = true

	event := quarantinedEvent(nodeName)
	event.HealthEvent.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
	event.HealthEvent.EntitiesImpacted = []*protos.Entity{{
		EntityType:  "GPU_UUID",
		EntityValue: "GPU-0",
	}}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, ActionStop, result.Action)
	require.Equal(t, event.HealthEvent.EntitiesImpacted[0], result.PartialDrainEntity)
	require.Equal(t, event.HealthEvent.EntitiesImpacted[0], result.DrainDecision.GetScope())
}

func newStopEvaluator(t *testing.T, ruleName, expression string, nodes map[string]*v1.Node) *NodeDrainEvaluator {
	t.Helper()

	cfg := config.TomlConfig{
		SystemNamespaces:              "kube-*",
		UserNamespaces:                []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
		RuleSets:                      []config.DrainRuleSet{stopRuleSet(ruleName, expression)},
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}

	built, err := NewNodeDrainEvaluator(cfg, &nodeSelectorInformers{nodes: nodes}, &countingCustomDrainClient{})
	require.NoError(t, err)

	return built.(*NodeDrainEvaluator)
}

func stopRuleSet(name, expression string) config.DrainRuleSet {
	return config.DrainRuleSet{
		RuleSet: ruleset.RuleSet{
			Name: name,
			Match: ruleset.Match{All: []ruleset.Rule{{
				Kind:       ruleset.KindNode,
				Expression: expression,
			}}},
		},
		Drain: &config.DrainOutcome{Stop: ruleset.Stop{Stop: true}},
	}
}

func eventWithDecision(nodeName string, decision *protos.DrainDecision) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.DrainDecision = decision

	return event
}

func eventWithEvictionStatus(nodeName string, status model.Status) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.UserPodsEvictionStatus.Status = string(status)

	return event
}

func alreadyQuarantinedEvent(nodeName string) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.NodeQuarantined = string(model.AlreadyQuarantined)

	return event
}

func sanitizeRuleName(name string) string {
	out := make([]byte, 0, len(name))

	for i := range len(name) {
		char := name[i]
		switch {
		case char >= 'a' && char <= 'z', char >= '0' && char <= '9':
			out = append(out, char)
		default:
			out = append(out, '-')
		}
	}

	return string(out)
}

func ruleSetCounter(metricName, ruleSet string) float64 {
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return 0
	}

	for _, family := range families {
		if family.GetName() != metricName {
			continue
		}

		for _, metric := range family.GetMetric() {
			var service, name string

			for _, label := range metric.GetLabel() {
				switch label.GetName() {
				case "service":
					service = label.GetValue()
				case "rule_set":
					name = label.GetValue()
				}
			}

			if service == "node-drainer" && name == ruleSet {
				return metric.GetCounter().GetValue()
			}
		}
	}

	return 0
}
