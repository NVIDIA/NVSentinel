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
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/model/modeltest"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
)

const (
	// stopPoolExpression matches a node only when the pool label is present and has the stop value.
	stopPoolExpression = `"pool" in node.metadata.labels && node.metadata.labels["pool"] == "quarantine-only"`
	// stopBrokenExpression fails on a node that has no pool label. The rule did not test for the key.
	stopBrokenExpression = `node.metadata.labels["pool"] == "quarantine-only"`
)

func TestEvaluateEventWithDatabase_StopRule(t *testing.T) {
	matchNode := quarantinedNode("match-node", map[string]string{"pool": "quarantine-only"})
	plainNode := quarantinedNode("plain-node", map[string]string{"other": "value"})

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
			name:       "match stores the stop before it returns",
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
			nodes:      map[string]*v1.Node{"match-node": labelledNode("match-node", matchNode.Labels)},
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

			matchesBefore := ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName)
			errorsBefore := ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName)

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), tt.event, nil, &sessionStore{}, recorder.record)
			if tt.wantErr {
				require.Error(t, err)
				require.Nil(t, result)
				require.Empty(t, recorder.decisions)
				require.Equal(t, errorsBefore+tt.wantError,
					ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName))
				require.Equal(t, matchesBefore, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName))

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Equal(t, tt.wantStatus, result.Status)
			require.Equal(t, matchesBefore+tt.wantMatch, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName))
			require.Equal(t, errorsBefore, ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName))

			if tt.wantAction == ActionStop {
				require.True(t, result.DrainDecision.GetStopped())
				require.Empty(t, result.DrainDecision.GetMethod())

				if tt.wantMatch > 0 {
					require.Equal(t, ruleName, result.DrainDecision.GetRuleSet())
					require.Equal(t, []*protos.DrainDecision{result.DrainDecision}, recorder.decisions,
						"a new stop is stored before the evaluator returns it")
				} else {
					require.Empty(t, recorder.decisions, "a restored stop is not stored again")
				}
			}

			if tt.wantAction == ActionWait {
				require.Equal(t, time.Minute, result.WaitDelay)
				require.Empty(t, recorder.decisions)
			}
		})
	}
}

// The stop rule sets read the API server, not the cache. fault-quarantine adds the label a rule
// reads in the same update that quarantines the node, and the cache can lag that update. A stale
// read stores a drain decision, and a stored decision is never replaced.
func TestEvaluateEventWithDatabase_StopRule_ReadsLiveNode(t *testing.T) {
	const nodeName = "lagging-cache-node"

	labelled := quarantinedNode(nodeName, map[string]string{"pool": "quarantine-only"})
	plain := quarantinedNode(nodeName, map[string]string{"other": "value"})

	tests := []struct {
		name       string
		cached     *v1.Node
		live       *v1.Node
		liveErr    error
		wantAction DrainAction
		wantStatus model.Status
		wantMatch  float64
	}{
		{
			name:       "label that the cache has not seen yet stops the drain",
			cached:     plain,
			live:       labelled,
			wantAction: ActionStop,
			wantStatus: model.Stopped,
			wantMatch:  1,
		},
		{
			name:       "label that is gone from the node does not stop the drain",
			cached:     labelled,
			live:       plain,
			wantAction: ActionUpdateStatus,
			wantStatus: model.StatusSucceeded,
		},
		{
			name:       "failed read waits and decides nothing",
			cached:     labelled,
			liveErr:    errors.New("injected API server failure"),
			wantAction: ActionWait,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ruleName := "live-" + sanitizeRuleName(tt.name)
			nodeInformers := &nodeSelectorInformers{
				nodes:     map[string]*v1.Node{nodeName: tt.cached},
				liveNodes: map[string]*v1.Node{nodeName: tt.live},
				liveErr:   tt.liveErr,
			}
			evaluator := newStopEvaluatorWithInformers(t, ruleName, stopPoolExpression, nodeInformers)
			recorder := &decisionRecorder{}

			matchesBefore := ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName)
			errorsBefore := ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName)

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent(nodeName), nil, &sessionStore{},
				recorder.record)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Equal(t, tt.wantStatus, result.Status)
			require.Equal(t, matchesBefore+tt.wantMatch, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName))
			require.Equal(t, errorsBefore, ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName))

			switch tt.wantAction {
			case ActionStop:
				require.Equal(t, []*protos.DrainDecision{result.DrainDecision}, recorder.decisions)
			case ActionWait:
				require.Equal(t, time.Minute, result.WaitDelay)
				require.Empty(t, recorder.decisions)
			default:
				require.Len(t, recorder.decisions, 1)
				require.False(t, recorder.decisions[0].GetStopped())
			}
		})
	}
}

// The quarantine check and the stop rule sets read one copy of the node. After the node recovers,
// a lagging cache can still have the quarantine annotation while the live node has lost the stop
// label. Mixed reads see an active quarantine with no stop, and the node drains after it recovered.
func TestEvaluateEventWithDatabase_StopRule_QuarantineCheckReadsTheSameNode(t *testing.T) {
	const nodeName = "recovering-node"

	held := quarantinedNode(nodeName, map[string]string{"pool": "quarantine-only"})
	recovered := labelledNode(nodeName, map[string]string{"other": "value"})

	tests := []struct {
		name          string
		withStopRules bool
		cached        *v1.Node
		live          *v1.Node
		wantAction    DrainAction
		wantStatus    model.Status
		wantLiveReads int
	}{
		{
			name:          "recovered node with a stale cache is cancelled, not drained",
			withStopRules: true,
			cached:        held,
			live:          recovered,
			wantAction:    ActionCancel,
			wantStatus:    model.Cancelled,
			wantLiveReads: 1,
		},
		{
			name:          "quarantine that the cache has not seen yet is stopped, not cancelled",
			withStopRules: true,
			cached:        recovered,
			live:          held,
			wantAction:    ActionStop,
			wantStatus:    model.Stopped,
			wantLiveReads: 1,
		},
		{
			name:          "without stop rule sets the API server confirms a missing annotation",
			cached:        recovered,
			live:          held,
			wantAction:    ActionWait,
			wantLiveReads: 1,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeInformers := &nodeSelectorInformers{
				nodes:     map[string]*v1.Node{nodeName: tt.cached},
				liveNodes: map[string]*v1.Node{nodeName: tt.live},
			}
			evaluator := newPassNodeEvaluator(t, "same-node-"+strconv.Itoa(i), tt.withStopRules, nodeInformers)
			recorder := &decisionRecorder{}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), alreadyQuarantinedEvent(nodeName), nil, &sessionStore{},
				recorder.record)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Equal(t, tt.wantStatus, result.Status)
			require.Equal(t, tt.wantLiveReads, nodeInformers.liveReads, "a pass reads the live node at most once")

			if tt.wantAction == ActionStop {
				require.Len(t, recorder.decisions, 1)
				require.True(t, recorder.decisions[0].GetStopped())

				return
			}

			require.Empty(t, recorder.decisions, "a cancelled event records no decision")
		})
	}
}

// An event with a stored decision does not run the stop rule sets, so it does not read the live
// node. A failed live read must not hold a drain that is already decided, and a live node that
// lost its quarantine must not cancel an event that owns a running DrainRequest. A stored stop is
// restored before the quarantine check, so a retry with a cache that has no quarantine keeps it.
func TestEvaluateEventWithDatabase_StopRule_DecidedEventReadsTheCache(t *testing.T) {
	const nodeName = "decided-node"

	held := quarantinedNode(nodeName, map[string]string{"pool": "quarantine-only"})
	recovered := labelledNode(nodeName, nil)
	injected := errors.New("injected API server failure")

	tests := []struct {
		name       string
		decision   *protos.DrainDecision
		cached     *v1.Node
		live       *v1.Node
		liveErr    error
		wantAction DrainAction
		wantStatus model.Status
		// wantCRChecks proves that a Wait comes from the DrainRequest, not from a failed read.
		wantCRChecks int
	}{
		{
			name:       "failed live read does not delay the drain",
			decision:   &protos.DrainDecision{Method: model.DrainMethodBuiltIn},
			cached:     held,
			liveErr:    injected,
			wantAction: ActionUpdateStatus,
			wantStatus: model.StatusSucceeded,
		},
		{
			name:       "recovered live node does not cancel the drain",
			decision:   &protos.DrainDecision{Method: model.DrainMethodBuiltIn},
			cached:     held,
			live:       recovered,
			wantAction: ActionUpdateStatus,
			wantStatus: model.StatusSucceeded,
		},
		{
			name:         "recovered live node does not cancel a running DrainRequest",
			decision:     &protos.DrainDecision{Method: model.DrainMethodCustom},
			cached:       held,
			live:         recovered,
			wantAction:   ActionWait,
			wantCRChecks: 1,
		},
		{
			name:       "stored stop is kept when the cache has no quarantine",
			decision:   &protos.DrainDecision{RuleSet: "decided-3", Stopped: true},
			cached:     recovered,
			liveErr:    injected,
			wantAction: ActionStop,
			wantStatus: model.Stopped,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeInformers := &nodeSelectorInformers{
				nodes:     map[string]*v1.Node{nodeName: tt.cached},
				liveNodes: map[string]*v1.Node{nodeName: tt.live},
				liveErr:   tt.liveErr,
			}
			client := &countingCustomDrainClient{drainInProgress: true, eventCRExists: true}
			evaluator := newCustomStopEvaluator(t, "decided-"+strconv.Itoa(i), nodeInformers, client)
			recorder := &decisionRecorder{}

			event := alreadyQuarantinedEvent(nodeName)
			event.HealthEventStatus.DrainDecision = tt.decision

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Equal(t, tt.wantStatus, result.Status)
			require.Equal(t, tt.wantCRChecks, client.existsCalls)
			require.Zero(t, nodeInformers.liveReads, "a decided event does not read the live node")
			require.Empty(t, recorder.decisions, "a decided event records no new decision")
		})
	}
}

// newCustomStopEvaluator builds a stop evaluator that also has custom drain enabled, so a stored
// custom decision can reach its DrainRequest.
func newCustomStopEvaluator(t *testing.T, ruleName string, nodeInformers *nodeSelectorInformers,
	client *countingCustomDrainClient) *NodeDrainEvaluator {
	t.Helper()

	cfg := stopTestConfig([]config.DrainRuleSet{stopRuleSet(ruleName, stopPoolExpression)})
	cfg.CustomDrain = customDrainTestConfig("example.com/drain=custom")

	built, err := NewNodeDrainEvaluator(cfg, nodeInformers, client)
	require.NoError(t, err)

	return built.(*NodeDrainEvaluator)
}

// One worker drains every node, so a live read that does not answer must not hold the queue.
// The read times out, and the event waits with no decision, as for any failed read.
func TestEvaluateEventWithDatabase_StopRule_LiveReadTimesOut(t *testing.T) {
	previous := liveNodeReadTimeout
	liveNodeReadTimeout = 50 * time.Millisecond
	t.Cleanup(func() { liveNodeReadTimeout = previous })

	const nodeName = "slow-node"

	tests := []struct {
		name  string
		event model.HealthEventWithStatus
	}{
		{name: "stop rule sets wait", event: quarantinedEvent(nodeName)},
		{name: "quarantine check waits", event: alreadyQuarantinedEvent(nodeName)},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeInformers := &nodeSelectorInformers{
				nodes:     map[string]*v1.Node{nodeName: quarantinedNode(nodeName, nil)},
				liveHangs: true,
			}
			ruleName := "slow-read-" + strconv.Itoa(i)
			evaluator := newStopEvaluatorWithInformers(t, ruleName, stopPoolExpression, nodeInformers)
			recorder := &decisionRecorder{}
			errorsBefore := ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName)

			// The parent deadline makes a missing read timeout fail this test, not the whole package.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			parentDeadline, _ := ctx.Deadline()

			result, err := evaluator.EvaluateEventWithDatabase(ctx, tt.event, nil, &sessionStore{}, recorder.record)
			require.NoError(t, err)
			require.Equal(t, ActionWait, result.Action)
			require.False(t, nodeInformers.liveDeadline.IsZero(), "the live read has a deadline")
			require.True(t, nodeInformers.liveDeadline.Before(parentDeadline),
				"the live read has its own deadline, shorter than the deadline of the pass")
			require.Equal(t, 1, nodeInformers.liveReads)
			require.Empty(t, recorder.decisions, "a read that times out records no decision")
			require.Equal(t, errorsBefore, ruleSetCounter(t, "nvsentinel_rule_set_errors_total", ruleName),
				"a read that times out is not a rule error")
		})
	}
}

func newPassNodeEvaluator(t *testing.T, ruleName string, withStopRules bool,
	nodeInformers *nodeSelectorInformers) *NodeDrainEvaluator {
	t.Helper()

	if withStopRules {
		return newStopEvaluatorWithInformers(t, ruleName, stopPoolExpression, nodeInformers)
	}

	return newEvaluatorWithRuleSets(t, nil, nodeInformers)
}

func quarantinedNode(name string, labels map[string]string) *v1.Node {
	node := labelledNode(name, labels)
	// Match the record ID of quarantinedEvent.
	node.Annotations = map[string]string{common.QuarantineHealthEventAnnotationKey: `[{"id":"event-1"}]`}

	return node
}

func TestEvaluateEventWithDatabase_StopRule_KeepsPartialScope(t *testing.T) {
	const nodeName = "partial-stop-node"

	node := quarantinedNode(nodeName, map[string]string{"pool": "quarantine-only"})
	evaluator := newStopEvaluator(t, "partial-stop", stopPoolExpression, map[string]*v1.Node{nodeName: node})
	evaluator.config.PartialDrainEnabled = true

	event := quarantinedEvent(nodeName)
	event.HealthEvent.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
	event.HealthEvent.EntitiesImpacted = []*protos.Entity{{
		EntityType:  "GPU_UUID",
		EntityValue: "GPU-0",
	}}

	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionStop, result.Action)
	require.Equal(t, event.HealthEvent.EntitiesImpacted[0], result.PartialDrainEntity)
	require.Equal(t, event.HealthEvent.EntitiesImpacted[0], result.DrainDecision.GetScope())
	require.Len(t, recorder.decisions, 1)
	require.Equal(t, event.HealthEvent.EntitiesImpacted[0], recorder.decisions[0].GetScope())
}

// A stop that cannot be stored returns no action, so the reconciler does not change the node
// label for a decision that is not in the store.
func TestEvaluateEventWithDatabase_StopRule_StoreFailureReturnsNoAction(t *testing.T) {
	const nodeName = "store-failure-node"

	node := quarantinedNode(nodeName, map[string]string{"pool": "quarantine-only"})
	evaluator := newStopEvaluator(t, "store-failure", stopPoolExpression, map[string]*v1.Node{nodeName: node})

	tests := []struct {
		name     string
		recorder RecordDrainDecisionFunc
	}{
		{name: "failed store", recorder: (&decisionRecorder{err: errors.New("injected store failure")}).record},
		{name: "no recorder", recorder: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent(nodeName), nil, &sessionStore{},
				tt.recorder)
			require.ErrorIs(t, err, ErrDrainDecisionNotRecorded)
			require.Nil(t, result)
		})
	}
}

func newStopEvaluator(t *testing.T, ruleName, expression string, nodes map[string]*v1.Node) *NodeDrainEvaluator {
	t.Helper()

	return newStopEvaluatorWithInformers(t, ruleName, expression, &nodeSelectorInformers{nodes: nodes})
}

func newStopEvaluatorWithInformers(t *testing.T, ruleName, expression string,
	nodeInformers *nodeSelectorInformers) *NodeDrainEvaluator {
	t.Helper()

	return newEvaluatorWithRuleSets(t, []config.DrainRuleSet{stopRuleSet(ruleName, expression)}, nodeInformers)
}

func newEvaluatorWithRuleSets(t *testing.T, ruleSets []config.DrainRuleSet,
	nodeInformers *nodeSelectorInformers) *NodeDrainEvaluator {
	t.Helper()

	built, err := NewNodeDrainEvaluator(stopTestConfig(ruleSets), nodeInformers, &countingCustomDrainClient{})
	require.NoError(t, err)

	return built.(*NodeDrainEvaluator)
}

func stopTestConfig(ruleSets []config.DrainRuleSet) config.TomlConfig {
	return config.TomlConfig{
		SystemNamespaces:              "kube-*",
		UserNamespaces:                []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
		RuleSets:                      ruleSets,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}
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

func ruleSetCounter(t *testing.T, metricName, ruleSet string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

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
