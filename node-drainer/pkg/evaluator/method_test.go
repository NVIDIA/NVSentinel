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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	// methodPoolExpression matches a node only when the scheduler label is slurm.
	methodPoolExpression = `"scheduler" in node.metadata.labels && node.metadata.labels["scheduler"] == "slurm"`

	// methodCustomDrainSelector scopes custom drain in the method tests. Startup rejects custom drain
	// without a node selector when userNamespaces is set, and stopTestConfig sets userNamespaces.
	methodCustomDrainSelector = "scheduler=slurm"
)

// The rule sets below are placed on TomlConfig directly. LoadTomlConfig rejects a method,
// so a production process cannot reach this code until that rejection is removed.

func TestEvaluateEventWithDatabase_MethodRule(t *testing.T) {
	slurmNode := labelledNode("slurm-node", map[string]string{"scheduler": "slurm"})
	plainNode := labelledNode("plain-node", map[string]string{"scheduler": "other"})

	tests := []struct {
		name       string
		nodeName   string
		nodes      map[string]*v1.Node
		ruleSets   []config.DrainRuleSet
		custom     config.CustomDrainConfig
		wantAction DrainAction
		wantMethod string
		wantRule   string
		wantMatch  float64
		wantErr    bool
	}{
		{
			name:       "winner selects Custom",
			nodeName:   "slurm-node",
			nodes:      map[string]*v1.Node{"slurm-node": slurmNode},
			ruleSets:   []config.DrainRuleSet{methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom)},
			custom:     customDrainTestConfig(methodCustomDrainSelector),
			wantAction: ActionCreateCR,
			wantMethod: model.DrainMethodCustom,
			wantRule:   "slurm",
			wantMatch:  1,
		},
		{
			name:     "higher priority wins",
			nodeName: "slurm-node",
			nodes:    map[string]*v1.Node{"slurm-node": slurmNode},
			ruleSets: []config.DrainRuleSet{
				methodRuleSetWithPriority("low", "true", model.DrainMethodBuiltIn, 1),
				methodRuleSetWithPriority("high", "true", model.DrainMethodCustom, 10),
			},
			custom:     customDrainTestConfig(methodCustomDrainSelector),
			wantAction: ActionCreateCR,
			wantMethod: model.DrainMethodCustom,
			wantRule:   "high",
			wantMatch:  1,
		},
		{
			name:       "no match uses the scoped custom drain fallback",
			nodeName:   "plain-node",
			nodes:      map[string]*v1.Node{"plain-node": plainNode},
			ruleSets:   []config.DrainRuleSet{methodRuleSet("other", "false", model.DrainMethodBuiltIn)},
			custom:     customDrainTestConfig("scheduler=slurm"),
			wantAction: ActionUpdateStatus,
			wantMethod: model.DrainMethodBuiltIn,
		},
		{
			name:       "no match uses custom drain when the selector matches",
			nodeName:   "slurm-node",
			nodes:      map[string]*v1.Node{"slurm-node": slurmNode},
			ruleSets:   []config.DrainRuleSet{methodRuleSet("other", "false", model.DrainMethodBuiltIn)},
			custom:     customDrainTestConfig("scheduler=slurm"),
			wantAction: ActionCreateCR,
			wantMethod: model.DrainMethodCustom,
			wantRule:   model.CustomDrainNodeSelectorRuleSet,
		},
		{
			name:       "missing node waits and stores nothing",
			nodeName:   "absent-node",
			nodes:      map[string]*v1.Node{},
			ruleSets:   []config.DrainRuleSet{methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom)},
			custom:     customDrainTestConfig(methodCustomDrainSelector),
			wantAction: ActionWait,
		},
		{
			name:     "evaluation error stores nothing",
			nodeName: "plain-node",
			nodes:    map[string]*v1.Node{"plain-node": plainNode},
			ruleSets: []config.DrainRuleSet{methodRuleSet("broken", stopBrokenExpression, model.DrainMethodBuiltIn)},
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodes := &nodeSelectorInformers{nodes: tt.nodes}
			evaluator := newMethodEvaluator(t, tt.ruleSets, nodes, tt.custom)
			recorder := &decisionRecorder{}
			store := &sessionStore{events: []datastore.HealthEventWithStatus{
				sessionDrainEvent("event-1", time.Now(), datastore.Quarantined, nil),
			}}

			ruleName := tt.wantRule
			if ruleName == "" && len(tt.ruleSets) == 1 {
				ruleName = tt.ruleSets[0].Name
			}

			matchesBefore := ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName)

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent(tt.nodeName), nil, store,
				recorder.record)
			if tt.wantErr {
				require.ErrorContains(t, err, "evaluate method rule sets")
				require.Nil(t, result)
				require.Empty(t, recorder.decisions)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Equal(t, tt.wantMethod, result.DrainDecision.GetMethod())
			require.Equal(t, tt.wantRule, result.DrainDecision.GetRuleSet())
			require.Empty(t, result.DrainDecision.GetReusedFrom())
			require.Equal(t, matchesBefore+tt.wantMatch, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName))

			if tt.wantAction == ActionWait {
				require.Empty(t, recorder.decisions)
				require.Equal(t, time.Minute, result.WaitDelay)

				return
			}

			require.Equal(t, []*protos.DrainDecision{result.DrainDecision}, recorder.decisions)
		})
	}
}

func TestEvaluateEventWithDatabase_MethodRule_SessionReusesOldestMethod(t *testing.T) {
	const nodeName = "session-node"

	node := quarantinedNode(nodeName, map[string]string{"scheduler": "other"})
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))
	evaluator.config.PartialDrainEnabled = true

	start := time.Now().Add(-time.Hour)
	store := &sessionStore{events: []datastore.HealthEventWithStatus{
		sessionDrainEvent("stopped-first", start, datastore.Quarantined,
			&datastore.DrainDecision{Stopped: true, RuleSet: "hold"}),
		sessionDrainEvent("scope-only", start.Add(time.Minute), datastore.AlreadyQuarantined,
			&datastore.DrainDecision{}),
		sessionDrainEvent("oldest-method", start.Add(2*time.Minute), datastore.AlreadyQuarantined,
			&datastore.DrainDecision{Method: model.DrainMethodBuiltIn, RuleSet: "training"}),
		sessionDrainEvent("newer-method", start.Add(3*time.Minute), datastore.AlreadyQuarantined,
			&datastore.DrainDecision{Method: model.DrainMethodCustom, RuleSet: "slurm"}),
		sessionDrainEvent("event-b", start.Add(4*time.Minute), datastore.AlreadyQuarantined, nil),
	}}

	event := laterSessionEvent(nodeName, "event-b")
	event.HealthEvent.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
	event.HealthEvent.EntitiesImpacted = []*protos.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-0"}}

	recorder := &decisionRecorder{}
	reusedBefore := counterValue(t, metrics.SessionMethodReused, model.DrainMethodBuiltIn)
	matchesBefore := ruleSetCounter(t, "nvsentinel_rule_set_matches_total", "slurm")

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, store, recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionUpdateStatus, result.Action)
	require.Equal(t, model.DrainMethodBuiltIn, result.DrainDecision.GetMethod())
	require.Equal(t, "training", result.DrainDecision.GetRuleSet())
	require.Equal(t, "oldest-method", result.DrainDecision.GetReusedFrom())
	require.Equal(t, "GPU_UUID", result.DrainDecision.GetScope().GetEntityType())
	require.Equal(t, "GPU-0", result.DrainDecision.GetScope().GetEntityValue())
	require.Equal(t, []*protos.DrainDecision{result.DrainDecision}, recorder.decisions)
	require.Equal(t, reusedBefore+1, counterValue(t, metrics.SessionMethodReused, model.DrainMethodBuiltIn))
	require.Equal(t, matchesBefore, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", "slurm"),
		"reusing the session method does not evaluate the rule sets")
}

// TestEvaluateEventWithDatabase_MethodRule_DoesNotDrainHealthyNode checks that a matching method
// rule set selects no method, and so starts no drain, for an event that must not drain the node.
func TestEvaluateEventWithDatabase_MethodRule_DoesNotDrainHealthyNode(t *testing.T) {
	const nodeName = "healthy-method-node"

	unquarantined := quarantinedEvent(nodeName)
	unquarantined.HealthEventStatus.NodeQuarantined = string(model.UnQuarantined)

	tests := []struct {
		name       string
		event      model.HealthEventWithStatus
		wantAction DrainAction
	}{
		{"healthy event", healthyEvent(nodeName), ActionMarkAlreadyDrained},
		{"unquarantined event", unquarantined, ActionSkip},
		{"stale quarantine", alreadyQuarantinedEvent(nodeName), ActionCancel},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ruleName := "healthy-" + sanitizeRuleName(tt.name)
			node := labelledNode(nodeName, map[string]string{"scheduler": "slurm"})
			evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
				methodRuleSet(ruleName, methodPoolExpression, model.DrainMethodCustom),
			}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))
			store := &sessionStore{events: []datastore.HealthEventWithStatus{
				sessionDrainEvent("custom-first", time.Now().Add(-time.Minute), datastore.Quarantined,
					&datastore.DrainDecision{Method: model.DrainMethodCustom, RuleSet: ruleName}),
			}}
			recorder := &decisionRecorder{}
			matchesBefore := ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName)

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), tt.event, nil, store, recorder.record)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Empty(t, result.DrainDecision.GetMethod())
			require.Empty(t, recorder.decisions)
			require.Equal(t, matchesBefore, ruleSetCounter(t, "nvsentinel_rule_set_matches_total", ruleName))
		})
	}
}

// TestEvaluateEventWithDatabase_MethodRule_SessionReusedFromNamesTheSelectingEvent checks that
// reusedFrom names the event that selected the method, also when the oldest event with a method
// copied it from an event that is no longer in the session.
func TestEvaluateEventWithDatabase_MethodRule_SessionReusedFromNamesTheSelectingEvent(t *testing.T) {
	const nodeName = "chain-node"

	node := quarantinedNode(nodeName, nil)
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))
	store := laterEventSessionStore(
		sessionDrainEvent("copied-first", time.Now().Add(-time.Minute), datastore.Quarantined,
			&datastore.DrainDecision{Method: model.DrainMethodBuiltIn, RuleSet: "training", ReusedFrom: "selected"}))
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, laterEventID), nil,
		store, recorder.record)
	require.NoError(t, err)
	require.Equal(t, model.DrainMethodBuiltIn, result.DrainDecision.GetMethod())
	require.Equal(t, "selected", result.DrainDecision.GetReusedFrom())
}

// TestEvaluateEventWithDatabase_MethodRule_SessionReuseNotStoredIsNotCounted checks that a copied
// method counts as reused only after its decision is stored.
func TestEvaluateEventWithDatabase_MethodRule_SessionReuseNotStoredIsNotCounted(t *testing.T) {
	const nodeName = "unstored-reuse-node"

	node := quarantinedNode(nodeName, nil)
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))
	store := laterEventSessionStore(
		sessionDrainEvent("builtin-first", time.Now().Add(-time.Minute), datastore.Quarantined,
			&datastore.DrainDecision{Method: model.DrainMethodBuiltIn, RuleSet: "training"}))
	recorder := &decisionRecorder{err: errors.New("write failed")}
	reusedBefore := counterValue(t, metrics.SessionMethodReused, model.DrainMethodBuiltIn)

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, laterEventID), nil,
		store, recorder.record)
	require.ErrorIs(t, err, ErrDrainDecisionNotRecorded)
	require.Nil(t, result)
	require.Equal(t, reusedBefore, counterValue(t, metrics.SessionMethodReused, model.DrainMethodBuiltIn))
}

// TestEvaluateEventWithDatabase_MethodRule_SessionCustomWithoutCustomDrainWaits checks that a copied method
// passes the recorded-method guard. Custom drain was turned off after the earlier event chose Custom.
func TestEvaluateEventWithDatabase_MethodRule_SessionCustomWithoutCustomDrainWaits(t *testing.T) {
	const nodeName = "custom-off-node"

	node := quarantinedNode(nodeName, nil)
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("training", methodPoolExpression, model.DrainMethodBuiltIn),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, config.CustomDrainConfig{})
	store := laterEventSessionStore(
		sessionDrainEvent("custom-first", time.Now().Add(-time.Minute), datastore.Quarantined,
			&datastore.DrainDecision{Method: model.DrainMethodCustom, RuleSet: "slurm"}))
	recorder := &decisionRecorder{}
	errorsBefore := counterValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordedCustomDrainUnavailable, nodeName)

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, laterEventID), nil,
		store, recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionWait, result.Action)
	require.Empty(t, recorder.decisions, "a copied method that cannot run is not stored")
	require.Equal(t, errorsBefore+1, counterValue(t, metrics.ProcessingErrors,
		metrics.ErrorTypeRecordedCustomDrainUnavailable, nodeName))
}

func TestEvaluateEventWithDatabase_MethodRule_SessionLookupErrorStoresNothing(t *testing.T) {
	const nodeName = "lookup-node"

	node := quarantinedNode(nodeName, map[string]string{"scheduler": "slurm"})
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))
	store := &sessionStore{err: errors.New("datastore unavailable")}
	recorder := &decisionRecorder{}
	errorsBefore := counterValue(t, metrics.ProcessingErrors, metrics.ErrorTypeQuarantineSessionLookup, nodeName)

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, laterEventID), nil,
		store, recorder.record)
	require.ErrorIs(t, err, ErrQuarantineSessionLookup)
	require.Nil(t, result)
	require.Empty(t, recorder.decisions)
	require.Equal(t, errorsBefore, counterValue(t, metrics.ProcessingErrors,
		metrics.ErrorTypeQuarantineSessionLookup, nodeName), "the reconciler counts the failure once")
}

func TestEvaluateEventWithDatabase_MethodRule_SessionEventWithoutIDStoresNothing(t *testing.T) {
	const nodeName = "missing-id-node"

	node := quarantinedNode(nodeName, map[string]string{"scheduler": "slurm"})
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))
	store := laterEventSessionStore(
		sessionDrainEvent("", time.Now().Add(-time.Minute), datastore.Quarantined,
			&datastore.DrainDecision{Method: model.DrainMethodBuiltIn}))
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, laterEventID), nil,
		store, recorder.record)
	require.ErrorIs(t, err, ErrQuarantineSessionLookup)
	require.Nil(t, result)
	require.Empty(t, recorder.decisions)
}

// TestEvaluateEventWithDatabase_NodeSelector_SessionKeepsMethodAfterLabelChange checks that the session
// applies without a method rule set. The selector label left the node after the earlier event chose Custom.
func TestEvaluateEventWithDatabase_NodeSelector_SessionKeepsMethodAfterLabelChange(t *testing.T) {
	const nodeName = "relabelled-node"

	evaluator, _ := newNodeSelectorEvaluator(t, "scheduler=slurm",
		map[string]*v1.Node{nodeName: quarantinedNode(nodeName, nil)})
	store := laterEventSessionStore(
		sessionDrainEvent("selector-first", time.Now().Add(-time.Minute), datastore.Quarantined,
			&datastore.DrainDecision{Method: model.DrainMethodCustom, RuleSet: model.CustomDrainNodeSelectorRuleSet}))
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, laterEventID), nil,
		store, recorder.record)
	require.NoError(t, err)
	require.Equal(t, 2, store.calls, "the session is read without a method rule set")
	require.Equal(t, model.DrainMethodCustom, result.DrainDecision.GetMethod())
	require.Equal(t, model.CustomDrainNodeSelectorRuleSet, result.DrainDecision.GetRuleSet())
	require.Equal(t, "selector-first", result.DrainDecision.GetReusedFrom())
	require.Equal(t, []*protos.DrainDecision{result.DrainDecision}, recorder.decisions)
}

// TestEvaluateEventWithDatabase_NodeSelector_SessionLookupErrorStoresNothing checks that a session read
// failure without a method rule set does not fall back to the node labels.
func TestEvaluateEventWithDatabase_NodeSelector_SessionLookupErrorStoresNothing(t *testing.T) {
	const nodeName = "selector-lookup-node"

	evaluator, _ := newNodeSelectorEvaluator(t, "scheduler=slurm",
		map[string]*v1.Node{nodeName: quarantinedNode(nodeName, map[string]string{"scheduler": "slurm"})})
	store := &sessionStore{err: errors.New("datastore unavailable")}
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, laterEventID), nil,
		store, recorder.record)
	require.ErrorIs(t, err, ErrQuarantineSessionLookup)
	require.Nil(t, result)
	require.Empty(t, recorder.decisions)
}

// TestEvaluateEventWithDatabase_MethodRule_EventBeforeSessionStart covers an AlreadyQuarantined event that
// is stored a few milliseconds before the event that opened its session. The session leaves it out, so
// it waits for the first event and takes its method. It selects its own only after the first event has
// settled without one. The method rule matches the node, so a fresh selection would give Custom.
func TestEvaluateEventWithDatabase_MethodRule_EventBeforeSessionStart(t *testing.T) {
	tests := []struct {
		name       string
		decision   *datastore.DrainDecision
		status     datastore.Status
		wantAction DrainAction
		wantMethod string
		wantReused string
	}{
		{name: "first event not yet decided waits", status: datastore.StatusInProgress, wantAction: ActionWait},
		{name: "first event with no status waits", wantAction: ActionWait},
		{name: "first event not started waits", status: datastore.StatusNotStarted, wantAction: ActionWait},
		{
			name:       "first event method is reused",
			decision:   &datastore.DrainDecision{Method: model.DrainMethodBuiltIn, RuleSet: "training"},
			status:     datastore.StatusInProgress,
			wantAction: ActionUpdateStatus,
			wantMethod: model.DrainMethodBuiltIn,
			wantReused: "first",
		},
		{
			name:       "first event skipped selects its own",
			status:     datastore.AlreadyDrained,
			wantAction: ActionCreateCR,
			wantMethod: model.DrainMethodCustom,
		},
		{
			name:       "first event stopped by a label that is gone selects its own",
			decision:   &datastore.DrainDecision{Stopped: true, RuleSet: "hold"},
			status:     datastore.Stopped,
			wantAction: ActionCreateCR,
			wantMethod: model.DrainMethodCustom,
		},
		{
			name:       "first event failed selects its own",
			status:     datastore.StatusFailed,
			wantAction: ActionCreateCR,
			wantMethod: model.DrainMethodCustom,
		},
		{
			name:       "first event cancelled selects its own",
			status:     datastore.Status(model.Cancelled),
			wantAction: ActionCreateCR,
			wantMethod: model.DrainMethodCustom,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeName := "early-" + sanitizeRuleName(tt.name)
			node := quarantinedNode(nodeName, map[string]string{"scheduler": "slurm"})
			evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
				methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
			}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))

			start := time.Now().Add(-time.Minute)
			first := sessionDrainEvent("first", start, datastore.Quarantined, tt.decision)
			first.HealthEventStatus.UserPodsEvictionStatus.Status = tt.status
			store := &sessionStore{events: []datastore.HealthEventWithStatus{
				sessionDrainEvent("early", start.Add(-3*time.Millisecond), datastore.AlreadyQuarantined, nil),
				first,
			}}
			recorder := &decisionRecorder{}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), laterSessionEvent(nodeName, "early"), nil,
				store, recorder.record)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
			require.Equal(t, tt.wantMethod, result.DrainDecision.GetMethod())
			require.Equal(t, tt.wantReused, result.DrainDecision.GetReusedFrom())

			if tt.wantAction == ActionWait {
				require.Empty(t, recorder.decisions, "a waiting event stores nothing")

				return
			}

			require.Equal(t, []*protos.DrainDecision{result.DrainDecision}, recorder.decisions)
		})
	}
}

// TestEvaluateEventWithDatabase_MethodRule_EventInSessionDoesNotWait checks that the first event of the
// session selects its own method, so it never waits for itself.
func TestEvaluateEventWithDatabase_MethodRule_EventInSessionDoesNotWait(t *testing.T) {
	const nodeName = "opener-node"

	node := labelledNode(nodeName, map[string]string{"scheduler": "slurm"})
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))
	first := sessionDrainEvent("event-1", time.Now(), datastore.Quarantined, nil)
	first.HealthEventStatus.UserPodsEvictionStatus.Status = datastore.StatusInProgress
	store := &sessionStore{events: []datastore.HealthEventWithStatus{first}}
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent(nodeName), nil, store,
		recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionCreateCR, result.Action)
	require.Equal(t, model.DrainMethodCustom, result.DrainDecision.GetMethod())
	require.Equal(t, []*protos.DrainDecision{result.DrainDecision}, recorder.decisions)
}

func TestEvaluateEventWithDatabase_StopRuleWinsOverMethodRule(t *testing.T) {
	const nodeName = "held-node"

	node := labelledNode(nodeName, map[string]string{
		"pool":      "quarantine-only",
		"scheduler": "slurm",
	})
	nodes := &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}
	client := &countingCustomDrainClient{}
	cfg := stopTestConfig([]config.DrainRuleSet{
		stopRuleSet("hold", stopPoolExpression),
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	})
	cfg.CustomDrain = customDrainTestConfig(methodCustomDrainSelector)

	built, err := NewNodeDrainEvaluator(cfg, nodes, client)
	require.NoError(t, err)

	recorder := &decisionRecorder{}
	result, err := built.EvaluateEventWithDatabase(t.Context(), quarantinedEvent(nodeName), nil, &sessionStore{},
		recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionStop, result.Action)
	require.True(t, result.DrainDecision.GetStopped())
	require.Empty(t, result.DrainDecision.GetMethod())
	require.Zero(t, nodes.podChecks, "a stop does not evict")
	require.Zero(t, client.existsCalls, "a stop does not create a custom drain CR")
}

func TestEvaluateEventWithDatabase_RecordedRuleSetMissingUsesTopLevelLists(t *testing.T) {
	const nodeName = "missing-rule-node"

	node := labelledNode(nodeName, nil)
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{
		methodRuleSet("slurm", methodPoolExpression, model.DrainMethodCustom),
	}, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}}, customDrainTestConfig(methodCustomDrainSelector))

	event := eventWithDecision(nodeName, &protos.DrainDecision{
		Method:  model.DrainMethodBuiltIn,
		RuleSet: "removed",
	})
	errorsBefore := counterValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordedRuleSetMissing, nodeName)

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, (&decisionRecorder{}).record)
	require.NoError(t, err)
	require.Equal(t, ActionUpdateStatus, result.Action)
	require.Equal(t, model.DrainMethodBuiltIn, result.DrainDecision.GetMethod())
	require.Equal(t, "removed", result.DrainDecision.GetRuleSet())
	require.Equal(t, errorsBefore+1, counterValue(t, metrics.ProcessingErrors,
		metrics.ErrorTypeRecordedRuleSetMissing, nodeName))
}

func TestEvaluateEventWithDatabase_RecordedRuleSetStillConfiguredDoesNotWarn(t *testing.T) {
	const nodeName = "known-rule-node"

	disabled := false
	kept := methodRuleSet("kept", "true", model.DrainMethodBuiltIn)
	kept.Enabled = &disabled

	node := labelledNode(nodeName, nil)
	evaluator := newMethodEvaluator(t, []config.DrainRuleSet{kept}, &nodeSelectorInformers{
		nodes: map[string]*v1.Node{nodeName: node},
	}, config.CustomDrainConfig{})
	event := eventWithDecision(nodeName, &protos.DrainDecision{Method: model.DrainMethodBuiltIn, RuleSet: "kept"})
	errorsBefore := counterValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordedRuleSetMissing, nodeName)

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, (&decisionRecorder{}).record)
	require.NoError(t, err)
	require.Equal(t, ActionUpdateStatus, result.Action)
	require.Equal(t, errorsBefore, counterValue(t, metrics.ProcessingErrors,
		metrics.ErrorTypeRecordedRuleSetMissing, nodeName))
}

func TestEvaluateEventWithDatabase_RecordedRuleSetMissingAndNoListsWaits(t *testing.T) {
	const nodeName = "empty-lists-node"

	node := labelledNode(nodeName, nil)
	evaluator := newMethodEvaluator(t, nil, &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: node}},
		customDrainTestConfig(""))
	evaluator.config.UserNamespaces = nil

	event := eventWithDecision(nodeName, &protos.DrainDecision{
		Method:  model.DrainMethodBuiltIn,
		RuleSet: "removed",
	})
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionWait, result.Action)
	require.Empty(t, recorder.decisions, "a recorded decision is not stored again")
}

func newMethodEvaluator(t *testing.T, ruleSets []config.DrainRuleSet, nodes *nodeSelectorInformers,
	custom config.CustomDrainConfig) *NodeDrainEvaluator {
	t.Helper()

	cfg := stopTestConfig(ruleSets)
	cfg.CustomDrain = custom

	// NewReconciler builds no custom drain client when custom drain is off.
	var client CustomDrainClientInterface
	if custom.Enabled {
		client = &countingCustomDrainClient{}
	}

	built, err := NewNodeDrainEvaluator(cfg, nodes, client)
	require.NoError(t, err)

	return built.(*NodeDrainEvaluator)
}

func methodRuleSet(name, expression, method string) config.DrainRuleSet {
	return methodRuleSetWithPriority(name, expression, method, 0)
}

func methodRuleSetWithPriority(name, expression, method string, priority int) config.DrainRuleSet {
	return config.DrainRuleSet{
		RuleSet: ruleset.RuleSet{
			Name:     name,
			Priority: priority,
			Match: ruleset.Match{All: []ruleset.Rule{{
				Kind:       ruleset.KindNode,
				Expression: expression,
			}}},
		},
		Drain: &config.DrainOutcome{Method: method},
	}
}

func sessionDrainEvent(id string, createdAt time.Time, status datastore.Status,
	decision *datastore.DrainDecision) datastore.HealthEventWithStatus {

	event := datastore.HealthEventWithStatus{
		CreatedAt: createdAt,
		HealthEventStatus: datastore.HealthEventStatus{
			NodeQuarantined: &status,
			DrainDecision:   decision,
		},
	}
	if id != "" {
		event.RawEvent = datastore.Event{"_id": id}
	}

	return event
}

// laterEventID is the record id of the event under test when it follows the first event of its session.
const laterEventID = "event-later"

// laterSessionEvent is an AlreadyQuarantined event, as fault-quarantine writes for a fault after the first
// one of a session. Its node needs the quarantine annotation (quarantinedNode), or the event is cancelled.
func laterSessionEvent(nodeName, id string) model.HealthEventWithStatus {
	event := alreadyQuarantinedEvent(nodeName)
	event.HealthEvent.Id = id

	return event
}

// laterEventSessionStore holds the first event of a session and, after it, the event under test with no
// decision, as the datastore does when the later event is processed.
func laterEventSessionStore(first datastore.HealthEventWithStatus) *sessionStore {
	return &sessionStore{events: []datastore.HealthEventWithStatus{
		first,
		sessionDrainEvent(laterEventID, first.CreatedAt.Add(time.Second), datastore.AlreadyQuarantined, nil),
	}}
}

// sessionStore returns the events of one test session. It does not apply the query.
// The events are oldest first, which is the order Find keeps.
type sessionStore struct {
	datastore.HealthEventStore
	events []datastore.HealthEventWithStatus
	err    error
	calls  int
}

func (s *sessionStore) FindLatestHealthEventByQuery(context.Context, datastore.QueryBuilder,
) (*datastore.HealthEventWithStatus, error) {
	s.calls++

	if s.err != nil {
		return nil, s.err
	}

	latest := -1

	for i := range s.events {
		status := s.events[i].HealthEventStatus.NodeQuarantined
		if status == nil || string(*status) != string(model.Quarantined) {
			continue
		}

		if latest < 0 || s.events[i].CreatedAt.After(s.events[latest].CreatedAt) {
			latest = i
		}
	}

	if latest < 0 {
		return nil, nil
	}

	event := s.events[latest]

	return &event, nil
}

func (s *sessionStore) FindHealthEventsByQueryBatched(_ context.Context, _ datastore.QueryBuilder, _ int,
	fn func([]datastore.HealthEventWithStatus) error) error {
	s.calls++

	if s.err != nil {
		return s.err
	}

	if len(s.events) == 0 {
		return nil
	}

	return fn(s.events)
}
