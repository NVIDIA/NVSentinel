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

package reconciler

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
)

// These tests drive the rule sets that select an action through the reconciler of database mode against envtest.

const partnerRepairLabelKey = "example.com/repair"

// partnerRepairLabels are the node labels that partnerRepairRuleSet matches.
var partnerRepairLabels = map[string]string{partnerRepairLabelKey: "partner"}

// partnerRepairActions are restartRemediationActions with EXTERNAL_REPAIR, an entry in its own equivalence group.
func partnerRepairActions() map[string]config.MaintenanceResource {
	actions := maps.Clone(restartRemediationActions)
	repair := actions["RESTART_BM"]
	repair.EquivalenceGroup = "repair"
	actions["EXTERNAL_REPAIR"] = repair

	return actions
}

func actionRuleSet(name, kind, expression, action string) config.RemediationRuleSet {
	return config.RemediationRuleSet{
		RuleSet: ruleset.RuleSet{
			Name:  name,
			Match: ruleset.Match{All: []ruleset.Rule{{Kind: kind, Expression: expression}}},
		},
		Remediation: &config.RemediationOutcome{Action: action},
	}
}

// partnerRepairRuleSet sends a node labelled example.com/repair=partner to EXTERNAL_REPAIR.
func partnerRepairRuleSet() config.RemediationRuleSet {
	return actionRuleSet("partner-repair", ruleset.KindNode,
		`"example.com/repair" in node.metadata.labels && node.metadata.labels["example.com/repair"] == "partner"`,
		"EXTERNAL_REPAIR")
}

// newActionRuleSetReconciler is newStopReconciler with partnerRepairActions.
func newActionRuleSetReconciler(t *testing.T,
	ruleSets ...config.RemediationRuleSet) (*FaultRemediationReconciler, *stopTestStore) {
	t.Helper()

	remediationClient, err := remediation.NewRemediationClient(ctrlRuntimeClient, false, config.TomlConfig{
		Template:           config.Template{MountPath: "./templates"},
		RemediationActions: partnerRepairActions(),
	})
	require.NoError(t, err)

	evaluator, err := ruleset.Compile(ruleSets)
	require.NoError(t, err)

	store := newStopTestStore()

	return NewFaultRemediationReconciler(nil, NewMockChangeStreamWatcher(), store, ReconcilerConfig{
		RemediationClient: remediationClient,
		StateManager:      statemanager.NewStateManager(testClient),
		NodeReader:        ctrlRuntimeAPIReader,
		UpdateMaxRetries:  3,
		UpdateRetryDelay:  100 * time.Millisecond,
		RuleSets:          evaluator,
	}, false), store
}

// groupCR returns the maintenance CR and the action that the node annotation records for the equivalence group.
func groupCR(ctx context.Context, t *testing.T, r *FaultRemediationReconciler, nodeName, group string) (cr,
	action string) {
	t.Helper()

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)

	return state.EquivalenceGroups[group].MaintenanceCR, state.EquivalenceGroups[group].ActionName
}

// TestActionRuleSet_SelectsTheEntry covers a rule set that replaces the action of the event. The CR, its equivalence
// group and the recorded decision all use the selected entry. An event that no rule set matches keeps its action.
func TestActionRuleSet_SelectsTheEntry(t *testing.T) {
	tests := []struct {
		name       string
		action     protos.RecommendedAction
		labels     map[string]string
		wantGroup  string
		wantAction string
		wantRule   string
	}{
		{
			name: "match", action: protos.RecommendedAction_RESTART_BM, labels: partnerRepairLabels,
			wantGroup: "repair", wantAction: "EXTERNAL_REPAIR", wantRule: "partner-repair",
		},
		{
			// RESTART_VM has an entry, so this is not the unsupported path. The rule set replaces it all the same.
			name: "match on another action", action: protos.RecommendedAction_RESTART_VM, labels: partnerRepairLabels,
			wantGroup: "repair", wantAction: "EXTERNAL_REPAIR", wantRule: "partner-repair",
		},
		{
			name: "no match", action: protos.RecommendedAction_RESTART_BM, labels: map[string]string{"test": "label"},
			wantGroup: "restart", wantAction: "RESTART_BM",
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			nodeName := "action-rule-set-select-" + string(rune('a'+i))
			eventID := nodeName + "-event"
			r, store := newActionRuleSetReconciler(t, partnerRepairRuleSet())
			prepareStopNode(ctx, t, r, nodeName, tt.labels)

			before := stopRuleSetCount("nvsentinel_rule_set_matches_total", "partner-repair")

			_, err := reconcileStopEvent(ctx, r, createQuarantineEvent(eventID, nodeName, tt.action), eventID)
			require.NoError(t, err)

			cr, action := groupCR(ctx, t, r, nodeName, tt.wantGroup)
			assert.NotEmpty(t, cr, "the CR is in the equivalence group of the selected entry")
			assert.Equal(t, tt.wantAction, action)

			for _, other := range []string{"restart", "repair"} {
				if other != tt.wantGroup {
					otherCR, _ := groupCR(ctx, t, r, nodeName, other)
					assert.Empty(t, otherCR, "no CR in the group of the action that was not selected")
				}
			}

			assert.Equal(t, string(statemanager.RemediationSucceededLabelValue), nodeStateLabel(ctx, t, nodeName))
			assert.Equal(t, tt.wantAction, store.decisions[eventID].Action)
			assert.Equal(t, tt.wantRule, store.decisions[eventID].RuleSet)

			after := stopRuleSetCount("nvsentinel_rule_set_matches_total", "partner-repair")
			assert.InDelta(t, map[bool]float64{true: 1}[tt.wantRule != ""], after-before, 0)
		})
	}
}

// TestActionRuleSet_RecordedActionIsKept covers a later pass of an event whose rule set no longer matches, for
// example because the node label changed. The recorded action of the rule set stays.
func TestActionRuleSet_RecordedActionIsKept(t *testing.T) {
	ctx := t.Context()
	nodeName := "action-rule-set-recorded"
	eventID := nodeName + "-event"
	r, store := newActionRuleSetReconciler(t, partnerRepairRuleSet())
	prepareStopNode(ctx, t, r, nodeName, map[string]string{"test": "label"})

	event := withRecordedDecision(createQuarantineEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
		map[string]any{"ruleset": "partner-repair", "action": "EXTERNAL_REPAIR"})
	_, err := reconcileStopEvent(ctx, r, event, eventID)
	require.NoError(t, err)

	cr, action := groupCR(ctx, t, r, nodeName, "repair")
	assert.NotEmpty(t, cr)
	assert.Equal(t, "EXTERNAL_REPAIR", action)

	restartCR, _ := groupCR(ctx, t, r, nodeName, "restart")
	assert.Empty(t, restartCR, "the action of the event does not come back")
	assert.Empty(t, store.decisions, "the recorded decision is not written again")
}

// TestActionRuleSet_WinsOverTheEscalationLadder covers an event with an escalation ladder that a rule set matches.
// The rule set's action runs, and the fault does not start its ladder.
func TestActionRuleSet_WinsOverTheEscalationLadder(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newEscalationReconciler(t, true, 0)

	evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
		actionRuleSet("xid-reboot", ruleset.KindHealthEvent, `event.checkName == "GpuXidError"`, "RESTART_BM"),
	})
	require.NoError(t, err)

	r.Config.RuleSets = evaluator

	nodeName := "action-rule-set-ladder"
	prepareLadderNode(ctx, t, r, nodeName)

	// The ladder starts with RESTART_VM. The rule set selects RESTART_BM.
	reconcileFaultEvent(ctx, t, r, nodeName, "action-rule-set-ladder-1", testLadder, time.Now(), false)

	assert.Equal(t, "RESTART_BM", restartAction(ctx, t, r, nodeName), "the CR runs the action of the rule set")
	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 1)

	_, onLadder := escalationState(ctx, t, r, nodeName)
	assert.False(t, onLadder, "the fault does not start its ladder")
}

// TestActionRuleSet_RecordedActionWinsOverTheEscalationLadder covers a later pass of a ladder event whose rule set
// selected the action, after the rule set was removed. The recorded action stays, and the fault does not start its
// ladder.
func TestActionRuleSet_RecordedActionWinsOverTheEscalationLadder(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	r := newEscalationReconciler(t, true, 0)
	nodeName := "action-rule-set-ladder-recorded"
	eventID := nodeName + "-event"
	prepareLadderNode(ctx, t, r, nodeName)

	event := createQuarantineEventCreatedAt(eventID, nodeName, protos.RecommendedAction_USE_ESCALATION_LADDER,
		time.Now())
	he := event["fullDocument"].(map[string]any)["healthevent"].(map[string]any)
	he["agent"], he["componentclass"], he["checkname"], he["isfatal"] = ladderAgent, ladderClass, ladderCheck, true
	he["escalationactions"] = testLadder
	event = withRecordedDecision(event, map[string]any{"ruleset": "xid-reboot", "action": "RESTART_BM"})

	_, err := reconcileStopEvent(ctx, r, event, eventID)
	require.NoError(t, err)
	syncRemediationState(ctx, t, r, nodeName)

	assert.Equal(t, "RESTART_BM", restartAction(ctx, t, r, nodeName), "the CR runs the recorded action")

	_, onLadder := escalationState(ctx, t, r, nodeName)
	assert.False(t, onLadder, "the fault does not start its ladder")
}

// TestActionRuleSet_WaitsForTheRunningTier covers a rule set that starts to match while a tier of the ladder of the
// fault runs. The event waits for the CR of the tier. After the CR fails, the action of the rule set runs, not the next
// tier.
func TestActionRuleSet_WaitsForTheRunningTier(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext, 60*time.Second)
	defer cancel()

	remediationClient, err := remediation.NewRemediationClient(ctrlRuntimeClient, false, config.TomlConfig{
		Template:           config.Template{MountPath: "./templates"},
		RemediationActions: partnerRepairActions(),
		Escalation:         config.Escalation{Enabled: true},
	})
	require.NoError(t, err)

	r := newEscalationReconciler(t, true, 0)
	r.Config.RemediationClient = remediationClient
	r.annotationManager = remediationClient.GetAnnotationManager()

	nodeName := "action-rule-set-ladder-running"
	prepareLadderNode(ctx, t, r, nodeName)
	reconcileFaultEvent(ctx, t, r, nodeName, "action-rule-set-running-1", testLadder, time.Now(), false)

	first, ok := escalationState(ctx, t, r, nodeName)
	require.True(t, ok)
	setTierCRStatus(ctx, t, r, first.Request(), "InProgress")

	evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
		actionRuleSet("partner-repair", ruleset.KindHealthEvent, `event.checkName == "GpuXidError"`, "EXTERNAL_REPAIR"),
	})
	require.NoError(t, err)

	r.Config.RuleSets = evaluator

	reconcileFaultEvent(ctx, t, r, nodeName, "action-rule-set-running-2", testLadder, time.Now(), false)

	repairCR, _ := groupCR(ctx, t, r, nodeName, "repair")
	assert.Empty(t, repairCR, "no second CR while the tier runs")
	assert.Len(t, rebootNodesOf(ctx, t, nodeName), 1)

	setTierCRStatus(ctx, t, r, first.Request(), "Failed")
	reconcileFaultEvent(ctx, t, r, nodeName, "action-rule-set-running-2", testLadder, time.Now(), false)

	repairCR, action := groupCR(ctx, t, r, nodeName, "repair")
	assert.NotEmpty(t, repairCR, "the action of the rule set runs after the tier")
	assert.Equal(t, "EXTERNAL_REPAIR", action)

	current, _ := escalationState(ctx, t, r, nodeName)
	assert.Equal(t, 1, current.Tier, "the ladder does not move")
}
