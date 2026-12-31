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
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// unitRepairActions returns restartAndResetRemediationActions with EXTERNAL_REPAIR in the group repair, so a test can
// tell which action decided a fault.
func unitRepairActions() map[string]config.MaintenanceResource {
	actions := maps.Clone(restartAndResetRemediationActions)
	actions["EXTERNAL_REPAIR"] = config.MaintenanceResource{EquivalenceGroup: "repair"}

	return actions
}

func TestFaultAction_Records_TheOwnRecordWins(t *testing.T) {
	reboot := unitReboot(10, "79")

	tests := []struct {
		name    string
		records []datastore.RemediationRecord
		want    string
	}{
		{name: "no record uses the action of the event", want: "RESTART_BM"},
		{name: "the own record wins over the action of the event",
			records: []datastore.RemediationRecord{{Action: "EXTERNAL_REPAIR", Fault: reboot.Order,
				State: datastore.RecordStateRunning}},
			want: "EXTERNAL_REPAIR"},
		{name: "a record of another fault does not decide the fault",
			records: []datastore.RemediationRecord{{Action: "EXTERNAL_REPAIR", Fault: 20,
				State: datastore.RecordStateRunning}},
			want: "RESTART_BM"},
		{name: "a record of the other mode does not decide the fault",
			records: []datastore.RemediationRecord{{Action: "EXTERNAL_REPAIR", Fault: reboot.Order,
				State: datastore.RecordStateRunning, DryRun: true}},
			want: "RESTART_BM"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := unitReconciler(unitRepairActions(), 0, &MockNodeAnnotationManager{})
			s := &datastore.RemediationStatus{Session: unitSession, Remediations: tt.records}

			assert.Equal(t, tt.want, r.faultAction(s, reboot))
		})
	}
}

// TestQualifyingFault_Records_UseTheActionOfTheRecord checks that a Pending record creates its maintenance CR for the
// action of the record, though the event of its fault recommends another action.
func TestQualifyingFault_Records_UseTheActionOfTheRecord(t *testing.T) {
	reboot := unitReboot(10, "79")
	pendingRepair := datastore.RemediationRecord{
		Action: "EXTERNAL_REPAIR", Fault: reboot.Order, Started: reboot.Order, State: datastore.RecordStatePending,
	}

	r := unitReconciler(unitRepairActions(), 0, &MockNodeAnnotationManager{})
	v := unitView([]datastore.NodeFault{reboot}, unitDrained(nil, reboot), pendingRepair)
	next := copySection(v.Remediation)
	p := &nodePass{name: "unit-node", v: v, node: unitNode(), held: unitHeld(reboot)}

	q, gc, wait := r.qualifyingFault(p, &next.Remediations[0], next)
	assert.False(t, wait)
	require.NotNil(t, gc, "the own fault qualifies for the record that decided it")
	assert.Equal(t, reboot.Order, q.Order)
	assert.Equal(t, "repair", gc.EffectiveEquivalenceGroup, "the group is the group of the action of the record")
}

// TestDecideCandidate_Records_UseTheActionOfTheOwnRecord checks that a fault with its own record is decided by the
// action of that record. A record whose action lost its remediation configuration is unsupported, though the action of
// the event is configured.
func TestDecideCandidate_Records_UseTheActionOfTheOwnRecord(t *testing.T) {
	reboot := unitReboot(10, "79")

	tests := []struct {
		name   string
		action string
		want   candidateOutcome
	}{
		{name: "a configured action of a Failed record covers its fault", action: "EXTERNAL_REPAIR",
			want: outcomeSucceeded},
		{name: "an unconfigured action of the record is unsupported", action: "UNCONFIGURED_ACTION",
			want: outcomeFailed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := unitReconciler(unitRepairActions(), 0, &MockNodeAnnotationManager{})
			failed := datastore.RemediationRecord{
				Action: tt.action, Fault: reboot.Order, Started: reboot.Order, State: datastore.RecordStateFailed,
			}
			v := unitView([]datastore.NodeFault{reboot}, unitDrained(nil, reboot), failed)
			p := &nodePass{name: "unit-node", v: v, node: unitNode(), held: unitHeld(reboot)}
			d := &decisions{next: copySection(v.Remediation), seen: map[string]bool{}, counted: map[string]bool{}}

			drain, _ := drainOf(v, reboot.Order, false)
			assert.Equal(t, tt.want, r.decideCandidate(context.Background(), p, d, reboot, drain))
			assert.Len(t, d.next.Remediations, 1, "a decided fault gets no new record")
		})
	}
}

// unitRepairRuleSets compiles a rule set that sends every fault to EXTERNAL_REPAIR.
func unitRepairRuleSets(t *testing.T) *ruleset.Evaluator[config.RemediationRuleSet] {
	t.Helper()

	evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
		actionRuleSet("partner-repair", ruleset.KindNode, "true", "EXTERNAL_REPAIR"),
	})
	require.NoError(t, err)

	return evaluator
}

// TestDecideCandidate_RuleSets_RecordTheSelectedAction checks that a rule set's action replaces the action of the
// event of a new candidate. The record keeps the action and the name of the rule set, so later passes keep both.
func TestDecideCandidate_RuleSets_RecordTheSelectedAction(t *testing.T) {
	reboot := unitReboot(10, "79")

	tests := []struct {
		name        string
		ruleSets    bool
		wantAction  string
		wantRuleSet string
	}{
		{name: "a matching rule set selects the action", ruleSets: true, wantAction: "EXTERNAL_REPAIR",
			wantRuleSet: "partner-repair"},
		{name: "no rule set keeps the action of the event", wantAction: "RESTART_BM"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := unitReconciler(unitRepairActions(), 0, &MockNodeAnnotationManager{})
			if tt.ruleSets {
				r.Config.RuleSets = unitRepairRuleSets(t)
			}

			v := unitView([]datastore.NodeFault{reboot}, unitDrained(nil, reboot))
			p := &nodePass{name: "unit-node", v: v, node: unitNode(), held: unitHeld(reboot)}
			d := &decisions{next: copySection(v.Remediation), seen: map[string]bool{}, counted: map[string]bool{}}

			drain, _ := drainOf(v, reboot.Order, false)
			assert.Equal(t, outcomeNone, r.decideCandidate(context.Background(), p, d, reboot, drain))
			require.Len(t, d.next.Remediations, 1)

			rec := d.next.Remediations[0]
			assert.Equal(t, tt.wantAction, rec.Action)
			assert.Equal(t, tt.wantRuleSet, rec.RuleSet)
			assert.Equal(t, tt.wantAction, r.faultAction(d.next, reboot), "a later pass reads the recorded action")
		})
	}
}

// TestQualifyingFault_RuleSets_AnotherFaultUsesTheSelectedAction checks that another fault can take the place of a
// Pending record when a rule set selects the action of the record for it, though its event recommends another action.
func TestQualifyingFault_RuleSets_AnotherFaultUsesTheSelectedAction(t *testing.T) {
	other := unitReboot(20, "48")
	pendingRepair := datastore.RemediationRecord{
		Action: "EXTERNAL_REPAIR", RuleSet: "partner-repair", Fault: 10, Started: other.Order,
		State: datastore.RecordStatePending,
	}

	tests := []struct {
		name      string
		ruleSets  bool
		qualifies bool
	}{
		{name: "the rule set selects the action of the record", ruleSets: true, qualifies: true},
		{name: "the action of the event is not the action of the record", qualifies: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := unitReconciler(unitRepairActions(), 0, &MockNodeAnnotationManager{})
			if tt.ruleSets {
				r.Config.RuleSets = unitRepairRuleSets(t)
			}

			v := unitView([]datastore.NodeFault{other}, unitDrained(nil, other), pendingRepair)
			next := copySection(v.Remediation)
			p := &nodePass{name: "unit-node", v: v, node: unitNode(), held: unitHeld(other)}

			q, gc, _ := r.qualifyingFault(p, &next.Remediations[0], next)
			if !tt.qualifies {
				assert.Nil(t, gc)

				return
			}

			require.NotNil(t, gc)
			assert.Equal(t, other.Order, q.Order)
			assert.Equal(t, "repair", gc.EffectiveEquivalenceGroup)
		})
	}
}

// TestQualifies_AnotherFault_IsACandidateBeforeTheRuleSets checks that the rule sets do not run for a fault that needs
// no remediation: a fault with the action NONE, a stopped fault, and a fault that fault-quarantine does not hold. A
// rule set does not make such a fault qualify, and a broken rule does not keep the record Pending for it.
func TestQualifies_AnotherFault_IsACandidateBeforeTheRuleSets(t *testing.T) {
	none := unitFault(20, protos.RecommendedAction_NONE, "48", "")
	reboot := unitReboot(20, "48")

	faults := []struct {
		name    string
		fault   datastore.NodeFault
		stopped bool
		held    bool
	}{
		{name: "action NONE", fault: none, held: true},
		{name: "stopped", fault: reboot, stopped: true, held: true},
		{name: "not held", fault: reboot},
	}

	rules := map[string]string{"matching rule": "true", "broken rule": unitBrokenRule}

	for _, tt := range faults {
		for ruleName, rule := range rules {
			t.Run(tt.name+"/"+ruleName, func(t *testing.T) {
				r := unitReconciler(unitRepairActions(), 0, &MockNodeAnnotationManager{})

				evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
					actionRuleSet("partner-repair", ruleset.KindNode, rule, "EXTERNAL_REPAIR"),
				})
				require.NoError(t, err)

				r.Config.RuleSets = evaluator

				v := unitView([]datastore.NodeFault{tt.fault}, unitDrained(nil, tt.fault), datastore.RemediationRecord{
					Action: "EXTERNAL_REPAIR", RuleSet: "partner-repair", Fault: 10, Started: tt.fault.Order,
					State: datastore.RecordStatePending,
				})
				if tt.stopped {
					v.Remediation.Stopped = append(v.Remediation.Stopped, tt.fault.Order)
				}

				held := unitHeld()
				if tt.held {
					held = unitHeld(tt.fault)
				}

				next := copySection(v.Remediation)
				p := &nodePass{name: "unit-node", v: v, node: unitNode(), held: held}

				_, gc, wait := r.qualifyingFault(p, &next.Remediations[0], next)
				assert.Nil(t, gc, "the fault does not take the place of the record")
				assert.False(t, wait, "the record does not wait for the fault")
			})
		}
	}
}

// TestQualifies_BrokenRule_WaitsOnlyForAFaultThatCanBeDrained checks that an evaluation error keeps the record Pending
// only while the fault can still become a candidate. A fault with a failed or stopped drain never does, and step 5 does
// not report its error, so nothing would bring the node back.
func TestQualifies_BrokenRule_WaitsOnlyForAFaultThatCanBeDrained(t *testing.T) {
	fault := unitReboot(20, "48")
	withState := func(state datastore.RecordState) *datastore.DrainStatus {
		drain := unitDrained(nil, fault)
		drain.Drains[0].State = state

		return drain
	}

	tests := []struct {
		name  string
		drain *datastore.DrainStatus
		want  bool
	}{
		{name: "drained", drain: unitDrained(nil, fault), want: true},
		{name: "skipped", drain: &datastore.DrainStatus{Session: unitSession,
			Skipped: []datastore.OrderKey{fault.Order}}, want: true},
		{name: "not decided", drain: &datastore.DrainStatus{Session: unitSession}, want: true},
		{name: "drain runs", drain: withState(datastore.RecordStateRunning), want: true},
		{name: "drain failed", drain: withState(datastore.RecordStateFailed)},
		{name: "drain stopped", drain: &datastore.DrainStatus{Session: unitSession,
			Stopped: []datastore.OrderKey{fault.Order}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := unitReconciler(unitRepairActions(), 0, &MockNodeAnnotationManager{})

			evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
				actionRuleSet("partner-repair", ruleset.KindNode, unitBrokenRule, "EXTERNAL_REPAIR"),
			})
			require.NoError(t, err)

			r.Config.RuleSets = evaluator

			v := unitView([]datastore.NodeFault{fault}, tt.drain, datastore.RemediationRecord{
				Action: "EXTERNAL_REPAIR", RuleSet: "partner-repair", Fault: 10, Started: fault.Order,
				State: datastore.RecordStatePending,
			})
			next := copySection(v.Remediation)
			p := &nodePass{name: "unit-node", v: v, node: unitNode(), held: unitHeld(fault)}

			_, gc, wait := r.qualifyingFault(p, &next.Remediations[0], next)
			assert.Nil(t, gc, "a fault with an evaluation error does not take the place of the record")
			assert.Equal(t, tt.want, wait)
		})
	}
}
