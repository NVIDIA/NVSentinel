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
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/escalation"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// These unit tables test how Kubernetes mode moves a fault along its escalation ladder (ADR-083), with the views of
// nodestore_loop_test.go. The Latest of each view is 40. Each tier record ended at seq 30, so a fault at seq 35 was
// written after the end, and a fault at seq 30 was not.

// ladderStore is a NodeStore that keeps the last section that a pass writes.
type ladderStore struct {
	datastore.UnsupportedNodeStore

	written *datastore.RemediationStatus
}

func (s *ladderStore) RecordRemediation(_ context.Context, v *datastore.NodeView, r datastore.RemediationStatus) error {
	s.written, v.Remediation = &r, &r

	return nil
}

// nodeLadderFault returns an open fault with the ladder, on GPU unitGPU1. Its key does not depend on seq.
func nodeLadderFault(seq int64, ladder ...string) datastore.NodeFault {
	f := unitFault(seq, protos.RecommendedAction_USE_ESCALATION_LADDER, "79", unitGPU1)
	f.Event.EscalationActions = ladder

	return f
}

// ladderRequest returns the name that MockK8sClient gives the maintenance CR of a record of the fault with seq.
func ladderRequest(seq int64) string {
	return "maintenance-unit-node-" + unitObjectID + "-" + strconv.FormatInt(seq, 10)
}

// notCreated returns rec as a record that ended before its maintenance CR existed.
func notCreated(rec datastore.RemediationRecord) datastore.RemediationRecord {
	rec.RequestNotCreated = true

	return rec
}

// ladderTier returns the record of a tier that ended at seq 30.
func ladderTier(action, request string, state datastore.RecordState) datastore.RemediationRecord {
	return datastore.RemediationRecord{Action: action, Fault: 20, Started: 25, State: state, Request: request,
		Finished: 30}
}

func TestDecideCandidates_EscalationLadder_FollowsTheNextStepOfTheFault(t *testing.T) {
	reboots := []string{"RESTART_VM", "RESTART_BM"}
	support := []string{"RESTART_BM", "CONTACT_SUPPORT"}
	external := []string{"RESTART_VM", "EXTERNAL"}
	key := escalation.Key(nodeLadderFault(1, reboots...).Event)
	gpu := unitGPUTarget(unitGPU1)

	tests := []struct {
		name       string
		actions    map[string]config.MaintenanceResource
		scope      *datastore.Entity // the scope of the drain, nil for the whole node
		fault      datastore.NodeFault
		records    []datastore.RemediationRecord
		ladders    []datastore.Escalation
		crStates   map[string]crstatus.CRState
		wantLabel  statemanager.NVSentinelStateLabelValue
		wantRecord *datastore.RemediationRecord // the record that the pass adds, nil for none
		wantLadder []datastore.Escalation       // nil when the pass keeps ladders as they are
	}{
		{
			name:  "first report starts the ladder at its first tier",
			fault: nodeLadderFault(35, reboots...),
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_VM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: ladderRequest(35)}},
		},
		{
			name:  "dropped tier is not the first tier",
			fault: nodeLadderFault(35, "NO_SUCH_ACTION", "RESTART_BM"),
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_BM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: []string{"RESTART_BM"}, Tier: 1,
				Request: ladderRequest(35)}},
		},
		{
			name:      "running tier covers the fault",
			fault:     nodeLadderFault(35, reboots...),
			records:   []datastore.RemediationRecord{ladderTier("RESTART_VM", "tier-1", datastore.RecordStateRunning)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}},
			wantLabel: statemanager.RemediationSucceededLabelValue,
		},
		{
			name:      "write before the end of a succeeded tier does not escalate",
			fault:     nodeLadderFault(30, reboots...),
			records:   []datastore.RemediationRecord{ladderTier("RESTART_VM", "tier-1", datastore.RecordStateSucceeded)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}},
			wantLabel: statemanager.RemediationSucceededLabelValue,
		},
		{
			name:      "write before the end of a failed tier with a later tier does not escalate",
			fault:     nodeLadderFault(30, reboots...),
			records:   []datastore.RemediationRecord{ladderTier("RESTART_VM", "tier-1", datastore.RecordStateFailed)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}},
			wantLabel: statemanager.RemediationSucceededLabelValue,
		},
		{
			name:      "write before the end of a failed last tier gives remediation-failed",
			fault:     nodeLadderFault(30, reboots...),
			records:   []datastore.RemediationRecord{ladderTier("RESTART_BM", "tier-2", datastore.RecordStateFailed)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "tier-2"}},
			wantLabel: statemanager.RemediationFailedLabelValue,
		},
		{
			name:      "write before the end of a failed tier before CONTACT_SUPPORT gives remediation-failed",
			fault:     nodeLadderFault(30, support...),
			records:   []datastore.RemediationRecord{ladderTier("RESTART_BM", "tier-1", datastore.RecordStateFailed)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: support, Tier: 1, Request: "tier-1"}},
			wantLabel: statemanager.RemediationFailedLabelValue,
		},
		{
			name:      "write before the end of a failed last ExternalRemediationRequest gives remediation-failed",
			actions:   externalLadderActions,
			fault:     nodeLadderFault(30, external...),
			records:   []datastore.RemediationRecord{ladderTier("EXTERNAL", "tier-2", datastore.RecordStateFailed)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: external, Tier: 2, Request: "tier-2"}},
			crStates:  map[string]crstatus.CRState{"tier-2": crstatus.CRStateFailed},
			wantLabel: statemanager.RemediationFailedLabelValue,
		},
		{
			name:      "write before the end of a deleted last ExternalRemediationRequest does not fail",
			actions:   externalLadderActions,
			fault:     nodeLadderFault(30, external...),
			records:   []datastore.RemediationRecord{ladderTier("EXTERNAL", "tier-2", datastore.RecordStateFailed)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: external, Tier: 2, Request: "tier-2"}},
			crStates:  map[string]crstatus.CRState{"tier-2": crstatus.CRStateNotFound},
			wantLabel: statemanager.RemediationSucceededLabelValue,
		},
		{
			name:    "fault written again after a succeeded tier starts the next tier",
			fault:   nodeLadderFault(35, reboots...),
			records: []datastore.RemediationRecord{ladderTier("RESTART_VM", "tier-1", datastore.RecordStateSucceeded)},
			ladders: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}},
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_BM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35), Escalated: true},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: ladderRequest(35)}},
		},
		{
			name:       "failed last tier ends the ladder",
			fault:      nodeLadderFault(35, reboots...),
			records:    []datastore.RemediationRecord{ladderTier("RESTART_BM", "tier-2", datastore.RecordStateFailed)},
			ladders:    []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "tier-2"}},
			wantLabel:  statemanager.RemediationFailedLabelValue,
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "tier-2", Ended: true}},
		},
		{
			name:      "ended ladder stays with the operator",
			fault:     nodeLadderFault(35, reboots...),
			records:   []datastore.RemediationRecord{ladderTier("RESTART_BM", "tier-2", datastore.RecordStateFailed)},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "tier-2", Ended: true}},
			wantLabel: statemanager.RemediationFailedLabelValue,
		},
		{
			name:      "ended ladder stays with the operator also when its tier had no maintenance CR",
			fault:     nodeLadderFault(35, reboots...),
			records:   []datastore.RemediationRecord{notCreated(ladderTier("RESTART_BM", "tier-2", datastore.RecordStateFailed))},
			ladders:   []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "tier-2", Ended: true}},
			wantLabel: statemanager.RemediationFailedLabelValue,
		},
		{
			// For example, a reboot of another fault superseded the record of a GPU reset before its maintenance CR.
			name:    "first tier with no maintenance CR runs again",
			fault:   nodeLadderFault(35, reboots...),
			records: []datastore.RemediationRecord{notCreated(ladderTier("RESTART_VM", "tier-1", datastore.RecordStateFailed))},
			ladders: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}},
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_VM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: ladderRequest(35)}},
		},
		{
			name:    "later tier with no maintenance CR runs again past the attempt cap",
			fault:   nodeLadderFault(35, reboots...),
			records: []datastore.RemediationRecord{notCreated(ladderTier("RESTART_BM", "tier-2", datastore.RecordStateFailed))},
			ladders: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "tier-2"}},
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_BM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35), Escalated: true},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: ladderRequest(35)}},
		},
		{
			// The pass does not read the maintenance CR of a failed tier, so a deleted CR keeps its failure.
			name:     "failed tier whose maintenance CR was deleted starts the next tier",
			fault:    nodeLadderFault(35, reboots...),
			records:  []datastore.RemediationRecord{ladderTier("RESTART_VM", "tier-1", datastore.RecordStateFailed)},
			ladders:  []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}},
			crStates: map[string]crstatus.CRState{"tier-1": crstatus.CRStateNotFound},
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_BM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35), Escalated: true},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: ladderRequest(35)}},
		},
		{
			// Dry run was turned off in the same quarantine session.
			name:  "ladder of dry run starts again at its first tier in live mode",
			fault: nodeLadderFault(35, reboots...),
			records: []datastore.RemediationRecord{{Action: "RESTART_BM", Fault: 20, Started: 25,
				State: datastore.RecordStateRunning, Request: "dry-tier-2", DryRun: true}},
			ladders: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "dry-tier-2", DryRun: true}},
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_VM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: ladderRequest(35)}},
		},
		{
			// The terminal decision of dry run, with no request, does not count in live mode either.
			name:  "ended ladder of dry run starts again at its first tier in live mode",
			fault: nodeLadderFault(35, support...),
			records: []datastore.RemediationRecord{{Action: "RESTART_BM", Fault: 20, Started: 25,
				State: datastore.RecordStateFailed, Request: "dry-tier-1", DryRun: true, Finished: 30}},
			ladders: []datastore.Escalation{{FaultKey: key, Ladder: support, Tier: 2, Ended: true, DryRun: true}},
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_BM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: support, Tier: 1, Request: ladderRequest(35)}},
		},
		{
			name:    "ladder whose tier has no record starts again at its first tier",
			fault:   nodeLadderFault(35, reboots...),
			ladders: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 2, Request: "gone"}},
			wantRecord: &datastore.RemediationRecord{Action: "RESTART_VM", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: ladderRequest(35)}},
		},
		{
			name:       "next tier CONTACT_SUPPORT ends the ladder with no maintenance CR",
			fault:      nodeLadderFault(35, support...),
			records:    []datastore.RemediationRecord{ladderTier("RESTART_BM", "tier-1", datastore.RecordStateFailed)},
			ladders:    []datastore.Escalation{{FaultKey: key, Ladder: support, Tier: 1, Request: "tier-1"}},
			wantLabel:  statemanager.RemediationFailedLabelValue,
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: support, Tier: 2, Ended: true}},
		},
		{
			name:  "drain of one GPU repeats the GPU tier",
			fault: nodeLadderFault(35, "COMPONENT_RESET", "RESTART_BM"),
			scope: gpu,
			records: []datastore.RemediationRecord{{Target: gpu, Action: "COMPONENT_RESET", Fault: 20, Started: 25,
				State: datastore.RecordStateFailed, Request: "tier-1", Finished: 30}},
			ladders: []datastore.Escalation{{FaultKey: key, Ladder: []string{"COMPONENT_RESET", "RESTART_BM"}, Tier: 1,
				Request: "tier-1"}},
			wantRecord: &datastore.RemediationRecord{Target: gpu, Action: "COMPONENT_RESET", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: []string{"COMPONENT_RESET", "RESTART_BM"}, Tier: 1,
				Request: ladderRequest(35)}},
		},
		{
			name:     "deleted ExternalRemediationRequest of an ended ladder repeats its tier and reopens the ladder",
			actions:  externalLadderActions,
			fault:    nodeLadderFault(35, external...),
			records:  []datastore.RemediationRecord{ladderTier("EXTERNAL", "tier-2", datastore.RecordStateFailed)},
			ladders:  []datastore.Escalation{{FaultKey: key, Ladder: external, Tier: 2, Request: "tier-2", Ended: true}},
			crStates: map[string]crstatus.CRState{"tier-2": crstatus.CRStateNotFound},
			wantRecord: &datastore.RemediationRecord{Action: "EXTERNAL", Fault: 35, Started: 40,
				State: datastore.RecordStatePending, Request: ladderRequest(35)},
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: external, Tier: 2, Request: ladderRequest(35)}},
		},
		{
			name:       "failed ExternalRemediationRequest ends the ladder",
			actions:    externalLadderActions,
			fault:      nodeLadderFault(35, external...),
			records:    []datastore.RemediationRecord{ladderTier("EXTERNAL", "tier-2", datastore.RecordStateFailed)},
			ladders:    []datastore.Escalation{{FaultKey: key, Ladder: external, Tier: 2, Request: "tier-2"}},
			crStates:   map[string]crstatus.CRState{"tier-2": crstatus.CRStateFailed},
			wantLabel:  statemanager.RemediationFailedLabelValue,
			wantLadder: []datastore.Escalation{{FaultKey: key, Ladder: external, Tier: 2, Request: "tier-2", Ended: true}},
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actions := tt.actions
			if actions == nil {
				actions = restartAndResetRemediationActions
			}

			r, store := ladderReconciler(actions, true, tt.crStates)
			v := unitView([]datastore.NodeFault{tt.fault}, unitDrained(tt.scope, tt.fault), tt.records...)
			v.Node = "unit-ladder-" + strconv.Itoa(i)
			v.Remediation.Escalations = tt.ladders

			p := &nodePass{name: v.Node, v: v, node: unitNode(), held: unitHeld(tt.fault),
				state: unitAttemptState(t, r)}

			label, _, err := r.decideCandidates(t.Context(), p)
			require.NoError(t, err)
			assert.Empty(t, p.errs)
			assert.Equal(t, tt.wantLabel, label)

			section := v.Remediation
			if tt.wantRecord == nil {
				assert.Len(t, section.Remediations, len(tt.records), "no new record")
			} else if assert.Len(t, section.Remediations, len(tt.records)+1, "one new record") {
				assert.Equal(t, *tt.wantRecord, section.Remediations[len(tt.records)])
			}

			wantLadder := tt.wantLadder
			if wantLadder == nil {
				wantLadder = tt.ladders
			}

			assert.Equal(t, wantLadder, section.Escalations)

			if sameLadders(tt.ladders, wantLadder) && tt.wantRecord == nil {
				assert.Nil(t, store.written, "a pass that changes nothing writes nothing")
			}
		})
	}
}

// An older fault-remediation ends a record with no end. The pass then sets the end to its Latest and does not take the
// next step, because no write of the fault after the end is known.
func TestDecideCandidates_EndedRecordWithNoEnd_WaitsForTheNextWrite(t *testing.T) {
	reboots := []string{"RESTART_VM", "RESTART_BM"}
	fault := nodeLadderFault(35, reboots...)
	key := escalation.Key(fault.Event)

	for i, state := range []datastore.RecordState{datastore.RecordStateSucceeded, datastore.RecordStateFailed} {
		t.Run(string(state), func(t *testing.T) {
			r, store := ladderReconciler(restartAndResetRemediationActions, true, nil)
			rec := ladderTier("RESTART_VM", "tier-1", state)
			rec.Finished = 0

			v := unitView([]datastore.NodeFault{fault}, unitDrained(nil, fault), rec)
			v.Node = "unit-ladder-no-end-" + strconv.Itoa(i)
			v.Remediation.Escalations = []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}}

			p := &nodePass{name: v.Node, v: v, node: unitNode(), held: unitHeld(fault), state: unitAttemptState(t, r)}

			label, _, err := r.decideCandidates(t.Context(), p)
			require.NoError(t, err)
			assert.Equal(t, statemanager.RemediationSucceededLabelValue, label)

			require.NotNil(t, store.written, "the pass writes the end of the record")
			rec.Finished = 40
			assert.Equal(t, []datastore.RemediationRecord{rec}, store.written.Remediations, "no next tier")
			assert.Equal(t, datastore.OrderKey(40), store.written.ReportAgainUpTo, "the connector reports the fault again")
			assert.Equal(t, []datastore.Escalation{{FaultKey: key, Ladder: reboots, Tier: 1, Request: "tier-1"}},
				store.written.Escalations)
		})
	}
}

// A report of a fault takes the action of its ladder only while its event has the ladder. A later report with the
// action NONE takes NONE, so it cannot take the place of the Pending record of a tier (see substituteConfig).
func TestFaultAction_LatestEventWithoutLadder_TakesTheActionOfTheEvent(t *testing.T) {
	r, _ := ladderReconciler(restartAndResetRemediationActions, true, nil)
	ladder := nodeLadderFault(35, "RESTART_VM", "RESTART_BM")
	none := nodeLadderFault(36)
	none.Event.RecommendedAction = protos.RecommendedAction_NONE
	require.Equal(t, escalation.Key(ladder.Event), escalation.Key(none.Event), "the same fault")

	section := &datastore.RemediationStatus{Escalations: []datastore.Escalation{{FaultKey: escalation.Key(ladder.Event),
		Ladder: []string{"RESTART_VM", "RESTART_BM"}, Tier: 2, Request: "tier-2"}}}

	assert.Equal(t, "RESTART_BM", r.faultAction(section, ladder), "the action of the current tier")
	assert.Equal(t, "NONE", r.faultAction(section, none))
}

// Only the fault of a ladder takes the exemption of an escalated record from the attempt cap, and only while
// escalation is on. Another fault that takes the place of the record counts against the cap.
func TestExemptFromCap_EscalatedRecord_OnlyForTheFaultOfItsLadder(t *testing.T) {
	own := nodeLadderFault(35, "RESTART_VM", "RESTART_BM")
	other := unitFault(36, protos.RecommendedAction_RESTART_BM, "48", unitGPU1)
	next := &datastore.RemediationStatus{Escalations: []datastore.Escalation{{FaultKey: escalation.Key(own.Event),
		Ladder: []string{"RESTART_VM", "RESTART_BM"}, Tier: 2, Request: "tier-2"}}}

	tests := []struct {
		name  string
		off   bool // escalation.enabled is false
		rec   datastore.RemediationRecord
		fault datastore.NodeFault
		want  bool
	}{
		{name: "fault of the ladder", rec: datastore.RemediationRecord{Request: "tier-2", Escalated: true},
			fault: own, want: true},
		{name: "escalation off", off: true, rec: datastore.RemediationRecord{Request: "tier-2", Escalated: true},
			fault: own},
		{name: "fault that takes the place of the record",
			rec: datastore.RemediationRecord{Request: "tier-2", Escalated: true}, fault: other},
		{name: "ladder on another tier", rec: datastore.RemediationRecord{Request: "tier-1", Escalated: true},
			fault: own},
		{name: "first tier", rec: datastore.RemediationRecord{Request: "tier-2"}, fault: own},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := ladderReconciler(restartAndResetRemediationActions, !tt.off, nil)
			assert.Equal(t, tt.want, r.exemptFromCap(next, &tt.rec, tt.fault))
		})
	}
}

// The rewrite of the fault of a ladder takes the place of its escalated Pending tier before another fault, and the
// tier waits while node-drainer or fault-quarantine has not caught up with that rewrite. So the tier keeps its
// exemption from the attempt cap, and it does not end with no maintenance CR.
func TestQualifyingFault_EscalatedTier_PrefersTheFaultOfItsLadder(t *testing.T) {
	own := nodeLadderFault(35, "RESTART_VM", "RESTART_BM")
	rewrite := nodeLadderFault(38, "RESTART_VM", "RESTART_BM")
	other := unitReboot(36, "48") // first in object order, with the action and group of the tier
	tier := datastore.RemediationRecord{Action: "RESTART_BM", Fault: own.Order, Started: 35,
		State: datastore.RecordStatePending, Request: "tier-2", Escalated: true}
	ladder := datastore.Escalation{FaultKey: escalation.Key(own.Event), Ladder: []string{"RESTART_VM", "RESTART_BM"},
		Tier: 2, Request: "tier-2"}

	tests := []struct {
		name     string
		faults   []datastore.NodeFault
		drained  []datastore.NodeFault
		unheld   bool               // fault-quarantine cleared the fault of the ladder and has not held it again yet
		want     datastore.OrderKey // 0 for no qualifying fault
		wantWait bool
	}{
		{name: "drained rewrite", faults: []datastore.NodeFault{other, rewrite},
			drained: []datastore.NodeFault{other, rewrite}, want: rewrite.Order},
		{name: "rewrite not drained yet", faults: []datastore.NodeFault{other, rewrite},
			drained: []datastore.NodeFault{other}, wantWait: true},
		{name: "reopened fault not held yet", faults: []datastore.NodeFault{other, rewrite},
			drained: []datastore.NodeFault{other, rewrite}, unheld: true, wantWait: true},
		{name: "fault of the ladder cleared", faults: []datastore.NodeFault{other},
			drained: []datastore.NodeFault{other}, want: other.Order},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := ladderReconciler(restartAndResetRemediationActions, true, nil)
			v := unitView(tt.faults, unitDrained(nil, tt.drained...), tier)
			v.Remediation.Escalations = []datastore.Escalation{ladder}
			next := copySection(v.Remediation)
			held := unitHeld(append(tt.faults, own)...)
			if tt.unheld {
				held = unitHeld(other)
			}

			p := &nodePass{name: v.Node, v: v, node: unitNode(), held: held}

			q, gc, wait := r.qualifyingFault(p, &next.Remediations[0], next)
			assert.Equal(t, tt.wantWait, wait)
			assert.Equal(t, tt.want != 0, gc != nil)
			assert.Equal(t, tt.want, q.Order)
		})
	}
}

// A fault that is no longer open keeps its ladder while the maintenance CR of its tier runs, as in database mode. Once
// the tier ended, the pass removes the ladder. A partial recovery removes only the fault of its error code, so the
// ladder of another code stays.
func TestDecideCandidates_ClosedFault_ClearsItsLadderAfterItsTier(t *testing.T) {
	reboots := []string{"RESTART_VM", "RESTART_BM"}
	open := nodeLadderFault(35, reboots...)
	cleared := escalation.Key(unitFault(1, protos.RecommendedAction_USE_ESCALATION_LADDER, "48", unitGPU1).Event)

	tests := []struct {
		name  string
		state datastore.RecordState
		want  []string // the keys of the ladders after the pass
	}{
		{name: "running tier keeps the ladder", state: datastore.RecordStateRunning,
			want: []string{escalation.Key(open.Event), cleared}},
		{name: "ended tier clears the ladder", state: datastore.RecordStateSucceeded,
			want: []string{escalation.Key(open.Event)}},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := ladderReconciler(restartAndResetRemediationActions, true, nil)
			records := []datastore.RemediationRecord{
				ladderTier("RESTART_VM", "open-tier", datastore.RecordStateRunning),
				ladderTier("RESTART_VM", "cleared-tier", tt.state),
			}
			v := unitView([]datastore.NodeFault{open}, unitDrained(nil, open), records...)
			v.Node = "unit-ladder-clear-" + strconv.Itoa(i)
			v.Remediation.Escalations = []datastore.Escalation{
				{FaultKey: escalation.Key(open.Event), Ladder: reboots, Tier: 1, Request: "open-tier"},
				{FaultKey: cleared, Ladder: reboots, Tier: 1, Request: "cleared-tier"},
			}

			p := &nodePass{name: v.Node, v: v, node: unitNode(), held: unitHeld(open), state: unitAttemptState(t, r)}

			_, _, err := r.decideCandidates(t.Context(), p)
			require.NoError(t, err)

			var keys []string
			for _, e := range v.Remediation.Escalations {
				keys = append(keys, e.FaultKey)
			}

			assert.Equal(t, tt.want, keys)
		})
	}
}

// When the attempt cap stops the record of a tier before its maintenance CR, the ladder ends with no maintenance CR.
// A tier with no result of a maintenance CR does not escalate (ADR-083). Another ladder stays as it is.
func TestEndCappedTier_StoppedTier_EndsOnlyItsLadder(t *testing.T) {
	section := &datastore.RemediationStatus{Escalations: []datastore.Escalation{
		{FaultKey: "a", Ladder: []string{"RESTART_VM", "RESTART_BM"}, Tier: 1, Request: "capped"},
		{FaultKey: "b", Ladder: []string{"RESTART_VM", "RESTART_BM"}, Tier: 2, Request: "other"},
	}}

	endCappedTier(section, &datastore.RemediationRecord{Request: "capped"})

	assert.Equal(t, []datastore.Escalation{
		{FaultKey: "a", Ladder: []string{"RESTART_VM", "RESTART_BM"}, Tier: 1, Ended: true},
		{FaultKey: "b", Ladder: []string{"RESTART_VM", "RESTART_BM"}, Tier: 2, Request: "other"},
	}, section.Escalations)
}

// ladderReconciler returns a reconciler of the loop with the actions and the escalation switch, and the NodeStore that
// keeps its writes. crStates are the states of the maintenance CRs that the pass reads.
func ladderReconciler(actions map[string]config.MaintenanceResource, enabled bool,
	crStates map[string]crstatus.CRState) (*FaultRemediationReconciler, *ladderStore) {
	if crStates == nil {
		crStates = map[string]crstatus.CRState{} // a maintenance CR that the case does not name exists
	}

	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{
		RemediationClient: &MockK8sClient{
			annotationManagerOverride: &MockNodeAnnotationManager{},
			mockStatusChecker:         &mockStatusChecker{stateByCR: crStates},
			configOverride: &config.TomlConfig{RemediationActions: actions,
				Escalation: config.Escalation{Enabled: enabled}},
		},
	}, false)

	store := &ladderStore{}
	r.nodeStore, r.counted = store, map[string]map[string]bool{}

	return r, store
}

// unitAttemptState returns the attempt counts of the Node annotation, as a pass reads them.
func unitAttemptState(t *testing.T, r *FaultRemediationReconciler) *annotation.RemediationStateAnnotation {
	t.Helper()

	state, _, err := r.Config.RemediationClient.GetAnnotationManager().GetRemediationState(t.Context(), "unit-node")
	require.NoError(t, err)

	return state
}

// scenarioLadder sets the escalation ladder of the event.
func scenarioLadder(actions ...string) scenarioEventOpt {
	return func(e *protos.HealthEvent) {
		e.RecommendedAction = protos.RecommendedAction_USE_ESCALATION_LADDER
		e.EscalationActions = actions
	}
}

// A fault climbs its ladder in Kubernetes mode with the NodeHealth object alone (ADR-083). A write of the fault while
// the first tier runs does not escalate, also after node-drainer drains it. After the tier fails, the report-again
// request makes the connector write the next repeat, which starts the second tier. The attempt cap does not count the
// second tier. When the last tier fails, the next repeat ends the ladder with remediation-failed and no third
// maintenance CR.
func TestNodeStoreEscalation_FailedTiers_ClimbTheLadderThenEndIt(t *testing.T) {
	node := scenarioNode(t, "fr-ladder")
	s := startRemediation(t, remediationOptions{Escalation: true, MaxAttempts: 1})

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM, scenarioLadder("RESTART_VM", "RESTART_BM"))
	seq := scenarioDrain(t, s, node, nil, fault)
	tier1 := scenarioRequestName(t, s, node, seq)

	first := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the first tier gets its maintenance CR")
	assert.Equal(t, "RESTART_VM", first.Action)
	assert.False(t, first.Escalated)
	assert.Equal(t, 1, scenarioAttemptCount(scenarioLiveNode(node), scenarioRestartGroup), "the first tier counts")

	// A write of the fault while the first tier runs.
	s.apply(t, scenarioRepeat(fault))
	during := scenarioSeqOf(t, s, node, fault)
	require.Greater(t, during, seq)
	s.drained(t, node, nil, during)

	updateRebootNodeStatus(t.Context(), t, tier1, "Failed")
	ended := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed, "the first tier fails")
	require.GreaterOrEqual(t, ended.FinishedSeq, int64(during), "the end of the tier is after the write")

	// The cap is used up, but the second tier does not count against it. So the node does not look like it needs an
	// operator while the ladder waits for the repeat.
	scenarioNever(t, func() string {
		if label := scenarioLabel(node); label == string(statemanager.RemediationFailedLabelValue) {
			return "node " + node + " is " + label + " while its ladder has a tier left"
		}

		return scenarioRequestsDiff(node, rebootNodeGVR, tier1)
	})

	// A repeat with no forcePublish: only the report-again request makes the connector write it.
	s.apply(t, fault)
	after := scenarioSeqOf(t, s, node, fault)
	require.Greater(t, after, during, "the report-again request makes the connector write the repeat")
	s.drained(t, node, nil, after)

	tier2 := scenarioRequestName(t, s, node, after)
	second := scenarioWaitState(t, s, node, after, v1alpha1.RecordStateRunning, "the repeat starts the second tier")
	assert.Equal(t, "RESTART_BM", second.Action)
	assert.True(t, second.Escalated)
	assert.Equal(t, []v1alpha1.Escalation{{FaultKey: escalation.Key(fault), Ladder: []string{"RESTART_VM", "RESTART_BM"},
		Tier: 2, Request: tier2}}, s.section(node).Escalations)
	assert.Equal(t, 1, scenarioAttemptCount(scenarioLiveNode(node), scenarioRestartGroup),
		"the attempt cap does not count the second tier")
	assert.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, tier1, tier2))

	updateRebootNodeStatus(t.Context(), t, tier2, "Failed")
	scenarioWaitState(t, s, node, after, v1alpha1.RecordStateFailed, "the second tier fails")

	s.apply(t, fault)
	last := scenarioSeqOf(t, s, node, fault)
	require.Greater(t, last, after)
	s.drained(t, node, nil, last)

	require.Eventually(t, func() bool {
		section := s.section(node)

		return section != nil && len(section.Escalations) == 1 && section.Escalations[0].Ended &&
			scenarioLabel(node) == string(statemanager.RemediationFailedLabelValue)
	}, scenarioTimeout, scenarioTick, "the failed last tier ends the ladder with remediation-failed")

	scenarioNever(t, func() string { return scenarioRequestsDiff(node, rebootNodeGVR, tier1, tier2) })
}

// With escalation off, a fault with a ladder repeats the first action of its ladder, as before ladders existed in
// Kubernetes mode, and the section keeps no ladder.
func TestNodeStoreEscalation_Off_RepeatsTheFirstAction(t *testing.T) {
	node := scenarioNode(t, "fr-ladder-off")
	s := startRemediation(t, remediationOptions{})

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM, scenarioLadder("RESTART_VM", "RESTART_BM"))
	seq := scenarioDrain(t, s, node, nil, fault)
	tier1 := scenarioRequestName(t, s, node, seq)

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the first action gets its maintenance CR")
	updateRebootNodeStatus(t.Context(), t, tier1, "Failed")
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed, "the maintenance CR fails")

	s.apply(t, fault)
	after := scenarioSeqOf(t, s, node, fault)
	s.drained(t, node, nil, after)

	again := scenarioWaitState(t, s, node, after, v1alpha1.RecordStateRunning, "the repeat gets a new maintenance CR")
	assert.Equal(t, "RESTART_VM", again.Action)
	assert.False(t, again.Escalated)
	assert.Empty(t, s.section(node).Escalations)
}
