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
	"cmp"
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	fqannotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// These unit tables test the rules of the NodeStore loop of Kubernetes mode (ADR-067) with no API server. The
// envtest scenarios run the whole loop. The actions are restartAndResetRemediationActions. RESTART_BM and RESTART_VM
// reboot the node in the group restart. COMPONENT_RESET resets one GPU in the group reset-<GPU UUID>, which restart
// supersedes.

const (
	unitObjectID = "0d4b6c3e-2a91-4f7e-b8d5-6c1f0e9a2b47" // the UID of the NodeHealth object of the views
	unitSession  = 3
	unitGPU1     = "GPU-67fec4a7-a3e1-385c-0c98-4361b4a372ca"
	unitGPU2     = "GPU-9b1d2f30-7c44-11ee-b962-0242ac120002"
)

// unitFault returns an open fault of the view: one error code of one check, with the GPU entity when gpu is set.
// Faults with another code have another key in the annotation of fault-quarantine.
func unitFault(seq int64, action protos.RecommendedAction, code, gpu string) datastore.NodeFault {
	event := &protos.HealthEvent{
		Id: unitObjectID + "-" + strconv.FormatInt(seq, 10), NodeName: "unit-node", Agent: "syslog-health-monitor",
		CheckName: "SysLogsXIDError", ComponentClass: "GPU", Version: 1, IsFatal: true, RecommendedAction: action,
		ErrorCode: []string{code},
	}

	if gpu != "" {
		event.EntitiesImpacted = []*protos.Entity{{EntityType: "GPU_UUID", EntityValue: gpu}}
	}

	return datastore.NodeFault{Order: datastore.OrderKey(seq), Event: event}
}

// unitReset returns a GPU reset fault, and unitReboot a reboot fault.
func unitReset(seq int64, code, gpu string) datastore.NodeFault {
	return unitFault(seq, protos.RecommendedAction_COMPONENT_RESET, code, gpu)
}

func unitReboot(seq int64, code string) datastore.NodeFault {
	return unitFault(seq, protos.RecommendedAction_RESTART_BM, code, "")
}

// unitGPUTarget returns the target of a reset record of a GPU.
func unitGPUTarget(gpu string) *datastore.Entity {
	return &datastore.Entity{EntityType: "GPU_UUID", EntityValue: gpu}
}

// unitView returns a view of the active session unitSession with the faults, the section of node-drainer and the
// records of fault-remediation.
func unitView(faults []datastore.NodeFault, drain *datastore.DrainStatus,
	records ...datastore.RemediationRecord) *datastore.NodeView {
	return &datastore.NodeView{
		Node: "unit-node", ID: unitObjectID, Latest: 40, Faults: faults,
		Quarantine:  &datastore.QuarantineStatus{Session: unitSession, State: datastore.QuarantineStateQuarantined},
		Drain:       drain,
		Remediation: &datastore.RemediationStatus{Session: unitSession, Remediations: records},
	}
}

// unitDrained returns a section of node-drainer of the session in which one Succeeded drain lists the faults.
func unitDrained(scope *datastore.Entity, faults ...datastore.NodeFault) *datastore.DrainStatus {
	rec := datastore.DrainRecord{Scope: scope, State: datastore.RecordStateSucceeded}
	for _, f := range faults {
		rec.Faults = append(rec.Faults, f.Order)
	}

	return &datastore.DrainStatus{Session: unitSession, Drains: []datastore.DrainRecord{rec}}
}

// unitHeld returns the annotation of fault-quarantine with the faults.
func unitHeld(faults ...datastore.NodeFault) *fqannotation.HealthEventsAnnotationMap {
	held := fqannotation.NewHealthEventsAnnotationMap()
	for _, f := range faults {
		held.AddOrUpdateEvent(f.Event)
	}

	return held
}

// unitBrokenRule reads a label that unitNode does not have, so its evaluation fails.
const unitBrokenRule = `node.metadata.labels["example.com/missing"] == "off"`

// unitNode returns the Node of the views, with the label that each Node of a cluster has.
func unitNode() *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "unit-node", Labels: map[string]string{
		"kubernetes.io/os": "linux",
	}}}
}

// unitReconciler returns a reconciler of the loop with the actions, the attempt cap and the annotation manager. Its
// NodeStore refuses every write, so a test that writes fails.
func unitReconciler(actions map[string]config.MaintenanceResource, maxAttempts int,
	annotations *MockNodeAnnotationManager) *FaultRemediationReconciler {
	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{
		RemediationClient: &MockK8sClient{
			annotationManagerOverride: annotations,
			configOverride:            &config.TomlConfig{RemediationActions: actions, MaxRemediationAttempts: maxAttempts},
		},
	}, false)
	r.nodeStore = datastore.UnsupportedNodeStore{}
	r.counted = map[string]map[string]bool{}

	return r
}

// unitGroupConfig returns the group config of a fault, as the loop computes it.
func unitGroupConfig(t *testing.T, f datastore.NodeFault) *common.EquivalenceGroupConfig {
	t.Helper()

	gc, err := common.GetGroupConfigForEvent(restartAndResetRemediationActions, f.Event)
	require.NoError(t, err)

	return gc
}

func TestCovers_Records_FollowTheThreeConditions(t *testing.T) {
	reset := datastore.RemediationRecord{
		Action: "COMPONENT_RESET", Target: unitGPUTarget(unitGPU1), Fault: 10, Started: 12,
		State: datastore.RecordStateSucceeded,
	}
	reboot := datastore.RemediationRecord{
		Action: "RESTART_BM", Fault: 20, Started: 25, State: datastore.RecordStateSucceeded,
	}
	gone := datastore.RemediationRecord{
		Action: "UNKNOWN_ACTION", Fault: 10, Started: 25, State: datastore.RecordStateSucceeded,
	}
	// A record keeps its target after its action loses impactedEntityScope, so only the target check stops it.
	unscoped := reboot
	unscoped.Target = unitGPUTarget(unitGPU1)

	withState := func(rec datastore.RemediationRecord, state datastore.RecordState) datastore.RemediationRecord {
		rec.State = state

		return rec
	}

	tests := []struct {
		name  string
		rec   datastore.RemediationRecord
		fault datastore.NodeFault
		want  bool
	}{
		{"own fault of a Failed record", withState(reset, datastore.RecordStateFailed), unitReset(10, "48", unitGPU1), true},
		{"fault of the target and the group at Started", reset, unitReset(12, "64", unitGPU1), true},
		{"fault of the target and the group above Started", reset, unitReset(13, "64", unitGPU1), false},
		{"fault of another GPU", reset, unitReset(11, "64", unitGPU2), false},
		{"reset fault and a reboot record, which supersedes the reset", reboot, unitReset(21, "48", unitGPU1), true},
		{"fault of another GPU and a superseding record with a target", unscoped, unitReset(21, "48", unitGPU2), false},
		{"reboot fault and a reset record", withState(reset, datastore.RecordStateRunning), unitReboot(11, "79"), false},
		{"another fault and a Failed record", withState(reset, datastore.RecordStateFailed), unitReset(11, "64", unitGPU1),
			false},
		{"fault of the group and a Pending record", withState(reset, datastore.RecordStatePending),
			unitReset(11, "64", unitGPU1), true},
		{"own fault of an action that left the configuration", gone, unitFault(10, protos.RecommendedAction_CUSTOM, "1", ""),
			true},
		{"another fault and an action that left the configuration", gone, unitReboot(11, "79"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gc, _ := common.GetGroupConfigForEvent(restartAndResetRemediationActions, tt.fault.Event)

			got := covers(tt.rec, recordGroup(restartAndResetRemediationActions, tt.rec), tt.fault, gc)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestBlocks_Records_PendingOrRunningOfTheGroupOrASupersedingGroup(t *testing.T) {
	resetGPU1 := unitGroupConfig(t, unitReset(30, "48", unitGPU1))
	reboot := unitGroupConfig(t, unitReboot(30, "79"))

	resetRecord := func(gpu string, state datastore.RecordState) datastore.RemediationRecord {
		return datastore.RemediationRecord{Action: "COMPONENT_RESET", Target: unitGPUTarget(gpu), State: state}
	}

	tests := []struct {
		name string
		rec  datastore.RemediationRecord
		gc   *common.EquivalenceGroupConfig
		want bool
	}{
		{"Pending record of the group", resetRecord(unitGPU1, datastore.RecordStatePending), resetGPU1, true},
		{"Running record of the group", resetRecord(unitGPU1, datastore.RecordStateRunning), resetGPU1, true},
		{"Succeeded record of the group", resetRecord(unitGPU1, datastore.RecordStateSucceeded), resetGPU1, false},
		{"Failed record of the group", resetRecord(unitGPU1, datastore.RecordStateFailed), resetGPU1, false},
		{"Running reboot and a reset", datastore.RemediationRecord{Action: "RESTART_BM",
			State: datastore.RecordStateRunning}, resetGPU1, true},
		{"Running reset and a reboot", resetRecord(unitGPU1, datastore.RecordStateRunning), reboot, false},
		{"Running reset of another GPU", resetRecord(unitGPU2, datastore.RecordStateRunning), resetGPU1, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, blocks(tt.rec, recordGroup(restartAndResetRemediationActions, tt.rec), tt.gc))
		})
	}
}

func TestDrainOf_Views_NeedASucceededRecordOfTheSession(t *testing.T) {
	fault := unitReset(10, "48", unitGPU1)
	scope := unitGPUTarget(unitGPU1)

	drain := func(state datastore.RecordState, dryRun bool) *datastore.DrainStatus {
		return &datastore.DrainStatus{Session: unitSession, Drains: []datastore.DrainRecord{
			{Scope: scope, State: state, Faults: []datastore.OrderKey{fault.Order}, DryRun: dryRun},
		}}
	}

	earlier := drain(datastore.RecordStateSucceeded, false)
	earlier.Session = unitSession - 1

	tests := []struct {
		name        string
		drain       *datastore.DrainStatus
		dryRun      bool
		wantDrained bool
		wantScope   *datastore.Entity
	}{
		{"Succeeded record of the session", drain(datastore.RecordStateSucceeded, false), false, true, scope},
		{"skipped", &datastore.DrainStatus{Session: unitSession, Skipped: []datastore.OrderKey{fault.Order}}, false,
			true, nil},
		{"Running record", drain(datastore.RecordStateRunning, false), false, false, nil},
		{"Failed record", drain(datastore.RecordStateFailed, false), false, false, nil},
		{"stopped", &datastore.DrainStatus{Session: unitSession, Stopped: []datastore.OrderKey{fault.Order}}, false,
			false, nil},
		{"Succeeded record of an earlier session", earlier, false, false, nil},
		{"dry-run record and a live module", drain(datastore.RecordStateSucceeded, true), false, false, nil},
		{"dry-run record and a module in dry run", drain(datastore.RecordStateSucceeded, true), true, true, scope},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, drained := drainOf(unitView([]datastore.NodeFault{fault}, tt.drain), fault.Order, tt.dryRun)
			require.Equal(t, tt.wantDrained, drained)

			if tt.wantScope == nil {
				assert.True(t, rec == nil || rec.Scope == nil, "a skipped or undrained fault has no drain scope")

				return
			}

			require.NotNil(t, rec)
			assert.Equal(t, tt.wantScope, rec.Scope)
		})
	}
}

func TestRemediationLabel_Outcomes_MapToDatabaseLabels(t *testing.T) {
	reset := unitReset(10, "48", unitGPU1)
	resetAgain := unitReset(11, "64", unitGPU1)
	unsupported := unitFault(12, protos.RecommendedAction_CONTACT_SUPPORT, "79", unitGPU1)
	resetWithoutGPU := unitReset(13, "48", "") // a scoped action without the entity of its scope

	record := func(state datastore.RecordState) datastore.RemediationRecord {
		return datastore.RemediationRecord{
			Action: "COMPONENT_RESET", Target: unitGPUTarget(unitGPU1), Fault: reset.Order, Started: 12, State: state,
		}
	}

	ownValues := []statemanager.NVSentinelStateLabelValue{
		statemanager.RemediatingLabelValue, statemanager.RemediationSucceededLabelValue,
		statemanager.RemediationFailedLabelValue, statemanager.RemediationStoppedLabelValue,
	}
	failedFrom := append([]statemanager.NVSentinelStateLabelValue{statemanager.DrainSucceededLabelValue}, ownValues...)
	stoppedFrom := []statemanager.NVSentinelStateLabelValue{
		statemanager.DrainSucceededLabelValue, statemanager.RemediationSucceededLabelValue,
		statemanager.RemediationFailedLabelValue, statemanager.RemediationStoppedLabelValue,
	}

	tests := []struct {
		name     string
		faults   []datastore.NodeFault
		records  []datastore.RemediationRecord
		stopped  []datastore.OrderKey // the faults that a stop rule set stopped
		spent    bool                 // the group reset-<GPU 1> used up its attempts
		want     statemanager.NVSentinelStateLabelValue
		wantFrom []statemanager.NVSentinelStateLabelValue
		// wantUnsupported and wantSkipped are the counts of an unsupported fault and of a spent group after two passes.
		wantUnsupported, wantSkipped float64
		unsupportedAction            string // the action label of the unsupported count; "" is CONTACT_SUPPORT
	}{
		{name: "unsupported action", faults: []datastore.NodeFault{unsupported},
			want: statemanager.RemediationFailedLabelValue, wantFrom: failedFrom, wantUnsupported: 1},
		{name: "group with no attempts left and no record", faults: []datastore.NodeFault{reset}, spent: true,
			want: statemanager.RemediationFailedLabelValue, wantFrom: failedFrom, wantSkipped: 1},
		{name: "covering Running record", faults: []datastore.NodeFault{reset},
			records: []datastore.RemediationRecord{record(datastore.RecordStateRunning)},
			want:    statemanager.RemediationSucceededLabelValue, wantFrom: ownValues},
		{name: "covering Succeeded record", faults: []datastore.NodeFault{reset, resetAgain},
			records: []datastore.RemediationRecord{record(datastore.RecordStateSucceeded)},
			want:    statemanager.RemediationSucceededLabelValue, wantFrom: ownValues},
		{name: "own Failed record", faults: []datastore.NodeFault{reset},
			records: []datastore.RemediationRecord{record(datastore.RecordStateFailed)},
			want:    statemanager.RemediationSucceededLabelValue, wantFrom: ownValues},
		{name: "own Failed record of a group with no attempts left", faults: []datastore.NodeFault{reset}, spent: true,
			records: []datastore.RemediationRecord{record(datastore.RecordStateFailed)},
			want:    statemanager.RemediationFailedLabelValue, wantFrom: failedFrom},
		{name: "covering Pending record", faults: []datastore.NodeFault{reset},
			records: []datastore.RemediationRecord{record(datastore.RecordStatePending)}},
		{name: "succeeded wins over a stop", faults: []datastore.NodeFault{reset, unsupported},
			records: []datastore.RemediationRecord{record(datastore.RecordStateRunning)},
			stopped: []datastore.OrderKey{unsupported.Order},
			want:    statemanager.RemediationSucceededLabelValue, wantFrom: ownValues},
		{name: "stopped fault alone", faults: []datastore.NodeFault{unsupported},
			stopped: []datastore.OrderKey{unsupported.Order},
			want:    statemanager.RemediationStoppedLabelValue, wantFrom: stoppedFrom},
		// As in database mode (ADR-064), remediation-stopped needs every active fault stopped.
		{name: "a fault waiting for its entity blocks a stop", faults: []datastore.NodeFault{unsupported, resetWithoutGPU},
			stopped: []datastore.OrderKey{unsupported.Order}},
		{name: "failed wins over succeeded", faults: []datastore.NodeFault{reset, unsupported},
			records: []datastore.RemediationRecord{record(datastore.RecordStateSucceeded)},
			want:    statemanager.RemediationFailedLabelValue, wantFrom: failedFrom, wantUnsupported: 1},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := "unit-label-" + strconv.Itoa(i)
			annotations := &MockNodeAnnotationManager{}
			maxAttempts := 0

			if tt.spent {
				maxAttempts = 2
				annotations.attemptCounts = map[string]int{"reset-" + unitGPU1: 2}
			}

			r := unitReconciler(restartAndResetRemediationActions, maxAttempts, annotations)
			v := unitView(tt.faults, unitDrained(nil, tt.faults...), tt.records...)
			v.Node, v.Remediation.Stopped = node, tt.stopped

			unsupported := func(action string) float64 {
				return getCounterVecValue(t, metrics.TotalUnsupportedRemediationActions, action, node)
			}
			total := func() float64 { return unsupported("CONTACT_SUPPORT") + unsupported("COMPONENT_RESET") }
			action := cmp.Or(tt.unsupportedAction, "CONTACT_SUPPORT")
			unsupportedBefore, totalBefore := unsupported(action), total()
			skippedBefore := getCounterVecValue(t, metrics.EventsProcessed, metrics.CRStatusSkipped, node)

			// Two passes: the label is the same in each, and an unsupported fault or a spent group counts once.
			for range 2 {
				state, _, err := annotations.GetRemediationState(t.Context(), node)
				require.NoError(t, err)

				p := &nodePass{name: node, v: v, node: &corev1.Node{}, held: unitHeld(tt.faults...), state: state}

				label, from, err := r.decideCandidates(t.Context(), p)
				require.NoError(t, err)
				assert.Equal(t, tt.want, label)
				assert.ElementsMatch(t, tt.wantFrom, from)
			}

			assert.Equal(t, tt.wantUnsupported, unsupported(action)-unsupportedBefore,
				"an unsupported fault counts once, with its action")
			assert.Equal(t, tt.wantUnsupported, total()-totalBefore, "no other action label counts")
			assert.Equal(t, tt.wantSkipped,
				getCounterVecValue(t, metrics.EventsProcessed, metrics.CRStatusSkipped, node)-skippedBefore,
				"a fault of a group with no attempts left counts once")
		})
	}
}

// A scoped fault without its entity waits, as in database mode (#2507): no record, no attempt, no failed label, and
// no pass error, so the other records of the node keep their own delay. Each pass counts it. An action with no
// configuration still fails.
func TestDecideCandidates_ScopedFaultWithoutItsEntity_WaitsWithoutFailing(t *testing.T) {
	tests := []struct {
		name          string
		fault         datastore.NodeFault
		action        string
		wantLabel     statemanager.NVSentinelStateLabelValue
		wantSelection float64 // the impacted_entity_selection_error count after two passes
		wantFailed    float64 // the unsupported count after two passes
	}{
		{name: "COMPONENT_RESET without a GPU_UUID entity", fault: unitReset(13, "48", ""),
			action: "COMPONENT_RESET", wantSelection: 2},
		{name: "action with no configuration", fault: unitFault(12, protos.RecommendedAction_CONTACT_SUPPORT, "79", unitGPU1),
			action: "CONTACT_SUPPORT", wantLabel: statemanager.RemediationFailedLabelValue, wantFailed: 1},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := "unit-no-entity-" + strconv.Itoa(i)
			annotations := &MockNodeAnnotationManager{}
			r := unitReconciler(restartAndResetRemediationActions, 2, annotations)
			v := unitView([]datastore.NodeFault{tt.fault}, unitDrained(nil, tt.fault))
			v.Node = node

			unsupportedBefore := getCounterVecValue(t, metrics.TotalUnsupportedRemediationActions, tt.action, node)
			selectionBefore := getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", node)

			for range 2 {
				state, _, err := annotations.GetRemediationState(t.Context(), node)
				require.NoError(t, err)

				p := &nodePass{name: node, v: v, node: &corev1.Node{}, held: unitHeld(tt.fault), state: state}

				// The NodeStore of unitReconciler refuses every write, so no error here means no record was written.
				label, _, err := r.decideCandidates(t.Context(), p)
				require.NoError(t, err)
				assert.Equal(t, tt.wantLabel, label)
				assert.Empty(t, p.errs, "no pass error")
				assert.Zero(t, p.requeue, "no requeue of its own")
			}

			assert.Empty(t, v.Remediation.Remediations, "no record")
			assert.Empty(t, annotations.attemptCounts, "no attempt")
			assert.Equal(t, tt.wantFailed,
				getCounterVecValue(t, metrics.TotalUnsupportedRemediationActions, tt.action, node)-unsupportedBefore)
			assert.Equal(t, tt.wantSelection,
				getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", node)-selectionBefore)
		})
	}
}

func TestQualifyingFault_Records_TakeTheOwnFaultOrWaitForASubstitute(t *testing.T) {
	own := unitReset(10, "48", unitGPU1)
	rewrite := unitReset(31, "48", unitGPU1) // the same key as own, written again
	other := unitReset(32, "95", unitGPU1)   // another fault of the GPU, with the action and group of own
	pendingReset := datastore.RemediationRecord{
		Action: "COMPONENT_RESET", Target: unitGPUTarget(unitGPU1), Fault: own.Order, Started: own.Order,
		State: datastore.RecordStatePending,
	}
	pendingReboot := datastore.RemediationRecord{
		Action: "RESTART_BM", Fault: 10, Started: 10, State: datastore.RecordStatePending,
	}
	rebootDone := datastore.RemediationRecord{
		Action: "RESTART_BM", Fault: 20, Started: 25, State: datastore.RecordStateSucceeded,
	}
	scope := unitGPUTarget(unitGPU1)

	tests := []struct {
		name     string
		faults   []datastore.NodeFault
		drain    *datastore.DrainStatus
		records  []datastore.RemediationRecord // the first record is the Pending record
		ruleSet  string                        // a stop rule set: a CEL expression on the event, or unitBrokenRule
		want     datastore.OrderKey            // 0 for no qualifying fault
		wantWait bool
	}{
		{name: "own fault drained", faults: []datastore.NodeFault{own}, drain: unitDrained(scope, own),
			records: []datastore.RemediationRecord{pendingReset}, want: own.Order},
		{name: "own fault cleared, and node-drainer drained its rewrite", faults: []datastore.NodeFault{rewrite},
			drain: unitDrained(scope, own, rewrite), records: []datastore.RemediationRecord{pendingReset},
			want: rewrite.Order},
		{name: "own fault cleared, and node-drainer did not decide its rewrite yet",
			faults: []datastore.NodeFault{rewrite}, drain: unitDrained(scope, own),
			records: []datastore.RemediationRecord{pendingReset}, wantWait: true},
		{name: "own fault cleared, and its rewrite is in a Running drain", faults: []datastore.NodeFault{rewrite},
			drain: &datastore.DrainStatus{Session: unitSession, Drains: []datastore.DrainRecord{
				{Scope: scope, State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{rewrite.Order}},
			}},
			records: []datastore.RemediationRecord{pendingReset}, wantWait: true},
		{name: "own fault cleared, and node-drainer stopped its rewrite", faults: []datastore.NodeFault{rewrite},
			drain:   &datastore.DrainStatus{Session: unitSession, Stopped: []datastore.OrderKey{rewrite.Order}},
			records: []datastore.RemediationRecord{pendingReset}},
		{name: "own fault cleared, and a drained fault of the group has another action",
			faults:  []datastore.NodeFault{unitFault(31, protos.RecommendedAction_RESTART_VM, "79", "")},
			drain:   unitDrained(nil, unitFault(31, protos.RecommendedAction_RESTART_VM, "79", "")),
			records: []datastore.RemediationRecord{pendingReboot}},
		{name: "own fault covered by a Succeeded reboot", faults: []datastore.NodeFault{own, unitReboot(20, "79")},
			drain:   unitDrained(nil, own, unitReboot(20, "79")),
			records: []datastore.RemediationRecord{pendingReset, rebootDone}},
		// Step 5 decides the stops after step 4, so a fault that takes the place of the record has no decision yet.
		{name: "own fault cleared, and a stop rule set matches the drained fault that can take its place",
			faults: []datastore.NodeFault{other}, drain: unitDrained(scope, own, other),
			records: []datastore.RemediationRecord{pendingReset}, ruleSet: `"95" in event.errorCode`},
		{name: "own fault cleared, and the stop rule sets cannot be evaluated for that fault",
			faults: []datastore.NodeFault{other}, drain: unitDrained(scope, own, other),
			records: []datastore.RemediationRecord{pendingReset}, ruleSet: unitBrokenRule, wantWait: true},
		{name: "own fault cleared, and the stop rule set does not match the fault that takes its place",
			faults: []datastore.NodeFault{other},
			drain:  unitDrained(scope, own, other), records: []datastore.RemediationRecord{pendingReset},
			ruleSet: `"79" in event.errorCode`, want: other.Order},
		{name: "own fault drained, and a stop rule set matches it", faults: []datastore.NodeFault{own},
			drain: unitDrained(scope, own), records: []datastore.RemediationRecord{pendingReset},
			ruleSet: `"48" in event.errorCode`, want: own.Order},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := unitReconciler(restartAndResetRemediationActions, 0, &MockNodeAnnotationManager{})
			if tt.ruleSet != "" {
				kind := ruleset.KindHealthEvent
				if tt.ruleSet == unitBrokenRule {
					kind = ruleset.KindNode
				}

				rs, err := ruleset.Compile([]config.RemediationRuleSet{stopRuleSet("stop", kind, tt.ruleSet)})
				require.NoError(t, err)

				r.Config.RuleSets = rs
			}

			v := unitView(tt.faults, tt.drain, tt.records...)
			next := copySection(v.Remediation)

			// fault-quarantine holds each key with the first event that it recorded, here the own fault.
			p := &nodePass{name: "unit-node", v: v, node: unitNode(),
				held: unitHeld(append([]datastore.NodeFault{own}, tt.faults...)...)}

			q, gc, wait := r.qualifyingFault(p, &next.Remediations[0], next)
			assert.Equal(t, tt.wantWait, wait)

			if tt.want == 0 {
				assert.Nil(t, gc, "no fault qualifies")

				return
			}

			require.NotNil(t, gc)
			assert.Equal(t, tt.want, q.Order)
			assert.Equal(t, recordGroup(restartAndResetRemediationActions, next.Remediations[0]),
				gc.EffectiveEquivalenceGroup)
		})
	}
}

func TestSetLabel_ReadLabels_MoveOnlyFromTheSourceValues(t *testing.T) {
	failed, succeeded := statemanager.RemediationFailedLabelValue, statemanager.RemediationSucceededLabelValue

	tests := []struct {
		name    string
		read    statemanager.NVSentinelStateLabelValue // the label of the Node that the pass read
		written bool                                   // a step of the pass wrote the label
		failed  bool                                   // the outcomes of the candidates
		success bool
		writeOK bool // the write of the label changes the Node
		// unexpected makes the write change the Node and then return the error of an unexpected transition, as the
		// state manager does. The label is then in place, so the pass must not back off.
		unexpected bool
		want       bool // the pass writes the label
		wantErr    bool
	}{
		{name: "label already correct", read: failed, failed: true},
		{name: "label of another module", read: statemanager.DrainingLabelValue, failed: true},
		{name: "outcome of fault-remediation", read: succeeded, failed: true, writeOK: true, want: true},
		{name: "drain-succeeded to remediation-failed", read: statemanager.DrainSucceededLabelValue, failed: true,
			writeOK: true, want: true},
		{name: "drain-succeeded to remediation-succeeded", read: statemanager.DrainSucceededLabelValue,
			success: true},
		{name: "label that a step of the pass wrote", read: failed, written: true, failed: true, writeOK: true,
			want: true},
		{name: "no outcome", read: succeeded},
		{name: "write that fails", read: succeeded, failed: true, want: true, wantErr: true},
		{name: "write that lands with an unexpected transition", read: succeeded, failed: true, unexpected: true,
			want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			label, from := remediationLabel(tt.failed, tt.success, false)

			var gotFrom []statemanager.NVSentinelStateLabelValue

			wrote := false
			r := unitReconciler(restartAndResetRemediationActions, 0, &MockNodeAnnotationManager{})
			r.Config.StateManager = &statemanager.MockStateManager{
				UpdateNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, _ string,
					value statemanager.NVSentinelStateLabelValue,
					expected ...statemanager.NVSentinelStateLabelValue) (bool, error) {
					wrote, gotFrom = true, expected
					require.Equal(t, label, value)

					if tt.unexpected {
						return true, errors.New("unexpected state transition, injected by the test")
					}

					if !tt.writeOK {
						return false, errors.New("injected by the test")
					}

					return true, nil
				},
			}

			node := &corev1.Node{}
			node.Labels = map[string]string{statemanager.NVSentinelStateLabelKey: string(tt.read)}
			p := &nodePass{name: "unit-set-label", node: node, labelWritten: tt.written}

			err := r.setLabel(t.Context(), p, label, from)
			assert.Equal(t, tt.wantErr, err != nil, "error: %v", err)
			require.Equal(t, tt.want, wrote)

			if tt.want {
				assert.Equal(t, from, gotFrom, "the write moves only from the source values of the label")
			}
		})
	}
}

// closingStore is a NodeStore whose watch sends no node and closes when the test closes nodes. Its other methods are
// not supported.
type closingStore struct {
	datastore.UnsupportedNodeStore

	nodes chan string
}

func (s closingStore) Watch(context.Context) (<-chan string, error) { return s.nodes, nil }

// The manager runs the loop of WatchNodeStore on a context of its own. When the process stops, the context of the
// watch ends first, so the watch can close while the context of the loop is live. That is a stop, so the loop returns
// no error. A watch that closes while its context is live is a failure, so the process exits.
func TestNodeStoreRemediation_WatchCloses_FailsOnlyWhileTheWatchContextIsLive(t *testing.T) {
	tests := []struct {
		name    string
		stop    bool // the context of the watch ends before the watch closes
		wantErr bool
	}{
		{name: "the process stops", stop: true},
		{name: "the watch fails while the process runs", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watchCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			store := closingStore{nodes: make(chan string)}

			run, err := (&FaultRemediationReconciler{}).WatchNodeStore(watchCtx, store, prometheus.NewRegistry())
			require.NoError(t, err)

			done := make(chan error, 1)

			go func() { done <- run(t.Context()) }() // the context of the manager stays live

			if tt.stop {
				cancel()
			}

			close(store.nodes)

			select {
			case err := <-done:
				assert.Equal(t, tt.wantErr, err != nil, "the loop returned %v", err)
			case <-time.After(scenarioTimeout):
				t.Fatal("the loop did not return after its watch closed")
			}
		})
	}
}
