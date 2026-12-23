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

// The tables below test the pure rules of the loop of Kubernetes mode (ADR-067). The envtest scenarios of package
// reconciler_test run the whole loop against an API server.

import (
	"cmp"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// unitRecord returns a drain record with a scope and a state.
func unitRecord(scope *datastore.Entity, state datastore.RecordState) datastore.DrainRecord {
	return datastore.DrainRecord{Scope: scope, State: state}
}

// unitGPU returns the scope of the GPU with the UUID uuid, as a new value each time.
func unitGPU(uuid string) *datastore.Entity {
	return &datastore.Entity{EntityType: "GPU_UUID", EntityValue: uuid}
}

// A pass of Kubernetes mode records its error on the span unless each error that it joins is a wait.
func TestOnlyWaits(t *testing.T) {
	failure := errors.New("failed to read the custom drain")

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "custom drain runs", err: waitForCustomDrain("drain-node-1"), want: true},
		{name: "timeout eviction stopped at its cancel check", err: errStoppedAtCancelCheck, want: true},
		{name: "two waits", err: errors.Join(waitForCustomDrain("drain-node-1"), errStoppedAtCancelCheck), want: true},
		{name: "failure", err: failure},
		{name: "wait and failure", err: errors.Join(waitForCustomDrain("drain-node-1"), failure)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, onlyWaits(tt.err))
		})
	}
}

// A fault joins the drain record of its scope, else a drain of the whole node (ADR-067, "Drain decision"). So a
// rewritten fault never starts a second drain. node-drainer never joins a Failed record or a record of the other mode.
// A forced fault does not join a Running drain of the whole node, so its force does not reach the pods of other scopes.
func TestJoinTarget_Records_PreferTheScopeThenTheWholeNode(t *testing.T) {
	running, succeeded, failed := datastore.RecordStateRunning, datastore.RecordStateSucceeded,
		datastore.RecordStateFailed

	dryRunRecord := unitRecord(unitGPU("GPU-0"), running)
	dryRunRecord.DryRun = true

	tests := []struct {
		name   string
		drains []datastore.DrainRecord
		scope  *datastore.Entity // the scope of the fault
		forced bool              // the fault sets drainOverrides.force
		method string            // the method of the session; "" is BuiltIn
		dryRun bool              // the mode of node-drainer
		want   int
	}{
		{name: "a Running record of the scope", drains: []datastore.DrainRecord{unitRecord(unitGPU("GPU-0"), running)},
			scope: unitGPU("GPU-0"), want: 0},
		{name: "a Succeeded record of the scope with no open fault",
			drains: []datastore.DrainRecord{unitRecord(unitGPU("GPU-0"), succeeded)}, scope: unitGPU("GPU-0"), want: 0},
		{name: "a whole-node record for a scoped fault", drains: []datastore.DrainRecord{unitRecord(nil, running)},
			scope: unitGPU("GPU-0"), want: 0},
		{name: "the record of the scope before an earlier whole-node record",
			drains: []datastore.DrainRecord{unitRecord(nil, running), unitRecord(unitGPU("GPU-0"), running)},
			scope:  unitGPU("GPU-0"), want: 1},
		{name: "the whole-node record after a record of another scope",
			drains: []datastore.DrainRecord{unitRecord(unitGPU("GPU-1"), running), unitRecord(nil, succeeded)},
			scope:  unitGPU("GPU-0"), want: 1},
		{name: "a whole-node fault and a scoped record",
			drains: []datastore.DrainRecord{unitRecord(unitGPU("GPU-0"), running)}, want: -1},
		{name: "a Failed record of the scope", drains: []datastore.DrainRecord{unitRecord(unitGPU("GPU-0"), failed)},
			scope: unitGPU("GPU-0"), want: -1},
		{name: "a dry-run record and a live node-drainer", drains: []datastore.DrainRecord{dryRunRecord},
			scope: unitGPU("GPU-0"), want: -1},
		{name: "a live record and a node-drainer in dry run",
			drains: []datastore.DrainRecord{unitRecord(unitGPU("GPU-0"), running)}, scope: unitGPU("GPU-0"),
			dryRun: true, want: -1},
		{name: "a forced scoped fault and a Running whole-node record",
			drains: []datastore.DrainRecord{unitRecord(nil, running)}, scope: unitGPU("GPU-0"), forced: true, want: -1},
		{name: "a forced scoped fault and a Succeeded whole-node record",
			drains: []datastore.DrainRecord{unitRecord(nil, succeeded)}, scope: unitGPU("GPU-0"), forced: true, want: 0},
		{name: "a forced scoped fault and a Running record of its scope",
			drains: []datastore.DrainRecord{unitRecord(nil, running), unitRecord(unitGPU("GPU-0"), running)},
			scope:  unitGPU("GPU-0"), forced: true, want: 1},
		{name: "a forced whole-node fault and a Running whole-node record",
			drains: []datastore.DrainRecord{unitRecord(nil, running)}, forced: true, want: 0},
		{name: "a forced scoped fault of a custom session and a Running whole-node record",
			drains: []datastore.DrainRecord{unitRecord(nil, running)}, scope: unitGPU("GPU-0"), forced: true,
			method: model.DrainMethodCustom, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fault := datastore.NodeFault{Event: &protos.HealthEvent{}}
			if tt.forced {
				fault.Event.DrainOverrides = &protos.BehaviourOverrides{Force: true}
			}

			section := &datastore.DrainStatus{Method: cmp.Or(tt.method, model.DrainMethodBuiltIn), Drains: tt.drains}
			require.Equal(t, tt.want, joinTarget(section, fault, tt.scope, tt.dryRun))
		})
	}
}

// A fault that forces its scope forces the record that it starts or joins. recordEvent then forces each later step of
// that record, also after the fault cleared, as database mode keeps the event of a drain. A fault of a custom session
// forces nothing, because the custom drain reads no force.
func TestJoinOrStart_Faults_ForceTheirRecord(t *testing.T) {
	forcedRecord := unitRecord(unitGPU("GPU-0"), datastore.RecordStateRunning)
	forcedRecord.Force = true

	tests := []struct {
		name   string
		drains []datastore.DrainRecord
		forced bool   // the fault sets drainOverrides.force
		method string // the method of the session; "" is BuiltIn
		want   bool   // the record of the fault is forced
	}{
		{name: "a forced fault starts a record", forced: true, want: true},
		{name: "a fault starts a record"},
		{name: "a forced fault joins a record", forced: true, want: true,
			drains: []datastore.DrainRecord{unitRecord(unitGPU("GPU-0"), datastore.RecordStateRunning)}},
		{name: "a fault joins a forced record", drains: []datastore.DrainRecord{forcedRecord}, want: true},
		{name: "a forced fault of a custom session", forced: true, method: model.DrainMethodCustom},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fault := datastore.NodeFault{Order: 7, Event: &protos.HealthEvent{}}
			if tt.forced {
				fault.Event.DrainOverrides = &protos.BehaviourOverrides{Force: true}
			}

			method := cmp.Or(tt.method, model.DrainMethodBuiltIn)
			next := &datastore.DrainStatus{Method: method, Drains: slices.Clone(tt.drains)}
			v := &datastore.NodeView{Node: "node-1"}
			decision := &protos.DrainDecision{Method: method, Scope: protoEntity(unitGPU("GPU-0"))}

			joinOrStart(next, v, fault, decision, time.Now(), false)

			i := slices.IndexFunc(next.Drains, func(rec datastore.DrainRecord) bool {
				return slices.Contains(rec.Faults, fault.Order)
			})
			require.GreaterOrEqual(t, i, 0, "the fault must start or join a record")
			require.Equal(t, tt.want, next.Drains[i].Force, "the force of the record")
			require.Equal(t, tt.want, recordEvent(v, next.Drains[i]).GetDrainOverrides().GetForce(),
				"the force of the next step of the record")
		})
	}
}

// A fault is decided when the section skips it, stops it or lists it in a record that counts for the mode of
// node-drainer. A dry-run record counts only for a node-drainer in dry run, so a live node-drainer drains the fault
// again (ADR-067, "Dry run").
func TestDecided_Records_CountByMode(t *testing.T) {
	section := datastore.DrainStatus{
		Skipped: []datastore.OrderKey{1},
		Stopped: []datastore.OrderKey{2},
		Drains: []datastore.DrainRecord{
			{State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{3}},
			{State: datastore.RecordStateFailed, Faults: []datastore.OrderKey{4}},
			{State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{5}, DryRun: true},
		},
	}

	tests := []struct {
		name   string
		order  datastore.OrderKey
		dryRun bool
		want   bool
	}{
		{name: "skipped", order: 1, want: true},
		{name: "stopped", order: 2, want: true},
		{name: "a live record and a live node-drainer", order: 3, want: true},
		{name: "a live record and a node-drainer in dry run", order: 3, dryRun: true, want: true},
		{name: "a Failed record", order: 4, want: true},
		{name: "a dry-run record and a live node-drainer", order: 5, want: false},
		{name: "a dry-run record and a node-drainer in dry run", order: 5, dryRun: true, want: true},
		{name: "in no list", order: 6, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, decided(section, tt.order, tt.dryRun))
		})
	}
}

// An ended record gets its state and end time. A Failed record also raises the report-again request to the Latest of
// the view (ADR-067, "Drain result"). So node-drainer decides again at the next report of its faults.
func TestEndRecords_Ends_SetStateTimeAndReportAgain(t *testing.T) {
	now := time.Date(2026, 9, 16, 12, 47, 30, 118529000, time.UTC)
	started := now.Add(-time.Minute)

	section := func() datastore.DrainStatus {
		return datastore.DrainStatus{
			Session: 8, ReportAgainUpTo: 3,
			Drains: []datastore.DrainRecord{
				{State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{5}, StartedAt: started},
				{Scope: unitGPU("GPU-0"), State: datastore.RecordStateRunning, StartedAt: started},
				{State: datastore.RecordStateSucceeded, StartedAt: started, FinishedAt: started.Add(time.Second)},
			},
		}
	}

	tests := []struct {
		name            string
		ended           map[int]datastore.RecordState
		wantReportAgain datastore.OrderKey
	}{
		{name: "Succeeded keeps the report-again request",
			ended: map[int]datastore.RecordState{0: datastore.RecordStateSucceeded}, wantReportAgain: 3},
		{name: "Failed raises the report-again request to Latest",
			ended: map[int]datastore.RecordState{1: datastore.RecordStateFailed}, wantReportAgain: 9},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := section()
			endRecords(&next, tt.ended, now, 9)

			want := section()
			want.ReportAgainUpTo = tt.wantReportAgain

			for i, state := range tt.ended {
				want.Drains[i].State, want.Drains[i].FinishedAt = state, now
			}

			require.Equal(t, want, next, "only the ended records change")
		})
	}
}

// unitNode returns a cached Node with a UID, a resourceVersion, labels and annotations.
func unitNode(uid, resourceVersion string, labels, annotations map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "node-1", UID: types.UID(uid), ResourceVersion: resourceVersion, Labels: labels, Annotations: annotations,
	}}
}

// The Node trigger queues a pass when the quarantine annotation of fault-quarantine gets a new list of faults. A join
// of fault-quarantine writes only the Node. The trigger also queues a pass when someone creates the Node again with
// the same name (ADR-067, "How the consumers reconcile a node"). A removal of the annotation queues nothing, because
// the record of Released or Cancelled queues the pass that ends the session. Other Node changes, such as heartbeats,
// queue nothing.
func TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults(t *testing.T) {
	key := common.QuarantineHealthEventAnnotationKey

	tests := []struct {
		name     string
		old, cur *corev1.Node
		want     bool
	}{
		{name: "a heartbeat", old: unitNode("uid-1", "1", nil, map[string]string{key: "a"}),
			cur: unitNode("uid-1", "2", nil, map[string]string{key: "a"}), want: false},
		{name: "the annotation is added", old: unitNode("uid-1", "1", nil, nil),
			cur: unitNode("uid-1", "2", nil, map[string]string{key: "a"}), want: true},
		{name: "the annotation changes", old: unitNode("uid-1", "1", nil, map[string]string{key: "a"}),
			cur: unitNode("uid-1", "2", nil, map[string]string{key: "b"}), want: true},
		{name: "the annotation is removed", old: unitNode("uid-1", "1", nil, map[string]string{key: "a"}),
			cur: unitNode("uid-1", "2", nil, nil), want: false},
		{name: "the annotation becomes an empty list", old: unitNode("uid-1", "1", nil, map[string]string{key: "a"}),
			cur: unitNode("uid-1", "2", nil, map[string]string{key: "[]"}), want: false},
		{name: "another annotation changes", old: unitNode("uid-1", "1", nil, map[string]string{"other": "a"}),
			cur: unitNode("uid-1", "2", nil, map[string]string{"other": "b"}), want: false},
		{name: "a label changes", old: unitNode("uid-1", "1", map[string]string{"drain": "a"}, nil),
			cur: unitNode("uid-1", "2", map[string]string{"drain": "b"}, nil), want: false},
		{name: "the Node is created again", old: unitNode("uid-1", "1", nil, map[string]string{key: "a"}),
			cur: unitNode("uid-2", "2", nil, map[string]string{key: "a"}), want: true},
		{name: "the Node is created again with no annotation", old: unitNode("uid-1", "1", nil,
			map[string]string{key: "a"}), cur: unitNode("uid-2", "2", nil, nil), want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, nodeChangeQueuesPass(tt.old, tt.cur))
		})
	}
}

// A node whose pass leaves a drain of node-drainer that runs waits in the second lane (ADR-067, "The queue"). A
// Succeeded record, a record of the other mode or of another session, and an idle custom record leave the node in the
// first lane. A custom record is not idle while its custom drain runs or while the pass cannot read its faults.
func TestUpdateLane_Records_PutADrainThatRunsInTheSecondLane(t *testing.T) {
	const node = "node-1"

	running := unitRecord(nil, datastore.RecordStateRunning)
	custom := datastore.DrainRecord{State: datastore.RecordStateRunning, Request: "drain-node-1-uid-1"}

	tests := []struct {
		name        string
		rec         datastore.DrainRecord
		session     int64       // the session of the section; the session of fault-quarantine is 2
		read        *customRead // the read of the custom drain of the record in step 3, nil for a built-in record
		heldUnknown bool
		want        bool // the node waits in the second lane
	}{
		{name: "an own-mode Running record of the session", rec: running, session: 2, want: true},
		{name: "a Succeeded record", rec: unitRecord(nil, datastore.RecordStateSucceeded), session: 2},
		{name: "a Running record of the other mode",
			rec: datastore.DrainRecord{State: datastore.RecordStateRunning, DryRun: true}, session: 2},
		{name: "a Running record of another session", rec: running, session: 1},
		{name: "an idle custom record", rec: custom, session: 2, read: &customRead{}},
		{name: "a custom record whose custom drain runs", rec: custom, session: 2, read: &customRead{found: true},
			want: true},
		{name: "a custom record whose read failed", rec: custom, session: 2,
			read: &customRead{err: errors.New("read failed")}, want: true},
		{name: "a custom record of a pass that cannot read the held faults", rec: custom, session: 2,
			read: &customRead{}, heldUnknown: true, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &pass{v: &datastore.NodeView{Node: node, Quarantine: &datastore.QuarantineStatus{Session: 2},
				Drain: &datastore.DrainStatus{Session: tt.session, Drains: []datastore.DrainRecord{tt.rec}}},
				heldUnknown: tt.heldUnknown}
			if tt.read != nil {
				p.customDrains = map[string]customRead{tt.rec.Request: *tt.read}
			}

			r := &Reconciler{}
			if !tt.want {
				r.draining.Store(node, struct{}{}) // the node starts in the other lane
			}

			r.updateLane(p)
			require.Equal(t, tt.want, !r.notDraining(node))
		})
	}
}

// A quarantine annotation that does not parse holds no fault, and the pass cannot know the held faults. So no custom
// record of the pass is idle, and a custom record that waits keeps the draining label (ADR-067, "How faults clear").
func TestParseHeld_AnnotationDoesNotParse_HoldsNothingAndMarksTheFaultsUnknown(t *testing.T) {
	node := unitNode("uid-1", "1", nil, map[string]string{common.QuarantineHealthEventAnnotationKey: "{"})
	p := &pass{}

	require.Nil(t, parseHeld(p, node), "an annotation that does not parse holds no fault")
	require.True(t, p.heldUnknown, "the held faults of the pass are unknown")
	require.Len(t, p.errs, 1, "the pass keeps the error, so the node backs off")
}
