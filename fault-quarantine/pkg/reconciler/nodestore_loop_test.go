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
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/evaluator"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodecache"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// The unit tables of the Kubernetes-mode pass (nodestore_loop.go). The tests that call reconcile or Start use the
// package envtest. The other tests need no API server.

const (
	// unitObjectUID is the UID of the NodeHealth object of the tables. It has dashes, as each UID of the API server.
	unitObjectUID = "0d4b6c3e-2a91-4f7e-b8d5-6c1f0e9a2b47"
	// unitOtherUID is the UID of another NodeHealth object, for example of a node that someone deleted and created.
	unitOtherUID = "7a1e9c2b-3d4f-4a5b-9c6d-1e2f3a4b5c6d"
	// unitDatabaseID is an event ID of database mode, a MongoDB ObjectID.
	unitDatabaseID = "507f1f77bcf86cd799439011"
	unitNodeUID    = "node-uid-1"
	unitNodeName   = "unit-node"
)

// unitEvent returns an XID 48 fault on GPU 0, and on the GPU with gpuUUID when it is not empty.
func unitEvent(id string, action protos.RecommendedAction, gpuUUID string) *protos.HealthEvent {
	entities := []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}
	if gpuUUID != "" {
		entities = append(entities, &protos.Entity{EntityType: "GPU_UUID", EntityValue: gpuUUID})
	}

	return &protos.HealthEvent{
		Id: id, NodeName: unitNodeName, Agent: "syslog-health-monitor", ComponentClass: "GPU",
		CheckName: "SysLogsXIDError", ErrorCode: []string{"48"}, IsFatal: true, RecommendedAction: action,
		EntitiesImpacted: entities,
	}
}

// unitGPUEvent returns a fault on one GPU, with the ID of an event of the object of the tables.
func unitGPUEvent(seq datastore.OrderKey, gpu string) *protos.HealthEvent {
	event := unitEvent(unitID(unitObjectUID, seq), protos.RecommendedAction_RESTART_VM, "")
	event.EntitiesImpacted[0].EntityValue = gpu

	return event
}

// unitID returns an event ID of Kubernetes mode: the UID of the object, a dash and the seq.
func unitID(uid string, seq datastore.OrderKey) string {
	return fmt.Sprintf("%s-%d", uid, seq)
}

// unitFault returns an open fault of the view, as View builds it from the object.
func unitFault(seq datastore.OrderKey, event *protos.HealthEvent) datastore.NodeFault {
	event.Id = unitID(unitObjectUID, seq)

	return datastore.NodeFault{Order: seq, Event: event}
}

// unitHeld returns the parsed quarantine annotation that holds each event.
func unitHeld(events ...*protos.HealthEvent) *healthEventsAnnotation.HealthEventsAnnotationMap {
	held := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	for _, event := range events {
		held.AddOrUpdateEvent(event)
	}

	return held
}

// unitView returns a view of the object of the tables, owned by the Node of the tables.
func unitView(
	latest datastore.OrderKey, quarantine *datastore.QuarantineStatus, faults ...datastore.NodeFault,
) *datastore.NodeView {
	return &datastore.NodeView{
		Node: unitNodeName, NodeUID: unitNodeUID, ID: unitObjectUID, Version: "100", Latest: latest,
		Faults: faults, Quarantine: quarantine,
	}
}

// unitSession returns the section of fault-quarantine.
func unitSession(state datastore.QuarantineState, reportAgainUpTo datastore.OrderKey) *datastore.QuarantineStatus {
	return &datastore.QuarantineStatus{Session: 2, State: state, ReportAgainUpTo: reportAgainUpTo}
}

// unitNode returns the Node of the tables as fault-quarantine quarantines it: cordoned, with the cordon annotation
// and the quarantine annotation of events. change edits it for one row.
func unitNode(t *testing.T, events []*protos.HealthEvent, change func(*corev1.Node)) *corev1.Node {
	t.Helper()

	annotation, err := json.Marshal(unitHeld(events...))
	require.NoError(t, err)

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: unitNodeName,
			UID:  unitNodeUID,
			Annotations: map[string]string{
				common.QuarantineHealthEventAnnotationKey:           string(annotation),
				common.QuarantineHealthEventIsCordonedAnnotationKey: common.QuarantineHealthEventIsCordonedAnnotationValueTrue,
			},
		},
		Spec: corev1.NodeSpec{Unschedulable: true},
	}

	if change != nil {
		change(node)
	}

	return node
}

// unitNodeStore is a NodeStore whose View returns view and err. RecordQuarantine and RecordRelease run during, when it
// is not nil, and succeed. Its other methods are not supported.
type unitNodeStore struct {
	datastore.UnsupportedNodeStore

	view   *datastore.NodeView
	err    error
	during func()
}

func (s unitNodeStore) View(context.Context, string) (*datastore.NodeView, error) {
	return s.view, s.err
}

func (s unitNodeStore) Recheck(context.Context, *datastore.NodeView) error { return nil }

func (s unitNodeStore) RecordQuarantine(context.Context, *datastore.NodeView, datastore.Quarantine) error {
	return s.write()
}

func (s unitNodeStore) RecordRelease(context.Context, *datastore.NodeView, datastore.Release) error {
	return s.write()
}

func (s unitNodeStore) write() error {
	if s.during != nil {
		s.during()
	}

	return nil
}

// unitRule is a rule set that matches each event when match is true. Each evaluation first runs during, when it is
// not nil.
type unitRule struct {
	match  bool
	during func()
}

func (u unitRule) Evaluate(context.Context, *protos.HealthEvent) (common.RuleEvaluationResult, error) {
	if u.during != nil {
		u.during()
	}

	if u.match {
		return common.RuleEvaluationSuccess, nil
	}

	return common.RuleEvaluationFailed, nil
}

func (unitRule) GetName() string { return "unit-rule" }

// unitCreateNode creates node in the package envtest and deletes it when the test ends. It returns the Node that the
// API server stored, with its UID.
func unitCreateNode(t *testing.T, node *corev1.Node) *corev1.Node {
	t.Helper()

	node = node.DeepCopy()
	node.UID = "" // the API server sets the UID

	created, err := e2eTestClient.CoreV1().Nodes().Create(t.Context(), node, metav1.CreateOptions{})
	require.NoError(t, err)
	scenarioDeleteAtEnd(t, node.Name)

	return created
}

// unitReconciler returns a Reconciler for direct calls of reconcile, with no rule and with the circuit breaker off.
// Its Node informer does not run, so its cache holds only cached, as the test set it. A pass reads the live Node from
// the package envtest.
func unitReconciler(t *testing.T, cached ...*corev1.Node) *Reconciler {
	t.Helper()

	ni, err := informer.NewNodeInformer(e2eTestClient, 0, informer.GPUNodeLabel, informer.GPUNodeLabelValue,
		nodecache.Keys{})
	require.NoError(t, err)

	for _, node := range cached {
		require.NoError(t, ni.GetInformer().GetIndexer().Add(node))
	}

	return &Reconciler{k8sClient: &informer.FaultQuarantineClient{Clientset: e2eTestClient, NodeInformer: ni}}
}

func TestNewPlan_NodesAndViews_ChooseTheFirstStep1Rule(t *testing.T) {
	own := unitGPUEvent(5, "0")
	newerOwn := unitGPUEvent(6, "1")
	olderOwn := unitGPUEvent(3, "2")
	otherObject := unitEvent(unitID(unitOtherUID, 9), protos.RecommendedAction_RESTART_VM, "")
	database := unitEvent(unitDatabaseID, protos.RecommendedAction_RESTART_VM, "")
	// heldByDatabase is an open fault of the object with the key and the action of the entry of database mode.
	heldByDatabase := unitFault(7, unitEvent("", protos.RecommendedAction_RESTART_VM, ""))

	missingTaint := appliedTaintsAnnotation(t, config.Taint{Key: sessionEndTaintKey, Value: "true", Effect: "NoSchedule"})
	untaint := func(node *corev1.Node) {
		node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] = missingTaint
	}
	dryRunRecord := func(node *corev1.Node) {
		uncordonTestNode(node) // dry run writes the cordon annotation, but no cordon
		node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey] = common.QuarantineHealthEventDryRunAnnotationValue
	}
	noAnnotation := func(node *corev1.Node) {
		delete(node.Annotations, common.QuarantineHealthEventAnnotationKey)
	}
	uncordoned := informer.ManualChange{Uncordoned: true}

	tests := []struct {
		name   string
		events []*protos.HealthEvent // the entries of the quarantine annotation
		change func(*corev1.Node)
		view   *datastore.NodeView
		dryRun bool                  // fault-quarantine runs in dry run
		seen   informer.ManualChange // what the informer callbacks saw before the pass
		want   step1Decision
	}{
		{
			name:   "a holding session and its annotation agree",
			events: []*protos.HealthEvent{own},
			view:   unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0)),
			want:   step1Decision{},
		},
		{
			name:   "an uncordon records the cancel",
			events: []*protos.HealthEvent{own},
			change: uncordonTestNode,
			view:   unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0)),
			want:   step1Decision{rule: ruleCancel, record: true, change: uncordoned},
		},
		{
			name:   "an untaint records the cancel",
			events: []*protos.HealthEvent{own},
			change: untaint,
			view:   unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0)),
			want:   step1Decision{rule: ruleCancel, record: true, change: informer.ManualChange{Untainted: true}},
		},
		{
			name:   "an uncordon that the operator undid before the pass still records the cancel",
			events: []*protos.HealthEvent{own},
			view:   unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0)),
			seen:   uncordoned,
			want:   step1Decision{rule: ruleCancel, record: true, change: uncordoned},
		},
		{
			name:   "dry run turned off records the cancel of the dry-run session",
			events: []*protos.HealthEvent{own},
			change: dryRunRecord,
			view:   unitView(9, unitSession(datastore.QuarantineStateWouldQuarantine, 0)),
			want:   step1Decision{rule: ruleCancel, record: true, change: informer.ManualChange{DryRun: true}},
		},
		{
			name:   "dry run keeps the dry-run session",
			events: []*protos.HealthEvent{own},
			change: dryRunRecord,
			view:   unitView(9, unitSession(datastore.QuarantineStateWouldQuarantine, 0)),
			dryRun: true,
			want:   step1Decision{},
		},
		{
			name:   "dry run records the start of a dry-run annotation with no session",
			events: []*protos.HealthEvent{own},
			change: dryRunRecord,
			view:   unitView(9, nil),
			dryRun: true,
			want:   step1Decision{rule: ruleRecordStart, dryRun: true},
		},
		{
			name:   "an entry of the object with no section records the start",
			events: []*protos.HealthEvent{own},
			view:   unitView(9, nil),
			want:   step1Decision{rule: ruleRecordStart},
		},
		{
			name:   "an entry of the object after a released session records the start",
			events: []*protos.HealthEvent{own},
			view:   unitView(9, unitSession(datastore.QuarantineStateReleased, 0)),
			want:   step1Decision{rule: ruleRecordStart},
		},
		{
			name:   "an entry of another object records nothing",
			events: []*protos.HealthEvent{otherObject},
			view:   unitView(9, nil),
			want:   step1Decision{},
		},
		{
			name:   "an entry of database mode records nothing",
			events: []*protos.HealthEvent{database},
			view:   unitView(9, nil),
			want:   step1Decision{},
		},
		{
			name:   "an uncordon of an annotation of database mode that holds no open fault only cleans",
			events: []*protos.HealthEvent{database},
			change: uncordonTestNode,
			view:   unitView(9, nil),
			want:   step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			// With no record, the next pass finds the open fault as a candidate and quarantines the node again.
			name:   "an uncordon of an annotation of database mode that holds an open fault records the cancel",
			events: []*protos.HealthEvent{database},
			change: uncordonTestNode,
			view:   unitView(9, nil, heldByDatabase),
			want:   step1Decision{rule: ruleCancel, record: true, change: uncordoned},
		},
		{
			name:   "a recorded cancel of an annotation of database mode is not recorded again",
			events: []*protos.HealthEvent{database},
			change: uncordonTestNode,
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 9), heldByDatabase),
			want:   step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			name:   "a recorded cancel of an annotation of database mode only cleans, also after a new cordon",
			events: []*protos.HealthEvent{database},
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 9), heldByDatabase),
			want:   step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			name:   "an uncordon of a start that a crash left unrecorded records the cancel",
			events: []*protos.HealthEvent{own},
			change: uncordonTestNode,
			view:   unitView(9, unitSession(datastore.QuarantineStateReleased, 4)),
			want:   step1Decision{rule: ruleCancel, record: true, change: uncordoned},
		},
		{
			name:   "an uncordon of a holding session with no entry of the object records the cancel",
			events: []*protos.HealthEvent{database},
			change: uncordonTestNode,
			view:   unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0)),
			want:   step1Decision{rule: ruleCancel, record: true, change: uncordoned},
		},
		{
			name:   "an uncordon with no object only cleans",
			events: []*protos.HealthEvent{own},
			change: uncordonTestNode,
			want:   step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			name:   "an uncordon with the object of an earlier Node only cleans",
			events: []*protos.HealthEvent{own},
			change: func(node *corev1.Node) {
				uncordonTestNode(node)
				node.UID = "node-uid-2"
			},
			view: unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0)),
			want: step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			name:   "a cancel recorded at the newest entry only cleans, also after a new cordon",
			events: []*protos.HealthEvent{own},
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 5)),
			want:   step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			name:   "a recorded cancel of an uncordoned node is not recorded again",
			events: []*protos.HealthEvent{own},
			change: uncordonTestNode,
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 5)),
			want:   step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			name:   "a recorded cancel of a dry-run session only cleans the annotations",
			events: []*protos.HealthEvent{own},
			change: dryRunRecord,
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 5)),
			want:   step1Decision{rule: ruleCancel, change: informer.ManualChange{DryRun: true}},
		},
		{
			name:   "a cancel recorded below the newest entry is of an earlier session",
			events: []*protos.HealthEvent{olderOwn, newerOwn},
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 5)),
			want:   step1Decision{rule: ruleRecordStart},
		},
		{
			name:   "only the entries of the object count for a recorded cancel",
			events: []*protos.HealthEvent{olderOwn, otherObject},
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 5)),
			want:   step1Decision{rule: ruleCancel, change: uncordoned},
		},
		{
			name:   "no annotation and a quarantined session records the release",
			change: noAnnotation,
			view:   unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0)),
			want:   step1Decision{rule: ruleRecordRelease},
		},
		{
			name:   "no annotation and a dry-run session records the release",
			change: noAnnotation,
			view:   unitView(9, unitSession(datastore.QuarantineStateWouldQuarantine, 0)),
			want:   step1Decision{rule: ruleRecordRelease},
		},
		{
			name:   "no annotation and an ended session records nothing",
			change: func(node *corev1.Node) { noAnnotation(node); uncordonTestNode(node) },
			view:   unitView(9, unitSession(datastore.QuarantineStateCancelled, 9)),
			seen:   uncordoned,
			want:   step1Decision{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reconciler{
				config:    ReconcilerConfig{DryRun: tc.dryRun},
				k8sClient: &informer.FaultQuarantineClient{NodeInformer: &informer.NodeInformer{}},
			}

			if tc.seen != (informer.ManualChange{}) {
				r.pendingCancels.add(unitNodeName, tc.seen)
			}

			p, err := r.newPlan(unitNode(t, tc.events, tc.change), tc.view)
			require.NoError(t, err)

			assert.Equal(t, tc.want, p.step1)
		})
	}
}

func TestOwnSeq_EventIDs_ParseOnlyThisObject(t *testing.T) {
	tests := []struct {
		name    string
		eventID string
		id      string
		wantSeq datastore.OrderKey
		wantOK  bool
	}{
		{name: "an event of the object", eventID: unitID(unitObjectUID, 45), id: unitObjectUID, wantSeq: 45, wantOK: true},
		{name: "an event of another object", eventID: unitID(unitOtherUID, 45), id: unitObjectUID},
		{name: "an ObjectID of MongoDB", eventID: unitDatabaseID, id: unitObjectUID},
		{name: "a UUID of PostgreSQL", eventID: "6f1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", id: unitObjectUID},
		{name: "no object", eventID: "-45", id: ""},
		{name: "seq 0", eventID: unitID(unitObjectUID, 0), id: unitObjectUID},
		{name: "no number", eventID: unitObjectUID + "-x", id: unitObjectUID},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			seq, ok := ownSeq(tc.eventID, tc.id)

			assert.Equal(t, tc.wantOK, ok)

			if tc.wantOK {
				assert.Equal(t, tc.wantSeq, seq)
			}
		})
	}
}

func TestCandidatesOf_Faults_AboveReportAgainUpToAndNotHeld(t *testing.T) {
	restart := func(seq datastore.OrderKey) datastore.NodeFault {
		return unitFault(seq, unitEvent("", protos.RecommendedAction_RESTART_VM, ""))
	}
	reset := func(seq datastore.OrderKey) datastore.NodeFault {
		return unitFault(seq, unitEvent("", protos.RecommendedAction_COMPONENT_RESET, ""))
	}
	// An entry of the key of GPU 0 with another action than restart.
	resetEntry := func(id string) *protos.HealthEvent {
		return unitEvent(id, protos.RecommendedAction_COMPONENT_RESET, "")
	}
	// Two open faults share the key of GPU 0. One is the XID 48 of a failed metadata lookup, with no GPU_UUID. The other
	// is the XID 48 with the GPU_UUID, which has another action. The annotation holds the newer one under both keys.
	shared := unitFault(6, unitEvent("", protos.RecommendedAction_RESTART_VM, ""))
	sharing := unitFault(8, unitEvent("", protos.RecommendedAction_COMPONENT_RESET, "GPU-1234"))
	// forced is the fault of restart at seq 6 that the connector wrote again because only its force flag changed.
	forced := func(seq datastore.OrderKey) datastore.NodeFault {
		fault := restart(seq)
		fault.Event.QuarantineOverrides = &protos.BehaviourOverrides{Force: true}

		return fault
	}
	restartEntry := unitEvent(unitID(unitObjectUID, 3), protos.RecommendedAction_RESTART_VM, "")

	tests := []struct {
		name    string
		session *datastore.QuarantineStatus
		faults  []datastore.NodeFault
		held    []*protos.HealthEvent
		// forceCordons is true when the quarantine has no cordon and a join can record one (forceAddsCordon).
		forceCordons bool
		want         []int // indexes into faults
	}{
		{
			name:    "a fault at reportAgainUpTo waits for its next report",
			session: unitSession(datastore.QuarantineStateCancelled, 6),
			faults:  []datastore.NodeFault{restart(6)},
		},
		{
			name:    "a fault above reportAgainUpTo is a candidate",
			session: unitSession(datastore.QuarantineStateCancelled, 5),
			faults:  []datastore.NodeFault{restart(6)},
			want:    []int{0},
		},
		{
			name:   "with no section, each fault is a candidate in the order of the object",
			faults: []datastore.NodeFault{restart(9), unitFault(7, unitGPUEvent(0, "1"))},
			want:   []int{0, 1},
		},
		{
			name:   "a fault whose key an entry with its action holds is not a candidate",
			faults: []datastore.NodeFault{restart(6)},
			held:   []*protos.HealthEvent{unitEvent(unitID(unitObjectUID, 3), protos.RecommendedAction_RESTART_VM, "")},
		},
		{
			name:   "a fault whose action changed after its entry is a candidate, so the join replaces the entry",
			faults: []datastore.NodeFault{reset(6)},
			held:   []*protos.HealthEvent{unitEvent(unitID(unitObjectUID, 3), protos.RecommendedAction_RESTART_VM, "")},
			want:   []int{0},
		},
		{
			name:   "two faults that share a key and have two actions are not candidates",
			faults: []datastore.NodeFault{shared, sharing},
			held:   []*protos.HealthEvent{sharing.Event},
		},
		{
			name:   "an entry of another object with another action holds no key",
			faults: []datastore.NodeFault{restart(6)},
			held:   []*protos.HealthEvent{resetEntry(unitID(unitOtherUID, 9))},
			want:   []int{0},
		},
		{
			name:   "an entry of database mode with another action holds no key",
			faults: []datastore.NodeFault{restart(6)},
			held:   []*protos.HealthEvent{resetEntry(unitDatabaseID)},
			want:   []int{0},
		},
		{
			name:         "a held fault that became forced is a candidate while the quarantine has no cordon",
			faults:       []datastore.NodeFault{forced(6)},
			held:         []*protos.HealthEvent{restartEntry},
			forceCordons: true,
			want:         []int{0},
		},
		{
			name:   "a held forced fault is not a candidate when the quarantine has the cordon",
			faults: []datastore.NodeFault{forced(6)},
			held:   []*protos.HealthEvent{restartEntry},
		},
		{
			name:         "a held fault with no force is not a candidate while the quarantine has no cordon",
			faults:       []datastore.NodeFault{restart(6)},
			held:         []*protos.HealthEvent{restartEntry},
			forceCordons: true,
		},
		{
			name:         "a forced fault at reportAgainUpTo waits for its next report",
			session:      unitSession(datastore.QuarantineStateCancelled, 6),
			faults:       []datastore.NodeFault{forced(6)},
			forceCordons: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var held *healthEventsAnnotation.HealthEventsAnnotationMap
			if tc.held != nil {
				held = unitHeld(tc.held...)
			}

			var want []*protos.HealthEvent
			for _, i := range tc.want {
				want = append(want, tc.faults[i].Event)
			}

			assert.Equal(t, want, candidatesOf(unitView(9, tc.session, tc.faults...), held, tc.forceCordons))
		})
	}

	t.Run("no object has no candidate", func(t *testing.T) {
		assert.Empty(t, candidatesOf(nil, nil, true))
	})
}

// A forced fault that the annotation holds has work only while the quarantine has no cordon and a join can record one.
// So it stops being a candidate after the join that cordons. In dry run, a join records the cordon only on a quarantine
// from dry run.
func TestForceAddsCordon_Nodes_OnlyWhileAJoinCanRecordTheCordon(t *testing.T) {
	noCordon := func(node *corev1.Node) {
		uncordonTestNode(node)
		delete(node.Annotations, common.QuarantineHealthEventIsCordonedAnnotationKey)
	}
	dryRunNoCordon := func(node *corev1.Node) {
		noCordon(node)
		node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey] = common.QuarantineHealthEventDryRunAnnotationValue
	}
	preExisting := func(node *corev1.Node) {
		node.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey] =
			common.QuarantineHealthEventCordonPreExistingAnnotationValue
	}

	tests := []struct {
		name   string
		change func(*corev1.Node)
		dryRun bool
		want   bool
	}{
		{name: "a quarantine with no cordon", change: noCordon, want: true},
		{name: "a quarantine with the cordon"},
		{name: "a quarantine with a pre-existing cordon", change: preExisting},
		{name: "dry run and a quarantine from dry run with no cordon", change: dryRunNoCordon, dryRun: true, want: true},
		{name: "dry run and a live quarantine with no cordon", change: noCordon, dryRun: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reconciler{config: ReconcilerConfig{DryRun: tc.dryRun}}

			assert.Equal(t, tc.want, r.forceAddsCordon(unitNode(t, []*protos.HealthEvent{unitGPUEvent(5, "0")}, tc.change)))
		})
	}
}

// An older fault that joins does not take a key from a newer entry of the object with another action, as in
// candidatesOf (ADR-067 step 2). It still adds its other keys. An older entry, and each entry in database mode, gets
// the action of the fault.
func TestAddEventToNodeAnnotation_NewerEntryWithAnotherAction_KeepsItsKey(t *testing.T) {
	// The fault at seq 6 is the XID 48 with the GPU_UUID, so it has the key of GPU 0 and the key of its GPU_UUID.
	fault := unitFault(6, unitEvent("", protos.RecommendedAction_RESTART_VM, "GPU-1234")).Event
	// reset returns an entry of the key of GPU 0 at seq, with another action than the fault.
	reset := func(seq datastore.OrderKey) *protos.HealthEvent {
		return unitFault(seq, unitEvent("", protos.RecommendedAction_COMPONENT_RESET, "")).Event
	}
	view := unitView(9, nil)

	tests := []struct {
		name    string
		stored  *protos.HealthEvent
		newer   func(*protos.HealthEvent) bool
		wantGPU string // the event ID of the key of GPU 0 after the join
	}{
		{
			name:    "a newer entry of the object keeps its key",
			stored:  reset(8),
			newer:   atLeastAsNew(view, 6),
			wantGPU: unitID(unitObjectUID, 8),
		},
		{
			name:    "an older entry of the object gets the fault",
			stored:  reset(4),
			newer:   atLeastAsNew(view, 6),
			wantGPU: unitID(unitObjectUID, 6),
		},
		{
			name:    "database mode replaces a newer entry",
			stored:  reset(8),
			wantGPU: unitID(unitObjectUID, 6),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := unitNode(t, []*protos.HealthEvent{tt.stored}, nil)

			require.NoError(t, (&Reconciler{}).addEventToNodeAnnotation(t.Context(), n, fault, tt.newer))

			held, err := informer.ParseHealthEventsAnnotation(n.Annotations[common.QuarantineHealthEventAnnotationKey])
			require.NoError(t, err)

			ids := map[string]string{}
			for key, entry := range held.Events {
				ids[key.EntityType] = entry.GetId()
			}

			assert.Equal(t, map[string]string{"GPU": tt.wantGPU, "GPU_UUID": fault.GetId()}, ids)
		})
	}
}

func TestReleasable_AnnotationAndView_NeedEvidence(t *testing.T) {
	tests := []struct {
		name    string
		session *datastore.QuarantineStatus
		faults  []datastore.NodeFault
		held    []*protos.HealthEvent
		want    bool
	}{
		{
			name: "an entry of the object whose fault is not open has evidence",
			held: []*protos.HealthEvent{unitGPUEvent(7, "0")},
			want: true,
		},
		{
			name: "an entry at the Latest of the view has evidence",
			held: []*protos.HealthEvent{unitGPUEvent(10, "0")},
			want: true,
		},
		{
			name: "an entry above the Latest of a lagging view has no evidence",
			held: []*protos.HealthEvent{unitGPUEvent(11, "0")},
		},
		{
			name: "an entry of another object has no evidence",
			held: []*protos.HealthEvent{unitEvent(unitID(unitOtherUID, 7), protos.RecommendedAction_RESTART_VM, "")},
		},
		{
			name: "an entry of database mode has no evidence",
			held: []*protos.HealthEvent{unitEvent(unitDatabaseID, protos.RecommendedAction_RESTART_VM, "")},
		},
		{
			name:   "an entry whose fault is open has no evidence",
			faults: []datastore.NodeFault{unitFault(9, unitGPUEvent(0, "0"))},
			held:   []*protos.HealthEvent{unitGPUEvent(7, "0")},
		},
		{
			name:    "an entry whose fault is open at reportAgainUpTo has no evidence",
			session: unitSession(datastore.QuarantineStateQuarantined, 5),
			faults:  []datastore.NodeFault{unitFault(4, unitGPUEvent(0, "0"))},
			held:    []*protos.HealthEvent{unitGPUEvent(3, "0")},
		},
		{
			name:   "one entry with evidence among entries whose faults are open is enough",
			faults: []datastore.NodeFault{unitFault(9, unitGPUEvent(0, "1"))},
			held:   []*protos.HealthEvent{unitGPUEvent(8, "1"), unitGPUEvent(7, "0")},
			want:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v := unitView(10, tc.session, tc.faults...)

			assert.Equal(t, tc.want, releasable(v, unitHeld(tc.held...)))
		})
	}

	t.Run("no object or no annotation has no evidence", func(t *testing.T) {
		assert.False(t, releasable(nil, unitHeld(unitGPUEvent(7, "0"))))
		assert.False(t, releasable(unitView(10, nil), nil))
	})
}

func TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain(t *testing.T) {
	whole := datastore.DrainRecord{State: datastore.RecordStateSucceeded, Faults: []datastore.OrderKey{5}}
	with := func(change func(*datastore.DrainRecord)) datastore.DrainRecord {
		record := whole
		change(&record)

		return record
	}
	view := func(quarantine *datastore.QuarantineStatus, drain *datastore.DrainStatus) *datastore.NodeView {
		v := unitView(9, quarantine)
		v.Drain = drain

		return v
	}
	drains := func(session int64, records ...datastore.DrainRecord) *datastore.DrainStatus {
		return &datastore.DrainStatus{Session: session, Drains: records}
	}
	quarantined := unitSession(datastore.QuarantineStateQuarantined, 0) // session 2

	tests := []struct {
		name    string
		view    *datastore.NodeView
		viewErr error
		dryRun  bool // fault-quarantine runs in dry run
		want    bool
		wantErr bool
	}{
		{name: "a succeeded drain of the whole node", view: view(quarantined, drains(2, whole)), want: true},
		{name: "no section of node-drainer", view: view(quarantined, nil)},
		{name: "a drain of an earlier session", view: view(quarantined, drains(1, whole))},
		{name: "a running drain", view: view(quarantined, drains(2, with(func(d *datastore.DrainRecord) {
			d.State = datastore.RecordStateRunning
		})))},
		{name: "a failed drain", view: view(quarantined, drains(2, with(func(d *datastore.DrainRecord) {
			d.State = datastore.RecordStateFailed
		})))},
		{name: "a drain of one GPU", view: view(quarantined, drains(2, with(func(d *datastore.DrainRecord) {
			d.Scope = &datastore.Entity{EntityType: "GPU", EntityValue: "0"}
		})))},
		{name: "a drain in dry run", view: view(quarantined, drains(2, with(func(d *datastore.DrainRecord) {
			d.DryRun = true
		})))},
		{
			name: "a dry-run session with a drain in dry run",
			view: view(unitSession(datastore.QuarantineStateWouldQuarantine, 0),
				drains(2, with(func(d *datastore.DrainRecord) { d.DryRun = true }))),
		},
		{
			name: "a dry-run session with a drain in dry run, with fault-quarantine in dry run",
			view: view(unitSession(datastore.QuarantineStateWouldQuarantine, 0),
				drains(2, with(func(d *datastore.DrainRecord) { d.DryRun = true }))),
			dryRun: true,
			want:   true,
		},
		{
			name: "only skipped faults",
			view: view(quarantined, &datastore.DrainStatus{Session: 2, Skipped: []datastore.OrderKey{5}}),
		},
		{
			name:    "a session that no longer holds the node",
			view:    view(unitSession(datastore.QuarantineStateReleased, 0), drains(2, whole)),
			wantErr: true,
		},
		{name: "no section of fault-quarantine", view: view(nil, drains(2, whole)), wantErr: true},
		{name: "no object", wantErr: true},
		{name: "a failed view", viewErr: errors.New("the cache failed"), wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reconciler{
				config:    ReconcilerConfig{DryRun: tc.dryRun},
				nodeStore: unitNodeStore{view: tc.view, err: tc.viewErr},
			}

			drained, err := r.fullyDrainedInSession(context.Background(), unitNodeName, nil)
			if tc.wantErr {
				require.Error(t, err, "an error keeps the node quarantined")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.want, drained)
		})
	}
}

// A pass removes only the entry of pendingCancels that its plan read. An informer callback that lands later in the
// pass, during the rules or a write of the section, keeps its entry. So the next pass, which the callback queues, still
// sees the uncordon or the untaint. A pass that read an entry and owes no cancel removes it, so that the entry cannot
// cancel a later session of the node. A pass that records a release removes the entry in any case.
func TestReconcile_PendingCancels_RemovesOnlyTheEntryThatThePlanRead(t *testing.T) {
	uncordoned := informer.ManualChange{Uncordoned: true}
	untainted := informer.ManualChange{Untainted: true}
	own := []*protos.HealthEvent{unitGPUEvent(5, "0")}
	open := func() datastore.NodeFault { return unitFault(5, unitGPUEvent(0, "0")) } // the fault of own
	holding := func() *datastore.QuarantineStatus { return unitSession(datastore.QuarantineStateQuarantined, 0) }
	notQuarantined := func(n *corev1.Node) { n.Annotations, n.Spec.Unschedulable = nil, false }
	// edited is one edit that uncordons the node and removes the quarantine annotation. Step 1 then records the
	// release, and step 2 can start a new session in the same pass. An entry that stays cancels that new session.
	edited := func(n *corev1.Node) {
		uncordonTestNode(n)
		delete(n.Annotations, common.QuarantineHealthEventAnnotationKey)
	}

	tests := []struct {
		name   string
		events []*protos.HealthEvent // the entries of the quarantine annotation of the Node
		change func(*corev1.Node)
		// uncached and gone tell that the cache or the API server has no such Node.
		uncached, gone bool
		view           *datastore.NodeView
		match          bool                  // the rule matches each fault
		before         informer.ManualChange // the entry before the pass
		during         informer.ManualChange // what the informer callback adds during the rules or a write
		want           informer.ManualChange // the entry after the pass, zero for no entry
	}{
		{
			name:   "a callback during the rules of a pass with no work keeps its entry",
			change: notQuarantined, view: unitView(9, nil, open()), during: uncordoned, want: uncordoned,
		},
		{
			name:   "a callback during the rules of a pass whose Node is then gone keeps its entry",
			change: notQuarantined, gone: true, view: unitView(9, nil, open()), match: true,
			during: uncordoned, want: uncordoned,
		},
		{
			name:   "a callback during the record of a start keeps its entry",
			events: own, view: unitView(9, nil, open()), during: uncordoned, want: uncordoned,
		},
		{
			name:   "a callback during the record of a cancel keeps its entry",
			events: own, change: uncordonTestNode, view: unitView(9, holding(), open()),
			during: untainted, want: untainted,
		},
		{
			name:   "a pass that records a release removes the uncordon that it read",
			events: own, change: edited, view: unitView(9, holding()), before: uncordoned,
		},
		{
			// The callback of the edit lands during the record of the release, after the plan read the entries.
			name:   "a pass that records a release removes a callback during the record",
			events: own, change: edited, view: unitView(9, holding()), during: uncordoned,
		},
		{
			name:     "a pass for a Node that is gone removes the entry that it read",
			uncached: true, gone: true, before: uncordoned,
		},
		{
			name:   "a pass whose Node is gone after the plan removes the entry that it read",
			change: notQuarantined, gone: true, view: unitView(9, nil, open()), match: true, before: uncordoned,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			node := unitNode(t, tc.events, tc.change)
			node.Name = "unit-pass-" + generateShortTestID()

			if !tc.gone {
				node = unitCreateNode(t, node)
			}

			var cached []*corev1.Node
			if !tc.uncached {
				cached = append(cached, node)
			}

			r := unitReconciler(t, cached...)

			var during func()
			if tc.during != (informer.ManualChange{}) {
				during = func() { r.pendingCancels.add(node.Name, tc.during) } // an entry with no seenOn
			}

			if tc.view != nil {
				tc.view.Node, tc.view.NodeUID = node.Name, string(node.UID)
			}

			r.nodeStore = unitNodeStore{view: tc.view, during: during}
			r.ruleSetEvals = []evaluator.RuleSetEvaluatorIface{unitRule{match: tc.match, during: during}}

			if tc.before != (informer.ManualChange{}) {
				r.pendingCancels.add(node.Name, tc.before)
			}

			require.NoError(t, r.reconcile(t.Context(), node.Name))

			got, ok := r.pendingCancels.get(node.Name)
			assert.Equal(t, tc.want != (informer.ManualChange{}), ok, "an entry after the pass")
			assert.Equal(t, tc.want, got.seen)
		})
	}
}

// An entry counts only on the session that the informer saw its change on: the same annotation, an annotation that
// shares an event ID, or an entry of the annotation above the report-again request of the view and above the Latest of
// the last release. A cancel raises the request over each entry of its session, and a release keeps its Latest. So a
// late callback of a session that ended does not count. The live read before a pass drops an entry compares only the
// event IDs (seenOnOtherSession).
func TestSeenOnNode_Annotations_CountOnlyOnTheirSession(t *testing.T) {
	gpu0 := unitGPUEvent(5, "0")
	gpu1 := unitGPUEvent(6, "1")
	escalated := unitEvent(unitID(unitObjectUID, 7), protos.RecommendedAction_RESTART_BM, "") // gpu0, replaced
	database := unitEvent(unitDatabaseID, protos.RecommendedAction_RESTART_VM, "")
	annotation := func(events ...*protos.HealthEvent) *string {
		value, err := json.Marshal(unitHeld(events...))
		require.NoError(t, err)

		return new(string(value))
	}
	view := func(upTo datastore.OrderKey) *datastore.NodeView {
		return unitView(9, unitSession(datastore.QuarantineStateQuarantined, upTo))
	}

	tests := []struct {
		name     string
		seenOn   *string               // the annotation that the informer saw the change on
		node     []*protos.HealthEvent // the entries of the annotation of the Node of the pass
		v        *datastore.NodeView
		released datastore.OrderKey // the Latest of the last release of the node
		counts   bool
		sameIDs  bool // the annotations share an event ID, so the cached Node can drop the entry
	}{
		{name: "an entry of database mode", node: []*protos.HealthEvent{escalated}, v: view(0), counts: true,
			sameIDs: true},
		{name: "the same annotation", seenOn: annotation(gpu0), node: []*protos.HealthEvent{gpu0}, counts: true,
			sameIDs: true},
		{name: "a join that adds a key", seenOn: annotation(gpu0), node: []*protos.HealthEvent{gpu0, gpu1},
			counts: true, sameIDs: true},
		{name: "a join that replaces every entry", seenOn: annotation(gpu0), node: []*protos.HealthEvent{escalated},
			v: view(3), counts: true},
		{name: "a session that a cancel ended", seenOn: annotation(gpu0), node: []*protos.HealthEvent{escalated},
			v: view(6)},
		{name: "an entry at the request", seenOn: annotation(gpu0), node: []*protos.HealthEvent{escalated},
			v: view(5)},
		{name: "a session that a release ended", seenOn: annotation(gpu0), node: []*protos.HealthEvent{gpu1},
			v: view(0), released: 5},
		{name: "an entry above the last release", seenOn: annotation(gpu0), node: []*protos.HealthEvent{escalated},
			v: view(0), released: 4, counts: true},
		{name: "a pass with no view", seenOn: annotation(gpu0), node: []*protos.HealthEvent{escalated}},
		{name: "an annotation of database mode", seenOn: annotation(database),
			node: []*protos.HealthEvent{escalated}, v: view(0)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := pendingSessionEnd{seen: informer.ManualChange{Uncordoned: true}, seenOn: tc.seenOn}

			got := p.seenOnNode(unitNode(t, tc.node, nil), tc.v, tc.released)
			assert.Equal(t, tc.counts, got == p.seen)
			assert.Equal(t, !tc.sameIDs, p.seenOnOtherSession(unitNode(t, tc.node, nil)))
		})
	}
}

// The last release of a node counts only for the object of its view, and a delete of the Node drops it.
func TestPendingCancellations_RecordRelease_CountsForItsObject(t *testing.T) {
	released := unitView(6, unitSession(datastore.QuarantineStateReleased, 0))
	other := unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0))
	other.ID = "another-object"

	var p pendingCancellations

	assert.Zero(t, p.releasedUpTo(unitNodeName, released), "no release yet")

	p.recordRelease(unitNodeName, released)
	assert.Equal(t, datastore.OrderKey(6), p.releasedUpTo(unitNodeName, released))
	assert.Zero(t, p.releasedUpTo(unitNodeName, other), "another object of the node")
	assert.Zero(t, p.releasedUpTo("another-node", released), "another node")
	assert.Zero(t, p.releasedUpTo(unitNodeName, nil), "no view")

	p.forgetRelease(unitNodeName)
	assert.Zero(t, p.releasedUpTo(unitNodeName, released), "a deleted Node")
}

// An add keeps the flags of earlier adds of the same session, and drops the flags that the informer saw on an
// annotation that shares no event ID, so an entry never mixes the flags of two sessions.
func TestPendingCancellations_AddSeenOn_KeepsTheFlagsOfOneSession(t *testing.T) {
	marshal := func(events ...*protos.HealthEvent) *string {
		value, err := json.Marshal(unitHeld(events...))
		require.NoError(t, err)

		return new(string(value))
	}
	session1 := marshal(unitGPUEvent(5, "0"))
	joined := marshal(unitGPUEvent(5, "0"), unitGPUEvent(6, "1"))
	session2 := marshal(unitGPUEvent(9, "0"))

	var p pendingCancellations

	p.addSeenOn(unitNodeName, informer.ManualChange{Uncordoned: true}, session1)
	p.addSeenOn(unitNodeName, informer.ManualChange{Untainted: true}, joined)

	got, _ := p.get(unitNodeName)
	assert.Equal(t, informer.ManualChange{Uncordoned: true, Untainted: true}, got.seen, "one session keeps both flags")

	p.addSeenOn(unitNodeName, informer.ManualChange{Untainted: true}, session2)

	got, _ = p.get(unitNodeName)
	assert.Equal(t, informer.ManualChange{Untainted: true}, got.seen,
		"an annotation that shares no event ID drops the earlier flags")
	assert.Equal(t, session2, got.seenOn)
}

// The Node cache lags the callback of an uncordon on session 2, and still shows session 1 with the same fault. The
// view is of an earlier Node with the same name, so only the event IDs tie the entry to a session. So the pass has no
// work on the cached Node, and the entry does not match it. The pass reads the Node from the API server before it
// drops the entry, so the uncordon of an operator who cordoned the node again still ends session 2.
func TestReconcile_EntryOfALaterSessionThanTheCache_ReadsTheLiveNode(t *testing.T) {
	live := unitCreateNode(t, unitNode(t, []*protos.HealthEvent{unitGPUEvent(6, "0")}, func(n *corev1.Node) {
		n.Name = "unit-lagging-" + generateShortTestID()
	}))
	cached := unitNode(t, []*protos.HealthEvent{unitGPUEvent(3, "0")}, func(n *corev1.Node) {
		n.Name, n.UID = live.Name, live.UID
	})
	r := unitReconciler(t, cached)

	view := unitView(9, unitSession(datastore.QuarantineStateQuarantined, 3), unitFault(6, unitGPUEvent(0, "0")))
	view.Node, view.NodeUID = live.Name, "an-earlier-node"
	r.nodeStore = unitNodeStore{view: view}

	seenOn := live.Annotations[common.QuarantineHealthEventAnnotationKey]
	r.pendingCancels.addSeenOn(live.Name, informer.ManualChange{Uncordoned: true}, &seenOn)

	require.NoError(t, r.reconcile(t.Context(), live.Name))

	got, err := e2eTestClient.CoreV1().Nodes().Get(t.Context(), live.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, got.Annotations, common.QuarantineHealthEventAnnotationKey, "the pass cancels session 2")
	assert.True(t, got.Spec.Unschedulable, "the cordon of the operator stays")
}

// A quarantine annotation that cannot be parsed counts get_node_annotations_error once in each pass. A pass with work
// plans on the cached Node and again on the live Node, and both plans read the same value. The join of step 2 fails
// on the value, so the node stays quarantined. A null entry is such a value: it fails the pass and does not panic.
func TestReconcile_UnparsableAnnotation_CountsTheErrorOncePerPass(t *testing.T) {
	for _, value := range []string{"not JSON", "[null]"} {
		t.Run(value, func(t *testing.T) {
			node := unitCreateNode(t, unitNode(t, nil, func(n *corev1.Node) {
				n.Name = "unit-unparsable-" + generateShortTestID()
				n.Annotations[common.QuarantineHealthEventAnnotationKey] = value
			}))
			r := unitReconciler(t, node)

			forced := unitGPUEvent(0, "1")
			forced.QuarantineOverrides = &protos.BehaviourOverrides{Force: true} // a match with no rule, so the pass has work
			view := unitView(9, unitSession(datastore.QuarantineStateQuarantined, 0), unitFault(7, forced))
			view.Node, view.NodeUID = node.Name, string(node.UID)
			r.nodeStore = unitNodeStore{view: view}

			before := getCounterVecValue(t, metrics.ProcessingErrors, "get_node_annotations_error")

			require.Error(t, r.reconcile(t.Context(), node.Name), "the join of step 2 fails on the same value")
			assert.Equal(t, before+1, getCounterVecValue(t, metrics.ProcessingErrors, "get_node_annotations_error"),
				"a pass counts one parse error once")

			got, err := e2eTestClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.True(t, got.Spec.Unschedulable, "the node stays cordoned")
			assert.Equal(t, value, got.Annotations[common.QuarantineHealthEventAnnotationKey])
		})
	}
}

// unitBreaker is a circuit breaker whose IsTripped returns tripped and err. Its other methods are not used.
type unitBreaker struct {
	breaker.CircuitBreaker

	tripped bool
	err     error
}

func (b unitBreaker) IsTripped(context.Context) (bool, error) { return b.tripped, b.err }

// Steps 2 and 3 wait when fault-quarantine cannot read the state of the circuit breaker (fail closed). IsTripped
// returns true and an error when the breaker trips but cannot write its ConfigMap. It returns false and an error when
// it cannot count the nodes.
func TestBreakerStops_IsTrippedError_StopsSteps2And3(t *testing.T) {
	tests := []struct {
		name    string
		tripped bool
	}{
		{name: "a trip whose write of the ConfigMap failed", tripped: true},
		{name: "a failed count of the nodes"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reconciler{
				config: ReconcilerConfig{CircuitBreakerEnabled: true},
				cb:     unitBreaker{tripped: tc.tripped, err: errors.New("the API server is not reachable")},
			}

			stop, err := r.breakerStops(t.Context())

			assert.True(t, stop, "an error of the circuit breaker must stop steps 2 and 3")
			require.Error(t, err)
		})
	}
}

// Kubernetes mode does not use the cancel queue of database mode, so Start shuts the queue down. The goroutine of the
// queue then does not outlive Start.
func TestStart_KubernetesProvider_ShutsDownTheCancelQueue(t *testing.T) {
	s := startNodeStore(t, nodeStoreOptions{})

	assert.True(t, s.r.cancelQueue.ShuttingDown(), "the start of Kubernetes mode must shut down the cancel queue")
}

// A change of a cached Node queues a pass when the annotations of fault-quarantine change, or when a relist replaces
// the Node with one that someone created again with the same name.
func TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass(t *testing.T) {
	node := func(uid, annotation string) *corev1.Node {
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", UID: types.UID(uid), Labels: map[string]string{}}}
		if annotation != "" {
			n.Annotations = map[string]string{common.QuarantineHealthEventAnnotationKey: annotation}
		}

		return n
	}

	relabeled := node("a", "")
	relabeled.Labels["team"] = "b"

	tests := []struct {
		name     string
		old, new *corev1.Node
		want     bool
	}{
		{name: "same Node, no change", old: node("a", ""), new: node("a", ""), want: false},
		{name: "same Node, other label", old: node("a", ""), new: relabeled, want: false},
		{name: "same Node, quarantine annotation added", old: node("a", ""), new: node("a", "[]"), want: true},
		{name: "Node created again", old: node("a", ""), new: node("b", ""), want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, nodeChangeQueuesPass(tt.old, tt.new))
		})
	}
}
