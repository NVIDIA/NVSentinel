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

package kubernetes

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	crcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// The view is the input of the decision code. So each stored value must map to the value of the event that the
// connector wrote, and the view must keep each fault. Each row changes the stored object and the view that it
// expects.
func TestViewOf_StoredValues_MapToTheView(t *testing.T) {
	at := time.Date(2026, 11, 30, 10, 0, 0, 123456000, time.UTC)
	finished := metav1.NewMicroTime(at.Add(time.Minute))

	fault := func(code string, seq int64) v1alpha1.Fault {
		return v1alpha1.Fault{ErrorCode: code, IsFatal: true, RecommendedAction: "COMPONENT_RESET", Seq: seq,
			GeneratedTimestamp: metav1.NewMicroTime(at)}
	}
	event := func(code string, seq string) *protos.HealthEvent {
		return &protos.HealthEvent{
			Id: "object-uid-" + seq, NodeName: "gpu-node-1", Agent: "syslog-health-monitor",
			CheckName: "SysLogsXIDError", ComponentClass: "GPU", Version: 1, ErrorCode: []string{code}, IsFatal: true,
			RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			EntitiesImpacted:  []*protos.Entity{ent("GPU", "3")}, GeneratedTimestamp: timestamppb.New(at),
			ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
		}
	}
	object := func() *v1alpha1.NodeHealth {
		return &v1alpha1.NodeHealth{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1", UID: "object-uid", ResourceVersion: "41",
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "v1", Kind: "Pod", Name: "other", UID: "pod-uid"},
					{APIVersion: "v1", Kind: nodeKind, Name: "gpu-node-1", UID: "node-uid"},
				}},
			Spec: v1alpha1.NodeHealthSpec{Seq: 9, Checks: []v1alpha1.CheckEntry{{
				Agent: "syslog-health-monitor", Check: "SysLogsXIDError", ComponentClass: "GPU", Version: 1,
				Devices: []v1alpha1.DeviceEntry{{Entities: []v1alpha1.Entity{crdEnt("GPU", "3")},
					Faults: []v1alpha1.Fault{fault("48", 7)}}},
			}}},
		}
	}
	view := func() *datastore.NodeView {
		return &datastore.NodeView{Node: "gpu-node-1", NodeUID: "node-uid", ID: "object-uid", Version: "41", Latest: 9,
			Faults: []datastore.NodeFault{{Order: 7, Event: event("48", "7")}}}
	}
	firstFault := func(o *v1alpha1.NodeHealth) *v1alpha1.Fault { return &o.Spec.Checks[0].Devices[0].Faults[0] }

	tests := []struct {
		name    string
		edit    func(o *v1alpha1.NodeHealth)
		want    func(v *datastore.NodeView)
		wantErr string
	}{
		{name: "stored object", edit: func(*v1alpha1.NodeHealth) {}, want: func(*datastore.NodeView) {}},
		{name: "action as a decimal number",
			edit: func(o *v1alpha1.NodeHealth) { firstFault(o).RecommendedAction = "1234" },
			want: func(v *datastore.NodeView) { v.Faults[0].Event.RecommendedAction = 1234 }},
		{name: "action that this build does not know",
			edit: func(o *v1alpha1.NodeHealth) { firstFault(o).RecommendedAction = "REPLACE_TRAY" },
			want: func(v *datastore.NodeView) {
				v.Faults[0].Event.RecommendedAction = protos.RecommendedAction_UNKNOWN
			}},
		{name: "no action",
			edit: func(o *v1alpha1.NodeHealth) { firstFault(o).RecommendedAction = "" },
			want: func(v *datastore.NodeView) { v.Faults[0].Event.RecommendedAction = protos.RecommendedAction_NONE }},
		{name: "each optional fault field",
			edit: func(o *v1alpha1.NodeHealth) {
				f := firstFault(o)
				f.IsFatal, f.CustomRecommendedAction, f.Attributes = false, "reseat", map[string]string{"pci": "0002"}
				f.QuarantineOverrides = &v1alpha1.BehaviourOverrides{Force: true}
				f.DrainOverrides = &v1alpha1.BehaviourOverrides{Skip: true}
				o.Spec.Checks[0].Devices[0].Entities = append(o.Spec.Checks[0].Devices[0].Entities, crdEnt("PCI", "0002"))
			},
			want: func(v *datastore.NodeView) {
				e := v.Faults[0].Event
				e.IsFatal, e.CustomRecommendedAction, e.Metadata = false, "reseat", map[string]string{"pci": "0002"}
				e.QuarantineOverrides = &protos.BehaviourOverrides{Force: true}
				e.DrainOverrides = &protos.BehaviourOverrides{Skip: true}
				e.EntitiesImpacted = append(e.EntitiesImpacted, ent("PCI", "0002"))
			}},
		{name: "escalation ladder",
			edit: func(o *v1alpha1.NodeHealth) {
				f := firstFault(o)
				f.RecommendedAction, f.EscalationActions = "USE_ESCALATION_LADDER", []string{"COMPONENT_RESET", "RESTART_BM"}
			},
			want: func(v *datastore.NodeView) {
				e := v.Faults[0].Event
				e.RecommendedAction = protos.RecommendedAction_USE_ESCALATION_LADDER
				e.EscalationActions = []string{"COMPONENT_RESET", "RESTART_BM"}
			}},
		{name: "ladder that a writer of an earlier release kept with another action",
			edit: func(o *v1alpha1.NodeHealth) {
				f := firstFault(o)
				f.RecommendedAction, f.EscalationActions = "RESTART_BM", []string{"COMPONENT_RESET", "RESTART_BM"}
			},
			want: func(v *datastore.NodeView) { v.Faults[0].Event.RecommendedAction = protos.RecommendedAction_RESTART_BM }},
		{name: "empty attributes and overrides that set no flag",
			edit: func(o *v1alpha1.NodeHealth) {
				f := firstFault(o)
				f.Attributes = map[string]string{}
				f.QuarantineOverrides, f.DrainOverrides = &v1alpha1.BehaviourOverrides{}, &v1alpha1.BehaviourOverrides{}
			},
			want: func(*datastore.NodeView) {}},
		{name: "no error code and no entities",
			edit: func(o *v1alpha1.NodeHealth) {
				o.Spec.Checks[0].Devices[0].Entities = nil
				firstFault(o).ErrorCode = ""
			},
			want: func(v *datastore.NodeView) {
				v.Faults[0].Event.ErrorCode, v.Faults[0].Event.EntitiesImpacted = nil, nil
			}},
		{name: "faults in the order of the object, not of seq",
			edit: func(o *v1alpha1.NodeHealth) {
				check := &o.Spec.Checks[0]
				check.Devices[0].Faults = append(check.Devices[0].Faults, fault("64", 3))
				check.Devices = append(check.Devices, v1alpha1.DeviceEntry{Faults: []v1alpha1.Fault{fault("79", 8)}})
				o.Spec.Checks = append(o.Spec.Checks, v1alpha1.CheckEntry{Agent: "gpu-health-monitor",
					Check: "GpuMemWatch", ComponentClass: "GPU", Version: 4294967295,
					Devices: []v1alpha1.DeviceEntry{{Faults: []v1alpha1.Fault{fault("95", 5)}}}})
			},
			want: func(v *datastore.NodeView) {
				noEntities := event("79", "8")
				noEntities.EntitiesImpacted = nil
				otherCheck := event("95", "5")
				otherCheck.EntitiesImpacted, otherCheck.Agent, otherCheck.CheckName = nil, "gpu-health-monitor", "GpuMemWatch"
				otherCheck.Version = 4294967295
				v.Faults = append(v.Faults, datastore.NodeFault{Order: 3, Event: event("64", "3")},
					datastore.NodeFault{Order: 8, Event: noEntities}, datastore.NodeFault{Order: 5, Event: otherCheck})
			}},
		{name: "each section",
			edit: func(o *v1alpha1.NodeHealth) {
				o.Status = v1alpha1.NodeHealthStatus{
					FaultQuarantine: &v1alpha1.FaultQuarantineStatus{Session: 2,
						State: v1alpha1.QuarantineStateQuarantined, ReportAgainUpTo: 4},
					NodeDrainer: &v1alpha1.NodeDrainerStatus{Session: 2, Method: "BuiltIn", RuleSet: "gpu", ReportAgainUpTo: 3,
						Drains: []v1alpha1.DrainRecord{
							{Scope: &v1alpha1.Entity{Type: "GPU", Value: "3"}, State: v1alpha1.RecordStateSucceeded,
								Faults: []int64{7}, StartedAt: metav1.NewMicroTime(at), FinishedAt: &finished},
							{State: v1alpha1.RecordStateRunning, StartedAt: metav1.NewMicroTime(at), Request: "drain-1",
								DryRun: true},
						},
						Skipped: []int64{5}, Stopped: []int64{6}},
					FaultRemediation: &v1alpha1.FaultRemediationStatus{Session: 2, ReportAgainUpTo: 9,
						Remediations: []v1alpha1.RemediationRecord{{Target: &v1alpha1.Entity{Type: "GPU", Value: "3"},
							Action: "COMPONENT_RESET", RuleSet: "reset", Fault: 7, StartedSeq: 9,
							State: v1alpha1.RecordStatePending, Request: "maintenance-1", DryRun: true}},
						Stopped: []int64{8}},
				}
			},
			want: func(v *datastore.NodeView) {
				gpu := &datastore.Entity{EntityType: "GPU", EntityValue: "3"}
				v.Quarantine = &datastore.QuarantineStatus{Session: 2, State: datastore.QuarantineStateQuarantined,
					ReportAgainUpTo: 4}
				v.Drain = &datastore.DrainStatus{Session: 2, Method: "BuiltIn", RuleSet: "gpu", ReportAgainUpTo: 3,
					Drains: []datastore.DrainRecord{
						{Scope: gpu, State: datastore.RecordStateSucceeded, Faults: []datastore.OrderKey{7},
							StartedAt: at, FinishedAt: finished.Time},
						{State: datastore.RecordStateRunning, StartedAt: at, Request: "drain-1", DryRun: true},
					},
					Skipped: []datastore.OrderKey{5}, Stopped: []datastore.OrderKey{6}}
				v.Remediation = &datastore.RemediationStatus{Session: 2, ReportAgainUpTo: 9,
					Remediations: []datastore.RemediationRecord{{Target: gpu, Action: "COMPONENT_RESET", RuleSet: "reset",
						Fault: 7, Started: 9, State: datastore.RecordStatePending, Request: "maintenance-1", DryRun: true}},
					Stopped: []datastore.OrderKey{8}}
			}},
		{name: "no Node owner",
			edit: func(o *v1alpha1.NodeHealth) { o.OwnerReferences = o.OwnerReferences[:1] },
			want: func(v *datastore.NodeView) { v.NodeUID = "" }},
		{name: "check version above the range of an event version",
			edit:    func(o *v1alpha1.NodeHealth) { o.Spec.Checks[0].Version = 4294967296 },
			wantErr: "check SysLogsXIDError has version 4294967296"},
		{name: "negative check version",
			edit:    func(o *v1alpha1.NodeHealth) { o.Spec.Checks[0].Version = -1 },
			wantErr: "check SysLogsXIDError has version -1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obj := object()
			tt.edit(obj)

			got, err := viewOf(obj)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)

			want := view()
			tt.want(want)
			assert.Equal(t, want, got)
		})
	}

	// View can return the same object to many passes, so a change of one event must not reach the object or
	// another event.
	t.Run("the view shares nothing with the object", func(t *testing.T) {
		obj := object()
		obj.Spec.Checks[0].Devices[0].Faults = append(obj.Spec.Checks[0].Devices[0].Faults, fault("64", 8))
		obj.Spec.Checks[0].Devices[0].Faults[0].Attributes = map[string]string{"pci": "0002"}
		before := obj.DeepCopy()

		got, err := viewOf(obj)
		require.NoError(t, err)

		got.Faults[0].Event.EntitiesImpacted[0].EntityValue = "changed"
		got.Faults[0].Event.Metadata["pci"] = "changed"

		assert.Equal(t, before, obj)
		assert.Equal(t, "3", got.Faults[1].Event.EntitiesImpacted[0].EntityValue, "each event has its own entities")
	})

	// View converts the stored states by their names, so the two sets of names must stay equal.
	t.Run("the state names of the object and of the view are equal", func(t *testing.T) {
		assert.Equal(t,
			[]datastore.QuarantineState{datastore.QuarantineStateQuarantined, datastore.QuarantineStateWouldQuarantine,
				datastore.QuarantineStateReleased, datastore.QuarantineStateCancelled},
			[]datastore.QuarantineState{datastore.QuarantineState(v1alpha1.QuarantineStateQuarantined),
				datastore.QuarantineState(v1alpha1.QuarantineStateWouldQuarantine),
				datastore.QuarantineState(v1alpha1.QuarantineStateReleased),
				datastore.QuarantineState(v1alpha1.QuarantineStateCancelled)})
		assert.Equal(t,
			[]datastore.RecordState{datastore.RecordStatePending, datastore.RecordStateRunning,
				datastore.RecordStateSucceeded, datastore.RecordStateFailed},
			[]datastore.RecordState{datastore.RecordState(v1alpha1.RecordStatePending),
				datastore.RecordState(v1alpha1.RecordStateRunning), datastore.RecordState(v1alpha1.RecordStateSucceeded),
				datastore.RecordState(v1alpha1.RecordStateFailed)})
	})
}

// View keeps the reply of a write while the cache holds an older version of the same object. A version that is
// not a well-formed number never wins over the cache.
func TestNewer_ResourceVersions_CompareAsNumbers(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{a: "10", b: "9", want: true},
		{a: "9", b: "10"},
		{a: "10", b: "10"},
		{a: "", b: "9"},
		{a: "10", b: ""},
		{a: "010", b: "9"},
		{a: "x10", b: "9"},
	}
	for _, tt := range tests {
		t.Run(tt.a+" over "+tt.b, func(t *testing.T) {
			assert.Equal(t, tt.want, newer(tt.a, tt.b))
		})
	}
}

// The inputs of each consumer in the object are spec, the identity of the object and the sections of the consumers
// before it. node-drainer reads the section of fault-quarantine, and fault-remediation reads the sections of
// fault-quarantine and node-drainer. A resync sends every node again. A write of a consumer to its own section, or a
// write to metadata, does not start a pass of that consumer.
func TestTriggers_Updates_MatchTheInputsOfEachConsumer(t *testing.T) {
	at := metav1.NewMicroTime(time.Date(2026, 11, 30, 10, 0, 0, 123456000, time.UTC))
	old := &v1alpha1.NodeHealth{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1", UID: "uid-1", ResourceVersion: "5", Generation: 2},
		Spec:       v1alpha1.NodeHealthSpec{Seq: 3},
		Status: v1alpha1.NodeHealthStatus{
			FaultQuarantine: &v1alpha1.FaultQuarantineStatus{Session: 1, State: v1alpha1.QuarantineStateQuarantined},
			NodeDrainer: &v1alpha1.NodeDrainerStatus{Session: 1, Method: "BuiltIn", Drains: []v1alpha1.DrainRecord{
				{State: v1alpha1.RecordStateRunning, Faults: []int64{3}, StartedAt: at},
			}},
			FaultRemediation: &v1alpha1.FaultRemediationStatus{Session: 1, Remediations: []v1alpha1.RemediationRecord{
				{Action: "RESTART_BM", Fault: 3, StartedSeq: 3, State: v1alpha1.RecordStatePending},
			}},
		},
	}

	fq, nd, fr := datastore.ConsumerFaultQuarantine, datastore.ConsumerNodeDrainer, datastore.ConsumerFaultRemediation
	every := []datastore.Consumer{fq, nd, fr}

	tests := []struct {
		name string
		edit func(cur *v1alpha1.NodeHealth)
		want []datastore.Consumer // the consumers whose input the update changes
	}{
		{name: "resync", edit: func(*v1alpha1.NodeHealth) {}, want: every},
		{name: "spec change", want: every, edit: func(cur *v1alpha1.NodeHealth) {
			cur.ResourceVersion, cur.Generation, cur.Spec.Seq = "6", 3, 4
		}},
		{name: "new object with the same name", want: every, edit: func(cur *v1alpha1.NodeHealth) {
			cur.ResourceVersion, cur.UID = "6", "uid-2"
		}},
		{name: "fault-quarantine section", want: []datastore.Consumer{nd, fr}, edit: func(cur *v1alpha1.NodeHealth) {
			cur.ResourceVersion, cur.Status.FaultQuarantine.State = "6", v1alpha1.QuarantineStateReleased
		}},
		{name: "node-drainer section", want: []datastore.Consumer{fr}, edit: func(cur *v1alpha1.NodeHealth) {
			cur.ResourceVersion = "6"
			cur.Status.NodeDrainer.Drains[0].State = v1alpha1.RecordStateSucceeded
			cur.Status.NodeDrainer.Drains[0].FinishedAt = &at
		}},
		{name: "fault-remediation section", edit: func(cur *v1alpha1.NodeHealth) {
			cur.ResourceVersion = "6"
			cur.Status.FaultRemediation.Remediations[0].State = v1alpha1.RecordStateRunning
		}},
		{name: "metadata only", edit: func(cur *v1alpha1.NodeHealth) {
			cur.ResourceVersion, cur.Labels = "6", map[string]string{"team": "gpu"}
		}},
	}
	for _, tt := range tests {
		for _, consumer := range every {
			t.Run(tt.name+" for "+string(consumer), func(t *testing.T) {
				cur := old.DeepCopy()
				tt.edit(cur)

				store := &nodeStore{consumer: consumer}
				assert.Equal(t, slices.Contains(tt.want, consumer), store.triggers(old, cur))
			})
		}
	}
}

// The delete of an object drops the entry of its last write, also when the informer sees the delete only at a
// relist. A late delete of an earlier object with the same name keeps the entry of the newer object.
func TestHandler_ObjectDeleted_DropsOnlyTheEntryOfThatObject(t *testing.T) {
	entry := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1", UID: "uid-2"}}

	tests := []struct {
		name     string
		deleted  any
		wantKept bool
	}{
		{name: "object of the entry", deleted: entry.DeepCopy()},
		{name: "tombstone of the object of the entry",
			deleted: toolscache.DeletedFinalStateUnknown{Key: "gpu-node-1", Obj: entry.DeepCopy()}},
		{name: "earlier object with the same name", wantKept: true,
			deleted: &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1", UID: "uid-1"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &nodeStore{consumer: datastore.ConsumerFaultQuarantine}
			store.written.Store("gpu-node-1", entry)

			queue := workqueue.NewTyped[string]()
			store.handler(queue).OnDelete(tt.deleted)

			_, kept := store.written.Load("gpu-node-1")
			assert.Equal(t, tt.wantKept, kept)
			assert.Equal(t, 1, queue.Len(), "the delete sends the node")
		})
	}
}

// staleCache is a cache that lags the API server: each Get returns a copy of stale. Each Get first calls during, if
// it is set.
type staleCache struct {
	crcache.Cache
	stale  *v1alpha1.NodeHealth
	during func()
}

func (c staleCache) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	if c.during != nil {
		c.during()
	}

	c.stale.DeepCopyInto(obj.(*v1alpha1.NodeHealth))

	return nil
}

// The cache lags the writes of fault-quarantine. Without read-your-writes, a pass after a report-again request
// can cordon for a fault that the request covers. Also, each second write of a pass gets a conflict.
func TestView_CacheLagsOwnWrite_ShowsTheWrite(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()
	apply(t, w, 1, unhealthy(node))

	store := &nodeStore{consumer: datastore.ConsumerFaultQuarantine, client: testClient, config: testConfig}
	_, err := store.Watch(t.Context())
	require.NoError(t, err)

	v, err := store.View(t.Context(), node)
	require.NoError(t, err)
	require.NotNil(t, v)

	live := store.cache
	store.cache = staleCache{Cache: live, stale: get(t, node)}
	require.NoError(t, store.RecordQuarantine(t.Context(), v, datastore.Quarantine{}))

	got, err := store.View(t.Context(), node)
	require.NoError(t, err)
	assert.Equal(t, &datastore.QuarantineStatus{Session: 1, State: datastore.QuarantineStateQuarantined},
		got.Quarantine)
	assert.Equal(t, v, got, "View returns the state that the write returned")

	require.NoError(t, store.RecordRelease(t.Context(), got, datastore.Release{}),
		"a second write of the pass uses the version of the first write")

	again, err := store.View(t.Context(), node)
	require.NoError(t, err)
	assert.Equal(t, got, again, "View returns the last write of the pass")

	store.cache = live

	require.Eventually(t, func() bool {
		current, err := store.View(t.Context(), node)
		_, kept := store.written.Load(node)

		return err == nil && current.Version == got.Version && !kept
	}, 10*time.Second, 20*time.Millisecond, "View drops the reply of the write when the cache has the write")

	// The informer can report a delete while View reads the cache. The report drops the reply, but the read still
	// returns the older version. View loads the reply before the read, so it still returns the write.
	current, err := store.View(t.Context(), node)
	require.NoError(t, err)

	store.cache = staleCache{Cache: live, stale: get(t, node), during: func() { store.forget(get(t, node)) }}
	require.NoError(t, store.RequestReportAgain(t.Context(), current, current.Latest))

	read, err := store.View(t.Context(), node)
	require.NoError(t, err)
	assert.Equal(t, current, read, "View keeps the write when a delete report comes during the cache read")
}

// A cache that stops while the context of the consumer is live cancels the context of forward. The channel then
// closes, also when forward waits to send a name, so the consumer sees that no change reaches it any more.
func TestForward_StopWithLiveContext_ClosesTheChannel(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	queue := workqueue.NewTyped[string]()
	nodes := make(chan string)
	returned := make(chan struct{})

	queue.Add("gpu-node-1")

	go func() {
		defer close(returned)
		forward(ctx, queue, nodes)
	}()

	require.Eventually(t, func() bool { return queue.Len() == 0 }, 10*time.Second, 10*time.Millisecond,
		"forward takes the name and waits for the consumer")

	stop()

	require.Eventually(t, func() bool {
		select {
		case <-returned:
			return true
		default:
			return false
		}
	}, 10*time.Second, 10*time.Millisecond, "forward returns without a consumer")

	_, open := <-nodes
	assert.False(t, open, "the channel is closed")
	assert.True(t, queue.ShuttingDown())
	require.NoError(t, t.Context().Err(), "the context of the consumer is live")
}
