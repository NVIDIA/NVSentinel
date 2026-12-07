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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// This file holds the contract cases of the NodeStore of fault-quarantine (ADR-067). The cases use only the
// methods of datastore.NodeStore. The Writer of the platform connector and raw writes to the API server make the
// state of each case.

const (
	// contractWait is the longest wait for the node store or the API server.
	contractWait = 30 * time.Second
	// contractNever is how long a case checks that Watch does not send a node. The watch of envtest sends a
	// change in milliseconds.
	contractNever = 2 * time.Second
	// contractTick is the time between two checks of a wait.
	contractTick = 10 * time.Millisecond
)

// contractStore returns a new node store of fault-quarantine. A module builds it in the same way, from its own
// client configuration cfg.
func contractStore(t *testing.T, cfg *rest.Config) datastore.NodeStore {
	t.Helper()

	ds, err := NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{
		Provider: datastore.ProviderKubernetes, RESTConfig: cfg,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ds.Close(context.Background())) })

	return ds.NodeStore(datastore.ConsumerFaultQuarantine)
}

// contractLog keeps the names that Watch sends, in order.
type contractLog struct {
	mu    sync.Mutex
	names []string
}

// mark returns the number of names so far.
func (l *contractLog) mark() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return len(l.names)
}

// since returns the names that came after the first mark names, in order.
func (l *contractLog) since(mark int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.names[mark:])
}

// sent waits until Watch sends node after the first mark names.
func (l *contractLog) sent(t *testing.T, mark int, node string) {
	t.Helper()

	require.Eventually(t, func() bool { return slices.Contains(l.since(mark), node) }, contractWait, contractTick,
		"Watch sends node %s", node)
}

// contractWatch starts the watch of store and keeps each name that it sends. When the test ends, it ends the
// watch and checks that the channel closes, so that no watch runs into the next test.
func contractWatch(t *testing.T, store datastore.NodeStore) *contractLog {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	nodes, err := store.Watch(ctx)
	require.NoError(t, err)

	log := &contractLog{}
	closed := make(chan struct{})

	go func() {
		defer close(closed)

		for name := range nodes {
			log.mu.Lock()
			log.names = append(log.names, name)
			log.mu.Unlock()
		}
	}()

	t.Cleanup(func() {
		cancel()
		assert.Eventually(t, func() bool {
			select {
			case <-closed:
				return true
			default:
				return false
			}
		}, contractWait, contractTick, "the channel of Watch closes after ctx ends")
	})

	return log
}

// contractNode creates a Node and its object with the faults a, b and c, so that spec.seq is 3. When quarantine
// is not nil, it writes quarantine as the section of fault-quarantine.
func contractNode(t *testing.T, quarantine *v1alpha1.FaultQuarantineStatus) string {
	t.Helper()

	node, _ := newNode(t)
	w, _ := newTestWriter()
	apply(t, w, 1, unhealthy(node, codes("a", "b", "c")))

	if quarantine != nil {
		contractPatchStatus(t, node, map[string]any{"faultQuarantine": quarantine})
	}

	return node
}

// contractPatchStatus writes status with a JSON merge patch on the status subresource, as another consumer
// does.
func contractPatchStatus(t *testing.T, node string, status map[string]any) {
	t.Helper()

	patch, err := json.Marshal(map[string]any{"status": status})
	require.NoError(t, err)
	require.NoError(t, testClient.Status().Patch(t.Context(),
		&v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node}}, client.RawPatch(types.MergePatchType, patch)))
}

// contractView waits until View shows the stored version of the object of node, and returns that view.
func contractView(t *testing.T, store datastore.NodeStore, node string) *datastore.NodeView {
	t.Helper()

	version := get(t, node).ResourceVersion

	var v *datastore.NodeView

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, err := store.View(t.Context(), node)
		require.NoError(c, err)
		require.NotNil(c, got)
		require.Equal(c, version, got.Version)

		v = got
	}, contractWait, contractTick, "View shows version %s of the object of %s", version, node)

	return v
}

// contractSection returns a section of fault-quarantine.
func contractSection(session int64, state v1alpha1.QuarantineState, upTo int64) *v1alpha1.FaultQuarantineStatus {
	return &v1alpha1.FaultQuarantineStatus{Session: session, State: state, ReportAgainUpTo: upTo}
}

// contractEnded returns s with endedUpTo, the spec.seq of the latest record of a session end.
func contractEnded(s *v1alpha1.FaultQuarantineStatus, endedUpTo int64) *v1alpha1.FaultQuarantineStatus {
	s.EndedUpTo = endedUpTo

	return s
}

// contractQuarantine returns a stored section of fault-quarantine as a view shows it. It returns nil for nil.
func contractQuarantine(s *v1alpha1.FaultQuarantineStatus) *datastore.QuarantineStatus {
	if s == nil {
		return nil
	}

	return &datastore.QuarantineStatus{
		Session: s.Session, State: datastore.QuarantineState(s.State),
		ReportAgainUpTo: datastore.OrderKey(s.ReportAgainUpTo), EndedUpTo: datastore.OrderKey(s.EndedUpTo),
	}
}

// contractWriteFunc calls one write method of store with v.
type contractWriteFunc func(ctx context.Context, store datastore.NodeStore, v *datastore.NodeView) error

func contractStart(dryRun bool) contractWriteFunc {
	return func(ctx context.Context, store datastore.NodeStore, v *datastore.NodeView) error {
		return store.RecordQuarantine(ctx, v, datastore.Quarantine{DryRun: dryRun})
	}
}

func contractRelease(cancelled bool) contractWriteFunc {
	return func(ctx context.Context, store datastore.NodeStore, v *datastore.NodeView) error {
		return store.RecordRelease(ctx, v, datastore.Release{Cancelled: cancelled})
	}
}

func contractRequest(upTo datastore.OrderKey) contractWriteFunc {
	return func(ctx context.Context, store datastore.NodeStore, v *datastore.NodeView) error {
		return store.RequestReportAgain(ctx, v, upTo)
	}
}

// contractEveryWrite calls each write method once, in an order that fault-quarantine can use. The report-again
// request of the section must be below 2 before the first write.
var contractEveryWrite = []struct {
	name  string
	write contractWriteFunc
}{
	{name: "RequestReportAgain", write: contractRequest(2)},
	{name: "RecordQuarantine", write: contractStart(false)},
	{name: "RecordRelease of a cancel", write: contractRelease(true)},
	{name: "RecordQuarantine in dry run", write: contractStart(true)},
	{name: "RecordRelease", write: contractRelease(false)},
}

// contractWrite is one case of a write of the section of fault-quarantine, on an object whose spec.seq is 3.
type contractWrite struct {
	name string
	// seed is the section before the write, nil for no section.
	seed  *v1alpha1.FaultQuarantineStatus
	write contractWriteFunc
	// want is the section after the write, nil when the write writes nothing.
	want *v1alpha1.FaultQuarantineStatus
	// wantErr is true when the write fails before it writes.
	wantErr bool
}

// contractRunWrites runs each case on a new node with one store. It checks the stored section, and that the view
// has the version and the section of the write.
func contractRunWrites(t *testing.T, tests []contractWrite) {
	t.Helper()

	store := contractStore(t, testConfig)
	contractWatch(t, store)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := contractNode(t, tt.seed)
			v := contractView(t, store, node)
			version := v.Version

			err := tt.write(t.Context(), store, v)
			if tt.wantErr {
				require.Error(t, err)
				assert.NotErrorIs(t, err, datastore.ErrViewChanged, "the view is current")
			} else {
				require.NoError(t, err)
			}

			object := get(t, node)

			if tt.want == nil {
				assert.Equal(t, version, object.ResourceVersion, "no write")
				assert.Equal(t, version, v.Version)
				assert.Equal(t, contractQuarantine(tt.seed), v.Quarantine)

				return
			}

			assert.Equal(t, tt.want, object.Status.FaultQuarantine)
			assert.Equal(t, object.ResourceVersion, v.Version, "the write sets the version of the view")
			assert.Equal(t, contractQuarantine(tt.want), v.Quarantine, "the write sets the section of the view")
		})
	}
}

// contractRoundTripper is an http.RoundTripper that calls a function.
type contractRoundTripper func(*http.Request) (*http.Response, error)

func (f contractRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// contractOlderCRD returns a copy of testConfig. With the copy, each read of the NodeHealth CRD misses the field
// status.<section>.<name>, as the CRD of an older release does. helm upgrade does not update CRDs, so a module
// can start with such a CRD.
func contractOlderCRD(section, name string) *rest.Config {
	cfg := rest.CopyConfig(testConfig)
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		return contractRoundTripper(func(req *http.Request) (*http.Response, error) {
			resp, err := rt.RoundTrip(req)
			if err != nil || req.Method != http.MethodGet || resp.StatusCode != http.StatusOK ||
				!strings.HasSuffix(req.URL.Path, "/customresourcedefinitions/"+CRDName) {
				return resp, err
			}

			defer resp.Body.Close()

			crd := &apiextensionsv1.CustomResourceDefinition{}
			if err := json.NewDecoder(resp.Body).Decode(crd); err != nil {
				return nil, fmt.Errorf("decode the NodeHealth CRD: %w", err)
			}

			for _, version := range crd.Spec.Versions {
				delete(version.Schema.OpenAPIV3Schema.Properties["status"].Properties[section].Properties, name)
			}

			data, err := json.Marshal(crd)
			if err != nil {
				return nil, fmt.Errorf("encode the NodeHealth CRD: %w", err)
			}

			resp.Body, resp.ContentLength = io.NopCloser(bytes.NewReader(data)), int64(len(data))

			return resp, nil
		})
	}

	return cfg
}

// View builds one health event for each open fault, in the order of the object. Each event has the stored fields
// of its fault, its check entry and its device entry. A value that the fault does not have is nil, as in an event
// that a monitor sends without it. The rules test metadata for null. View also maps the section of each consumer,
// which is nil until its first write.
func TestView_EachStoredField_MapsToTheHealthEvent(t *testing.T) {
	node, nodeUID := newNode(t)
	w, _ := newTestWriter()

	generated := time.Date(2026, time.September, 16, 12, 39, 58, 270113000, time.UTC)
	xid := func(e *protos.HealthEvent) {
		e.Version, e.Message, e.CustomRecommendedAction = 3, "the object keeps no message", "contract-action"
		e.QuarantineOverrides = &protos.BehaviourOverrides{Force: true}
		e.DrainOverrides = &protos.BehaviourOverrides{Skip: true}
		e.GeneratedTimestamp = timestamppb.New(generated)
		e.Metadata = withMetadata("keepMetadata", "creator_id,maintenanceRequestName", "creator_id", "operator-1",
			"maintenanceRequestName", "mr-1", "other", "not kept")
	}
	memory := func(e *protos.HealthEvent) {
		e.Agent, e.CheckName, e.RecommendedAction = "gpu-health-monitor", "GpuMemWatch", protos.RecommendedAction_NONE
		e.ErrorCode, e.EntitiesImpacted = nil, nil
		e.GeneratedTimestamp = timestamppb.New(generated.Add(time.Second))
	}

	apply(t, w, 1, unhealthy(node, codes("48"), xid))
	apply(t, w, 1, unhealthy(node, codes("64"), xid, notFatal))
	apply(t, w, 1, unhealthy(node, memory, forced))
	apply(t, w, 1, unhealthy(node, codes("48"), xid, action(protos.RecommendedAction_RESTART_BM)))
	apply(t, w, 1, unhealthy(node, memory))

	// The changes gave fault 48 seq 4 and the memory fault seq 5 in their places. So the order of the object is not
	// the order of seq. The second memory event cleared the force flag, so an override object with no flag stays.
	object := get(t, node)

	var order []int64

	for _, check := range object.Spec.Checks {
		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				order = append(order, fault.Seq)
			}
		}
	}

	require.Equal(t, []int64{4, 2, 5}, order)
	require.Equal(t, map[string]any{},
		lookup(rawObject(t, node), "spec.checks.1.devices.0.faults.0.quarantineOverrides"))

	store := contractStore(t, testConfig)
	contractWatch(t, store)
	v := contractView(t, store, node)

	assert.Equal(t, node, v.Node)
	assert.Equal(t, string(nodeUID), v.NodeUID)
	assert.Equal(t, string(object.UID), v.ID)
	assert.Equal(t, datastore.OrderKey(5), v.Latest)
	assert.Nil(t, v.Quarantine)
	assert.Nil(t, v.Drain)
	assert.Nil(t, v.Remediation)

	// event returns a fault of the XID check entry with every stored field.
	event := func(seq int64, code string, a protos.RecommendedAction, fatal bool) *protos.HealthEvent {
		return &protos.HealthEvent{
			Id: fmt.Sprintf("%s-%d", object.UID, seq), NodeName: node,
			Agent: "syslog-health-monitor", CheckName: "SysLogsXIDError", ComponentClass: "GPU", Version: 3,
			ErrorCode: []string{code}, IsFatal: fatal, RecommendedAction: a, CustomRecommendedAction: "contract-action",
			QuarantineOverrides: &protos.BehaviourOverrides{Force: true},
			DrainOverrides:      &protos.BehaviourOverrides{Skip: true},
			EntitiesImpacted:    []*protos.Entity{ent("GPU", "3"), ent("PCI", "0002:00:03")},
			Metadata:            map[string]string{"creator_id": "operator-1", "maintenanceRequestName": "mr-1"},
			GeneratedTimestamp:  timestamppb.New(generated),
			ProcessingStrategy:  protos.ProcessingStrategy_EXECUTE_REMEDIATION,
		}
	}
	want := []datastore.NodeFault{
		{Order: 4, Event: event(4, "48", protos.RecommendedAction_RESTART_BM, true)},
		{Order: 2, Event: event(2, "64", protos.RecommendedAction_COMPONENT_RESET, false)},
		{Order: 5, Event: &protos.HealthEvent{
			Id: fmt.Sprintf("%s-5", object.UID), NodeName: node,
			Agent: "gpu-health-monitor", CheckName: "GpuMemWatch", ComponentClass: "GPU", Version: 1, IsFatal: true,
			GeneratedTimestamp: timestamppb.New(generated.Add(time.Second)),
			ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
		}},
	}

	require.Len(t, v.Faults, len(want))

	for i := range want {
		assert.Equal(t, want[i].Order, v.Faults[i].Order, "fault %d", i)
		assert.True(t, proto.Equal(want[i].Event, v.Faults[i].Event), "fault %d\nwant %v\ngot  %v", i,
			want[i].Event, v.Faults[i].Event)
	}

	memoryEvent := v.Faults[2].Event
	assert.Nil(t, memoryEvent.GetErrorCode())
	assert.Nil(t, memoryEvent.GetEntitiesImpacted())
	assert.Nil(t, memoryEvent.GetMetadata())
	assert.Nil(t, memoryEvent.GetQuarantineOverrides(), "an override object with no flag gives nil")

	started := time.Date(2026, time.September, 16, 12, 40, 1, 123456000, time.UTC)
	finished := started.Add(time.Minute)
	finishedAt := metav1.NewMicroTime(finished)
	gpu := &v1alpha1.Entity{Type: "GPU", Value: "3"}

	contractPatchStatus(t, node, map[string]any{
		"faultQuarantine": contractSection(2, v1alpha1.QuarantineStateQuarantined, 1),
		"nodeDrainer": v1alpha1.NodeDrainerStatus{
			Session: 2, Method: "BuiltIn", RuleSet: "gpu", ReportAgainUpTo: 2,
			Drains: []v1alpha1.DrainRecord{
				{Scope: gpu, State: v1alpha1.RecordStateSucceeded, Faults: []int64{2, 4},
					StartedAt: metav1.NewMicroTime(started), FinishedAt: &finishedAt, Request: "drain-1", DryRun: true},
				{State: v1alpha1.RecordStateRunning, Faults: []int64{5}, StartedAt: metav1.NewMicroTime(finished)},
			},
			Skipped: []int64{3}, Stopped: []int64{1},
		},
		"faultRemediation": v1alpha1.FaultRemediationStatus{
			Session: 2, ReportAgainUpTo: 3,
			Remediations: []v1alpha1.RemediationRecord{
				{Target: gpu, Action: "COMPONENT_RESET", RuleSet: "gpu", Fault: 4, StartedSeq: 5,
					State: v1alpha1.RecordStateRunning, Request: "maintenance-1", DryRun: true},
				{Action: "RESTART_BM", Fault: 2, StartedSeq: 4, State: v1alpha1.RecordStatePending},
			},
			Stopped: []int64{5},
		},
	})

	v = contractView(t, store, node)

	require.NotNil(t, v.Drain)

	for i := range v.Drain.Drains {
		// Compare the instants: a decoded time can have another location.
		r := &v.Drain.Drains[i]
		r.StartedAt, r.FinishedAt = r.StartedAt.UTC(), r.FinishedAt.UTC()
	}

	entity := &datastore.Entity{EntityType: "GPU", EntityValue: "3"}

	assert.Equal(t, &datastore.QuarantineStatus{Session: 2, State: datastore.QuarantineStateQuarantined,
		ReportAgainUpTo: 1}, v.Quarantine)
	assert.Equal(t, &datastore.DrainStatus{
		Session: 2, Method: "BuiltIn", RuleSet: "gpu", ReportAgainUpTo: 2,
		Drains: []datastore.DrainRecord{
			{Scope: entity, State: datastore.RecordStateSucceeded, Faults: []datastore.OrderKey{2, 4},
				StartedAt: started, FinishedAt: finished, Request: "drain-1", DryRun: true},
			{State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{5}, StartedAt: finished},
		},
		Skipped: []datastore.OrderKey{3}, Stopped: []datastore.OrderKey{1},
	}, v.Drain)
	assert.Equal(t, &datastore.RemediationStatus{
		Session: 2, ReportAgainUpTo: 3,
		Remediations: []datastore.RemediationRecord{
			{Target: entity, Action: "COMPONENT_RESET", RuleSet: "gpu", Fault: 4, Started: 5,
				State: datastore.RecordStateRunning, Request: "maintenance-1", DryRun: true},
			{Action: "RESTART_BM", Fault: 2, Started: 4, State: datastore.RecordStatePending},
		},
		Stopped: []datastore.OrderKey{5},
	}, v.Remediation)
}

// View fails with ErrNotSynced until Watch returns, also for a node with no object. A nil view means that the
// node has no object. Before the sync, such a view can release a node that still has faults.
func TestView_BeforeWatch_ReturnsErrNotSynced(t *testing.T) {
	withObject := contractNode(t, nil)
	withoutObject, _ := newNode(t)
	store := contractStore(t, testConfig)

	for _, node := range []string{withObject, withoutObject} {
		v, err := store.View(t.Context(), node)
		require.ErrorIs(t, err, datastore.ErrNotSynced, node)
		assert.Nil(t, v, node)
	}

	contractWatch(t, store)

	v, err := store.View(t.Context(), withObject)
	require.NoError(t, err)
	assert.NotNil(t, v, "View answers when Watch returns")
}

// After the sync, View returns nil and no error for a node with no object. This is also true after a delete of
// an object that this store wrote.
func TestView_NoObject_ReturnsNil(t *testing.T) {
	withoutObject, _ := newNode(t)
	store := contractStore(t, testConfig)
	log := contractWatch(t, store)

	for _, node := range []string{withoutObject, "contract-no-node"} {
		v, err := store.View(t.Context(), node)
		require.NoError(t, err, node)
		assert.Nil(t, v, node)
	}

	// The case reads View again only after Watch sends the node for the delete. So View never finds the write of
	// the store in the cache before the delete.
	deleted := contractNode(t, nil)
	v := contractView(t, store, deleted)
	log.sent(t, 0, deleted)
	require.NoError(t, contractStart(false)(t.Context(), store, v))

	mark := log.mark()
	require.NoError(t, testClient.Delete(t.Context(), get(t, deleted)))
	log.sent(t, mark, deleted)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		v, err := store.View(t.Context(), deleted)
		require.NoError(c, err)
		assert.Nil(c, v)
	}, contractWait, contractTick, "View of a deleted object")
}

// Watch returns when View can answer for each object. It first sends the node of each object, and then the
// nodes of later changes.
func TestWatch_ExistingObjects_AreSentFirst(t *testing.T) {
	first, _ := newNode(t)
	second, _ := newNode(t)
	w, _ := newTestWriter()
	apply(t, w, 1, unhealthy(first), unhealthy(second, codes("64")))

	store := contractStore(t, testConfig)
	log := contractWatch(t, store)

	for _, node := range []string{first, second} {
		v, err := store.View(t.Context(), node)
		require.NoError(t, err, node)
		require.NotNil(t, v, node)
		assert.Equal(t, get(t, node).ResourceVersion, v.Version, node)
	}

	later, _ := newNode(t)
	apply(t, w, 1, unhealthy(later))
	log.sent(t, 0, later)

	names := log.since(0)
	before := names[:slices.Index(names, later)]
	assert.Contains(t, before, first)
	assert.Contains(t, before, second)
}

// Each change of an input of fault-quarantine sends the node. A fault that opens, changes or clears is such a
// change. So are a delete, a new object with the same name, and an operator who removes a fault and keeps
// spec.seq.
func TestWatch_InputChanges_SendTheNode(t *testing.T) {
	store := contractStore(t, testConfig)
	log := contractWatch(t, store)

	// A step changes an input on node. Each step has a new connection of the writer, so the writer reads the
	// object again.
	type step func(t *testing.T, w *Writer, conn uint64, node string)

	open := func(t *testing.T, w *Writer, conn uint64, node string) {
		apply(t, w, conn, unhealthy(node, codes("48", "64")))
	}
	deleteObject := func(t *testing.T, _ *Writer, _ uint64, node string) {
		require.NoError(t, testClient.Delete(t.Context(), get(t, node)))
	}
	removeFault := func(t *testing.T, _ *Writer, _ uint64, node string) {
		object := get(t, node)
		seq := object.Spec.Seq
		remove := []byte(`[{"op":"remove","path":"/spec/checks/0/devices/0/faults/1"}]`)
		require.NoError(t, testClient.Patch(t.Context(), object, client.RawPatch(types.JSONPatchType, remove)))
		require.Equal(t, seq, object.Spec.Seq)
	}

	tests := []struct {
		name  string
		steps []step
	}{
		{name: "fault opens", steps: []step{open}},
		{name: "fault changes", steps: []step{open, func(t *testing.T, w *Writer, conn uint64, node string) {
			apply(t, w, conn, unhealthy(node, codes("48"), action(protos.RecommendedAction_RESTART_BM)))
		}}},
		{name: "fault clears", steps: []step{open, func(t *testing.T, w *Writer, conn uint64, node string) {
			apply(t, w, conn, healthy(node, codes("48")))
		}}},
		{name: "object deleted", steps: []step{open, deleteObject}},
		{name: "object created again with a new UID", steps: []step{open, deleteObject, open}},
		{name: "operator removes a fault and keeps spec.seq", steps: []step{open, removeFault}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			for i, step := range tt.steps {
				mark := log.mark()
				step(t, w, uint64(i+1), node)
				log.sent(t, mark, node)
			}
		})
	}
}

// A write to status alone is no input of fault-quarantine. So its own record and a write of node-drainer never
// send the node. A later change of spec still sends it.
func TestWatch_StatusOnlyWrite_NeverSendsTheNode(t *testing.T) {
	store := contractStore(t, testConfig)
	log := contractWatch(t, store)

	tests := []struct {
		name  string
		write func(t *testing.T, node string)
	}{
		{name: "record of fault-quarantine", write: func(t *testing.T, node string) {
			require.NoError(t, contractStart(false)(t.Context(), store, contractView(t, store, node)))
		}},
		{name: "write of node-drainer", write: func(t *testing.T, node string) {
			contractPatchStatus(t, node, map[string]any{
				"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, ReportAgainUpTo: 1},
			})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			mark := log.mark()
			apply(t, w, 1, unhealthy(node))
			log.sent(t, mark, node)

			mark = log.mark()
			tt.write(t, node)
			require.Never(t, func() bool { return slices.Contains(log.since(mark), node) }, contractNever,
				contractTick, "a write to status alone sends the node")

			apply(t, w, 1, unhealthy(node, codes("64")))
			log.sent(t, mark, node)
		})
	}
}

// The channel closes after ctx ends, also when a name waits for the consumer.
func TestWatch_ContextEnds_ClosesTheChannel(t *testing.T) {
	contractNode(t, nil)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	nodes, err := contractStore(t, testConfig).Watch(ctx)
	require.NoError(t, err)

	cancel()

	require.Eventually(t, func() bool {
		for {
			select {
			case _, open := <-nodes:
				if !open {
					return true
				}
			default:
				return false
			}
		}
	}, contractWait, contractTick, "the channel closes after ctx ends")
}

// A second call of Watch fails, and the first watch still sends changes.
func TestWatch_SecondCall_ReturnsError(t *testing.T) {
	store := contractStore(t, testConfig)
	log := contractWatch(t, store)

	nodes, err := store.Watch(t.Context())
	require.Error(t, err)
	assert.Nil(t, nodes)

	node, _ := newNode(t)
	w, _ := newTestWriter()
	mark := log.mark()
	apply(t, w, 1, unhealthy(node))
	log.sent(t, mark, node)
}

// Watch checks only the CRD fields that fault-quarantine writes, which are the fields of its own section. helm
// upgrade does not update CRDs, so the installed CRD can be older than the module. A field that the section of
// node-drainer misses does not stop Watch: fault-quarantine only reads it, and a missing field reads as zero. The
// error of Watch tells the operator to apply the CRDs of the chart. After a failed Watch, View still returns
// ErrNotSynced.
func TestWatch_OlderCRD_FailsOnlyForAFieldThatTheConsumerWrites(t *testing.T) {
	tests := []struct {
		name           string
		section, field string
		// wantErr is a part of the error of Watch, empty when Watch works.
		wantErr string
	}{
		{name: "field of fault-quarantine", section: "faultQuarantine", field: "state",
			wantErr: "no field status.faultQuarantine.state: apply the CRDs of the chart"},
		{name: "field of node-drainer", section: "nodeDrainer", field: "method"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := contractStore(t, contractOlderCRD(tt.section, tt.field))

			if tt.wantErr == "" {
				contractWatch(t, store)

				return
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			nodes, err := store.Watch(ctx)
			require.ErrorContains(t, err, tt.wantErr)
			assert.Nil(t, nodes)

			_, err = store.View(t.Context(), "contract-no-node")
			require.ErrorIs(t, err, datastore.ErrNotSynced)
		})
	}
}

// RecordQuarantine starts the next session: Quarantined, or WouldQuarantine in dry run. The report-again request
// and endedUpTo stay.
func TestRecordQuarantine_Sections_WriteTheNextSession(t *testing.T) {
	contractRunWrites(t, []contractWrite{
		{name: "no section", write: contractStart(false),
			want: contractSection(1, v1alpha1.QuarantineStateQuarantined, 0)},
		{name: "no section, dry run", write: contractStart(true),
			want: contractSection(1, v1alpha1.QuarantineStateWouldQuarantine, 0)},
		{name: "after a release", seed: contractEnded(contractSection(2, v1alpha1.QuarantineStateReleased, 2), 3),
			write: contractStart(false), want: contractEnded(contractSection(3, v1alpha1.QuarantineStateQuarantined, 2), 3)},
		{name: "after a cancel, dry run", seed: contractSection(2, v1alpha1.QuarantineStateCancelled, 3),
			write: contractStart(true), want: contractSection(3, v1alpha1.QuarantineStateWouldQuarantine, 3)},
		{name: "after a report-again request alone", seed: contractSection(0, "", 3),
			write: contractStart(false), want: contractSection(1, v1alpha1.QuarantineStateQuarantined, 3)},
	})
}

// RecordRelease ends the session that holds the node, with the same request. A cancel also sets the request to
// Latest. A cancel when no session holds the node takes the next session number. So the end state of the earlier
// session stays. Each record of a session end sets endedUpTo to Latest.
func TestRecordRelease_Sections_EndOrCancelTheSession(t *testing.T) {
	contractRunWrites(t, []contractWrite{
		{name: "holding session ends", seed: contractSection(2, v1alpha1.QuarantineStateQuarantined, 1),
			write: contractRelease(false), want: contractEnded(contractSection(2, v1alpha1.QuarantineStateReleased, 1), 3)},
		{name: "holding session is cancelled", seed: contractSection(2, v1alpha1.QuarantineStateQuarantined, 1),
			write: contractRelease(true), want: contractEnded(contractSection(2, v1alpha1.QuarantineStateCancelled, 3), 3)},
		{name: "dry-run session is cancelled", seed: contractSection(2, v1alpha1.QuarantineStateWouldQuarantine, 1),
			write: contractRelease(true), want: contractEnded(contractSection(2, v1alpha1.QuarantineStateCancelled, 3), 3)},
		{name: "cancel after a release takes the next session",
			seed:  contractEnded(contractSection(2, v1alpha1.QuarantineStateReleased, 1), 2),
			write: contractRelease(true), want: contractEnded(contractSection(3, v1alpha1.QuarantineStateCancelled, 3), 3)},
		{name: "cancel after a cancel takes the next session",
			seed:  contractEnded(contractSection(2, v1alpha1.QuarantineStateCancelled, 2), 2),
			write: contractRelease(true), want: contractEnded(contractSection(3, v1alpha1.QuarantineStateCancelled, 3), 3)},
		{name: "cancel with no section takes session 1", write: contractRelease(true),
			want: contractEnded(contractSection(1, v1alpha1.QuarantineStateCancelled, 3), 3)},
	})
}

// RequestReportAgain sets the request to upTo, not to Latest. It never lowers the request, and it refuses a
// value above Latest.
func TestRequestReportAgain_UpTo_RaisesTheRequestOnly(t *testing.T) {
	contractRunWrites(t, []contractWrite{
		{name: "upTo below Latest", seed: contractSection(1, v1alpha1.QuarantineStateQuarantined, 1),
			write: contractRequest(2), want: contractSection(1, v1alpha1.QuarantineStateQuarantined, 2)},
		{name: "no section", write: contractRequest(3), want: contractSection(0, "", 3)},
		{name: "at the request", seed: contractSection(1, v1alpha1.QuarantineStateQuarantined, 2),
			write: contractRequest(2)},
		{name: "below the request", seed: contractSection(1, v1alpha1.QuarantineStateQuarantined, 2),
			write: contractRequest(1)},
		{name: "above Latest", seed: contractSection(1, v1alpha1.QuarantineStateQuarantined, 1),
			write: contractRequest(4), wantErr: true},
	})
}

// Each write fails with ErrViewChanged when anything wrote the object after the view, or deleted it. The failed
// write writes nothing and creates no object. Each write also fails with no view.
func TestWrites_StaleView_ReturnErrViewChanged(t *testing.T) {
	store := contractStore(t, testConfig)
	contractWatch(t, store)

	holding := contractSection(1, v1alpha1.QuarantineStateQuarantined, 0)
	writes := []struct {
		name  string
		seed  *v1alpha1.FaultQuarantineStatus
		write contractWriteFunc
	}{
		{name: "RecordQuarantine", write: contractStart(false)},
		{name: "RecordRelease", seed: holding, write: contractRelease(false)},
		{name: "RecordRelease of a cancel", seed: holding, write: contractRelease(true)},
		{name: "RequestReportAgain", seed: holding, write: contractRequest(3)},
	}
	changes := []struct {
		name string
		// change writes or deletes the object of node after the view v. write is the write of the case.
		change func(t *testing.T, node string, v *datastore.NodeView, write contractWriteFunc)
	}{
		{name: "connector write", change: func(t *testing.T, node string, _ *datastore.NodeView, _ contractWriteFunc) {
			w, _ := newTestWriter()
			apply(t, w, 1, unhealthy(node, codes("d")))
		}},
		{name: "node-drainer write", change: func(t *testing.T, node string, _ *datastore.NodeView,
			_ contractWriteFunc) {
			contractPatchStatus(t, node, map[string]any{
				"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, ReportAgainUpTo: 1},
			})
		}},
		{name: "write with a copy of the view", change: func(t *testing.T, _ string, v *datastore.NodeView,
			write contractWriteFunc) {
			other := *v

			if v.Quarantine != nil {
				section := *v.Quarantine
				other.Quarantine = &section
			}

			require.NoError(t, write(t.Context(), store, &other))
		}},
		{name: "delete", change: func(t *testing.T, node string, _ *datastore.NodeView, _ contractWriteFunc) {
			require.NoError(t, testClient.Delete(t.Context(), get(t, node)))
		}},
	}

	for _, write := range writes {
		for _, change := range changes {
			t.Run(write.name+" after "+change.name, func(t *testing.T) {
				node := contractNode(t, write.seed)
				v := contractView(t, store, node)
				change.change(t, node, v, write.write)

				// version returns the stored resourceVersion, or "" when the object does not exist.
				version := func() string {
					object := &v1alpha1.NodeHealth{}
					require.NoError(t, client.IgnoreNotFound(testClient.Get(t.Context(), client.ObjectKey{Name: node},
						object)))

					return object.ResourceVersion
				}
				before := version()

				require.ErrorIs(t, write.write(t.Context(), store, v), datastore.ErrViewChanged)
				assert.Equal(t, before, version(), "the failed write writes nothing")
			})
		}
	}

	t.Run("no view", func(t *testing.T) {
		for _, write := range writes {
			assert.Error(t, write.write(t.Context(), store, nil), write.name)
		}
	})
}

// Recheck reads the object from the API server. It accepts a view that only a write to a status section made older.
// It returns ErrViewChanged after a write of the connector, a clear included, after a hand edit of spec that keeps
// spec.seq, and for an object that is gone or that the connector created again.
func TestRecheck_ConnectorWrites_ReturnErrViewChanged(t *testing.T) {
	store := contractStore(t, testConfig)
	contractWatch(t, store)

	tests := []struct {
		name    string
		change  func(t *testing.T, node string) // writes or deletes the object of node after the view
		changed bool
	}{
		{name: "no write", change: func(*testing.T, string) {}},
		{name: "node-drainer write", change: func(t *testing.T, node string) {
			contractPatchStatus(t, node, map[string]any{
				"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, ReportAgainUpTo: 1},
			})
		}},
		{name: "connector write of a fault", changed: true, change: func(t *testing.T, node string) {
			w, _ := newTestWriter()
			apply(t, w, 1, unhealthy(node, codes("d")))
		}},
		{name: "connector write of a clear", changed: true, change: func(t *testing.T, node string) {
			w, _ := newTestWriter()
			apply(t, w, 1, healthy(node, codes("a", "b", "c")))
		}},
		{name: "a hand edit of spec that keeps spec.seq", changed: true, change: func(t *testing.T, node string) {
			object := get(t, node)
			object.Spec.Checks = nil
			require.NoError(t, testClient.Update(t.Context(), object))
		}},
		{name: "delete", changed: true, change: func(t *testing.T, node string) {
			require.NoError(t, testClient.Delete(t.Context(), get(t, node)))
		}},
		{name: "a new object", changed: true, change: func(t *testing.T, node string) {
			require.NoError(t, testClient.Delete(t.Context(), get(t, node)))

			w, _ := newTestWriter()
			apply(t, w, 1, unhealthy(node, codes("a", "b", "c")))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := contractNode(t, nil)
			v := contractView(t, store, node)
			tt.change(t, node)

			err := store.Recheck(t.Context(), v)
			if tt.changed {
				require.ErrorIs(t, err, datastore.ErrViewChanged)

				return
			}

			require.NoError(t, err)
		})
	}

	t.Run("no view", func(t *testing.T) {
		assert.Error(t, store.Recheck(t.Context(), nil))
	})
}

// A write of fault-quarantine changes only the known fields of its own section. A field of a newer release in
// the section, spec, the generation and the sections of the other consumers stay as they are.
func TestWrites_FieldsOfANewerRelease_StayAndGenerationDoesNotChange(t *testing.T) {
	node := contractNode(t, nil)
	started := metav1.NewMicroTime(time.Date(2026, time.September, 16, 12, 39, 58, 270113000, time.UTC))
	finished := metav1.NewMicroTime(started.Add(time.Minute))
	gpu := &v1alpha1.Entity{Type: "GPU", Value: "3"}

	contractPatchStatus(t, node, map[string]any{
		"faultQuarantine": map[string]any{"session": 1, "state": "Released", "reportAgainUpTo": 1, "future": "kept"},
		"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, Method: "BuiltIn", ReportAgainUpTo: 1,
			Drains: []v1alpha1.DrainRecord{{Scope: gpu, State: v1alpha1.RecordStateSucceeded, Faults: []int64{1},
				StartedAt: started, FinishedAt: &finished}},
			Skipped: []int64{2}, Stopped: []int64{3}},
		"faultRemediation": v1alpha1.FaultRemediationStatus{Session: 1, ReportAgainUpTo: 1,
			Remediations: []v1alpha1.RemediationRecord{{Target: gpu, Action: "COMPONENT_RESET", Fault: 1,
				StartedSeq: 2, State: v1alpha1.RecordStateRunning, Request: "maintenance-1"}},
			Stopped: []int64{2}},
	})

	before := rawObject(t, node)
	store := contractStore(t, testConfig)
	contractWatch(t, store)
	v := contractView(t, store, node)

	for _, write := range contractEveryWrite {
		require.NoError(t, write.write(t.Context(), store, v), write.name)

		after := rawObject(t, node)
		assert.Equal(t, "kept", lookup(after, "status.faultQuarantine.future"), write.name)

		for _, path := range []string{"spec", "metadata.generation", "status.nodeDrainer", "status.faultRemediation"} {
			assert.Equal(t, lookup(before, path), lookup(after, path), "%s: %s", write.name, path)
		}
	}

	assert.Equal(t, contractEnded(contractSection(3, v1alpha1.QuarantineStateReleased, 3), 3),
		get(t, node).Status.FaultQuarantine)
}

// The node store works with only these rules: get, list and watch on NodeHealth objects, patch on their status, and
// get on the NodeHealth CRD. The RBAC rules of fault-quarantine in Kubernetes mode come from this test.
func TestNodeStore_OnlyTheNeededRules_WatchesViewsAndWrites(t *testing.T) {
	const user = "contract-fault-quarantine"

	group := v1alpha1.GroupVersion.Group
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{group}, Resources: []string{"nodehealths"}, Verbs: []string{"get", "list", "watch"}},
			{APIGroups: []string{group}, Resources: []string{"nodehealths/status"}, Verbs: []string{"patch"}},
			{APIGroups: []string{apiextensionsv1.GroupName}, Resources: []string{"customresourcedefinitions"},
				ResourceNames: []string{CRDName}, Verbs: []string{"get"}},
		},
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: user},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}

	require.NoError(t, testClient.Create(t.Context(), role))
	require.NoError(t, testClient.Create(t.Context(), binding))
	deleteAtEnd(t, binding, role)

	// The authorizer reads the roles from a cache. Wait until it allows the rules.
	require.Eventually(t, func() bool {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User: user, ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb: "get", Group: apiextensionsv1.GroupName, Resource: "customresourcedefinitions", Name: CRDName,
			},
		}}

		return testClient.Create(t.Context(), review) == nil && review.Status.Allowed
	}, contractWait, contractTick, "the authorizer allows the rules of %s", user)

	authenticated, err := testEnv.AddUser(envtest.User{Name: user}, nil)
	require.NoError(t, err)

	node := contractNode(t, nil)
	store := contractStore(t, authenticated.Config())
	log := contractWatch(t, store)
	v := contractView(t, store, node)
	require.NoError(t, store.Recheck(t.Context(), v))

	for _, write := range contractEveryWrite {
		require.NoError(t, write.write(t.Context(), store, v), write.name)
	}

	assert.Equal(t, contractEnded(contractSection(2, v1alpha1.QuarantineStateReleased, 3), 3),
		get(t, node).Status.FaultQuarantine)

	w, _ := newTestWriter()
	mark := log.mark()
	apply(t, w, 1, unhealthy(node, codes("d")))
	log.sent(t, mark, node)
}
