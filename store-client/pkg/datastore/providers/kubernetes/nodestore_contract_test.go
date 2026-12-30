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
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// This file holds the contract cases of the NodeStores of fault-quarantine, node-drainer and fault-remediation
// (ADR-067). The cases use only the methods of datastore.NodeStore. The Writer of the platform connector and raw
// writes to the API server make the state of each case.

const (
	// contractWait is the longest wait for the node store or the API server.
	contractWait = 30 * time.Second
	// contractNever is how long a case checks that Watch does not send a node. The watch of envtest sends a
	// change in milliseconds.
	contractNever = 2 * time.Second
	// contractTick is the time between two checks of a wait.
	contractTick = 10 * time.Millisecond
)

// contractConsumers are the consumers of a NodeStore.
var contractConsumers = []datastore.Consumer{
	datastore.ConsumerFaultQuarantine, datastore.ConsumerNodeDrainer, datastore.ConsumerFaultRemediation,
}

// contractStoreOf returns a new node store of consumer. A module builds it in the same way, from its own client
// configuration cfg.
func contractStoreOf(t *testing.T, cfg *rest.Config, consumer datastore.Consumer) datastore.NodeStore {
	t.Helper()

	ds, err := NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{
		Provider: datastore.ProviderKubernetes, RESTConfig: cfg,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ds.Close(context.Background())) })

	return ds.NodeStore(consumer)
}

// contractStore returns a new node store of fault-quarantine.
func contractStore(t *testing.T, cfg *rest.Config) datastore.NodeStore {
	t.Helper()

	return contractStoreOf(t, cfg, datastore.ConsumerFaultQuarantine)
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

// contractNamedWrite is a write with the name of its write method.
type contractNamedWrite struct {
	name  string
	write contractWriteFunc
}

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

func contractDrain(d datastore.DrainStatus) contractWriteFunc {
	return func(ctx context.Context, store datastore.NodeStore, v *datastore.NodeView) error {
		return store.RecordDrain(ctx, v, d)
	}
}

func contractRemediation(r datastore.RemediationStatus) contractWriteFunc {
	return func(ctx context.Context, store datastore.NodeStore, v *datastore.NodeView) error {
		return store.RecordRemediation(ctx, v, r)
	}
}

// contractEveryWrite calls each write method once, in an order that fault-quarantine can use. The report-again
// request of the section must be below 2 before the first write.
var contractEveryWrite = []contractNamedWrite{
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

// contractReader reads the section of node-drainer or fault-remediation in a stored object and in a view.
type contractReader struct {
	stored func(*v1alpha1.NodeHealth) any
	viewed func(*datastore.NodeView) any
}

var (
	contractDrainReader = contractReader{
		stored: func(object *v1alpha1.NodeHealth) any { return object.Status.NodeDrainer },
		viewed: func(v *datastore.NodeView) any { return v.Drain },
	}
	contractRemediationReader = contractReader{
		stored: func(object *v1alpha1.NodeHealth) any { return object.Status.FaultRemediation },
		viewed: func(v *datastore.NodeView) any { return v.Remediation },
	}
)

// contractSectionWrite is one case of a write of the section of node-drainer or fault-remediation, on an object with
// the faults a, b and c. Their seq numbers are 1 to 3, so Latest is 3.
type contractSectionWrite struct {
	name string
	// clear holds the error codes of the faults that clear before the view, so their seq numbers are not open. The
	// clear takes seq 4, which is then Latest.
	clear []string
	// seed holds sections of status before the write, nil for no section.
	seed  map[string]any
	write contractWriteFunc
	// want is the stored section after the write. It is nil when the write must fail with no write.
	want any
	// refusedByCRD is true when a rule of the CRD refuses the write. Then the store can send the write, and the API
	// server refuses it. The store must refuse each other failed write before it sends a request.
	refusedByCRD bool
}

// contractRunSectionWrites runs each case on a new node with one store of consumer. It checks the stored section of
// consumer. It also checks that the view has the version of the object and the section that a second store reads, as
// after a restart. A failed write changes neither the object nor the view, and the view stays current.
func contractRunSectionWrites(t *testing.T, consumer datastore.Consumer, reader contractReader,
	tests []contractSectionWrite,
) {
	t.Helper()

	// The counter shows each write that the store sends to the API server.
	requests := &testutils.Faults{Path: "/apis/" + v1alpha1.GroupVersion.String() + "/nodehealths"}
	cfg := rest.CopyConfig(testConfig)
	cfg.Wrap(requests.Wrap)

	store := contractStoreOf(t, cfg, consumer)
	contractWatch(t, store)

	restarted := contractStoreOf(t, testConfig, consumer)
	contractWatch(t, restarted)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := contractNode(t, nil)

			if len(tt.clear) > 0 {
				w, _ := newTestWriter()
				apply(t, w, 1, healthy(node, codes(tt.clear...)))
			}

			if tt.seed != nil {
				contractPatchStatus(t, node, tt.seed)
			}

			v := contractView(t, store, node)
			version, patches := v.Version, requests.Count(http.MethodPatch)

			err := tt.write(t.Context(), store, v)
			object := get(t, node)

			if tt.want == nil {
				require.Error(t, err)
				assert.NotErrorIs(t, err, datastore.ErrViewChanged, "the view is current")
				assert.Equal(t, version, object.ResourceVersion, "no write")

				if !tt.refusedByCRD {
					assert.Equal(t, patches, requests.Count(http.MethodPatch), "no request to the API server")
				}
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, reader.stored(object), "the stored section")
			}

			assert.Equal(t, object.ResourceVersion, v.Version, "the version of the view")
			assert.Equal(t, reader.viewed(contractView(t, restarted, node)), reader.viewed(v),
				"the view has the stored section")

			// View of the store never shows a state that is older than the last write of the store.
			current, err := store.View(t.Context(), node)
			require.NoError(t, err)
			require.NotNil(t, current)
			assert.Equal(t, v.Version, current.Version, "View shows the last write of the store")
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
					StartedAt: metav1.NewMicroTime(started), FinishedAt: &finishedAt, Request: "drain-1", Force: true,
					DryRun: true},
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
				StartedAt: started, FinishedAt: finished, Request: "drain-1", Force: true, DryRun: true},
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

// A write to a section of status sends the node only to the consumers that read the section (ADR-067, "How the
// consumers reconcile a node"). node-drainer reads the section of fault-quarantine. fault-remediation reads the
// sections of fault-quarantine and node-drainer. Each change of such a section sends the node, also a change with
// the same session number, such as the end of a session. A write of a consumer to its own section never sends the
// node to that consumer. A later change of spec still sends the node.
func TestWatch_SectionWrites_SendOnlyToTheirReaders(t *testing.T) {
	started := metav1.NewMicroTime(time.Date(2026, time.September, 16, 12, 40, 1, 123456000, time.UTC))
	quarantine := map[string]any{"faultQuarantine": contractSection(1, v1alpha1.QuarantineStateQuarantined, 0)}
	release := map[string]any{"faultQuarantine": contractSection(1, v1alpha1.QuarantineStateReleased, 0)}
	drain := map[string]any{"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, ReportAgainUpTo: 1}}
	drained := map[string]any{"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, ReportAgainUpTo: 1,
		Drains: []v1alpha1.DrainRecord{{State: v1alpha1.RecordStateSucceeded, Faults: []int64{1}, StartedAt: started}}}}
	remediation := map[string]any{"faultRemediation": v1alpha1.FaultRemediationStatus{Session: 1, ReportAgainUpTo: 1}}

	tests := []struct {
		consumer datastore.Consumer
		// sends are writes of the other consumers that send the node, in order.
		sends []map[string]any
		// own is a write of the consumer to its own section, and never are writes of the other consumers. None of
		// them sends the node.
		own   contractWriteFunc
		never []map[string]any
	}{
		{consumer: datastore.ConsumerFaultQuarantine, own: contractStart(false),
			never: []map[string]any{drain, remediation}},
		{consumer: datastore.ConsumerNodeDrainer, sends: []map[string]any{quarantine, release},
			own: contractDrain(datastore.DrainStatus{Session: 1}), never: []map[string]any{remediation}},
		{consumer: datastore.ConsumerFaultRemediation, sends: []map[string]any{quarantine, drain, drained, release},
			own: contractRemediation(datastore.RemediationStatus{Session: 1})},
	}
	for _, tt := range tests {
		t.Run(string(tt.consumer), func(t *testing.T) {
			store := contractStoreOf(t, testConfig, tt.consumer)
			log := contractWatch(t, store)
			node, _ := newNode(t)
			w, _ := newTestWriter()

			mark := log.mark()
			apply(t, w, 1, unhealthy(node))
			log.sent(t, mark, node)

			for _, status := range tt.sends {
				mark = log.mark()
				contractPatchStatus(t, node, status)
				log.sent(t, mark, node)
			}

			mark = log.mark()
			require.NoError(t, tt.own(t.Context(), store, contractView(t, store, node)))

			for _, status := range tt.never {
				contractPatchStatus(t, node, status)
			}

			require.Never(t, func() bool { return slices.Contains(log.since(mark), node) }, contractNever,
				contractTick, "Watch sends the node for a write that is no input of the consumer")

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

// Watch checks only the CRD fields that the consumer writes, which are the fields of its own section. helm upgrade
// does not update CRDs, so the installed CRD can be older than the module. A field that the section of another
// consumer misses does not stop Watch: the consumer only reads it, and a missing field reads as zero. The error of
// Watch tells the operator to apply the CRDs of the chart. After a failed Watch, View still returns ErrNotSynced.
func TestWatch_OlderCRD_FailsOnlyForAFieldThatTheConsumerWrites(t *testing.T) {
	tests := []struct {
		section, field string
		// writer is the consumer that writes the field. Only its Watch fails.
		writer datastore.Consumer
	}{
		{section: "faultQuarantine", field: "state", writer: datastore.ConsumerFaultQuarantine},
		{section: "nodeDrainer", field: "method", writer: datastore.ConsumerNodeDrainer},
		{section: "faultRemediation", field: "reportAgainUpTo", writer: datastore.ConsumerFaultRemediation},
	}
	for _, tt := range tests {
		for _, consumer := range contractConsumers {
			t.Run(tt.section+"."+tt.field+" missing, "+string(consumer), func(t *testing.T) {
				store := contractStoreOf(t, contractOlderCRD(tt.section, tt.field), consumer)

				if consumer != tt.writer {
					contractWatch(t, store)

					return
				}

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				nodes, err := store.Watch(ctx)
				require.ErrorContains(t, err,
					"no field status."+tt.section+"."+tt.field+": apply the CRDs of the chart")
				assert.Nil(t, nodes)

				_, err = store.View(t.Context(), "contract-no-node")
				require.ErrorIs(t, err, datastore.ErrNotSynced)
			})
		}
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

// RecordDrain writes the whole section of node-drainer. It removes each field that the section does not set, so a
// reset to the next session removes the decisions of the earlier session. The write removes each seq that is not
// open from the faults of each record, from skipped and from stopped, and it keeps each record. The view then has the
// stored section, which can differ from the passed section.
//
// RecordDrain refuses a report-again request above Latest. The CRD refuses a lower session, and the store does not
// raise the value. Neither error is ErrViewChanged, because the view is current.
func TestRecordDrain_Sections_WriteTheWholeSection(t *testing.T) {
	started := time.Date(2026, time.September, 16, 12, 40, 1, 123456000, time.UTC)
	finished := started.Add(time.Minute + 531*time.Microsecond)
	// MicroTime decodes each time to the local zone, so the stored section has each time in time.Local.
	startedAt, finishedAt := metav1.NewMicroTime(started.Local()), metav1.NewMicroTime(finished.Local())
	gpu, crdGPU := &datastore.Entity{EntityType: "GPU", EntityValue: "3"}, &v1alpha1.Entity{Type: "GPU", Value: "3"}

	contractRunSectionWrites(t, datastore.ConsumerNodeDrainer, contractDrainReader, []contractSectionWrite{
		{
			name: "first write keeps each field and the microseconds of each time",
			write: contractDrain(datastore.DrainStatus{
				Session: 1, Method: "Custom", RuleSet: "gpu", ReportAgainUpTo: 3,
				Drains: []datastore.DrainRecord{
					{Scope: gpu, State: datastore.RecordStateSucceeded, Faults: []datastore.OrderKey{1, 3},
						StartedAt: started, FinishedAt: finished, Request: "drain-gpu-node-1", DryRun: true},
					{State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{2}, StartedAt: finished, Force: true},
				},
			}),
			want: &v1alpha1.NodeDrainerStatus{
				Session: 1, Method: "Custom", RuleSet: "gpu", ReportAgainUpTo: 3,
				Drains: []v1alpha1.DrainRecord{
					{Scope: crdGPU, State: v1alpha1.RecordStateSucceeded, Faults: []int64{1, 3},
						StartedAt: startedAt, FinishedAt: &finishedAt, Request: "drain-gpu-node-1", DryRun: true},
					{State: v1alpha1.RecordStateRunning, Faults: []int64{2}, StartedAt: finishedAt, Force: true},
				},
			},
		},
		{
			// Fault b cleared, so seq 2 is not open. The second record keeps no seq. The CRD type omits an empty
			// list, so the record has no faults key and the view has nil faults. The write also removes the stored
			// ruleSet and skipped, because it sets no ruleSet and no open seq in skipped.
			name: "seq that is not open leaves the lists and each record stays", clear: []string{"b"},
			seed: map[string]any{"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, RuleSet: "gpu", Skipped: []int64{2}}},
			write: contractDrain(datastore.DrainStatus{
				Session: 1, Method: "BuiltIn",
				Drains: []datastore.DrainRecord{
					{State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{1, 2}, StartedAt: started},
					{Scope: gpu, State: datastore.RecordStateSucceeded, Faults: []datastore.OrderKey{2},
						StartedAt: started, FinishedAt: finished},
				},
				Skipped: []datastore.OrderKey{2}, Stopped: []datastore.OrderKey{2, 3},
			}),
			want: &v1alpha1.NodeDrainerStatus{
				Session: 1, Method: "BuiltIn",
				Drains: []v1alpha1.DrainRecord{
					{State: v1alpha1.RecordStateRunning, Faults: []int64{1}, StartedAt: startedAt},
					{Scope: crdGPU, State: v1alpha1.RecordStateSucceeded, StartedAt: startedAt, FinishedAt: &finishedAt},
				},
				Stopped: []int64{3},
			},
		},
		{
			name: "reset to the next session removes the decisions and keeps the request",
			seed: map[string]any{"nodeDrainer": v1alpha1.NodeDrainerStatus{
				Session: 1, Method: "BuiltIn", RuleSet: "gpu", ReportAgainUpTo: 2,
				Drains: []v1alpha1.DrainRecord{{Scope: crdGPU, State: v1alpha1.RecordStateFailed, Faults: []int64{1},
					StartedAt: startedAt, FinishedAt: &finishedAt, Request: "drain-gpu-node-1"}},
				Skipped: []int64{2}, Stopped: []int64{3},
			}},
			write: contractDrain(datastore.DrainStatus{Session: 2, ReportAgainUpTo: 2}),
			want:  &v1alpha1.NodeDrainerStatus{Session: 2, ReportAgainUpTo: 2},
		},
		{
			name:  "report-again request above Latest",
			seed:  map[string]any{"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 1, ReportAgainUpTo: 1}},
			write: contractDrain(datastore.DrainStatus{Session: 1, ReportAgainUpTo: 4}),
		},
		{
			name:         "session below the stored session",
			seed:         map[string]any{"nodeDrainer": v1alpha1.NodeDrainerStatus{Session: 2, ReportAgainUpTo: 1}},
			write:        contractDrain(datastore.DrainStatus{Session: 1, ReportAgainUpTo: 1}),
			refusedByCRD: true,
		},
	})
}

// RecordRemediation writes the whole section of fault-remediation, as RecordDrain does for node-drainer. Started is
// stored as startedSeq, and Finished as finishedSeq. The write removes each seq that is not open from stopped only. A record keeps its fault, also
// when the fault is not open. The CRD refuses a lower report-again request, and the store does not raise the value.
func TestRecordRemediation_Sections_WriteTheWholeSection(t *testing.T) {
	gpu, crdGPU := &datastore.Entity{EntityType: "GPU", EntityValue: "3"}, &v1alpha1.Entity{Type: "GPU", Value: "3"}

	contractRunSectionWrites(t, datastore.ConsumerFaultRemediation, contractRemediationReader, []contractSectionWrite{
		{
			name: "first write keeps each field",
			write: contractRemediation(datastore.RemediationStatus{
				Session: 1, ReportAgainUpTo: 2,
				Remediations: []datastore.RemediationRecord{
					{Target: gpu, Action: "COMPONENT_RESET", RuleSet: "gpu", Fault: 1, Started: 3,
						State: datastore.RecordStateRunning, Request: "maintenance-gpu-node-1", DryRun: true},
					{Action: "RESTART_BM", Fault: 2, Started: 2, State: datastore.RecordStateSucceeded,
						Request: "maintenance-gpu-node-2", Escalated: true, Finished: 3},
					{Action: "RESTART_BM", Fault: 3, Started: 3, State: datastore.RecordStateFailed,
						Request: "maintenance-gpu-node-3", Finished: 3, RequestNotCreated: true},
				},
				Stopped: []datastore.OrderKey{3},
				Escalations: []datastore.Escalation{{FaultKey: "fault-b", Ladder: []string{"COMPONENT_RESET", "RESTART_BM"},
					Tier: 2, Request: "maintenance-gpu-node-2", Ended: true, DryRun: true}},
			}),
			want: &v1alpha1.FaultRemediationStatus{
				Session: 1, ReportAgainUpTo: 2,
				Remediations: []v1alpha1.RemediationRecord{
					{Target: crdGPU, Action: "COMPONENT_RESET", RuleSet: "gpu", Fault: 1, StartedSeq: 3,
						State: v1alpha1.RecordStateRunning, Request: "maintenance-gpu-node-1", DryRun: true},
					{Action: "RESTART_BM", Fault: 2, StartedSeq: 2, State: v1alpha1.RecordStateSucceeded,
						Request: "maintenance-gpu-node-2", Escalated: true, FinishedSeq: 3},
					{Action: "RESTART_BM", Fault: 3, StartedSeq: 3, State: v1alpha1.RecordStateFailed,
						Request: "maintenance-gpu-node-3", FinishedSeq: 3, RequestNotCreated: true},
				},
				Stopped: []int64{3},
				Escalations: []v1alpha1.Escalation{{FaultKey: "fault-b", Ladder: []string{"COMPONENT_RESET", "RESTART_BM"},
					Tier: 2, Request: "maintenance-gpu-node-2", Ended: true, DryRun: true}},
				EscalationsSession: 1,
			},
		},
		{
			// Faults b and c cleared, so seq 2 and 3 are not open.
			name: "a record keeps a fault that is not open and stopped loses its seq", clear: []string{"b", "c"},
			write: contractRemediation(datastore.RemediationStatus{
				Session: 1,
				Remediations: []datastore.RemediationRecord{{Action: "RESTART_BM", Fault: 2, Started: 4,
					State: datastore.RecordStateFailed, Request: "maintenance-gpu-node-2"}},
				Stopped: []datastore.OrderKey{3, 1},
			}),
			want: &v1alpha1.FaultRemediationStatus{
				Session: 1,
				Remediations: []v1alpha1.RemediationRecord{{Action: "RESTART_BM", Fault: 2, StartedSeq: 4,
					State: v1alpha1.RecordStateFailed, Request: "maintenance-gpu-node-2"}},
				Stopped: []int64{1},
			},
		},
		{
			name: "reset to the next session removes the records and keeps the request",
			seed: map[string]any{"faultRemediation": v1alpha1.FaultRemediationStatus{
				Session: 1, ReportAgainUpTo: 2,
				Remediations: []v1alpha1.RemediationRecord{{Target: crdGPU, Action: "COMPONENT_RESET", Fault: 1,
					StartedSeq: 3, State: v1alpha1.RecordStateSucceeded, Request: "maintenance-gpu-node-1"}},
				Stopped: []int64{3},
			}},
			write: contractRemediation(datastore.RemediationStatus{Session: 2, ReportAgainUpTo: 2}),
			want:  &v1alpha1.FaultRemediationStatus{Session: 2, ReportAgainUpTo: 2},
		},
		{
			name:  "report-again request above Latest",
			seed:  map[string]any{"faultRemediation": v1alpha1.FaultRemediationStatus{Session: 1, ReportAgainUpTo: 1}},
			write: contractRemediation(datastore.RemediationStatus{Session: 1, ReportAgainUpTo: 4}),
		},
		{
			name:         "report-again request below the stored request",
			seed:         map[string]any{"faultRemediation": v1alpha1.FaultRemediationStatus{Session: 1, ReportAgainUpTo: 2}},
			write:        contractRemediation(datastore.RemediationStatus{Session: 1, ReportAgainUpTo: 1}),
			refusedByCRD: true,
		},
	})
}

// Each write method fails with no write when its section is not the section of the consumer of the store. RBAC
// lets each consumer patch every section, so only the store keeps each module in its own section (ADR-067, "Own
// sections"). Each write of the case writes when the consumer owns its section.
func TestWrites_OtherSection_FailWithNoWrite(t *testing.T) {
	writes := []struct {
		name  string
		owner datastore.Consumer
		write contractWriteFunc
	}{
		{name: "RecordQuarantine", owner: datastore.ConsumerFaultQuarantine, write: contractStart(false)},
		{name: "RecordRelease", owner: datastore.ConsumerFaultQuarantine, write: contractRelease(false)},
		{name: "RequestReportAgain", owner: datastore.ConsumerFaultQuarantine, write: contractRequest(2)},
		{name: "RecordDrain", owner: datastore.ConsumerNodeDrainer,
			write: contractDrain(datastore.DrainStatus{Session: 1})},
		{name: "RecordRemediation", owner: datastore.ConsumerFaultRemediation,
			write: contractRemediation(datastore.RemediationStatus{Session: 1})},
	}
	for _, consumer := range contractConsumers {
		t.Run(string(consumer), func(t *testing.T) {
			store := contractStoreOf(t, testConfig, consumer)
			contractWatch(t, store)

			for _, write := range writes {
				t.Run(write.name, func(t *testing.T) {
					node := contractNode(t, nil)
					v := contractView(t, store, node)
					version := v.Version

					err := write.write(t.Context(), store, v)
					if write.owner == consumer {
						require.NoError(t, err, "the section of the consumer")
						assert.NotEqual(t, version, get(t, node).ResourceVersion, "the write of the consumer")

						return
					}

					require.Error(t, err)
					assert.NotErrorIs(t, err, datastore.ErrViewChanged, "the view is current")
					assert.Equal(t, version, get(t, node).ResourceVersion, "no write")
					assert.Equal(t, version, v.Version)
				})
			}
		})
	}
}

// Each write fails with ErrViewChanged when anything wrote the object after the view, or deleted it. A write of
// another section is such a write. The failed write writes nothing and creates no object. Each write also fails
// with no view.
func TestWrites_StaleView_ReturnErrViewChanged(t *testing.T) {
	holding := contractSection(1, v1alpha1.QuarantineStateQuarantined, 0)
	writes := []struct {
		name     string
		consumer datastore.Consumer
		seed     *v1alpha1.FaultQuarantineStatus
		write    contractWriteFunc
	}{
		{name: "RecordQuarantine", consumer: datastore.ConsumerFaultQuarantine, write: contractStart(false)},
		{name: "RecordRelease", consumer: datastore.ConsumerFaultQuarantine, seed: holding,
			write: contractRelease(false)},
		{name: "RecordRelease of a cancel", consumer: datastore.ConsumerFaultQuarantine, seed: holding,
			write: contractRelease(true)},
		{name: "RequestReportAgain", consumer: datastore.ConsumerFaultQuarantine, seed: holding,
			write: contractRequest(3)},
		{name: "RecordDrain", consumer: datastore.ConsumerNodeDrainer, seed: holding,
			write: contractDrain(datastore.DrainStatus{Session: 1})},
		{name: "RecordRemediation", consumer: datastore.ConsumerFaultRemediation, seed: holding,
			write: contractRemediation(datastore.RemediationStatus{Session: 1})},
	}

	for _, consumer := range contractConsumers {
		t.Run(string(consumer), func(t *testing.T) {
			store := contractStoreOf(t, testConfig, consumer)
			contractWatch(t, store)

			// other is the section of another consumer.
			other := "nodeDrainer"
			if consumer == datastore.ConsumerNodeDrainer {
				other = "faultRemediation"
			}

			changes := []struct {
				name string
				// change writes or deletes the object of node after the view v. write is the write of the case.
				change func(t *testing.T, node string, v *datastore.NodeView, write contractWriteFunc)
			}{
				{name: "connector write", change: func(t *testing.T, node string, _ *datastore.NodeView,
					_ contractWriteFunc) {
					w, _ := newTestWriter()
					apply(t, w, 1, unhealthy(node, codes("d")))
				}},
				{name: "write of another section", change: func(t *testing.T, node string, _ *datastore.NodeView,
					_ contractWriteFunc) {
					contractPatchStatus(t, node, map[string]any{other: map[string]any{"session": 1, "reportAgainUpTo": 1}})
				}},
				{name: "write with a copy of the view", change: func(t *testing.T, _ string, v *datastore.NodeView,
					write contractWriteFunc) {
					copied := *v

					if v.Quarantine != nil {
						section := *v.Quarantine
						copied.Quarantine = &section
					}

					require.NoError(t, write(t.Context(), store, &copied))
				}},
				{name: "delete", change: func(t *testing.T, node string, _ *datastore.NodeView, _ contractWriteFunc) {
					require.NoError(t, testClient.Delete(t.Context(), get(t, node)))
				}},
			}

			for _, write := range writes {
				if write.consumer != consumer {
					continue
				}

				for _, change := range changes {
					t.Run(write.name+" after "+change.name, func(t *testing.T) {
						node := contractNode(t, write.seed)
						v := contractView(t, store, node)
						change.change(t, node, v, write.write)

						// version returns the stored resourceVersion, or "" when the object does not exist.
						version := func() string {
							object := &v1alpha1.NodeHealth{}
							require.NoError(t, client.IgnoreNotFound(testClient.Get(t.Context(),
								client.ObjectKey{Name: node}, object)))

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
					if write.consumer == consumer {
						assert.Error(t, write.write(t.Context(), store, nil), write.name)
					}
				}
			})
		})
	}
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

// A write of a consumer changes only the known fields of its own section. A field of a newer release in the
// section, spec, the generation and the sections of the other consumers stay as they are. The field of a newer
// release also stays after a reset, which removes each known list or string that the section does not set. A stored
// endedUpTo of 0 also stays, because the CRD refuses its removal.
func TestWrites_FieldsOfANewerRelease_StayAndGenerationDoesNotChange(t *testing.T) {
	node := contractNode(t, nil)
	started := metav1.NewMicroTime(time.Date(2026, time.September, 16, 12, 39, 58, 270113000, time.UTC))
	finished := metav1.NewMicroTime(started.Add(time.Minute))
	gpu := &v1alpha1.Entity{Type: "GPU", Value: "3"}

	contractPatchStatus(t, node, map[string]any{
		"faultQuarantine": map[string]any{"session": 1, "state": "Released", "reportAgainUpTo": 1, "endedUpTo": 0,
			"future": "kept"},
		"nodeDrainer": contractWithFuture(t, v1alpha1.NodeDrainerStatus{Session: 1, Method: "BuiltIn",
			ReportAgainUpTo: 1,
			Drains: []v1alpha1.DrainRecord{{Scope: gpu, State: v1alpha1.RecordStateSucceeded, Faults: []int64{1},
				StartedAt: started, FinishedAt: &finished}},
			Skipped: []int64{2}, Stopped: []int64{3}}),
		"faultRemediation": contractWithFuture(t, v1alpha1.FaultRemediationStatus{Session: 1, ReportAgainUpTo: 1,
			Remediations: []v1alpha1.RemediationRecord{{Target: gpu, Action: "COMPONENT_RESET", Fault: 1,
				StartedSeq: 2, State: v1alpha1.RecordStateRunning, Request: "maintenance-1"}},
			Stopped: []int64{2}}),
	})
	require.Equal(t, int64(0), lookup(rawObject(t, node), "status.faultQuarantine.endedUpTo"),
		"the seed stores an explicit endedUpTo of 0")

	// step is one write of a consumer. section is the JSON name of the section of the consumer.
	type step struct {
		contractNamedWrite
		consumer datastore.Consumer
		section  string
	}

	var steps []step
	for _, write := range contractEveryWrite {
		steps = append(steps, step{write, datastore.ConsumerFaultQuarantine, "faultQuarantine"})
	}

	// The writes of fault-quarantine end in session 3, so the resets of the other consumers go to session 3.
	steps = append(steps,
		step{contractNamedWrite{"RecordDrain of a reset",
			contractDrain(datastore.DrainStatus{Session: 3, ReportAgainUpTo: 1})},
			datastore.ConsumerNodeDrainer, "nodeDrainer"},
		step{contractNamedWrite{"RecordRemediation of a reset",
			contractRemediation(datastore.RemediationStatus{Session: 3, ReportAgainUpTo: 1})},
			datastore.ConsumerFaultRemediation, "faultRemediation"},
	)

	stores := map[datastore.Consumer]datastore.NodeStore{}
	views := map[datastore.Consumer]*datastore.NodeView{}
	before := rawObject(t, node)

	for _, s := range steps {
		// A consumer reads its view before its first write, and it writes again with the same view.
		if views[s.consumer] == nil {
			stores[s.consumer] = contractStoreOf(t, testConfig, s.consumer)
			contractWatch(t, stores[s.consumer])
			views[s.consumer] = contractView(t, stores[s.consumer], node)
		}

		require.NoError(t, s.write(t.Context(), stores[s.consumer], views[s.consumer]), s.name)

		after := rawObject(t, node)
		assert.Equal(t, "kept", lookup(after, "status."+s.section+".future"), s.name)

		for _, path := range []string{
			"spec", "metadata.generation", "status.faultQuarantine", "status.nodeDrainer", "status.faultRemediation",
		} {
			if path != "status."+s.section {
				assert.Equal(t, lookup(before, path), lookup(after, path), "%s: %s", s.name, path)
			}
		}

		before = after
	}

	object := get(t, node)
	assert.Equal(t, contractEnded(contractSection(3, v1alpha1.QuarantineStateReleased, 3), 3),
		object.Status.FaultQuarantine)
	assert.Equal(t, &v1alpha1.NodeDrainerStatus{Session: 3, ReportAgainUpTo: 1}, object.Status.NodeDrainer)
	assert.Equal(t, &v1alpha1.FaultRemediationStatus{Session: 3, ReportAgainUpTo: 1}, object.Status.FaultRemediation)
}

// An older fault-remediation that starts a new session keeps the escalations of the earlier session, because it does
// not know them. The view leaves them out, so a ladder does not point at a record that the reset removed.
func TestView_EscalationsOfAnEarlierSession_AreLeftOut(t *testing.T) {
	escalations := []v1alpha1.Escalation{{FaultKey: "fault-a", Ladder: []string{"RESTART_BM"}, Tier: 1,
		Request: "maintenance-1"}}

	tests := []struct {
		name    string
		session int64
		want    []datastore.Escalation
	}{
		{name: "escalations of the session", session: 2,
			want: []datastore.Escalation{{FaultKey: "fault-a", Ladder: []string{"RESTART_BM"}, Tier: 1,
				Request: "maintenance-1"}}},
		{name: "escalations of an earlier session", session: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := contractNode(t, nil)
			contractPatchStatus(t, node, map[string]any{"faultRemediation": v1alpha1.FaultRemediationStatus{
				Session: 2, Escalations: escalations, EscalationsSession: tt.session,
			}})

			store := contractStoreOf(t, testConfig, datastore.ConsumerFaultRemediation)
			contractWatch(t, store)

			v := contractView(t, store, node)
			require.NotNil(t, v.Remediation)
			assert.Equal(t, tt.want, v.Remediation.Escalations)
		})
	}
}

// contractWithFuture returns section as JSON fields, with the field future of a newer release.
func contractWithFuture(t *testing.T, section any) map[string]any {
	t.Helper()

	data, err := json.Marshal(section)
	require.NoError(t, err)

	fields := map[string]any{}
	require.NoError(t, json.Unmarshal(data, &fields))
	fields["future"] = "kept"

	return fields
}

// The node store of each consumer works with only these rules: get, list and watch on NodeHealth objects, patch on
// their status, and get on the NodeHealth CRD. The RBAC rules of each consumer in Kubernetes mode come from this test.
func TestNodeStore_OnlyTheNeededRules_WatchesViewsAndWrites(t *testing.T) {
	tests := []struct {
		consumer datastore.Consumer
		// writes are the writes of the consumer, in order, with one view.
		writes []contractNamedWrite
		// want is the status after the writes.
		want v1alpha1.NodeHealthStatus
	}{
		{consumer: datastore.ConsumerFaultQuarantine, writes: contractEveryWrite,
			want: v1alpha1.NodeHealthStatus{
				FaultQuarantine: contractEnded(contractSection(2, v1alpha1.QuarantineStateReleased, 3), 3),
			}},
		{consumer: datastore.ConsumerNodeDrainer,
			writes: []contractNamedWrite{{name: "RecordDrain", write: contractDrain(datastore.DrainStatus{
				Session: 1, Method: "BuiltIn", Skipped: []datastore.OrderKey{1},
			})}},
			want: v1alpha1.NodeHealthStatus{NodeDrainer: &v1alpha1.NodeDrainerStatus{
				Session: 1, Method: "BuiltIn", Skipped: []int64{1},
			}}},
		{consumer: datastore.ConsumerFaultRemediation,
			writes: []contractNamedWrite{{name: "RecordRemediation", write: contractRemediation(
				datastore.RemediationStatus{Session: 1, Remediations: []datastore.RemediationRecord{{
					Action: "RESTART_BM", Fault: 1, Started: 3, State: datastore.RecordStatePending,
					Request: "maintenance-1",
				}}})}},
			want: v1alpha1.NodeHealthStatus{FaultRemediation: &v1alpha1.FaultRemediationStatus{
				Session: 1, Remediations: []v1alpha1.RemediationRecord{{Action: "RESTART_BM", Fault: 1, StartedSeq: 3,
					State: v1alpha1.RecordStatePending, Request: "maintenance-1"}},
			}}},
	}

	group := v1alpha1.GroupVersion.Group

	for _, tt := range tests {
		t.Run(string(tt.consumer), func(t *testing.T) {
			user := "contract-" + string(tt.consumer)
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
			store := contractStoreOf(t, authenticated.Config(), tt.consumer)
			log := contractWatch(t, store)
			v := contractView(t, store, node)
			require.NoError(t, store.Recheck(t.Context(), v))

			for _, write := range tt.writes {
				require.NoError(t, write.write(t.Context(), store, v), write.name)
			}

			assert.Equal(t, tt.want, get(t, node).Status)

			w, _ := newTestWriter()
			mark := log.mark()
			apply(t, w, 1, unhealthy(node, codes("d")))
			log.sent(t, mark, node)
		})
	}
}
