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
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

var (
	testClient client.Client

	// testEnv is the API server of the package tests, and testConfig is its client configuration.
	testEnv    *envtest.Environment
	testConfig *rest.Config
)

func TestMain(m *testing.M) {
	os.Exit(runWithEnvtest(m))
}

// runWithEnvtest installs the CRD of the Helm chart, with one more field at each level of spec, as a newer
// release can add. It adds the same field to each section of status. The writer and the node stores must keep
// these fields.
func runWithEnvtest(m *testing.M) int {
	crd, err := chartCRDWithFutureFields()
	if err != nil {
		fmt.Fprintf(os.Stderr, "read the chart CRD: %v\n", err)

		return 1
	}

	env := &envtest.Environment{CRDs: []*apiextensionsv1.CustomResourceDefinition{crd}}

	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start envtest: %v\n", err)

		return 1
	}

	defer func() {
		if err := env.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "stop envtest: %v\n", err)
		}
	}()

	testEnv, testConfig = env, cfg

	if testClient, err = NewClient(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "new client: %v\n", err)

		return 1
	}

	return m.Run()
}

func chartCRDWithFutureFields() (*apiextensionsv1.CustomResourceDefinition, error) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "..", "distros", "kubernetes", "nvsentinel",
		"charts", "k8s-datastore", "crds", "healthevents.dgxc.nvidia.com_nodehealths.yaml"))
	if err != nil {
		return nil, err
	}

	decoder := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)

	for {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := decoder.Decode(crd); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, errors.New("no CRD in the file")
			}

			return nil, err
		}

		if crd.Name == "" {
			continue
		}

		spec := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
		checks := spec.Properties["checks"]
		devices := checks.Items.Schema.Properties["devices"]
		faults := devices.Items.Schema.Properties["faults"]
		overrides := faults.Items.Schema.Properties["quarantineOverrides"]

		addFuture(&overrides)
		faults.Items.Schema.Properties["quarantineOverrides"] = overrides
		addFuture(faults.Items.Schema)
		devices.Items.Schema.Properties["faults"] = faults
		addFuture(devices.Items.Schema)
		checks.Items.Schema.Properties["devices"] = devices
		addFuture(checks.Items.Schema)
		spec.Properties["checks"] = checks
		addFuture(&spec)
		crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"] = spec

		status := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["status"]

		for _, name := range []string{"faultQuarantine", "nodeDrainer", "faultRemediation"} {
			section := status.Properties[name]
			addFuture(&section)
			status.Properties[name] = section
		}

		crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["status"] = status

		return crd, nil
	}
}

func addFuture(schema *apiextensionsv1.JSONSchemaProps) {
	schema.Properties["future"] = apiextensionsv1.JSONSchemaProps{Type: "string"}
}

// fakeClock is the clock of a test writer.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *fakeClock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
}

func newTestWriter() (*Writer, *fakeClock) {
	clock := &fakeClock{now: time.Now()}
	w := NewWriter(testClient, 0)
	w.now = clock.Now

	return w, clock
}

// recordingClient keeps the Create and Patch calls of a writer, in order, with the reason of each failure. It
// also keeps the operations of each JSON Patch, without the test operations of the write condition. When a test
// sets fail, each Create and Patch fails with it and does not go to the API server. When a test sets lostReply,
// the next Create or Patch that the API server accepts fails with it, once. So the write is stored, but the
// writer gets an error, as when the reply is lost. When a test also sets onLostReply, the client calls it once,
// between the stored write and the error.
type recordingClient struct {
	client.Client
	calls       []string
	ops         [][]string
	fail        error
	lostReply   error
	onLostReply func()
}

func (c *recordingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if c.fail != nil {
		return c.record("create", c.fail)
	}

	return c.record("create", c.reply(c.Client.Create(ctx, obj, opts...)))
}

func (c *recordingClient) Patch(
	ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption,
) error {
	data, err := patch.Data(obj)
	if err != nil {
		return err
	}

	var ops []patchOp
	if err := json.Unmarshal(data, &ops); err != nil {
		return err
	}

	var sent []string

	for _, op := range ops {
		if op.Op != opTest {
			sent = append(sent, op.Op+" "+op.Path)
		}
	}

	c.ops = append(c.ops, sent)

	if c.fail != nil {
		return c.record("patch", c.fail)
	}

	return c.record("patch", c.reply(c.Client.Patch(ctx, obj, patch, opts...)))
}

// reply returns err, the reply of the API server. After a call that the API server accepted, it returns
// lostReply once, when the test set it. It calls onLostReply first, once, when the test set it.
func (c *recordingClient) reply(err error) error {
	if err != nil || c.lostReply == nil {
		return err
	}

	hook := c.onLostReply
	err, c.lostReply, c.onLostReply = c.lostReply, nil, nil

	if hook != nil {
		hook()
	}

	return err
}

func (c *recordingClient) record(call string, err error) error {
	if err != nil {
		call += " " + string(apierrors.ReasonForError(err))
	}

	c.calls = append(c.calls, call)

	return err
}

// lastOps returns the operations of the last patch.
func (c *recordingClient) lastOps(t *testing.T) []string {
	t.Helper()
	require.NotEmpty(t, c.ops, "the writer sent no patch")

	return c.ops[len(c.ops)-1]
}

func newRecordingWriter() (*Writer, *recordingClient) {
	w, _ := newTestWriter()
	recorder := &recordingClient{Client: testClient}
	w.client = recorder

	return w, recorder
}

// rawObject returns the NodeHealth object of node as the API server stores it.
func rawObject(t *testing.T, node string) map[string]any {
	t.Helper()

	raw := &unstructured.Unstructured{}
	raw.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("NodeHealth"))
	require.NoError(t, testClient.Get(t.Context(), client.ObjectKey{Name: node}, raw))

	return raw.Object
}

var nodeCount int

// newNode creates a Node with a new name, and deletes it and its NodeHealth object at the end of the test.
func newNode(t *testing.T) (string, types.UID) {
	t.Helper()

	nodeCount++
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("gpu-node-%d", nodeCount)}}
	require.NoError(t, testClient.Create(t.Context(), node))
	deleteAtEnd(t, &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node.Name}}, node)

	return node.Name, node.UID
}

// deleteAtEnd deletes the objects when the test ends. An object that is already gone is no failure.
func deleteAtEnd(t *testing.T, objects ...client.Object) {
	t.Helper()

	t.Cleanup(func() {
		for _, object := range objects {
			if err := testClient.Delete(context.Background(), object); err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("delete %T %s: %v", object, object.GetName(), err)
			}
		}
	})
}

type eventOpt func(*protos.HealthEvent)

func codes(codes ...string) eventOpt { return func(e *protos.HealthEvent) { e.ErrorCode = codes } }

func entities(list ...*protos.Entity) eventOpt {
	return func(e *protos.HealthEvent) { e.EntitiesImpacted = list }
}

func metadata(kv ...string) eventOpt {
	return func(e *protos.HealthEvent) { e.Metadata = withMetadata(kv...) }
}

func action(a protos.RecommendedAction) eventOpt {
	return func(e *protos.HealthEvent) { e.RecommendedAction = a }
}

func notFatal(e *protos.HealthEvent) { e.IsFatal = false }

func forced(e *protos.HealthEvent) { e.QuarantineOverrides = &protos.BehaviourOverrides{Force: true} }

// unhealthy returns a fatal XID 48 on GPU 3 of node, as syslog-health-monitor sends it.
func unhealthy(node string, opts ...eventOpt) *protos.HealthEvent {
	e := &protos.HealthEvent{
		Agent: "syslog-health-monitor", CheckName: "SysLogsXIDError", ComponentClass: "GPU", Version: 1,
		NodeName: node, IsFatal: true, ErrorCode: []string{"48"},
		RecommendedAction:  protos.RecommendedAction_COMPONENT_RESET,
		EntitiesImpacted:   []*protos.Entity{ent("GPU", "3"), ent("PCI", "0002:00:03")},
		GeneratedTimestamp: timestamppb.Now(), ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
	}
	for _, opt := range opts {
		opt(e)
	}

	return e
}

func healthy(node string, opts ...eventOpt) *protos.HealthEvent {
	e := unhealthy(node, opts...)
	e.IsHealthy, e.IsFatal = true, false

	return e
}

func apply(t *testing.T, w *Writer, conn uint64, events ...*protos.HealthEvent) Result {
	t.Helper()

	result, err := w.ApplyHealthEvents(t.Context(), conn, events)
	require.NoError(t, err)

	return result
}

func get(t *testing.T, node string) *v1alpha1.NodeHealth {
	t.Helper()

	object := &v1alpha1.NodeHealth{}
	require.NoError(t, testClient.Get(t.Context(), client.ObjectKey{Name: node}, object))

	return object
}

// faults returns the faults of the object by error code, and fails when one code is open twice.
func faults(t *testing.T, object *v1alpha1.NodeHealth) map[string]v1alpha1.Fault {
	t.Helper()

	found := map[string]v1alpha1.Fault{}

	for _, check := range object.Spec.Checks {
		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				_, dup := found[fault.ErrorCode]
				require.False(t, dup, "fault %s open twice", fault.ErrorCode)
				found[fault.ErrorCode] = fault
			}
		}
	}

	return found
}

func TestApplyHealthEvents_NewFault_CreatesObjectOwnedByNode(t *testing.T) {
	node, uid := newNode(t)
	w, _ := newTestWriter()

	result := apply(t, w, 1, unhealthy(node, codes("48", "64"), metadata("keepMetadata", "a", "a", "1", "b", "2")))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)

	object := get(t, node)
	assert.Equal(t, []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: node, UID: uid}},
		object.OwnerReferences)
	assert.Equal(t, int64(2), object.Spec.Seq, "one number for each fault, in the order of the event")
	require.Len(t, object.Spec.Checks, 1)

	check := object.Spec.Checks[0]
	assert.Equal(t, []any{"syslog-health-monitor", "SysLogsXIDError", "GPU", int64(1)},
		[]any{check.Agent, check.Check, check.ComponentClass, check.Version})
	require.Len(t, check.Devices, 1)
	assert.Equal(t, []v1alpha1.Entity{crdEnt("GPU", "3"), crdEnt("PCI", "0002:00:03")}, check.Devices[0].Entities)

	got := faults(t, object)
	assert.Equal(t, int64(1), got["48"].Seq)
	assert.Equal(t, int64(2), got["64"].Seq)
	assert.True(t, got["48"].IsFatal)
	assert.Equal(t, "COMPONENT_RESET", got["48"].RecommendedAction)
	assert.Equal(t, map[string]string{"a": "1"}, got["48"].Attributes, "only the keys that keepMetadata lists")
}

func TestApplyHealthEvents_Repeat_WritesNothing(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(node, forced))
	before := get(t, node)

	result := apply(t, w, 1, unhealthy(node, forced, metadata("keepMetadata", "a", "a", "changed")),
		unhealthy(node, notFatal, forced))
	assert.Empty(t, result.Writes, "a repeat, also with other kept metadata or no longer fatal, writes nothing")
	assert.Equal(t, before.ResourceVersion, get(t, node).ResourceVersion)
}

func TestApplyHealthEvents_Change_WritesNewNumberAndKeepsFatal(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(node))

	result := apply(t, w, 1, unhealthy(node, notFatal, forced, action(protos.RecommendedAction_RESTART_BM)))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonChange}}}, result.Writes)

	object := get(t, node)
	fault := faults(t, object)["48"]
	assert.Equal(t, int64(2), object.Spec.Seq)
	assert.Equal(t, int64(2), fault.Seq)
	assert.Equal(t, "RESTART_BM", fault.RecommendedAction)
	assert.True(t, fault.IsFatal, "a fatal fault stays fatal while it is open")
	assert.Equal(t, &v1alpha1.BehaviourOverrides{Force: true}, fault.QuarantineOverrides)
}

func TestApplyHealthEvents_Clear_RemovesFaultAndEmptyEntries(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	nic := func(e *protos.HealthEvent) {
		e.Agent, e.CheckName, e.ComponentClass = "nic-health-monitor", "InfiniBandStateCheck", "NIC"
		e.ErrorCode, e.EntitiesImpacted = nil, []*protos.Entity{ent("NIC", "mlx5_2"), ent("NICPort", "1")}
	}

	apply(t, w, 1, unhealthy(node, codes("48", "64")), unhealthy(node, nic))

	result := apply(t, w, 1, healthy(node, codes("48")))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonClear}}}, result.Writes)

	object := get(t, node)
	assert.Equal(t, int64(4), object.Spec.Seq, "a write with no fault takes one number")
	assert.NotContains(t, faults(t, object), "48")
	assert.Contains(t, faults(t, object), "64")

	apply(t, w, 1, healthy(node, codes()))

	object = get(t, node)
	require.Len(t, object.Spec.Checks, 1, "the last clear of a check entry removes the entry")
	assert.Equal(t, "nic-health-monitor", object.Spec.Checks[0].Agent)

	apply(t, w, 1, healthy(node, nic))
	assert.Empty(t, get(t, node).Spec.Checks)

	result = apply(t, w, 1, healthy(node, nic))
	assert.Empty(t, result.Writes, "a clear of a fault that is not open writes nothing")
}

func TestApplyHealthEvents_ClearOnNodeWithoutObject_CreatesNothing(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	result := apply(t, w, 1, healthy(node), unhealthy(node, notFatal), unhealthy(node, codes("64")),
		healthy(node, codes("64")))
	assert.Empty(t, result.Writes)

	err := testClient.Get(t.Context(), client.ObjectKey{Name: node}, &v1alpha1.NodeHealth{})
	assert.True(t, apierrors.IsNotFound(err),
		"a clear, an unhealthy event that is not fatal, or a fault that opens and clears in the batch creates no object")
}

// A healthy event with no error code and no entities clears every fault of its check entry. It clears no
// fault of a check entry that differs in one field only.
func TestApplyHealthEvents_Clear_OnlyFaultsOfItsCheckEntry(t *testing.T) {
	tests := []struct {
		name  string
		other eventOpt
	}{
		{name: "agent", other: func(e *protos.HealthEvent) { e.Agent = "gpu-health-monitor" }},
		{name: "checkName", other: func(e *protos.HealthEvent) { e.CheckName = "SysLogsSXIDError" }},
		{name: "componentClass", other: func(e *protos.HealthEvent) { e.ComponentClass = "NVSWITCH" }},
		{name: "version", other: func(e *protos.HealthEvent) { e.Version = 2 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			apply(t, w, 1, unhealthy(node), unhealthy(node, tt.other))
			apply(t, w, 1, healthy(node, codes(), entities()))

			object := get(t, node)
			require.Len(t, object.Spec.Checks, 1)
			assert.Equal(t, int64(2), faults(t, object)["48"].Seq, "the fault of the other check entry stays")
		})
	}
}

// A clear that removes an entry moves the next entry to its position. After the patch, the copy must match the
// stored object. This includes fields that the moved entry does not have, such as the entities of a device entry
// or the error code of a fault. Otherwise a repeated clear removes the moved fault. The JSON decoder keeps the
// old value of a field that is not in the reply. The copy is correct only because the controller-runtime client
// sets the object to zero before it decodes the reply.
func TestApplyHealthEvents_ClearMovesNextEntryUp_CopyMatchesStoredObject(t *testing.T) {
	tests := []struct {
		name string
		next eventOpt
	}{
		{name: "device entry with no entities", next: entities()},
		{name: "fault with no error code and no attributes", next: codes()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			apply(t, w, 1, unhealthy(node, metadata("keepMetadata", "a", "a", "1")), unhealthy(node, tt.next))
			apply(t, w, 1, healthy(node))
			assert.Equal(t, get(t, node).Spec, w.copies[node].object.Spec)

			result := apply(t, w, 1, healthy(node))
			assert.Empty(t, result.Writes, "a repeated clear writes nothing")
			assert.Len(t, faults(t, get(t, node)), 1, "the moved fault stays open")
		})
	}
}

// A fault from an event that did not list REG0 in detailEntities holds REG0 as an identity entity. A healthy event
// that lists REG0 in detailEntities clears the fault with any REG0 value.
func TestApplyHealthEvents_DetailEntities_HealthyEventClearsFaultWithOtherDetailValue(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	xid74 := func(reg0 string) eventOpt {
		return entities(ent("PCI", "0002:00:03"), ent("NVLINK", "2"), ent("REG0", reg0))
	}

	apply(t, w, 1, unhealthy(node, codes("74"), xid74("0x1")))
	apply(t, w, 1, healthy(node, codes("74"), xid74("0x9")))
	assert.Contains(t, faults(t, get(t, node)), "74", "without detailEntities, another REG0 value clears nothing")

	apply(t, w, 1, healthy(node, codes("74"), xid74("0x9"), metadata("detailEntities", "REG0")))
	assert.Empty(t, get(t, node).Spec.Checks, "with detailEntities, the REG0 value does not count")
}

func TestApplyHealthEvents_DetailEntities_OneDeviceForEachIdentity(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	sxid := func(link string) *protos.HealthEvent {
		return unhealthy(node, entities(ent("GPU", "3"), ent("NVLINK", link)), metadata("detailEntities", "NVLINK"))
	}

	apply(t, w, 1, sxid("1"), sxid("2"))

	object := get(t, node)
	require.Len(t, object.Spec.Checks[0].Devices, 1, "the NVLink is a detail, so both events report one fault")
	assert.Equal(t, []v1alpha1.Entity{crdEnt("GPU", "3")}, object.Spec.Checks[0].Devices[0].Entities)
}

// Each consumer section of status can hold a report-again request, and the largest request applies. Fault 48
// has seq 2, so a request of 1 does not cover it.
func TestApplyHealthEvents_ReportAgain_WritesNextRepeatOnce(t *testing.T) {
	tests := []struct {
		name string
		// The reportAgainUpTo of each section. Zero leaves the section out.
		quarantine, drainer, remediation int64
	}{
		{name: "faultQuarantine", quarantine: 2},
		{name: "nodeDrainer", drainer: 2},
		{name: "faultRemediation", remediation: 2},
		{name: "largest section, between smaller ones", quarantine: 1, drainer: 2, remediation: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, clock := newTestWriter()

			apply(t, w, 1, unhealthy(node, codes("x", "48")))

			object := get(t, node)
			if tt.quarantine > 0 {
				object.Status.FaultQuarantine = &v1alpha1.FaultQuarantineStatus{ReportAgainUpTo: tt.quarantine}
			}

			if tt.drainer > 0 {
				object.Status.NodeDrainer = &v1alpha1.NodeDrainerStatus{ReportAgainUpTo: tt.drainer}
			}

			if tt.remediation > 0 {
				object.Status.FaultRemediation = &v1alpha1.FaultRemediationStatus{ReportAgainUpTo: tt.remediation}
			}

			require.NoError(t, testClient.Status().Update(t.Context(), object))

			result := apply(t, w, 1, unhealthy(node))
			assert.Empty(t, result.Writes, "the copy is less than a minute old, so the writer has not seen the request")

			clock.Add(repeatReadAge + time.Second)

			result = apply(t, w, 1, unhealthy(node))
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonReportAgain}}}, result.Writes)
			assert.Equal(t, int64(3), faults(t, get(t, node))["48"].Seq)

			clock.Add(repeatReadAge + time.Second)

			result = apply(t, w, 1, unhealthy(node))
			assert.Empty(t, result.Writes, "each request causes at most one write for each fault")
		})
	}
}

// A batch can write other changes and also hold a repeat. When the copy is older than repeatReadAge, the
// writer reads the object before the write. So the write includes the repeat that a report-again request
// asks for.
func TestApplyHealthEvents_ReportAgain_OldCopyReadBeforeOtherWrite(t *testing.T) {
	node, _ := newNode(t)
	w, clock := newTestWriter()

	apply(t, w, 1, unhealthy(node, codes("a", "b")))

	object := get(t, node)
	object.Status.FaultRemediation = &v1alpha1.FaultRemediationStatus{ReportAgainUpTo: 2}
	require.NoError(t, testClient.Status().Update(t.Context(), object))

	clock.Add(repeatReadAge + time.Second)

	result := apply(t, w, 1, unhealthy(node, codes("a")), healthy(node, codes("b")))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonClear, ReasonReportAgain}}}, result.Writes)

	got := faults(t, get(t, node))
	assert.Equal(t, []string{"a"}, keys(got))
	assert.Equal(t, int64(3), got["a"].Seq, "the repeat of a has a new number")
}

// Another replica opens fault 64 after the first writer read the object. Then the recovery arrives on the
// connection of the first writer, while its copy is fresh. A monitor can send the recovery only once. If the
// batch writes nothing, the writer reads the object again, because the clear finds no open fault of the copy.
// If the batch writes, the write fails, because the other writer changed spec. In all cases, the writer removes
// the fault.
func TestApplyHealthEvents_ClearOfFaultThatOtherWriterOpened_ReadsAgainWhenCopyIsFresh(t *testing.T) {
	tests := []struct {
		name string
		// open makes the first writer open fault 48 before the other writer opens 64. Otherwise the first writer
		// gets a healthy event, so its copy has no object.
		open bool
		// openFirst puts an open of fault 64 before the recovery in the batch. The recovery removes that open, but
		// it finds no open fault of the copy.
		openFirst bool
		// write puts a new fault 79 in the batch of the recovery, so the batch writes.
		write       bool
		wantReasons []WriteReason
		want        []string
	}{
		{name: "copy with an object", open: true, wantReasons: []WriteReason{ReasonClear}, want: []string{"48"}},
		{name: "copy with no object", wantReasons: []WriteReason{ReasonClear}},
		{
			name: "copy with an object, batch that writes", open: true, write: true,
			wantReasons: []WriteReason{ReasonOpen, ReasonClear}, want: []string{"48", "79"},
		},
		{
			name: "copy with no object, batch that writes", write: true,
			wantReasons: []WriteReason{ReasonOpen, ReasonClear}, want: []string{"79"},
		},
		{
			name: "copy with an object, batch that opens 64 first", open: true, openFirst: true,
			wantReasons: []WriteReason{ReasonClear}, want: []string{"48"},
		},
		{
			name: "copy with no object, batch that opens 64 first", openFirst: true,
			wantReasons: []WriteReason{ReasonClear},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			first, _ := newTestWriter()
			other, _ := newTestWriter()

			if tt.open {
				apply(t, first, 1, unhealthy(node))
			} else {
				apply(t, first, 1, healthy(node))
			}

			apply(t, other, 1, unhealthy(node, codes("64")))

			var events []*protos.HealthEvent
			if tt.openFirst {
				events = append(events, unhealthy(node, codes("64")))
			}

			events = append(events, healthy(node, codes("64")))
			if tt.write {
				events = append(events, unhealthy(node, codes("79")))
			}

			result := apply(t, first, 1, events...)
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: tt.wantReasons}}, result.Writes)
			assert.ElementsMatch(t, tt.want, keys(faults(t, get(t, node))))
		})
	}
}

// A different connector can clear the fault even when the original connection stays open. A monitor can
// report the recurrence just once, so the first writer must not suppress it as a repeat of its stale copy.
func TestApplyHealthEvents_OtherWriterCleared_ReopensFault(t *testing.T) {
	tests := []struct {
		name  string
		conn  uint64
		force bool
	}{
		{name: "same connection", conn: 1},
		{name: "same connection with forcePublish", conn: 1, force: true},
		{name: "new connection", conn: 2},
		{name: "new connection with forcePublish", conn: 2, force: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			first, _ := newTestWriter()
			other, _ := newTestWriter()
			report := unhealthy(node, metadata("forcePublish", strconv.FormatBool(tt.force)))

			apply(t, first, 1, report)
			assert.Empty(t, apply(t, first, 1, report).Writes, "a true repeat writes nothing")

			apply(t, other, 1, healthy(node))
			cleared := get(t, node)
			require.Equal(t, int64(2), cleared.Spec.Seq)
			require.Empty(t, cleared.Spec.Checks)

			result := apply(t, first, tt.conn, report)
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)

			reopened := get(t, node)
			assert.Equal(t, cleared.UID, reopened.UID)
			assert.Equal(t, int64(3), faults(t, reopened)["48"].Seq)
			assert.Empty(t, apply(t, first, tt.conn, report).Writes)
			assert.Equal(t, reopened.ResourceVersion, get(t, node).ResourceVersion)
		})
	}
}

func TestApplyHealthEvents_RepeatAfterDeletion_ChecksObjectIdentity(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replace=%t", replace), func(t *testing.T) {
			node, _ := newNode(t)
			first, _ := newTestWriter()
			other, _ := newTestWriter()

			apply(t, first, 1, unhealthy(node))
			old := get(t, node)
			require.NoError(t, testClient.Delete(t.Context(), old))

			if replace {
				apply(t, other, 1, unhealthy(node, codes("64")))
				require.Equal(t, old.Generation, get(t, node).Generation)
			}

			result := apply(t, first, 1, unhealthy(node))
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)

			current := get(t, node)
			assert.NotEqual(t, old.UID, current.UID)
			assert.Contains(t, faults(t, current), "48")

			if replace {
				assert.Contains(t, faults(t, current), "64")
			}
		})
	}
}

// repeatReader observes the writer's reads against envtest. afterGet runs after the server has answered,
// before the writer can use the response.
type repeatReader struct {
	client.Client
	reads    []string
	afterGet func()
	fail     error
}

func (r *repeatReader) Get(
	ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
) error {
	r.reads = append(r.reads, obj.GetObjectKind().GroupVersionKind().Kind)
	if r.fail != nil {
		return r.fail
	}

	err := r.Client.Get(ctx, key, obj, opts...)
	if r.afterGet != nil {
		r.afterGet()
	}

	return err
}

func TestApplyQueuedHealthEvents_QueuedRepeats_ShareMetadataReads(t *testing.T) {
	node, _ := newNode(t)
	w, clock := newTestWriter()
	report := unhealthy(node)

	apply(t, w, 1, report)
	before := get(t, node)
	reader := &repeatReader{Client: testClient}
	w.client = reader

	clock.Add(time.Second)
	queued := clock.Now()
	clock.Add(time.Second)

	for range 600 {
		result, err := w.ApplyQueuedHealthEvents(t.Context(), 1, []*protos.HealthEvent{report}, queued)
		require.NoError(t, err)
		require.Empty(t, result.Writes)
	}

	assert.Equal(t, []string{"NodeHealth", "Node"}, reader.reads, "one metadata GET per object for all queued repeats")
	assert.Equal(t, before.ResourceVersion, get(t, node).ResourceVersion)
}

func TestApplyQueuedHealthEvents_ForcedRepeatAfterReplacement_ChecksLiveNode(t *testing.T) {
	node, _ := newNode(t)
	w, clock := newTestWriter()
	report := unhealthy(node, metadata("forcePublish", "true"))
	apply(t, w, 1, report)

	// Another batch checks the old Node after both repeats entered the queue.
	clock.Add(time.Second)
	queued := clock.Now()
	clock.Add(time.Second)

	result, err := w.ApplyQueuedHealthEvents(t.Context(), 1, []*protos.HealthEvent{report}, queued)
	require.NoError(t, err)
	require.Empty(t, result.Writes)

	replaceNode(t, node)

	result, err = w.ApplyQueuedHealthEvents(t.Context(), 1, []*protos.HealthEvent{report}, queued)
	require.ErrorIs(t, err, ErrEarlierNode)
	assert.Empty(t, result.Writes)
}

// A repeat enqueued while the metadata GET is in flight can follow another writer's clear. The GET
// cannot cover that repeat, even if its reply arrives after the repeat was queued.
func TestApplyQueuedHealthEvents_ClearDuringRead_RechecksLaterReport(t *testing.T) {
	node, _ := newNode(t)
	first, clock := newTestWriter()
	other, _ := newTestWriter()
	report := unhealthy(node)
	apply(t, first, 1, report)

	var queued time.Time

	clock.Add(time.Second)
	reader := &repeatReader{Client: testClient}
	first.client = reader
	reader.afterGet = func() {
		reader.afterGet = nil
		apply(t, other, 1, healthy(node))
		clock.Add(time.Second)
		queued = clock.Now()
		clock.Add(time.Second)
	}
	require.Empty(t, apply(t, first, 1, report).Writes)
	require.False(t, queued.IsZero())

	result, err := first.ApplyQueuedHealthEvents(t.Context(), 1, []*protos.HealthEvent{report}, queued)
	require.NoError(t, err)
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
	assert.Equal(t, int64(3), faults(t, get(t, node))["48"].Seq)
}

func TestApplyQueuedHealthEvents_MetadataReadFails_ReturnsError(t *testing.T) {
	node, _ := newNode(t)
	w, clock := newTestWriter()
	apply(t, w, 1, unhealthy(node))
	clock.Add(time.Second)

	failure := errors.New("metadata read failed")
	w.client = &repeatReader{Client: testClient, fail: failure}
	result, err := w.ApplyQueuedHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node)}, time.Time{})
	require.ErrorIs(t, err, failure)
	assert.Empty(t, result.Writes)
	assert.Equal(t, int64(1), get(t, node).Generation)
}

func TestApplyHealthEvents_ForcePublish_OnceForEachConnection(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(node))

	force := metadata("forcePublish", "true")

	result := apply(t, w, 2, unhealthy(node, force))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonForcePublish}}}, result.Writes)

	result = apply(t, w, 2, unhealthy(node, force))
	assert.Empty(t, result.Writes, "once for each fault on each connection")

	result = apply(t, w, 3, unhealthy(node, force))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonForcePublish}}}, result.Writes)
	assert.Equal(t, int64(3), faults(t, get(t, node))["48"].Seq)

	events := []*protos.HealthEvent{unhealthy(node, codes("64"), force),
		unhealthy(node, force, action(protos.RecommendedAction_RESTART_BM))}

	result = apply(t, w, 4, events...)
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen, ReasonChange}}}, result.Writes)

	result = apply(t, w, 4, events...)
	assert.Empty(t, result.Writes, "an open or a change with forcePublish counts as the forced write of the fault")
}

// A monitor that keeps its connection while its Node is replaced twice sends the same fault with forcePublish
// after each replacement. The connection used the key for the fault after the first replacement, so the second
// repeat writes nothing. The writer must still check the Node before it accepts that repeat, also when its copy
// is fresh: the object of the earlier Node must not absorb it.
func TestApplyHealthEvents_ForcePublish_RepeatAfterSecondReplacementChecksNode(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()
	force := metadata("forcePublish", "true")

	apply(t, w, 1, unhealthy(node))

	for replacement := 1; replacement <= 2; replacement++ {
		uid := replaceNode(t, node)

		_, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node, force)})
		require.ErrorIs(t, err, ErrEarlierNode, "replacement %d", replacement)

		// The garbage collector deletes the object of the earlier Node; envtest runs no collector.
		require.NoError(t, testClient.Delete(t.Context(), &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node}}))

		result := apply(t, w, 1, unhealthy(node, force))
		assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes,
			"replacement %d", replacement)
		assert.True(t, ownedBy(get(t, node), uid), "replacement %d", replacement)
	}

	result := apply(t, w, 1, unhealthy(node, force))
	assert.Empty(t, result.Writes, "the same Node: the forced repeat writes nothing")
}

// A fault that one batch writes twice takes one number and has one reason. A new fault stays an open, and a
// change wins over a repeat.
func TestApplyHealthEvents_FaultWrittenTwice_OneNumberAndReason(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	restart := action(protos.RecommendedAction_RESTART_BM)

	result := apply(t, w, 1, unhealthy(node), unhealthy(node, restart))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)

	result = apply(t, w, 2, unhealthy(node, restart, metadata("forcePublish", "true")), unhealthy(node))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonChange}}}, result.Writes)

	object := get(t, node)
	assert.Equal(t, int64(2), object.Spec.Seq)
	assert.Equal(t, "COMPONENT_RESET", faults(t, object)["48"].RecommendedAction)
}

// A full object rejects a new fault, but it accepts a change. The cap counts all faults of the object, also when
// two device entries or two check entries hold them.
func TestApplyHealthEvents_FullObject_RejectsNewFaultsOnly(t *testing.T) {
	tests := []struct {
		name string
		// secondHalf sets the device entry or the check entry of the second half of the faults. The first half
		// goes to GPU 3 of SysLogsXIDError.
		secondHalf eventOpt
	}{
		{name: "one device entry", secondHalf: func(*protos.HealthEvent) {}},
		{name: "two device entries", secondHalf: entities(ent("GPU", "4"))},
		{name: "two check entries", secondHalf: func(e *protos.HealthEvent) { e.CheckName = "SysLogsSXIDError" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			all := make([]string, v1alpha1.MaxFaults)
			for i := range all {
				all[i] = strconv.Itoa(i)
			}

			half := len(all) / 2
			apply(t, w, 1, unhealthy(node, codes(all[:half]...)), unhealthy(node, codes(all[half:]...), tt.secondHalf))

			result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{
				unhealthy(node, codes("new")), unhealthy(node, codes("0"), action(protos.RecommendedAction_RESTART_BM)),
			})
			require.ErrorIs(t, err, ErrNoRoom)
			assert.EqualError(t, err, "node "+node+": "+ErrNoRoom.Error())
			assert.Equal(t, 1, result.NoRoom)
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonChange}}}, result.Writes,
				"a change needs no room, so the write still happens")
			assert.NotContains(t, faults(t, get(t, node)), "new")

			apply(t, w, 1, healthy(node, codes("1")), unhealthy(node, codes("new")))
			assert.Contains(t, faults(t, get(t, node)), "new", "a clear makes room at once")
		})
	}
}

// A full object rejects a new device entry, but it accepts a new fault of a device entry that it holds. The cap
// counts all device entries of the object, also when two check entries hold them.
func TestApplyHealthEvents_FullObject_RejectsNewDevice(t *testing.T) {
	tests := []struct {
		name string
		// secondHalf sets the check entry of the second half of the device entries.
		secondHalf eventOpt
	}{
		{name: "one check entry", secondHalf: func(*protos.HealthEvent) {}},
		{name: "two check entries", secondHalf: func(e *protos.HealthEvent) { e.CheckName = "SysLogsSXIDError" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			events := make([]*protos.HealthEvent, v1alpha1.MaxDevices)
			for i := range events {
				events[i] = unhealthy(node, entities(ent("NICPort", strconv.Itoa(i))))
				if i >= len(events)/2 {
					tt.secondHalf(events[i])
				}
			}

			apply(t, w, 1, events...)

			result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{
				unhealthy(node, entities(ent("NICPort", "new"))),
			})
			require.ErrorIs(t, err, ErrNoRoom)
			assert.Equal(t, 1, result.NoRoom)

			apply(t, w, 1, unhealthy(node, entities(ent("NICPort", "0")), codes("64")))

			object := get(t, node)
			devices := 0

			for _, check := range object.Spec.Checks {
				devices += len(check.Devices)
			}

			assert.Equal(t, v1alpha1.MaxDevices, devices)
			assert.Len(t, object.Spec.Checks[0].Devices[0].Faults, 2,
				"a new fault of an existing device needs no new device entry")
		})
	}
}

// The writer accepts an event for a Node that does not exist, or for a name that no Node can have. It writes
// nothing for such an event, and it writes the objects of the other nodes of the batch. A read by such a name
// can get another resource, such as the status of another Node.
func TestApplyHealthEvents_NoNode_AcceptsAndWritesNothing(t *testing.T) {
	existing, _ := newNode(t)
	other, _ := newTestWriter()

	apply(t, other, 1, unhealthy(existing))

	tests := []struct{ name, node string }{
		{name: "no node name"},
		{name: "Node does not exist", node: "node-that-does-not-exist"},
		{name: "dot", node: "."},
		{name: "two dots", node: ".."},
		{name: "percent sign", node: "a%b"},
		{name: "status of a Node", node: existing + "/status"},
		{name: "upper case and underscore", node: "UPPER_case"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			valid, _ := newNode(t)
			w, _ := newTestWriter()
			before := get(t, existing).ResourceVersion

			result := apply(t, w, 1, unhealthy(tt.node), unhealthy(valid))
			assert.Equal(t, []NodeWrite{{Node: valid, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
			assert.Equal(t, before, get(t, existing).ResourceVersion, "no write to the object of another Node")

			list := &v1alpha1.NodeHealthList{}
			require.NoError(t, testClient.List(t.Context(), list))

			for _, object := range list.Items {
				assert.NotEqual(t, tt.node, object.Name, "no object for the node name of the event")
			}
		})
	}
}

// The API server accepts a Node name that is a DNS subdomain, also with dots or more than 63 characters. EKS and
// OKE give such names. The writer writes the object of such a Node.
func TestApplyHealthEvents_DNSSubdomainNodeName_WritesObject(t *testing.T) {
	tests := []struct{ name, node string }{
		{name: "EKS name", node: "ip-10-0-0-1.ec2.internal"},
		{name: "OKE name, an IP address", node: "10.0.10.5"},
		{name: "longer than 63 characters",
			node: "dgx-h100-node-0001.rack-042.row-07.datacenter-west.cluster.example.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: tt.node}}
			require.NoError(t, testClient.Create(t.Context(), node))
			deleteAtEnd(t, &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: tt.node}}, node)

			w, _ := newTestWriter()

			result := apply(t, w, 1, unhealthy(tt.node))
			assert.Equal(t, []NodeWrite{{Node: tt.node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
			assert.Contains(t, faults(t, get(t, tt.node)), "48")
		})
	}
}

func TestApplyHealthEvents_EarlierNode_ReturnsErrEarlierNode(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(node))
	replaceNode(t, node)

	_, err := w.ApplyHealthEvents(t.Context(), 2, []*protos.HealthEvent{unhealthy(node, codes("64"))})
	require.ErrorIs(t, err, ErrEarlierNode)
	assert.NotContains(t, faults(t, get(t, node)), "64")
}

func TestApplyHealthEvents_SpecChangedByOtherWriter_ReadsAgainAndWrites(t *testing.T) {
	node, _ := newNode(t)
	first, _ := newTestWriter()
	other, _ := newTestWriter()

	apply(t, first, 1, unhealthy(node, codes("a")))
	apply(t, other, 1, unhealthy(node, codes("b")))

	result := apply(t, first, 1, unhealthy(node, codes("c")))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)

	got := faults(t, get(t, node))
	assert.Equal(t, []int64{1, 2, 3}, []int64{got["a"].Seq, got["b"].Seq, got["c"].Seq},
		"the failed write read the object again and handled the event once more")
}

// Two replicas write the object of one node. Each write is conditional, and the writer whose write fails reads
// the object again and handles its events once more.
func TestApplyHealthEvents_OtherReplicaWroteFirst_ReadsAgain(t *testing.T) {
	t.Run("both create the object", func(t *testing.T) {
		node, _ := newNode(t)
		first, _ := newTestWriter()
		second, recorder := newRecordingWriter()

		// The copy of second has no object when first creates it.
		apply(t, second, 1, healthy(node))
		apply(t, first, 1, unhealthy(node, codes("a")))

		result := apply(t, second, 1, unhealthy(node, codes("b")))
		assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
		assert.Equal(t, []string{"create AlreadyExists", "patch"}, recorder.calls)

		got := faults(t, get(t, node))
		assert.Equal(t, []int64{1, 2}, []int64{got["a"].Seq, got["b"].Seq})
	})

	t.Run("both write the same new fault", func(t *testing.T) {
		node, _ := newNode(t)
		first, _ := newTestWriter()
		second, recorder := newRecordingWriter()

		// The copy of second keeps the generation from before first writes fault b.
		apply(t, first, 1, unhealthy(node, codes("a")))
		apply(t, second, 1, unhealthy(node, codes("a")))
		apply(t, first, 1, unhealthy(node, codes("b")))

		result := apply(t, second, 1, unhealthy(node, codes("b")))
		assert.Empty(t, result.Writes, "the second pass finds the fault open, so it writes nothing")
		assert.Equal(t, []string{"patch Invalid"}, recorder.calls, "the generation test failed")
		assert.Equal(t, int64(2), get(t, node).Spec.Seq)
	})

	t.Run("object deleted and created again with the same generation", func(t *testing.T) {
		node, _ := newNode(t)
		first, recorder := newRecordingWriter()
		second, _ := newTestWriter()

		apply(t, first, 1, unhealthy(node, codes("a")))
		deleted := get(t, node)
		require.NoError(t, testClient.Delete(t.Context(), deleted))
		apply(t, second, 1, unhealthy(node, codes("x"), func(e *protos.HealthEvent) { e.Agent = "other" }))
		require.Equal(t, deleted.Generation, get(t, node).Generation, "only the UID test can stop the patch")

		result := apply(t, first, 1, unhealthy(node, codes("b")))
		assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
		assert.Equal(t, []string{"create", "patch Invalid", "patch"}, recorder.calls)

		object := get(t, node)
		require.Len(t, object.Spec.Checks, 2, "the patch with the indexes of the deleted object did not apply")
		assert.Equal(t, "other", object.Spec.Checks[0].Agent)
		assert.Len(t, object.Spec.Checks[0].Devices[0].Faults, 1)
		assert.Equal(t, int64(2), faults(t, object)["b"].Seq)
	})
}

// A consumer write to status does not change the generation, so it never makes a write of the platform
// connector fail. The write of the connector keeps status.
func TestApplyHealthEvents_StatusWrite_DoesNotFailConnectorWrite(t *testing.T) {
	node, _ := newNode(t)
	w, recorder := newRecordingWriter()

	apply(t, w, 1, unhealthy(node, codes("a")))

	object := get(t, node)
	generation := object.Generation
	object.Status.FaultQuarantine = &v1alpha1.FaultQuarantineStatus{Session: 1,
		State: v1alpha1.QuarantineStateQuarantined}
	require.NoError(t, testClient.Status().Update(t.Context(), object))
	assert.Equal(t, generation, object.Generation, "the status write keeps the generation")

	apply(t, w, 1, unhealthy(node, codes("b")))
	assert.Equal(t, []string{"create", "patch"}, recorder.calls, "the first patch did not fail")

	object = get(t, node)
	assert.Contains(t, faults(t, object), "b")
	require.NotNil(t, object.Status.FaultQuarantine, "the connector write keeps status")
	assert.Equal(t, int64(1), object.Status.FaultQuarantine.Session)
}

func TestApplyHealthEvents_ObjectDeleted_CreatesNewObject(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(node, codes("a")))
	old := get(t, node)
	require.NoError(t, testClient.Delete(t.Context(), old))

	apply(t, w, 1, unhealthy(node, codes("b")))

	object := get(t, node)
	assert.NotEqual(t, old.UID, object.UID)
	assert.Equal(t, int64(1), object.Spec.Seq, "a new object starts its numbers again")
	assert.NotContains(t, faults(t, object), "a", "the old copy is not written again")
}

func TestApplyHealthEvents_ChangeOpenAndClear_KeepUnknownFields(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(node, forced), unhealthy(node, codes("cleared"), entities(ent("GPU", "5"))))

	ops, err := json.Marshal([]patchOp{
		{Op: "add", Path: "/spec/future", Value: "spec"},
		{Op: "add", Path: "/spec/checks/0/future", Value: "check"},
		{Op: "add", Path: "/spec/checks/0/devices/0/future", Value: "device"},
		{Op: "add", Path: "/spec/checks/0/devices/0/faults/0/future", Value: "fault"},
		{Op: "add", Path: "/spec/checks/0/devices/0/faults/0/quarantineOverrides/future", Value: "overrides"},
	})
	require.NoError(t, err)
	require.NoError(t, testClient.Patch(t.Context(), get(t, node), client.RawPatch(types.JSONPatchType, ops)))

	forcedAndSkipped := func(e *protos.HealthEvent) {
		e.QuarantineOverrides = &protos.BehaviourOverrides{Force: true, Skip: true}
	}

	apply(t, w, 1, unhealthy(node, forcedAndSkipped, action(protos.RecommendedAction_RESTART_BM)),
		unhealthy(node, codes("new")), healthy(node, codes("cleared"), entities(ent("GPU", "5"))))

	raw := rawObject(t, node)

	for path, want := range map[string]string{
		"spec.future":                                                 "spec",
		"spec.checks.0.future":                                        "check",
		"spec.checks.0.devices.0.future":                              "device",
		"spec.checks.0.devices.0.faults.0.future":                     "fault",
		"spec.checks.0.devices.0.faults.0.quarantineOverrides.future": "overrides",
	} {
		assert.Equal(t, want, lookup(raw, path), path)
	}

	got := faults(t, get(t, node))
	assert.Equal(t, "RESTART_BM", got["48"].RecommendedAction)
	assert.Equal(t, &v1alpha1.BehaviourOverrides{Force: true, Skip: true}, got["48"].QuarantineOverrides)
	assert.Contains(t, got, "new")
	assert.NotContains(t, got, "cleared")
}

// lookup returns the value at a dotted path of an unstructured object, with numbers as list indexes.
func lookup(object map[string]any, path string) any {
	var value any = object

	for _, part := range strings.Split(path, ".") {
		switch v := value.(type) {
		case map[string]any:
			value = v[part]
		case []any:
			i, err := strconv.Atoi(part)
			if err != nil || i >= len(v) {
				return nil
			}

			value = v[i]
		default:
			return nil
		}
	}

	return value
}

func TestApplyHealthEvents_EventsForTwoNodes_OneWriteForEachNode(t *testing.T) {
	first, _ := newNode(t)
	second, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(first, codes("a")))
	before := get(t, first).Generation

	result := apply(t, w, 1, unhealthy(first, codes("b")), unhealthy(second), healthy(first, codes("a")),
		unhealthy(first, codes("c")))
	assert.Equal(t, []NodeWrite{
		{Node: first, Reasons: []WriteReason{ReasonOpen, ReasonClear}},
		{Node: second, Reasons: []WriteReason{ReasonOpen}},
	}, result.Writes)

	object := get(t, first)
	assert.Equal(t, before+1, object.Generation, "one write for the node")
	assert.Equal(t, int64(3), object.Spec.Seq, "two faults written, so two numbers; the clear takes none")
	assert.ElementsMatch(t, []string{"b", "c"}, keys(faults(t, object)))
}

func keys(m map[string]v1alpha1.Fault) []string {
	return slices.Collect(maps.Keys(m))
}

// Batches on several connections of one Writer run at the same time, for the same nodes. Connection c opens
// fault c-i in round i, and each odd round also clears the fault of the round before. The events set
// forcePublish, so the batches also share the forcePublish state of the writer.
func TestApplyHealthEvents_ConcurrentBatches_EachFaultOneNumber(t *testing.T) {
	const connections, rounds = 4, 4

	w, _ := newTestWriter()

	var nodes []string

	for range 3 {
		node, _ := newNode(t)
		nodes = append(nodes, node)
	}

	var wg sync.WaitGroup

	for conn := range uint64(connections) {
		wg.Go(func() {
			for i := range rounds {
				var events []*protos.HealthEvent

				for _, node := range nodes {
					events = append(events, unhealthy(node, codes(fmt.Sprintf("%d-%d", conn, i)),
						metadata("forcePublish", "true")))
					if i%2 == 1 {
						events = append(events, healthy(node, codes(fmt.Sprintf("%d-%d", conn, i-1))))
					}
				}

				_, err := w.ApplyHealthEvents(t.Context(), conn, events)
				assert.NoError(t, err)
			}
		})
	}

	wg.Wait()

	var want []string

	for conn := range connections {
		for i := 1; i < rounds; i += 2 {
			want = append(want, fmt.Sprintf("%d-%d", conn, i))
		}
	}

	for _, node := range nodes {
		object := get(t, node)
		got := faults(t, object)
		assert.ElementsMatch(t, want, keys(got), node)
		assert.Equal(t, int64(connections*rounds), object.Spec.Seq, "%s: one number for each batch", node)

		numbered := map[int64]bool{}

		for code, fault := range got {
			assert.False(t, numbered[fault.Seq], "%s: seq %d twice", node, fault.Seq)
			assert.LessOrEqual(t, fault.Seq, object.Spec.Seq, "%s: fault %s", node, code)
			numbered[fault.Seq] = true
		}
	}
}

func TestApplyHealthEvents_CanceledContext_StopsBatch(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := w.ApplyHealthEvents(ctx, 1, []*protos.HealthEvent{unhealthy(node)})
	require.ErrorIs(t, err, context.Canceled)

	getErr := testClient.Get(t.Context(), client.ObjectKey{Name: node}, &v1alpha1.NodeHealth{})
	assert.True(t, apierrors.IsNotFound(getErr))
}

func TestApplyHealthEvents_Sweep_DropsOnlyIdleCopiesAndConnections(t *testing.T) {
	node, _ := newNode(t)
	used, _ := newNode(t)
	w, clock := newTestWriter()

	apply(t, w, 1, unhealthy(node))
	apply(t, w, 3, unhealthy(used))
	require.Len(t, w.copies, 2)
	require.Len(t, w.connections, 2)

	clock.Add(DefaultCopyIdleTime - sweepInterval)
	apply(t, w, 3, unhealthy(used))

	clock.Add(sweepInterval)
	apply(t, w, 2, unhealthy(node+"-gone"))

	assert.NotContains(t, w.copies, node, "the copy of a node with no event for copyIdleTime is dropped")
	assert.NotContains(t, w.connections, uint64(1), "a connection with no batch for copyIdleTime is dropped")
	assert.Contains(t, w.copies, used, "the copy of a node with an event in the last copyIdleTime stays")
	assert.Contains(t, w.connections, uint64(3), "a connection with a batch in the last copyIdleTime stays")
}

// A connection that sends batches for other nodes keeps the nodes that it saw. The writer drops the copy of a
// quiet node after copyIdleTime. The new copy is not valid, so the writer reads the Node and the object again at
// the next event for the node.
func TestApplyHealthEvents_CopyDroppedOnBusyConnection_ReadsAgainAndWrites(t *testing.T) {
	quiet, _ := newNode(t)
	busy, _ := newNode(t)
	w, clock := newTestWriter()

	apply(t, w, 1, unhealthy(quiet))

	for range 2 {
		clock.Add(DefaultCopyIdleTime / 2)
		apply(t, w, 1, unhealthy(busy))
	}

	require.NotContains(t, w.copies, quiet, "the sweep dropped the copy of the quiet node")
	require.Contains(t, w.connections, uint64(1), "the connection stays, and it saw the quiet node")

	result := apply(t, w, 1, unhealthy(quiet, codes("64")))
	assert.Equal(t, []NodeWrite{{Node: quiet, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
	assert.Contains(t, faults(t, get(t, quiet)), "64")
}

// After a failed write, the writer reads the object again and writes once more. If that write also fails and is
// not in the object, the batch fails. So the deployment platform connector replies UNAVAILABLE.
func TestApplyHealthEvents_WriteFailsTwice_ReturnsError(t *testing.T) {
	tests := []struct {
		name string
		// existing creates the object before the writes fail, so that the writer patches it.
		existing bool
		want     string
	}{
		{name: "new object", want: "create InternalError"},
		{name: "existing object", existing: true, want: "patch InternalError"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, recorder := newRecordingWriter()

			if tt.existing {
				apply(t, w, 1, unhealthy(node))
			}

			resourceVersion := func() string {
				object := &v1alpha1.NodeHealth{}
				err := testClient.Get(t.Context(), client.ObjectKey{Name: node}, object)
				require.NoError(t, client.IgnoreNotFound(err))

				return object.ResourceVersion
			}
			before := resourceVersion()
			recorder.calls, recorder.fail = nil, apierrors.NewInternalError(errors.New("etcd is down"))

			result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node, codes("64"))})
			require.Error(t, err)
			assert.NotErrorIs(t, err, ErrNoRoom)
			assert.Empty(t, result.Writes)
			assert.Equal(t, []string{tt.want, tt.want}, recorder.calls,
				"the writer read the object again and tried once more")
			assert.Equal(t, before, resourceVersion(), "the stored object is unchanged")
		})
	}
}

// The API server stores a write, but the writer gets an error, as when the reply is lost. The writer reads the
// object again and finds the spec of the batch. So it accepts the batch with no second write. A second pass
// writes the forcePublish report again, with one more number. The writer also records the forcePublish report
// of the connection, so the same report again writes nothing.
func TestApplyHealthEvents_FailedWriteThatWasStored_AcceptsBatchWithNoSecondWrite(t *testing.T) {
	drainSkipped := func(e *protos.HealthEvent) { e.DrainOverrides = &protos.BehaviourOverrides{Skip: true} }

	tests := []struct {
		name string
		// before holds one batch for each item: the options of an unhealthy event that the writer applies before
		// the forcePublish report.
		before     [][]eventOpt
		wantCall   string
		wantReason WriteReason
		wantSeq    int64
	}{
		{name: "patch", before: [][]eventOpt{{}}, wantCall: "patch Timeout", wantReason: ReasonForcePublish,
			wantSeq: 2},
		{
			// The second event clears the force flag, so the stored override object sets no flag.
			name: "patch that keeps an override object with no flag", before: [][]eventOpt{{forced}, {}},
			wantCall: "patch Timeout", wantReason: ReasonForcePublish, wantSeq: 3,
		},
		{
			// The second event clears the skip flag, so the stored drain override object sets no flag.
			name: "patch that keeps a drain override object with no flag", before: [][]eventOpt{{drainSkipped}, {}},
			wantCall: "patch Timeout", wantReason: ReasonForcePublish, wantSeq: 3,
		},
		{name: "create", wantCall: "create Timeout", wantReason: ReasonOpen, wantSeq: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, recorder := newRecordingWriter()

			for _, opts := range tt.before {
				apply(t, w, 1, unhealthy(node, opts...))
			}

			recorder.calls, recorder.lostReply = nil, apierrors.NewTimeoutError("the reply is lost", 0)

			result := apply(t, w, 2, unhealthy(node, metadata("forcePublish", "true")))
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{tt.wantReason}}}, result.Writes)
			assert.Equal(t, []string{tt.wantCall}, recorder.calls, "one write")
			assert.Equal(t, tt.wantSeq, get(t, node).Spec.Seq, "one more number")

			result = apply(t, w, 2, unhealthy(node, metadata("forcePublish", "true")))
			assert.Empty(t, result.Writes, "the connection already wrote its forcePublish report")
			assert.Equal(t, []string{tt.wantCall}, recorder.calls, "no write for the same report")
		})
	}
}

// The first patch fails its generation test, because another writer changed spec. The API server stores the
// second patch, but the writer gets an error, as when the reply is lost. The writer reads the object again and
// finds the spec of the second pass. So it accepts the batch with no third write. The connection also records
// its forcePublish report, so the same report again writes nothing.
func TestApplyHealthEvents_FailedSecondWriteThatWasStored_AcceptsBatchWithNoThirdWrite(t *testing.T) {
	node, _ := newNode(t)
	w, recorder := newRecordingWriter()
	other, _ := newTestWriter()
	force := metadata("forcePublish", "true")

	apply(t, w, 1, unhealthy(node))
	apply(t, other, 1, unhealthy(node, codes("64")))

	recorder.calls, recorder.lostReply = nil, apierrors.NewTimeoutError("the reply is lost", 0)

	result := apply(t, w, 1, unhealthy(node, force))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonForcePublish}}}, result.Writes)
	assert.Equal(t, []string{"patch Invalid", "patch Timeout"}, recorder.calls, "two writes")
	assert.Equal(t, int64(3), get(t, node).Spec.Seq, "one more number")

	result = apply(t, w, 1, unhealthy(node, force))
	assert.Empty(t, result.Writes, "the connection already wrote its forcePublish report")
	assert.Equal(t, []string{"patch Invalid", "patch Timeout"}, recorder.calls, "no write for the same report")
}

// The API server stores a write, but the writer gets an error, as when the reply is lost. Before the writer reads
// the object again, a Node with the same name replaces the Node. So the stored write is in the object of the
// earlier Node, which the garbage collector deletes. The writer rejects the batch, also when the stored write is
// the second write. So the monitor sends the batch again, and the batch then fails with ErrEarlierNode.
func TestApplyHealthEvents_NodeReplacedAfterLostReply_ReturnsErrEarlierNode(t *testing.T) {
	tests := []struct {
		name string
		// existing creates the object before the batch, so that the writer patches it.
		existing bool
		// conflict makes another writer change spec first. So the first patch fails, and the reply of the
		// second patch is lost.
		conflict bool
		// wantEarlier is true when the first attempt fails with ErrEarlierNode, and false when it fails with the
		// error of the second write.
		wantEarlier bool
	}{
		{name: "create", wantEarlier: true},
		{name: "patch", existing: true, wantEarlier: true},
		{name: "second patch", existing: true, conflict: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, oldUID := newNode(t)
			w, recorder := newRecordingWriter()

			if tt.existing {
				apply(t, w, 1, unhealthy(node))
			}

			if tt.conflict {
				other, _ := newTestWriter()
				apply(t, other, 1, unhealthy(node, codes("64")))
			}

			recorder.lostReply = apierrors.NewTimeoutError("the reply is lost", 0)
			recorder.onLostReply = func() { replaceNode(t, node) }

			batch := []*protos.HealthEvent{unhealthy(node, codes("79"))}

			_, err := w.ApplyHealthEvents(t.Context(), 1, batch)
			require.Error(t, err, "the writer rejects the stored write")
			assert.Equal(t, tt.wantEarlier, errors.Is(err, ErrEarlierNode), "the error: %v", err)

			_, err = w.ApplyHealthEvents(t.Context(), 1, batch)
			require.ErrorIs(t, err, ErrEarlierNode, "the batch sent again")
			assert.Equal(t, oldUID, get(t, node).OwnerReferences[0].UID, "the object still belongs to the earlier Node")
		})
	}
}

// replaceNode deletes the Node and creates a Node with the same name, as when a machine joins again. envtest
// runs no garbage collector, so the object of the earlier Node stays.
func replaceNode(t *testing.T, node string) types.UID {
	t.Helper()

	require.NoError(t, testClient.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}}))

	replacement := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}}
	require.NoError(t, testClient.Create(t.Context(), replacement))

	return replacement.UID
}

// A new Node can report the same fault before the garbage collector removes the earlier NodeHealth.
// The connector must reply UNAVAILABLE so that the monitor retries the report after garbage collection.
func TestApplyHealthEvents_NodeReplacedBeforeRepeat_ReturnsErrEarlierNode(t *testing.T) {
	node, oldUID := newNode(t)
	w, _ := newTestWriter()
	report := unhealthy(node)

	apply(t, w, 1, report)
	old := get(t, node)
	newUID := replaceNode(t, node)
	require.NotEqual(t, oldUID, newUID)

	result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{report})
	require.ErrorIs(t, err, ErrEarlierNode)
	assert.Empty(t, result.Writes)
	assert.Equal(t, old.ResourceVersion, get(t, node).ResourceVersion)

	require.NoError(t, testClient.Delete(t.Context(), old))
	result = apply(t, w, 1, report)
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
	assert.Equal(t, newUID, get(t, node).OwnerReferences[0].UID)
}

// A connection can already have sent events for a node, for example from a monitor that reports about other
// nodes. Such a connection must not write to the object of an earlier Node, or create an object that names it.
func TestApplyHealthEvents_NodeReplaced_SameConnectionChecksNodeBeforeWrite(t *testing.T) {
	t.Run("object of the earlier Node", func(t *testing.T) {
		node, oldUID := newNode(t)
		w, _ := newTestWriter()

		apply(t, w, 1, unhealthy(node))
		replaceNode(t, node)

		_, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node, codes("64"))})
		require.ErrorIs(t, err, ErrEarlierNode)

		object := get(t, node)
		assert.Equal(t, oldUID, object.OwnerReferences[0].UID)
		assert.NotContains(t, faults(t, object), "64", "no write to the object that the garbage collector deletes")
	})

	t.Run("no object yet", func(t *testing.T) {
		node, _ := newNode(t)
		w, _ := newTestWriter()

		apply(t, w, 1, healthy(node))
		newUID := replaceNode(t, node)

		apply(t, w, 1, unhealthy(node))
		assert.Equal(t, newUID, get(t, node).OwnerReferences[0].UID, "the new object belongs to the new Node")
	})
}

// A full object rejects a new fault. When another writer makes room, the next attempt on the same connection
// sees the room, because a rejection that writes nothing reads the object again.
func TestApplyHealthEvents_FullObject_SeesRoomThatOtherWriterMade(t *testing.T) {
	node, _ := newNode(t)
	first, _ := newTestWriter()
	other, _ := newTestWriter()

	all := make([]string, v1alpha1.MaxFaults)
	for i := range all {
		all[i] = strconv.Itoa(i)
	}

	apply(t, first, 1, unhealthy(node, codes(all...)))

	_, err := first.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node, codes("new"))})
	require.ErrorIs(t, err, ErrNoRoom)

	apply(t, other, 1, healthy(node, codes("0")))

	result := apply(t, first, 1, unhealthy(node, codes("new")))
	assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
	assert.Contains(t, faults(t, get(t, node)), "new")
}

// The no-room count is the number of new faults that stayed out. It counts each fault once, also when the
// monitor repeats the fault in one batch. A fault that a later clear of the batch made room for is no
// rejection.
func TestApplyHealthEvents_FullObject_CountsEachRejectedFaultOnce(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	all := make([]string, v1alpha1.MaxFaults)
	for i := range all {
		all[i] = strconv.Itoa(i)
	}

	apply(t, w, 1, unhealthy(node, codes(all...)))

	result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{
		unhealthy(node, codes("new")), unhealthy(node, codes("new")), unhealthy(node, codes("new")),
	})
	require.ErrorIs(t, err, ErrNoRoom)
	assert.Equal(t, 1, result.NoRoom)

	result = apply(t, w, 1, unhealthy(node, codes("new")), healthy(node, codes("0")), unhealthy(node, codes("new")))
	assert.Zero(t, result.NoRoom)
	assert.Contains(t, faults(t, get(t, node)), "new")
}

// The garbage collector never deletes an object with no Node as its owner. For example, a delete of its Node
// that orphans the dependents leaves such an object. The writer refuses it with an error that says to delete
// it.
func TestApplyHealthEvents_ObjectWithoutNodeOwner_ReturnsErrNoNodeOwner(t *testing.T) {
	node, _ := newNode(t)
	w, _ := newTestWriter()

	apply(t, w, 1, unhealthy(node))

	ops, err := json.Marshal([]patchOp{{Op: opRemove, Path: "/metadata/ownerReferences"}})
	require.NoError(t, err)
	require.NoError(t, testClient.Patch(t.Context(), get(t, node), client.RawPatch(types.JSONPatchType, ops)))

	_, err = w.ApplyHealthEvents(t.Context(), 2, []*protos.HealthEvent{unhealthy(node, codes("64"))})
	require.ErrorIs(t, err, ErrNoNodeOwner)
	assert.ErrorContains(t, err, "delete the object")
}
