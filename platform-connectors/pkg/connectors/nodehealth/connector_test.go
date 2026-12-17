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

package nodehealth

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/ringbuffer"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
)

var (
	testEnv    *envtest.Environment
	testClient client.Client
)

func TestMain(m *testing.M) {
	// A database install imports this package but builds no Connector, so it must export none of these.
	for _, metric := range []prometheus.Collector{writes, rejectedFaults, droppedFaults} {
		if prometheus.Unregister(metric) {
			fmt.Fprintln(os.Stderr, "a metric of the Kubernetes store connector is registered before New")
			os.Exit(1)
		}
	}

	os.Exit(runWithEnvtest(m))
}

func runWithEnvtest(m *testing.M) int {
	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{filepath.Join("..", "..", "..", "..", "distros", "kubernetes", "nvsentinel",
			"charts", "k8s-datastore", "crds", "healthevents.dgxc.nvidia.com_nodehealths.yaml")},
		ErrorIfCRDPathMissing: true,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start envtest: %v\n", err)

		return 1
	}

	defer func() {
		if err := testEnv.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "stop envtest: %v\n", err)
		}
	}()

	if testClient, err = k8sstore.NewClient(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "new client: %v\n", err)

		return 1
	}

	return m.Run()
}

var nodeCount int

func newNode(t *testing.T) string {
	t.Helper()

	nodeCount++
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pc-node-%d", nodeCount)}}
	require.NoError(t, testClient.Create(t.Context(), node))
	deleteAtEnd(t, &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node.Name}}, node)

	return node.Name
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

func xid(node string, codes ...string) *pb.HealthEvent {
	return &pb.HealthEvent{
		Agent: "syslog-health-monitor", CheckName: "SysLogsXIDError", ComponentClass: "GPU", Version: 1,
		NodeName: node, IsFatal: true, ErrorCode: codes, RecommendedAction: pb.RecommendedAction_COMPONENT_RESET,
		EntitiesImpacted:   []*pb.Entity{{EntityType: "GPU", EntityValue: "3"}},
		GeneratedTimestamp: timestamppb.Now(), ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION,
	}
}

func openCodes(t *testing.T, node string) []string {
	t.Helper()

	object := &v1alpha1.NodeHealth{}
	require.NoError(t, testClient.Get(t.Context(), client.ObjectKey{Name: node}, object))

	var open []string

	for _, check := range object.Spec.Checks {
		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				open = append(open, fault.ErrorCode)
			}
		}
	}

	return open
}

// fill opens every fault that one object has room for.
func fill(t *testing.T, c *Connector, node string) {
	t.Helper()

	all := make([]string, v1alpha1.MaxFaults)
	for i := range all {
		all[i] = strconv.Itoa(i)
	}

	require.NoError(t, c.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, all...)}}))
}

// ADR-067: the connector uses only the EXECUTE_REMEDIATION events, healthy or unhealthy. For example, a node
// can get the label nvsentinel.dgxc.nvidia.com/managed=false after a fault opened. Its later events are
// STORE_ONLY, and they must not clear the fault.
func TestProcessBatch_MixedStrategies_WritesOnlyExecuteRemediationEvents(t *testing.T) {
	const (
		remediate = pb.ProcessingStrategy_EXECUTE_REMEDIATION
		storeOnly = pb.ProcessingStrategy_STORE_ONLY
		analyse   = pb.ProcessingStrategy_STORE_AND_ANALYSE
	)

	type event struct {
		code     string
		healthy  bool
		strategy pb.ProcessingStrategy
	}

	tests := []struct {
		name string
		// open is the error code of a fault that an earlier batch opens, or empty.
		open     string
		events   []event
		wantOpen []string
		// wantOpenWrites is the increase of the writes metric with the reason open.
		wantOpenWrites float64
	}{
		{
			name: "only the EXECUTE_REMEDIATION event opens a fault",
			events: []event{
				{code: "remediate", strategy: remediate},
				{code: "store-only", strategy: storeOnly},
				{code: "analyse", strategy: analyse},
			},
			wantOpen:       []string{"remediate"},
			wantOpenWrites: 1,
		},
		{
			name:     "a healthy STORE_ONLY event clears no fault",
			open:     "48",
			events:   []event{{code: "48", healthy: true, strategy: storeOnly}},
			wantOpen: []string{"48"},
		},
		{
			name:     "a healthy STORE_AND_ANALYSE event clears no fault",
			open:     "48",
			events:   []event{{code: "48", healthy: true, strategy: analyse}},
			wantOpen: []string{"48"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newNode(t)
			c := New(k8sstore.NewWriter(testClient, 0), nil, 0)

			if tt.open != "" {
				require.NoError(t, c.ProcessBatch(t.Context(),
					&pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, tt.open)}}))
			}

			batch := &pb.HealthEvents{}

			for _, e := range tt.events {
				event := xid(node, e.code)
				event.IsHealthy, event.IsFatal, event.ProcessingStrategy = e.healthy, !e.healthy, e.strategy
				batch.Events = append(batch.Events, event)
			}

			opens := testutil.ToFloat64(writes.WithLabelValues(node, string(k8sstore.ReasonOpen)))
			require.NoError(t, c.ProcessBatch(connectors.WithConnection(t.Context(), 1), batch))

			assert.Equal(t, tt.wantOpen, openCodes(t, node))
			assert.Equal(t, opens+tt.wantOpenWrites,
				testutil.ToFloat64(writes.WithLabelValues(node, string(k8sstore.ReasonOpen))))
		})
	}
}

func TestProcessBatch_FullObject_ResourceExhausted(t *testing.T) {
	node := newNode(t)
	c := New(k8sstore.NewWriter(testClient, 0), nil, 0)
	fill(t, c, node)

	before := testutil.ToFloat64(rejectedFaults)

	err := c.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, "new")}})
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), "got %v", err)
	assert.Equal(t, before+1, testutil.ToFloat64(rejectedFaults))
}

func TestProcessBatch_EarlierNode_UnavailableBeforeResourceExhausted(t *testing.T) {
	full := newNode(t)
	replaced := newNode(t)
	c := New(k8sstore.NewWriter(testClient, 0), nil, 0)

	fill(t, c, full)
	require.NoError(t, c.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(replaced, "48")}}))

	// envtest runs no garbage collector, so the object of the deleted Node stays.
	require.NoError(t, testClient.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: replaced}}))
	require.NoError(t, testClient.Create(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: replaced}}))

	ctx := connectors.WithConnection(t.Context(), 2)
	err := c.ProcessBatch(ctx, &pb.HealthEvents{Events: []*pb.HealthEvent{xid(full, "new"), xid(replaced, "64")}})
	assert.Equal(t, codes.Unavailable, status.Code(err), "UNAVAILABLE is the first reply that applies, got %v", err)
}

// The DaemonSet writes the EXECUTE_REMEDIATION events of each queued batch in order, with the connection that
// its request gave it. A forcePublish repeat writes once on each connection.
func TestFetchAndProcessHealthMetric_QueuedBatches_WrittenWithTheirOrigin(t *testing.T) {
	// queued is one batch that a request queues. Its events have no node: the test sets the node.
	type queued struct {
		conn   uint64
		events []*pb.HealthEvent
	}

	analyse, storeOnly := xid("", "analyse"), xid("", "store-only")
	analyse.ProcessingStrategy = pb.ProcessingStrategy_STORE_AND_ANALYSE
	storeOnly.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY

	forced := xid("", "48")
	forced.Metadata = map[string]string{model.MetadataForcePublish: "true"}

	tests := []struct {
		name     string
		batches  []queued
		wantOpen []string
		wantSeq  int64
		// wantForcePublish is the number of writes with the reason force_publish.
		wantForcePublish float64
	}{
		{
			name: "two batches of one connection",
			batches: []queued{
				{conn: 3, events: []*pb.HealthEvent{xid("", "48")}},
				{conn: 3, events: []*pb.HealthEvent{xid("", "64")}},
			},
			wantOpen: []string{"48", "64"},
			wantSeq:  2,
		},
		{
			name:     "a batch with STORE_AND_ANALYSE and STORE_ONLY events",
			batches:  []queued{{conn: 3, events: []*pb.HealthEvent{xid("", "48"), analyse, storeOnly}}},
			wantOpen: []string{"48"},
			wantSeq:  1,
		},
		{
			name: "forcePublish repeats on two connections",
			batches: []queued{
				{conn: 21, events: []*pb.HealthEvent{xid("", "48")}},
				{conn: 21, events: []*pb.HealthEvent{forced}},
				{conn: 21, events: []*pb.HealthEvent{forced}},
				{conn: 22, events: []*pb.HealthEvent{forced}},
			},
			wantOpen:         []string{"48"},
			wantSeq:          3,
			wantForcePublish: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newNode(t)
			queue := ringbuffer.NewRingBuffer("nodehealth-write-test", t.Context())
			c := New(k8sstore.NewWriter(testClient, 0), queue, 0)

			for _, b := range tt.batches {
				for _, e := range b.events {
					e.NodeName = node
				}

				require.NoError(t, queue.ProcessBatch(connectors.WithConnection(t.Context(), b.conn),
					&pb.HealthEvents{Events: b.events}))
			}

			queue.ShutDownHealthMetricQueue()

			c.FetchAndProcessHealthMetric(t.Context())

			object := &v1alpha1.NodeHealth{}
			require.NoError(t, testClient.Get(t.Context(), client.ObjectKey{Name: node}, object))
			assert.Equal(t, tt.wantOpen, openCodes(t, node))
			assert.Equal(t, tt.wantSeq, object.Spec.Seq)
			assert.Equal(t, tt.wantForcePublish,
				testutil.ToFloat64(writes.WithLabelValues(node, string(k8sstore.ReasonForcePublish))))
		})
	}
}

// A new fault that finds no room gets only the retries, also with a retry window. The clears that make room wait
// behind its batch.
func TestFetchAndProcessHealthMetric_FullObject_RetriesThenDropsNewFault(t *testing.T) {
	logs := captureLogs(t)
	node := newNode(t)
	queue := ringbuffer.NewRingBuffer("nodehealth-full-test", t.Context(),
		ringbuffer.WithRetryConfig(time.Millisecond, 2*time.Millisecond))
	c := New(k8sstore.NewWriter(testClient, 0), queue, 2)
	c.retryWindow = time.Hour
	fill(t, c, node)

	rejected, dropped := testutil.ToFloat64(rejectedFaults), testutil.ToFloat64(droppedFaults)
	clear0 := xid(node, "0")
	clear0.IsHealthy, clear0.IsFatal = true, false

	clear1 := xid(node, "1")
	clear1.IsHealthy, clear1.IsFatal = true, false

	require.NoError(t, queue.ProcessBatch(t.Context(),
		&pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, "new"), clear0, xid(node, "newer")}}))
	require.NoError(t, queue.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{clear1}}))
	queue.ShutDownHealthMetricQueue()

	// A window that holds the batch keeps the loop on it until this context ends.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	c.FetchAndProcessHealthMetric(ctx)

	open := openCodes(t, node)
	assert.NotContains(t, open, "1", "the loop writes the next batch after it drops one")
	assert.NotContains(t, open, "0", "the clear of the batch is written")
	assert.Contains(t, open, "newer", "the clear made room for one new fault")
	assert.NotContains(t, open, "new", "a new fault with no room in its turn is dropped after the retries")
	assert.Equal(t, rejected+3, testutil.ToFloat64(rejectedFaults), "one reject at each of the three attempts")
	assert.Equal(t, dropped+1, testutil.ToFloat64(droppedFaults))
	assert.Contains(t, logs.String(), `level=ERROR msg="Max retries exceeded before the batch was written to `+
		`NodeHealth objects, dropping its unwritten events permanently"`)
}

// failingCreates fails the first creates with UNAVAILABLE, as an API server does while it restarts.
type failingCreates struct {
	client.Client
	failures int
}

func (c *failingCreates) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if c.failures > 0 {
		c.failures--

		return apierrors.NewServiceUnavailable("the API server restarts")
	}

	return c.Client.Create(ctx, obj, opts...)
}

// After a short failure of the API server, a retry writes the batch. The DaemonSet drops nothing and logs no
// drop, and it writes the next batch after it.
func TestFetchAndProcessHealthMetric_TransientWriteFailure_RetryWritesBatchInOrder(t *testing.T) {
	const name = "nodehealth-recover-test"

	logs := captureLogs(t)
	node := newNode(t)
	queue := ringbuffer.NewRingBuffer(name, t.Context(), ringbuffer.WithRetryConfig(time.Millisecond, 2*time.Millisecond))
	// After a failed write, the writer reads the object again and writes once more. So two failures fail one try.
	c := New(k8sstore.NewWriter(&failingCreates{Client: testClient, failures: 2}, 0), queue, 3)

	dropped, retries := testutil.ToFloat64(droppedFaults), queueRetries(t, name)

	for _, code := range []string{"48", "64"} {
		require.NoError(t, queue.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, code)}}))
	}

	queue.ShutDownHealthMetricQueue()

	c.FetchAndProcessHealthMetric(t.Context())

	assert.Equal(t, []string{"48", "64"}, openCodes(t, node))
	assert.Equal(t, retries+1, queueRetries(t, name), "one retry")
	assert.Equal(t, dropped, testutil.ToFloat64(droppedFaults))
	assert.NotContains(t, logs.String(), "dropping")
}

// The DaemonSet keeps a failed batch for the retry window, also after its retries are used. So the batch survives a
// restart of the API server. A later retry writes the batch, and the DaemonSet drops nothing and logs no drop.
func TestFetchAndProcessHealthMetric_FailuresInTheRetryWindow_WriteTheBatch(t *testing.T) {
	const name = "nodehealth-window-test"

	logs := captureLogs(t)
	node := newNode(t)
	queue := ringbuffer.NewRingBuffer(name, t.Context(), ringbuffer.WithRetryConfig(time.Millisecond, 2*time.Millisecond))
	// Two failures fail one try. So ten failures fail the first attempt and four retries, and only the window keeps
	// the batch after the first retry.
	c := New(k8sstore.NewWriter(&failingCreates{Client: testClient, failures: 10}, 0), queue, 1)
	c.retryWindow = time.Minute

	retries := queueRetries(t, name)

	require.NoError(t, queue.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, "48")}}))
	queue.ShutDownHealthMetricQueue()

	c.FetchAndProcessHealthMetric(t.Context())

	assert.Equal(t, []string{"48"}, openCodes(t, node))
	assert.Equal(t, retries+5, queueRetries(t, name), "the retry that writes the batch is the fifth")
	assert.NotContains(t, logs.String(), "dropping")
}

// The retry window ends. The DaemonSet drops a batch that still fails after its retries and the window, and then
// writes the next batch. So a batch that always fails holds the queue only for the window.
func TestFetchAndProcessHealthMetric_FailuresAfterTheRetryWindow_DropTheBatch(t *testing.T) {
	const window = 200 * time.Millisecond

	logs := captureLogs(t)
	stuck, other := newNode(t), newNode(t)
	// The object of other exists, so its next write is a patch, which failingCreates does not fail.
	require.NoError(t, New(k8sstore.NewWriter(testClient, 0), nil, 0).ProcessBatch(t.Context(),
		&pb.HealthEvents{Events: []*pb.HealthEvent{xid(other, "48")}}))

	queue := ringbuffer.NewRingBuffer("nodehealth-window-end-test", t.Context(),
		ringbuffer.WithRetryConfig(time.Millisecond, 2*time.Millisecond))
	c := New(k8sstore.NewWriter(&failingCreates{Client: testClient, failures: math.MaxInt}, 0), queue, 1)
	c.retryWindow = window

	for _, event := range []*pb.HealthEvent{xid(stuck, "48"), xid(other, "64")} {
		require.NoError(t, queue.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{event}}))
	}

	queue.ShutDownHealthMetricQueue()

	// A window that does not end keeps the loop on the first batch until this context ends.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	start := time.Now()
	c.FetchAndProcessHealthMetric(ctx)

	assert.GreaterOrEqual(t, time.Since(start), window, "the window keeps the batch after its retry")
	assert.Equal(t, []string{"48", "64"}, openCodes(t, other), "the loop writes the next batch after the drop")
	assert.Contains(t, logs.String(), `level=ERROR msg="Max retries exceeded before the batch was written to `+
		`NodeHealth objects, dropping its unwritten events permanently"`)
	assert.NotContains(t, logs.String(), "Stopped before")
}

// kubeconfigOf writes a kubeconfig of user for the envtest API server and returns its path.
func kubeconfigOf(t *testing.T, user envtest.User) string {
	t.Helper()

	added, err := testEnv.AddUser(user, nil)
	require.NoError(t, err)

	kubeconfig, err := added.KubeConfig()
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, kubeconfig, 0o600))

	return path
}

// Initialize and the writes need only these rules: get on Nodes; get, create and patch on NodeHealth objects;
// and get on the NodeHealth CRD. The connector never lists or watches NodeHealth objects or Nodes.
func TestInitialize_OnlyTheNeededRules_StartsAndWrites(t *testing.T) {
	const user = "nodehealth-writer"

	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get"}},
			{
				APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"nodehealths"},
				Verbs: []string{"get", "create", "patch"},
			},
			{
				APIGroups: []string{"apiextensions.k8s.io"}, Resources: []string{"customresourcedefinitions"},
				ResourceNames: []string{k8sstore.CRDName}, Verbs: []string{"get"},
			},
		},
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: user},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}

	for _, object := range []client.Object{role, binding} {
		require.NoError(t, testClient.Create(t.Context(), object))
		deleteAtEnd(t, object)
	}

	path := kubeconfigOf(t, envtest.User{Name: user})

	// The authorizer of the API server sees a new binding after a short time.
	var c *Connector

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		var err error

		c, err = Initialize(t.Context(), nil, path, 50, 100, time.Minute, 3, 5*time.Minute)
		assert.NoError(collect, err)
	}, 10*time.Second, 50*time.Millisecond)

	assert.Equal(t, 5*time.Minute, c.retryWindow, "the DaemonSet loop gets the retry window")

	node := newNode(t)
	first, second := connectors.WithConnection(t.Context(), 1), connectors.WithConnection(t.Context(), 2)
	clear48 := xid(node, "48")
	clear48.IsHealthy, clear48.IsFatal = true, false

	require.NoError(t, c.ProcessBatch(first, &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, "48")}}), "create")
	require.NoError(t, c.ProcessBatch(first, &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, "64")}}), "patch")
	require.NoError(t, c.ProcessBatch(second, &pb.HealthEvents{Events: []*pb.HealthEvent{clear48}}),
		"read and patch on a new connection")
	assert.Equal(t, []string{"64"}, openCodes(t, node))
}

// Initialize reads the NodeHealth CRD at start, so the platform connector needs get access to the CRD.
func TestInitialize_NoReadAccessToTheCRD_Fails(t *testing.T) {
	path := kubeconfigOf(t, envtest.User{Name: "nodehealth-no-crd-access"})

	_, err := Initialize(t.Context(), nil, path, 50, 100, time.Minute, 3, 0)
	require.ErrorContains(t, err, "read the NodeHealth CRD")
	assert.True(t, apierrors.IsForbidden(err), "got %v", err)
}

// When the retries run out, the DaemonSet counts the new faults that found no room as dropped, also when
// another node of the batch failed.
func TestFetchAndProcessHealthMetric_AnotherNodeFails_CountsDroppedFaults(t *testing.T) {
	full := newNode(t)
	replaced := newNode(t)
	queue := ringbuffer.NewRingBuffer("nodehealth-drop-count-test", t.Context(),
		ringbuffer.WithRetryConfig(time.Millisecond, 2*time.Millisecond))
	c := New(k8sstore.NewWriter(testClient, 0), queue, 1)

	fill(t, c, full)
	require.NoError(t, c.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(replaced, "48")}}))

	// envtest runs no garbage collector, so the object of the deleted Node stays.
	require.NoError(t, testClient.Delete(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: replaced}}))
	require.NoError(t, testClient.Create(t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: replaced}}))

	dropped := testutil.ToFloat64(droppedFaults)

	require.NoError(t, queue.ProcessBatch(connectors.WithConnection(t.Context(), 9),
		&pb.HealthEvents{Events: []*pb.HealthEvent{xid(full, "new"), xid(replaced, "64")}}))
	queue.ShutDownHealthMetricQueue()

	c.FetchAndProcessHealthMetric(t.Context())

	assert.Equal(t, dropped+1, testutil.ToFloat64(droppedFaults))
}

// queueRetries reads the retries series of the ring buffer named queue.
func queueRetries(t *testing.T, queue string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == "platform_connector_workqueue_retries_total_"+queue {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	return 0
}

// syncBuffer is a log sink that a test reads while a loop can still write to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// captureLogs sends the default logger to a buffer until the test ends.
func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()

	logs := &syncBuffer{}
	previous := slog.Default()

	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	return logs
}

// When ctx ends during the wait for a retry, the DaemonSet drops the batch with the result of its last attempt.
// It makes no attempt with the ended ctx, which writes nothing and finds no new fault to count. The Error log
// of the drop says that the loop stopped, not that the retries ran out.
func TestFetchAndProcessHealthMetric_ContextCanceledDuringRetry_CountsDroppedFaults(t *testing.T) {
	const name = "nodehealth-cancel-test"

	logs := captureLogs(t)
	node := newNode(t)
	queue := ringbuffer.NewRingBuffer(name, t.Context(), ringbuffer.WithRetryConfig(time.Hour, time.Hour))
	c := New(k8sstore.NewWriter(testClient, 0), queue, 3)
	fill(t, c, node)

	dropped, retries := testutil.ToFloat64(droppedFaults), queueRetries(t, name)

	require.NoError(t, queue.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, "new")}}))
	queue.ShutDownHealthMetricQueue()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan struct{})

	go func() {
		defer close(done)

		c.FetchAndProcessHealthMetric(ctx)
	}()

	// The loop counts the retry after its last check of ctx, and then waits.
	require.Eventually(t, func() bool { return queueRetries(t, name) > retries }, 10*time.Second, time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the loop kept waiting for the retry after ctx ended")
	}

	assert.Equal(t, dropped+1, testutil.ToFloat64(droppedFaults), "the new fault of the last attempt is dropped")
	assert.Contains(t, logs.String(), `level=ERROR msg="Stopped before the batch was written to NodeHealth objects, `+
		`dropping its unwritten events permanently"`)
}
