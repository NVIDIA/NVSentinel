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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/eventwatcher"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

const (
	replayNvlinkCheck = "GpuNvlinkWatch"
	replayXidCheck    = "GpuXidError"
)

var (
	replayNvlinkTaint = corev1.Taint{Key: "nvidia.com/nvlink-failure", Value: "true", Effect: corev1.TaintEffectNoSchedule}
	replayXidTaint    = corev1.Taint{Key: "nvidia.com/xid-failure", Value: "true", Effect: corev1.TaintEffectNoSchedule}
)

// replayTestConfig cordons and taints the node for a fatal GpuNvlinkWatch or GpuXidError health event. It applies no
// label, so these tests leave the label metrics of the other tests as they are.
func replayTestConfig() config.TomlConfig {
	ruleSet := func(name, check string, taint corev1.Taint, priority int) config.QuarantineRuleSet {
		return config.QuarantineRuleSet{
			Enabled: true, Name: name, Version: "1", Priority: priority,
			Match: config.Match{Any: []config.Rule{{
				Kind: "HealthEvent", Expression: "event.checkName == '" + check + "' && event.isFatal == true",
			}}},
			Taint:  config.Taint{Key: taint.Key, Value: taint.Value, Effect: string(taint.Effect)},
			Cordon: config.Cordon{ShouldCordon: true},
		}
	}

	return config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			ruleSet("nvlink-failure", replayNvlinkCheck, replayNvlinkTaint, 10),
			ruleSet("xid-failure", replayXidCheck, replayXidTaint, 20),
		},
	}
}

// nodePatchErrorTransport answers the next PATCH requests to one node with the HTTP 500 that an API server returns
// when an admission webhook of the node times out. The node patcher does not retry that error. The transport can
// also stop fault-quarantine during the next PATCH of the node, as a pod shutdown does. While refusal is set, it
// refuses each PATCH of the node with that HTTP status, as the API server or an admission webhook refuses the content
// of an update.
type nodePatchErrorTransport struct {
	next      http.RoundTripper
	path      string
	remaining atomic.Int32
	failed    atomic.Int32
	patches   atomic.Int32
	refusal   atomic.Int32
	refused   atomic.Int32
	// shutdown, when set, is called on the next PATCH of the node. The PATCH then fails with the cancelled context.
	shutdown atomic.Pointer[context.CancelFunc]
	// Only intercept ValidationRequest creation, never the Node response.
	webhookDown atomic.Bool
}

func (f *nodePatchErrorTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/validationrequests") && f.webhookDown.Load() {
		return scenarioErrorResponse(req, http.StatusInternalServerError)
	}
	if req.Method != http.MethodPatch || !strings.HasSuffix(req.URL.Path, f.path) {
		return f.next.RoundTrip(req)
	}

	f.patches.Add(1)

	if shutdown := f.shutdown.Swap(nil); shutdown != nil {
		(*shutdown)()

		return nil, req.Context().Err()
	}

	if code := f.refusal.Load(); code != 0 {
		f.refused.Add(1)

		return scenarioErrorResponse(req, int(code))
	}

	if f.remaining.Add(-1) < 0 {
		return f.next.RoundTrip(req)
	}

	f.failed.Add(1)

	body := `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",` +
		`"message":"Internal error occurred: failed calling webhook \"nodes.policy.example.com\": ` +
		`context deadline exceeded","reason":"InternalError","code":500}`

	return &http.Response{
		StatusCode: http.StatusInternalServerError,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(body)),
		Request:    req,
	}, nil
}

// replayDatabaseClient is the datastore that the instances of a test share. It keeps the status that the event
// watcher writes for each health event. A write fails when its context is done, as with a real datastore.
type replayDatabaseClient struct {
	*coldStartDatabaseClient
	failNextWrite atomic.Bool
	blockRecovery atomic.Bool
}

func (c *replayDatabaseClient) UpdateDocumentStatusFields(
	ctx context.Context,
	documentID string,
	fields map[string]any,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if c.failNextWrite.Swap(false) || (c.blockRecovery.Load() &&
		fields["healtheventstatus.nodequarantined"] == string(model.UnQuarantined)) {
		return fmt.Errorf("injected status write failure")
	}

	return c.coldStartDatabaseClient.UpdateDocumentStatusFields(ctx, documentID, fields)
}

func (c *replayDatabaseClient) UpdateDocumentStatus(
	ctx context.Context,
	documentID string,
	statusPath string,
	status any,
) error {
	return c.UpdateDocumentStatusFields(ctx, documentID, map[string]any{statusPath: status})
}

// CountDocuments answers the lookup that the event watcher makes for a live health event that cold start can also
// handle. The test events have no creation time, so the watcher makes it for each of them. No live test event is
// finished before it arrives.
func (c *replayDatabaseClient) CountDocuments(context.Context, any, *client.CountOptions) (int64, error) {
	return 0, nil
}

// checkpointCountingStream is the change stream of one instance. It counts the health events that the event watcher
// marks as processed.
type checkpointCountingStream struct {
	*testutils.MockChangeStreamWatcher
	checkpoints atomic.Int32
}

func (s *checkpointCountingStream) MarkProcessed(ctx context.Context, token []byte) error {
	s.checkpoints.Add(1)

	return s.MockChangeStreamWatcher.MarkProcessed(ctx, token)
}

// replayRecorder records the stored health events that cold start replays through the event watcher.
type replayRecorder struct {
	*eventwatcher.EventWatcher
	mu       sync.Mutex
	replayed []string
}

func (p *replayRecorder) ProcessStoredEvent(
	ctx context.Context,
	event model.HealthEventWithStatus,
	documentID string,
) (coldstart.ProcessResult, error) {
	p.mu.Lock()
	p.replayed = append(p.replayed, documentID)
	p.mu.Unlock()

	return p.EventWatcher.ProcessStoredEvent(ctx, event, documentID)
}

type replayStoredEvent struct {
	id      string
	check   string
	healthy bool
}

// replayFixture runs fault-quarantine instances one after another against the envtest API server, as a pod runs
// across restarts. Each instance has the real reconciler and the real event watcher, and its cold start replays the
// stored health events. The instances share the datastore, and the transport that can fail a PATCH of the node.
type replayFixture struct {
	nodeName   string
	tomlConfig config.TomlConfig
	transport  *nodePatchErrorTransport
	clientset  kubernetes.Interface
	requests   dynamic.Interface
	db         *replayDatabaseClient
	fresh      bool

	mu     sync.Mutex
	stored []replayStoredEvent
}

// replayInstance is one run of fault-quarantine, from its start to its stop. The node informer and the cancel worker
// of the instance run until the end of the test, but no health event reaches the instance after its stop.
type replayInstance struct {
	reconciler    *Reconciler
	changeStream  *checkpointCountingStream
	recorder      *replayRecorder
	cancel        context.CancelFunc
	coldStartErr  error
	coldStartDone chan struct{}
	stopErr       error
	done          chan struct{}
}

func newReplayFixture(t *testing.T, ctx context.Context) *replayFixture {
	t.Helper()

	nodeName := "e2e-uncordon-replay-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	t.Cleanup(func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	transport := &nodePatchErrorTransport{path: "/nodes/" + nodeName}
	restConfig := rest.CopyConfig(e2eTestEnv.Config)
	restConfig.WrapTransport = func(next http.RoundTripper) http.RoundTripper {
		transport.next = next

		return transport
	}

	httpClient, err := rest.HTTPClientFor(restConfig)
	require.NoError(t, err)
	clientset, err := kubernetes.NewForConfigAndClient(restConfig, httpClient)
	require.NoError(t, err)
	requests, err := dynamic.NewForConfigAndClient(restConfig, httpClient)
	require.NoError(t, err)

	return &replayFixture{
		nodeName:   nodeName,
		tomlConfig: replayTestConfig(),
		transport:  transport,
		clientset:  clientset,
		requests:   requests,
		db:         &replayDatabaseClient{coldStartDatabaseClient: &coldStartDatabaseClient{statuses: make(map[string]string)}},
	}
}

// start starts an instance and waits until its cold start is done. The cold start must succeed, or the instance does
// not start.
func (f *replayFixture) start(t *testing.T, ctx context.Context) *replayInstance {
	t.Helper()

	instanceCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)

	r, _, _, _ := setupE2EReconcilerWithOptions(t, instanceCtx, E2EReconcilerConfig{
		TomlConfig:       f.tomlConfig,
		Clientset:        f.clientset,
		HealthEventStore: mockHealthEventStoreWithDrainStatus(t, true),
	})
	r.k8sClient.DynamicClient = f.requests

	inst := &replayInstance{
		reconciler:    r,
		changeStream:  &checkpointCountingStream{MockChangeStreamWatcher: testutils.NewMockChangeStreamWatcher()},
		cancel:        cancel,
		coldStartDone: make(chan struct{}),
		done:          make(chan struct{}),
	}

	watcher := newTestEventProcessor(t, r, f.db, inst.changeStream)
	// These tests show what the next start does with an event that the previous start left with no status, so the
	// watcher does not try a failed live event again in the process.
	watcher.SetLiveEventRetryWindow(0)

	inst.recorder = &replayRecorder{EventWatcher: watcher}
	watcher.SetColdStartCallback(func(ctx context.Context) error {
		if f.fresh {
			close(inst.coldStartDone)
			return nil
		}

		_, err := coldstart.Handle(ctx, coldstart.Dependencies{
			HealthEventStore: &coldStartHealthEventStore{findBatched: f.findUnresolved},
			EventProcessor:   inst.recorder,
		})
		inst.coldStartErr = err
		close(inst.coldStartDone)

		return err
	})

	go func() {
		inst.stopErr = r.watchWithHandoffRetries(instanceCtx, watcher)
		close(inst.done)
	}()

	require.Eventually(t, func() bool { return isClosed(inst.coldStartDone) },
		eventuallyTimeout, statusCheckPollInterval, "cold start did not finish")
	require.NoError(t, inst.coldStartErr, "cold start failed, so fault-quarantine does not start")

	return inst
}

// findUnresolved returns the stored health events that the cold-start query selects. These are the events with no
// quarantine status and no recovery marker.
func (f *replayFixture) findUnresolved(
	_ context.Context,
	_ datastore.QueryBuilder,
	_ int,
	fn func([]datastore.HealthEventWithStatus) error,
) error {
	f.mu.Lock()
	stored := slices.Clone(f.stored)
	f.mu.Unlock()

	var events []datastore.HealthEventWithStatus

	for _, event := range stored {
		status := f.db.status(event.id)
		if (status != "" && status != string(model.StatusNotStarted)) || f.db.completion(event.id) != "" {
			continue
		}

		events = append(events, datastore.HealthEventWithStatus{
			RawEvent: directStoredHealthEvent(event.id, f.nodeName, event.check, event.healthy, !event.healthy),
		})
	}

	return fn(events)
}

// send stores a new health event and delivers it to the instance as a live change. The ID of the event is not in the
// ObjectID form, so the MongoDB form of a query keeps it as the string that the test datastore stores.
func (f *replayFixture) send(t *testing.T, inst *replayInstance, check string, healthy bool) string {
	t.Helper()

	eventID := "replay-event-" + generateShortTestID()

	f.mu.Lock()
	f.stored = append(f.stored, replayStoredEvent{id: eventID, check: check, healthy: healthy})
	f.mu.Unlock()

	f.deliver(t, inst, eventID, check, healthy)

	return eventID
}

// deliver delivers a stored health event to the instance as a live change. It waits until the instance has finished
// the event, which means that the instance checkpointed the event or stopped on it.
func (f *replayFixture) deliver(t *testing.T, inst *replayInstance, eventID, check string, healthy bool) {
	t.Helper()

	checkpoints := inst.changeStream.checkpoints.Load()
	inst.changeStream.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID, f.nodeName, check, healthy, !healthy, nil, model.StatusNotStarted)}

	require.Eventually(t, func() bool {
		return inst.changeStream.checkpoints.Load() > checkpoints || inst.stoppedOnError()
	}, eventuallyTimeout, statusCheckPollInterval, "fault-quarantine did not finish health event %s", eventID)
}

// waitForCache waits until the node informer of the instance has the node as the API server has it, so that the next
// live health event reads the last write.
func (f *replayFixture) waitForCache(t *testing.T, ctx context.Context, inst *replayInstance) {
	t.Helper()

	want := f.node(t, ctx).ResourceVersion

	require.Eventually(t, func() bool {
		cached, err := inst.reconciler.k8sClient.NodeInformer.GetNode(f.nodeName)

		return err == nil && cached.ResourceVersion == want
	}, eventuallyTimeout, statusCheckPollInterval, "the node informer did not get the last node update")
}

func (f *replayFixture) node(t *testing.T, ctx context.Context) *corev1.Node {
	t.Helper()

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, f.nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	return node
}

// stop stops the instance, as a pod restart does, and returns the error that its event watcher stopped with.
func (inst *replayInstance) stop(t *testing.T) error {
	t.Helper()

	inst.cancel()

	require.Eventually(t, func() bool { return isClosed(inst.done) },
		eventuallyTimeout, statusCheckPollInterval, "fault-quarantine did not stop")

	return inst.stopErr
}

func (inst *replayInstance) stoppedOnError() bool {
	return isClosed(inst.done) && inst.stopErr != nil
}

func (inst *replayInstance) replayedIDs() []string {
	inst.recorder.mu.Lock()
	defer inst.recorder.mu.Unlock()

	return slices.Clone(inst.recorder.replayed)
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// trackedChecks returns the checks in the quarantineHealthEvent annotation of the node.
func trackedChecks(t *testing.T, node *corev1.Node) []string {
	t.Helper()

	value := node.Annotations[common.QuarantineHealthEventAnnotationKey]
	if value == "" {
		return nil
	}

	annotationMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal([]byte(value), annotationMap))

	checks := annotationMap.GetAllCheckNames()
	slices.Sort(checks)

	return checks
}

func describeNode(t *testing.T, node *corev1.Node) string {
	t.Helper()

	taints := make([]string, 0, len(node.Spec.Taints))
	for _, taint := range node.Spec.Taints {
		taints = append(taints, taint.Key)
	}

	return fmt.Sprintf("unschedulable=%t taints=%v trackedChecks=%v", node.Spec.Unschedulable, taints,
		trackedChecks(t, node))
}

// quarantineWithFaults starts an instance and quarantines the node with a fatal health event for each check.
func (f *replayFixture) quarantineWithFaults(t *testing.T, ctx context.Context, checks ...string) *replayInstance {
	t.Helper()

	inst := f.start(t, ctx)

	for _, check := range checks {
		eventID := f.send(t, inst, check, false)
		require.Contains(t, []string{string(model.Quarantined), string(model.AlreadyQuarantined)}, f.db.status(eventID))
		f.waitForCache(t, ctx, inst)
	}

	node := f.node(t, ctx)
	require.True(t, node.Spec.Unschedulable)
	require.Equal(t, checks, trackedChecks(t, node))

	return inst
}

// A healthy health event that cannot update the node must not be finished. Its check stays in the quarantine of the
// node, and when it is the last check, the node stays cordoned and tainted with no fault left. With no status, the
// next start of fault-quarantine replays the health event and finishes the recovery.
func TestE2E_RecoveryNodeUpdateFailsOnce_NextStartReplaysTheHealthyEvent(t *testing.T) {
	tests := []struct {
		name string
		// faults quarantine the node, in this order. The recovery of the first one fails.
		faults []string
		// wantReplayStatus is the status of the failed recovery after its replay.
		wantReplayStatus model.Status
		// laterRecoveries recover after the replay, in this order.
		laterRecoveries []string
	}{
		{
			name:             "the last check recovers and the uncordon fails",
			faults:           []string{replayNvlinkCheck},
			wantReplayStatus: model.UnQuarantined,
		},
		{
			name:             "one of two checks recovers and the update of the quarantine annotation fails",
			faults:           []string{replayNvlinkCheck, replayXidCheck},
			wantReplayStatus: model.AlreadyQuarantined,
			laterRecoveries:  []string{replayXidCheck},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			f := newReplayFixture(t, ctx)
			first := f.quarantineWithFaults(t, ctx, tt.faults...)

			f.transport.remaining.Store(1)
			recoveryID := f.send(t, first, tt.faults[0], true)

			node := f.node(t, ctx)
			t.Logf("after the failed recovery: status=%q nodePatches=%d failed=%d %s", f.db.status(recoveryID),
				f.transport.patches.Load(), f.transport.failed.Load(), describeNode(t, node))
			require.Equal(t, int32(1), f.transport.failed.Load(), "exactly one node PATCH fails")
			assert.Empty(t, f.db.status(recoveryID), "the recovery did not update the node, so it must not be finished")
			assert.True(t, node.Spec.Unschedulable)
			assert.Equal(t, tt.faults, trackedChecks(t, node))

			first.stop(t)

			second := f.start(t, ctx)
			t.Logf("the next start replayed %v; status of the recovery=%q", second.replayedIDs(),
				f.db.status(recoveryID))
			assert.Equal(t, []string{recoveryID}, second.replayedIDs(), "the next start must replay the recovery")
			assert.Equal(t, string(tt.wantReplayStatus), f.db.status(recoveryID))

			for _, check := range tt.laterRecoveries {
				f.waitForCache(t, ctx, second)

				eventID := f.send(t, second, check, true)
				t.Logf("recovery of %s: status=%q", check, f.db.status(eventID))
			}

			node = f.node(t, ctx)
			t.Logf("after the restart: %s", describeNode(t, node))
			assert.False(t, node.Spec.Unschedulable, "every check recovered, so the node must be uncordoned")
			assert.NotContains(t, node.Spec.Taints, replayNvlinkTaint)
			assert.NotContains(t, node.Spec.Taints, replayXidTaint)
			assert.Empty(t, quarantineAnnotationsOf(node), "the quarantine must be removed from the node")
			verifyUnquarantineLabels(t, node)
		})
	}
}

// A recovery whose uncordon succeeds is finished at once, and the next start replays nothing.
func TestE2E_RecoveryNodeUpdateSucceeds_NextStartReplaysNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := newReplayFixture(t, ctx)
	first := f.quarantineWithFaults(t, ctx, replayNvlinkCheck)

	recoveryID := f.send(t, first, replayNvlinkCheck, true)
	assert.Equal(t, string(model.UnQuarantined), f.db.status(recoveryID))
	assert.Zero(t, f.transport.failed.Load())

	node := f.node(t, ctx)
	assert.False(t, node.Spec.Unschedulable)
	assert.NotContains(t, node.Spec.Taints, replayNvlinkTaint)
	assert.Empty(t, quarantineAnnotationsOf(node))

	first.stop(t)

	second := f.start(t, ctx)
	assert.Empty(t, second.replayedIDs())
	assert.False(t, f.node(t, ctx).Spec.Unschedulable)
}

// The fatal path does not change. A fault whose cordon fails once gets no status, and the next start replays it and
// quarantines the node.
func TestE2E_CordonFailsOnce_NextStartQuarantinesTheNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := newReplayFixture(t, ctx)
	first := f.start(t, ctx)

	f.transport.remaining.Store(1)
	faultID := f.send(t, first, replayNvlinkCheck, false)
	require.Equal(t, int32(1), f.transport.failed.Load())
	assert.Empty(t, f.db.status(faultID))
	assert.False(t, f.node(t, ctx).Spec.Unschedulable)

	first.stop(t)

	second := f.start(t, ctx)
	assert.Equal(t, []string{faultID}, second.replayedIDs())
	assert.Equal(t, string(model.Quarantined), f.db.status(faultID))

	node := f.node(t, ctx)
	assert.True(t, node.Spec.Unschedulable)
	assert.Contains(t, node.Spec.Taints, replayNvlinkTaint)
}

// A recovery that a replay cannot finish is not replayed at every start, so fault-quarantine still starts.
// When the node is gone after the uncordon failed, the next start replays the recovery once and ends it as permanent.
// A failure before the node update keeps the status of the health event, so no start replays it.
func TestE2E_RecoveryThatCannotFinish_IsNotReplayedAgain(t *testing.T) {
	tests := []struct {
		name string
		// failRecovery makes the recovery of the quarantined node fail. It returns the ID of the recovery.
		failRecovery func(t *testing.T, ctx context.Context, f *replayFixture, inst *replayInstance) string
		// replayedOnce is true when the recovery gets no status, so the next start replays it.
		replayedOnce bool
	}{
		{
			name: "the node is deleted after its uncordon failed",
			failRecovery: func(t *testing.T, ctx context.Context, f *replayFixture, inst *replayInstance) string {
				f.transport.remaining.Store(1)
				recoveryID := f.send(t, inst, replayNvlinkCheck, true)
				require.Equal(t, int32(1), f.transport.failed.Load())
				require.NoError(t, e2eTestClient.CoreV1().Nodes().Delete(ctx, f.nodeName, metav1.DeleteOptions{}))

				return recoveryID
			},
			replayedOnce: true,
		},
		{
			name: "the applied taints annotation of the node cannot be read",
			failRecovery: func(t *testing.T, ctx context.Context, f *replayFixture, inst *replayInstance) string {
				patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]string{
					common.QuarantineHealthEventAppliedTaintsAnnotationKey: "not json",
				}}})
				require.NoError(t, err)

				_, err = e2eTestClient.CoreV1().Nodes().Patch(ctx, f.nodeName, types.MergePatchType, patch,
					metav1.PatchOptions{})
				require.NoError(t, err)
				f.waitForCache(t, ctx, inst)

				recoveryID := f.send(t, inst, replayNvlinkCheck, true)
				assert.Equal(t, string(model.AlreadyQuarantined), f.db.status(recoveryID),
					"a failure before the node update keeps the status of the recovery")

				return recoveryID
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			f := newReplayFixture(t, ctx)
			first := f.quarantineWithFaults(t, ctx, replayNvlinkCheck)

			recoveryID := tt.failRecovery(t, ctx, f, first)
			first.stop(t)

			second := f.start(t, ctx)
			t.Logf("the next start replayed %v", second.replayedIDs())

			if tt.replayedOnce {
				assert.Equal(t, []string{recoveryID}, second.replayedIDs(), "the next start must replay the recovery")
				assert.Equal(t, coldstart.RecoveryCompletionValue, f.db.completion(recoveryID),
					"the replay must end the recovery")
			} else {
				assert.Empty(t, second.replayedIDs(), "a recovery with a status is not replayed")
			}

			second.stop(t)

			third := f.start(t, ctx)
			assert.Empty(t, third.replayedIDs(), "a recovery that cannot finish must not be replayed at every start")
		})
	}
}

// A shutdown during the uncordon is not a failure of the recovery. Fault-quarantine stops as usual, the recovery gets
// no status, and the next start replays it.
func TestE2E_ShutdownDuringUncordon_NextStartReplaysTheHealthyEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := newReplayFixture(t, ctx)
	first := f.quarantineWithFaults(t, ctx, replayNvlinkCheck)

	f.transport.shutdown.Store(&first.cancel)
	recoveryID := f.send(t, first, replayNvlinkCheck, true)
	require.Nil(t, f.transport.shutdown.Load(), "the uncordon PATCH must stop fault-quarantine")

	require.NoError(t, first.stop(t), "a shutdown must stop fault-quarantine without an error")
	assert.Empty(t, f.db.status(recoveryID))
	assert.True(t, f.node(t, ctx).Spec.Unschedulable)

	second := f.start(t, ctx)
	assert.Equal(t, []string{recoveryID}, second.replayedIDs())
	assert.Equal(t, string(model.UnQuarantined), f.db.status(recoveryID))

	node := f.node(t, ctx)
	assert.False(t, node.Spec.Unschedulable)
	assert.NotContains(t, node.Spec.Taints, replayNvlinkTaint)
	assert.Empty(t, quarantineAnnotationsOf(node))
}

// A node update that the API server or an admission webhook refuses with 422, 400 or 403 is refused the same way on a
// replay. Such a recovery keeps the AlreadyQuarantined status, and the next start does not replay it. The node stays
// quarantined. This holds for the uncordon and for the update of the quarantine annotation on a partial recovery.
func TestE2E_RecoveryNodeUpdateIsRefused_KeepsItsStatusAndIsNotReplayed(t *testing.T) {
	tests := []struct {
		name string
		// faults quarantine the node, in this order. The recovery of the first one is refused.
		faults []string
		code   int
	}{
		{name: "an admission webhook denies the uncordon", faults: []string{replayNvlinkCheck},
			code: http.StatusBadRequest},
		{name: "the API server forbids the uncordon", faults: []string{replayNvlinkCheck},
			code: http.StatusForbidden},
		{name: "the API server finds the uncordon invalid", faults: []string{replayNvlinkCheck},
			code: http.StatusUnprocessableEntity},
		{name: "the update of the quarantine annotation is refused", faults: []string{replayNvlinkCheck, replayXidCheck},
			code: http.StatusUnprocessableEntity},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			f := newReplayFixture(t, ctx)
			first := f.quarantineWithFaults(t, ctx, tt.faults...)

			f.transport.refusal.Store(int32(tt.code))
			recoveryID := f.send(t, first, tt.faults[0], true)

			node := f.node(t, ctx)
			t.Logf("after the refused recovery: status=%q refused=%d %s", f.db.status(recoveryID),
				f.transport.refused.Load(), describeNode(t, node))
			assert.Equal(t, int32(1), f.transport.refused.Load(), "the refused update is sent once")
			assert.Equal(t, string(model.AlreadyQuarantined), f.db.status(recoveryID),
				"a refused recovery keeps its status")
			assert.False(t, first.stoppedOnError())
			assert.True(t, node.Spec.Unschedulable)
			assert.Equal(t, tt.faults, trackedChecks(t, node))

			first.stop(t)

			second := f.start(t, ctx)
			assert.Empty(t, second.replayedIDs(), "a refused recovery must not be replayed")
			assert.Equal(t, int32(1), f.transport.refused.Load())
		})
	}
}

// A recovery can reach fault-quarantine only through cold start, for example when it was stored while
// fault-quarantine was down. If its uncordon is refused, the start must not fail on it. The recovery gets the status
// that the live path gives it, and no later start replays it.
func TestE2E_ReplayedRecoveryIsRefused_StartDoesNotFail(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := newReplayFixture(t, ctx)
	first := f.quarantineWithFaults(t, ctx, replayNvlinkCheck)
	first.stop(t)

	recoveryID := "replay-event-" + generateShortTestID()

	f.mu.Lock()
	f.stored = append(f.stored, replayStoredEvent{id: recoveryID, check: replayNvlinkCheck, healthy: true})
	f.mu.Unlock()

	f.transport.refusal.Store(http.StatusUnprocessableEntity)

	second := f.start(t, ctx)
	assert.Equal(t, []string{recoveryID}, second.replayedIDs())
	assert.Equal(t, int32(1), f.transport.refused.Load())
	assert.Equal(t, string(model.AlreadyQuarantined), f.db.status(recoveryID))
	assert.True(t, f.node(t, ctx).Spec.Unschedulable)

	second.stop(t)

	third := f.start(t, ctx)
	assert.Empty(t, third.replayedIDs(), "a refused recovery must not be replayed at every start")
}

// Use the replay fixture's HTTP transport for both node patches and request creation.
func newHandoffFixture(t *testing.T) (*replayFixture, *replayInstance) {
	t.Helper()
	f := newReplayFixture(t, t.Context())
	f.tomlConfig.Validation = scenarioValidationRules().Validation
	f.transport.webhookDown.Store(true)
	scenarioDeleteValidationRequests(t)
	return f, f.quarantineWithFaults(t, t.Context(), replayXidCheck)
}

func TestHandoffRetry_WebhookUnavailable_OtherNodeStillQuarantined(t *testing.T) {
	ctx := t.Context()
	f, inst := newHandoffFixture(t)
	other := scenarioNode(t, "other")
	recovery := f.send(t, inst, replayXidCheck, true)
	node := f.node(t, ctx)
	require.True(t, node.Spec.Unschedulable)
	require.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
	h, err := annotation.ReadHandoffs(node.Annotations[annotation.HandoffKey])
	require.NoError(t, err)
	require.Len(t, h.Entries, 1)
	require.Equal(t, annotation.Creating, h.Entries[0].State)
	require.Empty(t, f.db.status(recovery))
	require.Empty(t, f.db.completion(recovery))
	require.False(t, inst.stoppedOnError(), "a failed request must not stop the shared watcher")

	id := generateTestID()
	inst.changeStream.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		id, other, replayNvlinkCheck, false, true, nil, model.StatusNotStarted)}
	require.Eventually(t, func() bool {
		return f.db.status(id) == string(model.Quarantined)
	}, eventuallyTimeout, statusCheckPollInterval)
	require.True(t, getTestNode(ctx, t, other).Spec.Unschedulable)
	require.Empty(t, f.db.status(recovery))

	// Lose the first confirmation patch after creation. Retrying the same
	// request must adopt its UID rather than create a second request.
	f.transport.remaining.Store(1)
	f.transport.webhookDown.Store(false)
	require.Eventually(t, func() bool {
		return f.db.status(recovery) == string(model.UnQuarantined)
	}, eventuallyTimeout, statusCheckPollInterval)
	require.NoError(t, inst.stop(t))
	require.Equal(t, int32(1), f.transport.failed.Load())
	node = f.node(t, ctx)
	require.True(t, node.Spec.Unschedulable)
	require.Empty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
	require.Contains(t, node.Annotations[annotation.HandoffKey], annotation.Confirmed)
	require.Len(t, listValidationRequestTests(ctx, t, node.Name), 1)
	request, err := f.requests.Resource(validationRequestGVR).Get(ctx, h.Entries[0].RequestName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, recovery, request.GetAnnotations()[annotation.RecoveryKey])
	require.Contains(t, node.Annotations[annotation.HandoffKey], string(request.GetUID()))
}

func TestHandoffRetry_NoCheckpointBeforeStaging(t *testing.T) {
	ctx := t.Context()
	f, inst := newHandoffFixture(t)
	f.transport.webhookDown.Store(false)
	checkpoints := inst.changeStream.checkpoints.Load()
	f.transport.remaining.Store(1)
	recovery := f.send(t, inst, replayXidCheck, true)
	require.ErrorIs(t, inst.stop(t), eventwatcher.ErrRetryHandoff)
	require.Equal(t, checkpoints, inst.changeStream.checkpoints.Load())
	require.Empty(t, f.db.status(recovery))
	require.Empty(t, f.db.completion(recovery))
	node := f.node(t, ctx)
	require.True(t, node.Spec.Unschedulable)
	require.Empty(t, node.Annotations[annotation.HandoffKey])
	require.Empty(t, listValidationRequestTests(ctx, t, node.Name))
}

func TestHandoffRetry_RestartDuringOutage(t *testing.T) {
	ctx := t.Context()
	f, inst := newHandoffFixture(t)
	recovery := f.send(t, inst, replayXidCheck, true)
	require.NoError(t, inst.stop(t))

	// A failed create during cold start must not prevent the stream from opening.
	inst = f.start(t, ctx)
	require.Equal(t, []string{recovery}, inst.replayedIDs())
	require.Empty(t, f.db.status(recovery))
	require.Empty(t, f.db.completion(recovery))
	require.NoError(t, inst.stop(t))

	// The replay window can move past the event. The persisted intent is sufficient.
	f.stored = nil
	inst = f.start(t, ctx)
	require.Empty(t, inst.replayedIDs())
	// After confirmation there is no quarantine record to replay. Retry
	// the status write for this recovery, not the Node mutation.
	f.db.failNextWrite.Store(true)
	f.transport.webhookDown.Store(false)
	require.Eventually(t, func() bool { return !f.db.failNextWrite.Load() }, eventuallyTimeout, statusCheckPollInterval)
	confirmed := f.node(t, ctx)
	require.Contains(t, confirmed.Annotations[annotation.HandoffKey], annotation.Confirmed)
	f.transport.webhookDown.Store(true)
	require.Eventually(t, func() bool {
		return f.db.status(recovery) == string(model.UnQuarantined)
	}, eventuallyTimeout, statusCheckPollInterval)
	require.NoError(t, inst.stop(t))
	require.Equal(t, confirmed.ResourceVersion, f.node(t, ctx).ResourceVersion)
	require.Len(t, listValidationRequestTests(ctx, t, f.nodeName), 1)
}

func TestHandoffRetry_FreshCursorResumesStagedRecovery(t *testing.T) {
	ctx := t.Context()
	f, inst := newHandoffFixture(t)
	recovery := f.send(t, inst, replayXidCheck, true)
	require.NoError(t, inst.stop(t))

	f.fresh = true
	f.transport.webhookDown.Store(false)
	inst = f.start(t, ctx)
	require.Empty(t, inst.replayedIDs())
	require.Eventually(t, func() bool {
		return f.db.status(recovery) == string(model.UnQuarantined)
	}, eventuallyTimeout, statusCheckPollInterval)
	require.NoError(t, inst.stop(t))
	require.Contains(t, f.node(t, ctx).Annotations[annotation.HandoffKey], annotation.Confirmed)
	require.Len(t, listValidationRequestTests(ctx, t, f.nodeName), 1)
}

func TestHandoffRetry_DelayedStatusDoesNotBlockNewFault(t *testing.T) {
	ctx := t.Context()
	f, inst := newHandoffFixture(t)
	recovery := f.send(t, inst, replayXidCheck, true)
	f.db.blockRecovery.Store(true)
	f.transport.webhookDown.Store(false)
	require.Eventually(t, func() bool {
		return strings.Contains(f.node(t, ctx).Annotations[annotation.HandoffKey], annotation.Confirmed)
	}, eventuallyTimeout, statusCheckPollInterval)
	f.waitForCache(t, ctx, inst)
	next := f.send(t, inst, replayXidCheck, false)
	require.False(t, inst.stoppedOnError(), "failed status update stopped the shared watcher")
	require.Equal(t, string(model.Quarantined), f.db.status(next))
	require.Empty(t, f.db.status(recovery))
	f.db.blockRecovery.Store(false)
	require.Eventually(t, func() bool {
		return f.db.status(recovery) == string(model.UnQuarantined)
	}, eventuallyTimeout, statusCheckPollInterval)
	require.NoError(t, inst.stop(t))
	require.Equal(t, []string{replayXidCheck}, trackedChecks(t, f.node(t, ctx)))
}

func TestHandoffRetry_NewFaultSuspendsRetry(t *testing.T) {
	ctx := t.Context()
	f, inst := newHandoffFixture(t)
	recovery := f.send(t, inst, replayXidCheck, true)
	f.waitForCache(t, ctx, inst)
	f.send(t, inst, replayXidCheck, false)
	node := f.node(t, ctx)
	require.Contains(t, node.Annotations[annotation.HandoffKey], annotation.Suspended)
	require.NoError(t, inst.stop(t))

	f.transport.webhookDown.Store(false)
	done, err := inst.reconciler.retryHandoff(ctx, handoffRetry{node: node.Name, uid: node.UID, recovery: recovery})
	require.NoError(t, err)
	require.False(t, done)
	require.Empty(t, f.db.status(recovery))
	require.Empty(t, listValidationRequestTests(ctx, t, f.nodeName))
	require.Equal(t, []string{replayXidCheck}, trackedChecks(t, f.node(t, ctx)))
}
