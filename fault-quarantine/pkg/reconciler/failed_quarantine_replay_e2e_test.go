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
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/evaluator"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/eventwatcher"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// internalErrorTransport answers the next PATCH requests to one node with the HTTP 500 that an API
// server returns when an admission webhook of the node times out. The client does not retry it.
//
// While refusal is set, it refuses each PATCH of the node instead, the way the API server or an admission
// webhook refuses the content of an update.
//
// While unavailableReads is set, it also answers each GET of the node with the HTTP 503 of an API
// server that cannot serve the request. The client tries such a read again before it gives up.
type internalErrorTransport struct {
	next             http.RoundTripper
	path             string
	remaining        atomic.Int32
	failed           atomic.Int32
	refusal          atomic.Pointer[cordonRefusal]
	refused          atomic.Int32
	unavailableReads atomic.Bool
	failedReads      atomic.Int32
}

// cordonRefusal is how the transport refuses a PATCH of the node. code is the HTTP status of the refusal, 422, 400 or
// 403. When only is set, the transport refuses only a PATCH whose body contains it.
type cordonRefusal struct {
	code int
	only string
}

func (f *internalErrorTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(req.URL.Path, f.path) {
		return f.next.RoundTrip(req)
	}

	if req.Method == http.MethodGet && f.unavailableReads.Load() {
		f.failedReads.Add(1)

		return statusResponse(req, http.StatusServiceUnavailable,
			`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",`+
				`"message":"the server is currently unable to handle the request",`+
				`"reason":"ServiceUnavailable","code":503}`), nil
	}

	if req.Method != http.MethodPatch {
		return f.next.RoundTrip(req)
	}

	if refusal := f.refusal.Load(); refusal != nil {
		refuse, forward, err := refusal.refuses(req)
		if err != nil {
			return nil, err
		}

		if refuse {
			f.refused.Add(1)

			return scenarioErrorResponse(req, refusal.code)
		}

		req = forward
	}

	if f.remaining.Add(-1) < 0 {
		return f.next.RoundTrip(req)
	}

	f.failed.Add(1)

	return statusResponse(req, http.StatusInternalServerError,
		`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",`+
			`"message":"Internal error occurred: failed calling webhook \"nodes.policy.example.com\": `+
			`context deadline exceeded","reason":"InternalError","code":500}`), nil
}

// refuses reports whether the refusal applies to the PATCH req. It returns the request to send on in place of req,
// because it reads the body of req.
func (r *cordonRefusal) refuses(req *http.Request) (bool, *http.Request, error) {
	if r.only == "" {
		return true, req, nil
	}

	body, err := io.ReadAll(req.Body)
	_ = req.Body.Close()

	if err != nil {
		return false, nil, fmt.Errorf("read the body of the node update: %w", err)
	}

	if bytes.Contains(body, []byte(r.only)) {
		return true, req, nil
	}

	forward := req.Clone(req.Context())
	forward.Body = io.NopCloser(bytes.NewReader(body))

	return false, forward, nil
}

func statusResponse(req *http.Request, code int, body string) *http.Response {
	return &http.Response{
		StatusCode: code,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(body)),
		Request:    req,
	}
}

// checkpointCountingWatcher counts the events that the event watcher marks as processed.
type checkpointCountingWatcher struct {
	*testutils.MockChangeStreamWatcher
	checkpoints atomic.Int32
}

func (w *checkpointCountingWatcher) MarkProcessed(ctx context.Context, token []byte) error {
	w.checkpoints.Add(1)

	return w.MockChangeStreamWatcher.MarkProcessed(ctx, token)
}

// liveEventDatabaseClient adds the lookup that the live path makes for an event from before the start.
type liveEventDatabaseClient struct {
	*coldStartDatabaseClient
}

func (c *liveEventDatabaseClient) CountDocuments(context.Context, any, *client.CountOptions) (int64, error) {
	return 0, nil
}

// failedQuarantineTestConfig cordons and taints a node for a fatal GpuNvlinkWatch health event. It
// applies no label, so these tests leave the label metrics of the other tests as they are.
func failedQuarantineTestConfig() config.TomlConfig {
	return config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{{
			Enabled: true, Name: "nvlink-failure", Version: "1", Priority: 10,
			Match: config.Match{Any: []config.Rule{{
				Kind: "HealthEvent", Expression: "event.checkName == 'GpuNvlinkWatch' && event.isFatal == true",
			}}},
			Taint:  config.Taint{Key: "nvidia.com/nvlink-failure", Value: "true", Effect: "NoSchedule"},
			Cordon: config.Cordon{ShouldCordon: true},
		}},
	}
}

type liveWatcherFixture struct {
	reconciler *Reconciler
	// breaker is nil unless the fixture was started with startLiveWatcherWithBreaker.
	breaker      breaker.CircuitBreaker
	watcher      *eventwatcher.EventWatcher
	changeStream *checkpointCountingWatcher
	dbClient     *liveEventDatabaseClient
	transport    *internalErrorTransport
	nodeName     string
	// stopped gets the error that the event watcher stops with.
	stopped chan error
}

// shortRetryWindow makes the event watcher stop soon after a failure that does not go away.
func shortRetryWindow(watcher *eventwatcher.EventWatcher) {
	watcher.SetLiveEventRetryWindow(2 * time.Second)
}

// startLiveWatcher runs the real event watcher and the real reconciler against the envtest API server.
// The API calls of fault-quarantine go through a transport that can fail the PATCH of the node.
func startLiveWatcher(
	t *testing.T, ctx context.Context, tomlConfig config.TomlConfig, options ...func(*eventwatcher.EventWatcher),
) *liveWatcherFixture {
	t.Helper()

	return startLiveWatcherWithBreaker(t, ctx, tomlConfig, nil, options...)
}

// startLiveWatcherWithBreaker is startLiveWatcher with the circuit breaker on when breakerConfig is set.
func startLiveWatcherWithBreaker(
	t *testing.T, ctx context.Context, tomlConfig config.TomlConfig, breakerConfig *breaker.CircuitBreakerConfig,
	options ...func(*eventwatcher.EventWatcher),
) *liveWatcherFixture {
	t.Helper()

	nodeName := "e2e-live-failure-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	t.Cleanup(func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	transport := &internalErrorTransport{path: "/nodes/" + nodeName}
	restConfig := rest.CopyConfig(e2eTestEnv.Config)
	restConfig.WrapTransport = func(next http.RoundTripper) http.RoundTripper {
		transport.next = next

		return transport
	}

	clientset, err := kubernetes.NewForConfig(restConfig)
	require.NoError(t, err)

	r, _, _, cb := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig: tomlConfig, Clientset: clientset, CircuitBreakerConfig: breakerConfig,
	})

	fixture := &liveWatcherFixture{
		reconciler:   r,
		breaker:      cb,
		changeStream: &checkpointCountingWatcher{MockChangeStreamWatcher: testutils.NewMockChangeStreamWatcher()},
		dbClient:     &liveEventDatabaseClient{&coldStartDatabaseClient{statuses: make(map[string]string)}},
		transport:    transport,
		nodeName:     nodeName,
		stopped:      make(chan error, 1),
	}

	ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(quarantineRuleSetMetas(r.config.TomlConfig.RuleSets),
		r.k8sClient.NodeInformer)
	require.NoError(t, err)

	rulesets := r.buildRulesetsConfig()

	fixture.watcher = eventwatcher.NewEventWatcher(fixture.changeStream, fixture.dbClient, time.Minute, r)
	fixture.watcher.SetProcessEventCallback(
		func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error) {
			return r.ProcessEvent(ctx, event, ruleSetEvals, rulesets)
		},
	)

	for _, option := range options {
		option(fixture.watcher)
	}

	go func() {
		fixture.stopped <- fixture.watcher.Start(ctx)
	}()

	return fixture
}

func (f *liveWatcherFixture) sendLiveEvent(eventID, checkName string) {
	f.changeStream.EventsChan <- &TestEvent{
		Data: createHealthEventBSON(eventID, f.nodeName, checkName, false, true, nil, model.StatusInProgress),
	}
}

// waitForStop returns the error that the event watcher stops with.
func (f *liveWatcherFixture) waitForStop(t *testing.T) error {
	t.Helper()

	var stopErr error

	require.Eventually(t, func() bool {
		select {
		case stopErr = <-f.stopped:
			return true
		default:
			return false
		}
	}, 15*time.Second, 50*time.Millisecond, "the event watcher went on past an event that it left with no status")

	return stopErr
}

// requireStillRunning fails if the event watcher stops.
func (f *liveWatcherFixture) requireStillRunning(t *testing.T) {
	t.Helper()

	require.Never(t, func() bool {
		select {
		case <-f.stopped:
			return true
		default:
			return false
		}
	}, 2*time.Second, 50*time.Millisecond, "the event watcher stopped after an event that it finished")
}

// restart runs cold start the way the next start of fault-quarantine does. The datastore still has
// each event that got no status.
func (f *liveWatcherFixture) restart(t *testing.T, ctx context.Context, unresolved map[string]string) {
	t.Helper()

	stored := make(map[string]datastore.Event, len(unresolved))
	for eventID, checkName := range unresolved {
		stored[eventID] = directStoredHealthEvent(eventID, f.nodeName, checkName, false, true)
	}

	f.restartWithStored(t, ctx, stored)
}

// restartWithStored is restart with the stored health events as the datastore has them, by event ID.
func (f *liveWatcherFixture) restartWithStored(t *testing.T, ctx context.Context, stored map[string]datastore.Event) {
	t.Helper()

	store := &coldStartHealthEventStore{
		findBatched: func(
			_ context.Context, _ datastore.QueryBuilder, _ int, fn func([]datastore.HealthEventWithStatus) error,
		) error {
			var events []datastore.HealthEventWithStatus

			for eventID, event := range stored {
				if f.dbClient.status(eventID) == "" {
					events = append(events, datastore.HealthEventWithStatus{RawEvent: event})
				}
			}

			return fn(events)
		},
	}

	completed, err := coldstart.Handle(ctx, coldstart.Dependencies{
		HealthEventStore: store,
		EventProcessor:   newColdStartEventProcessor(t, f.reconciler, f.dbClient),
	})
	require.NoError(t, err)
	require.True(t, completed)
}

func (f *liveWatcherFixture) node(t *testing.T, ctx context.Context) *corev1.Node {
	t.Helper()

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, f.nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	return node
}

// One HTTP 500 on the cordon of a fatal event must not leave the node schedulable. The event watcher
// tries the event again, quarantines the node and goes on, with no restart.
func TestE2E_QuarantineFailsOnOneInternalError_WatcherTriesAgainAndQuarantinesTheNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, failedQuarantineTestConfig())
	f.transport.remaining.Store(1)

	eventID := generateTestID()
	f.sendLiveEvent(eventID, "GpuNvlinkWatch")

	require.Eventually(t, func() bool {
		return f.dbClient.status(eventID) == string(model.Quarantined) && f.changeStream.checkpoints.Load() == 1
	}, eventuallyTimeout, statusCheckPollInterval)
	assert.Equal(t, int32(1), f.transport.failed.Load())

	node := f.node(t, ctx)
	assert.True(t, node.Spec.Unschedulable)
	assert.Contains(t, node.Spec.Taints, corev1.Taint{
		Key: "nvidia.com/nvlink-failure", Value: "true", Effect: corev1.TaintEffectNoSchedule,
	})

	f.requireStillRunning(t)
}

// The circuit breaker counts a cordon before the node update, so it counts the cordon of a try that fails too. On a
// cluster one cordon below the threshold of the breaker, that cordon must not trip the breaker when the event watcher
// tries the event again. The node would stay schedulable until someone resets the breaker.
func TestE2E_QuarantineFailsOnOneInternalError_ItsCordonDoesNotTripTheBreakerOnTheNextTry(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	// One percent of up to 100 nodes is one node, so the breaker lets one cordon through.
	f := startLiveWatcherWithBreaker(t, ctx, failedQuarantineTestConfig(),
		&breaker.CircuitBreakerConfig{Namespace: "default", Percentage: 1, Duration: time.Minute})

	totalNodes, _, err := f.reconciler.k8sClient.NodeInformer.GetNodeCounts()
	require.NoError(t, err)
	require.LessOrEqual(t, totalNodes, 100, "the threshold of the breaker must be one node")

	f.transport.remaining.Store(1)

	eventID := generateTestID()
	f.sendLiveEvent(eventID, "GpuNvlinkWatch")

	require.Eventually(t, func() bool {
		return f.dbClient.status(eventID) == string(model.Quarantined) && f.changeStream.checkpoints.Load() == 1
	}, eventuallyTimeout, statusCheckPollInterval, "the failed cordon tripped the breaker on its own next try")
	assert.Equal(t, int32(1), f.transport.failed.Load())
	assert.True(t, f.node(t, ctx).Spec.Unschedulable)
	assert.Equal(t, breaker.StateClosed, f.breaker.CurrentState())

	tripped, err := f.breaker.IsTripped(ctx)
	require.NoError(t, err)
	assert.True(t, tripped, "the cordon that the node got must count for the next health event")
}

// If the cordon still fails when the retry window ends, the event watcher stops and leaves the event
// with no status. Only cold start replays such an event, and it quarantines the node at the next start.
func TestE2E_QuarantineKeepsFailing_WatcherStopsAndColdStartQuarantinesTheNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, failedQuarantineTestConfig(), shortRetryWindow)
	f.transport.remaining.Store(math.MaxInt32)

	eventID := generateTestID()
	f.sendLiveEvent(eventID, "GpuNvlinkWatch")

	stopErr := f.waitForStop(t)
	require.ErrorContains(t, stopErr, "live event requires replay")
	assert.Greater(t, f.transport.failed.Load(), int32(1), "the cordon must be tried again before the watcher stops")
	assert.Zero(t, f.changeStream.checkpoints.Load(), "the failed event must not be checkpointed")
	assert.Empty(t, f.dbClient.status(eventID))
	assert.False(t, f.node(t, ctx).Spec.Unschedulable)

	f.transport.remaining.Store(0)
	f.restart(t, ctx, map[string]string{eventID: "GpuNvlinkWatch"})

	node := f.node(t, ctx)
	assert.True(t, node.Spec.Unschedulable)
	assert.Contains(t, node.Spec.Taints, corev1.Taint{
		Key: "nvidia.com/nvlink-failure", Value: "true", Effect: corev1.TaintEffectNoSchedule,
	})
	assert.Equal(t, string(model.Quarantined), f.dbClient.status(eventID))
}

// One HTTP 500 on the uncordon of a recovered node must not leave the node cordoned until the next start. The event
// watcher tries the healthy health event again and ends the quarantine, with no restart.
func TestE2E_UncordonFailsOnOneInternalError_WatcherTriesAgainAndEndsTheQuarantine(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, failedQuarantineTestConfig())
	f.quarantineWithFirstEvent(t)
	require.True(t, f.node(t, ctx).Spec.Unschedulable)

	f.transport.remaining.Store(1)

	recoveryID := generateTestID()
	f.changeStream.EventsChan <- &TestEvent{
		Data: createHealthEventBSON(recoveryID, f.nodeName, "GpuNvlinkWatch", true, false, nil, model.StatusInProgress),
	}

	require.Eventually(t, func() bool {
		return f.dbClient.status(recoveryID) == string(model.UnQuarantined) && f.changeStream.checkpoints.Load() == 2
	}, eventuallyTimeout, statusCheckPollInterval)
	assert.Equal(t, int32(1), f.transport.failed.Load())

	node := f.node(t, ctx)
	assert.False(t, node.Spec.Unschedulable)
	assert.NotContains(t, node.Spec.Taints, corev1.Taint{
		Key: "nvidia.com/nvlink-failure", Value: "true", Effect: corev1.TaintEffectNoSchedule,
	})
	assert.NotContains(t, node.Annotations, common.QuarantineHealthEventAnnotationKey)

	f.requireStillRunning(t)
}

// laterEventTestConfig adds a second rule, so that a later event adds a taint to a quarantined node.
func laterEventTestConfig() config.TomlConfig {
	tomlConfig := failedQuarantineTestConfig()
	tomlConfig.RuleSets = append(tomlConfig.RuleSets, config.QuarantineRuleSet{
		Enabled: true, Name: "xid-failure", Version: "1", Priority: 20,
		Match: config.Match{Any: []config.Rule{{
			Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true",
		}}},
		Taint: config.Taint{Key: "nvidia.com/xid-failure", Value: "true", Effect: "NoExecute"},
	})

	return tomlConfig
}

var xidFailureTaint = corev1.Taint{Key: "nvidia.com/xid-failure", Value: "true", Effect: corev1.TaintEffectNoExecute}

// quarantineWithFirstEvent quarantines the node with a first event that does not fail.
func (f *liveWatcherFixture) quarantineWithFirstEvent(t *testing.T) {
	t.Helper()

	firstEventID := generateTestID()
	f.sendLiveEvent(firstEventID, "GpuNvlinkWatch")
	require.Eventually(t, func() bool {
		return f.dbClient.status(firstEventID) == string(model.Quarantined) && f.changeStream.checkpoints.Load() == 1
	}, eventuallyTimeout, statusCheckPollInterval)
}

// The same failure on a node that is already quarantined must not lose the taint of the later event.
func TestE2E_LaterEventFailsOnOneInternalError_WatcherTriesAgainAndAppliesItsTaint(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, laterEventTestConfig())
	f.quarantineWithFirstEvent(t)

	f.transport.remaining.Store(1)

	laterEventID := generateTestID()
	f.sendLiveEvent(laterEventID, "GpuXidError")

	require.Eventually(t, func() bool {
		return f.dbClient.status(laterEventID) == string(model.AlreadyQuarantined) &&
			f.changeStream.checkpoints.Load() == 2
	}, eventuallyTimeout, statusCheckPollInterval)
	assert.Equal(t, int32(1), f.transport.failed.Load())
	assert.Contains(t, f.node(t, ctx).Spec.Taints, xidFailureTaint)

	f.requireStillRunning(t)
}

// If the update for the later event still fails when the retry window ends, the event watcher stops,
// and cold start applies the taint at the next start.
func TestE2E_LaterEventKeepsFailing_WatcherStopsAndColdStartAppliesItsTaint(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, laterEventTestConfig(), shortRetryWindow)
	f.quarantineWithFirstEvent(t)

	f.transport.remaining.Store(math.MaxInt32)

	laterEventID := generateTestID()
	f.sendLiveEvent(laterEventID, "GpuXidError")

	stopErr := f.waitForStop(t)
	require.ErrorContains(t, stopErr, "live event requires replay")
	assert.Greater(t, f.transport.failed.Load(), int32(1), "the update must be tried again before the watcher stops")
	assert.Equal(t, int32(1), f.changeStream.checkpoints.Load(), "only the first event is checkpointed")
	assert.Empty(t, f.dbClient.status(laterEventID))
	assert.NotContains(t, f.node(t, ctx).Spec.Taints, xidFailureTaint)

	f.transport.remaining.Store(0)
	f.restart(t, ctx, map[string]string{laterEventID: "GpuXidError"})

	assert.Contains(t, f.node(t, ctx).Spec.Taints, xidFailureTaint)
	assert.Equal(t, string(model.AlreadyQuarantined), f.dbClient.status(laterEventID))
}

// The read of the node can fail before fault-quarantine tries the cordon. After fault-quarantine wrote
// a node and another writer changed it, the next decision reads the node from the API server. If that
// read fails until the client gives up, the fatal event has no status, as after a failed cordon. The
// event watcher tries the event again and quarantines the node.
func TestE2E_NodeReadFailsBeforeTheCordon_WatcherTriesAgainAndQuarantinesTheNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 90*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, failedQuarantineTestConfig())
	f.quarantineWithFirstEvent(t)

	recoveryID := generateTestID()
	f.changeStream.EventsChan <- &TestEvent{
		Data: createHealthEventBSON(recoveryID, f.nodeName, "GpuNvlinkWatch", true, false, nil, model.StatusInProgress),
	}

	require.Eventually(t, func() bool {
		return f.dbClient.status(recoveryID) == string(model.UnQuarantined) && f.changeStream.checkpoints.Load() == 2
	}, eventuallyTimeout, statusCheckPollInterval)

	// The kubelet writes the node status again and again. After such a write the cache has a version
	// that fault-quarantine did not write, so the next decision must read the node from the API server.
	node := f.node(t, ctx)
	require.False(t, node.Spec.Unschedulable)

	node.Status.Conditions = []corev1.NodeCondition{{
		Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady",
	}}
	updated, err := e2eTestClient.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		cached, err := f.reconciler.k8sClient.NodeInformer.GetNode(f.nodeName)

		return err == nil && cached.ResourceVersion == updated.ResourceVersion
	}, eventuallyTimeout, statusCheckPollInterval, "the informer does not have the status update")

	f.transport.unavailableReads.Store(true)

	eventID := generateTestID()
	f.sendLiveEvent(eventID, "GpuNvlinkWatch")

	// The client tries the read 10 times in about 10 seconds and then gives up.
	require.Eventually(t, func() bool {
		return f.transport.failedReads.Load() >= 10
	}, 30*time.Second, statusCheckPollInterval, "the decision did not read the node from the API server")
	assert.Equal(t, int32(2), f.changeStream.checkpoints.Load(), "an event with no status must not be checkpointed")
	assert.False(t, f.node(t, ctx).Spec.Unschedulable)

	f.transport.unavailableReads.Store(false)

	require.Eventually(t, func() bool {
		return f.dbClient.status(eventID) == string(model.Quarantined) && f.changeStream.checkpoints.Load() == 3
	}, 30*time.Second, statusCheckPollInterval)
	assert.True(t, f.node(t, ctx).Spec.Unschedulable)
	assert.Zero(t, f.transport.failed.Load(), "no update of the node failed in this test")

	f.requireStillRunning(t)
}

// A health event for a deleted node fails the same way on every try and on every replay. The event
// watcher must not stop on it. It checkpoints the event and goes on.
func TestE2E_EventForADeletedNode_WatcherCheckpointsAndGoesOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, failedQuarantineTestConfig())

	require.NoError(t, e2eTestClient.CoreV1().Nodes().Delete(ctx, f.nodeName, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		_, err := f.reconciler.k8sClient.NodeInformer.GetNode(f.nodeName)

		return apierrors.IsNotFound(err)
	}, eventuallyTimeout, statusCheckPollInterval, "the informer still has the deleted node")

	eventID := generateTestID()
	f.sendLiveEvent(eventID, "GpuNvlinkWatch")

	require.Eventually(t, func() bool {
		return f.changeStream.checkpoints.Load() == 1
	}, eventuallyTimeout, statusCheckPollInterval, "the event watcher did not go on past the event of a deleted node")
	assert.Empty(t, f.dbClient.status(eventID))
	assert.Zero(t, f.transport.failed.Load())

	f.requireStillRunning(t)
}

// With no failure the event watcher quarantines the node, checkpoints the event and goes on.
func TestE2E_QuarantineSucceeds_WatcherCheckpointsAndGoesOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
	defer cancel()

	f := startLiveWatcher(t, ctx, failedQuarantineTestConfig())

	eventID := generateTestID()
	f.sendLiveEvent(eventID, "GpuNvlinkWatch")

	require.Eventually(t, func() bool {
		return f.dbClient.status(eventID) == string(model.Quarantined) && f.changeStream.checkpoints.Load() == 1
	}, eventuallyTimeout, statusCheckPollInterval)
	assert.True(t, f.node(t, ctx).Spec.Unschedulable)

	f.requireStillRunning(t)
}

// nodeUpdateRefusals are the HTTP statuses with which the API server or an admission webhook refuses the content of a
// node update. A webhook that denies a request with no code of its own gets a 400.
var nodeUpdateRefusals = []int{http.StatusBadRequest, http.StatusForbidden, http.StatusUnprocessableEntity}

// A cordon that the API server or an admission webhook refuses is refused the same way on every try. The event watcher
// must not try the event again or stop on it. It goes on with no status for the event, and a later start replays the
// event once, ends it and starts. A later event for the node is processed as usual.
func TestE2E_QuarantineIsRefused_WatcherGoesOnAndTheNextStartEndsTheEvent(t *testing.T) {
	for _, code := range nodeUpdateRefusals {
		t.Run(http.StatusText(code), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			f := startLiveWatcher(t, ctx, failedQuarantineTestConfig(), shortRetryWindow)
			f.transport.refusal.Store(&cordonRefusal{code: code})

			// The completion marker of the test datastore is kept by this ID only when it is not in the ObjectID form.
			eventID := "refused-event-" + generateShortTestID()
			f.sendLiveEvent(eventID, "GpuNvlinkWatch")

			require.Eventually(t, func() bool {
				return f.changeStream.checkpoints.Load() == 1
			}, eventuallyTimeout, statusCheckPollInterval, "the event watcher did not go on past the refused event")
			assert.Equal(t, int32(1), f.transport.refused.Load(), "a refused cordon must not be tried again")
			assert.Empty(t, f.dbClient.status(eventID))
			assert.False(t, f.node(t, ctx).Spec.Unschedulable)
			f.requireStillRunning(t)

			f.restart(t, ctx, map[string]string{eventID: "GpuNvlinkWatch"})
			assert.Equal(t, int32(2), f.transport.refused.Load(), "the next start replays the refused event once")
			assert.Equal(t, coldstart.RecoveryCompletionValue, f.dbClient.completion(eventID),
				"the replay must end the refused event, so that no later start replays it")
			assert.False(t, f.node(t, ctx).Spec.Unschedulable)

			f.transport.refusal.Store(nil)

			nextEventID := generateTestID()
			f.sendLiveEvent(nextEventID, "GpuNvlinkWatch")

			require.Eventually(t, func() bool {
				return f.dbClient.status(nextEventID) == string(model.Quarantined) && f.changeStream.checkpoints.Load() == 2
			}, eventuallyTimeout, statusCheckPollInterval)
			assert.True(t, f.node(t, ctx).Spec.Unschedulable)
		})
	}
}

// The update that a later event makes on a quarantined node can be refused the same way. That is the update of the
// quarantine annotation, or the update that applies the taint of the later event once the annotation has the event.
func TestE2E_LaterEventIsRefused_WatcherGoesOn(t *testing.T) {
	tests := []struct {
		name string
		// only limits the refusal to the update whose body contains it.
		only string
	}{
		{name: "the update of the quarantine annotation is refused"},
		{name: "the update that applies the taint is refused", only: xidFailureTaint.Key},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			f := startLiveWatcher(t, ctx, laterEventTestConfig(), shortRetryWindow)
			f.quarantineWithFirstEvent(t)

			f.transport.refusal.Store(&cordonRefusal{code: http.StatusUnprocessableEntity, only: tt.only})

			laterEventID := generateTestID()
			f.sendLiveEvent(laterEventID, "GpuXidError")

			require.Eventually(t, func() bool {
				return f.changeStream.checkpoints.Load() == 2
			}, eventuallyTimeout, statusCheckPollInterval, "the event watcher did not go on past the refused event")
			assert.Equal(t, int32(1), f.transport.refused.Load(), "a refused update must not be tried again")
			assert.Empty(t, f.dbClient.status(laterEventID))
			assert.NotContains(t, f.node(t, ctx).Spec.Taints, xidFailureTaint)
			assert.True(t, f.node(t, ctx).Spec.Unschedulable, "the first event keeps the node quarantined")

			f.requireStillRunning(t)
		})
	}
}

// The start of a quarantine can make two more node updates, and each can be refused the same way. One removes the
// marker of an earlier manual uncordon. The other cleans the node of a quarantine that a manual uncordon ended. The
// event watcher must not try the event again or stop on it.
func TestE2E_CleanupBeforeTheQuarantineIsRefused_WatcherGoesOn(t *testing.T) {
	tests := []struct {
		name string
		// arrange brings the node to the state in which the fault needs the cleanup. It returns the checkpoints so far.
		arrange func(t *testing.T, ctx context.Context, f *liveWatcherFixture) int32
	}{
		{
			name: "the removal of the manual uncordon marker is refused",
			arrange: func(t *testing.T, ctx context.Context, f *liveWatcherFixture) int32 {
				f.patchNode(t, ctx, fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`,
					common.QuarantinedNodeUncordonedManuallyAnnotationKey,
					common.QuarantinedNodeUncordonedManuallyAnnotationValue))

				require.Eventually(t, func() bool {
					node, err := f.reconciler.k8sClient.NodeInformer.GetNode(f.nodeName)

					return err == nil && node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] != ""
				}, eventuallyTimeout, statusCheckPollInterval, "the node cache did not get the marker")

				return 0
			},
		},
		{
			name: "the cleanup after a manual uncordon is refused",
			arrange: func(t *testing.T, ctx context.Context, f *liveWatcherFixture) int32 {
				f.quarantineWithFirstEvent(t)
				f.patchNode(t, ctx, `{"spec":{"unschedulable":false}}`)

				require.Eventually(t, func() bool {
					return f.transport.refused.Load() > 0
				}, eventuallyTimeout, statusCheckPollInterval, "the cleanup of the uncordoned node was not refused")

				return 1
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			f := startLiveWatcher(t, ctx, failedQuarantineTestConfig(), shortRetryWindow)

			// Both cleanups write the marker key, and the update that quarantines the node does not.
			f.transport.refusal.Store(&cordonRefusal{
				code: http.StatusForbidden, only: common.QuarantinedNodeUncordonedManuallyAnnotationKey,
			})

			checkpoints := tt.arrange(t, ctx, f)

			eventID := generateTestID()
			f.sendLiveEvent(eventID, "GpuNvlinkWatch")

			require.Eventually(t, func() bool {
				return f.changeStream.checkpoints.Load() == checkpoints+1
			}, eventuallyTimeout, statusCheckPollInterval, "the event watcher did not go on past the refused event")
			assert.Empty(t, f.dbClient.status(eventID))
			assert.False(t, f.node(t, ctx).Spec.Unschedulable)

			f.requireStillRunning(t)
		})
	}
}

// patchNode changes the node the way an operator does, not through the transport that refuses updates.
// A quarantine annotation that fault-quarantine cannot parse fails in the same way on each try and on each replay. The
// event watcher must not try the health event again and must not stop on it, or one node with such an annotation
// stops the health events of every node. The next start ends the event and does not fail on it.
func TestE2E_QuarantineAnnotationCannotBeParsed_WatcherGoesOnAndTheNextStartEndsTheEvent(t *testing.T) {
	const unparsable = "{not json"

	tests := []struct {
		name      string
		checkName string
		isHealthy bool
	}{
		{name: "a later fault of the node", checkName: "GpuXidError"},
		{name: "the recovery of the node", checkName: "GpuNvlinkWatch", isHealthy: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			f := startLiveWatcher(t, ctx, laterEventTestConfig(), shortRetryWindow)
			f.quarantineWithFirstEvent(t)

			f.patchNode(t, ctx, fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`,
				common.QuarantineHealthEventAnnotationKey, unparsable))
			require.Eventually(t, func() bool {
				annotations, err := f.reconciler.getNodeQuarantineAnnotations(ctx, f.nodeName)

				return err == nil && annotations[common.QuarantineHealthEventAnnotationKey] == unparsable
			}, eventuallyTimeout, statusCheckPollInterval, "the node cache did not get the annotation")

			// The completion marker of the test datastore is kept by this ID only when it is not in the ObjectID form.
			eventID := "unparsable-annotation-" + generateShortTestID()
			f.changeStream.EventsChan <- &TestEvent{
				Data: createHealthEventBSON(eventID, f.nodeName, tt.checkName, tt.isHealthy, !tt.isHealthy, nil,
					model.StatusInProgress),
			}

			require.Eventually(t, func() bool { return f.changeStream.checkpoints.Load() == 2 },
				eventuallyTimeout, statusCheckPollInterval, "the event watcher did not go on past the health event")
			f.requireStillRunning(t)
			assert.Empty(t, f.dbClient.status(eventID))
			assert.Zero(t, f.transport.failed.Load())

			node := f.node(t, ctx)
			assert.True(t, node.Spec.Unschedulable)
			assert.Equal(t, unparsable, node.Annotations[common.QuarantineHealthEventAnnotationKey])

			f.restartWithStored(t, ctx, map[string]datastore.Event{
				eventID: directStoredHealthEvent(eventID, f.nodeName, tt.checkName, tt.isHealthy, !tt.isHealthy),
			})
			assert.Equal(t, coldstart.RecoveryCompletionValue, f.dbClient.completion(eventID),
				"the replay must end the health event, so that no later start replays it")
			assert.True(t, f.node(t, ctx).Spec.Unschedulable)
		})
	}
}

func (f *liveWatcherFixture) patchNode(t *testing.T, ctx context.Context, mergePatch string) {
	t.Helper()

	_, err := e2eTestClient.CoreV1().Nodes().Patch(
		ctx, f.nodeName, types.MergePatchType, []byte(mergePatch), metav1.PatchOptions{})
	require.NoError(t, err)
}

// A start replays a fault whose cordon keeps failing, so the start fails. When the same start cordons another node,
// the circuit breaker counted that cordon, and the event watcher must stop only when the window of the breaker has
// passed since it. The next start has an empty window, so an earlier stop drops a cordon that the breaker still counts.
// A start that cordons no node must stop at once. The breaker counts the failed cordon too, but no node got it.
func TestE2E_StartFails_WatcherStopsWhenTheBreakerWindowHasNoCordonOfTheStart(t *testing.T) {
	const window = 4 * time.Second

	tests := []struct {
		name string
		// otherFault is whether the start also replays a fault for a second node, whose cordon works.
		otherFault bool
	}{
		{name: "the start cordons another node", otherFault: true},
		{name: "the start cordons no node"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 60*time.Second)
			defer cancel()

			tomlConfig := failedQuarantineTestConfig()
			tomlConfig.CircuitBreaker = config.CircuitBreaker{Duration: window.String()}

			// The third node keeps one cordon below the threshold of the breaker.
			prefix := "e2e-start-wait-" + generateShortTestID()
			cordoned, failing := prefix+"-cordoned", prefix+"-failing"

			for _, name := range []string{cordoned, failing, prefix + "-spare"} {
				createE2ETestNode(ctx, t, name, nil, nil, nil, false)
				t.Cleanup(func() {
					_ = e2eTestClient.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{})
				})
			}

			transport := &internalErrorTransport{path: "/nodes/" + failing}
			transport.remaining.Store(math.MaxInt32)

			restConfig := rest.CopyConfig(e2eTestEnv.Config)
			restConfig.WrapTransport = func(next http.RoundTripper) http.RoundTripper {
				transport.next = next

				return transport
			}

			clientset, err := kubernetes.NewForConfig(restConfig)
			require.NoError(t, err)

			r, _, _, cb := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
				TomlConfig: tomlConfig,
				Clientset:  clientset,
				CircuitBreakerConfig: &breaker.CircuitBreakerConfig{
					Namespace: "default", Percentage: 100, Duration: window,
				},
			})

			require.Eventually(t, func() bool {
				totalNodes, _, err := r.k8sClient.NodeInformer.GetNodeCounts()

				return err == nil && totalNodes >= 3
			}, eventuallyTimeout, statusCheckPollInterval, "the node cache did not get the three nodes")

			ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(
				quarantineRuleSetMetas(r.config.TomlConfig.RuleSets), r.k8sClient.NodeInformer)
			require.NoError(t, err)

			rulesets := r.buildRulesetsConfig()

			dbClient := &liveEventDatabaseClient{&coldStartDatabaseClient{statuses: make(map[string]string)}}
			watcher := eventwatcher.NewEventWatcher(testutils.NewMockChangeStreamWatcher(), dbClient, time.Minute, r)
			watcher.SetProcessEventCallback(
				func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error) {
					return r.ProcessEvent(ctx, event, ruleSetEvals, rulesets)
				},
			)
			r.eventWatcher = watcher

			cordonedEventID, failingEventID := generateTestID(), generateTestID()
			unresolved := map[string]string{failingEventID: failing}

			if tt.otherFault {
				unresolved[cordonedEventID] = cordoned
			}

			r.configureColdStart(ctx, false, false, time.Now().Add(-time.Hour), &coldStartHealthEventStore{
				findBatched: func(
					_ context.Context, _ datastore.QueryBuilder, _ int, fn func([]datastore.HealthEventWithStatus) error,
				) error {
					var events []datastore.HealthEventWithStatus

					for eventID, nodeName := range unresolved {
						if dbClient.status(eventID) == "" {
							events = append(events, datastore.HealthEventWithStatus{
								RawEvent: directStoredHealthEvent(eventID, nodeName, "GpuNvlinkWatch", false, true),
							})
						}
					}

					return fn(events)
				},
			})

			started := time.Now()
			stopErr := watcher.Start(ctx)
			stopped := time.Since(started)

			require.ErrorContains(t, stopErr, "cold-start recovery failed")
			assert.Positive(t, transport.failed.Load(), "the cordon of the failing node must fail")
			assert.Empty(t, dbClient.status(failingEventID))

			for nodeName, wantCordon := range map[string]bool{cordoned: tt.otherFault, failing: false} {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				require.NoError(t, err)
				assert.Equal(t, wantCordon, node.Spec.Unschedulable, nodeName)
			}

			tripped, err := cb.IsTripped(ctx)
			require.NoError(t, err)
			assert.False(t, tripped, "the cordons are below the threshold")

			if !tt.otherFault {
				assert.Less(t, stopped, window/2, "the start waited although no node got a cordon")

				return
			}

			assert.Equal(t, string(model.Quarantined), dbClient.status(cordonedEventID))
			assert.GreaterOrEqual(t, stopped, window,
				"the start stopped while the circuit breaker still counted its cordon, so the next start loses it")
		})
	}
}
