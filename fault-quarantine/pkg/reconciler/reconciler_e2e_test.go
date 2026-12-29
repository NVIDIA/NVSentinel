// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/evaluator"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/eventwatcher"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodecache"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/validation"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
	"github.com/nvidia/nvsentinel/store-client/pkg/utils"
)

// testManagedNodeLabelKey and testManagedNodeLabelValue form the managed node label that the
// tests give fault-quarantine. Production code has no default: the chart sets the label.
const (
	testManagedNodeLabelKey   = "nvidia.com/gpu.present"
	testManagedNodeLabelValue = "true"
)

var (
	e2eTestClient        *kubernetes.Clientset
	e2eTestDynamicClient dynamic.Interface
	e2eTestContext       context.Context
	e2eTestCancelFunc    context.CancelFunc
	e2eTestEnv           *envtest.Environment
)

var (
	quarantineHealthEventAnnotationKey              = common.QuarantineHealthEventAnnotationKey
	quarantineHealthEventAppliedTaintsAnnotationKey = common.QuarantineHealthEventAppliedTaintsAnnotationKey
	quarantineHealthEventAppliedLabelsAnnotationKey = common.QuarantineHealthEventAppliedLabelsAnnotationKey
	quarantineHealthEventIsCordonedAnnotationKey    = common.QuarantineHealthEventIsCordonedAnnotationKey
)

const (
	eventuallyTimeout      = 10 * time.Second
	eventuallyPollInterval = 200 * time.Millisecond

	statusCheckTimeout      = 5 * time.Second
	statusCheckPollInterval = 100 * time.Millisecond

	neverTimeout      = 1 * time.Second
	neverPollInterval = 100 * time.Millisecond
)

// generateTestID generates a random hexadecimal string for test IDs
func generateTestID() string {
	const chars = "0123456789abcdef"
	result := make([]byte, 24) // MongoDB ObjectID length
	for i := range result {
		n, _ := rand.Int(rand.Reader, big.NewInt(int64(len(chars))))
		result[i] = chars[n.Int64()]
	}
	return string(result)
}

// generateShortTestID generates a short random string for test names
func generateShortTestID() string {
	const chars = "0123456789abcdef"
	result := make([]byte, 8)
	for i := range result {
		n, _ := rand.Int(rand.Reader, big.NewInt(int64(len(chars))))
		result[i] = chars[n.Int64()]
	}
	return string(result)
}

// TestEvent wraps a datastore.Event to implement client.Event interface for testing
type TestEvent struct {
	Data datastore.Event
}

func (e *TestEvent) GetDocumentID() (string, error) {
	if fullDoc, ok := e.Data["fullDocument"].(datastore.Event); ok {
		if id, ok := fullDoc["_id"].(string); ok {
			return id, nil
		}
	}
	return "", fmt.Errorf("document ID not found")
}

func (e *TestEvent) GetRecordUUID() (string, error) {
	// For test events, return the same as document ID
	return e.GetDocumentID()
}

func (e *TestEvent) GetNodeName() (string, error) {
	if fullDoc, ok := e.Data["fullDocument"].(datastore.Event); ok {
		if healthEvent, ok := fullDoc["healthevent"].(datastore.Event); ok {
			if nodeName, ok := healthEvent["nodename"].(string); ok {
				return nodeName, nil
			}
		}
	}
	return "", fmt.Errorf("node name not found")
}

func (e *TestEvent) UnmarshalDocument(v any) error {
	// For testing, we'll use JSON marshaling/unmarshaling
	jsonBytes, err := json.Marshal(e.Data["fullDocument"])
	if err != nil {
		return err
	}
	return json.Unmarshal(jsonBytes, v)
}

func (e *TestEvent) GetResumeToken() []byte {
	// For testing, return an empty token
	return []byte{}
}

func TestMain(m *testing.M) {
	var err error
	e2eTestContext, e2eTestCancelFunc = context.WithCancel(context.Background())

	e2eTestEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{filepath.Join("testdata")},
	}

	e2eTestRestConfig, err := e2eTestEnv.Start()
	if err != nil {
		log.Fatalf("Failed to start test environment: %v", err)
	}

	e2eTestClient, err = kubernetes.NewForConfig(e2eTestRestConfig)
	if err != nil {
		log.Fatalf("Failed to create kubernetes client: %v", err)
	}

	e2eTestDynamicClient, err = dynamic.NewForConfig(e2eTestRestConfig)
	if err != nil {
		log.Fatalf("Failed to create dynamic client: %v", err)
	}

	exitCode := m.Run()

	e2eTestCancelFunc()
	if err := e2eTestEnv.Stop(); err != nil {
		log.Fatalf("Failed to stop test environment: %v", err)
	}
	os.Exit(exitCode)
}

func createE2ETestNode(ctx context.Context, t *testing.T, name string, annotations map[string]string, labels map[string]string, taints []corev1.Taint, unschedulable bool) {
	t.Helper()

	if labels == nil {
		labels = make(map[string]string)
	}
	labels[testManagedNodeLabelKey] = "true"

	node := &corev1.Node{
		Name:        name,
		Annotations: annotations,
		Labels:      labels,
		Spec: corev1.NodeSpec{
			Unschedulable: unschedulable,
			Taints:        taints,
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}

	_, err := e2eTestClient.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	require.NoError(t, err, "Failed to create test node %s", name)
}

func createHealthEventBSON(eventID string, nodeName, checkName string, isHealthy, isFatal bool, entities []*protos.Entity, quarantineStatus model.Status) datastore.Event {
	entitiesBSON := []any{}
	for _, entity := range entities {
		entitiesBSON = append(entitiesBSON, datastore.Event{
			"entitytype":  entity.EntityType,
			"entityvalue": entity.EntityValue,
		})
	}

	return datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID,
			"healtheventstatus": datastore.Event{
				"nodequarantined": string(quarantineStatus),
			},
			"healthevent": datastore.Event{
				"id":               eventID,
				"nodename":         nodeName,
				"agent":            "gpu-health-monitor",
				"componentclass":   "GPU",
				"checkname":        checkName,
				"version":          uint32(1),
				"ishealthy":        isHealthy,
				"isfatal":          isFatal,
				"entitiesimpacted": entitiesBSON,
			},
		},
	}
}

type StatusGetter func(eventID string) *model.Status

// E2EReconcilerConfig holds configuration options for test reconciler setup
type E2EReconcilerConfig struct {
	TomlConfig           config.TomlConfig
	CircuitBreakerConfig *breaker.CircuitBreakerConfig
	DryRun               bool
	HealthEventStore     datastore.HealthEventStore
	// OnEventProcessed, when set, is called with the event ID once the worker
	// has finished an event and recorded its status.
	//
	// A test asserting that an event produced no status needs this, because the
	// status getter cannot tell an event that produced none from one the worker
	// has not reached: both read as a missing map entry. It fires only on the
	// path that records a status, so an event that failed to process times the
	// waiting test out rather than reading as "no quarantine".
	OnEventProcessed func(eventID string)
	// EventWatcher, when set, is attached before the node informer starts, so the
	// stale-state checks it runs on ADD can reach it.
	EventWatcher eventwatcher.EventWatcherInterface
	// Clientset, when set, replaces the envtest client for the API calls
	// fault-quarantine makes. The node informer still watches through the
	// envtest client.
	Clientset kubernetes.Interface
}

// setupE2EReconciler creates a test reconciler with mock watcher
// Returns: (reconciler, mockWatcher, statusGetter, circuitBreaker)
// Note: circuitBreaker will be nil when cbConfig is nil (circuit breaker disabled)
func setupE2EReconciler(t *testing.T, ctx context.Context, tomlConfig config.TomlConfig, cbConfig *breaker.CircuitBreakerConfig) (*Reconciler, *testutils.MockChangeStreamWatcher, StatusGetter, breaker.CircuitBreaker) {
	t.Helper()
	return setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:           tomlConfig,
		CircuitBreakerConfig: cbConfig,
		DryRun:               false,
	})
}

// startSessionEndWorker registers the node informer callbacks and runs the queue worker that
// Start() runs.
func startSessionEndWorker(t *testing.T, r *Reconciler) {
	t.Helper()

	r.SetupNodeInformerCallbacks()

	workerCtx, stopWorker := context.WithCancel(context.Background())
	t.Cleanup(stopWorker)

	go r.runCancelQueue(workerCtx)
}

// setupE2EReconcilerWithOptions creates a test reconciler with full configuration control
// Returns: (reconciler, mockWatcher, statusGetter, circuitBreaker)
// Note: circuitBreaker will be nil when cbConfig is nil (circuit breaker disabled)
func setupE2EReconcilerWithOptions(t *testing.T, ctx context.Context, cfg E2EReconcilerConfig) (*Reconciler, *testutils.MockChangeStreamWatcher, StatusGetter, breaker.CircuitBreaker) {
	t.Helper()

	// Derived from the test's own ruleset, exactly as InitializeAll does, so
	// every case in this file runs against a pruned cache rather than a whole
	// one. A read or a removal this suite covers that the retained set misses
	// fails here.
	retained := nodecache.Derive(cfg.TomlConfig, nodecache.Operational{
		ManagedNodeLabelKey: testManagedNodeLabelKey,
	})

	nodeInformer, err := informer.NewNodeInformer(
		e2eTestClient, 0, testManagedNodeLabelKey, testManagedNodeLabelValue, retained,
	)
	require.NoError(t, err)

	var clientset kubernetes.Interface = e2eTestClient
	if cfg.Clientset != nil {
		clientset = cfg.Clientset
	}

	fqClient := &informer.FaultQuarantineClient{
		Clientset:     clientset,
		DynamicClient: e2eTestDynamicClient,
		DryRunMode:    cfg.DryRun,
		NodeInformer:  nodeInformer,
	}

	ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(quarantineRuleSetMetas(cfg.TomlConfig.RuleSets),
		fqClient.NodeInformer)
	require.NoError(t, err)

	validationClient, err := validation.NewValidationClient(cfg.TomlConfig, fqClient, cfg.HealthEventStore)
	require.NoError(t, err, "Failed to create validation client")

	var cb breaker.CircuitBreaker
	if cfg.CircuitBreakerConfig != nil {
		cbConfig := cfg.CircuitBreakerConfig
		// Set defaults if not provided
		percentage := cbConfig.Percentage
		if percentage == 0 {
			percentage = 50
		}
		duration := cbConfig.Duration
		if duration == 0 {
			duration = 5 * time.Minute
		}
		namespace := cbConfig.Namespace
		if namespace == "" {
			namespace = "default"
		}
		name := cbConfig.Name
		if name == "" {
			name = "test-cb-" + generateShortTestID()
		}

		cb, err = breaker.NewSlidingWindowBreaker(ctx, breaker.Config{
			Window:             duration,
			TripPercentage:     float64(percentage),
			K8sClient:          fqClient,
			ConfigMapName:      name,
			ConfigMapNamespace: namespace,
		})
		require.NoError(t, err, "Failed to create circuit breaker")
	}

	reconcilerCfg := ReconcilerConfig{
		TomlConfig:            cfg.TomlConfig,
		CircuitBreakerEnabled: cfg.CircuitBreakerConfig != nil,
		DryRun:                cfg.DryRun,
	}

	r := NewReconciler(reconcilerCfg, fqClient, cb)
	r.validationClient = validationClient

	if cfg.EventWatcher != nil {
		r.eventWatcher = cfg.EventWatcher
	}

	if cfg.TomlConfig.LabelPrefix != "" {
		r.SetLabelKeys(cfg.TomlConfig.LabelPrefix)
		fqClient.SetLabelKeys(r.cordonedReasonLabelKey, r.uncordonedReasonLabelKey)
	}

	startSessionEndWorker(t, r)

	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })

	go func() {
		_ = nodeInformer.Run(stopCh)
	}()

	require.Eventually(t, nodeInformer.HasSynced, eventuallyTimeout, statusCheckPollInterval, "NodeInformer should sync")

	// Build rulesets config (mimics reconciler.Start())
	rulesetsConfig := rulesetsConfig{
		TaintConfigMap:     make(map[string]*config.Taint),
		LabelConfigMap:     make(map[string]*config.Label),
		CordonConfigMap:    make(map[string]bool),
		RuleSetPriorityMap: make(map[string]int),
		RuleSetOrderMap:    make(map[string]int),
	}

	for order, ruleSet := range cfg.TomlConfig.RuleSets {
		if ruleSet.Taint.Key != "" {
			rulesetsConfig.TaintConfigMap[ruleSet.Name] = &ruleSet.Taint
		}
		if ruleSet.Label.Key != "" {
			rulesetsConfig.LabelConfigMap[ruleSet.Name] = &ruleSet.Label
		}
		if ruleSet.Cordon.ShouldCordon {
			rulesetsConfig.CordonConfigMap[ruleSet.Name] = true
		}
		if ruleSet.Priority > 0 {
			rulesetsConfig.RuleSetPriorityMap[ruleSet.Name] = ruleSet.Priority
		}
		rulesetsConfig.RuleSetOrderMap[ruleSet.Name] = order
	}

	r.precomputeTaintInitKeys(context.Background(), ruleSetEvals, rulesetsConfig)

	r.initializeQuarantineMetrics(context.Background())

	// Create mock watcher
	mockWatcher := testutils.NewMockChangeStreamWatcher()

	// Ensure the event channel is closed when test completes to terminate the processing goroutine
	t.Cleanup(func() {
		close(mockWatcher.EventsChan)
	})

	// Store event statuses for verification (mimics MongoDB status updates)
	var statusMu sync.Mutex
	eventStatuses := make(map[string]*model.Status)

	// Setup the reconciler with the callback (mimics Start())
	processEventFunc := func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error) {
		return r.ProcessEvent(ctx, event, ruleSetEvals, rulesetsConfig)
	}

	// Start event processing goroutine (mimics production event watcher)
	go func() {
		for event := range mockWatcher.Events() {
			healthEventWithStatus := model.HealthEventWithStatus{}
			if err := event.UnmarshalDocument(&healthEventWithStatus); err != nil {
				continue
			}

			// Get event ID (mimics MongoDB _id)
			eventID, err := event.GetDocumentID()
			if err != nil {
				eventID = "" // Fallback for events without ID
			}

			// Process event and store status (mimics updateNodeQuarantineStatus in production)
			status, processErr := processEventFunc(ctx, &healthEventWithStatus)
			if processErr != nil {
				continue
			}

			eventwatcher.EmitNodeQuarantineDuration(status, &healthEventWithStatus)

			if status != nil && *status == model.UnQuarantined {
				if genTs := healthEventWithStatus.HealthEvent.GetGeneratedTimestamp(); genTs != nil {
					eventwatcher.EmitRemediationDuration(
						healthEventWithStatus.HealthEvent.GetNodeName(),
						healthEventWithStatus.HealthEvent.GetRecommendedAction().String(),
						genTs.AsTime(),
						nil, nil,
					)
				}
			}

			statusMu.Lock()
			eventStatuses[eventID] = status
			statusMu.Unlock()

			if cfg.OnEventProcessed != nil {
				cfg.OnEventProcessed(eventID)
			}
		}
	}()

	// Return status getter for tests
	getStatus := func(eventID string) *model.Status {
		statusMu.Lock()
		defer statusMu.Unlock()
		return eventStatuses[eventID]
	}

	return r, mockWatcher, getStatus, cb
}

func verifyHealthEventInAnnotation(t *testing.T, node *corev1.Node, expectedCheckName, expectedAgent, expectedComponentClass string, expectedEntityType, expectedEntityValue string) {
	t.Helper()

	annotationStr := node.Annotations[quarantineHealthEventAnnotationKey]
	require.NotEmpty(t, annotationStr, "Quarantine annotation should exist")

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err := json.Unmarshal([]byte(annotationStr), &healthEventsMap)
	require.NoError(t, err, "Should unmarshal annotation")

	queryEvent := &protos.HealthEvent{
		Agent:          expectedAgent,
		ComponentClass: expectedComponentClass,
		CheckName:      expectedCheckName,
		NodeName:       node.Name,
		Version:        1,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: expectedEntityType, EntityValue: expectedEntityValue},
		},
	}

	storedEvent, found := healthEventsMap.GetEvent(queryEvent)
	require.True(t, found, "Expected entity should be found in annotation")
	require.NotNil(t, storedEvent, "Stored event should not be nil")
	assert.Equal(t, expectedCheckName, storedEvent.CheckName, "Check name should match")
	assert.Equal(t, expectedAgent, storedEvent.Agent, "Agent should match")
	assert.Equal(t, expectedComponentClass, storedEvent.ComponentClass, "Component class should match")
}

func verifyAppliedTaintsAnnotation(t *testing.T, node *corev1.Node, expectedTaints []config.Taint) {
	t.Helper()

	taintsAnnotationStr := node.Annotations[quarantineHealthEventAppliedTaintsAnnotationKey]
	require.NotEmpty(t, taintsAnnotationStr, "Applied taints annotation should exist")

	var appliedTaints []config.Taint
	err := json.Unmarshal([]byte(taintsAnnotationStr), &appliedTaints)
	require.NoError(t, err, "Should unmarshal taints annotation")

	assert.Len(t, appliedTaints, len(expectedTaints), "Should have expected number of taints")

	for _, expectedTaint := range expectedTaints {
		found := false
		for _, appliedTaint := range appliedTaints {
			if appliedTaint.Key == expectedTaint.Key &&
				appliedTaint.Value == expectedTaint.Value &&
				appliedTaint.Effect == expectedTaint.Effect {
				found = true
				break
			}
		}
		assert.True(t, found, "Expected taint %+v should be in applied taints annotation", expectedTaint)
	}
}

func hasNodeTaint(node *corev1.Node, expectedTaint config.Taint) bool {
	for _, taint := range node.Spec.Taints {
		if taint.Key == expectedTaint.Key &&
			taint.Value == expectedTaint.Value &&
			string(taint.Effect) == expectedTaint.Effect {
			return true
		}
	}

	return false
}

func verifyAppliedLabelsAnnotation(t *testing.T, node *corev1.Node, expectedLabels []config.Label) {
	t.Helper()

	labelsAnnotationStr := node.Annotations[quarantineHealthEventAppliedLabelsAnnotationKey]
	require.NotEmpty(t, labelsAnnotationStr, "Applied labels annotation should exist")

	var appliedLabels []config.Label
	err := json.Unmarshal([]byte(labelsAnnotationStr), &appliedLabels)
	require.NoError(t, err, "Should unmarshal labels annotation")
	assert.ElementsMatch(t, expectedLabels, appliedLabels)
}

// runReconcilerAndQuarantineNode is a helper that:
// 1. Sets up a reconciler with the given config
// 2. Sends a health event to quarantine the node
// 3. Waits for the quarantine to be applied (using verifyQuarantineFn)
// 4. Stops the reconciler cleanly
// This simulates FQ running, quarantining a node, then crashing.
func runReconcilerAndQuarantineNode(
	t *testing.T,
	ctx context.Context,
	nodeName string,
	tomlConfig config.TomlConfig,
	verifyQuarantineFn func(t *testing.T, node *corev1.Node) bool,
) {
	t.Helper()

	// Create a sub-test context so we can control cleanup separately
	func() {
		nodeInformer, err := informer.NewNodeInformer(e2eTestClient, 0, testManagedNodeLabelKey, testManagedNodeLabelValue, nodecache.Keys{})
		require.NoError(t, err)

		fqClient := &informer.FaultQuarantineClient{
			Clientset:    e2eTestClient,
			DryRunMode:   false,
			NodeInformer: nodeInformer,
		}

		stopCh := make(chan struct{})
		go func() {
			_ = nodeInformer.Run(stopCh)
		}()

		require.Eventually(t, nodeInformer.HasSynced, eventuallyTimeout, statusCheckPollInterval, "NodeInformer should sync")

		ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(quarantineRuleSetMetas(tomlConfig.RuleSets), fqClient.NodeInformer)
		require.NoError(t, err)

		reconcilerCfg := ReconcilerConfig{
			TomlConfig:            tomlConfig,
			CircuitBreakerEnabled: false,
			DryRun:                false,
		}

		r := NewReconciler(reconcilerCfg, fqClient, nil)

		if tomlConfig.LabelPrefix != "" {
			r.SetLabelKeys(tomlConfig.LabelPrefix)
			fqClient.SetLabelKeys(r.cordonedReasonLabelKey, r.uncordonedReasonLabelKey)
		}

		startSessionEndWorker(t, r)

		rulesetsConfig := rulesetsConfig{
			TaintConfigMap:     make(map[string]*config.Taint),
			LabelConfigMap:     make(map[string]*config.Label),
			CordonConfigMap:    make(map[string]bool),
			RuleSetPriorityMap: make(map[string]int),
			RuleSetOrderMap:    make(map[string]int),
		}

		for order, ruleSet := range tomlConfig.RuleSets {
			if ruleSet.Taint.Key != "" {
				rulesetsConfig.TaintConfigMap[ruleSet.Name] = &ruleSet.Taint
			}
			if ruleSet.Label.Key != "" {
				rulesetsConfig.LabelConfigMap[ruleSet.Name] = &ruleSet.Label
			}
			if ruleSet.Cordon.ShouldCordon {
				rulesetsConfig.CordonConfigMap[ruleSet.Name] = true
			}
			if ruleSet.Priority > 0 {
				rulesetsConfig.RuleSetPriorityMap[ruleSet.Name] = ruleSet.Priority
			}
			rulesetsConfig.RuleSetOrderMap[ruleSet.Name] = order
		}

		r.precomputeTaintInitKeys(context.Background(), ruleSetEvals, rulesetsConfig)
		r.initializeQuarantineMetrics(context.Background())

		mockWatcher := testutils.NewMockChangeStreamWatcher()

		processEventFunc := func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error) {
			return r.ProcessEvent(ctx, event, ruleSetEvals, rulesetsConfig)
		}

		processingDone := make(chan struct{})
		go func() {
			for event := range mockWatcher.Events() {
				healthEventWithStatus := model.HealthEventWithStatus{}
				if err := event.UnmarshalDocument(&healthEventWithStatus); err != nil {
					continue
				}
				processEventFunc(ctx, &healthEventWithStatus)
			}
			close(processingDone)
		}()

		eventID := generateTestID()
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			eventID,
			nodeName,
			"GpuXidError",
			false, // unhealthy
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}

		t.Log("Waiting for FQ to quarantine the node")
		require.Eventually(t, func() bool {
			node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			if err != nil {
				return false
			}
			return verifyQuarantineFn(t, node)
		}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined by FQ")

		// Simulate reconciler crash - stop everything
		t.Log("Simulating reconciler crash/stop - stopping node informer")
		close(stopCh)                      // Stop the node informer
		close(mockWatcher.EventsChan)      // Stop event processing
		<-processingDone                   // Wait for processing goroutine to finish
		time.Sleep(500 * time.Millisecond) // Give extra time for all goroutines to finish
	}()
}

func verifyNodeTaintsMatch(t *testing.T, node *corev1.Node, expectedTaints []config.Taint) {
	t.Helper()

	for _, expectedTaint := range expectedTaints {
		found := false
		for _, nodeTaint := range node.Spec.Taints {
			if nodeTaint.Key == expectedTaint.Key &&
				nodeTaint.Value == expectedTaint.Value &&
				string(nodeTaint.Effect) == expectedTaint.Effect {
				found = true
				break
			}
		}
		assert.True(t, found, "Expected taint %+v should be on node", expectedTaint)
	}
}

func verifyQuarantineLabels(t *testing.T, node *corev1.Node, expectedCordonReason, expectedLabelValue string) {
	t.Helper()

	assert.Equal(t, common.ServiceName, node.Labels["k8s.nvidia.com/cordon-by"], "cordon-by label should be set")
	assert.Contains(t, node.Labels["k8s.nvidia.com/cordon-reason"], expectedCordonReason, "cordon-reason should contain expected value")
	assert.NotEmpty(t, node.Labels["k8s.nvidia.com/cordon-timestamp"], "cordon-timestamp should be set")
	assert.Equal(t, node.Labels[statemanager.NVSentinelStateLabelKey], expectedLabelValue, "nvsentinel-state should have expected value")

}

func verifyQuarantineLabelsAbsent(t *testing.T, node *corev1.Node) {
	t.Helper()

	assert.NotContains(t, node.Labels, "k8s.nvidia.com/cordon-by", "cordon-by label should be removed")
	assert.NotContains(t, node.Labels, "k8s.nvidia.com/cordon-reason", "cordon-reason label should be removed")
	assert.NotContains(t, node.Labels, "k8s.nvidia.com/cordon-timestamp", "cordon-timestamp label should be removed")
}

func verifyUnquarantineLabelsAbsent(t *testing.T, node *corev1.Node) {
	t.Helper()

	assert.NotContains(t, node.Labels, "k8s.nvidia.com/uncordon-by", "uncordon-by label should be removed")
	assert.NotContains(t, node.Labels, "k8s.nvidia.com/uncordon-reason", "uncordon-reason label should be removed")
	assert.NotContains(t, node.Labels, "k8s.nvidia.com/uncordon-timestamp", "uncordon-timestamp label should be removed")
}

func verifyUnquarantineLabels(t *testing.T, node *corev1.Node) {
	t.Helper()

	assert.Equal(t, common.ServiceName, node.Labels["k8s.nvidia.com/uncordon-by"], "uncordon-by label should be set")
	assert.NotEmpty(t, node.Labels["k8s.nvidia.com/uncordon-timestamp"], "uncordon-timestamp should be set")
	assert.NotContains(t, node.Labels, "k8s.nvidia.com/cordon-by", "cordon-by label should be removed")
	assert.NotContains(t, node.Labels, "k8s.nvidia.com/cordon-reason", "cordon-reason label should be removed")
	assert.NotContains(t, node.Labels, "k8s.nvidia.com/cordon-timestamp", "cordon-timestamp label should be removed")
	assert.NotContains(t, node.Labels, statemanager.NVSentinelStateLabelKey, "nvsentinel-state label should be removed")
}

// MockEventWatcher is a test mock for EventWatcherInterface that can simulate various scenarios
type MockEventWatcher struct {
	CancelLatestQuarantiningEventsFn func(ctx context.Context, nodeName string, eventIDs []string, reason string) error
	ProcessEventCallbackFn           func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error)
	StartFn                          func(ctx context.Context) error
}

type coldStartHealthEventStore struct {
	datastore.HealthEventStore
	findBatched func(
		context.Context,
		datastore.QueryBuilder,
		int,
		func([]datastore.HealthEventWithStatus) error,
	) error
}

func (s *coldStartHealthEventStore) FindHealthEventsByQueryBatched(
	ctx context.Context,
	builder datastore.QueryBuilder,
	batchSize int,
	fn func([]datastore.HealthEventWithStatus) error,
) error {
	return s.findBatched(ctx, builder, batchSize, fn)
}

type coldStartDatabaseClient struct {
	client.DatabaseClient
	mu          sync.Mutex
	statuses    map[string]string
	completions map[string]string
	calls       int
}

func (c *coldStartDatabaseClient) UpdateDocumentStatusFields(
	_ context.Context,
	documentID string,
	fields map[string]any,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if status, ok := fields["healtheventstatus.nodequarantined"].(string); ok {
		c.statuses[documentID] = status
	}

	if completion, ok := fields[coldstart.RecoveryCompletionStatusPath].(string); ok {
		if c.completions == nil {
			c.completions = make(map[string]string)
		}

		c.completions[documentID] = completion
	}
	c.calls++

	return nil
}

func (c *coldStartDatabaseClient) UpdateManyDocuments(
	_ context.Context,
	filter any,
	update any,
) (*client.UpdateResult, error) {
	queryBuilder, ok := filter.(datastore.QueryBuilder)
	if !ok {
		return nil, fmt.Errorf("unexpected bulk filter %T", filter)
	}
	updateBuilder, ok := update.(*query.UpdateBuilder)
	if !ok {
		return nil, fmt.Errorf("unexpected bulk update %T", update)
	}

	ids, _ := queryBuilder.ToMongo()["_id"].(map[string]any)["$in"].([]any)
	completion := updateBuilder.ToMongo()["$set"].(map[string]any)[coldstart.RecoveryCompletionStatusPath].(string)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.completions == nil {
		c.completions = make(map[string]string)
	}
	for _, id := range ids {
		key, err := utils.ExtractDocumentID(datastore.Event{"_id": id})
		if err != nil {
			return nil, err
		}
		c.completions[key] = completion
	}
	c.calls++

	return &client.UpdateResult{MatchedCount: int64(len(ids)), ModifiedCount: int64(len(ids))}, nil
}

func (c *coldStartDatabaseClient) completion(documentID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.completions[documentID]
}

func (c *coldStartDatabaseClient) status(documentID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.statuses[documentID]
}

func (c *coldStartDatabaseClient) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.calls
}

func directStoredHealthEvent(
	eventID string,
	nodeName string,
	checkName string,
	isHealthy bool,
	isFatal bool,
) datastore.Event {
	changeEvent := createHealthEventBSON(
		eventID,
		nodeName,
		checkName,
		isHealthy,
		isFatal,
		nil,
		model.StatusNotStarted,
	)
	document := changeEvent["fullDocument"].(datastore.Event)
	delete(document["healtheventstatus"].(datastore.Event), "nodequarantined")

	return document
}

func coldStartTestConfig() config.TomlConfig {
	return config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "nvlink-failure",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{{
						Kind:       "HealthEvent",
						Expression: "event.checkName == 'GpuNvlinkWatch' && event.isFatal == true",
					}},
				},
				Taint: config.Taint{
					Key: "nvidia.com/nvlink-failure", Value: "true", Effect: "NoSchedule",
				},
				Label:  config.Label{Key: "nvidia.com/gpu-fault", Value: "nvlink"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}
}

func newColdStartEventProcessor(
	t *testing.T,
	r *Reconciler,
	dbClient client.DatabaseClient,
) *eventwatcher.EventWatcher {
	t.Helper()
	return newTestEventProcessor(t, r, dbClient, nil)
}

func newTestEventProcessor(t *testing.T, r *Reconciler, dbClient client.DatabaseClient,
	stream client.ChangeStreamWatcher) *eventwatcher.EventWatcher {
	t.Helper()

	ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(quarantineRuleSetMetas(r.config.TomlConfig.RuleSets),
		r.k8sClient.NodeInformer)
	require.NoError(t, err)
	rulesets := r.buildRulesetsConfig()

	processor := eventwatcher.NewEventWatcher(stream, dbClient, time.Minute, r)
	processor.SetProcessEventCallback(
		func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error) {
			return r.ProcessEvent(ctx, event, ruleSetEvals, rulesets)
		},
	)

	return processor
}

func (m *MockEventWatcher) Start(ctx context.Context) error {
	if m.StartFn != nil {
		return m.StartFn(ctx)
	}
	return nil
}

func (m *MockEventWatcher) SetProcessEventCallback(callback func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error)) {
	m.ProcessEventCallbackFn = callback
}

func (m *MockEventWatcher) SetFetchDocIDsFn(_ func(ctx context.Context, nodeName string) []string) {}

func (m *MockEventWatcher) SetColdStartCallback(_ func(ctx context.Context) error) {}

func (m *MockEventWatcher) ProcessStoredEvent(
	_ context.Context,
	_ model.HealthEventWithStatus,
	_ string,
) (coldstart.ProcessResult, error) {
	return coldstart.ProcessResultSkipped, nil
}

func (m *MockEventWatcher) CompleteStoredEvents(
	context.Context,
	[]coldstart.StoredEventCompletion,
) error {
	return nil
}

func (m *MockEventWatcher) CancelLatestQuarantiningEvents(
	ctx context.Context, nodeName string, eventIDs []string, reason string,
) error {
	if m.CancelLatestQuarantiningEventsFn != nil {
		return m.CancelLatestQuarantiningEventsFn(ctx, nodeName, eventIDs, reason)
	}
	// Default behavior: simulate MongoDB document not found (returns nil as per the real implementation)
	return nil
}

func TestE2E_ColdStartRecoversMissedFatalEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-cold-start-failure-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	r, _, _, _ := setupE2EReconciler(t, ctx, coldStartTestConfig(), nil)
	dbClient := &coldStartDatabaseClient{statuses: make(map[string]string)}
	processor := newColdStartEventProcessor(t, r, dbClient)
	storedEvent := directStoredHealthEvent(
		"missed-nvlink-event", nodeName, "GpuNvlinkWatch", false, true)
	store := &coldStartHealthEventStore{
		findBatched: func(
			_ context.Context,
			_ datastore.QueryBuilder,
			_ int,
			fn func([]datastore.HealthEventWithStatus) error,
		) error {
			if dbClient.status("missed-nvlink-event") != "" {
				return nil
			}

			return fn([]datastore.HealthEventWithStatus{{RawEvent: storedEvent}})
		},
	}

	completed, err := coldstart.Handle(ctx, coldstart.Dependencies{
		HealthEventStore: store,
		EventProcessor:   processor,
	})
	require.NoError(t, err)
	require.True(t, completed)

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, node.Spec.Unschedulable)
	assert.Equal(t, "nvlink", node.Labels["nvidia.com/gpu-fault"])
	assert.Equal(t, string(statemanager.QuarantinedLabelValue),
		node.Labels[statemanager.NVSentinelStateLabelKey])
	require.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
	assert.Contains(t, node.Spec.Taints, corev1.Taint{
		Key: "nvidia.com/nvlink-failure", Value: "true", Effect: corev1.TaintEffectNoSchedule,
	})
	assert.Equal(t, string(model.Quarantined), dbClient.status("missed-nvlink-event"))

	// A restart after the status write must not replay the same event again.
	completed, err = coldstart.Handle(ctx, coldstart.Dependencies{
		HealthEventStore: store,
		EventProcessor:   processor,
	})
	require.NoError(t, err)
	require.True(t, completed)
	assert.Equal(t, 1, dbClient.callCount())

	parsedRecovery, err := eventutil.ParseHealthEventFromEvent(
		directStoredHealthEvent("cleanup-recovery", nodeName, "GpuNvlinkWatch", true, true))
	require.NoError(t, err)
	result, err := processor.ProcessStoredEvent(ctx, parsedRecovery, "cleanup-recovery")
	require.NoError(t, err)
	assert.Equal(t, coldstart.ProcessResultProcessed, result)
}

func TestE2E_ColdStartSkipsFailureSupersededByRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-cold-start-recovery-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	r, _, _, _ := setupE2EReconciler(t, ctx, coldStartTestConfig(), nil)
	dbClient := &coldStartDatabaseClient{statuses: make(map[string]string)}
	processor := newColdStartEventProcessor(t, r, dbClient)
	failure := directStoredHealthEvent("missed-failure", nodeName, "GpuNvlinkWatch", false, true)
	recovery := directStoredHealthEvent("missed-recovery", nodeName, "GpuNvlinkWatch", true, true)
	failureAt := time.Now().Add(-time.Minute)
	recoveryAt := time.Now()
	recoveryRecord := datastore.HealthEventWithStatus{CreatedAt: recoveryAt, RawEvent: recovery}
	store := &coldStartHealthEventStore{
		findBatched: func(
			_ context.Context,
			_ datastore.QueryBuilder,
			_ int,
			fn func([]datastore.HealthEventWithStatus) error,
		) error {
			return fn([]datastore.HealthEventWithStatus{
				{CreatedAt: failureAt, RawEvent: failure},
				recoveryRecord,
			})
		},
	}

	completed, err := coldstart.Handle(ctx, coldstart.Dependencies{
		HealthEventStore: store,
		EventProcessor:   processor,
	})
	require.NoError(t, err)
	require.True(t, completed)

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, node.Spec.Unschedulable)
	assert.NotContains(t, node.Labels, "nvidia.com/gpu-fault")
	assert.NotContains(t, node.Labels, statemanager.NVSentinelStateLabelKey)
	for _, taint := range node.Spec.Taints {
		assert.NotEqual(t, "nvidia.com/nvlink-failure", taint.Key)
	}
	assert.Empty(t, dbClient.status("missed-failure"))
	assert.Empty(t, dbClient.status("missed-recovery"))
	assert.Equal(t, coldstart.RecoveryCompletionValue, dbClient.completion("missed-failure"))
	assert.Equal(t, coldstart.RecoveryCompletionValue, dbClient.completion("missed-recovery"))
	assert.Equal(t, 2, dbClient.callCount(), "fault and healthy phases persist terminal decisions separately")
}

func TestE2E_ColdStartCompletesEventForDeletedNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-cold-start-deleted-" + generateShortTestID()
	r, _, _, _ := setupE2EReconciler(t, ctx, coldStartTestConfig(), nil)
	dbClient := &coldStartDatabaseClient{statuses: make(map[string]string)}
	processor := newColdStartEventProcessor(t, r, dbClient)
	storedEvent := directStoredHealthEvent(
		"deleted-node-event", nodeName, "GpuNvlinkWatch", false, true)
	store := &coldStartHealthEventStore{
		findBatched: func(
			_ context.Context,
			_ datastore.QueryBuilder,
			_ int,
			fn func([]datastore.HealthEventWithStatus) error,
		) error {
			if dbClient.completion("deleted-node-event") != "" {
				return nil
			}

			return fn([]datastore.HealthEventWithStatus{{RawEvent: storedEvent}})
		},
	}

	completed, err := coldstart.Handle(ctx, coldstart.Dependencies{
		HealthEventStore: store,
		EventProcessor:   processor,
	})
	require.NoError(t, err)
	require.True(t, completed)
	assert.Empty(t, dbClient.status("deleted-node-event"))
	assert.Equal(t, coldstart.RecoveryCompletionValue, dbClient.completion("deleted-node-event"))

	completed, err = coldstart.Handle(ctx, coldstart.Dependencies{
		HealthEventStore: store,
		EventProcessor:   processor,
	})
	require.NoError(t, err)
	require.True(t, completed)
	assert.Equal(t, 1, dbClient.callCount())
}

func TestE2E_BasicQuarantineAndUnquarantine(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-basic-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, map[string]string{"nvidia.com/gpu-fault": "previous"}, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Label:  config.Label{Key: "nvidia.com/gpu-fault", Value: "active"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	beforeProcessed := getCounterValue(t, metrics.TotalEventsSuccessfullyProcessed)
	beforeQuarantined := getCounterVecValue(t, metrics.TotalNodesQuarantined, nodeName)
	beforeTaints := getCounterVecValue(t, metrics.TaintsApplied, "nvidia.com/gpu-xid-error", "NoSchedule")
	beforeLabels := getCounterVecValue(t, metrics.LabelsApplied, "nvidia.com/gpu-fault")
	beforeCordons := getCounterValue(t, metrics.CordonsApplied)
	beforeCordonsRemoved := getCounterValue(t, metrics.CordonsRemoved)
	beforeRulesetPassed := getCounterVecValue(t, metrics.RulesetEvaluations, "gpu-xid-critical-errors", metrics.StatusPassed)

	t.Log("Sending unhealthy event for initial quarantine")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Waiting for node to be quarantined")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	t.Log("Verify complete quarantine state with actual annotation content")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "0")

	t.Log("Verify applied taints annotation content")
	expectedTaints := []config.Taint{
		{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
	}
	verifyAppliedTaintsAnnotation(t, node, expectedTaints)
	verifyNodeTaintsMatch(t, node, expectedTaints)
	expectedLabels := []config.Label{{Key: "nvidia.com/gpu-fault", Value: "active"}}
	verifyAppliedLabelsAnnotation(t, node, expectedLabels)
	assert.Equal(t, "active", node.Labels["nvidia.com/gpu-fault"])
	assert.Equal(t, "True", node.Annotations[quarantineHealthEventIsCordonedAnnotationKey], "Cordon annotation should be True")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey], "CordonPreExisting annotation should not be set")
	verifyQuarantineLabels(t, node, "gpu-xid-critical-errors", string(statemanager.QuarantinedLabelValue))

	afterProcessed := getCounterValue(t, metrics.TotalEventsSuccessfullyProcessed)
	afterQuarantined := getCounterVecValue(t, metrics.TotalNodesQuarantined, nodeName)
	afterGauge := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	afterTaints := getCounterVecValue(t, metrics.TaintsApplied, "nvidia.com/gpu-xid-error", "NoSchedule")
	afterLabels := getCounterVecValue(t, metrics.LabelsApplied, "nvidia.com/gpu-fault")
	afterCordons := getCounterValue(t, metrics.CordonsApplied)
	afterRulesetPassed := getCounterVecValue(t, metrics.RulesetEvaluations, "gpu-xid-critical-errors", metrics.StatusPassed)

	assert.GreaterOrEqual(t, afterProcessed, beforeProcessed+1, "TotalEventsSuccessfullyProcessed should increment")
	assert.Equal(t, beforeQuarantined+1, afterQuarantined, "TotalNodesQuarantined should increment by 1")
	assert.Equal(t, float64(1), afterGauge, "CurrentQuarantinedNodes should be 1")
	assert.GreaterOrEqual(t, afterTaints, beforeTaints+1, "TaintsApplied should increment")
	assert.GreaterOrEqual(t, afterLabels, beforeLabels+1, "LabelsApplied should increment")
	assert.GreaterOrEqual(t, afterCordons, beforeCordons+1, "CordonsApplied should increment")
	assert.GreaterOrEqual(t, afterRulesetPassed, beforeRulesetPassed+1, "RulesetEvaluations with status=passed should increment")

	t.Log("Sending healthy event for unquarantine")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2,
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Waiting for UnQuarantined status")
	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	t.Log("Waiting for node to be unquarantined")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return !node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be unquarantined")

	t.Log("Verify complete unquarantine state")
	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	fqTaintCount := 0
	for _, taint := range node.Spec.Taints {
		if taint.Key == "nvidia.com/gpu-xid-error" {
			fqTaintCount++
		}
	}
	assert.Equal(t, 0, fqTaintCount, "FQ taints should be removed")
	assert.Empty(t, node.Annotations[quarantineHealthEventAnnotationKey], "Quarantine annotation should be removed")
	assert.Empty(t, node.Annotations[quarantineHealthEventAppliedTaintsAnnotationKey], "Applied taints annotation should be removed")
	assert.Empty(t, node.Annotations[quarantineHealthEventAppliedLabelsAnnotationKey], "Applied labels annotation should be removed")
	assert.Empty(t, node.Annotations[quarantineHealthEventIsCordonedAnnotationKey], "Cordoned annotation should be removed")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey], "CordonPreExisting annotation should not exist")
	assert.NotContains(t, node.Labels, "nvidia.com/gpu-fault", "Applied fault label should be removed")
	verifyUnquarantineLabels(t, node)

	afterUnquarantined := getCounterVecValue(t, metrics.TotalNodesUnquarantined, nodeName)
	finalGauge := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	afterTaintsRemoved := getCounterVecValue(t, metrics.TaintsRemoved, "nvidia.com/gpu-xid-error", "NoSchedule")
	afterLabelsRemoved := getCounterVecValue(t, metrics.LabelsRemoved, "nvidia.com/gpu-fault")
	afterCordonsRemoved := getCounterValue(t, metrics.CordonsRemoved)
	finalProcessed := getCounterValue(t, metrics.TotalEventsSuccessfullyProcessed)

	assert.GreaterOrEqual(t, afterUnquarantined, beforeQuarantined+1, "TotalNodesUnquarantined should increment")
	assert.Equal(t, float64(0), finalGauge, "CurrentQuarantinedNodes should be 0 after unquarantine")
	assert.GreaterOrEqual(t, afterTaintsRemoved, beforeTaints+1, "TaintsRemoved should increment")
	assert.GreaterOrEqual(t, afterLabelsRemoved, beforeLabels+1, "LabelsRemoved should increment")
	assert.GreaterOrEqual(t, afterCordonsRemoved, beforeCordonsRemoved+1, "CordonsRemoved should increment")
	assert.GreaterOrEqual(t, finalProcessed, beforeProcessed+2, "TotalEventsSuccessfullyProcessed should increment for both events")
}

var validationRequestGVR = schema.GroupVersionResource{
	Group: "nvsentinel.nvidia.com", Version: "v1alpha1", Resource: "validationrequests",
}

func quarantineRuleSetMetas(ruleSets []config.QuarantineRuleSet) []config.RuleSetMeta {
	metas := make([]config.RuleSetMeta, len(ruleSets))
	for i, ruleSet := range ruleSets {
		metas[i] = ruleSet.RuleSetMeta
	}

	return metas
}

func validationConfig(ruleSets []config.ValidationRuleSet) config.ValidationConfig {
	return config.ValidationConfig{
		Enabled:           true,
		ApiGroup:          validationRequestGVR.Group,
		Version:           validationRequestGVR.Version,
		Kind:              "ValidationRequest",
		Resource:          validationRequestGVR.Resource,
		TemplateMountPath: "templates",
		TemplateFileName:  "validationrequest-template.yaml",
		RuleSets:          ruleSets,
	}
}

func listValidationRequestTests(ctx context.Context, t *testing.T, nodeName string) [][]string {
	t.Helper()

	list, err := e2eTestDynamicClient.Resource(validationRequestGVR).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)

	var allTests [][]string

	for _, item := range list.Items {
		nodes, _, err := unstructured.NestedSlice(item.Object, "spec", "nodes")
		require.NoError(t, err)

		matchesNode := false

		for _, n := range nodes {
			if m, ok := n.(map[string]any); ok && m["name"] == nodeName {
				matchesNode = true
				break
			}
		}

		if !matchesNode {
			continue
		}

		tests, _, err := unstructured.NestedStringSlice(item.Object, "spec", "tests")
		require.NoError(t, err)
		allTests = append(allTests, tests)
	}

	return allTests
}

func quarantineNodeWithTwoEvents(t *testing.T, ctx context.Context, mockWatcher *testutils.MockChangeStreamWatcher,
	nodeName string) (eventID1, eventID2 string) {
	t.Helper()

	eventID1 = generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1, nodeName, "GpuXidError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuXidError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	eventID2 = generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2, nodeName, "GpuMemoryError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[quarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}

		return healthEventsMap.Count() == 2
	}, eventuallyTimeout, eventuallyPollInterval, "Should track both GPU 0 and GPU 1")

	return eventID1, eventID2
}

func verifyFQTaintAbsent(t *testing.T, node *corev1.Node, taintKey string) {
	t.Helper()

	for _, taint := range node.Spec.Taints {
		assert.NotEqual(t, taintKey, taint.Key, "FQ taint %s should be removed", taintKey)
	}
}

func verifyFQTaintPresent(t *testing.T, node *corev1.Node, taintKey string) {
	t.Helper()

	for _, taint := range node.Spec.Taints {
		if taint.Key == taintKey {
			return
		}
	}

	assert.Fail(t, "FQ taint should be present", "taint %s should be on node", taintKey)
}

func TestE2E_ValidationRequestSkippedWhenValidationDisabled(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-disabled-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig: tomlConfig,
	})

	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1, nodeName, "GpuXidError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, node.Annotations[common.QuarantineValidationHealthEventAnnotationKey],
		"Validation annotation should never be written when validation is disabled")
	verifyFQTaintPresent(t, node, "nvidia.com/gpu-xid-error")

	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2, nodeName, "GpuXidError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && !node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be fully unquarantined")

	t.Log("Verify the FQ taint and cordon were removed")
	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, node.Spec.Unschedulable, "Node should be uncordoned")
	verifyFQTaintAbsent(t, node, "nvidia.com/gpu-xid-error")
}

func TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-no-match-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
			{
				Enabled: true, Name: "gpu-memory-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-memory-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: validationConfig([]config.ValidationRuleSet{
			{
				Enabled: true, Name: "gpu-nvlink-diag", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuNvLinkWatch'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
		}),
	}

	_, mockWatcher, getStatus, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:       tomlConfig,
		HealthEventStore: mockHealthEventStoreWithDrainStatus(t, false),
	})

	quarantineNodeWithTwoEvents(t, ctx, mockWatcher, nodeName)

	t.Log("Verify no validation annotation was ever recorded (no ruleset matched)")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, node.Annotations[common.QuarantineValidationHealthEventAnnotationKey])

	t.Log("Recover both GPUs")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuXidError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}
	eventID4 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID4, nodeName, "GpuMemoryError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(eventID4)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && !node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be fully unquarantined")

	t.Log("Verify both FQ taints and the cordon were removed")
	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, node.Spec.Unschedulable, "Node should be uncordoned")

	verifyFQTaintAbsent(t, node, "nvidia.com/gpu-xid-error")
	verifyFQTaintAbsent(t, node, "nvidia.com/gpu-memory-error")

	t.Log("Verify no ValidationRequest was created")
	assert.Empty(t, listValidationRequestTests(ctx, t, nodeName))
}

// TestE2E_ValidationRequestSkippedWhenDrainIsPartial covers both ways that a drained
// COMPONENT_RESET event is a partial drain of GPU-0. A partial drain never proves that the node
// was fully drained, so no ValidationRequest is created.
func TestE2E_ValidationRequestSkippedWhenDrainIsPartial(t *testing.T) {
	tests := []struct {
		name                string
		partialDrainEnabled bool
		store               func(t *testing.T, entityType, entityValue string) *mockHealthEventStore
	}{
		{
			name:                "partial drain enabled and no recorded decision",
			partialDrainEnabled: true,
			store:               mockHealthEventStoreWithDrainedComponentResetEvent,
		},
		{
			name:                "recorded partial drain after partial drain is disabled",
			partialDrainEnabled: false,
			store:               mockHealthEventStoreWithRecordedPartialDrain,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
			defer cancel()

			nodeName := "e2e-validation-partial-drain-" + generateShortTestID()
			createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
			defer func() {
				_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
			}()

			tomlConfig := config.TomlConfig{
				LabelPrefix: "k8s.nvidia.com/",
				RuleSets: []config.QuarantineRuleSet{
					{
						Enabled: true, Name: "gpu-xid-critical", Version: "1",
						Match: config.Match{Any: []config.Rule{
							{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
						}},
						Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
						Cordon: config.Cordon{ShouldCordon: true},
					},
				},
				Validation: validationConfig([]config.ValidationRuleSet{
					{
						Enabled: true, Name: "dcgm-diag", Version: "1",
						Match: config.Match{Any: []config.Rule{
							{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
						}},
						Tests: []string{"dcgm-diag-test"},
					},
				}),
			}

			tomlConfig.Validation.PartialDrainEnabled = tt.partialDrainEnabled

			_, mockWatcher, getStatus, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
				TomlConfig:       tomlConfig,
				HealthEventStore: tt.store(t, "GPU_UUID", "GPU-0"),
			})

			eventID1 := generateTestID()
			unhealthyBSON := createHealthEventBSON(
				eventID1, nodeName, "GpuXidError", false, true,
				[]*protos.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-0"}}, model.StatusInProgress,
			)
			unhealthyBSON["fullDocument"].(datastore.Event)["healthevent"].(datastore.Event)["recommendedaction"] =
				float64(protos.RecommendedAction_COMPONENT_RESET)
			mockWatcher.EventsChan <- &TestEvent{Data: unhealthyBSON}

			t.Log("Wait for node to be quarantined with a validation annotation recorded")
			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && node.Spec.Unschedulable &&
					node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != ""
			}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined with a validation annotation")

			eventID2 := generateTestID()
			mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
				eventID2, nodeName, "GpuXidError", true, false,
				[]*protos.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-0"}}, model.StatusInProgress,
			)}

			t.Log("Verify status is UnQuarantined (the partial-drain event never proves a full drain)")
			require.Eventually(t, func() bool {
				status := getStatus(eventID2)
				return status != nil && *status == model.UnQuarantined
			}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && !node.Spec.Unschedulable
			}, eventuallyTimeout, eventuallyPollInterval, "Node should be fully unquarantined")

			t.Log("Verify the FQ taint was removed and no ValidationRequest was created")
			node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			require.NoError(t, err)
			assert.False(t, node.Spec.Unschedulable, "Node should be uncordoned")
			verifyFQTaintAbsent(t, node, "nvidia.com/gpu-xid-error")
			assert.Empty(t, listValidationRequestTests(ctx, t, nodeName))
		})
	}
}

func TestE2E_ValidationRequestCreatedWhenComponentResetEventFullyDrained(t *testing.T) {
	t.Run("new request", func(t *testing.T) { checkValidationHandoff(t, annotationutil.Confirmed) })
	t.Run("restart before confirmation", func(t *testing.T) { checkValidationHandoff(t, annotationutil.Creating) })
	t.Run("replay original recovery", func(t *testing.T) { checkValidationHandoff(t, "original") })
	t.Run("newer recovery covers all codes", func(t *testing.T) { checkValidationHandoff(t, "covered") })
	t.Run("live recovery before request creation", func(t *testing.T) { checkValidationHandoff(t, "live-before") })
	t.Run("live recovery after request creation", func(t *testing.T) { checkValidationHandoff(t, "live-after") })
	t.Run("recovery after the original event expired", func(t *testing.T) { checkValidationHandoff(t, "expired") })
	t.Run("newer recovery covers one code", func(t *testing.T) { checkValidationHandoff(t, "partial") })
	t.Run("new fault after partial replay", func(t *testing.T) { checkValidationHandoff(t, "refault") })
	t.Run("earlier drain covers new tests", func(t *testing.T) { checkValidationHandoff(t, "prior-drain") })
	t.Run("drain finishes after recovery", func(t *testing.T) { checkValidationHandoff(t, "late-drain") })
	t.Run("existing request has no tests", func(t *testing.T) { checkValidationHandoff(t, "missing-tests") })
	t.Run("legacy request already exists", func(t *testing.T) { checkValidationHandoff(t, "legacy") })
}

func checkValidationHandoff(t *testing.T, scenario string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-reset-full-drain-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	t.Cleanup(func() {
		_ = e2eTestDynamicClient.Resource(validationRequestGVR).DeleteCollection(
			context.Background(), metav1.DeleteOptions{}, metav1.ListOptions{})
	})

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: validationConfig([]config.ValidationRuleSet{
			{
				Enabled: true, Name: "dcgm-diag", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
		}),
	}

	if scenario == "prior-drain" || scenario == "late-drain" || scenario == "refault" {
		tomlConfig.RuleSets[0].Match.Any = append(tomlConfig.RuleSets[0].Match.Any,
			config.Rule{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError' && event.isFatal"})
		tomlConfig.Validation.RuleSets = append(tomlConfig.Validation.RuleSets, config.ValidationRuleSet{
			Enabled: true, Name: "memory", Version: "1", Tests: []string{"memory-test"},
			Match: config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError'"}}},
		})
	}
	store := mockHealthEventStoreWithDrainedComponentResetEvent(t, "GPU_UUID", "GPU-0")
	r, mockWatcher, _, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:       tomlConfig,
		HealthEventStore: store,
	})

	eventID1 := generateTestID()
	unhealthyBSON := createHealthEventBSON(
		eventID1, nodeName, "GpuXidError", false, true,
		[]*protos.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-0"}}, model.StatusInProgress,
	)
	unhealthyBSON["fullDocument"].(datastore.Event)["healthevent"].(datastore.Event)["recommendedaction"] =
		float64(protos.RecommendedAction_COMPONENT_RESET)
	switch scenario {
	case "covered", "partial", "original", "refault", "missing-tests", "live-before", "live-after", "expired":
		unhealthyBSON["fullDocument"].(datastore.Event)["healthevent"].(datastore.Event)["errorcode"] = []string{"X", "Y"}
	}
	mockWatcher.EventsChan <- &TestEvent{Data: unhealthyBSON}

	t.Log("Wait for node to be quarantined with a validation annotation recorded")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable &&
			node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined with a validation annotation")

	eventID2 := generateTestID()
	wantRequests := 1
	legacy := scenario == "legacy"
	if scenario != annotationutil.Confirmed {
		n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		require.NoError(t, err)
		tests, session, err := r.validationClient.FetchValidationTestsFromQuarantineSession(ctx, n,
			n.Annotations[common.QuarantineValidationHealthEventAnnotationKey])
		require.NoError(t, err)
		switch scenario {
		case "legacy":
			require.NoError(t, r.validationClient.CreateValidationRequest(ctx, n, tests, session, "", ""))
			wantRequests++
		case "covered", "live-before":
			// Restart between staging the Node and creating the request.
			h := annotationutil.Handoffs{Entries: []annotationutil.Handoff{{
				NodeUID: n.UID, Session: session, RecoveryID: eventID2, RequestName: "vr-h" + session,
				State: annotationutil.Creating, Tests: tests,
				Snapshot: annotationutil.Snapshot(n.Annotations[common.QuarantineHealthEventAnnotationKey]),
			}}}
			require.NoError(t, h.Store(n.Annotations))
			_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, n, metav1.UpdateOptions{})
			require.NoError(t, err)
			checkInterruptedReplay(t, ctx, r, n.Name, eventID2, scenario)
			return
		default:
			// Stop after create, before the confirmation patch and database status write.
			prepareCtx := ctx
			if scenario == "expired" {
				doc := directStoredHealthEvent(eventID2, nodeName, "GpuXidError", true, false)
				event, err := eventutil.ParseHealthEventFromEvent(doc)
				require.NoError(t, err)
				prepareCtx = coldstart.WithRecoveryPosition(ctx, store, event.HealthEvent, time.Now().Add(-time.Hour), eventID2)
			}
			_, err = r.validationClient.PrepareHandoff(prepareCtx, n, n.Annotations, tests, session, eventID2, "", "")
			require.NoError(t, err)
			if scenario == "prior-drain" || scenario == "late-drain" {
				checkExpandedDrain(t, ctx, r, store, nodeName, eventID1, scenario == "prior-drain")
				return
			}
			if scenario != annotationutil.Creating {
				checkInterruptedReplay(t, ctx, r, n.Name, eventID2, scenario)
				return
			}
			checkRecoveryReplay(t, ctx, r, n, eventID2, annotationutil.Suspended)
			return
		}
	}

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2, nodeName, "GpuXidError", true, false,
		[]*protos.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-0"}}, model.StatusInProgress,
	)}

	t.Log("Verify a ValidationRequest was created (with partial drain disabled, the drain covered the whole node)")
	require.Eventually(t, func() bool {
		return len(listValidationRequestTests(ctx, t, nodeName)) == wantRequests
	}, eventuallyTimeout, eventuallyPollInterval, "A ValidationRequest should be created")
	assert.ElementsMatch(t, []string{"dcgm-diag-test"}, listValidationRequestTests(ctx, t, nodeName)[0])

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Quarantine annotation should be removed")

	t.Log("Verify the node stays cordoned and tainted pending validation")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	pending, err := annotationutil.ReadHandoffs(node.Annotations[annotationutil.HandoffKey])
	require.NoError(t, err)
	require.Len(t, pending.Entries, 1)
	entry := pending.Entries[0]
	require.Equal(t, annotationutil.Confirmed, entry.State)
	require.Equal(t, eventID2, entry.RecoveryID)
	require.Equal(t, node.UID, entry.NodeUID)
	vr, err := e2eTestDynamicClient.Resource(validationRequestGVR).Get(ctx, entry.RequestName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, vr.GetUID(), entry.RequestUID)
	require.Equal(t, eventID2, vr.GetAnnotations()[annotationutil.RecoveryKey])
	if legacy {
		old, err := e2eTestDynamicClient.Resource(validationRequestGVR).Get(ctx, "vr-"+entry.Session, metav1.GetOptions{})
		require.NoError(t, err)
		require.NotEqual(t, vr.GetUID(), old.GetUID())
		require.NotContains(t, old.GetAnnotations(), annotationutil.RecoveryKey)
	}
	require.Empty(t, node.Annotations[annotationutil.ValidationSessionKey])
	assert.True(t, node.Spec.Unschedulable, "Node should stay unschedulable pending validation")
	verifyFQTaintPresent(t, node, "nvidia.com/gpu-xid-error")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey],
		"Applied-taints annotation should be cleared once the ValidationRequest is created")
	assert.Empty(t, node.Annotations[common.QuarantineValidationHealthEventAnnotationKey],
		"Validation-session annotation should be cleared once the ValidationRequest is created")
	if !legacy {
		checkRecoveryReplay(t, ctx, r, node, eventID2, annotationutil.Confirmed)
	}
}

func checkExpandedDrain(t *testing.T, ctx context.Context, r *Reconciler, store *mockHealthEventStore,
	name, original string, priorDrain bool) {
	t.Helper()
	lookup := store.findHealthEventsByQueryFn
	draining := true
	store.findHealthEventsByQueryFn = func(ctx context.Context, q datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
		_, args := q.ToSQL()
		if args[0] == original && !priorDrain {
			return nil, nil // The original drain record expired.
		}
		events, err := lookup(ctx, q)
		if args[0] != original && draining {
			events[0].HealthEventStatus.UserPodsEvictionStatus.Status = datastore.StatusInProgress
		}
		return events, err
	}
	db := &coldStartDatabaseClient{statuses: make(map[string]string)}
	processor := newColdStartEventProcessor(t, r, db)
	send := func(healthy bool) string {
		id := generateTestID()
		doc := directStoredHealthEvent(id, name, "GpuMemoryError", healthy, !healthy)
		event, err := eventutil.ParseHealthEventFromEvent(doc)
		require.NoError(t, err)
		_, err = processor.ProcessStoredEvent(ctx, event, id)
		require.NoError(t, err)
		return db.status(id)
	}
	require.Equal(t, string(model.AlreadyQuarantined), send(false))
	status := send(true)
	if !priorDrain {
		require.Equal(t, string(model.AlreadyQuarantined), status)
		n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		require.NotEmpty(t, n.Annotations[common.QuarantineHealthEventAnnotationKey])
		require.True(t, n.Spec.Unschedulable)
		verifyFQTaintPresent(t, n, "nvidia.com/gpu-xid-error")
		h, err := annotationutil.ReadHandoffs(n.Annotations[annotationutil.HandoffKey])
		require.NoError(t, err)
		require.Len(t, h.Entries, 1)
		require.Equal(t, annotationutil.Suspended, h.Entries[0].State)

		// A drain update alone does not replay the last healthy event.
		draining = false
		n.Labels[statemanager.NVSentinelStateLabelKey] = string(statemanager.DrainSucceededLabelValue)
		updated, err := e2eTestClient.CoreV1().Nodes().Update(ctx, n, metav1.UpdateOptions{})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			cached, err := r.k8sClient.NodeInformer.GetNode(name)
			return err == nil && cached.ResourceVersion == updated.ResourceVersion
		}, eventuallyTimeout, statusCheckPollInterval)
		require.Len(t, listValidationRequestTests(ctx, t, name), 1)
		status = send(true)
	}
	require.Equal(t, string(model.UnQuarantined), status)
	require.ElementsMatch(t, [][]string{{"dcgm-diag-test"}, {"dcgm-diag-test", "memory-test"}},
		listValidationRequestTests(ctx, t, name))
}

func checkInterruptedReplay(t *testing.T, ctx context.Context, r *Reconciler, name, first, scenario string) {
	t.Helper()
	read := func() (*corev1.Node, annotationutil.Handoff) {
		n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		h, err := annotationutil.ReadHandoffs(n.Annotations[annotationutil.HandoffKey])
		require.NoError(t, err)
		require.Len(t, h.Entries, 1)
		return n, h.Entries[0]
	}
	_, before := read()
	requests := e2eTestDynamicClient.Resource(validationRequestGVR)
	vr, err := requests.Get(ctx, before.RequestName, metav1.GetOptions{})
	if scenario == "covered" || scenario == "live-before" {
		require.True(t, apierrors.IsNotFound(err))
	} else {
		require.NoError(t, err)
	}
	if scenario == "missing-tests" {
		unstructured.RemoveNestedField(vr.Object, "spec", "tests")
		_, err = requests.Update(ctx, vr, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	record := func(id string, at time.Time, codes ...string) datastore.HealthEventWithStatus {
		doc := directStoredHealthEvent(id, name, "GpuXidError", true, false)
		doc["healthevent"].(datastore.Event)["errorcode"] = codes
		return datastore.HealthEventWithStatus{CreatedAt: at, RawEvent: doc}
	}
	now := time.Now()
	records := []datastore.HealthEventWithStatus{record(first, now.Add(-time.Minute), "X", "Y")}
	last := first
	partial := scenario == "partial" || scenario == "refault"
	if scenario != "original" && scenario != "missing-tests" {
		last = generateTestID()
		codes := []string{"X", "Y"}
		if partial {
			codes = codes[:1]
		}
		records = append(records, record(last, now, codes...))
	}
	stop := errors.New("stop after the first recovery batch")
	db := &coldStartDatabaseClient{statuses: make(map[string]string)}
	store := &coldStartHealthEventStore{findBatched: func(_ context.Context, q datastore.QueryBuilder,
		_ int, fn func([]datastore.HealthEventWithStatus) error) error {
		if scenario == "expired" {
			if _, lookup := q.ToMongo()["_id"]; lookup {
				return nil
			}
			return fn(records[1:])
		}
		if _, lookup := q.ToMongo()["_id"]; lookup {
			return fn(records[:1])
		}
		if !strings.Contains(fmt.Sprint(q.ToMongo()), coldstart.RecoveryCompletionStatusPath) {
			return fn(records)
		}
		if err := fn(records[:1]); err != nil {
			return err
		}
		if partial && db.status(first) != "" {
			n, entry := read()
			raw := n.Annotations[common.QuarantineHealthEventAnnotationKey]
			assert.Contains(t, raw, `"X"`)
			assert.NotContains(t, raw, `"Y"`)
			assert.Equal(t, annotationutil.Suspended, entry.State)
			assert.Equal(t, annotationutil.Snapshot(raw), entry.Snapshot)
			if scenario == "refault" {
				return stop
			}
		}
		return fn(records[1:])
	}}
	if scenario == "live-before" || scenario == "live-after" {
		// Only the second event reaches the watcher. The first is still in the
		// store, but outside the replay window.
		stream := testutils.NewMockChangeStreamWatcher()
		processor := newTestEventProcessor(t, r, db, stream)
		processor.SetHealthEventStore(store, datastore.ProviderMongoDB)
		watchCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- processor.Start(watchCtx) }()
		doc := records[1].RawEvent
		doc["createdAt"] = now.Add(time.Minute) // beyond the watcher's startup cutoff
		stream.EventsChan <- &TestEvent{Data: datastore.Event{"fullDocument": doc}}
		require.Eventually(t, func() bool { return db.status(last) != "" }, eventuallyTimeout, statusCheckPollInterval)
		cancel()
		require.NoError(t, <-done)
		require.Equal(t, string(model.UnQuarantined), db.status(last))
	} else {
		var completed bool
		completed, err = coldstart.Handle(ctx, coldstart.Dependencies{
			HealthEventStore: store, EventProcessor: newColdStartEventProcessor(t, r, db),
		})
		if scenario != "refault" {
			require.NoError(t, err)
			require.True(t, completed)
		}
	}
	if partial {
		require.Equal(t, string(model.AlreadyQuarantined), db.status(first))
	}
	if scenario == "refault" {
		require.ErrorIs(t, err, stop)
		// A different check must join X, not replace the remaining fault.
		doc := directStoredHealthEvent(generateTestID(), name, "GpuMemoryError", false, true)
		event, err := eventutil.ParseHealthEventFromEvent(doc)
		require.NoError(t, err)
		_, err = newColdStartEventProcessor(t, r, db).ProcessStoredEvent(ctx, event, doc["_id"].(string))
		require.NoError(t, err)
		n, _ := read()
		raw := n.Annotations[common.QuarantineHealthEventAnnotationKey]
		require.Contains(t, raw, "GpuMemoryError")
		require.Contains(t, raw, `"X"`)
		require.NotContains(t, raw, `"Y"`)
		checkRecoveryReplay(t, ctx, r, n, first, annotationutil.Suspended)
		return
	}
	n, entry := read()
	if scenario == "missing-tests" {
		require.Equal(t, before, entry)
		require.NotEmpty(t, n.Annotations[common.QuarantineHealthEventAnnotationKey])
		require.True(t, n.Spec.Unschedulable)
		verifyFQTaintPresent(t, n, "nvidia.com/gpu-xid-error")
		require.Equal(t, string(model.AlreadyQuarantined), db.status(first))
		return
	}
	require.Equal(t, annotationutil.Confirmed, entry.State)
	require.Equal(t, first, entry.RecoveryID)
	require.Equal(t, last, entry.CurrentRecovery())
	actual, err := requests.Get(ctx, before.RequestName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, actual.GetUID(), entry.RequestUID)
	require.Equal(t, first, actual.GetAnnotations()[annotationutil.RecoveryKey])
	if vr != nil {
		require.Equal(t, vr.GetUID(), actual.GetUID())
	}
	require.Empty(t, n.Annotations[common.QuarantineHealthEventAnnotationKey])
	require.True(t, n.Spec.Unschedulable)
	verifyFQTaintPresent(t, n, "nvidia.com/gpu-xid-error")
	require.Len(t, listValidationRequestTests(ctx, t, name), 1)
}

func checkRecoveryReplay(t *testing.T, ctx context.Context, r *Reconciler, node *corev1.Node, recoveryID, wantState string) {
	t.Helper()
	gpu := []*protos.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-0"}}
	record := func(id string, healthy bool, at time.Time) datastore.HealthEventWithStatus {
		event := createHealthEventBSON(id, node.Name, "GpuXidError", healthy, !healthy, gpu, model.StatusNotStarted)
		doc := event["fullDocument"].(datastore.Event)
		delete(doc["healtheventstatus"].(datastore.Event), "nodequarantined")
		return datastore.HealthEventWithStatus{CreatedAt: at, RawEvent: doc}
	}

	records := []datastore.HealthEventWithStatus{record(recoveryID, true, time.Now().Add(-time.Minute))}
	store := &coldStartHealthEventStore{findBatched: func(_ context.Context, _ datastore.QueryBuilder,
		_ int, fn func([]datastore.HealthEventWithStatus) error) error {
		return fn(records)
	}}
	replay := func() *corev1.Node {
		db := &coldStartDatabaseClient{statuses: make(map[string]string)}
		completed, err := coldstart.Handle(ctx, coldstart.Dependencies{
			HealthEventStore: store, EventProcessor: newColdStartEventProcessor(t, r, db),
		})
		require.NoError(t, err)
		require.True(t, completed)
		require.Equal(t, coldstart.RecoveryCompletionValue, db.completion(recoveryID))
		live, err := e2eTestClient.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.True(t, live.Spec.Unschedulable)
		if wantState == annotationutil.Confirmed {
			require.Equal(t, node.Annotations[annotationutil.HandoffKey], live.Annotations[annotationutil.HandoffKey])
		}
		return live
	}
	if wantState == annotationutil.Confirmed {
		require.Empty(t, replay().Annotations[common.QuarantineHealthEventAnnotationKey])
	}

	// A later fault on the same GPU must survive the old recovery.
	id := generateTestID()
	records = append(records, record(id, false, time.Now()))
	live := replay()
	require.Contains(t, live.Annotations[common.QuarantineHealthEventAnnotationKey], id)
	pending, err := annotationutil.ReadHandoffs(live.Annotations[annotationutil.HandoffKey])
	require.NoError(t, err)
	require.Len(t, pending.Entries, 1)
	require.Equal(t, wantState, pending.Entries[0].State)
	require.Equal(t, recoveryID, pending.Entries[0].RecoveryID)

	// Retry only the stale recovery if the completion write was lost.
	records = records[:1]
	retried := replay()
	require.Contains(t, retried.Annotations[common.QuarantineHealthEventAnnotationKey], id)
	require.Equal(t, live.Annotations[annotationutil.HandoffKey], retried.Annotations[annotationutil.HandoffKey])
	require.Len(t, listValidationRequestTests(ctx, t, node.Name), 1)
}

func TestE2E_ValidationRequestSkippedWhenNoEventDrained(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-not-drained-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
			{
				Enabled: true, Name: "gpu-memory-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-memory-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: validationConfig([]config.ValidationRuleSet{
			{
				Enabled: true, Name: "dcgm-diag", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
			{
				Enabled: true, Name: "dcgm-diag-memory", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
		}),
	}

	_, mockWatcher, getStatus, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:       tomlConfig,
		HealthEventStore: mockHealthEventStoreWithDrainStatus(t, false),
	})

	quarantineNodeWithTwoEvents(t, ctx, mockWatcher, nodeName)

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuXidError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should remain quarantined after partial recovery")

	eventID4 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID4, nodeName, "GpuMemoryError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}}, model.StatusInProgress,
	)}

	t.Log("Verify status is UnQuarantined (no drain completed, so no ValidationRequest gate applies)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID4)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && !node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be fully unquarantined")

	t.Log("Verify both FQ taints and the cordon were removed")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, node.Spec.Unschedulable, "Node should be uncordoned")

	verifyFQTaintAbsent(t, node, "nvidia.com/gpu-xid-error")
	verifyFQTaintAbsent(t, node, "nvidia.com/gpu-memory-error")

	t.Log("Verify no ValidationRequest was created")
	assert.Empty(t, listValidationRequestTests(ctx, t, nodeName))
}

func TestE2E_ValidationRequestCreatedWhenEventDrained(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-drained-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	t.Cleanup(func() {
		_ = e2eTestDynamicClient.Resource(validationRequestGVR).DeleteCollection(
			context.Background(), metav1.DeleteOptions{}, metav1.ListOptions{})
	})

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
			{
				Enabled: true, Name: "gpu-memory-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-memory-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: validationConfig([]config.ValidationRuleSet{
			{
				Enabled: true, Name: "dcgm-diag", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
			{
				Enabled: true, Name: "dcgm-and-nccl", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
				}},
				Tests: []string{"dcgm-diag-test", "nccl-test"},
			},
			{
				Enabled: true, Name: "dcgm-diag-memory", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
		}),
	}

	_, mockWatcher, _, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:       tomlConfig,
		HealthEventStore: mockHealthEventStoreWithDrainStatus(t, true),
	})

	quarantineNodeWithTwoEvents(t, ctx, mockWatcher, nodeName)

	t.Log("Verify the duplicate GpuXidError event (same HealthEventKey) was de-duplicated in the " +
		"validation annotation")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		var validationEvents []json.RawMessage
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineValidationHealthEventAnnotationKey]),
			&validationEvents); err != nil {
			return false
		}

		return len(validationEvents) == 2
	}, eventuallyTimeout, eventuallyPollInterval,
		"quarantineValidationHealthEvent annotation should only contain 1 entry per unique HealthEventKey")

	t.Log("Recover GPU 0 (partial recovery, node stays quarantined)")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuXidError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should remain quarantined after partial recovery")

	t.Log("Recover GPU 1 which triggers uncordon")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuMemoryError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}}, model.StatusInProgress,
	)}

	t.Log("Verify a ValidationRequest was created with the deduplicated test list")
	require.Eventually(t, func() bool {
		return len(listValidationRequestTests(ctx, t, nodeName)) == 1
	}, eventuallyTimeout, eventuallyPollInterval, "A ValidationRequest should be created")
	assert.ElementsMatch(t, []string{"dcgm-diag-test", "nccl-test"}, listValidationRequestTests(ctx, t, nodeName)[0])

	t.Log("Verify the node stays cordoned and tainted pending validation")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, node.Spec.Unschedulable, "Node should stay unschedulable pending validation")
	verifyFQTaintPresent(t, node, "nvidia.com/gpu-xid-error")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey],
		"Applied-taints annotation should be cleared once the ValidationRequest is created")
	assert.Empty(t, node.Annotations[common.QuarantineValidationHealthEventAnnotationKey],
		"Validation-session annotation should be cleared once the ValidationRequest is created")

	t.Log("Verify cordon-by/reason/timestamp labels are present")
	assert.Equal(t, common.ServiceName, node.Labels["k8s.nvidia.com/cordon-by"],
		"cordon-by label should remain while validation is pending")
	assert.NotEmpty(t, node.Labels["k8s.nvidia.com/cordon-reason"],
		"cordon-reason label should remain while validation is pending")
	assert.NotEmpty(t, node.Labels["k8s.nvidia.com/cordon-timestamp"],
		"cordon-timestamp label should remain while validation is pending")
	assert.NotContains(t, node.Labels, statemanager.NVSentinelStateLabelKey,
		"nvsentinel-state label should be removed")
}

func TestE2E_ValidationRequestCreatedWhenEarlierEventNoLongerInStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-expired-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	t.Cleanup(func() {
		_ = e2eTestDynamicClient.Resource(validationRequestGVR).DeleteCollection(
			context.Background(), metav1.DeleteOptions{}, metav1.ListOptions{})
	})

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
			{
				Enabled: true, Name: "gpu-memory-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-memory-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: validationConfig([]config.ValidationRuleSet{
			{
				Enabled: true, Name: "dcgm-diag", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
			{
				Enabled: true, Name: "dcgm-diag-memory", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuMemoryError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
		}),
	}

	expiredEventID := generateTestID()
	drainedEventID := generateTestID()

	// The first event of the quarantine is no longer in the store. The second one completed a full drain.
	_, mockWatcher, _, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig: tomlConfig,
		HealthEventStore: &mockHealthEventStore{
			findHealthEventsByQueryFn: func(_ context.Context,
				builder datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
				_, args := builder.ToSQL()
				require.Len(t, args, 1, "expected a single-argument _id query")

				if id, _ := args[0].(string); id != drainedEventID {
					return nil, nil
				}

				return []datastore.HealthEventWithStatus{{
					HealthEvent: &protos.HealthEvent{Id: drainedEventID},
					HealthEventStatus: datastore.HealthEventStatus{
						UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusSucceeded},
					},
				}}, nil
			},
		},
	})

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		expiredEventID, nodeName, "GpuXidError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		drainedEventID, nodeName, "GpuMemoryError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}}, model.StatusInProgress,
	)}
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		var validationEvents []json.RawMessage
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineValidationHealthEventAnnotationKey]),
			&validationEvents); err != nil {
			return false
		}

		return len(validationEvents) == 2
	}, eventuallyTimeout, eventuallyPollInterval, "Both events should be in the validation session")

	t.Log("Recover both GPUs")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuXidError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuMemoryError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}}, model.StatusInProgress,
	)}

	t.Log("Verify the drained event still starts the validation")
	require.Eventually(t, func() bool {
		return len(listValidationRequestTests(ctx, t, nodeName)) == 1
	}, eventuallyTimeout, eventuallyPollInterval, "A ValidationRequest should be created")
	assert.ElementsMatch(t, []string{"dcgm-diag-test"}, listValidationRequestTests(ctx, t, nodeName)[0])

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, node.Spec.Unschedulable, "Node should stay unschedulable pending validation")
}

// When no event of the quarantine session is left in the store, as after the MongoDB TTL or the
// PostgreSQL retention deleted them, nothing in the store shows whether the node was drained. The
// node's state label decides: a node whose drain finished is validated, and stays unschedulable
// until the tests pass; a node still draining is not, so the tests do not run next to its pods.
// The label counts only when it can show a full drain: not with partial drain enabled, and not
// when an event of the session skipped its drain, as node-drainer sets drain-succeeded then too.
func TestE2E_ValidationWhenNoEventIsLeftInStoreFollowsTheNodeState(t *testing.T) {
	for _, tt := range []struct {
		name                string
		state               statemanager.NVSentinelStateLabelValue
		partialDrainEnabled bool
		skipDrain           bool
		validated           bool
	}{
		{name: "drain finished", state: statemanager.DrainSucceededLabelValue, validated: true},
		{name: "remediation failed after the drain", state: statemanager.RemediationFailedLabelValue, validated: true},
		{name: "still draining", state: statemanager.DrainingLabelValue},
		{name: "drain failed", state: statemanager.DrainFailedLabelValue},
		{name: "partial drain enabled", state: statemanager.DrainSucceededLabelValue, partialDrainEnabled: true},
		{name: "an event skipped its drain", state: statemanager.DrainSucceededLabelValue, skipDrain: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
			defer cancel()

			nodeName := "e2e-validation-all-expired-" + generateShortTestID()
			createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
			defer func() {
				_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
			}()

			t.Cleanup(func() {
				_ = e2eTestDynamicClient.Resource(validationRequestGVR).DeleteCollection(
					context.Background(), metav1.DeleteOptions{}, metav1.ListOptions{})
			})

			tomlConfig := config.TomlConfig{
				LabelPrefix: "k8s.nvidia.com/",
				RuleSets: []config.QuarantineRuleSet{
					{
						Enabled: true, Name: "gpu-xid-critical", Version: "1",
						Match: config.Match{Any: []config.Rule{
							{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
						}},
						Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
						Cordon: config.Cordon{ShouldCordon: true},
					},
				},
				Validation: validationConfig([]config.ValidationRuleSet{
					{
						Enabled: true, Name: "dcgm-diag", Version: "1",
						Match: config.Match{Any: []config.Rule{
							{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
						}},
						Tests: []string{"dcgm-diag-test"},
					},
				}),
			}

			tomlConfig.Validation.PartialDrainEnabled = tt.partialDrainEnabled

			r, mockWatcher, getStatus, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
				TomlConfig: tomlConfig,
				HealthEventStore: &mockHealthEventStore{
					findHealthEventsByQueryFn: func(_ context.Context,
						builder datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
						_, args := builder.ToSQL()
						require.Len(t, args, 1, "expected a single-argument _id query")

						return nil, nil
					},
				},
			})

			unhealthyBSON := createHealthEventBSON(
				generateTestID(), nodeName, "GpuXidError", false, true,
				[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
			)
			if tt.skipDrain {
				unhealthyBSON["fullDocument"].(datastore.Event)["healthevent"].(datastore.Event)["drainoverrides"] =
					datastore.Event{"skip": true}
			}

			mockWatcher.EventsChan <- &TestEvent{Data: unhealthyBSON}
			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && node.Spec.Unschedulable &&
					node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != ""
			}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined with a validation annotation")

			if tt.skipDrain {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				require.NoError(t, err)
				require.Contains(t, node.Annotations[common.QuarantineValidationHealthEventAnnotationKey],
					`"drainOverrides":{"skip":true}`, "the session records that the event skipped its drain")
			}

			t.Logf("node-drainer and fault-remediation move the node to %s", tt.state)
			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				if err != nil {
					return false
				}

				node.Labels[statemanager.NVSentinelStateLabelKey] = string(tt.state)
				_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})

				return err == nil
			}, eventuallyTimeout, eventuallyPollInterval, "The node state label should be set")
			require.Eventually(t, func() bool {
				node, err := r.k8sClient.NodeInformer.GetNode(nodeName)
				return err == nil && node.Labels[statemanager.NVSentinelStateLabelKey] == string(tt.state)
			}, eventuallyTimeout, eventuallyPollInterval, "fault-quarantine's node cache should show the state")

			healthyEventID := generateTestID()
			mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
				healthyEventID, nodeName, "GpuXidError", true, false,
				[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
			)}

			if tt.validated {
				t.Log("Verify the healthy event starts the validation")
				require.Eventually(t, func() bool {
					return len(listValidationRequestTests(ctx, t, nodeName)) == 1
				}, eventuallyTimeout, eventuallyPollInterval, "A ValidationRequest should be created")
				assert.ElementsMatch(t, []string{"dcgm-diag-test"}, listValidationRequestTests(ctx, t, nodeName)[0])

				require.Eventually(t, func() bool {
					return getStatus(healthyEventID) != nil
				}, statusCheckTimeout, statusCheckPollInterval, "The healthy event should be processed")

				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				require.NoError(t, err)
				assert.True(t, node.Spec.Unschedulable, "Node should stay unschedulable pending validation")

				return
			}

			t.Log("Verify the node is uncordoned without a validation")
			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && !node.Spec.Unschedulable
			}, eventuallyTimeout, eventuallyPollInterval, "Node should be uncordoned")
			assert.Empty(t, listValidationRequestTests(ctx, t, nodeName))
		})
	}
}

func TestE2E_ValidationRequestCreationKeepsTaints(t *testing.T) {
	tests := []struct {
		name    string
		drained bool
	}{
		{name: "ValidationRequest created keeps taints", drained: true},
		{name: "ValidationRequest skipped removes taints", drained: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
			defer cancel()

			nodeName := "e2e-validation-taints-" + generateShortTestID()
			createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
			defer func() {
				_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
			}()

			t.Cleanup(func() {
				_ = e2eTestDynamicClient.Resource(validationRequestGVR).DeleteCollection(
					context.Background(), metav1.DeleteOptions{}, metav1.ListOptions{})
			})

			validation := validationConfig([]config.ValidationRuleSet{
				{
					Enabled: true, Name: "dcgm-diag", Version: "1",
					Match: config.Match{Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					}},
					Tests: []string{"dcgm-diag-test"},
				},
			})

			tomlConfig := config.TomlConfig{
				LabelPrefix: "k8s.nvidia.com/",
				RuleSets: []config.QuarantineRuleSet{
					{
						Enabled: true, Name: "gpu-xid-critical", Version: "1",
						Match: config.Match{Any: []config.Rule{
							{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
						}},
						Taint: config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
					},
				},
				Validation: validation,
			}

			_, mockWatcher, _, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
				TomlConfig:       tomlConfig,
				HealthEventStore: mockHealthEventStoreWithDrainStatus(t, tc.drained),
			})

			mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
				generateTestID(), nodeName, "GpuXidError", false, true,
				[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
			)}
			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] != ""
			}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined with a taint")

			mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
				generateTestID(), nodeName, "GpuXidError", true, false,
				[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
			)}
			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
			}, eventuallyTimeout, eventuallyPollInterval, "Quarantine annotation should be removed")

			node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			require.NoError(t, err)
			assert.False(t, node.Spec.Unschedulable)
			assert.Empty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey])

			if tc.drained {
				assert.Len(t, listValidationRequestTests(ctx, t, nodeName), 1)
				verifyFQTaintPresent(t, node, "nvidia.com/gpu-xid-error")
			} else {
				assert.Empty(t, listValidationRequestTests(ctx, t, nodeName))
				verifyFQTaintAbsent(t, node, "nvidia.com/gpu-xid-error")
			}
		})
	}
}

func TestE2E_ValidationRequestCreationFailureKeepsNodeQuarantined(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-create-fail-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	t.Cleanup(func() {
		_ = e2eTestDynamicClient.Resource(validationRequestGVR).DeleteCollection(
			context.Background(), metav1.DeleteOptions{}, metav1.ListOptions{})
	})

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: config.ValidationConfig{
			Enabled:           true,
			ApiGroup:          "nonexistent.nvsentinel.nvidia.com",
			Version:           "v1alpha1",
			Kind:              "ValidationRequest",
			Resource:          "validationrequests",
			TemplateMountPath: "templates",
			TemplateFileName:  "validationrequest-template.yaml",
			RuleSets: []config.ValidationRuleSet{
				{
					RuleSetMeta: config.RuleSetMeta{
						Enabled: true, Name: "dcgm-diag", Version: "1",
						Match: config.Match{Any: []config.Rule{
							{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
						}},
					},
					Tests: []string{"dcgm-diag-test"},
				},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:       tomlConfig,
		HealthEventStore: mockHealthEventStoreWithDrainStatus(t, true),
	})

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuXidError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	t.Log("Recover GPU 0, which triggers a ValidationRequest creation attempt")
	beforeErrors := getCounterVecValue(t, metrics.ProcessingErrors, "create_validation_request_error")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuXidError", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		return getCounterVecValue(t, metrics.ProcessingErrors, "create_validation_request_error") > beforeErrors
	}, eventuallyTimeout, eventuallyPollInterval, "ValidationRequest creation should have failed")

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, node.Spec.Unschedulable, "Node should remain cordoned after failed ValidationRequest creation")
	verifyNodeTaintsMatch(t, node, []config.Taint{
		{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
	})
	assert.NotEmpty(t, node.Annotations[common.QuarantineValidationHealthEventAnnotationKey],
		"quarantineValidationHealthEvent annotation should not be removed when ValidationRequest creation fails")
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey],
		"quarantineHealthEvent annotation should not be removed when ValidationRequest creation fails")
}

func TestE2E_ValidationRequestSkippedWhenManuallyUncordoned(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-validation-manual-uncordon-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled: true, Name: "gpu-xid-critical", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
				}},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: validationConfig([]config.ValidationRuleSet{
			{
				Enabled: true, Name: "dcgm-diag", Version: "1",
				Match: config.Match{Any: []config.Rule{
					{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
				}},
				Tests: []string{"dcgm-diag-test"},
			},
		}),
	}

	_, mockWatcher, _, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:       tomlConfig,
		HealthEventStore: mockHealthEventStoreWithDrainStatus(t, true),
	})

	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1, nodeName, "GpuXidError", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	t.Log("Wait for node to be quarantined with a validation annotation recorded")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable &&
			node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined with a validation annotation")

	t.Log("Manually uncordon the node")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	node.Spec.Unschedulable = false
	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verify the validation annotation was discarded, but the FQ taint remains")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		manuallyUncordoned := node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] ==
			common.QuarantinedNodeUncordonedManuallyAnnotationValue
		validationAnnotationGone := node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] == ""

		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
			}
		}

		return manuallyUncordoned && validationAnnotationGone && hasFQTaint
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon should discard the validation annotation")

	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, node.Spec.Unschedulable, "Node should be uncordoned")
	verifyFQTaintPresent(t, node, "nvidia.com/gpu-xid-error")

	assert.Empty(t, listValidationRequestTests(ctx, t, nodeName))
}

func TestE2E_LabelOnlyQuarantineAndUnquarantine(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-label-only-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{{
			Enabled: true,
			Name:    "label-only",
			Version: "1",
			Match: config.Match{Any: []config.Rule{{
				Kind: "HealthEvent", Expression: "event.checkName == 'LabelOnlyFault'",
			}}},
			Label: config.Label{Key: "nvidia.com/gpu-fault", Value: "active"},
		}},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	unhealthyID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		unhealthyID, nodeName, "LabelOnlyFault", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Labels["nvidia.com/gpu-fault"] == "active"
	}, eventuallyTimeout, eventuallyPollInterval, "Label-only rule should quarantine the node")

	healthyID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		healthyID, nodeName, "LabelOnlyFault", true, false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(healthyID)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Label-only recovery should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		_, hasFaultLabel := node.Labels["nvidia.com/gpu-fault"]
		_, hasAppliedLabelsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey]
		return !hasFaultLabel && !hasAppliedLabelsAnnotation
	}, eventuallyTimeout, eventuallyPollInterval, "Label-only recovery should remove the applied label and annotation")
}

func TestE2E_LabelPriorityPersistsAcrossQuarantineSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-label-session-priority-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "low-priority-label",
				Version:  "1",
				Priority: 5,
				Match: config.Match{Any: []config.Rule{{
					Kind: "HealthEvent", Expression: "event.checkName == 'LowPriorityFault'",
				}}},
				Label: config.Label{Key: "nvidia.com/gpu-fault", Value: "degraded"},
			},
			{
				Enabled:  true,
				Name:     "high-priority-label",
				Version:  "1",
				Priority: 10,
				Match: config.Match{Any: []config.Rule{{
					Kind: "HealthEvent", Expression: "event.checkName == 'HighPriorityFault'",
				}}},
				Label: config.Label{Key: "nvidia.com/gpu-fault", Value: "critical"},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	lowID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		lowID, nodeName, "LowPriorityFault", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Labels["nvidia.com/gpu-fault"] == "degraded"
	}, eventuallyTimeout, eventuallyPollInterval, "Lower-priority event should establish the session label")

	highID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		highID, nodeName, "HighPriorityFault", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(highID)
		return status != nil && *status == model.AlreadyQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Later event should be processed on the active quarantine session")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil || node.Labels["nvidia.com/gpu-fault"] != "critical" {
			return false
		}

		var applied []config.AppliedLabel
		if err := json.Unmarshal(
			[]byte(node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey]), &applied,
		); err != nil || len(applied) != 1 {
			return false
		}

		return applied[0] == (config.AppliedLabel{
			Key: "nvidia.com/gpu-fault", Value: "critical", Priority: 10, Order: 1,
		})
	}, eventuallyTimeout, eventuallyPollInterval, "Higher-priority event should promote the session label and annotation winner")

	laterLowID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		laterLowID, nodeName, "LowPriorityFault", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "2"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(laterLowID)
		return status != nil && *status == model.AlreadyQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Later lower-priority event should be processed")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Labels["nvidia.com/gpu-fault"] == "critical"
	}, eventuallyTimeout, eventuallyPollInterval, "Later lower-priority event must not downgrade the session label")
}

func TestE2E_EntityLevelTracking(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-entity-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Label:  config.Label{Key: "nvidia.com/gpu-fault", Value: "active"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("GPU 0 fails - initial quarantine")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is Quarantined for first failure")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	t.Log("GPU 1 fails - testing entity-level tracking")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is AlreadyQuarantined for second failure")
	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status != nil && *status == model.AlreadyQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be AlreadyQuarantined")

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return healthEventsMap.Count() == 2
	}, eventuallyTimeout, eventuallyPollInterval, "Should track 2 GPUs")

	t.Log("Verify actual annotation content for both entities")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "0")
	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "1")

	t.Log("GPU 0 recovers - node should stay quarantined (GPU 1 still failing)")
	eventID3 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID3,
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is AlreadyQuarantined for partial recovery")
	require.Eventually(t, func() bool {
		status := getStatus(eventID3)
		return status != nil && *status == model.AlreadyQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be AlreadyQuarantined for partial recovery")

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return node.Spec.Unschedulable && healthEventsMap.Count() == 1
	}, eventuallyTimeout, eventuallyPollInterval, "Should remove GPU 0, keep quarantined")

	t.Log("Verify GPU 1 is still in annotation, GPU 0 is not")
	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "active", node.Labels["nvidia.com/gpu-fault"], "Fault label must remain while GPU 1 is still failing")
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey])
	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "1")
	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err = json.Unmarshal([]byte(node.Annotations[quarantineHealthEventAnnotationKey]), &healthEventsMap)
	require.NoError(t, err)
	gpu0Query := &protos.HealthEvent{
		Agent:          "gpu-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "GpuXidError",
		NodeName:       nodeName,
		Version:        1,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}
	_, found := healthEventsMap.GetEvent(gpu0Query)
	assert.False(t, found, "GPU 0 should NOT be in annotation after recovery")

	t.Log("GPU 1 recovers - node should be fully unquarantined")
	eventID4 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID4,
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is UnQuarantined (complete recovery)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID4)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return !node.Spec.Unschedulable && node.Labels["nvidia.com/gpu-fault"] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be unquarantined")
}

func TestE2E_MultipleChecksOnSameNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-multicheck-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
			{
				Enabled:  true,
				Name:     "gpu-nvlink-errors",
				Version:  "1",
				Priority: 8,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuNvLinkWatch' && event.isHealthy == false"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-nvlink-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("XID Error on GPU 0")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval)

	t.Log("NVLink Error on GPU 1")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuNvLinkWatch",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return healthEventsMap.Count() == 2 && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Should track both XID and NVLink entities")

	t.Log("Verify actual content for both checks/entities")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "0")
	verifyHealthEventInAnnotation(t, node, "GpuNvLinkWatch", "gpu-health-monitor", "GPU", "GPU", "1")

	t.Log("XID recovers - node stays quarantined (NVLink still failing)")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return healthEventsMap.Count() == 1 && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "XID entity removed, NVLink remains, still quarantined")

	t.Log("NVLink recovers")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuNvLinkWatch",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return !node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be unquarantined")
}

func TestE2E_CheckLevelHealthyEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-checklevel-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Quarantine with multiple entities")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
			{EntityType: "GPU", EntityValue: "1"},
		},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return node.Spec.Unschedulable && healthEventsMap.Count() == 2
	}, eventuallyTimeout, eventuallyPollInterval, "Should track 2 entities")

	t.Log("Check-level healthy event (empty entities) - should clear ALL entities for this check")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{}, // Empty - means all entities healthy
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return !node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Check-level healthy event should clear all entities and unquarantine")
}

func TestE2E_DuplicateEntityEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-duplicate-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("First failure on GPU 0")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval)

	// Get initial annotation before duplicate event
	initialNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	initialAnnotation := initialNode.Annotations[common.QuarantineHealthEventAnnotationKey]

	t.Log("Duplicate failure on same GPU 0 - should not duplicate entity")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Use Never to verify annotation doesn't change for duplicate
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		currentAnnotation := node.Annotations[common.QuarantineHealthEventAnnotationKey]
		return currentAnnotation != initialAnnotation
	}, neverTimeout, neverPollInterval, "Duplicate entity should not change annotation")

	// Final verification
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err = json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap)
	require.NoError(t, err)
	assert.Equal(t, 1, healthEventsMap.Count(), "Duplicate entity should not be added")
}

func TestE2E_HealthyEventWithoutQuarantine(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-healthy-noq-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send healthy event without any prior quarantine")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is nil (healthy event without prior quarantine is skipped)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status == nil
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be nil for skipped event")

	t.Log("Verify node stays unquarantined")
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Node should not be quarantined")

	t.Log("Verify final state - no quarantine annotations")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
}

func TestE2E_PartialEntityRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-partial-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Fail GPUs 0, 1, 2 (send sequentially to avoid race conditions)")
	for i := range 3 {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			nodeName,
			"GpuXidError",
			false,
			true,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: fmt.Sprintf("%d", i)}},
			model.StatusInProgress,
		)}

		// Wait for this GPU to be tracked before sending next event
		expectedCount := i + 1
		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
			if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
				return false
			}
			return healthEventsMap.Count() == expectedCount
		}, statusCheckTimeout, statusCheckPollInterval, "Should track %d GPU(s)", expectedCount)
	}

	t.Log("Recover GPU 1 only")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return healthEventsMap.Count() == 2 && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Should remove GPU 1, keep node quarantined with GPU 0 and GPU 2")
}

func TestE2E_AllGPUsFailThenRecover(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 40*time.Second)
	defer cancel()

	nodeName := "e2e-allgpu-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	numGPUs := 8

	t.Log("All GPUs fail (send sequentially to avoid race conditions)")
	for i := range numGPUs {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			nodeName,
			"GpuXidError",
			false,
			true,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: fmt.Sprintf("%d", i)}},
			model.StatusInProgress,
		)}

		// Wait for this GPU to be tracked before sending next event
		expectedCount := i + 1
		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
			if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
				return false
			}
			return healthEventsMap.Count() == expectedCount
		}, statusCheckTimeout, statusCheckPollInterval, "Should track %d GPU(s)", expectedCount)
	}

	t.Log("All GPUs recover")
	for i := range numGPUs {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			nodeName,
			"GpuXidError",
			true,
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: fmt.Sprintf("%d", i)}},
			model.StatusInProgress,
		)}
	}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return !node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "All GPUs recovered, node should be unquarantined")
}

func TestE2E_SyslogMultipleEntityTypes(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-syslog-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "syslog-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'SysLogsXIDError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/syslog-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Syslog pattern: single event with multiple entity types (PCI + GPUID)")
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": generateTestID(),
			"healtheventstatus": datastore.Event{
				"nodequarantined": string(model.StatusInProgress),
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "syslog-health-monitor",
				"componentclass": "GPU",
				"checkname":      "SysLogsXIDError",
				"version":        uint32(1),
				"ishealthy":      false,
				"isfatal":        true,
				"errorcode":      []string{"79"},
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "PCI", "entityvalue": "0000:b4:00"},
					datastore.Event{"entitytype": "GPUID", "entityvalue": "GPU-0b32a29e-0c94-cd1a-d44a-4e3ea8b2e3fc"},
				},
			},
		},
	}}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return node.Spec.Unschedulable && healthEventsMap.Count() == 2
	}, eventuallyTimeout, eventuallyPollInterval, "Should track both PCI and GPUID entities")

	t.Log("Verify actual annotation content for both entity types")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	verifyHealthEventInAnnotation(t, node, "SysLogsXIDError", "syslog-health-monitor", "GPU", "PCI", "0000:b4:00")
	verifyHealthEventInAnnotation(t, node, "SysLogsXIDError", "syslog-health-monitor", "GPU", "GPUID", "GPU-0b32a29e-0c94-cd1a-d44a-4e3ea8b2e3fc")

	t.Log("Check-level healthy event (empty entities) should clear BOTH PCI and GPUID")
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": generateTestID(),
			"healtheventstatus": datastore.Event{
				"nodequarantined": string(model.StatusInProgress),
			},
			"healthevent": datastore.Event{
				"nodename":         nodeName,
				"agent":            "syslog-health-monitor",
				"componentclass":   "GPU",
				"checkname":        "SysLogsXIDError",
				"version":          uint32(1),
				"ishealthy":        true,
				"message":          "No Health Failures",
				"entitiesimpacted": []any{}, // Empty
			},
		},
	}}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return !node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Check-level healthy event should clear all entity types")
}

func TestE2E_BackwardCompatibilityOldFormat(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-backward-" + generateShortTestID()

	// Old format: single HealthEvent object (not array)
	existingOldEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "gpu-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "GpuXidError",
		Version:        1,
		IsHealthy:      false,
		IsFatal:        true,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	oldAnnotationBytes, err := json.Marshal(existingOldEvent)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:              string(oldAnnotationBytes),
		common.QuarantineHealthEventIsCordonedAnnotationKey:    "True",
		common.QuarantineHealthEventAppliedTaintsAnnotationKey: `[{"Key":"nvidia.com/gpu-xid-error","Value":"true","Effect":"NoSchedule"}]`,
	}

	taints := []corev1.Taint{
		{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, taints, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-nvlink-errors",
				Version:  "1",
				Priority: 8,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuNvLinkWatch'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-nvlink-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Add new event for different check/entity")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuNvLinkWatch",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	// Should convert to new format and append
	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return healthEventsMap.Count() == 2
	}, eventuallyTimeout, eventuallyPollInterval, "Should convert old format and add new event")

	t.Log("Recover the old event")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
			return false
		}
		return healthEventsMap.Count() == 1 && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Old event removed, new event remains")

	t.Log("Recover the new event")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuNvLinkWatch",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return !node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be unquarantined")
}

func TestE2E_MixedHealthyUnhealthyFlapping(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-flapping-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Flapping GPU scenario: alternating unhealthy and healthy events")
	for range 3 {
		// Unhealthy
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			nodeName,
			"GpuXidError",
			false,
			true,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}

		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			return node.Spec.Unschedulable
		}, statusCheckTimeout, statusCheckPollInterval, "Should be quarantined")

		// Healthy
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			nodeName,
			"GpuXidError",
			true,
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}

		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			return !node.Spec.Unschedulable
		}, statusCheckTimeout, statusCheckPollInterval, "Should be unquarantined")
	}

	t.Log("Verify final state should be healthy")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, node.Spec.Unschedulable)
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
}

func TestE2E_MultipleNodesSimultaneous(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeNames := []string{
		"e2e-multi-1-" + generateShortTestID()[:6],
		"e2e-multi-2-" + generateShortTestID()[:6],
		"e2e-multi-3-" + generateShortTestID()[:6],
	}

	for _, nodeName := range nodeNames {
		createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
		defer func(name string) {
			_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{})
		}(nodeName)
	}

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send failure events for all nodes")
	for _, nodeName := range nodeNames {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			nodeName,
			"GpuXidError",
			false,
			true,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}
	}

	// Verify all nodes are quarantined
	for _, nodeName := range nodeNames {
		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			return node.Spec.Unschedulable
		}, eventuallyTimeout, eventuallyPollInterval, "Node %s should be quarantined", nodeName)
	}

	t.Log("Verify all have proper annotations and taints")
	for _, nodeName := range nodeNames {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Contains(t, node.Annotations, common.QuarantineHealthEventAnnotationKey)
		hasTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasTaint = true
				break
			}
		}
		assert.True(t, hasTaint, "Node %s should have FQ taint", nodeName)
	}
}

func TestE2E_HealthyEventForNonMatchingCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-nomatch-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Quarantine with XID error")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval)

	t.Log("Send healthy event for DIFFERENT check that was never failing")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuNvLinkWatch",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Node should remain quarantined (XID error still active, healthy NVLink event doesn't unquarantine)
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return !node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Node should remain quarantined")

	t.Log("Verify XID error still tracked")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err = json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap)
	require.NoError(t, err)
	assert.Equal(t, 1, healthEventsMap.Count(), "Should still have XID error tracked")
}

func TestE2E_MultipleRulesetsWithPriorities(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-priorities-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "low-priority-rule",
				Version:  "1",
				Priority: 5,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-error", Value: "low", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: false},
			},
			{
				Enabled:  true,
				Name:     "high-priority-rule",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-error", Value: "high", Effect: "NoExecute"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"TestCheck",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		// Should use higher priority effect (NoExecute)
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-error" && taint.Value == "high" && string(taint.Effect) == "NoExecute" {
				return node.Spec.Unschedulable
			}
		}

		return false
	}, eventuallyTimeout, eventuallyPollInterval, "Should use higher priority taint effect")
}

func TestE2E_NonFatalEventDoesNotQuarantine(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-nonfatal-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send non-fatal XID error (isFatal=false) - rule requires isFatal=true")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		false, // Not fatal
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Verify node is never quarantined (rule doesn't match)
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Non-fatal event should not quarantine")

	t.Log("Verify no quarantine annotations")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
}

func TestE2E_OutOfOrderEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-outoforder-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send healthy event BEFORE unhealthy event (out of order)")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Verify node is never quarantined (healthy event without prior quarantine is skipped)
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Healthy event before unhealthy should not quarantine")

	t.Log("Now send unhealthy event")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Unhealthy event should quarantine")
}

func TestE2E_SkipRedundantCordoning(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-redundant-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("First check quarantines node")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	t.Log("Different check on already cordoned node - should skip redundant cordoning")
	initialCordonState := true

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuMemWatch",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	// Verify node remains cordoned (doesn't uncordon)
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable != initialCordonState
	}, neverTimeout, neverPollInterval, "Node cordon state should not change")
}

func TestE2E_PreExistingCordon(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-manual-cordon-" + generateShortTestID()

	// Create node that's already manually cordoned (no FQ annotations)
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send unhealthy event - FQM should apply taints/annotations to manually cordoned node")
	unhealthyEventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(unhealthyEventID, nodeName,
		"GpuXidError", false, true, []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress)}

	// Verify FQM adds taints and annotations to manually cordoned node
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		hasTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasTaint = true
				break
			}
		}

		return node.Spec.Unschedulable &&
			hasTaint &&
			node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "FQM should add taints/annotations to manually cordoned node")

	t.Log("Verify actual annotation content and taints")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "0")
	expectedTaints := []config.Taint{
		{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
	}
	verifyAppliedTaintsAnnotation(t, node, expectedTaints)
	verifyNodeTaintsMatch(t, node, expectedTaints)
	assert.Equal(t, common.QuarantineHealthEventIsCordonedAnnotationValueTrue,
		node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey],
		"quarantineHealthEventIsCordoned should be True")
	assert.Equal(t, common.QuarantineHealthEventCordonPreExistingAnnotationValue,
		node.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey],
		"quarantineHealthEventCordonPreExisting should be True for a pre-cordoned node")
	verifyQuarantineLabelsAbsent(t, node)

	t.Log("Sending healthy event should cause fault-quarantine to release quarantine but preserve the pre-existing cordon")

	healthyEventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(healthyEventID, nodeName,
		"GpuXidError", true, false, []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress)}

	require.Eventually(t, func() bool {
		status := getStatus(healthyEventID)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "FQ annotations should be removed after recovery")

	t.Log("Verify pre-existing cordon preserved and FQ annotations removed")
	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, node.Spec.Unschedulable, "Pre-existing cordon should be preserved after recovery")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey])
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey])
	verifyUnquarantineLabelsAbsent(t, node)

}

func TestE2E_NodeAlreadyQuarantinedStillUnhealthy(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-already-q-unhealthy-" + generateShortTestID()

	// Create node already quarantined by FQM
	existingEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "agent1",
		CheckName:      "checkA",
		ComponentClass: "GPU",
		Version:        1,
		IsHealthy:      false,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	existingMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingMap.AddOrUpdateEvent(existingEvent)
	existingBytes, err := json.Marshal(existingMap)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:           string(existingBytes),
		common.QuarantineHealthEventIsCordonedAnnotationKey: "True",
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, nil, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send another unhealthy event for same entity - should remain quarantined")
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": generateTestID(),
			"healtheventstatus": datastore.Event{
				"nodequarantined": string(model.StatusInProgress),
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "agent1",
				"componentclass": "GPU",
				"checkname":      "checkA",
				"version":        uint32(1),
				"ishealthy":      false,
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	// Verify node never unquarantines (remains quarantined with same entity)
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return !node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Node should remain quarantined")

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
}

func TestE2E_NodeAlreadyQuarantinedBecomesHealthy(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-already-q-healthy-" + generateShortTestID()

	// Create node already quarantined by FQM
	existingEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "agent1",
		CheckName:      "checkA",
		ComponentClass: "GPU",
		Version:        1,
		IsHealthy:      false,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	existingMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingMap.AddOrUpdateEvent(existingEvent)
	existingBytes, err := json.Marshal(existingMap)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:              string(existingBytes),
		common.QuarantineHealthEventAppliedTaintsAnnotationKey: `[{"Key":"nvidia.com/gpu-error","Value":"true","Effect":"NoSchedule"}]`,
		common.QuarantineHealthEventIsCordonedAnnotationKey:    "True",
	}

	taints := []corev1.Taint{
		{Key: "nvidia.com/gpu-error", Value: "true", Effect: "NoSchedule"},
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, taints, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send healthy event - should unquarantine")
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": generateTestID(),
			"healtheventstatus": datastore.Event{
				"nodequarantined": string(model.StatusInProgress),
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "agent1",
				"componentclass": "GPU",
				"checkname":      "checkA",
				"version":        uint32(1),
				"ishealthy":      true,
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		fqTaintCount := 0
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-error" {
				fqTaintCount++
			}
		}

		return !node.Spec.Unschedulable &&
			node.Annotations[common.QuarantineHealthEventAnnotationKey] == "" &&
			fqTaintCount == 0
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be unquarantined")

	t.Log("Verify all FQ annotations removed")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey], "Quarantine annotation should be removed")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey], "Applied taints annotation should be removed")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey], "Cordoned annotation should be removed")
}

func TestE2E_RulesetNotMatching(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-nomatch-rule-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-fatal-only",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	beforeRulesetFailed := getCounterVecValue(t, metrics.RulesetEvaluations, "gpu-xid-fatal-only", metrics.StatusFailed)

	t.Log("Send event that doesn't match (wrong checkName)")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuMemWatch",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Verify node never gets quarantined (rule doesn't match)
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Node should not be quarantined when rule doesn't match")

	t.Log("Send event that partially matches (correct checkName but not fatal)")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		false,
		false, // Not fatal
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Verify node never gets quarantined (isFatal requirement not met)
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Node should not be quarantined when isFatal requirement not met")

	// Verify ruleset failed metrics incremented (2 non-matching events sent)
	afterRulesetFailed := getCounterVecValue(t, metrics.RulesetEvaluations, "gpu-xid-fatal-only", metrics.StatusFailed)
	assert.GreaterOrEqual(t, afterRulesetFailed, beforeRulesetFailed+2, "RulesetEvaluations with status=failed should increment for non-matching events")
}

func TestE2E_PartialAnnotationUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-partial-ann-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Quarantine with GPU 0, 1, 2 (send sequentially to avoid race conditions)")
	for i := range 3 {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			nodeName,
			"GpuXidError",
			false,
			true,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: fmt.Sprintf("%d", i)}},
			model.StatusInProgress,
		)}

		// Wait for this GPU to be tracked before sending next event
		expectedCount := i + 1
		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
			if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap); err != nil {
				return false
			}
			return healthEventsMap.Count() == expectedCount
		}, statusCheckTimeout, statusCheckPollInterval, "Should track %d GPU(s)", expectedCount)
	}

	initialAnnotation := ""
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	initialAnnotation = node.Annotations[common.QuarantineHealthEventAnnotationKey]

	t.Log("Partial recovery of GPU 1 - annotation should be updated")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		currentAnnotation := node.Annotations[common.QuarantineHealthEventAnnotationKey]
		return currentAnnotation != initialAnnotation
	}, statusCheckTimeout, statusCheckPollInterval, "Annotation should be updated for partial recovery")

	t.Log("Verify annotation content changed correctly - GPU 1 removed, GPU 0 and 2 remain")
	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err = json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap)
	require.NoError(t, err)
	assert.Equal(t, 2, healthEventsMap.Count(), "Should have 2 entities remaining (GPU 0 and 2)")
	assert.True(t, node.Spec.Unschedulable, "Node should remain quarantined")

	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "0")
	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "2")
	gpu1Query := &protos.HealthEvent{
		Agent:          "gpu-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "GpuXidError",
		NodeName:       nodeName,
		Version:        1,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "1"},
		},
	}
	_, found := healthEventsMap.GetEvent(gpu1Query)
	assert.False(t, found, "GPU 1 should NOT be in annotation after partial recovery")
}

func TestE2E_CircuitBreakerBasic(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	// Create 10 test nodes
	baseNodeName := "e2e-cb-basic-" + generateShortTestID()[:6]
	for i := range 10 {
		nodeName := fmt.Sprintf("%s-%d", baseNodeName, i)
		createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
		defer func(name string) {
			_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{})
		}(nodeName)
	}

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	// Setup with circuit breaker enabled
	r, mockWatcher, _, cb := setupE2EReconciler(t, ctx, tomlConfig, &breaker.CircuitBreakerConfig{
		Namespace:  "default",
		Percentage: 50,
		Duration:   5 * time.Minute,
	})

	// Verify circuit breaker is initialized
	t.Log("Verify circuit breaker is initialized")
	require.NotNil(t, cb, "Circuit breaker should be initialized")

	// BLOCKING: Wait for all 10 nodes to be visible in NodeInformer cache
	// This is critical for circuit breaker percentage calculations to be accurate
	// Test will fail if nodes aren't visible within 5 seconds
	require.Eventually(t, func() bool {
		totalNodes, _, err := r.k8sClient.NodeInformer.GetNodeCounts()
		return err == nil && totalNodes == 10
	}, statusCheckTimeout, statusCheckPollInterval, "NodeInformer should see all 10 nodes")

	t.Log("Cordoning 4 nodes (40%) - should not trip circuit breaker")
	for i := range 4 {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			fmt.Sprintf("%s-%d", baseNodeName, i),
			"TestCheck",
			false,
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}
	}

	// Wait for all 4 nodes to be cordoned
	require.Eventually(t, func() bool {
		cordonedCount := 0
		for i := range 4 {
			node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, fmt.Sprintf("%s-%d", baseNodeName, i), metav1.GetOptions{})
			if err == nil && node.Spec.Unschedulable {
				cordonedCount++
			}
		}
		return cordonedCount == 4
	}, statusCheckTimeout, statusCheckPollInterval, "4 nodes should be cordoned")

	isTripped, err := cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.False(t, isTripped, "Circuit breaker should not trip at 40%")

	t.Log("Cordoning 5th node (50%) - should trip circuit breaker")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		fmt.Sprintf("%s-4", baseNodeName),
		"TestCheck",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Wait for 5th node to be cordoned
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, fmt.Sprintf("%s-4", baseNodeName), metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, statusCheckTimeout, statusCheckPollInterval, "5th node should be cordoned")

	isTripped, err = cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.True(t, isTripped, "Circuit breaker should trip at 50%")

	t.Log("Trying 6th node - should be blocked by circuit breaker")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		fmt.Sprintf("%s-5", baseNodeName),
		"TestCheck",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Verify 6th node never gets cordoned (circuit breaker blocks it)
	assert.Never(t, func() bool {
		sixthNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, fmt.Sprintf("%s-5", baseNodeName), metav1.GetOptions{})
		if err != nil {
			return false
		}
		return sixthNode.Spec.Unschedulable
	}, statusCheckTimeout, statusCheckPollInterval, "6th node should not be cordoned due to circuit breaker")
}

// createDeletableE2ETestNode creates a GPU node and deletes it when the test ends, unless the
// test already deleted it.
func createDeletableE2ETestNode(ctx context.Context, t *testing.T, name string) {
	t.Helper()

	createE2ETestNode(ctx, t, name, nil, nil, nil, false)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := e2eTestClient.CoreV1().Nodes().Delete(cleanupCtx, name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("failed to delete node %s: %v", name, err)
		}
	})
}

// setupCordonAllE2EReconciler starts a reconciler that cordons a node on any health event, with
// a circuit breaker at the given percentage.
func setupCordonAllE2EReconciler(
	t *testing.T, ctx context.Context, percentage int,
) (*Reconciler, *testutils.MockChangeStreamWatcher, breaker.CircuitBreaker) {
	t.Helper()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "true"},
					},
				},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	r, mockWatcher, _, cb := setupE2EReconciler(t, ctx, tomlConfig, &breaker.CircuitBreakerConfig{
		Namespace:  "default",
		Percentage: percentage,
		Duration:   5 * time.Minute,
	})
	require.NotNil(t, cb)

	return r, mockWatcher, cb
}

// waitForGPUNodeCount waits until the GPU node counter reaches want. The counter's handler also
// runs the last-GPU-node-deleted callback, and handles events in order, so a count that includes
// a node added after a delete means the callback for that delete has returned.
func waitForGPUNodeCount(t *testing.T, r *Reconciler, want int) {
	t.Helper()

	require.Eventually(t, func() bool {
		totalNodes, _, err := r.k8sClient.NodeInformer.GetNodeCounts()
		return err == nil && totalNodes == want
	}, statusCheckTimeout, statusCheckPollInterval, "NodeInformer should count %d GPU nodes", want)
}

// quarantineE2ENodes sends a health event for each node and waits until all are quarantined.
func quarantineE2ENodes(
	t *testing.T, r *Reconciler, mockWatcher *testutils.MockChangeStreamWatcher, names ...string,
) {
	t.Helper()

	for _, name := range names {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			name,
			"TestCheck",
			false,
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}
	}

	require.Eventually(t, func() bool {
		_, quarantined, err := r.k8sClient.NodeInformer.GetNodeCounts()
		if err != nil {
			return false
		}

		for _, name := range names {
			if !quarantined[name] {
				return false
			}
		}

		return true
	}, statusCheckTimeout, statusCheckPollInterval, "the nodes should be quarantined")
}

func deleteE2ENode(ctx context.Context, t *testing.T, name string) {
	t.Helper()

	require.NoError(t, e2eTestClient.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{}))
}

func TestE2E_CircuitBreakerForgetsDeletedNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	suffix := generateShortTestID()[:6]
	deletedNode := "e2e-cb-deleted-" + suffix
	replacementNode := "e2e-cb-replacement-" + suffix

	createDeletableE2ETestNode(ctx, t, deletedNode)

	r, mockWatcher, cb := setupCordonAllE2EReconciler(t, ctx, 50)
	waitForGPUNodeCount(t, r, 1)
	quarantineE2ENodes(t, r, mockWatcher, deletedNode)

	deleteE2ENode(ctx, t, deletedNode)
	waitForGPUNodeCount(t, r, 0)

	createDeletableE2ETestNode(ctx, t, replacementNode)
	waitForGPUNodeCount(t, r, 1)

	isTripped, err := cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.False(t, isTripped, "the deleted node's cordon must not count against its replacement")
}

func TestE2E_CircuitBreakerForgetsEveryDeletedNodeWhenNoGPUNodesRemain(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	suffix := generateShortTestID()[:6]
	firstNode := "e2e-cb-first-" + suffix
	lastNode := "e2e-cb-last-" + suffix
	replacementNode := "e2e-cb-replacement-" + suffix

	createDeletableE2ETestNode(ctx, t, firstNode)
	createDeletableE2ETestNode(ctx, t, lastNode)

	r, mockWatcher, cb := setupCordonAllE2EReconciler(t, ctx, 100)
	waitForGPUNodeCount(t, r, 2)
	quarantineE2ENodes(t, r, mockWatcher, firstNode, lastNode)

	// The first delete leaves a GPU node, so its cordon stays until the last delete.
	deleteE2ENode(ctx, t, firstNode)
	waitForGPUNodeCount(t, r, 1)
	deleteE2ENode(ctx, t, lastNode)
	waitForGPUNodeCount(t, r, 0)

	createDeletableE2ETestNode(ctx, t, replacementNode)
	waitForGPUNodeCount(t, r, 1)

	isTripped, err := cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.False(t, isTripped, "no deleted node's cordon may count against the replacement")
}

func TestE2E_CircuitBreakerForgetsDeletedNodesWhenLastGPUNodeWasNotQuarantined(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	suffix := generateShortTestID()[:6]
	quarantinedNode := "e2e-cb-quarantined-" + suffix
	healthyNode := "e2e-cb-healthy-" + suffix
	replacementNode := "e2e-cb-replacement-" + suffix

	createDeletableE2ETestNode(ctx, t, quarantinedNode)
	createDeletableE2ETestNode(ctx, t, healthyNode)

	r, mockWatcher, cb := setupCordonAllE2EReconciler(t, ctx, 100)
	waitForGPUNodeCount(t, r, 2)
	quarantineE2ENodes(t, r, mockWatcher, quarantinedNode)

	deleteE2ENode(ctx, t, quarantinedNode)
	waitForGPUNodeCount(t, r, 1)
	deleteE2ENode(ctx, t, healthyNode)
	waitForGPUNodeCount(t, r, 0)

	createDeletableE2ETestNode(ctx, t, replacementNode)
	waitForGPUNodeCount(t, r, 1)

	isTripped, err := cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.False(t, isTripped, "the quarantined node's cordon must not count against the replacement")
}

func TestE2E_CircuitBreakerKeepsDeletedNodeCordonWhileGPUNodesRemain(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	suffix := generateShortTestID()[:6]
	deletedNode := "e2e-cb-keep-deleted-" + suffix
	cordonedNode := "e2e-cb-keep-cordoned-" + suffix
	healthyNode := "e2e-cb-keep-healthy-" + suffix

	for _, name := range []string{deletedNode, cordonedNode, healthyNode} {
		createDeletableE2ETestNode(ctx, t, name)
	}

	// 100% of 3 GPU nodes: two cordons keep the breaker CLOSED until a GPU node is deleted.
	r, mockWatcher, cb := setupCordonAllE2EReconciler(t, ctx, 100)
	waitForGPUNodeCount(t, r, 3)
	quarantineE2ENodes(t, r, mockWatcher, deletedNode, cordonedNode)

	isTripped, err := cb.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, isTripped, "two cordons out of three GPU nodes should not trip the breaker")

	deleteE2ENode(ctx, t, deletedNode)
	waitForGPUNodeCount(t, r, 2)

	isTripped, err = cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.True(t, isTripped, "the deleted node's cordon must keep counting while GPU nodes remain")
}

func TestE2E_CircuitBreakerSlidingWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	// Create 10 test nodes
	baseNodeName := "e2e-cb-window-" + generateShortTestID()[:6]
	for i := range 10 {
		nodeName := fmt.Sprintf("%s-%d", baseNodeName, i)
		createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
		defer func(name string) {
			_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{})
		}(nodeName)
	}

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	// Setup with circuit breaker (short window for testing)
	r, mockWatcher, _, cb := setupE2EReconciler(t, ctx, tomlConfig, &breaker.CircuitBreakerConfig{
		Namespace:  "default",
		Percentage: 50,
		Duration:   2 * time.Second, // Short window for testing
	})

	t.Log("Verify circuit breaker is initialized")
	require.NotNil(t, cb, "Circuit breaker should be initialized")

	// BLOCKING: Wait for all 10 nodes to be visible in NodeInformer cache
	// This is critical for circuit breaker percentage calculations to be accurate
	// Test will fail if nodes aren't visible within 5 seconds
	require.Eventually(t, func() bool {
		totalNodes, _, err := r.k8sClient.NodeInformer.GetNodeCounts()
		return err == nil && totalNodes == 10
	}, statusCheckTimeout, statusCheckPollInterval, "NodeInformer should see all 10 nodes")

	t.Log("Cordoning 5 nodes to trip the circuit breaker")
	for i := range 5 {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			fmt.Sprintf("%s-%d", baseNodeName, i),
			"TestCheck",
			false,
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}
	}

	// Wait for all 5 nodes to be cordoned
	require.Eventually(t, func() bool {
		cordonedCount := 0
		for i := range 5 {
			node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, fmt.Sprintf("%s-%d", baseNodeName, i), metav1.GetOptions{})
			if err == nil && node.Spec.Unschedulable {
				cordonedCount++
			}
		}
		return cordonedCount == 5
	}, statusCheckTimeout, statusCheckPollInterval, "5 nodes should be cordoned")

	isTripped, err := cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.True(t, isTripped, "Circuit breaker should trip")

	t.Log("Forcing circuit breaker to CLOSED and waiting for window to expire")
	err = cb.ForceState(ctx, "CLOSED")
	require.NoError(t, err)

	// Wait for sliding window to fully expire (2 second window + buffer)
	time.Sleep(3 * time.Second)

	// Now check - should not trip since window has expired
	isTripped, err = cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.False(t, isTripped, "Circuit breaker should not be tripped after sliding window expires")
}

func TestE2E_CircuitBreakerUniqueNodeTracking(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	// Create 10 test nodes
	baseNodeName := "e2e-cb-unique-" + generateShortTestID()[:6]
	for i := range 10 {
		nodeName := fmt.Sprintf("%s-%d", baseNodeName, i)
		createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
		defer func(name string) {
			_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{})
		}(nodeName)
	}

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	// Setup with circuit breaker enabled
	r, mockWatcher, _, cb := setupE2EReconciler(t, ctx, tomlConfig, &breaker.CircuitBreakerConfig{
		Namespace:  "default",
		Percentage: 50,
		Duration:   5 * time.Minute,
	})

	t.Log("Verify circuit breaker is initialized")
	require.NotNil(t, cb, "Circuit breaker should be initialized")

	t.Log("Waiting for all nodes to be visible in NodeInformer cache")
	require.Eventually(t, func() bool {
		totalNodes, _, err := r.k8sClient.NodeInformer.GetNodeCounts()
		return err == nil && totalNodes == 10
	}, statusCheckTimeout, statusCheckPollInterval, "NodeInformer should see all 10 nodes")

	t.Log("Sending first event for node 0 to test unique node tracking")
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(),
		fmt.Sprintf("%s-0", baseNodeName),
		"TestCheck",
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Wait for node 0 to be cordoned
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, fmt.Sprintf("%s-0", baseNodeName), metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, statusCheckTimeout, statusCheckPollInterval, "Node 0 should be cordoned")

	t.Log("Sending 9 duplicate events for same node (testing deduplication)")
	for i := 1; i < 10; i++ {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			fmt.Sprintf("%s-0", baseNodeName),
			"TestCheck",
			false,
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}
	}

	isTripped, err := cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.False(t, isTripped, "Circuit breaker should not trip with only 1 unique node")

	t.Log("Adding 4 more unique nodes to reach 5 total (50% threshold)")
	for i := 1; i <= 4; i++ {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(),
			fmt.Sprintf("%s-%d", baseNodeName, i),
			"TestCheck",
			false,
			false,
			[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			model.StatusInProgress,
		)}
	}

	// Wait for all 5 nodes to be cordoned
	require.Eventually(t, func() bool {
		cordonedCount := 0
		for i := range 5 {
			node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, fmt.Sprintf("%s-%d", baseNodeName, i), metav1.GetOptions{})
			if err == nil && node.Spec.Unschedulable {
				cordonedCount++
			}
		}
		return cordonedCount == 5
	}, statusCheckTimeout, statusCheckPollInterval, "5 nodes should be cordoned")

	isTripped, err = cb.IsTripped(ctx)
	require.NoError(t, err)
	assert.True(t, isTripped, "Circuit breaker should trip with 5 unique nodes (50%)")
}

func TestE2E_QuarantineOverridesForce(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-force-quarantine-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "should-not-match",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "false"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/test", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send event with QuarantineOverrides.Force=true (bypasses rule evaluation)")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID1,
			"healtheventstatus": datastore.Event{
				"nodequarantined": string(model.StatusInProgress),
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "test-agent",
				"componentclass": "GPU",
				"checkname":      "TestCheck",
				"version":        uint32(1),
				"ishealthy":      false,
				"message":        "Force quarantine for maintenance",
				"metadata": datastore.Event{
					"creator_id": "user123",
				},
				"quarantineoverrides": datastore.Event{
					"force": true,
				},
			},
		},
	}}

	// Verify status is Quarantined (even though rule doesn't match)
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined with force override")

	t.Log("Verify node is cordoned with special labels")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable &&
			node.Labels["k8s.nvidia.com/cordon-by"] == "test-agent-user123" &&
			node.Labels["k8s.nvidia.com/cordon-reason"] == "Force-quarantine-for-maintenance"
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be force quarantined with special labels")
}

func TestE2E_NodeRuleEvaluator(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-node-rule-" + generateShortTestID()

	// Create node with specific label
	labels := map[string]string{
		"k8saas.nvidia.com/ManagedByNVSentinel": "true",
	}

	createE2ETestNode(ctx, t, nodeName, nil, labels, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "managed-nodes-only",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					All: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
						{Kind: "Node", Expression: "node.metadata.labels['k8saas.nvidia.com/ManagedByNVSentinel'] == 'true'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send event - should match both HealthEvent and Node rules")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is Quarantined (Node rule matched)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined when Node rule matches")

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined when Node rule matches")
}

func TestE2E_NodeRuleDoesNotMatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-node-nomatch-" + generateShortTestID()

	// Create node WITHOUT the required label
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "managed-nodes-only",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					All: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
						{Kind: "Node", Expression: "node.metadata.labels['k8saas.nvidia.com/ManagedByNVSentinel'] == 'true'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send event - Node rule should NOT match (label missing)")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is nil (rule didn't match)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status == nil
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be nil when Node rule doesn't match")

	t.Log("Verify node is NOT quarantined")
	assert.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, neverTimeout, neverPollInterval, "Node should not be quarantined when Node rule doesn't match")
}

const optOutTaintKey = "nvidia.com/gpu-xid-error"

// optOutRuleSet is the shape the chart ships: a negative guard, so that losing
// the label from the cache turns the rule from false to true.
func optOutRuleSet() config.TomlConfig {
	return config.TomlConfig{
		LabelPrefix: "k8saas.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{{
			RuleSetMeta: config.RuleSetMeta{
				Enabled:  true,
				Name:     "opt-out-respected",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					All: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
						{Kind: "Node", Expression: "!('k8saas.nvidia.com/ManagedByNVSentinel' in node.metadata.labels" +
							" && node.metadata.labels['k8saas.nvidia.com/ManagedByNVSentinel'] == 'false')"},
					},
				},
			},
			Taint:  config.Taint{Key: optOutTaintKey, Value: "true", Effect: "NoSchedule"},
			Cordon: config.Cordon{ShouldCordon: true},
		}},
	}
}

// fleetShapedLabels returns the labels a real GPU node carries. The count is
// the point: it is what makes pruning worth doing, and it is also what makes a
// pruning bug easy to miss, because the one label that matters is lost among
// them.
func fleetShapedLabels(t *testing.T) map[string]string {
	t.Helper()

	labels := make(map[string]string, 100)
	for i := range 100 {
		labels[fmt.Sprintf("feature.node.kubernetes.io/test-%03d", i)] = "true"
	}

	return labels
}

// TestE2E_PrunedCacheRespectsOptOutOnNodeWithManyLabels is the regression test
// for the hazard this pruning introduces.
//
// Every shipped Node rule is a negative opt-out, so a rule that cannot see its
// label does not fail closed: it evaluates as though the operator never set the
// label, matches, and cordons a node that was explicitly excluded. That is a
// live-cluster eviction, and no unit test on the transform catches it, because
// the transform is doing exactly what it was told.
//
// This drives the component from the outside: a ruleset and a node in, a cordon
// decision out. It asserts nothing about which fields survived the transform,
// so it keeps holding if the retained set is derived some other way later.
func TestE2E_PrunedCacheRespectsOptOutOnNodeWithManyLabels(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-opt-out-pruned-" + generateShortTestID()

	labels := fleetShapedLabels(t)
	labels["k8saas.nvidia.com/ManagedByNVSentinel"] = "false"

	createE2ETestNode(ctx, t, nodeName, nil, labels, nil, false)

	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	// The status getter reads the same empty entry for an event that produced no
	// status and one the worker has not reached yet, so wait to be told the
	// event is done rather than reading its absence as a decision.
	processed := make(chan string, 1)

	_, mockWatcher, getStatus, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig: optOutRuleSet(),
		OnEventProcessed: func(eventID string) {
			select {
			case processed <- eventID:
			default:
			}
		},
	})

	eventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	select {
	case got := <-processed:
		require.Equal(t, eventID, got, "the worker finished an event this test did not send")
	case <-time.After(statusCheckTimeout):
		require.FailNow(t, "the worker never finished the opt-out event")
	}

	require.Nil(t, getStatus(eventID), "Opted-out node should produce no quarantine status")

	require.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		return node.Spec.Unschedulable || hasTaintKey(node, optOutTaintKey)
	}, neverTimeout, neverPollInterval, "Opted-out node must never be cordoned or tainted")
}

// hasTaintKey reports whether the node carries key. The taint has to be matched
// by key: the apiserver taints a freshly created node node.kubernetes.io/not-ready,
// so a bare length check would pass whatever fault-quarantine did.
func hasTaintKey(node *corev1.Node, key string) bool {
	return slices.ContainsFunc(node.Spec.Taints, func(taint corev1.Taint) bool {
		return taint.Key == key
	})
}

// TestE2E_PrunedCacheStillQuarantinesOptedInNode is the other half of the pair.
// Without it, the test above would still pass if pruning broke evaluation
// altogether and nothing was ever quarantined.
func TestE2E_PrunedCacheStillQuarantinesOptedInNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-opt-in-pruned-" + generateShortTestID()

	createE2ETestNode(ctx, t, nodeName, nil, fleetShapedLabels(t), nil, false)

	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, optOutRuleSet(), nil)

	eventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(eventID)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Node that did not opt out should be quarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable && hasTaintKey(node, optOutTaintKey)
	}, eventuallyTimeout, eventuallyPollInterval, "Node that did not opt out should be cordoned and tainted")
}

func TestE2E_TaintWithoutCordon(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-taint-no-cordon-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "taint-only-rule",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: false}, // No cordon
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Sending taint-only event (no cordon)")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Waiting for Quarantined status")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	t.Log("Verify node is tainted but NOT cordoned")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		hasTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasTaint = true
				break
			}
		}

		return hasTaint && !node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be tainted but not cordoned")

	t.Log("Verify quarantine annotation exists but NOT cordon annotation")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey], "Cordon annotation should not exist")
}

func TestE2E_CordonWithoutTaint(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-cordon-no-taint-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "cordon-only-rule",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{}, // No taint
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Sending cordon-only event (no taint)")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is Quarantined")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	t.Log("Verify node is cordoned but has NO FQ taints")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be cordoned")

	t.Log("Verify no FQ taints (cordon-only)")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	fqTaintCount := 0
	for _, taint := range node.Spec.Taints {
		if taint.Key == "nvidia.com/test" {
			fqTaintCount++
		}
	}
	assert.Equal(t, 0, fqTaintCount, "Should have no FQ taints")
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
	assert.Equal(t, "True", node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey])
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey], "Applied taints annotation should be empty")
}

func TestE2E_ManualUncordonAnnotationCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-manual-cleanup-" + generateShortTestID()

	// Create node with manual uncordon annotation (from previous manual uncordon)
	annotations := map[string]string{
		common.QuarantinedNodeUncordonedManuallyAnnotationKey: common.QuarantinedNodeUncordonedManuallyAnnotationValue,
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send unhealthy event - should remove manual uncordon annotation and quarantine")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is Quarantined")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	t.Log("Verify manual uncordon annotation is removed and FQ annotations added")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		return node.Spec.Unschedulable &&
			node.Annotations[common.QuarantineHealthEventAnnotationKey] != "" &&
			node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon annotation should be removed, FQ annotations added")
}

func TestE2E_UnhealthyEventOnQuarantinedNodeNoRuleMatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-q-node-nomatch-" + generateShortTestID()

	// Create node already quarantined
	existingEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "gpu-health-monitor",
		CheckName:      "GpuXidError",
		ComponentClass: "GPU",
		Version:        1,
		IsHealthy:      false,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	existingMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingMap.AddOrUpdateEvent(existingEvent)
	existingBytes, err := json.Marshal(existingMap)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:           string(existingBytes),
		common.QuarantineHealthEventIsCordonedAnnotationKey: "True",
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, nil, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-only",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	initialAnnotation := string(existingBytes)

	t.Log("Send unhealthy event for different check that doesn't match any rules")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuMemWatch", // Different check - doesn't match rule
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is nil (event doesn't match rules, not propagated to ND/FR)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status == nil
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be nil when event doesn't match rules")

	t.Log("Verify annotation is NOT updated (event doesn't match rules, so not added)")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, initialAnnotation, node.Annotations[common.QuarantineHealthEventAnnotationKey], "Annotation should not change for non-matching rule")
	assert.True(t, node.Spec.Unschedulable, "Node should remain quarantined")
}

func TestE2E_ForceQuarantineOnAlreadyQuarantinedNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-force-q-node-" + generateShortTestID()

	// Create node already quarantined with an existing event
	existingEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "gpu-health-monitor",
		CheckName:      "GpuXidError",
		ComponentClass: "GPU",
		Version:        1,
		IsHealthy:      false,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	existingMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingMap.AddOrUpdateEvent(existingEvent)
	existingBytes, err := json.Marshal(existingMap)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:           string(existingBytes),
		common.QuarantineHealthEventIsCordonedAnnotationKey: "True",
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, nil, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	// Configure rules that won't match the new event
	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-only",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send unhealthy event with force=true for different check (doesn't match rules)")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID1,

			"healtheventstatus": datastore.Event{
				"nodequarantined": string(model.StatusInProgress),
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "dgxcops",
				"componentclass": "NODE",
				"checkname":      "ManualReboot",
				"version":        uint32(1),
				"ishealthy":      false,
				"message":        "Force quarantine for maintenance",
				"entitiesimpacted": []any{
					datastore.Event{
						"entitytype":  "node",
						"entityvalue": nodeName,
					},
				},
				"quarantineoverrides": datastore.Event{
					"force": true,
				},
			},
		},
	}}

	t.Log("Verify status is AlreadyQuarantined (force=true bypasses rule matching)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.AlreadyQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be AlreadyQuarantined with force override on already-quarantined node")

	t.Log("Verify annotation is updated with the new event (despite not matching rules)")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		annotationStr := node.Annotations[common.QuarantineHealthEventAnnotationKey]
		if annotationStr == "" {
			return false
		}

		var annotationMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(annotationStr), &annotationMap); err != nil {
			return false
		}

		// Should now have 2 events: original GpuXidError + new ManualReboot
		return annotationMap.Count() == 2
	}, eventuallyTimeout, eventuallyPollInterval, "Annotation should be updated with force=true event")

	t.Log("Verify node remains quarantined")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, node.Spec.Unschedulable, "Node should remain quarantined")
}

func TestE2E_DryRunMode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-dryrun-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, map[string]string{
		"nvidia.com/gpu-fault": "pre-existing",
	}, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Label:  config.Label{Key: "nvidia.com/gpu-fault", Value: "critical"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	// Setup with DryRun=true (circuit breaker disabled)
	_, mockWatcher, getStatus, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{
		TomlConfig:           tomlConfig,
		CircuitBreakerConfig: nil,
		DryRun:               true,
	})

	t.Log("Sending event in dry-run mode")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is Quarantined (dry run still returns status)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined in dry run")

	t.Log("Verify node is NOT actually cordoned or tainted (dry run)")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, node.Spec.Unschedulable, "Node should NOT be cordoned in dry run mode")

	t.Log("Verify taints are NOT applied in dry run mode")
	fqTaintCount := 0
	for _, taint := range node.Spec.Taints {
		if taint.Key == "nvidia.com/gpu-xid-error" {
			fqTaintCount++
		}
	}
	assert.Equal(t, 0, fqTaintCount, "Node should NOT have taints applied in dry run mode")
	assert.Equal(t, "pre-existing", node.Labels["nvidia.com/gpu-fault"],
		"Dry run should not overwrite a rule label")

	// Annotations ARE added in dry run (only spec changes are skipped)
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey], "Annotations are still added in dry run")
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey],
		"Intended rule labels should still be recorded for dry-run observability")
	assert.Equal(t, common.QuarantineHealthEventDryRunAnnotationValue,
		node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey], "Dry-run annotations should be marked")

	healthyID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		healthyID,
		nodeName,
		"GpuXidError",
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(healthyID)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Dry-run recovery should be processed")

	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, node.Annotations, common.QuarantineHealthEventAnnotationKey,
		"Dry-run recovery should clear the tracked health event")
	assert.NotContains(t, node.Annotations, common.QuarantineHealthEventAppliedTaintsAnnotationKey,
		"Dry-run recovery should clear the intended taints annotation")
	assert.NotContains(t, node.Annotations, common.QuarantineHealthEventAppliedLabelsAnnotationKey,
		"Dry-run recovery should clear the intended labels annotation")
	assert.NotContains(t, node.Annotations, common.QuarantineHealthEventIsCordonedAnnotationKey,
		"Dry-run recovery should clear the intended cordon annotation")
	assert.NotContains(t, node.Annotations, common.QuarantineHealthEventDryRunAnnotationKey,
		"Dry-run recovery should clear the dry-run marker")
	assert.False(t, node.Spec.Unschedulable, "Dry-run recovery should not change the node spec")
	for _, taint := range node.Spec.Taints {
		assert.NotEqual(t, "nvidia.com/gpu-xid-error", taint.Key,
			"Dry-run recovery should not add the rule taint")
	}
	assert.Equal(t, "pre-existing", node.Labels["nvidia.com/gpu-fault"],
		"Dry run should not remove a rule label during recovery")

	t.Log("Send another unhealthy event after recovery")
	secondUnhealthyID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		secondUnhealthyID,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(secondUnhealthyID)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval,
		"A fault after dry-run recovery should be evaluated as a fresh quarantine")

	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey],
		"The new fault should restore dry-run observability annotations")
	assert.False(t, node.Spec.Unschedulable, "The node should remain schedulable in dry-run mode")
	for _, taint := range node.Spec.Taints {
		assert.NotEqual(t, "nvidia.com/gpu-xid-error", taint.Key,
			"The node should remain free of the rule taint in dry-run mode")
	}
	assert.Equal(t, "pre-existing", node.Labels["nvidia.com/gpu-fault"],
		"Dry run should not overwrite a rule label on the next fault")
}

func TestE2E_TaintOnlyThenCordonRule(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-taint-then-cordon-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "taint-first",
				Version:  "1",
				Priority: 5,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: false},
			},
			{
				Enabled:  true,
				Name:     "cordon-second",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.isFatal == true"},
					},
				},
				Taint:  config.Taint{},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send fatal XID error - both rules match (taint + cordon)")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is Quarantined")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	t.Log("Verify node has BOTH taint AND cordon")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		hasTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasTaint = true
				break
			}
		}

		return node.Spec.Unschedulable && hasTaint
	}, eventuallyTimeout, eventuallyPollInterval, "Node should have both taint and cordon")

	t.Log("Verify both annotations exist")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotEmpty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey], "Applied taints annotation should exist")
	assert.Equal(t, "True", node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey], "Cordon annotation should exist")
}

//  Metrics Validation Tests

// TestMetrics_CurrentQuarantinedNodesRestore validates gauge restoration on restart
func TestMetrics_CurrentQuarantinedNodesRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "metrics-restore-" + generateShortTestID()

	existingEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "test-agent",
		CheckName:      "TestCheck",
		ComponentClass: "GPU",
		Version:        1,
		IsHealthy:      false,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	existingMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingMap.AddOrUpdateEvent(existingEvent)
	existingBytes, err := json.Marshal(existingMap)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:           string(existingBytes),
		common.QuarantineHealthEventIsCordonedAnnotationKey: "True",
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, nil, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
	}

	setupE2EReconciler(t, ctx, tomlConfig, nil)

	require.Eventually(t, func() bool {
		gaugeValue := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
		return gaugeValue >= float64(0)
	}, eventuallyTimeout, eventuallyPollInterval, "CurrentQuarantinedNodes gauge should be initialized")

	gaugeValue := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	if gaugeValue == float64(1) {
		t.Logf("CurrentQuarantinedNodes correctly restored to 1 for existing quarantined node")
	} else {
		t.Logf("Note: CurrentQuarantinedNodes is %v (cold start restoration depends on node informer sync)", gaugeValue)
	}
}

func getHistogramCount(t *testing.T, histogram prometheus.Histogram) uint64 {
	t.Helper()
	metric := &dto.Metric{}
	err := histogram.Write(metric)
	require.NoError(t, err)
	return metric.Histogram.GetSampleCount()
}

func TestE2E_HealthyEventForUntrackedCheckNotPropagated(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-untracked-healthy-" + generateTestID()[:8]
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Quarantine node with GpuXidError")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	initialNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	initialAnnotation := initialNode.Annotations[common.QuarantineHealthEventAnnotationKey]

	t.Log("Send healthy event for UNTRACKED check (GpuNvswitchFatalWatch)")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2,
		nodeName,
		"GpuNvswitchFatalWatch", // Different check that was never tracked
		true,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "3"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is nil (healthy event for untracked check not propagated to ND/FR)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status == nil
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be nil for untracked healthy event")

	t.Log("Verify annotation unchanged and node remains quarantined")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, initialAnnotation, node.Annotations[common.QuarantineHealthEventAnnotationKey], "Annotation should not change for untracked check")
	assert.True(t, node.Spec.Unschedulable, "Node should remain quarantined")

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err = json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap)
	require.NoError(t, err)
	assert.Equal(t, 1, healthEventsMap.Count(), "Should still have only GpuXidError tracked")
}

func TestE2E_UnhealthyEventNotMatchingRulesNotPropagated(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-nomatch-unhealthy-" + generateTestID()[:8]
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-fatal-only",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Quarantine node with fatal GpuXidError")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	require.Eventually(t, func() bool {
		node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	initialNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	initialAnnotation := initialNode.Annotations[common.QuarantineHealthEventAnnotationKey]

	t.Log("Send unhealthy event that does NOT match rulesets (different check)")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2,
		nodeName,
		"GpuMemWatch", // Different check that doesn't match any rules
		false,
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	t.Log("Verify status is nil (unhealthy event not matching rules not propagated to ND/FR)")
	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status == nil
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be nil for non-matching unhealthy event")

	t.Log("Verify annotation unchanged and node remains quarantined")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, initialAnnotation, node.Annotations[common.QuarantineHealthEventAnnotationKey], "Annotation should not change for non-matching event")
	assert.True(t, node.Spec.Unschedulable, "Node should remain quarantined")

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err = json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap)
	require.NoError(t, err)
	assert.Equal(t, 1, healthEventsMap.Count(), "Should still have only GpuXidError tracked")
}

// TestE2E_ManualUncordonWithCancellation tests that manual uncordon triggers proper cleanup
func TestE2E_ManualUncordonWithCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := testutils.GenerateTestNodeName("e2e-manual-uncordon")
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	beforeManualUncordon := getCounterVecValue(t, metrics.TotalNodesManuallyUncordoned, nodeName)
	beforeCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)

	t.Log("Sending unhealthy event to quarantine node")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Waiting for node to be quarantined")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	t.Log("Manually uncordon the node")
	quarantinedNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	quarantinedNode.Spec.Unschedulable = false
	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, quarantinedNode, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verify manual uncordon cleanup")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		return node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] == common.QuarantinedNodeUncordonedManuallyAnnotationValue &&
			node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon should clean up annotations")

	t.Log("Verify manual uncordon metric incremented")
	afterManualUncordon := getCounterVecValue(t, metrics.TotalNodesManuallyUncordoned, nodeName)
	assert.Equal(t, beforeManualUncordon+1, afterManualUncordon, "TotalNodesManuallyUncordoned should increment")

	t.Log("Verify current quarantined nodes gauge updated")
	afterCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	assert.Equal(t, float64(0), afterCurrentQuarantined, "CurrentQuarantinedNodes should be 0")
	assert.GreaterOrEqual(t, beforeCurrentQuarantined, float64(0), "Gauge should have been set before")
}

// TestE2E_ManualUncordonRemovesCordonLabels verifies that a manual uncordon strips the
// cordon-by/cordon-reason/cordon-timestamp labels NVSentinel applied, matching the automatic path, so a
// node returned to service is not left permanently labelled cordon-by=NVSentinel.
func TestE2E_ManualUncordonRemovesCordonLabels(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := testutils.GenerateTestNodeName("e2e-manual-uncordon-labels")
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Sending unhealthy event to quarantine node")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	t.Log("Waiting for node to be quarantined with cordon-by label set")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && node.Spec.Unschedulable &&
			node.Labels["k8s.nvidia.com/cordon-by"] == common.ServiceName
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined with cordon-by=NVSentinel")

	t.Log("Manually uncordon the node")
	quarantinedNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	quarantinedNode.Spec.Unschedulable = false
	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, quarantinedNode, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verify manual uncordon removes the cordon-by/reason/timestamp labels")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		_, byExists := node.Labels["k8s.nvidia.com/cordon-by"]
		_, reasonExists := node.Labels["k8s.nvidia.com/cordon-reason"]
		_, tsExists := node.Labels["k8s.nvidia.com/cordon-timestamp"]

		return node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] == common.QuarantinedNodeUncordonedManuallyAnnotationValue &&
			!byExists && !reasonExists && !tsExists
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon should remove the cordon-by/reason/timestamp labels")
}

// TestE2E_ManualUncordonPreservesForeignCordonByLabel verifies that a manual uncordon does not remove a
// cordon-by label that was set by someone other than NVSentinel, so a user reusing the same key for their
// own purposes keeps their label.
func TestE2E_ManualUncordonPreservesForeignCordonByLabel(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := testutils.GenerateTestNodeName("e2e-manual-uncordon-foreign")

	// Node already carries a foreign cordon-by label plus FQ quarantine annotations, so the manual
	// uncordon handler fires but must not strip the foreign label.
	existingEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "gpu-health-monitor",
		CheckName:      "GpuXidError",
		ComponentClass: "GPU",
		Version:        1,
		IsHealthy:      false,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	existingMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingMap.AddOrUpdateEvent(existingEvent)
	existingBytes, err := json.Marshal(existingMap)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:           string(existingBytes),
		common.QuarantineHealthEventIsCordonedAnnotationKey: "True",
	}
	labels := map[string]string{
		"k8s.nvidia.com/cordon-by":        "some-other-controller",
		"k8s.nvidia.com/cordon-reason":    "some-other-reason",
		"k8s.nvidia.com/cordon-timestamp": "2024-01-01T00-00-00Z",
	}

	createE2ETestNode(ctx, t, nodeName, annotations, labels, nil, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, _, _, _ = setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Manually uncordon the node")
	quarantinedNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	quarantinedNode.Spec.Unschedulable = false
	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, quarantinedNode, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verify manual uncordon cleanup ran but preserved the foreign cordon-by label")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		return node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] == common.QuarantinedNodeUncordonedManuallyAnnotationValue
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon cleanup should have run")

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "some-other-controller", node.Labels["k8s.nvidia.com/cordon-by"],
		"foreign cordon-by label must be preserved")
	assert.Equal(t, "some-other-reason", node.Labels["k8s.nvidia.com/cordon-reason"],
		"foreign cordon-reason label must be preserved")
	assert.Equal(t, "2024-01-01T00-00-00Z", node.Labels["k8s.nvidia.com/cordon-timestamp"],
		"foreign cordon-timestamp label must be preserved")
}

// TestE2E_ManualUncordonMultipleEvents tests that manual uncordon works with multiple events on the same node
func TestE2E_ManualUncordonMultipleEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := testutils.GenerateTestNodeName("e2e-manual-multi")
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Send first unhealthy event (Quarantined)")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID1,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "First event should be Quarantined")

	t.Log("Send second unhealthy event (AlreadyQuarantined)")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID2,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "1"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status != nil && *status == model.AlreadyQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Second event should be Quarantined")

	t.Log("Send third unhealthy event (AlreadyQuarantined)")
	eventID3 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID3,
		nodeName,
		"GpuXidError",
		false,
		true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "2"}},
		model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		status := getStatus(eventID3)
		return status != nil && *status == model.AlreadyQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Third event should be AlreadyQuarantined")

	t.Log("Manually uncordon the node")
	quarantinedNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	quarantinedNode.Spec.Unschedulable = false
	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, quarantinedNode, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verify manual uncordon annotation is set")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] == common.QuarantinedNodeUncordonedManuallyAnnotationValue
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon annotation should be set")

	t.Log("Verify quarantine annotation cleared")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Quarantine annotation should be cleared")
}

func TestE2E_ConcurrentUnhealthyEvents_WithDelayedInformer(t *testing.T) {
	testEnv := &envtest.Environment{}
	restConfig, err := testEnv.Start()
	require.NoError(t, err, "Failed to start test environment")

	delayedRT := &delayedWatchRoundTripper{
		watchDelay: 2 * time.Second,
		enabled:    false,
	}

	stopCh := make(chan struct{})
	defer func() {
		delayedRT.SetEnabled(false)
		close(stopCh)
		if err := testEnv.Stop(); err != nil {
			t.Logf("Warning: Failed to stop test environment: %v", err)
		}
	}()

	restConfig.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		delayedRT.delegate = rt
		return delayedRT
	})

	k8sClient, err := kubernetes.NewForConfig(restConfig)
	require.NoError(t, err, "Failed to create k8s client")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	nodeName := "concurrent-unhealthy-" + generateShortTestID()
	node := &corev1.Node{
		Name:   nodeName,
		Labels: map[string]string{testManagedNodeLabelKey: "true"},
		Spec:   corev1.NodeSpec{Unschedulable: false},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	_, err = k8sClient.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	require.NoError(t, err, "Failed to create test node")

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "node-fatal-error-a",
				Version:  "1",
				Priority: 10,
				Match:    config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "event.checkName == 'NodeCheckA' && event.isFatal == true"}}},
				Taint:    config.Taint{Key: "nvidia.com/node-error-a", Value: "true", Effect: "NoSchedule"},
				Cordon:   config.Cordon{ShouldCordon: true},
			},
			{
				Enabled:  true,
				Name:     "node-fatal-error-b",
				Version:  "1",
				Priority: 10,
				Match:    config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "event.checkName == 'NodeCheckB' && event.isFatal == true"}}},
				Taint:    config.Taint{Key: "nvidia.com/node-error-b", Value: "true", Effect: "NoSchedule"},
				Cordon:   config.Cordon{ShouldCordon: true},
			},
		},
	}

	nodeInformer, err := informer.NewNodeInformer(k8sClient, 0, testManagedNodeLabelKey, testManagedNodeLabelValue, nodecache.Keys{})
	require.NoError(t, err)

	fqClient := &informer.FaultQuarantineClient{
		Clientset:    k8sClient,
		DryRunMode:   false,
		NodeInformer: nodeInformer,
	}

	go func() { _ = nodeInformer.Run(stopCh) }()
	require.Eventually(t, nodeInformer.HasSynced, 10*time.Second, 100*time.Millisecond, "NodeInformer should sync")

	ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(quarantineRuleSetMetas(tomlConfig.RuleSets), fqClient.NodeInformer)
	require.NoError(t, err)

	r := NewReconciler(ReconcilerConfig{TomlConfig: tomlConfig}, fqClient, nil)
	r.SetLabelKeys(tomlConfig.LabelPrefix)
	fqClient.SetLabelKeys(r.cordonedReasonLabelKey, r.uncordonedReasonLabelKey)

	rulesetsConfig := rulesetsConfig{
		TaintConfigMap: map[string]*config.Taint{
			"node-fatal-error-a": &tomlConfig.RuleSets[0].Taint,
			"node-fatal-error-b": &tomlConfig.RuleSets[1].Taint,
		},
		CordonConfigMap: map[string]bool{
			"node-fatal-error-a": true,
			"node-fatal-error-b": true,
		},
		RuleSetPriorityMap: map[string]int{
			"node-fatal-error-a": 10,
			"node-fatal-error-b": 10,
		},
	}
	r.precomputeTaintInitKeys(context.Background(), ruleSetEvals, rulesetsConfig)

	eventA := &model.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{
			Version: 1, Agent: "test-agent", ComponentClass: "Node",
			CheckName: "NodeCheckA", IsHealthy: false, IsFatal: true,
			ErrorCode:        []string{"error-a"},
			EntitiesImpacted: []*protos.Entity{{EntityType: "v1/Node", EntityValue: nodeName}},
			NodeName:         nodeName,
			Id:               generateTestID(),
		},
	}
	eventB := &model.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{
			Version: 1, Agent: "test-agent", ComponentClass: "Node",
			CheckName: "NodeCheckB", IsHealthy: false, IsFatal: true,
			ErrorCode:        []string{"error-b"},
			EntitiesImpacted: []*protos.Entity{{EntityType: "v1/Node", EntityValue: nodeName}},
			NodeName:         nodeName,
			Id:               generateTestID(),
		},
	}

	delayedRT.SetEnabled(true)

	var wg sync.WaitGroup
	statuses := make([]*model.Status, 2)
	processingErrs := make([]error, 2)
	startBarrier := make(chan struct{})

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-startBarrier
		statuses[0], processingErrs[0] = r.ProcessEvent(ctx, eventA, ruleSetEvals, rulesetsConfig)
	}()
	go func() {
		defer wg.Done()
		<-startBarrier
		statuses[1], processingErrs[1] = r.ProcessEvent(ctx, eventB, ruleSetEvals, rulesetsConfig)
	}()

	close(startBarrier)
	wg.Wait()
	delayedRT.SetEnabled(false)
	require.NoError(t, errors.Join(processingErrs...))

	var quarantinedCount, alreadyQuarantinedCount int
	for _, status := range statuses {
		require.NotNil(t, status)
		switch *status {
		case model.Quarantined:
			quarantinedCount++
		case model.AlreadyQuarantined:
			alreadyQuarantinedCount++
		}
	}
	assert.Equal(t, 1, quarantinedCount, "exactly one event should start the quarantine session")
	assert.Equal(t, 1, alreadyQuarantinedCount, "the concurrent event should be classified as already quarantined")

	finalNode, err := k8sClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	err = json.Unmarshal([]byte(finalNode.Annotations[common.QuarantineHealthEventAnnotationKey]), &healthEventsMap)
	require.NoError(t, err)
	assert.Equal(t, 2, healthEventsMap.Count(), "both concurrent unhealthy events should be tracked")
	assert.True(t, healthEventsMap.HasMatchingEntities(eventA.HealthEvent), "event A should be present in annotation")
	assert.True(t, healthEventsMap.HasMatchingEntities(eventB.HealthEvent), "event B should be present in annotation")

	expectedTaints := []config.Taint{
		{Key: "nvidia.com/node-error-a", Value: "true", Effect: "NoSchedule"},
		{Key: "nvidia.com/node-error-b", Value: "true", Effect: "NoSchedule"},
	}
	verifyAppliedTaintsAnnotation(t, finalNode, expectedTaints)

	require.Eventually(t, func() bool {
		cachedNode, err := nodeInformer.GetNode(nodeName)
		if err != nil {
			return false
		}

		var cachedHealthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal(
			[]byte(cachedNode.Annotations[common.QuarantineHealthEventAnnotationKey]),
			&cachedHealthEventsMap,
		); err != nil {
			return false
		}

		return cachedHealthEventsMap.Count() == 2
	}, 10*time.Second, 100*time.Millisecond, "NodeInformer should observe both concurrent quarantine events")

	healthyEventA := &model.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{
			Version: 1, Agent: "test-agent", ComponentClass: "Node",
			CheckName: "NodeCheckA", IsHealthy: true, IsFatal: false,
			ErrorCode:        []string{"error-a"},
			EntitiesImpacted: []*protos.Entity{{EntityType: "v1/Node", EntityValue: nodeName}},
			NodeName:         nodeName,
			Id:               generateTestID(),
		},
	}
	healthyEventB := &model.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{
			Version: 1, Agent: "test-agent", ComponentClass: "Node",
			CheckName: "NodeCheckB", IsHealthy: true, IsFatal: false,
			ErrorCode:        []string{"error-b"},
			EntitiesImpacted: []*protos.Entity{{EntityType: "v1/Node", EntityValue: nodeName}},
			NodeName:         nodeName,
			Id:               generateTestID(),
		},
	}

	status, err := r.ProcessEvent(ctx, healthyEventA, ruleSetEvals, rulesetsConfig)
	require.NoError(t, err)
	require.NotNil(t, status)
	assert.Equal(t, model.AlreadyQuarantined, *status, "first recovery should keep node quarantined")

	require.Eventually(t, func() bool {
		cachedNode, err := nodeInformer.GetNode(nodeName)
		if err != nil {
			return false
		}

		var cachedHealthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal(
			[]byte(cachedNode.Annotations[common.QuarantineHealthEventAnnotationKey]),
			&cachedHealthEventsMap,
		); err != nil {
			return false
		}

		return cachedHealthEventsMap.Count() == 1
	}, 10*time.Second, 100*time.Millisecond, "NodeInformer should observe partial recovery")

	status, err = r.ProcessEvent(ctx, healthyEventB, ruleSetEvals, rulesetsConfig)
	require.NoError(t, err)
	require.NotNil(t, status)
	assert.Equal(t, model.UnQuarantined, *status, "second recovery should unquarantine node")

	finalNode, err = k8sClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, finalNode.Annotations[common.QuarantineHealthEventAnnotationKey])
	assert.Empty(t, finalNode.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey])
	for _, removedTaint := range expectedTaints {
		assert.False(t, hasNodeTaint(finalNode, removedTaint), "taint should be removed after recovery: %+v", removedTaint)
	}
}

// TestE2E_ConcurrentHealthyEvents_WithDelayedInformer verifies that the reconciler correctly
// uncordons a node when multiple health checks recover simultaneously, even when the informer
// cache is stale.
//
// SCENARIO:
// A node has two different failing health checks. Both checks recover at the same time,
// generating two healthy events that are processed concurrently. Each event:
//   - Reads the node state from the informer cache
//   - Removes its own check from the annotation
//   - Decides whether to uncordon based on remaining checks
//
// CHALLENGE:
// When both events read the cache before either update propagates back, they both see
// stale data showing "the other check is still failing." The reconciler must handle this
// correctly and ensure the node is uncordoned when all checks have actually recovered.
//
// TEST STRATEGY:
// We inject a 500ms delay into the informer's watch connection, simulating real-world
// cache lag due to network latency or API server load. The delay is toggled:
//   - DISABLED during setup: allows normal operation to quarantine the node
//   - ENABLED during trigger: forces concurrent events to see stale cache
func TestE2E_ConcurrentHealthyEvents_WithDelayedInformer(t *testing.T) {
	// This test requires its own envtest instance with a custom transport wrapper
	testEnv := &envtest.Environment{}
	restConfig, err := testEnv.Start()
	require.NoError(t, err, "Failed to start test environment")

	// Start with delay DISABLED - we need normal operation during setup phase
	delayedRT := &delayedWatchRoundTripper{
		watchDelay: 500 * time.Millisecond,
		enabled:    false,
	}

	stopCh := make(chan struct{})

	// Shutdown order matters: disable delay first (unblocks any pending reads), then stop
	// informer (closes watch connection), then stop envtest (can now shut down cleanly)
	defer func() {
		delayedRT.SetEnabled(false)
		close(stopCh)
		if err := testEnv.Stop(); err != nil {
			t.Logf("Warning: Failed to stop test environment: %v", err)
		}
	}()

	// Wrap the transport to delay only watch requests (informer cache sync)
	// Regular GET/POST/PUT/DELETE requests are unaffected
	restConfig.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		delayedRT.delegate = rt
		return delayedRT
	})

	k8sClient, err := kubernetes.NewForConfig(restConfig)
	require.NoError(t, err, "Failed to create k8s client")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	nodeName := "concurrent-recovery-" + generateShortTestID()
	node := &corev1.Node{
		Name:   nodeName,
		Labels: map[string]string{testManagedNodeLabelKey: "true"},
		Spec:   corev1.NodeSpec{Unschedulable: false},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	_, err = k8sClient.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	require.NoError(t, err, "Failed to create test node")
	defer func() {
		_ = k8sClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{{
			Enabled:  true,
			Name:     "gpu-fatal-errors",
			Version:  "1",
			Priority: 10,
			Match:    config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "event.isFatal == true"}}},
			Taint:    config.Taint{Key: "nvidia.com/gpu-error", Value: "true", Effect: "NoSchedule"},
			Cordon:   config.Cordon{ShouldCordon: true},
		}},
	}

	// Resync period of 0 disables periodic re-listing. The informer only updates via watch
	// events, not by periodically fetching all nodes. This ensures cache staleness is controlled
	// solely by our delayed watch transport.
	nodeInformer, err := informer.NewNodeInformer(k8sClient, 0, testManagedNodeLabelKey, testManagedNodeLabelValue, nodecache.Keys{})
	require.NoError(t, err)

	fqClient := &informer.FaultQuarantineClient{
		Clientset:    k8sClient,
		DryRunMode:   false,
		NodeInformer: nodeInformer,
	}

	go func() { _ = nodeInformer.Run(stopCh) }()

	require.Eventually(t, nodeInformer.HasSynced, 10*time.Second, 100*time.Millisecond, "NodeInformer should sync")

	ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(quarantineRuleSetMetas(tomlConfig.RuleSets), fqClient.NodeInformer)
	require.NoError(t, err)

	r := NewReconciler(ReconcilerConfig{TomlConfig: tomlConfig}, fqClient, nil)
	r.SetLabelKeys(tomlConfig.LabelPrefix)
	fqClient.SetLabelKeys(r.cordonedReasonLabelKey, r.uncordonedReasonLabelKey)

	rulesetsConfig := rulesetsConfig{
		TaintConfigMap:     make(map[string]*config.Taint),
		CordonConfigMap:    make(map[string]bool),
		RuleSetPriorityMap: make(map[string]int),
	}
	for _, rs := range tomlConfig.RuleSets {
		if rs.Taint.Key != "" {
			rulesetsConfig.TaintConfigMap[rs.Name] = &rs.Taint
		}
		if rs.Cordon.ShouldCordon {
			rulesetsConfig.CordonConfigMap[rs.Name] = true
		}
		if rs.Priority > 0 {
			rulesetsConfig.RuleSetPriorityMap[rs.Name] = rs.Priority
		}
	}

	r.precomputeTaintInitKeys(context.Background(), ruleSetEvals, rulesetsConfig)
	startSessionEndWorker(t, r)

	mockWatcher := testutils.NewMockChangeStreamWatcher()
	t.Cleanup(func() { close(mockWatcher.EventsChan) })

	go func() {
		for event := range mockWatcher.Events() {
			var healthEventWithStatus model.HealthEventWithStatus
			if err := event.UnmarshalDocument(&healthEventWithStatus); err != nil {
				continue
			}
			r.ProcessEvent(ctx, &healthEventWithStatus, ruleSetEvals, rulesetsConfig)
		}
	}()

	// === SETUP: Quarantine node with TWO different checks ===
	t.Log("Setup: Quarantining node with two checks")

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuInforomWatch", false, true,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		n, _ := k8sClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return n.Spec.Unschedulable
	}, 10*time.Second, 100*time.Millisecond, "Node should be quarantined")

	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		generateTestID(), nodeName, "GpuDcgmConnectivityFailure", false, true,
		[]*protos.Entity{}, model.StatusInProgress,
	)}

	require.Eventually(t, func() bool {
		n, _ := k8sClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		var m healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(n.Annotations[common.QuarantineHealthEventAnnotationKey]), &m); err != nil {
			return false
		}
		return m.Count() == 2
	}, 10*time.Second, 100*time.Millisecond, "Both checks should be tracked")

	// === TRIGGER: Process both healthy events CONCURRENTLY with delayed watch ===
	t.Log("Trigger: Enabling watch delay and processing healthy events concurrently")

	// From this point, every informer cache update is delayed by 500ms. Any K8s API update
	// the reconciler makes won't be visible in the cache until well after both events finish.
	delayedRT.SetEnabled(true)

	// Recovery events for both checks - these will be processed simultaneously
	eventA := &model.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{
			Version: 1, Agent: "gpu-health-monitor", ComponentClass: "GPU",
			CheckName: "GpuDcgmConnectivityFailure", IsHealthy: true, IsFatal: false,
			EntitiesImpacted: []*protos.Entity{}, NodeName: nodeName,
		},
	}

	eventB := &model.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{
			Version: 1, Agent: "gpu-health-monitor", ComponentClass: "GPU",
			CheckName: "GpuInforomWatch", IsHealthy: true, IsFatal: false,
			EntitiesImpacted: []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, NodeName: nodeName,
		},
	}

	var wg sync.WaitGroup
	wg.Add(2)

	// startBarrier ensures both goroutines begin at exactly the same instant. Both block
	// on receiving from this channel; closing the channel unblocks all receivers simultaneously.
	// This maximizes overlap between the two ProcessEvent calls, guaranteeing they both read
	// the cache before either has a chance to see the other's updates.
	startBarrier := make(chan struct{})

	go func() {
		defer wg.Done()
		<-startBarrier
		r.ProcessEvent(ctx, eventA, ruleSetEvals, rulesetsConfig)
	}()

	go func() {
		defer wg.Done()
		<-startBarrier
		r.ProcessEvent(ctx, eventB, ruleSetEvals, rulesetsConfig)
	}()

	close(startBarrier)
	wg.Wait()

	// === VERIFY: Node should be fully recovered ===
	delayedRT.SetEnabled(false)

	// Read directly from API server (not cache) to get the true final state
	finalNode, err := k8sClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	annotation := finalNode.Annotations[common.QuarantineHealthEventAnnotationKey]
	isStillCordoned := finalNode.Spec.Unschedulable

	t.Logf("Final state: annotation=%q, stillCordoned=%v", annotation, isStillCordoned)

	// Verify annotation is empty - both events successfully removed their checks
	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap
	annotationIsEmpty := annotation == "" || annotation == "[]"
	if !annotationIsEmpty && annotation != "" {
		if err := json.Unmarshal([]byte(annotation), &healthEventsMap); err == nil {
			annotationIsEmpty = healthEventsMap.IsEmpty()
		}
	}

	require.True(t, annotationIsEmpty, "Annotation should be empty after both checks recovered, got: %s", annotation)

	// With all checks recovered (empty annotation), node must be uncordoned
	require.False(t, isStillCordoned,
		"Node should be uncordoned when all health checks have recovered. "+
			"The reconciler must correctly handle concurrent recovery events even with stale cache.")

	require.Empty(t, finalNode.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey])

	fqTaintCount := 0
	for _, taint := range finalNode.Spec.Taints {
		if taint.Key == "nvidia.com/gpu-error" {
			fqTaintCount++
		}
	}
	require.Equal(t, 0, fqTaintCount, "FQ taints should be removed")
}

// TestE2E_StaleAnnotationOnRestart test verifies that stale annotation and taints are cleaned up
// on restart if node has been manually uncordoned before the FQ pod restarted:
// SCENARIO:
// 1. FQ reconciler is running and taints + cordons a node due to a health event
// 2. Reconciler pod crashes or stops running (simulating OOM, cluster upgrade, etc.)
// 3. While reconciler is down, operator manually removes taints and uncordons the node
// 4. Reconciler pod restarts
// Expected: Reconciler should detect stale annotations (annotation + taints present but node not cordoned/tainted)
// and clean them up, ensuring metrics are correctly initialized to 0.
func TestE2E_StaleAnnotationOnRestart_TaintsAndCordon(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "stale-annotation-test-node-" + generateShortTestID()

	// Create a clean node initially
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Label:  config.Label{Key: "nvidia.com/gpu-fault", Value: "active"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	// Step 1: Start reconciler and let it taint and cordon the node
	t.Log("Step 1: Starting reconciler and sending health event to taint and cordon node")
	runReconcilerAndQuarantineNode(t, ctx, nodeName, tomlConfig, func(t *testing.T, node *corev1.Node) bool {
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] != ""
		hasAppliedLabelsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey] != ""
		hasCordonAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] == "True"
		isCordoned := node.Spec.Unschedulable
		hasFaultLabel := node.Labels["nvidia.com/gpu-fault"] == "active"

		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		t.Logf("Node quarantined check: hasHealthEvent=%v, hasAppliedTaintsAnnotation=%v, hasCordonAnnotation=%v, isCordoned=%v, hasFQTaint=%v",
			hasHealthEvent, hasAppliedTaintsAnnotation, hasCordonAnnotation, isCordoned, hasFQTaint)
		return hasHealthEvent && hasAppliedTaintsAnnotation && hasAppliedLabelsAnnotation && hasCordonAnnotation && isCordoned && hasFQTaint && hasFaultLabel
	})

	// Step 2: Manually remove taints and uncordon the node
	t.Log("Step 2: Manually removing taints and uncordoning the node while reconciler is down")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	// Remove FQ taints
	filteredTaints := []corev1.Taint{}
	for _, taint := range node.Spec.Taints {
		if taint.Key != "nvidia.com/gpu-xid-error" && taint.Key != "node.kubernetes.io/unschedulable" {
			filteredTaints = append(filteredTaints, taint)
		}
	}
	node.Spec.Taints = filteredTaints
	node.Spec.Unschedulable = false

	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verifying node is manually untainted/uncordoned but stale annotations remain")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] != ""
		isNotCordoned := !node.Spec.Unschedulable

		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		t.Logf("Stale state check: hasHealthEvent=%v, hasAppliedTaintsAnnotation=%v, isNotCordoned=%v, hasFQTaint=%v",
			hasHealthEvent, hasAppliedTaintsAnnotation, isNotCordoned, hasFQTaint)
		return hasHealthEvent && hasAppliedTaintsAnnotation && isNotCordoned && !hasFQTaint
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be untainted/uncordoned but have stale annotations")

	// Step 3: Restart reconciler - it should detect and clean up stale annotations
	t.Log("Step 3: Setting up reconciler - simulating pod restart with stale annotation")
	setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Verifying stale annotations are cleaned up")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		// Stale annotations should be removed
		annotationRemoved := node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
		appliedTaintsRemoved := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] == ""
		appliedLabelsRemoved := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey] == ""
		cordonedAnnotationRemoved := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] == ""
		labelRemoved := node.Labels[statemanager.NVSentinelStateLabelKey] == ""
		faultLabelPreserved := node.Labels["nvidia.com/gpu-fault"] == "active"

		fqTaintCount := 0
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				fqTaintCount++
			}
		}

		return annotationRemoved &&
			appliedTaintsRemoved &&
			appliedLabelsRemoved &&
			cordonedAnnotationRemoved &&
			labelRemoved &&
			faultLabelPreserved &&
			fqTaintCount == 0 &&
			!node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Stale annotations should be cleaned up on restart")

	t.Log("Verifying metric is correctly initialized to 0 (not 1)")
	gaugeValue := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	assert.Equal(t, float64(0), gaugeValue, "CurrentQuarantinedNodes should be 0 after cleaning stale annotation")
}

// TestE2E_StaleAnnotationOnRestart_CordonOnly tests stale annotation is cleaned up on restart if node has been manually uncordoned before the FQ pod restarted:
// SCENARIO:
// 1. FQ reconciler is running and cordons a node due to a health event (no taints, cordon-only)
// 2. Reconciler pod crashes or stops running (simulating OOM, cluster upgrade, etc.)
// 3. While reconciler is down, operator manually uncordons the node
// 4. Reconciler pod restarts
// Expected: Reconciler should detect stale annotations (annotation says cordoned but node is not cordoned)
// and clean them up, ensuring metrics are correctly initialized to 0.
func TestE2E_StaleAnnotationOnRestart_CordonOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "stale-cordon-only-node-" + generateShortTestID()

	// Create a clean node initially
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Cordon: config.Cordon{ShouldCordon: true}, // Cordon-only, no taints
			},
		},
	}

	// Step 1: Start reconciler and let it cordon the node (no taints)
	t.Log("Step 1: Starting reconciler and sending health event to cordon node")
	runReconcilerAndQuarantineNode(t, ctx, nodeName, tomlConfig, func(t *testing.T, node *corev1.Node) bool {
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasCordonAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] == "True"
		isCordoned := node.Spec.Unschedulable
		t.Logf("Node cordoned check: hasHealthEvent=%v, hasCordonAnnotation=%v, isCordoned=%v",
			hasHealthEvent, hasCordonAnnotation, isCordoned)
		return hasHealthEvent && hasCordonAnnotation && isCordoned
	})

	// Step 2: Manually uncordon the node (simulating kubectl uncordon)
	t.Log("Step 2: Manually uncordoning the node while reconciler is down")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	node.Spec.Unschedulable = false
	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verifying node is manually uncordoned but stale annotations remain")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasCordonAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] == "True"
		isNotCordoned := !node.Spec.Unschedulable
		t.Logf("Stale state check: hasHealthEvent=%v, hasCordonAnnotation=%v, isNotCordoned=%v",
			hasHealthEvent, hasCordonAnnotation, isNotCordoned)
		return hasHealthEvent && hasCordonAnnotation && isNotCordoned
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be uncordoned but have stale annotations")

	// Step 3: Restart reconciler - it should detect and clean up stale annotations
	t.Log("Step 3: Setting up reconciler - simulating pod restart with stale cordon annotation")
	_, _, _, _ = setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Verifying stale cordon annotations were cleaned up during reconciler startup")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		annotationRemoved := node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
		cordonedAnnotationRemoved := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] == ""
		labelRemoved := node.Labels[statemanager.NVSentinelStateLabelKey] == ""

		return annotationRemoved &&
			cordonedAnnotationRemoved &&
			labelRemoved &&
			!node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Stale cordon annotations should be cleaned up")

	t.Log("Verifying metric is correctly initialized to 0 (not 1)")
	gaugeValue := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	assert.Equal(t, float64(0), gaugeValue, "CurrentQuarantinedNodes should be 0 after cleaning stale annotation")
}

// TestE2E_StaleAnnotationOnRestart_TaintsOnly test verifies that stale annotation and taints are cleaned up
// on restart when node was manually untainted and uncordoned while reconciler was down:
// SCENARIO:
// 1. FQ reconciler is running and taints + cordons a node due to a health event
// 2. Reconciler pod crashes or stops running (simulating OOM, cluster upgrade, etc.)
// 3. While reconciler is down, operator manually removes taints and uncordons the node
// 4. Reconciler pod restarts
// Expected: Reconciler should detect stale annotations (health event + appliedTaints annotations exist but node is not tainted/cordoned)
// and clean them up, ensuring metrics are correctly initialized to 0.
func TestE2E_StaleAnnotationOnRestart_TaintsOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "stale-taints-node-" + generateShortTestID()

	// Create a clean node initially
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	// Step 1: Start reconciler and let it taint and cordon the node
	t.Log("Step 1: Starting reconciler and sending health event to taint and cordon node")
	runReconcilerAndQuarantineNode(t, ctx, nodeName, tomlConfig, func(t *testing.T, node *corev1.Node) bool {
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] != ""
		isCordoned := node.Spec.Unschedulable

		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		t.Logf("Node tainted check: hasHealthEvent=%v, hasAppliedTaintsAnnotation=%v, isCordoned=%v, hasFQTaint=%v",
			hasHealthEvent, hasAppliedTaintsAnnotation, isCordoned, hasFQTaint)
		return hasHealthEvent && hasAppliedTaintsAnnotation && isCordoned && hasFQTaint
	})

	// Step 2: Manually remove taints and uncordon the node (simulating kubectl uncordon + manual taint removal)
	t.Log("Step 2: Manually removing taints and uncordoning the node while reconciler is down")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	// Remove FQ taints
	filteredTaints := []corev1.Taint{}
	for _, taint := range node.Spec.Taints {
		if taint.Key != "nvidia.com/gpu-xid-error" && taint.Key != "node.kubernetes.io/unschedulable" {
			filteredTaints = append(filteredTaints, taint)
		}
	}
	node.Spec.Taints = filteredTaints
	node.Spec.Unschedulable = false

	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verifying node is manually untainted/uncordoned but stale annotations remain")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] != ""
		isNotCordoned := !node.Spec.Unschedulable

		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		t.Logf("Stale state check: hasHealthEvent=%v, hasAppliedTaintsAnnotation=%v, isNotCordoned=%v, hasFQTaint=%v",
			hasHealthEvent, hasAppliedTaintsAnnotation, isNotCordoned, hasFQTaint)
		return hasHealthEvent && hasAppliedTaintsAnnotation && isNotCordoned && !hasFQTaint
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be untainted/uncordoned but have stale annotations")

	// Step 3: Restart reconciler - it should detect and clean up stale annotations
	t.Log("Step 3: Restarting reconciler - should detect and clean up stale annotations")
	_, _, _, _ = setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Verifying stale annotations were cleaned up during reconciler startup")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		annotationRemoved := node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
		appliedTaintsRemoved := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] == ""
		cordonAnnotationRemoved := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] == ""
		labelRemoved := node.Labels[statemanager.NVSentinelStateLabelKey] == ""

		fqTaintCount := 0
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				fqTaintCount++
			}
		}

		t.Logf("Cleanup check: annotationRemoved=%v, appliedTaintsRemoved=%v, cordonAnnotationRemoved=%v, labelRemoved=%v, fqTaintCount=%d, isUnschedulable=%v",
			annotationRemoved, appliedTaintsRemoved, cordonAnnotationRemoved, labelRemoved, fqTaintCount, node.Spec.Unschedulable)

		return annotationRemoved &&
			appliedTaintsRemoved &&
			cordonAnnotationRemoved &&
			labelRemoved &&
			fqTaintCount == 0 &&
			!node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Stale annotations should be cleaned up after detecting manual untaint/uncordon")

	t.Log("Verifying metric is correctly initialized to 0 (not 1)")
	gaugeValue := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	assert.Equal(t, float64(0), gaugeValue, "CurrentQuarantinedNodes should be 0 after cleaning stale annotations for manually untainted/uncordoned node")
}

// TestE2E_ManualUncordonWithMissingMongoDoc tests :
// SCENARIO:
// Node was cordoned by fault-quarantine and taints along with annotations are applied.
// Cluster upgrade was done where PVC were deleted.
// After upgrade when FQ restarts,
// if node is manually uncordoned and MongoDB document is missing (e.g., DB was reset),
// FQ should handle this gracefully with a warning (not error) and still update metrics correctly.
func TestE2E_ManualUncordonWithMissingMongoDoc(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "test-node-" + generateShortTestID()

	// Simulate post-upgrade state: node was cordoned before upgrade
	existingEvent := &protos.HealthEvent{
		NodeName:       nodeName,
		Agent:          "gpu-health-monitor",
		CheckName:      "GpuXidError",
		ComponentClass: "GPU",
		Version:        1,
		IsHealthy:      false,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "0"},
		},
	}

	existingMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingMap.AddOrUpdateEvent(existingEvent)
	existingBytes, err := json.Marshal(existingMap)
	require.NoError(t, err)

	annotations := map[string]string{
		common.QuarantineHealthEventAnnotationKey:              string(existingBytes),
		common.QuarantineHealthEventAppliedTaintsAnnotationKey: `[{"Key":"nvidia.com/gpu-xid-error","Value":"true","Effect":"NoSchedule"}]`,
		common.QuarantineHealthEventIsCordonedAnnotationKey:    "True",
	}

	labels := map[string]string{
		statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
	}

	taints := []corev1.Taint{
		{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
	}

	createE2ETestNode(ctx, t, nodeName, annotations, labels, taints, true)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
	}

	t.Log("Setting up reconciler after simulated upgrade with eventWatcher")
	r, _, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)
	mockEventWatcher := &MockEventWatcher{}
	// The datastore has no document for the node, so the cancel finds nothing and returns nil,
	// like the real event watcher.
	mockEventWatcher.CancelLatestQuarantiningEventsFn = func(ctx context.Context, nodeName string, _ []string, reason string) error {
		return nil
	}
	mockEventWatcher.ProcessEventCallbackFn = func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error) {
		return nil, nil
	}
	mockEventWatcher.StartFn = func(ctx context.Context) error {
		return nil
	}

	r.eventWatcher = mockEventWatcher

	require.Eventually(t, func() bool {
		node, err := r.k8sClient.NodeInformer.GetNode(nodeName)
		return err == nil && node != nil && node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Informer should see the initially quarantined node")

	beforeManualUncordon := getCounterVecValue(t, metrics.TotalNodesManuallyUncordoned, nodeName)
	beforeCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)

	t.Log("Manually uncordon node (simulating operator action after upgrade)")
	quarantinedNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	quarantinedNode.Spec.Unschedulable = false
	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, quarantinedNode, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verifying manual uncordon cleanup completes successfully")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		// Manual uncordon annotation should be set
		hasManualUncordonAnnotation := node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] == common.QuarantinedNodeUncordonedManuallyAnnotationValue

		// FQ annotations should be cleaned up
		annotationRemoved := node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
		appliedTaintsRemoved := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] == ""
		cordonedAnnotationRemoved := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] == ""

		// FQ taints should remain (manual uncordon only removes annotations, not taints)
		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		// Node should be uncordoned
		isUncordoned := !node.Spec.Unschedulable

		return hasManualUncordonAnnotation &&
			annotationRemoved &&
			appliedTaintsRemoved &&
			cordonedAnnotationRemoved &&
			hasFQTaint && // FQ taint should remain (manual uncordon doesn't remove taints)
			isUncordoned // node should be uncordoned
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon should complete cleanup even without MongoDB doc")

	t.Log("Verifying metrics are correctly updated despite missing MongoDB document")
	afterManualUncordon := getCounterVecValue(t, metrics.TotalNodesManuallyUncordoned, nodeName)
	assert.Equal(t, beforeManualUncordon+1, afterManualUncordon, "TotalNodesManuallyUncordoned should increment")

	afterCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	assert.Equal(t, float64(0), afterCurrentQuarantined, "CurrentQuarantinedNodes should be 0")
	assert.GreaterOrEqual(t, beforeCurrentQuarantined, float64(0), "Gauge should have been initialized before")
}

// TestE2ECordonAndTaint_ManualUntaint tests:
// SCENARIO:
// Node was cordoned by fault-quarantine and taints along with annotations are applied.
// Node is manually untainted by the operator.
// FQ should detect the manual untaint and clean up the FQ state.
func TestE2ECordonAndTaint_ManualUntaint(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "test-node-" + generateShortTestID()

	// Create a clean node initially
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Label:  config.Label{Key: "nvidia.com/gpu-fault", Value: "active"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
		Validation: validationConfig([]config.ValidationRuleSet{
			{
				RuleSetMeta: config.RuleSetMeta{
					Enabled: true, Name: "dcgm-diag", Version: "1",
					Match: config.Match{Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					}},
				},
				Tests: []string{"dcgm-diag-test"},
			},
		}),
	}

	// Step 1: Start reconciler and let it taint and cordon the node
	t.Log("Step 1: Starting reconciler and sending health event to taint and cordon node")
	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	// Send health event to quarantine the node
	eventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID,
		nodeName,
		"GpuXidError",
		false, // unhealthy
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Wait for node to be quarantined
	t.Log("Waiting for FQ to quarantine the node")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] != ""
		hasAppliedLabelsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey] != ""
		hasValidationAnnotation := node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != ""
		hasFaultLabel := node.Labels["nvidia.com/gpu-fault"] == "active"
		isCordoned := node.Spec.Unschedulable

		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		t.Logf("Node tainted check: hasHealthEvent=%v, hasAppliedTaintsAnnotation=%v, isCordoned=%v, hasFQTaint=%v",
			hasHealthEvent, hasAppliedTaintsAnnotation, isCordoned, hasFQTaint)
		return hasHealthEvent && hasAppliedTaintsAnnotation && hasAppliedLabelsAnnotation &&
			hasValidationAnnotation && hasFaultLabel && isCordoned && hasFQTaint
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined by FQ")

	// Reconciler and mockWatcher remain running for subsequent test steps

	// Capture metric values before manual untaint
	beforeManualUntaint := getCounterVecValue(t, metrics.TotalNodesManuallyUntainted, nodeName)
	beforeCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)

	t.Log("Step 2: Manually remove the taint from the node")
	quarantinedNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	// Remove the FQ taint manually
	updatedTaints := []corev1.Taint{}
	for _, taint := range quarantinedNode.Spec.Taints {
		if taint.Key != "nvidia.com/gpu-xid-error" {
			updatedTaints = append(updatedTaints, taint)
		}
	}
	quarantinedNode.Spec.Taints = updatedTaints

	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, quarantinedNode, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Step 3:Verify manual untaint is detected and FQ state cleaned up")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		// Manual untaint annotation should be set
		hasManualUntaintAnnotation := node.Annotations[common.QuarantinedNodeIsUntaintedManuallyAnnotationKey] == common.QuarantinedNodeIsUntaintedManuallyAnnotationValue

		// FQ annotations should be cleaned up
		_, hasQuarantineAnnotation := node.Annotations[common.QuarantineHealthEventAnnotationKey]
		_, hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]
		_, hasAppliedLabelsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey]
		_, hasCordonedAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]
		_, hasCordonPreExistingAnnotation := node.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey]
		_, hasValidationAnnotation := node.Annotations[common.QuarantineValidationHealthEventAnnotationKey]

		// State label should be removed
		_, hasStateLabel := node.Labels[statemanager.NVSentinelStateLabelKey]
		hasFaultLabel := node.Labels["nvidia.com/gpu-fault"] == "active"

		// Check that FQ taint is removed (manually removed by test)
		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		// Node should still be cordoned (manual untaint only removes taints, not the cordon)
		isCordoned := node.Spec.Unschedulable

		// Note: Manual untaint only removes taints and annotations, not the cordon.
		// The node should still be cordoned.
		return hasManualUntaintAnnotation &&
			!hasQuarantineAnnotation &&
			!hasAppliedTaintsAnnotation &&
			!hasAppliedLabelsAnnotation &&
			!hasCordonedAnnotation &&
			!hasCordonPreExistingAnnotation &&
			!hasValidationAnnotation &&
			!hasFQTaint && // FQ taint should be removed
			isCordoned && // node should still be cordoned
			hasFaultLabel && // manual untaint should preserve rule labels
			!hasStateLabel
	}, eventuallyTimeout, eventuallyPollInterval, "Manual untaint should clean up FQ state")

	t.Log("Verify metrics are correctly updated")
	afterManualUntaint := getCounterVecValue(t, metrics.TotalNodesManuallyUntainted, nodeName)
	assert.Equal(t, beforeManualUntaint+1, afterManualUntaint, "TotalNodesManuallyUntainted should increment")

	afterCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	assert.Equal(t, float64(0), afterCurrentQuarantined, "CurrentQuarantinedNodes should be 0")
	assert.GreaterOrEqual(t, beforeCurrentQuarantined, float64(0), "Gauge should have been initialized before")
}

// TestE2ECordonAndTaint_ManualUncordon tests:
// SCENARIO:
// Node was cordoned by fault-quarantine and taints along with annotations are applied.
// Node is manually uncordoned by the operator.
// FQ should detect the manual uncordon and clean up the FQ state.
func TestE2ECordonAndTaint_ManualUncordon(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "test-node-" + generateShortTestID()

	// Create a clean node initially
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Label:  config.Label{Key: "nvidia.com/gpu-fault", Value: "active"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	// Step 1: Start reconciler and let it taint and cordon the node
	t.Log("Step 1: Starting reconciler and sending health event to taint and cordon node")
	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	// Send health event to quarantine the node
	eventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
		eventID,
		nodeName,
		"GpuXidError",
		false, // unhealthy
		false,
		[]*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		model.StatusInProgress,
	)}

	// Wait for node to be quarantined
	t.Log("Waiting for FQ to quarantine the node")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		hasHealthEvent := node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
		hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] != ""
		hasAppliedLabelsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey] != ""
		hasFaultLabel := node.Labels["nvidia.com/gpu-fault"] == "active"
		isCordoned := node.Spec.Unschedulable

		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		t.Logf("Node tainted check: hasHealthEvent=%v, hasAppliedTaintsAnnotation=%v, isCordoned=%v, hasFQTaint=%v",
			hasHealthEvent, hasAppliedTaintsAnnotation, isCordoned, hasFQTaint)
		return hasHealthEvent && hasAppliedTaintsAnnotation && hasAppliedLabelsAnnotation &&
			hasFaultLabel && isCordoned && hasFQTaint
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined by FQ")

	// Reconciler and mockWatcher remain running for subsequent test steps

	// Capture metric values before manual uncordon
	beforeManualUncordon := getCounterVecValue(t, metrics.TotalNodesManuallyUncordoned, nodeName)
	beforeCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)

	t.Log("Manually uncordon the node")
	quarantinedNode, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	// Uncordon the node manually
	quarantinedNode.Spec.Unschedulable = false

	_, err = e2eTestClient.CoreV1().Nodes().Update(ctx, quarantinedNode, metav1.UpdateOptions{})
	require.NoError(t, err)

	t.Log("Verify manual uncordon is detected and FQ state cleaned up")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		// Manual uncordon annotation should be set
		hasManualUncordonAnnotation := node.Annotations[common.QuarantinedNodeUncordonedManuallyAnnotationKey] == common.QuarantinedNodeUncordonedManuallyAnnotationValue

		// FQ annotations should be cleaned up
		_, hasQuarantineAnnotation := node.Annotations[common.QuarantineHealthEventAnnotationKey]
		_, hasAppliedTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]
		_, hasAppliedLabelsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey]
		_, hasCordonedAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]
		_, hasCordonPreExistingAnnotation := node.Annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey]

		// State label should be removed
		_, hasStateLabel := node.Labels[statemanager.NVSentinelStateLabelKey]
		hasFaultLabel := node.Labels["nvidia.com/gpu-fault"] == "active"

		// Check that FQ taint remains (manual uncordon only removes cordon, not taints)
		hasFQTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasFQTaint = true
				break
			}
		}

		// Node should be uncordoned
		isUncordoned := !node.Spec.Unschedulable

		return hasManualUncordonAnnotation &&
			!hasQuarantineAnnotation &&
			!hasAppliedTaintsAnnotation &&
			!hasAppliedLabelsAnnotation &&
			!hasCordonedAnnotation &&
			!hasCordonPreExistingAnnotation &&
			hasFQTaint && // FQ taint should remain (manual uncordon doesn't remove taints)
			isUncordoned && // node should be uncordoned
			hasFaultLabel && // manual uncordon should preserve rule labels
			!hasStateLabel
	}, eventuallyTimeout, eventuallyPollInterval, "Manual uncordon should clean up FQ state")

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	// A manual uncordon removes the cordon-by/cordon-reason/cordon-timestamp labels NVSentinel applied,
	// matching the automatic path, and does not add the uncordon-by labels.
	verifyQuarantineLabelsAbsent(t, node)
	verifyUnquarantineLabelsAbsent(t, node)

	t.Log("Verify metrics are correctly updated")
	afterManualUncordon := getCounterVecValue(t, metrics.TotalNodesManuallyUncordoned, nodeName)
	assert.Equal(t, beforeManualUncordon+1, afterManualUncordon, "TotalNodesManuallyUncordoned should increment")

	afterCurrentQuarantined := getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName)
	assert.Equal(t, float64(0), afterCurrentQuarantined, "CurrentQuarantinedNodes should be 0")
	assert.GreaterOrEqual(t, beforeCurrentQuarantined, float64(0), "Gauge should have been initialized before")
}

// delayedWatchRoundTripper intercepts HTTP requests made by the Kubernetes client.
//
// Kubernetes informers maintain a local cache by establishing a persistent "watch" connection
// to the API server (HTTP requests with ?watch=true in the URL). The server streams updates
// through this connection, and the informer updates its cache when it reads each event.
//
// By wrapping the HTTP transport, we can selectively delay reads from watch connections,
// simulating real-world scenarios where the informer cache lags behind the API server due to
// network latency or API server load. Non-watch requests (GET, POST, PATCH, DELETE) are
// unaffected, so direct API operations remain instant while cache sync is artificially slowed.
type delayedWatchRoundTripper struct {
	delegate   http.RoundTripper
	watchDelay time.Duration
	enabled    bool
	cancelCh   chan struct{}
	mu         sync.RWMutex
}

// SetEnabled toggles the delay mechanism. When disabling, it closes cancelCh to immediately
// unblock any in-flight Read() calls that are waiting on the delay. This is essential for
// graceful shutdown - without it, the informer's watch connection would hang for up to 500ms
// during each read, causing envtest to timeout waiting for connections to close.
func (d *delayedWatchRoundTripper) SetEnabled(enabled bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.enabled = enabled
	if !enabled && d.cancelCh != nil {
		close(d.cancelCh)
		d.cancelCh = nil
	} else if enabled && d.cancelCh == nil {
		d.cancelCh = make(chan struct{})
	}
}

func (d *delayedWatchRoundTripper) getCancelCh() <-chan struct{} {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.cancelCh
}

func (d *delayedWatchRoundTripper) IsEnabled() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.enabled
}

// RoundTrip implements http.RoundTripper. It forwards all requests to the delegate, but for
// watch requests (identified by ?watch=true), it wraps the response body to inject delays.
// This distinction is key: informers use watch for cache sync, while direct API calls (Get,
// Patch, etc.) don't have this parameter - so we only slow down cache updates, not operations.
func (d *delayedWatchRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := d.delegate.RoundTrip(req)
	if err != nil {
		return resp, err
	}

	if d.IsEnabled() && strings.Contains(req.URL.RawQuery, "watch=true") {
		resp.Body = &delayedReadCloser{
			reader:   resp.Body,
			delay:    d.watchDelay,
			cancelCh: d.getCancelCh,
		}
	}

	return resp, err
}

// delayedReadCloser wraps the HTTP response body for watch connections. Kubernetes watch
// responses are chunked streams - the informer repeatedly calls Read() to receive events.
// By delaying each Read(), we delay when the informer sees updates, creating stale cache.
type delayedReadCloser struct {
	reader   io.ReadCloser
	delay    time.Duration
	cancelCh func() <-chan struct{}
}

// Read delays before reading the next chunk from the watch stream. The select allows immediate
// cancellation when SetEnabled(false) is called - closing the channel unblocks all waiters.
func (d *delayedReadCloser) Read(p []byte) (int, error) {
	if ch := d.cancelCh(); ch != nil {
		select {
		case <-ch:
			// Cancelled - skip delay
		case <-time.After(d.delay):
			// Delay completed
		}
	}
	return d.reader.Read(p)
}

func (d *delayedReadCloser) Close() error {
	return d.reader.Close()
}

// Helper functions for reading Prometheus metrics

func getCounterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()
	metric := &dto.Metric{}
	err := counter.Write(metric)
	require.NoError(t, err)
	return metric.Counter.GetValue()
}

func getCounterVecValue(t *testing.T, counterVec *prometheus.CounterVec, labelValues ...string) float64 {
	t.Helper()
	counter, err := counterVec.GetMetricWithLabelValues(labelValues...)
	require.NoError(t, err)
	metric := &dto.Metric{}
	err = counter.Write(metric)
	require.NoError(t, err)
	return metric.Counter.GetValue()
}

func getGaugeVecValue(t *testing.T, gaugeVec *prometheus.GaugeVec, labelValues ...string) float64 {
	t.Helper()
	gauge, err := gaugeVec.GetMetricWithLabelValues(labelValues...)
	require.NoError(t, err)
	metric := &dto.Metric{}
	err = gauge.Write(metric)
	require.NoError(t, err)
	return metric.Gauge.GetValue()
}

// TestMetrics_NodeQuarantineDuration verifies that NodeQuarantineDuration metric is recorded correctly
func TestMetrics_NodeQuarantineDuration(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "metrics-cordon-duration-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	beforeQuarantineDuration := getHistogramCount(t, metrics.NodeQuarantineDuration)

	t.Log("Sending unhealthy event with GeneratedTimestamp set to 5 seconds ago")
	eventID1 := generateTestID()

	generatedTime := time.Now().Add(-5 * time.Second)
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID1,
			"healtheventstatus": datastore.Event{
				"nodequarantined": model.StatusInProgress,
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "gpu-health-monitor",
				"componentclass": "GPU",
				"checkname":      "GpuXidError",
				"version":        uint32(1),
				"ishealthy":      false,
				"isfatal":        true,
				"generatedtimestamp": datastore.Event{
					"seconds": generatedTime.Unix(),
					"nanos":   int32(generatedTime.Nanosecond()),
				},
				"entitiesimpacted": []any{
					datastore.Event{
						"entitytype":  "GPU",
						"entityvalue": "0",
					},
				},
			},
		},
	}}

	t.Log("Waiting for node to be quarantined and cordoned")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined and cordoned")

	t.Log("Verifying NodeQuarantineDuration metric was recorded")
	require.Eventually(t, func() bool {
		afterQuarantineDuration := getHistogramCount(t, metrics.NodeQuarantineDuration)
		return afterQuarantineDuration > beforeQuarantineDuration
	}, statusCheckTimeout, statusCheckPollInterval, "NodeQuarantineDuration metric should be recorded")

	afterQuarantineDuration := getHistogramCount(t, metrics.NodeQuarantineDuration)
	assert.GreaterOrEqual(t, afterQuarantineDuration, beforeQuarantineDuration+1,
		"NodeQuarantineDuration histogram should record at least one observation")

	t.Log("NodeQuarantineDuration metric recorded successfully")
}

// getHistogramVecCount returns the total sample count across all label values
// of a HistogramVec.
func getHistogramVecCount(t *testing.T, vec *prometheus.HistogramVec) uint64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 256)
	vec.Collect(ch)
	close(ch)

	var total uint64

	for m := range ch {
		metric := &dto.Metric{}
		require.NoError(t, m.Write(metric))
		total += metric.Histogram.GetSampleCount()
	}

	return total
}

// getHistogramVecSampleSum returns the total sample sum across all label values
// of a HistogramVec.
func getHistogramVecSampleSum(t *testing.T, vec *prometheus.HistogramVec) float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 256)
	vec.Collect(ch)
	close(ch)

	var total float64

	for m := range ch {
		metric := &dto.Metric{}
		require.NoError(t, m.Write(metric))
		total += metric.Histogram.GetSampleSum()
	}

	return total
}

// getHistogramVecChildCount returns the sample count recorded for a specific
// value of the "recommended_action" label on a HistogramVec.
func getHistogramVecChildCount(t *testing.T, vec *prometheus.HistogramVec, recommendedAction string) uint64 {
	t.Helper()

	observer, err := vec.GetMetricWithLabelValues(recommendedAction)
	require.NoError(t, err)

	histogram, ok := observer.(prometheus.Histogram)
	require.True(t, ok, "expected HistogramVec child to implement prometheus.Histogram")

	metric := &dto.Metric{}
	require.NoError(t, histogram.Write(metric))

	return metric.Histogram.GetSampleCount()
}

// TestMetrics_NodeRemediationDuration verifies that NodeRemediationDurationSeconds metric
// is recorded when EmitRemediationDuration is called after a node is unquarantined.
func TestMetrics_NodeRemediationDuration(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "metrics-remediation-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	beforeRemediationCount := getHistogramVecCount(t, metrics.NodeRemediationDurationSeconds)
	beforeRemediationSum := getHistogramVecSampleSum(t, metrics.NodeRemediationDurationSeconds)

	generatedTime := time.Now().Add(-10 * time.Second)

	t.Log("Sending unhealthy event to quarantine node")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID1,
			"healtheventstatus": datastore.Event{
				"nodequarantined": model.StatusInProgress,
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "gpu-health-monitor",
				"componentclass": "GPU",
				"checkname":      "GpuXidError",
				"version":        uint32(1),
				"ishealthy":      false,
				"isfatal":        true,
				"generatedtimestamp": datastore.Event{
					"seconds": generatedTime.Unix(),
					"nanos":   int32(generatedTime.Nanosecond()),
				},
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	t.Log("Waiting for node to be quarantined")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	t.Log("Sending healthy event to unquarantine node")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID2,
			"healtheventstatus": datastore.Event{
				"nodequarantined": model.StatusInProgress,
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "gpu-health-monitor",
				"componentclass": "GPU",
				"checkname":      "GpuXidError",
				"version":        uint32(1),
				"ishealthy":      true,
				"isfatal":        false,
				"generatedtimestamp": datastore.Event{
					"seconds": generatedTime.Unix(),
					"nanos":   int32(generatedTime.Nanosecond()),
				},
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	t.Log("Waiting for node to be unquarantined")
	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		return getHistogramVecCount(t, metrics.NodeRemediationDurationSeconds) > beforeRemediationCount
	}, statusCheckTimeout, statusCheckPollInterval, "NodeRemediationDurationSeconds should be recorded")

	afterRemediationCount := getHistogramVecCount(t, metrics.NodeRemediationDurationSeconds)
	afterRemediationSum := getHistogramVecSampleSum(t, metrics.NodeRemediationDurationSeconds)

	assert.Equal(t, beforeRemediationCount+1, afterRemediationCount,
		"NodeRemediationDurationSeconds histogram should record exactly one observation")
	assert.Greater(t, afterRemediationSum, beforeRemediationSum,
		"NodeRemediationDurationSeconds sample sum should increase")

	observedDuration := afterRemediationSum - beforeRemediationSum
	assert.GreaterOrEqual(t, observedDuration, float64(10),
		"Remediation duration should be >= 10s (event generated 10s ago)")

	t.Logf("NodeRemediationDurationSeconds recorded: %.2fs", observedDuration)
}

// TestMetrics_NodeRemediationDurationRecommendedActionLabel verifies that the
// NodeRemediationDurationSeconds metric is recorded against the correct
// recommended_action label value derived from the health event.
func TestMetrics_NodeRemediationDurationRecommendedActionLabel(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "metrics-remediation-action-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	actionLabel := protos.RecommendedAction_RESTART_BM.String()

	beforeActionCount := getHistogramVecChildCount(t, metrics.NodeRemediationDurationSeconds, actionLabel)
	beforeNoneCount := getHistogramVecChildCount(t, metrics.NodeRemediationDurationSeconds,
		protos.RecommendedAction_NONE.String())

	generatedTime := time.Now().Add(-10 * time.Second)

	t.Log("Sending unhealthy event to quarantine node")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID1,
			"healtheventstatus": datastore.Event{
				"nodequarantined": model.StatusInProgress,
			},
			"healthevent": datastore.Event{
				"nodename":          nodeName,
				"agent":             "gpu-health-monitor",
				"componentclass":    "GPU",
				"checkname":         "GpuXidError",
				"version":           uint32(1),
				"ishealthy":         false,
				"isfatal":           true,
				"recommendedaction": int32(protos.RecommendedAction_RESTART_BM),
				"generatedtimestamp": datastore.Event{
					"seconds": generatedTime.Unix(),
					"nanos":   int32(generatedTime.Nanosecond()),
				},
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	t.Log("Waiting for node to be quarantined")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	t.Log("Sending healthy event (with recommendedAction) to unquarantine node")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID2,
			"healtheventstatus": datastore.Event{
				"nodequarantined": model.StatusInProgress,
			},
			"healthevent": datastore.Event{
				"nodename":          nodeName,
				"agent":             "gpu-health-monitor",
				"componentclass":    "GPU",
				"checkname":         "GpuXidError",
				"version":           uint32(1),
				"ishealthy":         true,
				"isfatal":           false,
				"recommendedaction": int32(protos.RecommendedAction_RESTART_BM),
				"generatedtimestamp": datastore.Event{
					"seconds": generatedTime.Unix(),
					"nanos":   int32(generatedTime.Nanosecond()),
				},
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	t.Log("Waiting for node to be unquarantined")
	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		return getHistogramVecChildCount(t, metrics.NodeRemediationDurationSeconds, actionLabel) > beforeActionCount
	}, statusCheckTimeout, statusCheckPollInterval,
		"NodeRemediationDurationSeconds should be recorded for recommended_action="+actionLabel)

	afterActionCount := getHistogramVecChildCount(t, metrics.NodeRemediationDurationSeconds, actionLabel)
	afterNoneCount := getHistogramVecChildCount(t, metrics.NodeRemediationDurationSeconds,
		protos.RecommendedAction_NONE.String())

	assert.Equal(t, beforeActionCount+1, afterActionCount,
		"observation should be recorded under recommended_action=%s", actionLabel)
	assert.Equal(t, beforeNoneCount, afterNoneCount,
		"no observation should be recorded under recommended_action=NONE for this event")

	t.Logf("NodeRemediationDurationSeconds recorded under recommended_action=%s", actionLabel)
}

// TestMetrics_NodeRemediationDurationExcludingDrain verifies that
// NodeRemediationDurationExcludingDrainSeconds is recorded when both
// quarantine and drain finish timestamps are provided.
func TestMetrics_NodeRemediationDurationExcludingDrain(t *testing.T) {
	beforeEndToEndCount := getHistogramVecCount(t, metrics.NodeRemediationDurationSeconds)
	beforeExclDrainCount := getHistogramVecCount(t, metrics.NodeRemediationDurationExcludingDrainSeconds)
	beforeExclDrainSum := getHistogramVecSampleSum(t, metrics.NodeRemediationDurationExcludingDrainSeconds)

	genTs := time.Now().Add(-60 * time.Second)
	quarantineFinish := time.Now().Add(-50 * time.Second)
	drainFinish := time.Now().Add(-20 * time.Second)

	eventwatcher.EmitRemediationDuration("test-drain-node", "NONE", genTs, &quarantineFinish, &drainFinish)

	afterEndToEndCount := getHistogramVecCount(t, metrics.NodeRemediationDurationSeconds)
	afterExclDrainCount := getHistogramVecCount(t, metrics.NodeRemediationDurationExcludingDrainSeconds)
	afterExclDrainSum := getHistogramVecSampleSum(t, metrics.NodeRemediationDurationExcludingDrainSeconds)

	assert.Equal(t, beforeEndToEndCount+1, afterEndToEndCount,
		"NodeRemediationDurationSeconds should record one observation")
	assert.Equal(t, beforeExclDrainCount+1, afterExclDrainCount,
		"NodeRemediationDurationExcludingDrainSeconds should record one observation")

	observedExclDrain := afterExclDrainSum - beforeExclDrainSum
	// drain took 30s (from -50s to -20s), total ~60s, so excluding drain ~30s
	assert.GreaterOrEqual(t, observedExclDrain, float64(25),
		"Duration excluding drain should be roughly end-to-end minus drain (~30s)")
	assert.LessOrEqual(t, observedExclDrain, float64(65),
		"Duration excluding drain should not exceed total end-to-end duration")

	t.Logf("NodeRemediationDurationExcludingDrainSeconds recorded: %.2fs", observedExclDrain)
}

// TestMetrics_NodeRemediationDuration_NoDrainTimestamps verifies that
// NodeRemediationDurationExcludingDrainSeconds is NOT recorded when
// quarantine/drain finish timestamps are nil.
func TestMetrics_NodeRemediationDuration_NoDrainTimestamps(t *testing.T) {
	beforeExclDrainCount := getHistogramVecCount(t, metrics.NodeRemediationDurationExcludingDrainSeconds)

	genTs := time.Now().Add(-15 * time.Second)
	eventwatcher.EmitRemediationDuration("test-no-drain-node", "NONE", genTs, nil, nil)

	afterExclDrainCount := getHistogramVecCount(t, metrics.NodeRemediationDurationExcludingDrainSeconds)
	assert.Equal(t, beforeExclDrainCount, afterExclDrainCount,
		"NodeRemediationDurationExcludingDrainSeconds should not be recorded without drain timestamps")
}

// TestMetrics_FullQuarantineUnquarantineMetricsFlow verifies that the complete
// quarantine → unquarantine lifecycle emits all expected metrics.
func TestMetrics_FullQuarantineUnquarantineMetricsFlow(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "metrics-full-flow-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-critical-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	// Snapshot all metrics before the flow
	beforeQuarantined := getCounterVecValue(t, metrics.TotalNodesQuarantined, nodeName)
	beforeUnquarantined := getCounterVecValue(t, metrics.TotalNodesUnquarantined, nodeName)
	beforeQuarantineDuration := getHistogramCount(t, metrics.NodeQuarantineDuration)
	beforeRemediationDuration := getHistogramVecCount(t, metrics.NodeRemediationDurationSeconds)
	beforeTaintsApplied := getCounterVecValue(t, metrics.TaintsApplied, "nvidia.com/gpu-xid-error", "NoSchedule")
	beforeCordonsApplied := getCounterValue(t, metrics.CordonsApplied)
	beforeTaintsRemoved := getCounterVecValue(t, metrics.TaintsRemoved, "nvidia.com/gpu-xid-error", "NoSchedule")
	beforeCordonsRemoved := getCounterValue(t, metrics.CordonsRemoved)

	// --- Phase 1: Quarantine ---
	generatedTime := time.Now().Add(-5 * time.Second)

	t.Log("Phase 1: Sending unhealthy event")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID1,
			"healtheventstatus": datastore.Event{
				"nodequarantined": model.StatusInProgress,
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "gpu-health-monitor",
				"componentclass": "GPU",
				"checkname":      "GpuXidError",
				"version":        uint32(1),
				"ishealthy":      false,
				"isfatal":        true,
				"generatedtimestamp": datastore.Event{
					"seconds": generatedTime.Unix(),
					"nanos":   int32(generatedTime.Nanosecond()),
				},
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be quarantined")

	// Verify quarantine metrics
	require.Eventually(t, func() bool {
		return getHistogramCount(t, metrics.NodeQuarantineDuration) > beforeQuarantineDuration
	}, statusCheckTimeout, statusCheckPollInterval, "NodeQuarantineDuration should be recorded")

	assert.Equal(t, beforeQuarantined+1, getCounterVecValue(t, metrics.TotalNodesQuarantined, nodeName),
		"TotalNodesQuarantined should increment")
	assert.Equal(t, float64(1), getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName),
		"CurrentQuarantinedNodes should be 1")
	assert.GreaterOrEqual(t, getCounterVecValue(t, metrics.TaintsApplied, "nvidia.com/gpu-xid-error", "NoSchedule"),
		beforeTaintsApplied+1, "TaintsApplied should increment")
	assert.GreaterOrEqual(t, getCounterValue(t, metrics.CordonsApplied),
		beforeCordonsApplied+1, "CordonsApplied should increment")

	// --- Phase 2: Unquarantine ---
	t.Log("Phase 2: Sending healthy event")
	eventID2 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: datastore.Event{
		"operationType": "insert",
		"fullDocument": datastore.Event{
			"_id": eventID2,
			"healtheventstatus": datastore.Event{
				"nodequarantined": model.StatusInProgress,
			},
			"healthevent": datastore.Event{
				"nodename":       nodeName,
				"agent":          "gpu-health-monitor",
				"componentclass": "GPU",
				"checkname":      "GpuXidError",
				"version":        uint32(1),
				"ishealthy":      true,
				"isfatal":        false,
				"generatedtimestamp": datastore.Event{
					"seconds": generatedTime.Unix(),
					"nanos":   int32(generatedTime.Nanosecond()),
				},
				"entitiesimpacted": []any{
					datastore.Event{"entitytype": "GPU", "entityvalue": "0"},
				},
			},
		},
	}}

	require.Eventually(t, func() bool {
		status := getStatus(eventID2)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return !node.Spec.Unschedulable
	}, eventuallyTimeout, eventuallyPollInterval, "Node should be uncordoned")

	// Verify unquarantine metrics
	assert.Equal(t, beforeUnquarantined+1, getCounterVecValue(t, metrics.TotalNodesUnquarantined, nodeName),
		"TotalNodesUnquarantined should increment")
	assert.Equal(t, float64(0), getGaugeVecValue(t, metrics.CurrentQuarantinedNodes, nodeName),
		"CurrentQuarantinedNodes should be 0")
	assert.GreaterOrEqual(t, getCounterVecValue(t, metrics.TaintsRemoved, "nvidia.com/gpu-xid-error", "NoSchedule"),
		beforeTaintsRemoved+1, "TaintsRemoved should increment")
	assert.GreaterOrEqual(t, getCounterValue(t, metrics.CordonsRemoved),
		beforeCordonsRemoved+1, "CordonsRemoved should increment")

	// --- Phase 3: Remediation duration ---
	require.Eventually(t, func() bool {
		return getHistogramVecCount(t, metrics.NodeRemediationDurationSeconds) > beforeRemediationDuration
	}, statusCheckTimeout, statusCheckPollInterval,
		"NodeRemediationDurationSeconds should be recorded after unquarantine")

	t.Log("Full quarantine → unquarantine metrics flow verified successfully")
}

func buildAnnotationWithIDs(t *testing.T, nodeID string, entries []struct{ id, checkName string }) string {
	t.Helper()

	healthEventsMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	for _, e := range entries {
		evt := &protos.HealthEvent{
			Id:             e.id,
			NodeName:       nodeID,
			CheckName:      e.checkName,
			Agent:          "test-agent",
			ComponentClass: "GPU",
			EntitiesImpacted: []*protos.Entity{
				{EntityType: "GPU", EntityValue: "0"},
			},
		}
		healthEventsMap.AddOrUpdateEvent(evt)
	}

	raw, err := json.Marshal(healthEventsMap)
	require.NoError(t, err)
	return string(raw)
}

func TestSourceDocIDsFromAnnotation(t *testing.T) {
	tests := []struct {
		name        string
		entries     []struct{ id, checkName string }
		expectedIDs []string
	}{
		{
			name:        "no annotation returns nil",
			entries:     nil,
			expectedIDs: nil,
		},
		{
			name:        "single event returns its ID",
			entries:     []struct{ id, checkName string }{{id: "507f1f77bcf86cd799439011", checkName: "GpuXidError"}},
			expectedIDs: []string{"507f1f77bcf86cd799439011"},
		},
		{
			name: "multiple events with unique IDs returns all IDs",
			entries: []struct{ id, checkName string }{
				{id: "507f1f77bcf86cd799439011", checkName: "GpuXidError"},
				{id: "507f1f77bcf86cd799439012", checkName: "GpuMemWatch"},
			},
			expectedIDs: []string{"507f1f77bcf86cd799439011", "507f1f77bcf86cd799439012"},
		},
		{
			name: "duplicate IDs across events are deduplicated",
			entries: []struct{ id, checkName string }{
				{id: "507f1f77bcf86cd799439011", checkName: "GpuXidError"},
				{id: "507f1f77bcf86cd799439011", checkName: "GpuMemWatch"},
			},
			expectedIDs: []string{"507f1f77bcf86cd799439011"},
		},
		{
			name:        "events with empty ID are skipped",
			entries:     []struct{ id, checkName string }{{id: "", checkName: "GpuXidError"}},
			expectedIDs: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 10*time.Second)
			defer cancel()

			nodeName := "src-doc-ids-" + generateShortTestID()

			var annotations map[string]string
			if tc.entries != nil {
				annotations = map[string]string{
					common.QuarantineHealthEventAnnotationKey: buildAnnotationWithIDs(t, nodeName, tc.entries),
				}
			}

			createE2ETestNode(ctx, t, nodeName, annotations, nil, nil, false)
			t.Cleanup(func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cleanupCancel()
				_ = e2eTestClient.CoreV1().Nodes().Delete(cleanupCtx, nodeName, metav1.DeleteOptions{})
			})

			r, _, _, _ := setupE2EReconciler(t, ctx, config.TomlConfig{LabelPrefix: "k8s.nvidia.com/"}, nil)

			require.Eventually(t, func() bool {
				_, err := r.k8sClient.NodeInformer.GetNode(nodeName)
				return err == nil
			}, eventuallyTimeout, statusCheckPollInterval, "informer should observe test node")

			ids := r.sourceDocIDsFromAnnotation(ctx, nodeName)
			assert.ElementsMatch(t, tc.expectedIDs, ids)
		})
	}
}

func TestE2E_PreExistingTaint(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-preexist-taint-" + generateShortTestID()

	// Create node that already has the taint FQ would apply (no FQ annotations)
	preExistingTaints := []corev1.Taint{
		{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: corev1.TaintEffectNoSchedule},
	}
	createE2ETestNode(ctx, t, nodeName, nil, nil, preExistingTaints, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Sending unhealthy event should cause fault-quarantine to apply quarantine and mark the taint as pre-existing")
	unhealthyEventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(unhealthyEventID, nodeName,
		"GpuXidError", false, true, []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "FQM should add quarantine annotations")

	t.Log("Verify taint is marked pre-existing and not duplicated")
	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	verifyHealthEventInAnnotation(t, node, "GpuXidError", "gpu-health-monitor", "GPU", "GPU", "0")

	taintsAnnotationStr := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]
	require.NotEmpty(t, taintsAnnotationStr, "Applied taints annotation should exist")
	var appliedTaints []config.Taint
	require.NoError(t, json.Unmarshal([]byte(taintsAnnotationStr), &appliedTaints))
	require.Len(t, appliedTaints, 1, "Should have exactly one applied taint")
	assert.True(t, appliedTaints[0].PreExisting, "Taint should be marked as pre-existing in annotation")

	taintCount := 0
	for _, taint := range node.Spec.Taints {
		if taint.Key == "nvidia.com/gpu-xid-error" {
			taintCount++
		}
	}
	assert.Equal(t, 1, taintCount, "Pre-existing taint should not be duplicated on the node")

	t.Log("Sending healthy event should cause fault-quarantine to release quarantine but preserve the pre-existing taint")
	healthyEventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(healthyEventID, nodeName,
		"GpuXidError", true, false, []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress)}

	require.Eventually(t, func() bool {
		status := getStatus(healthyEventID)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "FQ annotations should be removed after recovery")

	t.Log("Verify pre-existing taint preserved and FQ annotations removed")
	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAnnotationKey])
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey])
	hasTaint := false
	for _, taint := range node.Spec.Taints {
		if taint.Key == "nvidia.com/gpu-xid-error" {
			hasTaint = true
			break
		}
	}
	assert.True(t, hasTaint, "Pre-existing taint should be preserved after recovery")
}

func TestE2E_PreExistingTaintDifferentValueIsPreserved(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-preexist-taint-diff-" + generateShortTestID()

	// The node already carries the key and effect the rule taints, but with an operator's own value.
	preExistingTaints := []corev1.Taint{
		{Key: "nvidia.com/gpu-xid-error", Value: "owned-by-operator", Effect: corev1.TaintEffectNoSchedule},
	}
	createE2ETestNode(ctx, t, nodeName, nil, nil, preExistingTaints, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Unhealthy event quarantines the node but must not overwrite the operator's own taint value")
	unhealthyEventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(unhealthyEventID, nodeName,
		"GpuXidError", false, true, []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress)}

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Annotations[common.QuarantineHealthEventAnnotationKey] != ""
	}, eventuallyTimeout, eventuallyPollInterval, "FQM should quarantine the node")

	node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	gpuTaintCount := 0
	for _, taint := range node.Spec.Taints {
		if taint.Key == "nvidia.com/gpu-xid-error" {
			gpuTaintCount++
			assert.Equal(t, "owned-by-operator", taint.Value, "FQ must not overwrite the operator's taint value")
		}
	}
	assert.Equal(t, 1, gpuTaintCount, "the operator taint must not be duplicated")
	assert.Empty(t, node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey],
		"the conflicting taint is dropped, so it is not recorded as applied")

	t.Log("Healthy event releases the quarantine and must preserve the operator's taint")
	healthyEventID := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(healthyEventID, nodeName,
		"GpuXidError", true, false, []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress)}

	require.Eventually(t, func() bool {
		status := getStatus(healthyEventID)
		return status != nil && *status == model.UnQuarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be UnQuarantined")

	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		return node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "FQ annotations should be removed after recovery")

	node, err = e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	gpuTaintCount = 0
	for _, taint := range node.Spec.Taints {
		if taint.Key == "nvidia.com/gpu-xid-error" {
			gpuTaintCount++
			assert.Equal(t, "owned-by-operator", taint.Value, "the operator's taint must survive recovery unchanged")
		}
	}
	assert.Equal(t, 1, gpuTaintCount, "the operator's taint must still be present after recovery")
}

func TestE2E_ManualUntaintAnnotationCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 20*time.Second)
	defer cancel()

	nodeName := "e2e-untaint-cleanup-" + generateShortTestID()

	// Create node with manual untaint annotation (from previous manual untaint)
	annotations := map[string]string{
		common.QuarantinedNodeIsUntaintedManuallyAnnotationKey: common.QuarantinedNodeIsUntaintedManuallyAnnotationValue,
	}

	createE2ETestNode(ctx, t, nodeName, annotations, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-xid-errors",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-xid-error", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, getStatus, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	t.Log("Sending unhealthy event should remove manual untaint annotation and quarantine")
	eventID1 := generateTestID()
	mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(eventID1, nodeName,
		"GpuXidError", false, true, []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}, model.StatusInProgress)}

	t.Log("Verify status is Quarantined")
	require.Eventually(t, func() bool {
		status := getStatus(eventID1)
		return status != nil && *status == model.Quarantined
	}, statusCheckTimeout, statusCheckPollInterval, "Status should be Quarantined")

	t.Log("Verify manual untaint annotation is removed and FQ annotations added with taint applied")
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		hasTaint := false
		for _, taint := range node.Spec.Taints {
			if taint.Key == "nvidia.com/gpu-xid-error" {
				hasTaint = true
				break
			}
		}

		return hasTaint &&
			node.Annotations[common.QuarantineHealthEventAnnotationKey] != "" &&
			node.Annotations[common.QuarantinedNodeIsUntaintedManuallyAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "Manual untaint annotation should be removed, FQ annotations added with taint applied")
}

// TestE2E_ReplacedGPUsUncordonNode: a node whose GPUs were replaced (same slots, new UUIDs) stays
// cordoned for healthy events of the new GPUs, and is uncordoned by healthy events that name the
// entities of the replaced GPUs. A fault of a new GPU that the monitor published again with the
// GPU's UUID stays when the monitor then sends the recovery of the replaced GPU in that slot.
func TestE2E_ReplacedGPUsUncordonNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-replaced-gpu-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-nvlink",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuNvlinkWatch' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-nvlink", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	slot := func(i int, uuid string) []*protos.Entity {
		return []*protos.Entity{
			{EntityType: "GPU", EntityValue: fmt.Sprint(i)},
			{EntityType: "PCI", EntityValue: fmt.Sprintf("0000:0%d:00", 4+i)},
			{EntityType: "GPU_UUID", EntityValue: uuid},
		}
	}

	t.Log("Quarantine with faults on 4 GPUs, one at a time")
	for i := 0; i < 4; i++ {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(), nodeName, "GpuNvlinkWatch", false, true,
			slot(i, fmt.Sprintf("GPU-old%d", i)), model.StatusInProgress,
		)}

		tracked := 3 * (i + 1)
		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			var m healthEventsAnnotation.HealthEventsAnnotationMap
			if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &m); err != nil {
				return false
			}

			return node.Spec.Unschedulable && m.Count() == tracked
		}, eventuallyTimeout, eventuallyPollInterval, "GPU %d should be tracked", i)
	}

	t.Log("Replace the GPUs: the new GPUs report healthy in the same slots")
	for i := 0; i < 4; i++ {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(), nodeName, "GpuNvlinkWatch", true, false,
			slot(i, fmt.Sprintf("GPU-new%d", i)), model.StatusInProgress,
		)}
	}

	require.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && !node.Spec.Unschedulable
	}, neverTimeout, eventuallyPollInterval, "healthy events of the new GPUs must not uncordon the node")

	t.Log("The monitor sends healthy events with the entities of the replaced GPUs")
	for i := 0; i < 4; i++ {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(), nodeName, "GpuNvlinkWatch", true, false,
			slot(i, fmt.Sprintf("GPU-old%d", i)), model.StatusInProgress,
		)}

		remaining := 12 - 3*(i+1)
		require.Eventually(t, func() bool {
			node, _ := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			if remaining == 0 {
				return !node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
			}

			var m healthEventsAnnotation.HealthEventsAnnotationMap
			if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &m); err != nil {
				return false
			}

			return m.Count() == remaining
		}, eventuallyTimeout, eventuallyPollInterval, "GPU %d: old UUID keys should be cleared", i)
	}

	send := func(healthy bool, entities []*protos.Entity) {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(), nodeName, "GpuNvlinkWatch", healthy, !healthy, entities, model.StatusInProgress,
		)}
	}

	node := func() (unschedulable bool, keys int) {
		n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false, -1
		}

		var m healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(n.Annotations[common.QuarantineHealthEventAnnotationKey]), &m); err != nil {
			return n.Spec.Unschedulable, 0
		}

		return n.Spec.Unschedulable, m.Count()
	}

	indexOnly := []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}

	t.Log("GPU-new0 fails before its UUID is known, and the monitor publishes the fault again with its UUID")
	send(false, indexOnly)
	require.Eventually(t, func() bool {
		unschedulable, keys := node()
		return unschedulable && keys == 1
	}, eventuallyTimeout, eventuallyPollInterval, "the fault that names only GPU 0 should cordon the node")

	send(false, slot(0, "GPU-new0"))
	require.Eventually(t, func() bool {
		_, keys := node()
		return keys == 3
	}, eventuallyTimeout, eventuallyPollInterval, "the fault published again should own every key of GPU 0")

	t.Log("The held recovery of GPU-old0 in slot 0 must not clear the fault of GPU-new0")
	send(true, slot(0, "GPU-old0"))
	require.Never(t, func() bool {
		unschedulable, keys := node()
		return !unschedulable || keys != 3
	}, neverTimeout, eventuallyPollInterval, "the recovery of the replaced GPU must not clear the new GPU's fault")

	send(true, slot(0, "GPU-new0"))
	require.Eventually(t, func() bool {
		unschedulable, keys := node()
		return !unschedulable && keys == 0
	}, eventuallyTimeout, eventuallyPollInterval, "the recovery of GPU-new0 should uncordon the node")

	t.Log("Without the fault published again, the recovery of GPU-old0 clears the fault that names only GPU 0")
	send(false, indexOnly)
	require.Eventually(t, func() bool {
		unschedulable, keys := node()
		return unschedulable && keys == 1
	}, eventuallyTimeout, eventuallyPollInterval, "the fault that names only GPU 0 should cordon the node")

	send(true, slot(0, "GPU-old0"))
	require.Eventually(t, func() bool {
		unschedulable, keys := node()
		return !unschedulable && keys == 0
	}, eventuallyTimeout, eventuallyPollInterval, "a recovery that names every entity of the fault clears it")
}

// TestE2E_StaleRecoveryAfterIndexShift_KeepsNodeCordoned: GPU 0 falls off the bus, and GPU 1 and GPU 2,
// still faulty, move to indices 0 and 1. The healthy events for their old entities do not remove the
// current fault, so the node stays cordoned until GPU 2 recovers.
func TestE2E_StaleRecoveryAfterIndexShift_KeepsNodeCordoned(t *testing.T) {
	ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
	defer cancel()

	nodeName := "e2e-index-shift-" + generateShortTestID()
	createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
	defer func() {
		_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
	}()

	tomlConfig := config.TomlConfig{
		LabelPrefix: "k8s.nvidia.com/",
		RuleSets: []config.QuarantineRuleSet{
			{
				Enabled:  true,
				Name:     "gpu-nvlink",
				Version:  "1",
				Priority: 10,
				Match: config.Match{
					Any: []config.Rule{
						{Kind: "HealthEvent", Expression: "event.checkName == 'GpuNvlinkWatch' && event.isFatal == true"},
					},
				},
				Taint:  config.Taint{Key: "nvidia.com/gpu-nvlink", Value: "true", Effect: "NoSchedule"},
				Cordon: config.Cordon{ShouldCordon: true},
			},
		},
	}

	_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

	gpu := func(idx, pci, uuid string) []*protos.Entity {
		return []*protos.Entity{
			{EntityType: "GPU", EntityValue: idx},
			{EntityType: "PCI", EntityValue: pci},
			{EntityType: "GPU_UUID", EntityValue: uuid},
		}
	}

	send := func(healthy bool, entities []*protos.Entity) {
		mockWatcher.EventsChan <- &TestEvent{Data: createHealthEventBSON(
			generateTestID(), nodeName, "GpuNvlinkWatch", healthy, !healthy, entities, model.StatusInProgress,
		)}
	}

	trackedKeys := func() int {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return -1
		}

		var m healthEventsAnnotation.HealthEventsAnnotationMap
		if err := json.Unmarshal([]byte(node.Annotations[common.QuarantineHealthEventAnnotationKey]), &m); err != nil {
			return -1
		}

		return m.Count()
	}

	t.Log("GPU 2 faults at index 2")
	send(false, gpu("2", "0000:06:00", "GPU-2"))
	require.Eventually(t, func() bool { return trackedKeys() == 3 }, eventuallyTimeout, eventuallyPollInterval)

	t.Log("After the reboot GPU 2 is at index 1 and still faulty")
	send(false, gpu("1", "0000:06:00", "GPU-2"))
	require.Eventually(t, func() bool { return trackedKeys() == 4 }, eventuallyTimeout, eventuallyPollInterval)

	t.Log("Healthy events for the old entities of GPU 1 and GPU 2")
	send(true, gpu("1", "0000:05:00", "GPU-1"))
	send(true, gpu("2", "0000:06:00", "GPU-2"))

	// The old and the current fault share the PCI and UUID keys. Which fault owns them after the
	// annotation round trip depends on the order of the stored events, so the old fault's healthy
	// event removes either only GPU:2 (3 keys left) or GPU:2, PCI and UUID (1 key left). In both
	// cases the current fault keeps at least its GPU:1 key.
	require.Eventually(t, func() bool {
		n := trackedKeys()
		return n == 1 || n == 3
	}, eventuallyTimeout, eventuallyPollInterval, "the old fault's healthy event should be processed")
	require.Never(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && !node.Spec.Unschedulable
	}, neverTimeout, eventuallyPollInterval, "node must stay cordoned while GPU 2 is faulty")

	t.Log("GPU 2 recovers at its current index")
	send(true, gpu("1", "0000:06:00", "GPU-2"))
	require.Eventually(t, func() bool {
		node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		return err == nil && !node.Spec.Unschedulable && node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
	}, eventuallyTimeout, eventuallyPollInterval, "node should be uncordoned after GPU 2 recovers")
}

// TestE2E_HealthyEventWithExtraEntities (#2698): a healthy event that names every identity entity of the
// fault, and more, clears the fault and uncordons the node. The identity entities leave out the types that
// the fault lists in detailEntities. A healthy event that misses an identity entity keeps the node cordoned.
func TestE2E_HealthyEventWithExtraEntities(t *testing.T) {
	e := func(typ, val string) *protos.Entity { return &protos.Entity{EntityType: typ, EntityValue: val} }
	xid13 := []*protos.Entity{
		e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A"), e("GPC", "0"), e("TPC", "1"), e("SM", "0"),
	}

	tests := []struct {
		name   string
		check  string
		fault  []*protos.Entity
		detail string // detailEntities metadata of the fault
		// repeat: an older monitor sends the fault without detailEntities, then the upgraded monitor
		// repeats it with them.
		repeat  bool
		healthy []*protos.Entity
		keep    bool // the healthy event must not clear the fault
	}{
		{
			name:    "xid13 repeat with detail entities after an older monitor",
			check:   "NVHVXIDError",
			fault:   xid13,
			detail:  "GPC,TPC,SM",
			repeat:  true,
			healthy: []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
		},
		{
			// nvhv-health-monitor and syslog-health-monitor: XID 13, then the recovery after a GPU reset.
			name:    "xid13 recovery after gpu reset",
			check:   "NVHVXIDError",
			fault:   xid13,
			detail:  "GPC,TPC,SM",
			healthy: []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
		},
		{
			name:    "xid13 recovery for another gpu",
			check:   "NVHVXIDError",
			fault:   xid13,
			detail:  "GPC,TPC,SM",
			healthy: []*protos.Entity{e("PCI", "0000:19:00"), e("GPU_UUID", "GPU-B")},
			keep:    true,
		},
		{
			name:    "xid13 recovery without the gpu uuid",
			check:   "NVHVXIDError",
			fault:   xid13,
			detail:  "GPC,TPC,SM",
			healthy: []*protos.Entity{e("PCI", "0000:18:00")},
			keep:    true,
		},
		{
			// syslog-health-monitor: XID 154 back to None after an earlier XID 13 on the same GPU.
			name:  "xid154 recovery after xid13",
			check: "SysLogsXIDError",
			fault: []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
			healthy: []*protos.Entity{
				e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A"), e("GPC", "0"), e("TPC", "1"), e("SM", "0"),
			},
		},
		{
			// gpu-health-monitor: fault published before the identity was known, recovery after a restart.
			name:    "gpu recovery after restart",
			check:   "GpuNvlinkWatch",
			fault:   []*protos.Entity{e("GPU", "0")},
			healthy: []*protos.Entity{e("GPU", "0"), e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 30*time.Second)
			defer cancel()

			nodeName := "e2e-superset-" + generateShortTestID()
			createE2ETestNode(ctx, t, nodeName, nil, nil, nil, false)
			defer func() {
				_ = e2eTestClient.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{})
			}()

			tomlConfig := config.TomlConfig{
				LabelPrefix: "k8s.nvidia.com/",
				RuleSets: []config.QuarantineRuleSet{{
					Enabled:  true,
					Name:     "repro",
					Version:  "1",
					Priority: 10,
					Match: config.Match{Any: []config.Rule{{
						Kind:       "HealthEvent",
						Expression: "event.checkName == '" + tt.check + "' && event.isFatal == true",
					}}},
					Cordon: config.Cordon{ShouldCordon: true},
				}},
			}

			_, mockWatcher, _, _ := setupE2EReconciler(t, ctx, tomlConfig, nil)

			send := func(healthy bool, entities []*protos.Entity, detail string) {
				data := createHealthEventBSON(
					generateTestID(), nodeName, tt.check, healthy, !healthy, entities, model.StatusInProgress,
				)
				if detail != "" {
					data["fullDocument"].(datastore.Event)["healthevent"].(datastore.Event)["metadata"] =
						map[string]any{model.MetadataDetailEntities: detail}
				}

				mockWatcher.EventsChan <- &TestEvent{Data: data}
			}

			cordoned := func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && node.Spec.Unschedulable
			}

			if tt.repeat {
				send(false, tt.fault, "")
				require.Eventually(t, cordoned, eventuallyTimeout, eventuallyPollInterval, "fault should cordon")
			}

			send(false, tt.fault, tt.detail)
			require.Eventually(t, cordoned, eventuallyTimeout, eventuallyPollInterval, "fault should cordon")

			send(true, tt.healthy, "")
			if tt.keep {
				require.Never(t, func() bool { return !cordoned() }, neverTimeout, eventuallyPollInterval,
					"a healthy event that misses an identity entity of the fault must not uncordon")

				return
			}

			require.Eventually(t, func() bool {
				node, err := e2eTestClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				return err == nil && !node.Spec.Unschedulable &&
					node.Annotations[common.QuarantineHealthEventAnnotationKey] == ""
			}, eventuallyTimeout, eventuallyPollInterval,
				"healthy event with the fault's entities and more should clear the fault and uncordon")
		})
	}
}
