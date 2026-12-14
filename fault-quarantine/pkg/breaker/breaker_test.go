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

package breaker

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"math"
	"math/big"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
)

var (
	testClient *kubernetes.Clientset
	testEnv    *envtest.Environment
)

// generateTestID generates a random hexadecimal string for test IDs
func generateTestID() string {
	const chars = "0123456789abcdef"
	result := make([]byte, 24)
	for i := range result {
		n, _ := rand.Int(rand.Reader, big.NewInt(int64(len(chars))))
		result[i] = chars[n.Int64()]
	}
	return string(result)
}

func TestMain(m *testing.M) {
	var err error

	testEnv = &envtest.Environment{}

	testRestConfig, err := testEnv.Start()
	if err != nil {
		log.Fatalf("Failed to start test environment: %v", err)
	}

	testClient, err = kubernetes.NewForConfig(testRestConfig)
	if err != nil {
		log.Fatalf("Failed to create kubernetes client: %v", err)
	}

	exitCode := m.Run()

	if err := testEnv.Stop(); err != nil {
		log.Fatalf("Failed to stop test environment: %v", err)
	}
	os.Exit(exitCode)
}

type testK8sClient struct {
	clientset      kubernetes.Interface
	informer       cache.SharedIndexInformer
	informerSynced cache.InformerSynced

	// cordonedNodes is what GetCordonedNodes reports. Production reads this from the
	// quarantine informer index; tests set it directly to drive the standing bound.
	cordonedNodes    int
	cordonedNodesErr error

	// existingNodes is what NodeExists reports. Production reads it from the node informer.
	existingNodes map[string]bool
	nodeExistsErr error
}

func (c *testK8sClient) NodeExists(ctx context.Context, name string) (bool, error) {
	if c.nodeExistsErr != nil {
		return false, c.nodeExistsErr
	}

	return c.existingNodes[name], nil
}

func (c *testK8sClient) GetCordonedNodes(ctx context.Context) (int, error) {
	if c.cordonedNodesErr != nil {
		return 0, c.cordonedNodesErr
	}

	return c.cordonedNodes, nil
}

func (c *testK8sClient) GetTotalNodes(ctx context.Context) (int, error) {
	if !c.informerSynced() {
		return 0, fmt.Errorf("node informer cache not synced yet")
	}

	allObjs := c.informer.GetIndexer().List()
	return len(allObjs), nil
}

func (c *testK8sClient) EnsureCircuitBreakerConfigMap(ctx context.Context, name, namespace string, initialStatus State) error {
	cmClient := c.clientset.CoreV1().ConfigMaps(namespace)

	_, err := cmClient.Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		return nil
	}

	if !errors.IsNotFound(err) {
		return fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	cm := &corev1.ConfigMap{
		Name: name, Namespace: namespace,
		Data: map[string]string{
			"status": string(initialStatus),
			"cursor": string(CursorModeResume),
		},
	}

	_, err = cmClient.Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("failed to create config map %s in namespace %s: %w", name, namespace, err)
	}

	return nil
}

func (c *testK8sClient) ReadCircuitBreakerState(ctx context.Context, name, namespace string) (State, error) {
	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return "", nil
	}

	return State(cm.Data["status"]), nil
}

func (c *testK8sClient) WriteCircuitBreakerState(ctx context.Context, name, namespace string, state State) error {
	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}

	if cm.Data == nil {
		cm.Data = map[string]string{}
	}

	cm.Data["status"] = string(state)

	_, err = c.clientset.CoreV1().ConfigMaps(namespace).Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

func (c *testK8sClient) ReadCursorMode(ctx context.Context, name, namespace string) (CursorMode, error) {
	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return CursorModeResume, fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return CursorModeResume, nil
	}

	cursor := cm.Data["cursor"]
	if cursor == "" {
		return CursorModeResume, nil
	}

	return CursorMode(cursor), nil
}

func (c *testK8sClient) WriteCursorMode(ctx context.Context, name, namespace string, mode CursorMode) error {
	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}

	if cm.Data == nil {
		cm.Data = map[string]string{}
	}

	cm.Data["cursor"] = string(mode)

	_, err = c.clientset.CoreV1().ConfigMaps(namespace).Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

func createTestNode(ctx context.Context, t *testing.T, name string) {
	t.Helper()

	node := &corev1.Node{
		Name: name,
		Spec: corev1.NodeSpec{},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}

	_, err := testClient.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create test node %s: %v", name, err)
	}
}

func setupTestClient(t *testing.T) *testK8sClient {
	t.Helper()

	informerFactory := informers.NewSharedInformerFactory(testClient, 0)
	nodeInformerObj := informerFactory.Core().V1().Nodes()

	client := &testK8sClient{
		clientset:      testClient,
		informer:       nodeInformerObj.Informer(),
		informerSynced: nodeInformerObj.Informer().HasSynced,
	}

	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })

	go client.informer.Run(stopCh)

	if ok := cache.WaitForCacheSync(stopCh, client.informerSynced); !ok {
		t.Fatalf("Failed to sync node informer cache")
	}

	return client
}

func newTestBreaker(t *testing.T, ctx context.Context, totalNodes int, tripPercentage float64, window time.Duration, initialState State) CircuitBreaker {
	t.Helper()

	k8sClient := setupTestClient(t)

	// Create the specified number of nodes
	nodeNames := make([]string, totalNodes)
	for i := range totalNodes {
		nodeName := fmt.Sprintf("test-node-%d-%s", i, generateTestID()[:6])
		nodeNames[i] = nodeName
		createTestNode(ctx, t, nodeName)
	}

	t.Cleanup(func() {
		for _, nodeName := range nodeNames {
			_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
		}
	})

	// Wait for nodes to be visible in informer cache
	require.Eventually(t, func() bool {
		actualNodes, err := k8sClient.GetTotalNodes(ctx)
		return err == nil && actualNodes == totalNodes
	}, 5*time.Second, 50*time.Millisecond, "NodeInformer should see all %d nodes", totalNodes)

	configMapName := "test-breaker-" + generateTestID()[:8]

	// If initialState is provided, create ConfigMap with that state
	if initialState != "" {
		err := k8sClient.EnsureCircuitBreakerConfigMap(ctx, configMapName, "default", initialState)
		if err != nil {
			t.Fatalf("failed to ensure circuit breaker ConfigMap: %v", err)
		}
	}

	cfg := Config{
		Window:             window,
		TripPercentage:     tripPercentage,
		K8sClient:          k8sClient,
		ConfigMapName:      configMapName,
		ConfigMapNamespace: "default",
	}

	b, err := NewSlidingWindowBreaker(ctx, cfg)
	if err != nil {
		t.Fatalf("failed to create breaker: %v", err)
	}

	t.Cleanup(func() {
		_ = testClient.CoreV1().ConfigMaps("default").Delete(context.Background(), configMapName, metav1.DeleteOptions{})
	})

	return b
}

func TestDoesNotTripBelowThreshold(t *testing.T) {
	ctx := context.Background()
	b := newTestBreaker(t, ctx, 10, 50, 1*time.Second, "")

	t.Log("Adding 3 cordon events (below threshold of 5)")
	for i := range 3 {
		b.AddCordonEvent(fmt.Sprintf("node%d", i))
	}
	tripped, err := b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if tripped {
		t.Fatalf("breaker should not trip below threshold (3 < 5)")
	}

	// Verify utilization metric (30% for 3 out of 10 nodes)
	utilization := getGaugeValue(t, metrics.FaultQuarantineBreakerUtilization.WithLabelValues(DefaultGroup))
	assert.GreaterOrEqual(t, utilization, float64(0.25), "Utilization should be at least 25%")
	assert.LessOrEqual(t, utilization, float64(0.35), "Utilization should be at most 35%")
}

func TestTripsWhenAboveThreshold(t *testing.T) {
	ctx := context.Background()
	b := newTestBreaker(t, ctx, 10, 50, 1*time.Second, "")

	// Track metrics before
	beforeDuration := getHistogramVecCount(t, metrics.FaultQuarantineGetTotalNodesDuration, "success")

	t.Log("Adding 5 cordon events (at threshold, should trip)")
	for i := range 5 {
		b.AddCordonEvent(fmt.Sprintf("node%d", i))
	}
	tripped, err := b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if !tripped {
		t.Fatalf("breaker should trip at threshold (5 >= 5)")
	}

	// Verify getTotalNodes duration metric
	afterDuration := getHistogramVecCount(t, metrics.FaultQuarantineGetTotalNodesDuration, "success")
	assert.GreaterOrEqual(t, afterDuration, beforeDuration+1, "GetTotalNodesDuration should record observations")
}

func TestForceStateOverridesComputation(t *testing.T) {
	ctx := context.Background()
	b := newTestBreaker(t, ctx, 10, 50, 1*time.Second, "")

	t.Log("Verify breaker starts in CLOSED state")
	assert.Equal(t, StateClosed, b.CurrentState(), "Breaker should start in CLOSED state")

	t.Log("Force state to TRIPPED")
	err := b.ForceState(ctx, StateTripped)
	if err != nil {
		t.Fatalf("force trip failed: %v", err)
	}
	tripped, err := b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if !tripped {
		t.Fatalf("breaker should report tripped after ForceState(StateTripped)")
	}
	assert.Equal(t, StateTripped, b.CurrentState(), "Breaker state should be TRIPPED")

	t.Log("Force state to CLOSED")
	err = b.ForceState(ctx, StateClosed)
	if err != nil {
		t.Fatalf("force close failed: %v", err)
	}
	tripped, err = b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if tripped {
		t.Fatalf("breaker should not be tripped after ForceState(StateClosed)")
	}
	assert.Equal(t, StateClosed, b.CurrentState(), "Breaker state should be CLOSED after force close")
}

func TestWindowExpiryResetsCounts(t *testing.T) {
	ctx := context.Background()
	b := newTestBreaker(t, ctx, 10, 50, 1*time.Second, "")

	t.Log("Adding 6 cordon events (exceeds threshold)")
	for i := range 6 {
		b.AddCordonEvent(fmt.Sprintf("node%d", i))
	}
	tripped, err := b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if !tripped {
		t.Fatalf("breaker should trip when above threshold")
	}

	t.Log("Force close to test window advance")
	err = b.ForceState(ctx, StateClosed)
	if err != nil {
		t.Fatalf("force close failed: %v", err)
	}

	t.Log("Wait for window to roll over (1s granularity)")
	time.Sleep(1100 * time.Millisecond)

	tripped, err = b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if tripped {
		t.Fatalf("breaker should not trip after window expiry with no new events")
	}
}

func TestInitializeFromReadState(t *testing.T) {
	ctx := context.Background()
	b := newTestBreaker(t, ctx, 10, 50, 1*time.Second, StateTripped)

	t.Log("Verify breaker initialized with TRIPPED state")
	tripped, err := b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if !tripped {
		t.Fatalf("breaker should be tripped when initialized with TRIPPED state")
	}
	if got := b.CurrentState(); got != StateTripped {
		t.Fatalf("expected initial state TRIPPED, got %s", got)
	}
}

func TestFlappingNodeDoesNotMultiplyCount(t *testing.T) {
	ctx := context.Background()
	b := newTestBreaker(t, ctx, 10, 50, 5*time.Second, "")

	t.Log("Add the same node 10 times (simulating flapping)")
	for range 10 {
		b.AddCordonEvent("flapping-node")
	}

	t.Log("Verify breaker does not trip for single flapping node")
	tripped, err := b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if tripped {
		t.Fatalf("breaker should not trip for single flapping node (1 < 5)")
	}

	t.Log("Add 4 more unique nodes (total 5 unique nodes)")
	for i := range 4 {
		b.AddCordonEvent(fmt.Sprintf("node%d", i))
	}

	// Now should trip because we have 5 unique nodes (at threshold, >= 5)
	tripped, err = b.IsTripped(ctx)
	if err != nil {
		t.Fatalf("error checking if breaker should trip: %v", err)
	}
	if !tripped {
		t.Fatalf("breaker should trip with 5 unique nodes (5 >= 5 threshold)")
	}
}

// Helper functions for reading Prometheus metrics

// collectMetrics returns each series of a metric vector. Collect blocks when its channel is
// full, and a vector can have a series for each breaker. So a goroutine sends, and this
// function reads until Collect has sent each series.
func collectMetrics(collect func(chan<- prometheus.Metric)) []prometheus.Metric {
	ch := make(chan prometheus.Metric)

	go func() {
		collect(ch)
		close(ch)
	}()

	var collected []prometheus.Metric
	for metric := range ch {
		collected = append(collected, metric)
	}

	return collected
}

func getGaugeValue(t *testing.T, gauge prometheus.Gauge) float64 {
	t.Helper()
	metric := &dto.Metric{}
	err := gauge.Write(metric)
	require.NoError(t, err)
	return metric.Gauge.GetValue()
}

func getHistogramVecCount(t *testing.T, histogramVec *prometheus.HistogramVec, labelValues ...string) uint64 {
	t.Helper()

	for _, metric := range collectMetrics(histogramVec.Collect) {
		dtoMetric := &dto.Metric{}
		if err := metric.Write(dtoMetric); err != nil {
			continue
		}

		if dtoMetric.Histogram != nil {
			labelMatch := true
			for i, label := range dtoMetric.Label {
				if i < len(labelValues) && label.GetValue() != labelValues[i] {
					labelMatch = false
					break
				}
			}
			if labelMatch {
				return dtoMetric.Histogram.GetSampleCount()
			}
		}
	}

	return 0
}

func TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold(t *testing.T) {
	tests := []struct {
		name          string
		percentage    float64
		maxNodes      int
		totalNodes    int
		wantThreshold int
		wantBound     Bound
	}{
		{
			name:          "percentage only, unchanged from previous behaviour",
			percentage:    50,
			totalNodes:    10,
			wantThreshold: 5,
			wantBound:     boundPercentage,
		},
		{
			name:          "percentage rounds up, so 1 percent of 288 is 3 not 2",
			percentage:    1,
			totalNodes:    288,
			wantThreshold: 3,
			wantBound:     boundPercentage,
		},
		{
			name:          "maxNodes only, independent of fleet size",
			maxNodes:      5,
			totalNodes:    288,
			wantThreshold: 5,
			wantBound:     boundMaxNodes,
		},
		{
			name:          "both set, maxNodes is lower so it binds",
			percentage:    50,
			maxNodes:      10,
			totalNodes:    288,
			wantThreshold: 10,
			wantBound:     boundMaxNodes,
		},
		{
			name:          "both set, percentage is lower so it binds",
			percentage:    1,
			maxNodes:      100,
			totalNodes:    288,
			wantThreshold: 3,
			wantBound:     boundPercentage,
		},
		{
			name:          "both set and equal, percentage binds",
			percentage:    50,
			maxNodes:      5,
			totalNodes:    10,
			wantThreshold: 5,
			wantBound:     boundPercentage,
		},
		{
			// The motivating case: a percentage silently tracks fleet growth, an absolute
			// bound does not.
			name:          "fleet growth cannot raise the effective limit past maxNodes",
			percentage:    5,
			maxNodes:      10,
			totalNodes:    1000,
			wantThreshold: 10,
			wantBound:     boundMaxNodes,
		},
		{
			// The initializer rejects this config; asserted here so the reason the guard
			// exists stays visible.
			name:          "neither bound set yields no threshold",
			totalNodes:    288,
			wantThreshold: 0,
			wantBound:     boundNone,
		},
		{
			// Without the clamp this would be unreachable and disable the breaker.
			name:          "maxNodes above the fleet size is clamped to it",
			maxNodes:      1000,
			totalNodes:    288,
			wantThreshold: 288,
			wantBound:     boundFleetSize,
		},
		{
			name:          "percentage above 100 is clamped to the fleet size",
			percentage:    150,
			totalNodes:    288,
			wantThreshold: 288,
			wantBound:     boundFleetSize,
		},
		{
			// A percentage this large makes the float-to-int conversion
			// implementation-defined, so the comparison happens in float space.
			name:          "percentage large enough to overflow int still clamps",
			percentage:    3.3e18,
			totalNodes:    288,
			wantThreshold: 288,
			wantBound:     boundFleetSize,
		},
		{
			name:          "maxNodes equal to the fleet size still binds as maxNodes",
			maxNodes:      288,
			totalNodes:    288,
			wantThreshold: 288,
			wantBound:     boundMaxNodes,
		},
		{
			name:          "percentage of 100 is exactly the fleet size and is not clamped",
			percentage:    100,
			totalNodes:    288,
			wantThreshold: 288,
			wantBound:     boundPercentage,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := &slidingWindowBreaker{
				cfg: Config{TripPercentage: tc.percentage, TripMaxNodes: tc.maxNodes},
			}

			threshold, bound := b.tripThreshold(tc.totalNodes)

			assert.Equal(t, tc.wantThreshold, threshold, "threshold")
			assert.Equal(t, tc.wantBound, bound, "binding bound")
		})
	}
}

func TestValidateBounds_RejectsConfigsThatCannotLimit(t *testing.T) {
	tests := []struct {
		name       string
		percentage float64
		maxNodes   int
		wantErr    string
	}{
		{
			name:       "percentage only is valid",
			percentage: 50,
		},
		{
			name:     "maxNodes only is valid",
			maxNodes: 5,
		},
		{
			name:       "both set is valid",
			percentage: 10,
			maxNodes:   20,
		},
		{
			// Would leave threshold 0, and IsTripped compares with >=, so the breaker
			// would trip immediately with no cordons.
			name:    "neither bound set is rejected",
			wantErr: "requires percentage, maxNodes, maxCordonedNodes or maxCordonedPercentage",
		},
		{
			// NaN passes every ordinary comparison, then becomes int(NaN) == 0, which trips
			// the breaker at startup with no cordons.
			name:       "NaN percentage is rejected",
			percentage: math.NaN(),
			wantErr:    "must be a finite number",
		},
		{
			name:       "infinite percentage is rejected",
			percentage: math.Inf(1),
			wantErr:    "must be a finite number",
		},
		{
			name:       "negative percentage is rejected rather than ignored",
			percentage: -10,
			wantErr:    "percentage must not be negative",
		},
		{
			name:     "negative maxNodes is rejected rather than ignored",
			maxNodes: -10,
			wantErr:  "maxNodes must not be negative",
		},
		{
			// A negative alongside a usable bound is still a config error, not a typo to
			// silently drop.
			name:       "negative maxNodes is rejected even with a valid percentage",
			percentage: 50,
			maxNodes:   -1,
			wantErr:    "maxNodes must not be negative",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := Config{TripPercentage: tc.percentage, TripMaxNodes: tc.maxNodes}.validateBounds()

			if tc.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestNewSlidingWindowBreaker_NoBoundsConfigured_ReturnsError(t *testing.T) {
	b, err := NewSlidingWindowBreaker(context.Background(), Config{
		Window:             time.Second,
		K8sClient:          setupTestClient(t),
		ConfigMapName:      "test-breaker-unbounded",
		ConfigMapNamespace: "default",
	})

	require.Error(t, err)
	assert.Nil(t, b)
	assert.Contains(t, err.Error(), "requires percentage, maxNodes, maxCordonedNodes or maxCordonedPercentage")
}

// newStandingBoundBreaker builds a breaker whose only configured limit is the standing
// bound, with the fake reporting cordonedNodes. The window bounds are left off so these
// tests exercise the standing bound alone.
func newStandingBoundBreaker(
	t *testing.T, ctx context.Context,
	maxCordonedNodes, maxCordonedPercentage, cordonedNodes int, cordonedErr error,
) (CircuitBreaker, *testK8sClient) {
	t.Helper()

	k8sClient := setupTestClient(t)
	k8sClient.cordonedNodes = cordonedNodes
	k8sClient.cordonedNodesErr = cordonedErr

	nodeName := fmt.Sprintf("standing-node-%s", generateTestID()[:6])
	createTestNode(ctx, t, nodeName)

	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	require.Eventually(t, func() bool {
		n, err := k8sClient.GetTotalNodes(ctx)
		return err == nil && n > 0
	}, 5*time.Second, 50*time.Millisecond, "NodeInformer should see the test node")

	configMapName := "test-standing-" + generateTestID()[:8]

	b, err := NewSlidingWindowBreaker(ctx, Config{
		Window:                    1 * time.Second,
		TripMaxCordonedNodes:      maxCordonedNodes,
		TripMaxCordonedPercentage: float64(maxCordonedPercentage),
		K8sClient:                 k8sClient,
		ConfigMapName:             configMapName,
		ConfigMapNamespace:        "default",
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = testClient.CoreV1().ConfigMaps("default").Delete(
			context.Background(), configMapName, metav1.DeleteOptions{})
	})

	return b, k8sClient
}

func TestIsTripped_StandingBoundReached_Trips(t *testing.T) {
	ctx := context.Background()
	// No cordon events are added, so only the standing bound can trip this.
	b, _ := newStandingBoundBreaker(t, ctx, 3, 0, 3, nil)

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped, "standing bound reached should trip the breaker")
	require.Equal(t, StateTripped, b.CurrentState())
}

func TestIsTripped_StandingBoundNotReached_DoesNotTrip(t *testing.T) {
	ctx := context.Background()
	b, _ := newStandingBoundBreaker(t, ctx, 5, 0, 4, nil)

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, tripped, "one below the standing bound should not trip")
	require.Equal(t, StateClosed, b.CurrentState())
}

func TestIsTripped_StandingBoundDisabled_IgnoresCordonedCount(t *testing.T) {
	ctx := context.Background()
	// maxCordonedNodes is 0, so the feature is off even though many nodes are cordoned.
	// A window bound is required for the config to be valid at all.
	k8sClient := setupTestClient(t)
	k8sClient.cordonedNodes = 500

	nodeName := fmt.Sprintf("disabled-node-%s", generateTestID()[:6])
	createTestNode(ctx, t, nodeName)

	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	require.Eventually(t, func() bool {
		n, err := k8sClient.GetTotalNodes(ctx)
		return err == nil && n > 0
	}, 5*time.Second, 50*time.Millisecond, "NodeInformer should see the test node")

	configMapName := "test-disabled-" + generateTestID()[:8]

	b, err := NewSlidingWindowBreaker(ctx, Config{
		Window:             1 * time.Second,
		TripMaxNodes:       1000,
		K8sClient:          k8sClient,
		ConfigMapName:      configMapName,
		ConfigMapNamespace: "default",
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = testClient.CoreV1().ConfigMaps("default").Delete(
			context.Background(), configMapName, metav1.DeleteOptions{})
	})

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, tripped, "a zero standing bound must not act on the cordoned count")
}

func TestIsTripped_CordonedNodeLookupFails_ReturnsError(t *testing.T) {
	ctx := context.Background()
	b, _ := newStandingBoundBreaker(t, ctx, 3, 0, 0, fmt.Errorf("informer cache not synced"))

	// A failed lookup must surface rather than being read as "under the bound", which
	// would silently disable the guard exactly when the cluster state is unknown.
	_, err := b.IsTripped(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "cordoned node count")
}

func TestValidateBounds_StandingBoundOnly_IsAccepted(t *testing.T) {
	require.NoError(t, Config{TripMaxCordonedNodes: 5}.validateBounds(),
		"the standing bound alone should satisfy the at-least-one-bound requirement")

	err := Config{TripMaxCordonedNodes: -1}.validateBounds()
	require.Error(t, err)
	require.Contains(t, err.Error(), "maxCordonedNodes must not be negative")
}

func TestNewSlidingWindowBreaker_RejectsNonPositiveWindow(t *testing.T) {
	testCases := map[string]time.Duration{
		"zero window":     0,
		"negative window": -5 * time.Minute,
	}
	for name, window := range testCases {
		t.Run(name, func(t *testing.T) {
			b, err := NewSlidingWindowBreaker(context.Background(), Config{
				Window:               window,
				TripMaxCordonedNodes: 5,
				K8sClient:            setupTestClient(t),
				ConfigMapName:        "test-breaker-window",
				ConfigMapNamespace:   "default",
			})
			require.Error(t, err)
			assert.Nil(t, b)
			assert.Contains(t, err.Error(), "window must be a positive duration")
		})
	}
}

func TestIsTripped_WindowBoundReachedAndCordonedLookupFails_StillTrips(t *testing.T) {
	ctx := context.Background()

	k8sClient := setupTestClient(t)
	k8sClient.cordonedNodesErr = fmt.Errorf("informer cache not synced")

	nodeName := fmt.Sprintf("both-bounds-node-%s", generateTestID()[:6])
	createTestNode(ctx, t, nodeName)

	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	require.Eventually(t, func() bool {
		n, err := k8sClient.GetTotalNodes(ctx)
		return err == nil && n > 0
	}, 5*time.Second, 50*time.Millisecond, "NodeInformer should see the test node")

	configMapName := "test-both-" + generateTestID()[:8]

	b, err := NewSlidingWindowBreaker(ctx, Config{
		Window:               1 * time.Minute,
		TripMaxNodes:         1,
		TripMaxCordonedNodes: 10,
		K8sClient:            k8sClient,
		ConfigMapName:        configMapName,
		ConfigMapNamespace:   "default",
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = testClient.CoreV1().ConfigMaps("default").Delete(
			context.Background(), configMapName, metav1.DeleteOptions{})
	})

	// The window bound is already satisfied. A failure reading the standing bound must not
	// stop the breaker latching for a reason it had already earned.
	b.AddCordonEvent("some-cordoned-node")

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped, "window bound reached should trip even if the cordoned lookup would fail")
	require.Equal(t, StateTripped, b.CurrentState())
}

func TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold(t *testing.T) {
	tests := []struct {
		name             string
		maxCordonedNodes int
		maxCordonedPct   float64
		floor            int
		totalNodes       int
		wantThreshold    int
		wantBound        Bound
	}{
		{
			name:             "absolute only, unchanged from previous behaviour",
			maxCordonedNodes: 3,
			totalNodes:       12,
			wantThreshold:    3,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			// The motivating case: 3 of 12 is a quarter today, and 19% after a resize to 16.
			name:           "percentage tracks the fleet so a resize keeps the same share",
			maxCordonedPct: 25,
			totalNodes:     16,
			wantThreshold:  4,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:           "percentage rounds up, so 25 percent of 12 is 3",
			maxCordonedPct: 25,
			totalNodes:     12,
			wantThreshold:  3,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:           "percentage rounds up rather than to zero on a small fleet",
			maxCordonedPct: 1,
			totalNodes:     12,
			wantThreshold:  1,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:             "both set, absolute is lower so it binds",
			maxCordonedNodes: 3,
			maxCordonedPct:   50,
			totalNodes:       287,
			wantThreshold:    3,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			name:             "both set, percentage is lower so it binds",
			maxCordonedNodes: 100,
			maxCordonedPct:   1,
			totalNodes:       287,
			wantThreshold:    3,
			wantBound:        boundMaxCordonedPercentage,
		},
		{
			name:             "fleet growth cannot raise the effective limit past the absolute bound",
			maxCordonedNodes: 10,
			maxCordonedPct:   5,
			totalNodes:       1000,
			wantThreshold:    10,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			name:          "neither bound set yields no threshold, which disables the lookup",
			totalNodes:    12,
			wantThreshold: 0,
			wantBound:     boundNone,
		},
		{
			// Unlike tripThreshold, which clamps. The quarantined count comes from the
			// annotation index over every watched node while totalNodes counts only
			// GPU-labelled ones, so it can exceed the fleet size and clamping here would
			// trip the breaker spuriously.
			name:             "absolute bound above the fleet size is NOT clamped",
			maxCordonedNodes: 1000,
			totalNodes:       288,
			wantThreshold:    1000,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			// The int conversion is the unsafe part, so this one is still clamped.
			name:           "percentage large enough to overflow int still clamps",
			maxCordonedPct: 3.3e18,
			totalNodes:     288,
			wantThreshold:  288,
			wantBound:      boundFleetSize,
		},
		{
			name:           "the floor raises a one-node percentage limit",
			maxCordonedPct: 10,
			floor:          2,
			totalNodes:     5,
			wantThreshold:  2,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:             "an explicit node bound below the floor stays exact",
			maxCordonedNodes: 1,
			maxCordonedPct:   10,
			floor:            2,
			totalNodes:       5,
			wantThreshold:    1,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			name:           "the floor does not lower a larger limit",
			maxCordonedPct: 10,
			floor:          2,
			totalNodes:     50,
			wantThreshold:  5,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:           "the floor raises a percentage limit that the fleet size clamps",
			maxCordonedPct: 101,
			floor:          2,
			totalNodes:     1,
			wantThreshold:  2,
			wantBound:      boundMaxCordonedPercentage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &slidingWindowBreaker{cfg: Config{
				TripMaxCordonedNodes:      tt.maxCordonedNodes,
				TripMaxCordonedPercentage: tt.maxCordonedPct,
				StandingFloor:             tt.floor,
			}}

			threshold, bound := b.standingThreshold(tt.totalNodes)
			require.Equal(t, tt.wantThreshold, threshold)
			require.Equal(t, tt.wantBound, bound)
		})
	}
}

func TestValidateBounds_StandingPercentage(t *testing.T) {
	require.NoError(t, Config{TripMaxCordonedPercentage: 25}.validateBounds(),
		"the standing percentage alone should satisfy the at-least-one-bound requirement")

	err := Config{TripMaxCordonedPercentage: -1}.validateBounds()
	require.Error(t, err)
	require.Contains(t, err.Error(), "maxCordonedPercentage must not be negative")

	err = Config{TripMaxCordonedPercentage: math.NaN()}.validateBounds()
	require.Error(t, err)
	require.Contains(t, err.Error(), "maxCordonedPercentage must be a finite number")

	err = Config{TripMaxCordonedPercentage: math.Inf(1)}.validateBounds()
	require.Error(t, err)
	require.Contains(t, err.Error(), "maxCordonedPercentage must be a finite number")
}

func TestIsTripped_StandingPercentageReached_Trips(t *testing.T) {
	ctx := context.Background()
	// One GPU node in the test fleet, so 100% is one node and the single cordoned node
	// reaches it. No cordon events are added, so only the standing bound can trip this.
	b, _ := newStandingBoundBreaker(t, ctx, 0, 100, 1, nil)

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped, "standing percentage reached should trip the breaker")
	require.Equal(t, StateTripped, b.CurrentState())
}

func TestIsTripped_StandingPercentageNotReached_DoesNotTrip(t *testing.T) {
	ctx := context.Background()
	b, _ := newStandingBoundBreaker(t, ctx, 0, 100, 0, nil)

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, tripped, "no cordoned nodes should not reach the standing percentage")
	require.Equal(t, StateClosed, b.CurrentState())
}

// breakerStateSeries returns every exported fault_quarantine_breaker_state series by its state label.
func breakerStateSeries(t *testing.T) map[string]float64 {
	t.Helper()

	return gaugeSeries(t, metrics.FaultQuarantineBreakerState)
}

// gaugeSeries returns every series of a breaker gauge vector by the value of its label
// that is not the group label.
func gaugeSeries(t *testing.T, vec *prometheus.GaugeVec) map[string]float64 {
	t.Helper()

	series := map[string]float64{}
	for _, m := range collectMetrics(vec.Collect) {
		pb := &dto.Metric{}
		require.NoError(t, m.Write(pb))
		// The group label names the breaker. These tests have one breaker, so the key is
		// the value of the other label.
		for _, label := range pb.GetLabel() {
			if label.GetName() != "group" {
				series[label.GetValue()] = pb.GetGauge().GetValue()
			}
		}
	}

	return series
}

func TestBreakerStateGauge_ReportsRestoredState(t *testing.T) {
	for _, restored := range []State{StateClosed, StateTripped} {
		t.Run(string(restored), func(t *testing.T) {
			ctx := context.Background()
			metrics.FaultQuarantineBreakerState.Reset()

			b := newTestBreaker(t, ctx, 10, 50, time.Second, restored)
			assert.Equal(t, map[string]float64{string(restored): 1}, breakerStateSeries(t),
				"the restored state is reported before any evaluation")

			_, err := b.IsTripped(ctx)
			require.NoError(t, err)
			assert.Equal(t, map[string]float64{string(restored): 1}, breakerStateSeries(t))
		})
	}
}

func TestBreakerStateGauge_FollowsTripAndForceState(t *testing.T) {
	ctx := context.Background()
	metrics.FaultQuarantineBreakerState.Reset()
	b := newTestBreaker(t, ctx, 10, 50, time.Second, "")

	for i := range 5 {
		b.AddCordonEvent(fmt.Sprintf("node%d", i))
	}
	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped)
	assert.Equal(t, map[string]float64{string(StateTripped): 1}, breakerStateSeries(t))

	require.NoError(t, b.ForceState(ctx, StateClosed))
	assert.Equal(t, map[string]float64{string(StateClosed): 1}, breakerStateSeries(t))
}

func newNoGPUNodeBreaker(t *testing.T, ctx context.Context) *slidingWindowBreaker {
	t.Helper()

	// Each breaker sets only its own series of the threshold gauge, so a series of a
	// breaker of an earlier test stays until a reset.
	metrics.FaultQuarantineBreakerThresholdNodes.Reset()

	k8sClient := setupTestClient(t)

	require.Eventually(t, func() bool {
		actualNodes, err := k8sClient.GetTotalNodes(ctx)
		return err == nil && actualNodes == 0
	}, 5*time.Second, 50*time.Millisecond, "NodeInformer should see no nodes")

	configMapName := "test-breaker-" + generateTestID()[:8]

	t.Cleanup(func() {
		_ = testClient.CoreV1().ConfigMaps("default").Delete(context.Background(), configMapName, metav1.DeleteOptions{})
	})

	b, err := NewSlidingWindowBreaker(ctx, Config{
		Window:             time.Minute,
		TripPercentage:     50,
		K8sClient:          k8sClient,
		ConfigMapName:      configMapName,
		ConfigMapNamespace: "default",
	})
	require.NoError(t, err)

	return b.(*slidingWindowBreaker)
}

func TestIsTripped_NoGPUNodes_StaysClosed(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)

	metrics.SetFaultQuarantineBreakerThresholdNodes(DefaultGroup, 5, string(boundMaxNodes))

	for range 2 {
		tripped, err := b.IsTripped(ctx)
		require.NoError(t, err, "a cluster without GPU nodes must not fail the breaker check")
		require.False(t, tripped)
	}

	require.Equal(t, StateClosed, b.CurrentState())
	assert.Equal(t, map[string]float64{string(boundNoGPUNodes): 1},
		gaugeSeries(t, metrics.FaultQuarantineBreakerThresholdNodes),
		"the threshold gauge must not keep a value from a nonzero node count")
}

func TestIsTripped_NoGPUNodesWithCordon_Trips(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)
	b.cfg.K8sClient.(*testK8sClient).existingNodes = map[string]bool{"node-outside-gpu-label": true}

	b.AddCordonEvent("node-outside-gpu-label")

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped, "a cordon while no GPU nodes are counted must trip the breaker")
	require.Equal(t, StateTripped, b.CurrentState())
	assert.Equal(t, map[string]float64{string(boundNoGPUNodes): 1},
		gaugeSeries(t, metrics.FaultQuarantineBreakerThresholdNodes))
}

func TestIsTripped_NoGPUNodesAfterCordonedNodeDeleted_StaysClosed(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)

	b.AddCordonEvent("last-gpu-node-replaced")

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, tripped, "a cordon of a node that is gone must not trip the breaker")
	require.Equal(t, StateClosed, b.CurrentState())
}

func TestIsTripped_NoGPUNodesCordonedLookupFails_ReturnsError(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)
	b.cfg.K8sClient.(*testK8sClient).nodeExistsErr = fmt.Errorf("informer cache not synced")

	b.AddCordonEvent("node-outside-gpu-label")

	tripped, err := b.IsTripped(ctx)
	require.Error(t, err)
	require.False(t, tripped)
	require.Equal(t, StateClosed, b.CurrentState())
}

func TestIsTripped_GPUNodeJoinsAfterZero_UsesNodeCount(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, tripped)

	nodeName := "test-node-joins-" + generateTestID()[:6]
	createTestNode(ctx, t, nodeName)
	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	require.Eventually(t, func() bool {
		n, err := b.getTotalNodes(ctx)
		return err == nil && n == 1
	}, 5*time.Second, 50*time.Millisecond, "the joined node should be counted")

	tripped, err = b.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, tripped, "no cordons on a one-node fleet should not trip")
}

func TestForgetDeletedNodes_KeepsNodesThatStillExist(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)
	b.cfg.K8sClient.(*testK8sClient).existingNodes = map[string]bool{"node-b": true}

	b.AddCordonEvent("node-a")
	b.AddCordonEvent("node-b")
	b.AddCordonEvent("node-c")
	require.NoError(t, b.ForgetDeletedNodes(ctx))

	b.mu.Lock()
	defer b.mu.Unlock()

	assert.Equal(t, 1, b.sumBuckets())
	assert.NotContains(t, b.nodeToIndex, "node-a")
	assert.Contains(t, b.nodeToIndex, "node-b")
	assert.NotContains(t, b.nodeToIndex, "node-c")
}

func TestForgetDeletedNodes_NodeExistsError_KeepsWindow(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)
	b.cfg.K8sClient.(*testK8sClient).nodeExistsErr = fmt.Errorf("informer not synced")

	b.AddCordonEvent("node-a")
	require.Error(t, b.ForgetDeletedNodes(ctx))

	b.mu.Lock()
	defer b.mu.Unlock()

	assert.Equal(t, 1, b.sumBuckets())
}

func TestIsTripped_GPUNodesBackAfterCordonedNodeDeleted_StaysClosed(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)

	b.AddCordonEvent("last-gpu-node-replaced")
	require.NoError(t, b.ForgetDeletedNodes(ctx))

	nodeName := "test-node-replacement-" + generateTestID()[:6]
	createTestNode(ctx, t, nodeName)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := testClient.CoreV1().Nodes().Delete(cleanupCtx, nodeName, metav1.DeleteOptions{})
		if err != nil && !errors.IsNotFound(err) {
			t.Errorf("failed to delete node %s: %v", nodeName, err)
		}
	})

	require.Eventually(t, func() bool {
		n, err := b.getTotalNodes(ctx)
		return err == nil && n == 1
	}, 5*time.Second, 50*time.Millisecond, "the replacement node should be counted")

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.False(t, tripped, "a deleted node's cordon must not count against the nodes that replace it")
	require.Equal(t, StateClosed, b.CurrentState())
}

type failingTotalNodesClient struct {
	K8sClientOperations
}

func (c *failingTotalNodesClient) GetTotalNodes(ctx context.Context) (int, error) {
	return 0, fmt.Errorf("node informer cache not synced yet")
}

func TestIsTripped_NodeCountError_ReturnsError(t *testing.T) {
	ctx := context.Background()
	b := newNoGPUNodeBreaker(t, ctx)
	b.cfg.K8sClient = &failingTotalNodesClient{K8sClientOperations: b.cfg.K8sClient}

	tripped, err := b.IsTripped(ctx)
	require.Error(t, err)
	require.False(t, tripped)
	require.Equal(t, StateClosed, b.CurrentState())
}

// labelledSeries returns each series of a gauge vector by all of its labels, such as
// "bound=maxNodes,group=default".
func labelledSeries(t *testing.T, vec *prometheus.GaugeVec) map[string]float64 {
	t.Helper()

	series := map[string]float64{}

	for _, m := range collectMetrics(vec.Collect) {
		pb := &dto.Metric{}
		require.NoError(t, m.Write(pb))

		labels := make([]string, 0, len(pb.GetLabel()))
		for _, label := range pb.GetLabel() {
			labels = append(labels, label.GetName()+"="+label.GetValue())
		}

		sort.Strings(labels)

		series[strings.Join(labels, ",")] = pb.GetGauge().GetValue()
	}

	return series
}

// resetBreakerGauges removes each series of the breaker gauges, so that a test sees only
// the series of its own breaker.
func resetBreakerGauges() {
	metrics.FaultQuarantineBreakerState.Reset()
	metrics.FaultQuarantineBreakerUtilization.Reset()
	metrics.FaultQuarantineBreakerThresholdNodes.Reset()
	metrics.FaultQuarantineBreakerNodes.Reset()
	metrics.FaultQuarantineBreakerCordonedNodes.Reset()
	metrics.FaultQuarantineBreakerCordonedThresholdNodes.Reset()
}

// newConfiguredBreaker builds a breaker from cfg that counts totalNodes nodes. The client
// reports cordonedNodes as the number of nodes that NVSentinel holds quarantined.
func newConfiguredBreaker(
	t *testing.T, ctx context.Context, totalNodes, cordonedNodes int, cfg Config,
) CircuitBreaker {
	t.Helper()

	k8sClient := setupTestClient(t)
	k8sClient.cordonedNodes = cordonedNodes

	for i := range totalNodes {
		nodeName := fmt.Sprintf("configured-node-%d-%s", i, generateTestID()[:6])
		createTestNode(ctx, t, nodeName)

		t.Cleanup(func() {
			_ = testClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
		})
	}

	require.Eventually(t, func() bool {
		n, err := k8sClient.GetTotalNodes(ctx)
		return err == nil && n == totalNodes
	}, 5*time.Second, 50*time.Millisecond, "NodeInformer should see %d nodes", totalNodes)

	cfg.K8sClient = k8sClient
	cfg.ConfigMapName = "test-configured-" + generateTestID()[:8]
	cfg.ConfigMapNamespace = "default"

	t.Cleanup(func() {
		_ = testClient.CoreV1().ConfigMaps("default").Delete(
			context.Background(), cfg.ConfigMapName, metav1.DeleteOptions{})
	})

	b, err := NewSlidingWindowBreaker(ctx, cfg)
	require.NoError(t, err)

	return b
}

// groupLabelCases are the two names that a breaker can have in the group label: the
// default name, and the name in its configuration.
var groupLabelCases = []struct {
	name  string
	group string
	want  string
}{
	{name: "a breaker with no group reports default", group: "", want: "default"},
	{name: "a breaker with a group reports that group", group: "lpu", want: "lpu"},
}

func TestIsTripped_BelowThreshold_ReportsEachGaugeWithTheGroupLabel(t *testing.T) {
	for _, tt := range groupLabelCases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			resetBreakerGauges()

			b := newConfiguredBreaker(t, ctx, 10, 0,
				Config{Window: time.Minute, TripPercentage: 50, Group: tt.group})

			assert.Equal(t, map[string]float64{"group=" + tt.want + ",state=CLOSED": 1},
				labelledSeries(t, metrics.FaultQuarantineBreakerState),
				"the breaker reports its state before the first evaluation")
			assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerNodes),
				"the breaker reports no node count before the first evaluation")
			assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerUtilization),
				"the breaker reports no utilization before the first evaluation")
			assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerThresholdNodes),
				"the breaker reports no threshold before the first evaluation")

			b.AddCordonEvent("node-1")

			tripped, err := b.IsTripped(ctx)
			require.NoError(t, err)
			require.False(t, tripped)

			assert.Equal(t, map[string]float64{"group=" + tt.want + ",state=CLOSED": 1},
				labelledSeries(t, metrics.FaultQuarantineBreakerState))
			assert.Equal(t, map[string]float64{"group=" + tt.want: 0.1},
				labelledSeries(t, metrics.FaultQuarantineBreakerUtilization))
			assert.Equal(t, map[string]float64{"bound=percentage,group=" + tt.want: 5},
				labelledSeries(t, metrics.FaultQuarantineBreakerThresholdNodes))
			assert.Equal(t, map[string]float64{"group=" + tt.want: 10},
				labelledSeries(t, metrics.FaultQuarantineBreakerNodes))
		})
	}
}

func TestIsTripped_TripAndForceState_ReportTheStateWithTheGroupLabel(t *testing.T) {
	for _, tt := range groupLabelCases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			resetBreakerGauges()

			b := newConfiguredBreaker(t, ctx, 10, 0,
				Config{Window: time.Minute, TripPercentage: 50, Group: tt.group})

			for i := range 5 {
				b.AddCordonEvent(fmt.Sprintf("node%d", i))
			}

			tripped, err := b.IsTripped(ctx)
			require.NoError(t, err)
			require.True(t, tripped)
			assert.Equal(t, map[string]float64{"group=" + tt.want + ",state=TRIPPED": 1},
				labelledSeries(t, metrics.FaultQuarantineBreakerState))

			assert.Equal(t, map[string]float64{"group=" + tt.want: 10},
				labelledSeries(t, metrics.FaultQuarantineBreakerNodes),
				"the evaluation that trips the breaker sets the node count")
			assert.Equal(t, map[string]float64{"group=" + tt.want: 0.5},
				labelledSeries(t, metrics.FaultQuarantineBreakerUtilization),
				"the evaluation that trips the breaker sets the utilization")

			require.NoError(t, b.ForceState(ctx, StateClosed))
			assert.Equal(t, map[string]float64{"group=" + tt.want + ",state=CLOSED": 1},
				labelledSeries(t, metrics.FaultQuarantineBreakerState))
		})
	}
}

// A TRIPPED breaker does not evaluate its bounds. The test changes each input of an
// evaluation after the trip, so a second evaluation would report different values.
func TestIsTripped_AlreadyTripped_KeepsTheLastValueOfEachGauge(t *testing.T) {
	ctx := context.Background()

	resetBreakerGauges()

	// The standing bound trips the breaker at the first evaluation: the client reports 5
	// quarantined nodes, and the bound is 5. The window threshold is 8.
	b := newConfiguredBreaker(t, ctx, 10, 5,
		Config{Window: time.Minute, TripPercentage: 80, TripMaxCordonedNodes: 5})

	b.AddCordonEvent("node0")

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped)

	gauges := []struct {
		name string
		vec  *prometheus.GaugeVec
		want map[string]float64
	}{
		{"node count", metrics.FaultQuarantineBreakerNodes,
			map[string]float64{"group=default": 10}},
		{"utilization", metrics.FaultQuarantineBreakerUtilization,
			map[string]float64{"group=default": 0.1}},
		{"threshold", metrics.FaultQuarantineBreakerThresholdNodes,
			map[string]float64{"bound=maxCordonedNodes,group=default": 5}},
		{"standing count", metrics.FaultQuarantineBreakerCordonedNodes,
			map[string]float64{"group=default": 5}},
		{"standing threshold", metrics.FaultQuarantineBreakerCordonedThresholdNodes,
			map[string]float64{"bound=maxCordonedNodes,group=default": 5}},
	}

	for _, gauge := range gauges {
		require.Equal(t, gauge.want, labelledSeries(t, gauge.vec),
			"the %s after the evaluation that trips the breaker", gauge.name)
	}

	// Change each input of an evaluation: one more node, one more cordon in the window, and
	// two more quarantined nodes.
	extraNode := "configured-node-extra-" + generateTestID()[:6]
	createTestNode(ctx, t, extraNode)

	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), extraNode, metav1.DeleteOptions{})
	})

	k8sClient, ok := b.(*slidingWindowBreaker).cfg.K8sClient.(*testK8sClient)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		n, err := k8sClient.GetTotalNodes(ctx)
		return err == nil && n == 11
	}, 5*time.Second, 50*time.Millisecond, "NodeInformer should see the extra node")

	b.AddCordonEvent("node1")

	k8sClient.cordonedNodes = 7

	tripped, err = b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped)

	for _, gauge := range gauges {
		assert.Equal(t, gauge.want, labelledSeries(t, gauge.vec),
			"a TRIPPED breaker keeps the last %s", gauge.name)
	}
}

func TestIsTripped_NoManagedNodes_ReportsEachGaugeWithTheGroupLabel(t *testing.T) {
	for _, tt := range groupLabelCases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			resetBreakerGauges()

			b := newConfiguredBreaker(t, ctx, 0, 0,
				Config{Window: time.Minute, TripPercentage: 50, Group: tt.group})

			tripped, err := b.IsTripped(ctx)
			require.NoError(t, err)
			require.False(t, tripped)

			assert.Equal(t, map[string]float64{"group=" + tt.want + ",state=CLOSED": 1},
				labelledSeries(t, metrics.FaultQuarantineBreakerState))
			assert.Equal(t, map[string]float64{"group=" + tt.want: 0},
				labelledSeries(t, metrics.FaultQuarantineBreakerUtilization))
			assert.Equal(t, map[string]float64{"bound=noGPUNodes,group=" + tt.want: 1},
				labelledSeries(t, metrics.FaultQuarantineBreakerThresholdNodes))
			assert.Equal(t, map[string]float64{"group=" + tt.want: 0},
				labelledSeries(t, metrics.FaultQuarantineBreakerNodes))
		})
	}
}

func TestIsTripped_StandingBound_ReportsTheStandingGauges(t *testing.T) {
	bounds := []struct {
		name                  string
		maxCordonedNodes      int
		maxCordonedPercentage float64
		wantThreshold         float64
		wantBound             Bound
	}{
		{
			name:             "a node count",
			maxCordonedNodes: 5,
			wantThreshold:    5,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			name:                  "a percentage",
			maxCordonedPercentage: 60,
			wantThreshold:         6,
			wantBound:             boundMaxCordonedPercentage,
		},
		{
			name:                  "a percentage above 100",
			maxCordonedPercentage: 150,
			wantThreshold:         10,
			wantBound:             boundFleetSize,
		},
	}

	for _, group := range groupLabelCases {
		for _, bound := range bounds {
			t.Run(group.name+"/"+bound.name, func(t *testing.T) {
				ctx := context.Background()

				resetBreakerGauges()

				b := newConfiguredBreaker(t, ctx, 10, 4, Config{
					Window:                    time.Minute,
					TripMaxCordonedNodes:      bound.maxCordonedNodes,
					TripMaxCordonedPercentage: bound.maxCordonedPercentage,
					Group:                     group.group,
				})

				tripped, err := b.IsTripped(ctx)
				require.NoError(t, err)
				require.False(t, tripped)

				assert.Equal(t, map[string]float64{"group=" + group.want: 4},
					labelledSeries(t, metrics.FaultQuarantineBreakerCordonedNodes))
				assert.Equal(t,
					map[string]float64{"bound=" + string(bound.wantBound) + ",group=" + group.want: bound.wantThreshold},
					labelledSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))
			})
		}
	}
}

func TestIsTripped_StandingBoundTrips_ReportsTheStandingThresholdInBothGauges(t *testing.T) {
	ctx := context.Background()

	resetBreakerGauges()

	// The window threshold is 8 and the standing threshold is 5, so the value shows which
	// threshold the gauge reports.
	b := newConfiguredBreaker(t, ctx, 10, 5,
		Config{Window: time.Minute, TripPercentage: 80, TripMaxCordonedNodes: 5})

	tripped, err := b.IsTripped(ctx)
	require.NoError(t, err)
	require.True(t, tripped)

	want := map[string]float64{"bound=maxCordonedNodes,group=default": 5}
	assert.Equal(t, want, labelledSeries(t, metrics.FaultQuarantineBreakerThresholdNodes))
	assert.Equal(t, want, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))
	assert.Equal(t, map[string]float64{"group=default": 5},
		labelledSeries(t, metrics.FaultQuarantineBreakerCordonedNodes))
}

// TestIsTripped_StandingFloor_ReportsTheStandingThresholdAfterTheFloor has the four floor
// cases of TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold, one case with a
// limit that is equal to the floor, and three cases that trip. The standing threshold gauge
// reports the count that trips the breaker, which is the count after the floor, with the
// bound label that the breaker gives to that count.
func TestIsTripped_StandingFloor_ReportsTheStandingThresholdAfterTheFloor(t *testing.T) {
	tests := []struct {
		name             string
		maxCordonedNodes int
		maxCordonedPct   float64
		totalNodes       int
		cordonedNodes    int
		wantTripped      bool
		wantThreshold    float64
		wantBound        Bound
	}{
		{
			name:           "the floor raises a one-node percentage limit",
			maxCordonedPct: 10,
			totalNodes:     5,
			cordonedNodes:  1,
			wantThreshold:  2,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:             "an explicit node bound below the floor stays exact",
			maxCordonedNodes: 1,
			maxCordonedPct:   10,
			totalNodes:       5,
			cordonedNodes:    0,
			wantThreshold:    1,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			name:           "the floor does not lower a larger limit",
			maxCordonedPct: 10,
			totalNodes:     50,
			cordonedNodes:  2,
			wantThreshold:  5,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:           "the floor raises a percentage limit that the fleet size clamps",
			maxCordonedPct: 101,
			totalNodes:     1,
			cordonedNodes:  1,
			wantThreshold:  2,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:           "the floor does not change a clamped limit that is equal to it",
			maxCordonedPct: 101,
			totalNodes:     2,
			cordonedNodes:  1,
			wantThreshold:  2,
			wantBound:      boundFleetSize,
		},
		{
			name:           "the count reaches the limit that the floor raises",
			maxCordonedPct: 10,
			totalNodes:     5,
			cordonedNodes:  2,
			wantTripped:    true,
			wantThreshold:  2,
			wantBound:      boundMaxCordonedPercentage,
		},
		{
			name:             "the count reaches an explicit node bound below the floor",
			maxCordonedNodes: 1,
			maxCordonedPct:   10,
			totalNodes:       5,
			cordonedNodes:    1,
			wantTripped:      true,
			wantThreshold:    1,
			wantBound:        boundMaxCordonedNodes,
		},
		{
			name:           "the count reaches a fleet size limit that the floor does not raise",
			maxCordonedPct: 150,
			totalNodes:     4,
			cordonedNodes:  4,
			wantTripped:    true,
			wantThreshold:  4,
			wantBound:      boundFleetSize,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			resetBreakerGauges()

			b := newConfiguredBreaker(t, ctx, tt.totalNodes, tt.cordonedNodes, Config{
				Window:                    time.Minute,
				TripMaxCordonedNodes:      tt.maxCordonedNodes,
				TripMaxCordonedPercentage: tt.maxCordonedPct,
				StandingFloor:             2,
			})

			tripped, err := b.IsTripped(ctx)
			require.NoError(t, err)
			assert.Equal(t, tt.wantTripped, tripped)

			standing := map[string]float64{"bound=" + string(tt.wantBound) + ",group=default": tt.wantThreshold}
			assert.Equal(t, standing, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))
			assert.Equal(t, map[string]float64{"group=default": float64(tt.cordonedNodes)},
				labelledSeries(t, metrics.FaultQuarantineBreakerCordonedNodes))

			// The breaker has no window bound. The threshold gauge thus has the value 0 and an
			// empty bound label until the standing bound trips the breaker. After the trip, it
			// has the standing threshold.
			threshold := map[string]float64{"bound=,group=default": 0}
			if tt.wantTripped {
				threshold = standing
			}

			assert.Equal(t, threshold, labelledSeries(t, metrics.FaultQuarantineBreakerThresholdNodes))
		})
	}
}

// TestIsTripped_NoStandingBound_ReportsNoStandingGauges also has a breaker with a floor. The
// floor raises a limit that the percentage gives. It gives no limit to a breaker that has no
// standing bound.
func TestIsTripped_NoStandingBound_ReportsNoStandingGauges(t *testing.T) {
	tests := []struct {
		name  string
		floor int
	}{
		{name: "no floor", floor: 0},
		{name: "a floor of 2", floor: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			resetBreakerGauges()

			// The client reports quarantined nodes, but the breaker has no standing bound.
			b := newConfiguredBreaker(t, ctx, 10, 3,
				Config{Window: time.Minute, TripPercentage: 50, StandingFloor: tt.floor})

			tripped, err := b.IsTripped(ctx)
			require.NoError(t, err)
			require.False(t, tripped)

			assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedNodes))
			assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))
		})
	}
}

// TestIsTripped_NoManagedNodes_ReportsNoStandingGauges has a breaker with a standing bound and
// no managed node. The breaker does not read the number of quarantined nodes then, so it does
// not evaluate the standing bound and reports no standing gauge.
func TestIsTripped_NoManagedNodes_ReportsNoStandingGauges(t *testing.T) {
	tests := []struct {
		name             string
		maxCordonedNodes int
		maxCordonedPct   float64
		floor            int
	}{
		{name: "a node count", maxCordonedNodes: 2},
		{name: "a percentage", maxCordonedPct: 10},
		{name: "a percentage with a floor of 2", maxCordonedPct: 10, floor: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			resetBreakerGauges()

			// The client reports more quarantined nodes than each of these bounds permits.
			b := newConfiguredBreaker(t, ctx, 0, 3, Config{
				Window:                    time.Minute,
				TripPercentage:            50,
				TripMaxCordonedNodes:      tt.maxCordonedNodes,
				TripMaxCordonedPercentage: tt.maxCordonedPct,
				StandingFloor:             tt.floor,
			})

			tripped, err := b.IsTripped(ctx)
			require.NoError(t, err)
			require.False(t, tripped)

			assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedNodes))
			assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))
		})
	}
}

func TestIsTripped_CordonedNodeLookupFails_ReportsNoStandingGauges(t *testing.T) {
	ctx := context.Background()

	resetBreakerGauges()

	b := newConfiguredBreaker(t, ctx, 10, 0, Config{Window: time.Minute, TripMaxCordonedNodes: 5})

	k8sClient, ok := b.(*slidingWindowBreaker).cfg.K8sClient.(*testK8sClient)
	require.True(t, ok)

	k8sClient.cordonedNodesErr = fmt.Errorf("informer cache not synced")

	_, err := b.IsTripped(ctx)
	require.Error(t, err)

	assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedNodes),
		"a count that the breaker cannot read must not be reported as a count")
	assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))
}

func TestIsTripped_NodeCountError_ReportsNoNodeCount(t *testing.T) {
	ctx := context.Background()

	resetBreakerGauges()

	b := newNoGPUNodeBreaker(t, ctx)
	b.cfg.K8sClient = &failingTotalNodesClient{K8sClientOperations: b.cfg.K8sClient}

	_, err := b.IsTripped(ctx)
	require.Error(t, err)

	assert.Empty(t, labelledSeries(t, metrics.FaultQuarantineBreakerNodes),
		"a node count that the breaker cannot read must not be reported as a count")
}
