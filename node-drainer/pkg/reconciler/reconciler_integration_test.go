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

package reconciler_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/model/modeltest"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	annotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/evaluator"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/informers"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/queue"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/reconciler"
	sdkclient "github.com/nvidia/nvsentinel/store-client/pkg/client"
	sdkconfig "github.com/nvidia/nvsentinel/store-client/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
	"github.com/nvidia/nvsentinel/store-client/pkg/utils"
)

// mockDatabaseConfig is a simple mock implementation for testing
type mockDatabaseConfig struct {
	connectionURI  string
	databaseName   string
	collectionName string
}

// mockDataStore is a mock implementation of queue.DataStore for testing
type mockDataStore struct {
	documents map[string]map[string]any
	mu        sync.RWMutex
	updates   atomic.Int32
	// evictionStatuses holds the user pods eviction status of each update that sets one.
	evictionStatuses []string
}

// recordedEvictionStatuses returns the eviction statuses the updates set, oldest first.
func (m *mockDataStore) recordedEvictionStatuses() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return append([]string(nil), m.evictionStatuses...)
}

// updateEvictionStatus returns the user pods eviction status an update sets, if it sets one.
func updateEvictionStatus(update any) (string, bool) {
	updateMap, ok := update.(map[string]any)
	if !ok {
		return "", false
	}

	setMap, ok := updateMap["$set"].(map[string]any)
	if !ok {
		return "", false
	}

	statusMap, ok := setMap["healtheventstatus.userpodsevictionstatus"].(map[string]any)
	if !ok {
		return "", false
	}

	return fmt.Sprintf("%v", statusMap["status"]), true
}

func newMockDataStore() *mockDataStore {
	return &mockDataStore{
		documents: make(map[string]map[string]any),
	}
}

func (m *mockDataStore) storeEvent(nodeName string, event map[string]any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.documents[nodeName] = event
}

func (m *mockDataStore) UpdateDocument(ctx context.Context, filter, update any) (*sdkclient.UpdateResult, error) {
	m.updates.Add(1)

	if status, ok := updateEvictionStatus(update); ok {
		m.mu.Lock()
		m.evictionStatuses = append(m.evictionStatuses, status)
		m.mu.Unlock()
	}

	// Mock implementation - just return success
	return &sdkclient.UpdateResult{
		MatchedCount:  1,
		ModifiedCount: 1,
	}, nil
}

func (m *mockDataStore) FindDocument(ctx context.Context, filter any, options *sdkclient.FindOneOptions) (sdkclient.SingleResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	filterMap, ok := filter.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("invalid filter type")
	}

	nodeName, ok := filterMap["healthevent.nodename"].(string)
	if !ok {
		return nil, fmt.Errorf("nodename not found in filter")
	}

	event, exists := m.documents[nodeName]
	if !exists {
		return nil, fmt.Errorf("document not found for node: %s", nodeName)
	}

	return &mockSingleResult{document: event}, nil
}

func newMockHealthEventStore(healthEvents []datastore.HealthEventWithStatus, err error) *mockHealthEventStore {
	return &mockHealthEventStore{
		healthEvents: healthEvents,
		err:          err,
	}
}

type mockHealthEventStore struct {
	datastore.HealthEventStore
	healthEvents []datastore.HealthEventWithStatus
	// sessionOnlyEvents are newer events that only the quarantine session read returns, after healthEvents.
	// The lookup of one event by id returns healthEvents, so an event here does not change that lookup.
	sessionOnlyEvents []datastore.HealthEventWithStatus
	err               error
}

func (mockStore *mockHealthEventStore) FindHealthEventsByQuery(_ context.Context,
	_ datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
	return mockStore.healthEvents, mockStore.err
}

func (mockStore *mockHealthEventStore) FindLatestHealthEventByQuery(_ context.Context,
	_ datastore.QueryBuilder) (*datastore.HealthEventWithStatus, error) {
	if mockStore.err != nil {
		return nil, mockStore.err
	}

	latest := -1

	for i := range mockStore.healthEvents {
		if !sessionBoundaryStatus(mockStore.healthEvents[i].HealthEventStatus.NodeQuarantined) {
			continue
		}

		if latest < 0 || mockStore.healthEvents[i].CreatedAt.After(mockStore.healthEvents[latest].CreatedAt) {
			latest = i
		}
	}

	if latest < 0 {
		return nil, nil
	}

	event := mockStore.healthEvents[latest]

	return &event, nil
}

func (mockStore *mockHealthEventStore) FindHealthEventsByQueryBatched(_ context.Context, _ datastore.QueryBuilder,
	_ int, fn func([]datastore.HealthEventWithStatus) error) error {
	if mockStore.err != nil {
		return mockStore.err
	}

	events := append(slices.Clone(mockStore.healthEvents), mockStore.sessionOnlyEvents...)
	if len(events) == 0 {
		return nil
	}

	return fn(events)
}

// sessionBoundaryStatus reports a quarantine status that can open or close a session.
// AlreadyQuarantined belongs to a session, but it does not start or end one.
func sessionBoundaryStatus(status *datastore.Status) bool {
	if status == nil {
		return false
	}

	switch string(*status) {
	case string(model.Quarantined), string(model.UnQuarantined), string(model.Cancelled):
		return true
	default:
		return false
	}
}

func (m *mockDatabaseConfig) GetConnectionURI() string {
	return m.connectionURI
}

func (m *mockDatabaseConfig) GetDatabaseName() string {
	return m.databaseName
}

func (m *mockDatabaseConfig) GetCollectionName() string {
	return m.collectionName
}

func (m *mockDatabaseConfig) GetCertConfig() sdkconfig.CertificateConfig {
	return &mockCertConfig{}
}

func (m *mockDatabaseConfig) GetTimeoutConfig() sdkconfig.TimeoutConfig {
	return &mockTimeoutConfig{}
}

func (m *mockDatabaseConfig) GetAppName() string {
	return "node-drainer"
}

// mockCertConfig is a simple mock implementation for testing
type mockCertConfig struct{}

func (m *mockCertConfig) GetCertPath() string {
	return "/tmp/test.crt"
}

func (m *mockCertConfig) GetKeyPath() string {
	return "/tmp/test.key"
}

func (m *mockCertConfig) GetCACertPath() string {
	return "/tmp/ca.crt"
}

// mockTimeoutConfig is a simple mock implementation for testing
type mockTimeoutConfig struct{}

func (m *mockTimeoutConfig) GetPingTimeoutSeconds() int {
	return 300
}

func (m *mockTimeoutConfig) GetPingIntervalSeconds() int {
	return 5
}

func (m *mockTimeoutConfig) GetCACertTimeoutSeconds() int {
	return 360
}

func (m *mockTimeoutConfig) GetCACertIntervalSeconds() int {
	return 5
}

func (m *mockTimeoutConfig) GetChangeStreamRetryDeadlineSeconds() int {
	return 60
}

func (m *mockTimeoutConfig) GetChangeStreamRetryIntervalSeconds() int {
	return 3
}

// go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest
// source <(setup-envtest use -p env)
//
// TestReconciler_ProcessEvent tests the reconciler's ProcessEvent method directly (without queue).
// Each test case validates a specific draining scenario: immediate eviction, force draining,
// unquarantined events, allow completion mode, terminal states, already drained nodes, daemonsets, etc.
func TestReconciler_ProcessEvent(t *testing.T) {
	tests := []struct {
		name                            string
		nodeName                        string
		namespaces                      []string
		pods                            []*v1.Pod
		nodeQuarantined                 model.Status
		drainForce                      bool
		recommendedAction               protos.RecommendedAction
		entitiesImpacted                []*protos.Entity
		existingNodeLabels              map[string]string
		nodeAnnotations                 map[string]string
		annotationHealthEvents          []*protos.HealthEvent
		findHealthEventsByQueryResponse []datastore.HealthEventWithStatus
		expectError                     bool
		expectedNodeLabel               *string
		numReconciles                   int
		enableDrainGPUPods              bool
		validateFunc                    func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error)
	}{
		{
			name:            "ImmediateEviction mode evicts pods",
			nodeName:        "test-node",
			namespaces:      []string{"immediate-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "immediate-test"},
					Spec:       v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				require.ErrorIs(t, err, queue.ErrDrainInProgress)
				assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")
				require.Eventually(t, func() bool {
					pods, _ := client.CoreV1().Pods("immediate-test").List(ctx, metav1.ListOptions{})
					activePodsCount := 0
					for _, pod := range pods.Items {
						if pod.DeletionTimestamp == nil {
							activePodsCount++
						}
					}
					return activePodsCount == 0
				}, 30*time.Second, 1*time.Second, "pods should be evicted")
			},
		},
		{
			name:               "DrainGPUPods enabled only evicts GPU workloads",
			nodeName:           "gpu-drain-node",
			namespaces:         []string{"immediate-test"},
			nodeQuarantined:    model.Quarantined,
			enableDrainGPUPods: true,
			existingNodeLabels: map[string]string{
				statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
			},
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "gpu-pod-1",
						Namespace: "immediate-test",
						Annotations: map[string]string{
							model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-123\"]}}",
						},
					},
					Spec: v1.PodSpec{
						NodeName: "gpu-drain-node",
						Containers: []v1.Container{{
							Name:  "gpu-container",
							Image: "nvidia/cuda:latest",
							Resources: v1.ResourceRequirements{
								Limits: v1.ResourceList{
									v1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
								},
							},
						}},
					},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "cpu-pod-1",
						Namespace: "immediate-test",
					},
					Spec: v1.PodSpec{
						NodeName: "gpu-drain-node",
						Containers: []v1.Container{{
							Name:  "cpu-container",
							Image: "nginx",
						}},
					},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "gpu-pod-2",
						Namespace: "immediate-test",
						Annotations: map[string]string{
							model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-456\"]}}",
						},
					},
					Spec: v1.PodSpec{
						NodeName: "gpu-drain-node",
						Containers: []v1.Container{{
							Name:  "gpu-container",
							Image: "pytorch:latest",
							Resources: v1.ResourceRequirements{
								Limits: v1.ResourceList{
									v1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
								},
							},
						}},
					},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")

				// Verify GPU pods are evicted but CPU pod is preserved
				expectDeletedForPods := map[string]bool{
					"gpu-pod-1": true,  // Has GPU-123, eligible to be evicted
					"cpu-pod-1": false, // preserved
					"gpu-pod-2": true,  // Has GPU-456, eligible to be evicted
				}

				for podName, expectDeleted := range expectDeletedForPods {
					pod, err := client.CoreV1().Pods("immediate-test").Get(ctx, podName, metav1.GetOptions{})
					require.NoError(t, err, "Pod %s should exist", podName)

					if expectDeleted {
						assert.NotNil(t, pod.DeletionTimestamp, "GPU pod %s should be marked for deletion", podName)
					} else {
						assert.Nil(t, pod.DeletionTimestamp, "CPU pod %s should NOT be marked for deletion", podName)
					}
				}

				// Verify that eventually only CPU pod remains (GPU pods evicted)
				require.Eventually(t, func() bool {
					pods, _ := client.CoreV1().Pods("immediate-test").List(ctx, metav1.ListOptions{})
					remainingPods := 0
					for _, pod := range pods.Items {
						if pod.DeletionTimestamp == nil {
							remainingPods++
							// Verify remaining pod is CPU pod
							assert.Equal(t, "cpu-pod-1", pod.Name, "Only CPU pod should remain")
						}
					}
					return remainingPods == 1
				}, 30*time.Second, 1*time.Second, "only CPU pod should remain after GPU pods evicted")
			},
		},
		{
			name:            "DrainOverrides.Force overrides all namespace modes",
			nodeName:        "force-node",
			namespaces:      []string{"completion-test", "timeout-test"},
			nodeQuarantined: model.Quarantined,
			drainForce:      true,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "completion-test"},
					Spec:       v1.PodSpec{NodeName: "force-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-2", Namespace: "timeout-test"},
					Spec:       v1.PodSpec{NodeName: "force-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")
				// Both namespaces should have pods evicted due to force override
				require.Eventually(t, func() bool {
					pods1, _ := client.CoreV1().Pods("completion-test").List(ctx, metav1.ListOptions{
						FieldSelector: fmt.Sprintf("spec.nodeName=%s", nodeName),
					})
					pods2, _ := client.CoreV1().Pods("timeout-test").List(ctx, metav1.ListOptions{
						FieldSelector: fmt.Sprintf("spec.nodeName=%s", nodeName),
					})
					activePods1 := 0
					for _, pod := range pods1.Items {
						if pod.DeletionTimestamp == nil {
							activePods1++
						}
					}
					activePods2 := 0
					for _, pod := range pods2.Items {
						if pod.DeletionTimestamp == nil {
							activePods2++
						}
					}
					return activePods1 == 0 && activePods2 == 0
				}, 30*time.Second, 1*time.Second, "all pods should be evicted due to force override")
			},
		},
		{
			name:            "UnQuarantined event removes draining label",
			nodeName:        "healthy-node",
			namespaces:      []string{"test-ns"},
			nodeQuarantined: model.UnQuarantined,
			pods:            []*v1.Pod{},
			existingNodeLabels: map[string]string{
				statemanager.NVSentinelStateLabelKey: string(statemanager.DrainingLabelValue),
			},
			expectError:       false,
			expectedNodeLabel: nil,
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.NoError(t, err)

				require.Eventually(t, func() bool {
					node, err := client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
					require.NoError(t, err)
					_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
					return !exists
				}, 30*time.Second, 1*time.Second, "draining label should be removed")
			},
		},
		{
			name:            "Partial drain for AllowCompletion mode waits only for pods leveraging given GPU UUID",
			nodeName:        "completion-node",
			namespaces:      []string{"completion-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-1", Namespace: "completion-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-123\"]}}",
					}},
					Spec: v1.PodSpec{
						NodeName: "completion-node",
						Containers: []v1.Container{{
							Name:  "c",
							Image: "nginx",
							Resources: v1.ResourceRequirements{
								Limits: v1.ResourceList{
									v1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
								},
							},
						}},
						InitContainers: []v1.Container{{
							Name:  "c",
							Image: "nginx",
							Resources: v1.ResourceRequirements{
								Limits: v1.ResourceList{
									v1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
								},
							},
						}},
					},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-2", Namespace: "completion-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-456\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "completion-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-3", Namespace: "completion-test"},
					Spec:       v1.PodSpec{NodeName: "completion-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			entitiesImpacted: []*protos.Entity{
				{
					EntityType:  "GPU_UUID",
					EntityValue: "GPU-123",
				},
				{
					EntityType:  "PCI",
					EntityValue: "PCI:0000:00:08",
				},
			},
			recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			numReconciles:     5,
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				require.ErrorIs(t, err, queue.ErrDrainInProgress)
				assert.Contains(t, err.Error(), "waiting for pods to complete")

				nodeEvent := requireSingleNodeEvent(t, client, ctx, nodeName, 5)
				require.Equal(t, v1.EventTypeNormal, nodeEvent.Type)
				require.Equal(t, "AwaitingPodCompletion", nodeEvent.Reason)
				expectedMessage := "Waiting for following pods to finish: [completion-test/running-pod-1]"
				require.Equal(t, expectedMessage, nodeEvent.Message, "only expected pods should be drained")
			},
		},
		{
			name:            "Partial drain for ImmediateEviction mode only evicts for pods leveraging given GPU UUID",
			nodeName:        "test-node",
			namespaces:      []string{"immediate-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "immediate-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-123\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-2", Namespace: "immediate-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-456\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-3", Namespace: "immediate-test"},
					Spec:       v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			entitiesImpacted: []*protos.Entity{
				{
					EntityType:  "GPU_UUID",
					EntityValue: "GPU-123",
				},
				{
					EntityType:  "PCI",
					EntityValue: "PCI:0000:00:08",
				},
			},
			recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")

				// confirm that pod-1 was deleted but not pod-2 and pod-3
				expectDeletedForPods := map[string]bool{
					"pod-1": true,
					"pod-2": false,
					"pod-3": false,
				}
				for podName, expectDeleted := range expectDeletedForPods {
					pod, err := client.CoreV1().Pods("immediate-test").Get(ctx, podName, metav1.GetOptions{})
					require.NoError(t, err)
					assert.True(t, pod.DeletionTimestamp != nil == expectDeleted)
				}
			},
		},
		{
			name:            "Partial drain for ImmediateEviction mode only evicts NotReady but not Failed pods leveraging the given GPU UUID",
			nodeName:        "test-node",
			namespaces:      []string{"immediate-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "immediate-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-123\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodFailed},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-2", Namespace: "immediate-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-123\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning, Conditions: []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionFalse}}},
				},
			},
			entitiesImpacted: []*protos.Entity{
				{
					EntityType:  "GPU_UUID",
					EntityValue: "GPU-123",
				},
				{
					EntityType:  "PCI",
					EntityValue: "PCI:0000:00:08",
				},
			},
			recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")

				// confirm that pod-2 was deleted but not pod-1
				expectDeletedForPods := map[string]bool{
					"pod-1": false,
					"pod-2": true,
				}
				for podName, expectDeleted := range expectDeletedForPods {
					pod, err := client.CoreV1().Pods("immediate-test").Get(ctx, podName, metav1.GetOptions{})
					require.NoError(t, err)
					assert.True(t, pod.DeletionTimestamp != nil == expectDeleted)
				}
			},
		},
		{
			name:            "Partial drain for DeleteAfterTimeout mode only evicts for pods leveraging given GPU UUID",
			nodeName:        "test-node",
			namespaces:      []string{"timeout-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "timeout-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-123\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-2", Namespace: "timeout-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-456\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-3", Namespace: "timeout-test"},
					Spec:       v1.PodSpec{NodeName: "test-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			entitiesImpacted: []*protos.Entity{
				{
					EntityType:  "GPU_UUID",
					EntityValue: "GPU-123",
				},
				{
					EntityType:  "PCI",
					EntityValue: "PCI:0000:00:08",
				},
			},
			recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				require.ErrorIs(t, err, queue.ErrDrainInProgress)
				assert.Contains(t, err.Error(), "waiting for 1 pods to complete or timeout")
				assert.Zero(t, getCounterVecValue(t, metrics.ProcessingErrors, "timeout_eviction_error", nodeName),
					"a pod with time left is no eviction error")

				nodeEvent := requireSingleNodeEvent(t, client, ctx, nodeName, 1)
				require.Equal(t, v1.EventTypeNormal, nodeEvent.Type)
				require.Equal(t, "WaitingBeforeForceDelete", nodeEvent.Reason)
				expectedMessage := "Waiting for following pods to finish: [pod-1] in namespace: [timeout-test] or they will be force deleted on:"
				require.Contains(t, nodeEvent.Message, expectedMessage, "only expected pods should be drained")
			},
		},
		{
			// The event has no entity for its scoped action. The drain is retried, so a fix to scopedActions lets it
			// continue, instead of ending with drain-failed.
			name:            "Partial drain is retried if impacted entity is missing GPU UUID",
			nodeName:        "completion-node",
			namespaces:      []string{"completion-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-1", Namespace: "completion-test", Annotations: map[string]string{
						model.PodDeviceAnnotationName: "{\"devices\":{\"nvidia.com/gpu\":[\"GPU-123\"]}}",
					}},
					Spec:   v1.PodSpec{NodeName: "completion-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			entitiesImpacted: []*protos.Entity{
				{
					EntityType:  "PCI",
					EntityValue: "PCI:0000:00:08",
				},
			},
			recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			expectedNodeLabel: ptr.To(""),
			expectError:       true,
			numReconciles:     2,
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				require.ErrorContains(t, err, "no supported entities for a partial drain found")
				require.ErrorIs(t, err, eventutil.ErrNoImpactedEntity)
				require.NotErrorIs(t, err, queue.ErrDrainInProgress)
				// Each retry is counted as a selection failure, not a generic evaluation error.
				require.GreaterOrEqual(t, getCounterVecValue(t, metrics.ProcessingErrors,
					"impacted_entity_selection_error", nodeName), float64(2))
				pod, getErr := client.CoreV1().Pods("completion-test").Get(ctx, "running-pod-1", metav1.GetOptions{})
				require.NoError(t, getErr)
				require.Nil(t, pod.DeletionTimestamp, "a missing GPU identity must not evict any pod")
				require.Equal(t, v1.PodRunning, pod.Status.Phase)
				nodeEvents, listErr := client.CoreV1().Events("").List(ctx, metav1.ListOptions{
					FieldSelector: "involvedObject.name=" + nodeName,
				})
				require.NoError(t, listErr)
				require.Empty(t, nodeEvents.Items, "selection failure must not start a drain")
				node, getErr := client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				require.NoError(t, getErr)
				assert.NotEqual(t, string(statemanager.DrainFailedLabelValue),
					node.Labels[statemanager.NVSentinelStateLabelKey])
			},
		},
		{
			name:            "Partial drain failure if GPU pod is missing device annotation",
			nodeName:        "completion-node",
			namespaces:      []string{"completion-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-1", Namespace: "completion-test"},
					Spec: v1.PodSpec{NodeName: "completion-node", Containers: []v1.Container{{
						Name:  "c",
						Image: "nginx",
						Resources: v1.ResourceRequirements{
							Limits: v1.ResourceList{
								v1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
							},
						},
					}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			entitiesImpacted: []*protos.Entity{
				{
					EntityType:  "GPU_UUID",
					EntityValue: "GPU-123",
				},
				{
					EntityType:  "PCI",
					EntityValue: "PCI:0000:00:08",
				},
			},
			recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			expectError:       true,
			numReconciles:     1,
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "failed to filter pods using entity: failed to scope the partial drain to GPU_UUID GPU-123: "+
					"pod running-pod-1 is requesting devices but is missing device annotation")
			},
		},
		{
			name:            "Terminal state events are skipped",
			nodeName:        "terminal-node",
			namespaces:      []string{"test-ns"},
			nodeQuarantined: model.Quarantined,
			pods:            []*v1.Pod{},
			expectError:     false,
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name:            "AlreadyQuarantined with already drained node",
			nodeName:        "already-drained-node",
			namespaces:      []string{"test-ns"},
			nodeQuarantined: model.AlreadyQuarantined,
			pods:            []*v1.Pod{},
			annotationHealthEvents: []*protos.HealthEvent{
				{
					Id:             "previous-event",
					NodeName:       "already-drained-node",
					Agent:          "test-agent",
					CheckName:      "test-check",
					ComponentClass: "GPU",
					Version:        1,
				},
			},
			findHealthEventsByQueryResponse: []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						NodeQuarantined: ptr.To(datastore.Quarantined),
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
					HealthEvent: &protos.HealthEvent{
						RecommendedAction: protos.RecommendedAction_RESTART_VM,
					},
				},
			},
			expectError: false,
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name:              "AlreadyQuarantined with missing quarantine annotation is cancelled as stale",
			nodeName:          "stale-already-quarantined-node",
			namespaces:        []string{"test-ns"},
			nodeQuarantined:   model.AlreadyQuarantined,
			pods:              []*v1.Pod{},
			expectError:       false,
			expectedNodeLabel: new(""),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.NoError(t, err)

				node, getErr := client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				require.NoError(t, getErr)

				_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
				assert.False(t, exists, "stale AlreadyQuarantined events should not mutate node state label")
			},
		},
		{
			name:            "DaemonSet pods are ignored during eviction",
			nodeName:        "daemonset-node",
			namespaces:      []string{"immediate-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "daemonset-pod",
						Namespace: "immediate-test",
						OwnerReferences: []metav1.OwnerReference{
							{Kind: "DaemonSet", Name: "test-ds", APIVersion: "apps/v1", UID: "test-ds-uid"},
						},
					},
					Spec:   v1.PodSpec{NodeName: "daemonset-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status: v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")
				require.Eventually(t, func() bool {
					pods, _ := client.CoreV1().Pods("immediate-test").List(ctx, metav1.ListOptions{})
					t.Logf("Pods remaining after eviction: %d", len(pods.Items))
					return len(pods.Items) == 1
				}, 30*time.Second, 1*time.Second)
			},
		},
		{
			name:            "Immediate eviction completes in single pass",
			nodeName:        "single-pass-node",
			namespaces:      []string{"immediate-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "immediate-test"},
					Spec:       v1.PodSpec{NodeName: "single-pass-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "pod-2", Namespace: "immediate-test"},
					Spec:       v1.PodSpec{NodeName: "single-pass-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")
				require.Eventually(t, func() bool {
					pods, _ := client.CoreV1().Pods("immediate-test").List(ctx, metav1.ListOptions{
						FieldSelector: fmt.Sprintf("spec.nodeName=%s", nodeName),
					})
					activePodsCount := 0
					for _, pod := range pods.Items {
						if pod.DeletionTimestamp == nil {
							activePodsCount++
						}
					}
					t.Logf("Active pods remaining after eviction: %d (total: %d)", activePodsCount, len(pods.Items))
					return activePodsCount == 0
				}, 30*time.Second, 1*time.Second, "all pods should be evicted in single pass")
			},
		},
		{
			name:            "AllowCompletion mode waits for pods to complete and verifies consistent pod ordering",
			nodeName:        "completion-node",
			namespaces:      []string{"completion-test"},
			nodeQuarantined: model.Quarantined,
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-3", Namespace: "completion-test"},
					Spec:       v1.PodSpec{NodeName: "completion-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-1", Namespace: "completion-test"},
					Spec:       v1.PodSpec{NodeName: "completion-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "running-pod-2", Namespace: "completion-test"},
					Spec:       v1.PodSpec{NodeName: "completion-node", Containers: []v1.Container{{Name: "c", Image: "nginx"}}},
					Status:     v1.PodStatus{Phase: v1.PodRunning},
				},
			},
			expectError:       true,
			expectedNodeLabel: ptr.To(string(statemanager.DrainingLabelValue)),
			numReconciles:     5,
			validateFunc: func(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, err error) {
				require.ErrorIs(t, err, queue.ErrDrainInProgress)
				assert.Contains(t, err.Error(), "waiting for pods to complete")

				nodeEvent := requireSingleNodeEvent(t, client, ctx, nodeName, 5)
				require.Equal(t, v1.EventTypeNormal, nodeEvent.Type)
				require.Equal(t, "AwaitingPodCompletion", nodeEvent.Reason)
				expectedMessage := "Waiting for following pods to finish: [completion-test/running-pod-1 completion-test/running-pod-2 completion-test/running-pod-3]"
				require.Equal(t, expectedMessage, nodeEvent.Message, "pod list should be in sorted order")

				for _, podName := range []string{"running-pod-1", "running-pod-2", "running-pod-3"} {
					pod, err := client.CoreV1().Pods("completion-test").Get(ctx, podName, metav1.GetOptions{})
					require.NoError(t, err)
					pod.Status.Phase = v1.PodSucceeded
					_, err = client.CoreV1().Pods("completion-test").UpdateStatus(ctx, pod, metav1.UpdateOptions{})
					require.NoError(t, err)
				}

				require.Eventually(t, func() bool {
					for _, podName := range []string{"running-pod-1", "running-pod-2", "running-pod-3"} {
						updatedPod, err := client.CoreV1().Pods("completion-test").Get(ctx, podName, metav1.GetOptions{})
						if err != nil || updatedPod.Status.Phase != v1.PodSucceeded {
							return false
						}
					}
					return true
				}, 30*time.Second, 1*time.Second, "all pod statuses should be updated to succeeded")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setup := setupDirectTest(t, []config.UserNamespace{
				{Name: "immediate-*", Mode: config.ModeImmediateEvict},
				{Name: "completion-*", Mode: config.ModeAllowCompletion},
				{Name: "timeout-*", Mode: config.ModeDeleteAfterTimeout},
			}, false, tt.enableDrainGPUPods)

			nodeLabels := tt.existingNodeLabels
			if nodeLabels == nil {
				nodeLabels = map[string]string{"test-label": "test-value"}
			}
			nodeAnnotations := tt.nodeAnnotations
			if tt.nodeQuarantined == model.Quarantined && nodeAnnotations == nil {
				nodeAnnotations = quarantineAnnotations(t, tt.nodeName)
			}
			if nodeAnnotations == nil && tt.annotationHealthEvents != nil {
				annotationValue, err := createHealthEventAnnotationsMap(tt.annotationHealthEvents)
				require.NoError(t, err)
				nodeAnnotations = map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue}
			}

			createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, tt.nodeName, nodeLabels, nodeAnnotations)
			// Some cases (AlreadyQuarantined) read the node through the
			// informer cache immediately; wait for watch delivery so the
			// evaluation does not race it.
			waitForNodeInInformer(t, setup.informersInstance, tt.nodeName)

			for _, ns := range tt.namespaces {
				createNamespace(setup.ctx, t, setup.client, ns)
			}

			for _, pod := range tt.pods {
				createPod(setup.ctx, t, setup.client, pod.Namespace, pod.Name, tt.nodeName, pod.Status.Phase, pod.Annotations, pod.Spec.Containers[0].Resources.Limits, pod.Status.Conditions)
			}

			if tt.findHealthEventsByQueryResponse != nil {
				setup.healthEventStore.healthEvents = tt.findHealthEventsByQueryResponse
			}

			beforeReceived := getCounterValue(t, metrics.TotalEventsReceived)
			beforeDuration := getHistogramCount(t, metrics.EventHandlingDuration)

			numReconciles := tt.numReconciles
			if numReconciles == 0 {
				numReconciles = 1
			}

			var err error
			for i := 0; i < numReconciles; i++ {
				err = processHealthEvent(setup.ctx, t, setup.reconciler, setup.mockCollection, setup.healthEventStore,
					healthEventOptions{
						nodeName:          tt.nodeName,
						nodeQuarantined:   tt.nodeQuarantined,
						drainForce:        tt.drainForce,
						recommendedAction: tt.recommendedAction,
						entitiesImpacted:  tt.entitiesImpacted,
					})
			}

			afterReceived := getCounterValue(t, metrics.TotalEventsReceived)
			afterDuration := getHistogramCount(t, metrics.EventHandlingDuration)
			assert.GreaterOrEqual(t, afterReceived, beforeReceived+1, "TotalEventsReceived should increment for test case: %s", tt.name)
			assert.GreaterOrEqual(t, afterDuration, beforeDuration+1, "EventHandlingDuration should record observation for test case: %s", tt.name)

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			if tt.expectedNodeLabel != nil {
				require.Eventually(t, func() bool {
					node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, tt.nodeName, metav1.GetOptions{})
					require.NoError(t, err)

					label, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
					if !exists && *tt.expectedNodeLabel == "" {
						return true
					}
					return exists && label == *tt.expectedNodeLabel
				}, 60*time.Second, 1*time.Second, "node label should be %s", *tt.expectedNodeLabel)
			}

			if tt.validateFunc != nil {
				tt.validateFunc(t, setup.client, setup.ctx, tt.nodeName, err)
			}
		})
	}
}

// TestReconciler_DryRunMode validates that dry-run mode doesn't actually evict pods,
// only simulates the eviction and logs what would happen.
func TestReconciler_DryRunMode(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "immediate-*", Mode: config.ModeImmediateEvict},
	}, true)

	nodeName := "dry-run-node"
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "immediate-test")
	createPod(setup.ctx, t, setup.client, "immediate-test", "dry-pod", nodeName, v1.PodRunning, nil, nil, nil)

	err := processHealthEvent(setup.ctx, t, setup.reconciler, setup.mockCollection, setup.healthEventStore,
		healthEventOptions{
			nodeName:        nodeName,
			nodeQuarantined: model.Quarantined,
		})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "immediate eviction completed, requeuing for status verification")

	require.Eventually(t, func() bool {
		pods, err := setup.client.CoreV1().Pods("immediate-test").List(setup.ctx, metav1.ListOptions{})
		if err != nil {
			return false
		}
		return len(pods.Items) == 1
	}, 30*time.Second, 1*time.Second)
}

// TestReconciler_DryRunStateLabel runs each event once outside dry run and once in dry run. The run outside dry run
// is the guard that the event changes the label. Dry run sets no node state label, with a plain set or with a set
// that checks the current value, and leaves the outcome of the pass as it is outside dry run. A removal still clears
// a label left on the node.
func TestReconciler_DryRunStateLabel(t *testing.T) {
	tomlConfig := config.TomlConfig{
		EvictionTimeoutInSeconds:      config.Duration{Duration: 30 * time.Second},
		SystemNamespaces:              "kube-*",
		DeleteAfterTimeoutMinutes:     5,
		NotReadyTimeoutMinutes:        2,
		UserNamespaces:                []config.UserNamespace{{Name: "immediate-*", Mode: config.ModeImmediateEvict}},
		RuleSets:                      []config.DrainRuleSet{stopRuleSet("dry-run-stop", stopPoolExpression)},
		PartialDrainEnabled:           true,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}
	dryRun := setupConfiguredTest(t, tomlConfig, true)
	live := setupConfiguredTest(t, tomlConfig, false)

	tests := []struct {
		name            string
		nodeQuarantined model.Status
		label           statemanager.NVSentinelStateLabelValue
		userPod         bool
		skip            bool // the event carries DrainOverrides.Skip
		stopPool        bool // the node matches the stop rule set
		wantErr         string
		wantLiveLabel   statemanager.NVSentinelStateLabelValue
		wantDryRunLabel statemanager.NVSentinelStateLabelValue
	}{
		{
			name:            "drain with a user pod",
			nodeQuarantined: model.Quarantined,
			userPod:         true,
			wantErr:         "immediate eviction completed, requeuing for status verification",
			wantLiveLabel:   statemanager.DrainingLabelValue,
		},
		{
			name:            "drain without user pods",
			nodeQuarantined: model.Quarantined,
			wantLiveLabel:   statemanager.DrainSucceededLabelValue,
		},
		{
			name:            "drain of a quarantined node",
			nodeQuarantined: model.Quarantined,
			label:           statemanager.QuarantinedLabelValue,
			wantLiveLabel:   statemanager.DrainSucceededLabelValue,
			wantDryRunLabel: statemanager.QuarantinedLabelValue,
		},
		{
			name:            "skip of a quarantined node",
			nodeQuarantined: model.Quarantined,
			label:           statemanager.QuarantinedLabelValue,
			skip:            true,
			wantLiveLabel:   statemanager.DrainSucceededLabelValue,
			wantDryRunLabel: statemanager.QuarantinedLabelValue,
		},
		{
			name:            "stop of a quarantined node",
			nodeQuarantined: model.Quarantined,
			label:           statemanager.QuarantinedLabelValue,
			stopPool:        true,
			wantLiveLabel:   statemanager.DrainStoppedLabelValue,
			wantDryRunLabel: statemanager.QuarantinedLabelValue,
		},
		{
			name:            "unquarantine removes a draining label",
			nodeQuarantined: model.UnQuarantined,
			label:           statemanager.DrainingLabelValue,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, mode := range []struct {
				name      string
				setup     *testSetup
				wantLabel statemanager.NVSentinelStateLabelValue
			}{
				{name: "live", setup: live, wantLabel: tt.wantLiveLabel},
				{name: "dry-run", setup: dryRun, wantLabel: tt.wantDryRunLabel},
			} {
				setup := mode.setup
				nodeName := fmt.Sprintf("state-label-%s-%d", mode.name, i)
				namespace := "immediate-" + nodeName

				labels := map[string]string{"test": "true"}
				if tt.label != "" {
					labels[statemanager.NVSentinelStateLabelKey] = string(tt.label)
				}

				if tt.stopPool {
					labels["pool"] = "quarantine-only"
				}

				createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, labels, quarantineAnnotations(t, nodeName))
				waitForNodeInInformer(t, setup.informersInstance, nodeName)

				if tt.stopPool {
					waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "pool", "quarantine-only")
				}

				if tt.userPod {
					createNamespace(setup.ctx, t, setup.client, namespace)
					createPod(setup.ctx, t, setup.client, namespace, "user-pod", nodeName, v1.PodRunning, nil, nil, nil)
					require.Eventually(t, func() bool {
						pods, err := setup.informersInstance.FindEvictablePodsInNamespaceAndNode(setup.ctx, namespace,
							nodeName, nil)
						return err == nil && len(pods) == 1
					}, 10*time.Second, 50*time.Millisecond)
				}

				event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: tt.nodeQuarantined})
				if tt.skip {
					event["healthevent"].(*protos.HealthEvent).DrainOverrides = &protos.BehaviourOverrides{Skip: true}
				}

				err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, newRecordingStore(), setup.healthEventStore,
					nodeName)
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr, mode.name)
				} else {
					require.NoError(t, err, mode.name)
				}

				// The state manager writes the label before the pass returns.
				if mode.wantLabel == "" {
					requireNoNodeStateLabel(t, setup, nodeName)
				} else {
					require.Equal(t, mode.wantLabel, nodeStateLabel(t, setup, nodeName), mode.name)
				}
			}
		})
	}
}

// TestReconciler_RequeueMechanism validates that the queue requeues events for multi-step workflows.
// Tests immediate eviction triggers requeue, pods get evicted, and node transitions to drain-succeeded.
func TestReconciler_RequeueMechanism(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "immediate-*", Mode: config.ModeImmediateEvict},
	})

	nodeName := "requeue-node"
	createNode(setup.ctx, t, setup.client, nodeName)

	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "immediate-test"}}
	_, err := setup.client.CoreV1().Namespaces().Create(setup.ctx, ns, metav1.CreateOptions{})
	require.NoError(t, err)

	initialDepth := getGaugeValue(t, metrics.QueueDepth)

	createPod(setup.ctx, t, setup.client, "immediate-test", "test-pod", nodeName, v1.PodRunning, nil, nil, nil)
	enqueueHealthEvent(setup.ctx, t, setup.queueMgr, setup.mockCollection, setup.healthEventStore, nodeName)

	require.Eventually(t, func() bool {
		currentDepth := getGaugeValue(t, metrics.QueueDepth)
		return currentDepth > initialDepth || currentDepth == 0
	}, 5*time.Second, 50*time.Millisecond, "Queue depth should change")

	assertPodsEvicted(t, setup.client, setup.ctx, "immediate-test")

	require.Eventually(t, func() bool {
		currentDepth := getGaugeValue(t, metrics.QueueDepth)
		return currentDepth == 0
	}, 10*time.Second, 100*time.Millisecond, "Queue should eventually be empty")
	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainSucceededLabelValue)
}

// TestReconciler_AllowCompletionRequeue validates allow-completion mode with queue-based requeuing.
// Node enters draining state, waits for pods to complete, then transitions to drain-succeeded after pod completion.
func TestReconciler_AllowCompletionRequeue(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "completion-*", Mode: config.ModeAllowCompletion},
	})

	nodeName := "completion-requeue-node"
	createNode(setup.ctx, t, setup.client, nodeName)

	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "completion-test"}}
	_, err := setup.client.CoreV1().Namespaces().Create(setup.ctx, ns, metav1.CreateOptions{})
	require.NoError(t, err)

	createPod(setup.ctx, t, setup.client, "completion-test", "running-pod", nodeName, v1.PodRunning, nil, nil, nil)
	// A known past creation time rather than "now", so the assertion below can be exact: a
	// poll-time value would also be positive, but `time() - start` could then never cross an
	// elapsed-time threshold and the alert would not fire.
	eventCreatedAt := time.Now().Add(-2 * time.Hour)
	enqueueHealthEvent(setup.ctx, t, setup.queueMgr, setup.mockCollection, setup.healthEventStore, nodeName, eventCreatedAt)

	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainingLabelValue)

	time.Sleep(5 * time.Second)

	// allowCompletion has no deadline, so this timestamp is the only signal that the drain is
	// waiting rather than stuck. It must carry the event's creation time while the pod runs.
	require.Eventually(t, func() bool {
		return gaugeVecHasSeries(metrics.NodeDrainAwaitingCompletionEventTimestamp, nodeName) &&
			getGaugeVecValue(t, metrics.NodeDrainAwaitingCompletionEventTimestamp, nodeName) == float64(eventCreatedAt.Unix())
	}, 10*time.Second, 500*time.Millisecond, "awaiting-completion timestamp should carry the event's creation time while a pod is still running")

	updatedPod, err := setup.client.CoreV1().Pods("completion-test").Get(setup.ctx, "running-pod", metav1.GetOptions{})
	require.NoError(t, err)
	updatedPod.Status.Phase = v1.PodSucceeded
	_, err = setup.client.CoreV1().Pods("completion-test").UpdateStatus(setup.ctx, updatedPod, metav1.UpdateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		pod, err := setup.client.CoreV1().Pods("completion-test").Get(setup.ctx, "running-pod", metav1.GetOptions{})
		if err != nil {
			return true
		}
		if pod.Status.Phase == v1.PodSucceeded {
			pod.Finalizers = nil
			_, _ = setup.client.CoreV1().Pods("completion-test").Update(setup.ctx, pod, metav1.UpdateOptions{})
			_ = setup.client.CoreV1().Pods("completion-test").Delete(setup.ctx, "running-pod", metav1.DeleteOptions{
				GracePeriodSeconds: new(int64(0)),
			})
		}
		pods, _ := setup.client.CoreV1().Pods("completion-test").List(setup.ctx, metav1.ListOptions{})
		return len(pods.Items) == 0
	}, 10*time.Second, 500*time.Millisecond)

	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainSucceededLabelValue)

	// Removed once the node stops draining, so time() minus a stale timestamp cannot keep an
	// alert firing after the drain finished.
	require.Eventually(t, func() bool {
		return !gaugeVecHasSeries(metrics.NodeDrainAwaitingCompletionEventTimestamp, nodeName)
	}, 10*time.Second, 500*time.Millisecond, "awaiting-completion series should be removed once the node stops draining")
}

// A node deleted while its drain waits for a pod to finish ends the wait: the event is cancelled,
// and the awaiting-completion series goes with the drain rather than report a wait forever.
func TestReconciler_AllowCompletionDeletedNode_CancelsAndEndsTheWait(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "completion-*", Mode: config.ModeAllowCompletion},
	})

	nodeName := "completion-deleted-node"
	createNode(setup.ctx, t, setup.client, nodeName)

	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "completion-deleted"}}
	_, err := setup.client.CoreV1().Namespaces().Create(setup.ctx, ns, metav1.CreateOptions{})
	require.NoError(t, err)

	createPod(setup.ctx, t, setup.client, "completion-deleted", "running-pod", nodeName, v1.PodRunning, nil, nil, nil)
	enqueueHealthEvent(setup.ctx, t, setup.queueMgr, setup.mockCollection, setup.healthEventStore, nodeName)

	require.Eventually(t, func() bool {
		return gaugeVecHasSeries(metrics.NodeDrainAwaitingCompletionEventTimestamp, nodeName)
	}, 15*time.Second, 500*time.Millisecond, "the drain should wait for the running pod")

	require.NoError(t, setup.client.CoreV1().Nodes().Delete(setup.ctx, nodeName, metav1.DeleteOptions{}))

	require.Eventually(t, func() bool {
		return !gaugeVecHasSeries(metrics.NodeDrainAwaitingCompletionEventTimestamp, nodeName)
	}, 30*time.Second, 500*time.Millisecond, "the wait should end once the node is deleted")
}

// TestReconciler_MultipleNodesRequeue validates concurrent draining of multiple nodes through the queue.
// Ensures the queue handles multiple nodes independently without interference.
func TestReconciler_MultipleNodesRequeue(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "immediate-*", Mode: config.ModeImmediateEvict},
	})

	nodeNames := []string{"node-1", "node-2", "node-3"}
	for _, nodeName := range nodeNames {
		createNode(setup.ctx, t, setup.client, nodeName)
	}

	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "immediate-test"}}
	_, err := setup.client.CoreV1().Namespaces().Create(setup.ctx, ns, metav1.CreateOptions{})
	require.NoError(t, err)

	beforeReceived := getCounterValue(t, metrics.TotalEventsReceived)

	for _, nodeName := range nodeNames {
		createPod(setup.ctx, t, setup.client, "immediate-test", fmt.Sprintf("pod-%s", nodeName), nodeName, v1.PodRunning, nil, nil, nil)
		enqueueHealthEvent(setup.ctx, t, setup.queueMgr, setup.mockCollection, setup.healthEventStore, nodeName)
	}

	assertPodsEvicted(t, setup.client, setup.ctx, "immediate-test")

	for _, nodeName := range nodeNames {
		assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainSucceededLabelValue)
	}

	afterReceived := getCounterValue(t, metrics.TotalEventsReceived)
	assert.GreaterOrEqual(t, afterReceived, beforeReceived+float64(len(nodeNames)), "Should receive events for all nodes")
}

// TestReconciler_DeleteAfterTimeoutThenAllowCompletion validates that AllowCompletion mode
// is automatically processed after DeleteAfterTimeout pods are deleted.
func TestReconciler_DeleteAfterTimeoutThenAllowCompletion(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "timeout-*", Mode: config.ModeDeleteAfterTimeout},
		{Name: "completion-*", Mode: config.ModeAllowCompletion},
	})

	nodeName := "mixed-mode-requeue-node"
	createNode(setup.ctx, t, setup.client, nodeName)

	createNamespace(setup.ctx, t, setup.client, "timeout-test")
	createNamespace(setup.ctx, t, setup.client, "completion-test")

	createPod(setup.ctx, t, setup.client, "timeout-test", "timeout-pod", nodeName, v1.PodRunning, nil, nil, nil)
	createPod(setup.ctx, t, setup.client, "completion-test", "completion-pod", nodeName, v1.PodRunning, nil, nil, nil)

	enqueueHealthEvent(setup.ctx, t, setup.queueMgr, setup.mockCollection, setup.healthEventStore, nodeName)

	// Node should enter draining state
	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainingLabelValue)

	// Simulate DeleteAfterTimeout completion by deleting the timeout pod
	t.Log("Simulating DeleteAfterTimeout completion - deleting timeout-pod")
	err := setup.client.CoreV1().Pods("timeout-test").Delete(setup.ctx, "timeout-pod", metav1.DeleteOptions{
		GracePeriodSeconds: new(int64(0)),
	})
	require.NoError(t, err)

	// Wait for timeout-pod to be fully deleted
	require.Eventually(t, func() bool {
		_, err := setup.client.CoreV1().Pods("timeout-test").Get(setup.ctx, "timeout-pod", metav1.GetOptions{})
		return errors.IsNotFound(err)
	}, 10*time.Second, 500*time.Millisecond, "timeout-pod should be deleted")

	// Verify completion-pod still exists (AllowCompletion mode waits, doesn't delete)
	completionPod, err := setup.client.CoreV1().Pods("completion-test").Get(setup.ctx, "completion-pod", metav1.GetOptions{})
	require.NoError(t, err, "completion-pod should still exist")
	assert.Nil(t, completionPod.DeletionTimestamp, "completion-pod should not be marked for deletion")

	// Verify AllowCompletion mode kicks in by checking for AwaitingPodCompletion event which will be created after
	// DeleteAfterTimeout completes on the node by the reconciler.
	t.Log("Verifying AllowCompletion mode is now processing.")
	require.Eventually(t, func() bool {
		nodeEvents, err := setup.client.CoreV1().Events(metav1.NamespaceDefault).List(setup.ctx, metav1.ListOptions{
			FieldSelector: fmt.Sprintf("involvedObject.name=%s,involvedObject.kind=Node,reason=AwaitingPodCompletion", nodeName),
		})
		if err != nil {
			return false
		}

		return len(nodeEvents.Items) > 0
	}, 15*time.Second, 500*time.Millisecond, "AwaitingPodCompletion event should be created after DeleteAfterTimeout completes")

	// Now simulate completion-pod finishing (AllowCompletion mode)
	t.Log("Simulating completion-pod finishing")
	completionPod.Status.Phase = v1.PodSucceeded
	_, err = setup.client.CoreV1().Pods("completion-test").UpdateStatus(setup.ctx, completionPod, metav1.UpdateOptions{})
	require.NoError(t, err)

	// Clean up the completed pod
	require.Eventually(t, func() bool {
		pod, err := setup.client.CoreV1().Pods("completion-test").Get(setup.ctx, "completion-pod", metav1.GetOptions{})
		if err != nil {
			return true
		}
		if pod.Status.Phase == v1.PodSucceeded {
			pod.Finalizers = nil
			_, _ = setup.client.CoreV1().Pods("completion-test").Update(setup.ctx, pod, metav1.UpdateOptions{})
			_ = setup.client.CoreV1().Pods("completion-test").Delete(setup.ctx, "completion-pod", metav1.DeleteOptions{
				GracePeriodSeconds: new(int64(0)),
			})
		}
		return false
	}, 10*time.Second, 500*time.Millisecond)

	// Node should transition to drain-succeeded after both modes complete
	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainSucceededLabelValue)
}

type MockMongoCollection struct {
	// Database-agnostic functions
	UpdateDocumentFunc func(ctx context.Context, filter any, update any) (*sdkclient.UpdateResult, error)
	FindDocumentFunc   func(ctx context.Context, filter any, options *sdkclient.FindOneOptions) (sdkclient.SingleResult, error)
	FindDocumentsFunc  func(ctx context.Context, filter any, options *sdkclient.FindOptions) (sdkclient.Cursor, error)

	// In-memory store keyed by string _id, used by the worker's lazy fetch.
	mu        sync.RWMutex
	documents map[string]map[string]any
}

// StoreDocument stores a document by its string _id so FindDocument can return it.
func (m *MockMongoCollection) StoreDocument(id string, doc map[string]any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.documents == nil {
		m.documents = make(map[string]map[string]any)
	}
	m.documents[id] = doc
}

// mockSingleResult implements sdkclient.SingleResult interface for testing
type mockSingleResult struct {
	document map[string]any
	err      error
}

func (m *mockSingleResult) Decode(v any) error {
	if m.err != nil {
		return m.err
	}

	resultMap, ok := v.(*map[string]any)
	if !ok {
		jsonBytes, err := json.Marshal(m.document)
		if err != nil {
			return err
		}
		return json.Unmarshal(jsonBytes, v)
	}

	if *resultMap == nil {
		*resultMap = make(map[string]any)
	}

	maps.Copy(*resultMap, m.document)
	return nil
}

func (m *mockSingleResult) Err() error {
	return m.err
}

// DataStore interface methods
func (m *MockMongoCollection) UpdateDocument(ctx context.Context, filter any, update any) (*sdkclient.UpdateResult, error) {
	if m.UpdateDocumentFunc != nil {
		return m.UpdateDocumentFunc(ctx, filter, update)
	}
	return &sdkclient.UpdateResult{MatchedCount: 1, ModifiedCount: 1}, nil
}

func (m *MockMongoCollection) FindDocument(ctx context.Context, filter any, options *sdkclient.FindOneOptions) (sdkclient.SingleResult, error) {
	if m.FindDocumentFunc != nil {
		return m.FindDocumentFunc(ctx, filter, options)
	}

	// Handle _id-based lookup used by the worker's lazy fetch.
	if filterMap, ok := filter.(map[string]any); ok {
		if id, exists := filterMap["_id"]; exists {
			idStr := fmt.Sprintf("%v", id)
			m.mu.RLock()
			doc, found := m.documents[idStr]
			m.mu.RUnlock()
			if found {
				return &mockSingleResult{document: doc}, nil
			}
		}
	}

	return &MockSingleResult{}, nil
}

// Mock implementations for client interfaces
type MockSingleResult struct {
	DecodeFunc func(v any) error
	ErrFunc    func() error
}

func (m *MockSingleResult) Decode(v any) error {
	if m.DecodeFunc != nil {
		return m.DecodeFunc(v)
	}
	return nil
}

func (m *MockSingleResult) Err() error {
	if m.ErrFunc != nil {
		return m.ErrFunc()
	}
	return nil
}

type MockCursor struct {
	AllFunc    func(ctx context.Context, results any) error
	NextFunc   func(ctx context.Context) bool
	CloseFunc  func(ctx context.Context) error
	DecodeFunc func(val any) error
	ErrFunc    func() error
}

func (m *MockCursor) All(ctx context.Context, results any) error {
	if m.AllFunc != nil {
		return m.AllFunc(ctx, results)
	}
	return nil
}

func (m *MockCursor) Next(ctx context.Context) bool {
	if m.NextFunc != nil {
		return m.NextFunc(ctx)
	}
	return false
}

func (m *MockCursor) Close(ctx context.Context) error {
	if m.CloseFunc != nil {
		return m.CloseFunc(ctx)
	}
	return nil
}

func (m *MockCursor) Decode(val any) error {
	if m.DecodeFunc != nil {
		return m.DecodeFunc(val)
	}
	return nil
}

func (m *MockCursor) Err() error {
	if m.ErrFunc != nil {
		return m.ErrFunc()
	}
	return nil
}

type requeueTestSetup struct {
	*testSetup
	queueMgr queue.EventQueueManager
}

type testSetup struct {
	ctx               context.Context
	client            kubernetes.Interface
	reconciler        *reconciler.Reconciler
	mockCollection    *MockMongoCollection
	healthEventStore  *mockHealthEventStore
	informersInstance *informers.Informers
	restConfig        *rest.Config
	dynamicClient     dynamic.Interface
	mockDB            *mockDataStore
}

func requireSingleNodeEvent(
	t *testing.T,
	client kubernetes.Interface,
	ctx context.Context,
	nodeName string,
	expectedCount int32,
) v1.Event {
	t.Helper()

	eventListOptions := metav1.ListOptions{
		FieldSelector: fmt.Sprintf("involvedObject.name=%s,involvedObject.kind=Node", nodeName),
	}
	require.Eventually(t, func() bool {
		nodeEvents, err := client.CoreV1().Events(metav1.NamespaceDefault).List(ctx, eventListOptions)
		return err == nil && len(nodeEvents.Items) == 1 && nodeEvents.Items[0].Count == expectedCount
	}, 5*time.Second, 50*time.Millisecond, "node event should be recorded asynchronously with count %d", expectedCount)

	nodeEvents, err := client.CoreV1().Events(metav1.NamespaceDefault).List(ctx, eventListOptions)
	require.NoError(t, err)
	require.Len(t, nodeEvents.Items, 1, "only one event should be created despite multiple reconciliations")
	require.Equal(t, expectedCount, nodeEvents.Items[0].Count)

	return nodeEvents.Items[0]
}

// setupDirectTest builds the legacy namespace configuration used by reconciler API tests.
func setupDirectTest(t *testing.T, userNamespaces []config.UserNamespace, dryRun bool, drainGPUPods ...bool) *testSetup {
	t.Helper()

	enableDrainGPUPods := false
	if len(drainGPUPods) > 0 {
		enableDrainGPUPods = drainGPUPods[0]
	}

	tomlConfig := config.TomlConfig{
		EvictionTimeoutInSeconds:      config.Duration{Duration: 30 * time.Second},
		SystemNamespaces:              "kube-*",
		DeleteAfterTimeoutMinutes:     5,
		NotReadyTimeoutMinutes:        2,
		DrainOnlyConfiguredDevicePods: enableDrainGPUPods,
		UserNamespaces:                userNamespaces,
		PartialDrainEnabled:           true,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}
	return setupConfiguredTest(t, tomlConfig, dryRun)
}

// setupConfiguredTest
// starts an API server, syncs the policy-aware informer and constructs a reconciler with a mock datastore.
func setupConfiguredTest(t *testing.T, tomlConfig config.TomlConfig, dryRun bool) *testSetup {
	t.Helper()
	ctx := t.Context()
	testEnv := envtest.Environment{}
	cfg, err := testEnv.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = testEnv.Stop() })
	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	policies, err := config.CompilePodDrainPolicies(tomlConfig.PodDrainPolicies)
	require.NoError(t, err)

	// Create mock database config for testing
	mockDatabaseConfig := &mockDatabaseConfig{
		connectionURI:  "mongodb://localhost:27017",
		databaseName:   "test_db",
		collectionName: "test_collection",
	}

	reconcilerConfig := config.ReconcilerConfig{
		TomlConfig:     tomlConfig,
		DatabaseConfig: mockDatabaseConfig,
		TokenConfig: sdkclient.TokenConfig{
			ClientName:      "test-client",
			TokenDatabase:   "test_db",
			TokenCollection: "tokens",
		},
		StateManager: statemanager.NewStateManager(client),
	}

	informersInstance, err := informers.NewInformers(
		client,
		1*time.Minute,
		new(2),
		tomlConfig.DrainOnlyConfiguredDevicePods,
		tomlConfig.PartialRemediationEntityTypes,
		dryRun,
		tomlConfig.SystemNamespaces,
		informers.NodeFieldsWithRules(nil, config.NodeRuleExpressions(tomlConfig.RuleSets)),
		policies.LabelKeys()...,
	)
	require.NoError(t, err)

	go func() { _ = informersInstance.Run(ctx) }()
	require.Eventually(t, informersInstance.HasSynced, 30*time.Second, 1*time.Second)

	// Create a mock database client for the test
	mockDB := &mockDataStore{}
	healthEventStore := newMockHealthEventStore(nil, nil)
	r, err := reconciler.NewReconciler(reconcilerConfig, dryRun, client, informersInstance, mockDB, healthEventStore, nil, nil)
	require.NoError(t, err)

	return &testSetup{
		ctx:               ctx,
		client:            client,
		reconciler:        r,
		mockCollection:    &MockMongoCollection{},
		healthEventStore:  healthEventStore,
		informersInstance: informersInstance,
	}
}

func setupRequeueTest(t *testing.T, userNamespaces []config.UserNamespace) *requeueTestSetup {
	t.Helper()
	setup := setupDirectTest(t, userNamespaces, false)

	queueMgr := setup.reconciler.GetQueueManager()
	queueMgr.Start(setup.ctx)
	t.Cleanup(setup.reconciler.Shutdown)

	return &requeueTestSetup{
		testSetup: setup,
		queueMgr:  queueMgr,
	}
}

func setupCustomDrainTest(t *testing.T, customDrainConfig config.CustomDrainConfig) *testSetup {
	t.Helper()

	return setupCustomDrain(t, customDrainConfig, nil, nil)
}

func setupCustomDrain(t *testing.T, customDrainConfig config.CustomDrainConfig,
	userNamespaces []config.UserNamespace, ruleSets []config.DrainRuleSet) *testSetup {
	t.Helper()
	ctx := t.Context()

	testEnv := envtest.Environment{
		CRDDirectoryPaths: []string{"testdata/crds"},
	}
	cfg, err := testEnv.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = testEnv.Stop() })

	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	dynamicClient, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
	require.NoError(t, err)

	cachedClient := memory.NewMemCacheClient(discoveryClient)
	restMapper := restmapper.NewDeferredDiscoveryRESTMapper(cachedClient)

	gvk := schema.GroupVersionKind{
		Group:   customDrainConfig.ApiGroup,
		Version: customDrainConfig.Version,
		Kind:    customDrainConfig.Kind,
	}
	require.Eventually(t, func() bool {
		_, err := restMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		return err == nil
	}, 10*time.Second, 500*time.Millisecond, "CRD should be registered")

	customDrainNodes, err := config.CompileCustomDrainNodeSelector(customDrainConfig)
	require.NoError(t, err)

	tomlConfig := config.TomlConfig{
		EvictionTimeoutInSeconds:      config.Duration{Duration: 30 * time.Second},
		SystemNamespaces:              "kube-*",
		DeleteAfterTimeoutMinutes:     5,
		NotReadyTimeoutMinutes:        2,
		DrainOnlyConfiguredDevicePods: false,
		UserNamespaces:                userNamespaces,
		CustomDrain:                   customDrainConfig,
		RuleSets:                      ruleSets,
		PartialDrainEnabled:           true,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}

	mockDatabaseConfig := &mockDatabaseConfig{
		connectionURI:  "mongodb://localhost:27017",
		databaseName:   "test_db",
		collectionName: "test_collection",
	}

	reconcilerConfig := config.ReconcilerConfig{
		TomlConfig:     tomlConfig,
		DatabaseConfig: mockDatabaseConfig,
		TokenConfig: sdkclient.TokenConfig{
			ClientName:      "test-client",
			TokenDatabase:   "test_db",
			TokenCollection: "tokens",
		},
		StateManager: statemanager.NewStateManager(client),
	}

	informersInstance, err := informers.NewInformers(
		client,
		1*time.Minute,
		new(2),
		false,
		tomlConfig.PartialRemediationEntityTypes,
		false,
		tomlConfig.SystemNamespaces,
		informers.NodeFieldsWithRules(customDrainNodes.LabelKeys(), config.NodeRuleExpressions(ruleSets)),
	)
	require.NoError(t, err)

	go func() { _ = informersInstance.Run(ctx) }()
	require.Eventually(t, informersInstance.HasSynced, 30*time.Second, 1*time.Second)

	mockDB := newMockDataStore()
	healthEventStore := newMockHealthEventStore(nil, nil)
	r, err := reconciler.NewReconciler(reconcilerConfig, false, client, informersInstance, mockDB, healthEventStore, dynamicClient, restMapper)
	require.NoError(t, err)

	return &testSetup{
		ctx:               ctx,
		client:            client,
		reconciler:        r,
		mockCollection:    &MockMongoCollection{},
		healthEventStore:  healthEventStore,
		informersInstance: informersInstance,
		restConfig:        cfg,
		dynamicClient:     dynamicClient,
		mockDB:            mockDB,
	}
}

// quarantineAnnotations returns the annotation that fault-quarantine writes before it records Quarantined.
func quarantineAnnotations(t *testing.T, nodeName string) map[string]string {
	t.Helper()

	raw, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{{Id: nodeName + "-event", NodeName: nodeName}})
	require.NoError(t, err)

	return map[string]string{common.QuarantineHealthEventAnnotationKey: raw}
}

func createNode(ctx context.Context, t *testing.T, client kubernetes.Interface, nodeName string) {
	t.Helper()
	createNodeWithLabelsAndAnnotations(ctx, t, client, nodeName, map[string]string{"test": "true"}, quarantineAnnotations(t, nodeName))
}

// waitForNodeInInformer blocks until the node created through the API server
// becomes visible in the shared informer's local cache. Node creation and the
// informer's watch delivery are asynchronous, so tests that evaluate a health
// event immediately after creating the node race the cache and flake on
// loaded runners without this wait.
func waitForNodeInInformer(t *testing.T, inf *informers.Informers, nodeName string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := inf.GetNode(nodeName)
		return err == nil
	}, 30*time.Second, 50*time.Millisecond,
		"node %s should become visible in the informer cache", nodeName)
}

func createNodeWithLabelsAndAnnotations(ctx context.Context, t *testing.T, client kubernetes.Interface,
	nodeName string, labels map[string]string, annotations map[string]string) {
	t.Helper()
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: labels, Annotations: annotations},
		Status:     v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}},
	}
	_, err := client.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	require.NoError(t, err)
}

func createNamespace(ctx context.Context, t *testing.T, client kubernetes.Interface, name string) {
	t.Helper()
	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	_, err := client.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{})
	if err != nil && !errors.IsAlreadyExists(err) {
		require.NoError(t, err)
	}
}

func createPod(ctx context.Context, t *testing.T, client kubernetes.Interface, namespace, name, nodeName string, phase v1.PodPhase,
	annotations map[string]string, limits v1.ResourceList, conditions []v1.PodCondition) {
	t.Helper()
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Annotations: annotations},
		Spec: v1.PodSpec{NodeName: nodeName, Containers: []v1.Container{{Name: "c", Image: "nginx",
			Resources: v1.ResourceRequirements{Limits: limits}}}},
		Status: v1.PodStatus{Phase: phase, Conditions: conditions},
	}
	po, err := client.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{})
	require.NoError(t, err)
	po.Status = pod.Status
	_, err = client.CoreV1().Pods(namespace).UpdateStatus(ctx, po, metav1.UpdateOptions{})
	require.NoError(t, err)
}

type healthEventOptions struct {
	nodeName          string
	eventID           string
	nodeQuarantined   model.Status
	createdAt         time.Time
	drainForce        bool
	recommendedAction protos.RecommendedAction
	entitiesImpacted  []*protos.Entity
}

func createHealthEvent(opts healthEventOptions) map[string]any {
	eventID := opts.nodeName + "-event"
	if opts.eventID != "" {
		eventID = opts.eventID
	}
	createdAt := opts.createdAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}

	healthEvent := &protos.HealthEvent{
		NodeName:          opts.nodeName,
		Id:                eventID,
		CheckName:         "test-check",
		RecommendedAction: opts.recommendedAction,
		EntitiesImpacted:  opts.entitiesImpacted,
	}

	if opts.drainForce {
		healthEvent.DrainOverrides = &protos.BehaviourOverrides{Force: true}
	}

	return map[string]any{
		"_id":         eventID,
		"healthevent": healthEvent,
		"healtheventstatus": &protos.HealthEventStatus{
			NodeQuarantined:        string(opts.nodeQuarantined),
			UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.StatusInProgress)},
		},
		"createdAt": createdAt,
	}
}

func enqueueHealthEvent(ctx context.Context, t *testing.T, queueMgr queue.EventQueueManager,
	collection *MockMongoCollection, healthEventStore datastore.HealthEventStore, nodeName string,
	createdAt ...time.Time) {
	t.Helper()
	opts := healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.Quarantined,
	}
	if len(createdAt) > 0 {
		opts.createdAt = createdAt[0]
	}
	event := createHealthEvent(opts)
	// Store event in collection so the worker can fetch it by _id via lazy fetch.
	if id, ok := event["_id"]; ok {
		collection.StoreDocument(fmt.Sprintf("%v", id), event)
	}
	require.NoError(t, queueMgr.EnqueueEventGeneric(ctx, nodeName, event, collection, healthEventStore, event["_id"]))
}

func processHealthEvent(ctx context.Context, t *testing.T, r *reconciler.Reconciler, collection *MockMongoCollection,
	healthEventStore datastore.HealthEventStore, opts healthEventOptions) error {
	t.Helper()
	event := createHealthEvent(opts)
	return r.ProcessEventGeneric(ctx, event, collection, healthEventStore, opts.nodeName)
}

func assertNodeLabel(t *testing.T, client kubernetes.Interface, ctx context.Context, nodeName string, expectedLabel statemanager.NVSentinelStateLabelValue) {
	t.Helper()
	require.Eventually(t, func() bool {
		node, err := client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		label, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
		return exists && label == string(expectedLabel)
	}, 30*time.Second, 1*time.Second)
}

// nodeStateLabel reads the node state label from the API server, where the state manager reads it.
// The node cache also keeps the label for the drain-stopped gauge. An empty value means the node
// has no state label or one with an empty value.
func nodeStateLabel(t *testing.T, setup *testSetup, nodeName string) statemanager.NVSentinelStateLabelValue {
	t.Helper()

	node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	return statemanager.NVSentinelStateLabelValue(node.Labels[statemanager.NVSentinelStateLabelKey])
}

// requireNoNodeStateLabel checks on the API server that the node has no state label key, which nodeStateLabel does
// not tell apart from a label with an empty value.
func requireNoNodeStateLabel(t *testing.T, setup *testSetup, nodeName string) {
	t.Helper()

	node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	value, ok := node.Labels[statemanager.NVSentinelStateLabelKey]
	require.False(t, ok, "the node should have no state label, found %q", value)
}

// setNodeStateLabel writes the node state label as another module would, or removes it when value is empty. The
// state manager reads the label from the API server, so there is no node cache to wait for.
func setNodeStateLabel(t *testing.T, setup *testSetup, nodeName string,
	value statemanager.NVSentinelStateLabelValue) {
	t.Helper()

	node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	if value == "" {
		delete(node.Labels, statemanager.NVSentinelStateLabelKey)
	} else {
		node.Labels[statemanager.NVSentinelStateLabelKey] = string(value)
	}

	_, err = setup.client.CoreV1().Nodes().Update(setup.ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// setNodeQuarantine writes the quarantine annotation and the state label of the node in one Node update, as
// fault-quarantine does. A nil annotations removes the annotation, and an empty label removes the label.
func setNodeQuarantine(t *testing.T, setup *testSetup, nodeName string, annotations map[string]string,
	label statemanager.NVSentinelStateLabelValue) {
	t.Helper()

	node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	node.Annotations = annotations

	if label == "" {
		delete(node.Labels, statemanager.NVSentinelStateLabelKey)
	} else {
		node.Labels[statemanager.NVSentinelStateLabelKey] = string(label)
	}

	_, err = setup.client.CoreV1().Nodes().Update(setup.ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// requireNextEventPriority enqueues an event of the node and checks the ready-queue lane and reason it gets. A node
// in the draining state sends its events to the low lane. No worker runs in these tests, so the event only waits.
// The queue holds an event id once, so a second check on the same node passes the id of another event.
func requireNextEventPriority(t *testing.T, setup *testSetup, nodeName, priority, reason string, eventID ...string) {
	t.Helper()

	opts := healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined}
	if len(eventID) > 0 {
		opts.eventID = eventID[0]
	}

	event := createHealthEvent(opts)
	setup.mockCollection.StoreDocument(fmt.Sprintf("%v", event["_id"]), event)

	before := getCounterVecValue(t, metrics.QueueItemsAssigned, priority, reason)
	require.NoError(t, setup.reconciler.GetQueueManager().EnqueueEventGeneric(setup.ctx, nodeName, event,
		setup.mockCollection, setup.healthEventStore, event["_id"]))
	require.Equal(t, before+1, getCounterVecValue(t, metrics.QueueItemsAssigned, priority, reason),
		"the next event of node %s should get priority %s for reason %s", nodeName, priority, reason)
}

func assertPodsEvicted(t *testing.T, client kubernetes.Interface, ctx context.Context, namespace string) {
	t.Helper()

	require.Eventually(t, func() bool {
		pods, _ := client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
		allMarkedForDeletion := true
		for _, p := range pods.Items {
			if p.DeletionTimestamp == nil {
				allMarkedForDeletion = false
			} else {
				pod := p
				pod.Finalizers = nil
				_, _ = client.CoreV1().Pods(namespace).Update(ctx, &pod, metav1.UpdateOptions{})
			}
		}
		return allMarkedForDeletion
	}, 30*time.Second, 1*time.Second)

	require.Eventually(t, func() bool {
		pods, _ := client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
		for _, p := range pods.Items {
			if p.DeletionTimestamp != nil {
				_ = client.CoreV1().Pods(namespace).Delete(ctx, p.Name, metav1.DeleteOptions{
					GracePeriodSeconds: new(int64(0)),
				})
			}
		}
		return len(pods.Items) == 0
	}, 10*time.Second, 200*time.Millisecond)
}

// Metrics Tests

// TestMetrics_ProcessingErrors tests unmarshal errors
func TestMetrics_ProcessingErrors(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "test-*", Mode: config.ModeImmediateEvict},
	}, false)

	nodeName := "test-node"
	beforeError := getCounterVecValue(t, metrics.ProcessingErrors, "unmarshal_error", nodeName)

	invalidEvent := map[string]any{
		"invalid": "structure",
	}
	_ = setup.reconciler.ProcessEventGeneric(setup.ctx, invalidEvent, setup.mockCollection, setup.healthEventStore, nodeName)

	afterError := getCounterVecValue(t, metrics.ProcessingErrors, "unmarshal_error", nodeName)
	assert.Greater(t, afterError, beforeError, "ProcessingErrors should increment for unmarshal_error")
}

// A DeleteAfterTimeout drain counts timeout_eviction_error only for a force delete that fails. A pod with time left
// is a wait, and so is a pod that was force deleted and is not gone yet.
func TestMetrics_TimeoutEvictionErrorCountsOnlyAFailedDelete(t *testing.T) {
	const (
		nodeName  = "metrics-timeout-error-node"
		namespace = "timeout-error-test"
		podName   = "timeout-pod"
	)

	ctx := t.Context()

	// The API server answers the first DELETE of the pod with an HTTP 500.
	deletes := &testutils.Faults{Method: "DELETE", Path: "/api/v1/namespaces/" + namespace + "/pods/" + podName}
	deletes.Fail.Store(1)

	cfg := rest.CopyConfig(scenarioConfig)
	cfg.Wrap(deletes.Wrap)

	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	createNodeWithLabelsAndAnnotations(ctx, t, client, nodeName, map[string]string{
		statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
	}, quarantineAnnotations(t, nodeName))
	t.Cleanup(func() { scenarioDeleteNode(t, nodeName) })
	createNamespace(ctx, t, client, namespace)
	createPod(ctx, t, client, namespace, podName, nodeName, v1.PodRunning, nil, nil, nil)

	informersInstance, err := informers.NewInformers(client, time.Minute, new(2), false, nil, false, "kube-*",
		informers.NodeFields(nil))
	require.NoError(t, err)

	go func() { _ = informersInstance.Run(ctx) }()
	require.Eventually(t, informersInstance.HasSynced, 30*time.Second, 10*time.Millisecond)
	waitForNodeInInformer(t, informersInstance, nodeName)

	healthEventStore := newMockHealthEventStore(nil, nil)
	r, err := reconciler.NewReconciler(config.ReconcilerConfig{
		TomlConfig: config.TomlConfig{
			UserNamespaces:            []config.UserNamespace{{Name: namespace, Mode: config.ModeDeleteAfterTimeout}},
			DeleteAfterTimeoutMinutes: 5,
			SystemNamespaces:          "kube-*",
		},
		DatabaseConfig: &mockDatabaseConfig{},
		StateManager:   statemanager.NewStateManager(client),
	}, false, client, informersInstance, &mockDataStore{}, healthEventStore, nil, nil)
	require.NoError(t, err)
	t.Cleanup(r.Shutdown)

	for _, pass := range []struct {
		name string
		// eventAge is the age of the event. The pods of an event older than 5 minutes are force deleted.
		eventAge    time.Duration
		wantErr     string
		wantDeletes int
		wantCounted float64
		wantTimeout float64
	}{
		{name: "the pod has time left", eventAge: time.Minute, wantErr: "waiting for 1 pods", wantTimeout: 1},
		{name: "the force delete fails", eventAge: 10 * time.Minute, wantErr: "failed to force delete",
			wantDeletes: 1, wantCounted: 1},
		{name: "the force delete succeeds", eventAge: 10 * time.Minute, wantErr: "force deleted 1 pods",
			wantDeletes: 2},
	} {
		before := getCounterVecValue(t, metrics.ProcessingErrors, "timeout_eviction_error", nodeName)

		err := processHealthEvent(ctx, t, r, &MockMongoCollection{}, healthEventStore, healthEventOptions{
			nodeName:        nodeName,
			nodeQuarantined: model.Quarantined,
			createdAt:       time.Now().Add(-pass.eventAge),
		})
		require.ErrorContains(t, err, pass.wantErr, pass.name)
		require.Equal(t, pass.wantDeletes, deletes.Count("DELETE"), pass.name)
		require.Equal(t, pass.wantCounted,
			getCounterVecValue(t, metrics.ProcessingErrors, "timeout_eviction_error", nodeName)-before, pass.name)
		require.Equal(t, pass.wantTimeout, getGaugeVecValue(t, metrics.NodeDrainTimeout, nodeName), pass.name)
	}
}

func createHealthEventAnnotationsMap(healthEvents []*protos.HealthEvent) (string, error) {
	healthEventsAnnotationsMap := &annotation.HealthEventsAnnotationMap{
		Events: make(map[annotation.HealthEventKey]*protos.HealthEvent),
	}
	for _, event := range healthEvents {
		healthEventsAnnotationsMap.Events[annotation.CreateEventKeyForEntity(event, nil)] = event
	}
	annotationsMapBytes, err := healthEventsAnnotationsMap.MarshalJSON()
	if err != nil {
		return "", err
	}
	return string(annotationsMapBytes), nil
}

// TestMetrics_AlreadyQuarantinedDoesNotIncrementDrainSuccess tests that AlreadyDrained doesn't double-count
func TestMetrics_AlreadyQuarantinedDoesNotIncrementDrainSuccess(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "test-*", Mode: config.ModeImmediateEvict},
	}, false)

	nodeName := "metrics-already-drained-node"
	annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{
		{
			Id: "68ba1f82edf24b925c99cce8",
		},
	})
	assert.NoError(t, err)
	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{"test": "true"},
		map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue})
	// The AlreadyQuarantined path reads the node through the informer cache,
	// which learns about the node asynchronously; without this wait the
	// evaluation below races the watch delivery and flakes on loaded runners.
	waitForNodeInInformer(t, setup.informersInstance, nodeName)

	setup.healthEventStore.healthEvents = []datastore.HealthEventWithStatus{
		{
			HealthEventStatus: datastore.HealthEventStatus{
				NodeQuarantined: ptr.To(datastore.Quarantined),
				UserPodsEvictionStatus: datastore.OperationStatus{
					Status: datastore.StatusSucceeded,
				},
			},
			HealthEvent: &protos.HealthEvent{
				RecommendedAction: protos.RecommendedAction_RESTART_VM,
			},
		},
	}

	beforeSkipped := getCounterVecValue(t, metrics.EventsProcessed, metrics.DrainStatusSkipped, nodeName, string(evaluator.DrainScopeFull))

	_ = processHealthEvent(setup.ctx, t, setup.reconciler, setup.mockCollection, setup.healthEventStore, healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.AlreadyQuarantined,
	})

	afterSkipped := getCounterVecValue(t, metrics.EventsProcessed, metrics.DrainStatusSkipped, nodeName, string(evaluator.DrainScopeFull))
	assert.GreaterOrEqual(t, afterSkipped, beforeSkipped+1, "EventsProcessed with drain_status=skipped should increment for already drained nodes")
}

// TestReconciler_CoveredAlreadyDrainedRecordsScope stores the scope of a partial event in the
// same update that marks it AlreadyDrained. The earlier event completed a full drain.
func TestReconciler_CoveredAlreadyDrainedRecordsScope(t *testing.T) {
	nodeName := "scope-record-node"
	updates, err := processCoveredPartialEvent(t, nodeName, 1, nil)
	require.NoError(t, err)

	require.Len(t, updates.writes, 1)
	assertScopeOnlyDecision(t, updates.writes[0], "GPU-0")
	require.Contains(t, updates.filters[0], "healtheventstatus.draindecision")
	assert.Nil(t, updates.filters[0]["healtheventstatus.draindecision"])

	partialSkipped := getCounterVecValue(t, metrics.EventsProcessed, metrics.DrainStatusSkipped, nodeName,
		string(evaluator.DrainScopePartial))
	require.GreaterOrEqual(t, partialSkipped, 1.0)
}

func TestReconciler_CoveredAlreadyDrained_MovesDrainStoppedToDrainSucceeded(t *testing.T) {
	const nodeName = "covered-drain-stopped-node"

	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "test-*", Mode: config.ModeImmediateEvict},
	}, false)
	prepareCoveredNode(t, setup, nodeName)

	node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	node.Labels[statemanager.NVSentinelStateLabelKey] = string(statemanager.DrainStoppedLabelValue)
	_, err = setup.client.CoreV1().Nodes().Update(setup.ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
	waitForCachedNodeLabel(t, setup.informersInstance, nodeName,
		statemanager.NVSentinelStateLabelKey, string(statemanager.DrainStoppedLabelValue))

	event := partialQuarantinedEvent(nodeName, model.AlreadyQuarantined)
	event["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = &protos.DrainDecision{
		Method: model.DrainMethodBuiltIn,
		Scope:  &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-0"},
	}
	require.NoError(t, setup.reconciler.ProcessEventGeneric(
		setup.ctx, event, setup.mockCollection, setup.healthEventStore, nodeName))
	require.Equal(t, statemanager.DrainSucceededLabelValue, nodeStateLabel(t, setup, nodeName))
}

// TestReconciler_CoveredAlreadyDrainedKeepsExistingRecord does not replace a decision that is
// already stored on the event.
func TestReconciler_CoveredAlreadyDrainedKeepsExistingRecord(t *testing.T) {
	updates, err := processCoveredPartialEvent(t, "scope-kept-node", 1, func(event map[string]any) {
		event["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = &protos.DrainDecision{
			Method: model.DrainMethodBuiltIn,
			Scope:  &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-0"},
		}
	})
	require.NoError(t, err)

	require.Len(t, updates.writes, 1)
	_, wroteDecision := updates.writes[0]["healtheventstatus.draindecision"]
	assert.False(t, wroteDecision, "an event that already has a record keeps it")
	assertEvictionStatus(t, updates.writes[0], model.AlreadyDrained)
}

// TestReconciler_CoveredAlreadyDrainedRequeuesWhenRecordExists loses the compare-and-set because
// another writer stored a decision first. The status stays unchanged and the pass is retried.
func TestReconciler_CoveredAlreadyDrainedRequeuesWhenRecordExists(t *testing.T) {
	updates, err := processCoveredPartialEvent(t, "scope-race-node", 0, nil)
	require.ErrorContains(t, err, "already recorded")

	require.Len(t, updates.filters, 1)
	require.Contains(t, updates.filters[0], "healtheventstatus.draindecision",
		"the update must match only while no decision is stored")
	assert.Nil(t, updates.filters[0]["healtheventstatus.draindecision"])
}

// TestReconciler_AlreadyQuarantinedProducerIDSkipsOwnAnnotationEntry covers an AlreadyQuarantined event whose producer
// set HealthEvent.Id to an id other than the record key. fault-quarantine lists the event in the quarantine annotation
// under its record key, so the check for an earlier completed drain skips that entry and looks up only the other
// events of the annotation.
func TestReconciler_AlreadyQuarantinedProducerIDSkipsOwnAnnotationEntry(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "test-*", Mode: config.ModeImmediateEvict},
	}, false)

	// The ids are not 24 hex characters, which the store query would turn into ObjectIDs.
	nodeName := "producer-id-quarantined-node"
	recordKey := nodeName + "-event"

	annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{
		{Id: recordKey, NodeName: nodeName, CheckName: "test-check"},
		{Id: "earlier-event", NodeName: nodeName, CheckName: "earlier-check"},
	})
	require.NoError(t, err)
	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName,
		map[string]string{statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue)},
		map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue})
	waitForNodeInInformer(t, setup.informersInstance, nodeName)

	// Neither drain has completed, so the check looks up every entry that it does not skip, in any order.
	inProgress := func(id string) datastore.HealthEventWithStatus {
		return datastore.HealthEventWithStatus{
			HealthEvent: &protos.HealthEvent{Id: id, NodeName: nodeName},
			HealthEventStatus: datastore.HealthEventStatus{
				NodeQuarantined:        ptr.To(datastore.Quarantined),
				UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusInProgress},
			},
		}
	}
	healthEventStore := &recordingHealthEventStore{byID: map[string]datastore.HealthEventWithStatus{
		recordKey:       inProgress(recordKey),
		"earlier-event": inProgress("earlier-event"),
	}}

	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.AlreadyQuarantined})
	event["healthevent"].(*protos.HealthEvent).Id = "producer-uuid"

	require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockCollection, healthEventStore,
		nodeName))

	assert.Contains(t, healthEventStore.queried, "earlier-event", "the check looks up the other events")
	assert.NotContains(t, healthEventStore.queried, recordKey, "the check skips the entry of the event itself")
}

// recordingHealthEventStore answers each lookup by _id from byID and keeps the ids it was asked for. The pass calls it
// synchronously, so a test reads queried after the pass.
type recordingHealthEventStore struct {
	datastore.HealthEventStore
	byID    map[string]datastore.HealthEventWithStatus
	queried []string
}

// FindHealthEventsByQuery keeps the queried _id and returns the stored event with that id, if any. An id of 24 hex
// characters is an ObjectID in the query, so it is kept as an empty id and not found.
func (s *recordingHealthEventStore) FindHealthEventsByQuery(_ context.Context,
	builder datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
	id, _ := builder.ToMongo()["_id"].(string)
	s.queried = append(s.queried, id)

	if event, ok := s.byID[id]; ok {
		return []datastore.HealthEventWithStatus{event}, nil
	}

	return nil, nil
}

// FindLatestHealthEventByQuery and FindHealthEventsByQueryBatched find no quarantine session, so the event
// selects its own drain method.
func (s *recordingHealthEventStore) FindLatestHealthEventByQuery(context.Context,
	datastore.QueryBuilder) (*datastore.HealthEventWithStatus, error) {
	return nil, nil
}

func (s *recordingHealthEventStore) FindHealthEventsByQueryBatched(context.Context, datastore.QueryBuilder, int,
	func([]datastore.HealthEventWithStatus) error) error {
	return nil
}

// TestReconciler_HealthyAndSkipRecordNoScope keeps a healthy event and a skipped event free of a
// drain decision. Neither one was covered by an earlier drain. DrainOverrides.Skip drains nothing, so it
// moves a quarantined node to drain-succeeded and keeps the draining label and queue state of another
// drain. A healthy event leaves the label as it is, and an event whose node is gone is still marked.
func TestReconciler_HealthyAndSkipRecordNoScope(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "test-*", Mode: config.ModeImmediateEvict},
	}, false)

	healthy := func(event *protos.HealthEvent) { event.IsHealthy = true }
	skip := func(event *protos.HealthEvent) { event.DrainOverrides = &protos.BehaviourOverrides{Skip: true} }

	tests := []struct {
		name   string
		mutate func(*protos.HealthEvent)
		// label is the state label of the node. No node exists when it is empty, as after the node was deleted.
		label statemanager.NVSentinelStateLabelValue
		// otherDrain marks the node draining in the queue, as the drain of another event does.
		otherDrain bool
		wantLabel  statemanager.NVSentinelStateLabelValue
	}{
		{name: "healthy", mutate: healthy},
		{name: "skip", mutate: skip},
		{
			name:      "healthy keeps quarantined",
			mutate:    healthy,
			label:     statemanager.QuarantinedLabelValue,
			wantLabel: statemanager.QuarantinedLabelValue,
		},
		{
			name:      "skip moves quarantined to drain-succeeded",
			mutate:    skip,
			label:     statemanager.QuarantinedLabelValue,
			wantLabel: statemanager.DrainSucceededLabelValue,
		},
		{
			name:      "skip moves drain-stopped to drain-succeeded",
			mutate:    skip,
			label:     statemanager.DrainStoppedLabelValue,
			wantLabel: statemanager.DrainSucceededLabelValue,
		},
		{
			name:       "skip keeps the draining label of another drain",
			mutate:     skip,
			label:      statemanager.DrainingLabelValue,
			otherDrain: true,
			wantLabel:  statemanager.DrainingLabelValue,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeName := testutils.GenerateTestNodeName("healthy-skip")
			if tt.label != "" {
				createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName,
					map[string]string{statemanager.NVSentinelStateLabelKey: string(tt.label)}, nil)
			}

			if tt.otherDrain {
				setup.reconciler.GetQueueManager().MarkNodeDraining(nodeName)
			}

			updates := recordStatusUpdates(setup.mockCollection, 1)
			event := createHealthEvent(healthEventOptions{
				nodeName:        nodeName,
				nodeQuarantined: model.Quarantined,
			})
			tt.mutate(event["healthevent"].(*protos.HealthEvent))

			require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockCollection,
				setup.healthEventStore, nodeName))

			require.Len(t, updates.writes, 1)
			_, wroteDecision := updates.writes[0]["healtheventstatus.draindecision"]
			assert.False(t, wroteDecision)
			assertEvictionStatus(t, updates.writes[0], model.AlreadyDrained)

			if tt.label != "" {
				// The pass writes the label before it stores the status, and no queue worker runs here.
				require.Equal(t, tt.wantLabel, nodeStateLabel(t, setup, nodeName))
			}

			if tt.otherDrain {
				requireNextEventPriority(t, setup, nodeName, "low", "node_already_draining")
			}
		})
	}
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

func getGaugeValue(t *testing.T, gauge prometheus.Gauge) float64 {
	t.Helper()
	metric := &dto.Metric{}
	err := gauge.Write(metric)
	require.NoError(t, err)
	return metric.Gauge.GetValue()
}

// gaugeVecHasSeries reports whether the vector currently has a series for these label values.
// GetMetricWithLabelValues cannot answer this: it creates the series as a side effect, so a
// removed series would look present at zero.
func gaugeVecHasSeries(gaugeVec *prometheus.GaugeVec, labelValues ...string) bool {
	ch := make(chan prometheus.Metric)

	go func() {
		gaugeVec.Collect(ch)
		close(ch)
	}()

	found := false

	// Drains the channel even after a match: returning early would leave Collect blocked on an
	// unbuffered send, leaking the goroutine for the rest of the test binary.
	for m := range ch {
		dtoMetric := &dto.Metric{}
		if err := m.Write(dtoMetric); err != nil {
			continue
		}

		values := make([]string, 0, len(dtoMetric.Label))
		for _, label := range dtoMetric.Label {
			values = append(values, label.GetValue())
		}

		if slices.Equal(values, labelValues) {
			found = true
		}
	}

	return found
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

func getHistogramCount(t *testing.T, histogram prometheus.Histogram) uint64 {
	t.Helper()
	metric := &dto.Metric{}
	err := histogram.Write(metric)
	require.NoError(t, err)
	return metric.Histogram.GetSampleCount()
}

// TestReconciler_CancelledEventWithOngoingDrain validates that Cancelled events stop ongoing drain operations
func TestReconciler_CancelledEventWithOngoingDrain(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "timeout-*", Mode: config.ModeDeleteAfterTimeout},
	})

	nodeName := testutils.GenerateTestNodeName("cancel-during-drain-node")
	createNode(setup.ctx, t, setup.client, nodeName)

	createNamespace(setup.ctx, t, setup.client, "timeout-test")

	createPod(setup.ctx, t, setup.client, "timeout-test", "stuck-pod", nodeName, v1.PodRunning, nil, nil, nil)

	beforeCancelled := getCounterVecValue(t, metrics.CancelledEvent, nodeName, "test-check")

	t.Log("Enqueue Quarantined event - should start deleteAfterTimeout drain")
	event := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.Quarantined,
	})
	document := event
	eventID := fmt.Sprintf("%v", document["_id"])

	healthEventStore := newMockHealthEventStore(nil, nil)
	setup.mockCollection.StoreDocument(eventID, event)
	err := setup.queueMgr.EnqueueEventGeneric(setup.ctx, nodeName, event, setup.mockCollection, healthEventStore, event["_id"])
	require.NoError(t, err)

	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainingLabelValue)

	t.Log("Simulate Cancelled event from change stream - should stop draining immediately")
	setup.reconciler.HandleCancellation(setup.ctx, eventID, nodeName, model.Cancelled)

	require.Eventually(t, func() bool {
		node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
		return !exists
	}, 15*time.Second, 500*time.Millisecond, "draining label should be removed quickly after cancellation")

	afterCancelled := getCounterVecValue(t, metrics.CancelledEvent, nodeName, "test-check")
	assert.GreaterOrEqual(t, afterCancelled, beforeCancelled+1, "CancelledEvent metric should increment")

	pod, err := setup.client.CoreV1().Pods("timeout-test").Get(setup.ctx, "stuck-pod", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, pod.DeletionTimestamp, "pod should not be deleted after cancellation")
}

// On cold start the original node can already be gone. The informer only sees its
// replacement and the datastore still reports the original event as Quarantined.
func TestReconciler_QuarantinedEventAfterReplacement_LeavesPodsAndNodeAlone(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}}, false)
	const nodeName = "replacement"
	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{v1.LabelHostname: nodeName}, nil)
	createNamespace(setup.ctx, t, setup.client, "workloads")
	createPod(setup.ctx, t, setup.client, "workloads", "replacement-pod", nodeName, v1.PodRunning, nil, nil, nil)
	waitForNodeInInformer(t, setup.informersInstance, nodeName)
	require.Eventually(t, func() bool {
		pods, err := setup.informersInstance.FindEvictablePodsInNamespaceAndNode(setup.ctx, "workloads", nodeName, nil)
		return err == nil && len(pods) == 1
	}, 10*time.Second, 50*time.Millisecond)

	updates := recordStatusUpdates(setup.mockCollection, 1)
	err := processHealthEvent(setup.ctx, t, setup.reconciler, setup.mockCollection, setup.healthEventStore,
		healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
	require.NoError(t, err)
	require.Len(t, updates.writes, 1)
	assertEvictionStatus(t, updates.writes[0], model.Cancelled)
	requireNoNodeStateLabel(t, setup, nodeName)
	pod, err := setup.client.CoreV1().Pods("workloads").Get(setup.ctx, "replacement-pod", metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, pod.DeletionTimestamp)
}

// TestReconciler_StoredCancelledEventAfterRestart_DoesNotDrain covers a restart of node-drainer
// after fault-quarantine marked a session Cancelled and before the drain wrote its terminal
// status. The startup scan queues the event with its stored Cancelled status, and the new
// reconciler holds no cancellation in memory. The event must end Cancelled without a drain.
func TestReconciler_StoredCancelledEventAfterRestart_DoesNotDrain(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "immediate-*", Mode: config.ModeImmediateEvict},
	}, false)

	nodeName := testutils.GenerateTestNodeName("cancelled-after-restart")
	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName,
		map[string]string{statemanager.NVSentinelStateLabelKey: string(statemanager.DrainingLabelValue)}, nil)
	createNamespace(setup.ctx, t, setup.client, "immediate-test")
	createPod(setup.ctx, t, setup.client, "immediate-test", "user-pod", nodeName, v1.PodRunning, nil, nil, nil)

	var (
		mu             sync.Mutex
		evictionStatus string
	)

	setup.mockCollection.UpdateDocumentFunc = func(_ context.Context, _ any, update any) (*sdkclient.UpdateResult, error) {
		if updateMap, ok := update.(map[string]any); ok {
			if setMap, ok := updateMap["$set"].(map[string]any); ok {
				if statusMap, ok := setMap["healtheventstatus.userpodsevictionstatus"].(map[string]any); ok {
					mu.Lock()
					evictionStatus = fmt.Sprintf("%v", statusMap["status"])
					mu.Unlock()
				}
			}
		}

		return &sdkclient.UpdateResult{MatchedCount: 1, ModifiedCount: 1}, nil
	}

	beforeCancelled := getCounterVecValue(t, metrics.CancelledEvent, nodeName, "test-check")

	err := processHealthEvent(setup.ctx, t, setup.reconciler, setup.mockCollection, setup.healthEventStore,
		healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Cancelled})
	require.NoError(t, err)

	mu.Lock()
	assert.Equal(t, string(model.Cancelled), evictionStatus, "the drain must end with the Cancelled status")
	mu.Unlock()

	assert.Equal(t, beforeCancelled+1, getCounterVecValue(t, metrics.CancelledEvent, nodeName, "test-check"),
		"CancelledEvent metric should increment")

	require.Eventually(t, func() bool {
		node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}

		_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]

		return !exists
	}, 15*time.Second, 500*time.Millisecond, "the draining label should be removed")

	require.Never(t, func() bool {
		pod, err := setup.client.CoreV1().Pods("immediate-test").Get(setup.ctx, "user-pod", metav1.GetOptions{})
		return err != nil || pod.DeletionTimestamp != nil
	}, 3*time.Second, 200*time.Millisecond, "the pod of a cancelled session must not be evicted")
}

// TestReconciler_CancelledEventKeepsDrainingLabelOfNewerDrain checks that a cancelled event
// leaves the draining label and state to a newer event that is still draining the node.
func TestReconciler_CancelledEventKeepsDrainingLabelOfNewerDrain(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "timeout-*", Mode: config.ModeDeleteAfterTimeout},
	}, false)

	nodeName := testutils.GenerateTestNodeName("cancelled-older-event")
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "timeout-test")
	createPod(setup.ctx, t, setup.client, "timeout-test", "user-pod", nodeName, v1.PodRunning, nil, nil, nil)

	now := time.Now()

	// The newer event starts a drain that waits for the timeout, so it stays in progress.
	_ = processHealthEvent(setup.ctx, t, setup.reconciler, setup.mockCollection, setup.healthEventStore,
		healthEventOptions{
			nodeName: nodeName, eventID: nodeName + "-newer", nodeQuarantined: model.Quarantined, createdAt: now,
		})
	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainingLabelValue)

	beforeCancelled := getCounterVecValue(t, metrics.CancelledEvent, nodeName, "test-check")

	err := processHealthEvent(setup.ctx, t, setup.reconciler, setup.mockCollection, setup.healthEventStore,
		healthEventOptions{
			nodeName: nodeName, eventID: nodeName + "-older", nodeQuarantined: model.Cancelled,
			createdAt: now.Add(-time.Minute),
		})
	require.NoError(t, err)

	assert.Equal(t, beforeCancelled+1, getCounterVecValue(t, metrics.CancelledEvent, nodeName, "test-check"),
		"the older event is cancelled")

	require.Never(t, func() bool {
		node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
		return err != nil ||
			node.Labels[statemanager.NVSentinelStateLabelKey] != string(statemanager.DrainingLabelValue)
	}, 2*time.Second, 200*time.Millisecond, "the newer drain keeps the draining label")
}

// TestReconciler_UnQuarantinedEventCancelsOngoingDrain validates that UnQuarantined events cancel all in-progress drains for a node
func TestReconciler_UnQuarantinedEventCancelsOngoingDrain(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "timeout-*", Mode: config.ModeDeleteAfterTimeout},
	})

	nodeName := testutils.GenerateTestNodeName("unquarantine-cancel-node")
	createNode(setup.ctx, t, setup.client, nodeName)

	createNamespace(setup.ctx, t, setup.client, "timeout-test")

	createPod(setup.ctx, t, setup.client, "timeout-test", "stuck-pod", nodeName, v1.PodRunning, nil, nil, nil)

	t.Log("Enqueue Quarantined event - should start deleteAfterTimeout drain")
	quarantinedEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.Quarantined,
	})

	if id, ok := quarantinedEvent["_id"]; ok {
		setup.mockCollection.StoreDocument(fmt.Sprintf("%v", id), quarantinedEvent)
	}
	err := setup.queueMgr.EnqueueEventGeneric(setup.ctx, nodeName, quarantinedEvent, setup.mockCollection,
		setup.healthEventStore, quarantinedEvent["_id"])
	require.NoError(t, err)

	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainingLabelValue)

	t.Log("Simulate UnQuarantined event from change stream - should cancel in-progress drains")
	setup.reconciler.HandleCancellation(setup.ctx, "", nodeName, model.UnQuarantined)

	t.Log("Enqueue UnQuarantined event - should process and clean up")
	unquarantinedEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.UnQuarantined,
	})
	if id, ok := unquarantinedEvent["_id"]; ok {
		setup.mockCollection.StoreDocument(fmt.Sprintf("%v", id), unquarantinedEvent)
	}
	err = setup.queueMgr.EnqueueEventGeneric(setup.ctx, nodeName, unquarantinedEvent, setup.mockCollection,
		setup.healthEventStore, unquarantinedEvent["_id"])
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
		return !exists
	}, 15*time.Second, 500*time.Millisecond, "draining label should be removed after UnQuarantined event")

	pod, err := setup.client.CoreV1().Pods("timeout-test").Get(setup.ctx, "stuck-pod", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, pod.DeletionTimestamp, "pod should not be deleted after cancellation")
}

// TestReconciler_MultipleEventsOnNodeCancelledByUnQuarantine validates that UnQuarantined cancels all in-progress events
func TestReconciler_MultipleEventsOnNodeCancelledByUnQuarantine(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "timeout-*", Mode: config.ModeDeleteAfterTimeout},
	})

	nodeName := testutils.GenerateTestNodeName("multi-event-cancel-node")
	createNode(setup.ctx, t, setup.client, nodeName)

	createNamespace(setup.ctx, t, setup.client, "timeout-test")

	createPod(setup.ctx, t, setup.client, "timeout-test", "pod-1", nodeName, v1.PodRunning, nil, nil, nil)
	createPod(setup.ctx, t, setup.client, "timeout-test", "pod-2", nodeName, v1.PodRunning, nil, nil, nil)

	t.Log("Enqueue two Quarantined events for the same node")
	event1 := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.Quarantined,
	})
	event1["_id"] = nodeName + "-event-1"

	event2 := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.Quarantined,
	})
	event2["_id"] = nodeName + "-event-2"

	setup.mockCollection.StoreDocument(fmt.Sprintf("%v", event1["_id"]), event1)
	err := setup.queueMgr.EnqueueEventGeneric(setup.ctx, nodeName, event1, setup.mockCollection, setup.healthEventStore, event1["_id"])
	require.NoError(t, err)

	setup.mockCollection.StoreDocument(fmt.Sprintf("%v", event2["_id"]), event2)
	err = setup.queueMgr.EnqueueEventGeneric(setup.ctx, nodeName, event2, setup.mockCollection, setup.healthEventStore, event2["_id"])
	require.NoError(t, err)

	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainingLabelValue)

	t.Log("Send UnQuarantined event - should cancel both in-progress events")
	setup.reconciler.HandleCancellation(setup.ctx, "", nodeName, model.UnQuarantined)

	unquarantinedEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.UnQuarantined,
	})
	if id, ok := unquarantinedEvent["_id"]; ok {
		setup.mockCollection.StoreDocument(fmt.Sprintf("%v", id), unquarantinedEvent)
	}
	err = setup.queueMgr.EnqueueEventGeneric(setup.ctx, nodeName, unquarantinedEvent, setup.mockCollection,
		setup.healthEventStore, unquarantinedEvent["_id"])
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
		return !exists
	}, 15*time.Second, 500*time.Millisecond, "draining label should be removed after UnQuarantined")

	pod1, err := setup.client.CoreV1().Pods("timeout-test").Get(setup.ctx, "pod-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, pod1.DeletionTimestamp, "pod-1 should not be deleted")

	pod2, err := setup.client.CoreV1().Pods("timeout-test").Get(setup.ctx, "pod-2", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, pod2.DeletionTimestamp, "pod-2 should not be deleted")
}

func TestReconciler_UnQuarantineCancellationDoesNotCancelFreshSession(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "allowcompletion-*", Mode: config.ModeAllowCompletion},
	}, false)

	nodeName := testutils.GenerateTestNodeName("fresh-session-after-unquarantine")
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "allowcompletion-test")
	createPod(setup.ctx, t, setup.client, "allowcompletion-test", "held-pod", nodeName, v1.PodRunning, nil, nil, nil)

	baseTime := time.Now().UTC()
	oldEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		eventID:         "old-event",
		nodeQuarantined: model.Quarantined,
		createdAt:       baseTime,
	})
	freshEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		eventID:         "fresh-event",
		nodeQuarantined: model.Quarantined,
		createdAt:       baseTime.Add(2 * time.Second),
	})

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, oldEvent, setup.mockCollection,
		setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for pods to complete")

	setup.reconciler.HandleCancellation(setup.ctx, "unquarantined-event", nodeName,
		model.UnQuarantined, baseTime.Add(time.Second))

	cancelledUpdates := make(map[string]bool)
	setup.mockCollection.UpdateDocumentFunc = func(_ context.Context, filter any,
		update any) (*sdkclient.UpdateResult, error) {
		filterMap, ok := filter.(map[string]any)
		require.True(t, ok)

		documentID := fmt.Sprintf("%v", filterMap["_id"])
		if updateMap, ok := update.(map[string]any); ok {
			if setMap, ok := updateMap["$set"].(map[string]any); ok {
				if statusMap, ok := setMap["healtheventstatus.userpodsevictionstatus"].(map[string]any); ok {
					cancelledUpdates[documentID] = statusMap["status"] == string(model.Cancelled)
				}
			}
		}

		return &sdkclient.UpdateResult{MatchedCount: 1, ModifiedCount: 1}, nil
	}

	err = setup.reconciler.ProcessEventGeneric(setup.ctx, freshEvent, setup.mockCollection,
		setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for pods to complete")
	assert.False(t, cancelledUpdates["fresh-event"], "fresh event after UnQuarantined cutoff must not be cancelled")

	err = setup.reconciler.ProcessEventGeneric(setup.ctx, oldEvent, setup.mockCollection,
		setup.healthEventStore, nodeName)
	require.NoError(t, err)
	assert.True(t, cancelledUpdates["old-event"], "old event before UnQuarantined cutoff should still be cancelled")
}

func TestReconciler_UnQuarantineCutoffStillCancelsUntrackedOldEventsAfterFreshSession(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "allowcompletion-*", Mode: config.ModeAllowCompletion},
	}, false)

	nodeName := testutils.GenerateTestNodeName("fresh-session-before-untracked-old")
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "allowcompletion-test")
	createPod(setup.ctx, t, setup.client, "allowcompletion-test", "held-pod", nodeName, v1.PodRunning, nil, nil, nil)

	baseTime := time.Now().UTC()
	staleQueuedEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		eventID:         "stale-queued-event",
		nodeQuarantined: model.Quarantined,
		createdAt:       baseTime,
	})
	freshEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		eventID:         "fresh-event",
		nodeQuarantined: model.Quarantined,
		createdAt:       baseTime.Add(2 * time.Second),
	})

	setup.reconciler.HandleCancellation(setup.ctx, "unquarantined-event", nodeName,
		model.UnQuarantined, baseTime.Add(time.Second))

	cancelledUpdates := make(map[string]bool)
	setup.mockCollection.UpdateDocumentFunc = func(_ context.Context, filter any,
		update any) (*sdkclient.UpdateResult, error) {
		filterMap, ok := filter.(map[string]any)
		require.True(t, ok)

		documentID := fmt.Sprintf("%v", filterMap["_id"])
		if updateMap, ok := update.(map[string]any); ok {
			if setMap, ok := updateMap["$set"].(map[string]any); ok {
				if statusMap, ok := setMap["healtheventstatus.userpodsevictionstatus"].(map[string]any); ok {
					cancelledUpdates[documentID] = statusMap["status"] == string(model.Cancelled)
				}
			}
		}

		return &sdkclient.UpdateResult{MatchedCount: 1, ModifiedCount: 1}, nil
	}

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, freshEvent, setup.mockCollection,
		setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for pods to complete")
	assert.False(t, cancelledUpdates["fresh-event"], "fresh event after UnQuarantined cutoff must not be cancelled")

	err = setup.reconciler.ProcessEventGeneric(setup.ctx, staleQueuedEvent, setup.mockCollection,
		setup.healthEventStore, nodeName)
	require.NoError(t, err)
	assert.True(t, cancelledUpdates["stale-queued-event"],
		"pre-cutoff event that was not tracked before the fresh session should still be cancelled")
}

func TestReconciler_UnQuarantineCutoffDoesNotCancelFreshTimeoutEviction(t *testing.T) {
	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "timeout-*", Mode: config.ModeDeleteAfterTimeout},
	}, false)

	nodeName := testutils.GenerateTestNodeName("fresh-timeout-after-unquarantine")
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "timeout-test")
	createPod(setup.ctx, t, setup.client, "timeout-test", "held-pod", nodeName, v1.PodRunning, nil, nil, nil)

	baseTime := time.Now().UTC()
	freshEvent := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		eventID:         "fresh-timeout-event",
		nodeQuarantined: model.Quarantined,
		createdAt:       baseTime.Add(2 * time.Second),
	})

	setup.reconciler.HandleCancellation(setup.ctx, "unquarantined-event", nodeName,
		model.UnQuarantined, baseTime.Add(time.Second))

	cancelledUpdates := make(map[string]bool)
	setup.mockCollection.UpdateDocumentFunc = func(_ context.Context, filter any,
		update any) (*sdkclient.UpdateResult, error) {
		filterMap, ok := filter.(map[string]any)
		require.True(t, ok)

		documentID := fmt.Sprintf("%v", filterMap["_id"])
		if updateMap, ok := update.(map[string]any); ok {
			if setMap, ok := updateMap["$set"].(map[string]any); ok {
				if statusMap, ok := setMap["healtheventstatus.userpodsevictionstatus"].(map[string]any); ok {
					cancelledUpdates[documentID] = statusMap["status"] == string(model.Cancelled)
				}
			}
		}

		return &sdkclient.UpdateResult{MatchedCount: 1, ModifiedCount: 1}, nil
	}

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, freshEvent, setup.mockCollection,
		setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for 1 pods to complete or timeout")
	assert.False(t, cancelledUpdates["fresh-timeout-event"],
		"fresh timeout eviction after UnQuarantined cutoff must not be cancelled")
}

func TestReconciler_HandleCancellation_UnknownStatus_LogsWarning(t *testing.T) {
	setup := setupDirectTest(t, nil, false)

	require.NotPanics(t, func() {
		setup.reconciler.HandleCancellation(setup.ctx, "evt-1", "node-1", model.Status("SomeUnknownStatus"))
	})
}

// TestReconciler_CustomDrainHappyPath creates the DrainRequest CR of an event, waits while it runs, and marks the
// event AlreadyDrained once it completes. The node state label then moves from draining, or from quarantined when
// the draining write did not land, to drain-succeeded, and the node leaves the draining state. A label that another
// module moved on or removed during the drain stays as it is. A later event that waits on the CR does not hold the
// label back, and a label write that lands with an unexpected transition does not fail the event.
func TestReconciler_CustomDrainHappyPath(t *testing.T) {
	setup := setupCustomDrainTest(t, testCustomDrainConfig(""))
	createNamespace(setup.ctx, t, setup.client, "default")
	createNamespace(setup.ctx, t, setup.client, "app-ns")

	tests := []struct {
		name string
		// labelAtCompletion is the state label when the CR completes. Creating the CR wrote draining; the test
		// writes any other value, as another module would. An empty value removes the label.
		labelAtCompletion statemanager.NVSentinelStateLabelValue
		// laterEventWaits processes a later event of the node before the CR completes. It waits on the CR and stays
		// tracked as in progress while the completion of the CR is processed.
		laterEventWaits bool
		// transitionError makes the conditional label write report an unexpected transition after it lands, as a
		// state manager that validates the transition after the write does.
		transitionError bool
		// wantLabel is the state label after the completion. An empty value means no label.
		wantLabel statemanager.NVSentinelStateLabelValue
	}{
		{
			name:              "moves draining to drain-succeeded",
			labelAtCompletion: statemanager.DrainingLabelValue,
			wantLabel:         statemanager.DrainSucceededLabelValue,
		},
		{
			name:              "moves draining while a later event waits on the CR",
			labelAtCompletion: statemanager.DrainingLabelValue,
			laterEventWaits:   true,
			wantLabel:         statemanager.DrainSucceededLabelValue,
		},
		{
			name:              "goes on when the written label reports an unexpected transition",
			labelAtCompletion: statemanager.DrainingLabelValue,
			transitionError:   true,
			wantLabel:         statemanager.DrainSucceededLabelValue,
		},
		{
			name:              "moves quarantined to drain-succeeded",
			labelAtCompletion: statemanager.QuarantinedLabelValue,
			wantLabel:         statemanager.DrainSucceededLabelValue,
		},
		{
			name:              "moves drain-stopped to drain-succeeded",
			labelAtCompletion: statemanager.DrainStoppedLabelValue,
			wantLabel:         statemanager.DrainSucceededLabelValue,
		},
		{
			name:              "keeps remediating",
			labelAtCompletion: statemanager.RemediatingLabelValue,
			wantLabel:         statemanager.RemediatingLabelValue,
		},
		{
			name:              "leaves a removed label absent",
			labelAtCompletion: "",
			wantLabel:         "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeName := testutils.GenerateTestNodeName("custom-drain")
			createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{
				statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
			}, quarantineAnnotations(t, nodeName))
			createPod(setup.ctx, t, setup.client, "default", nodeName+"-pod", nodeName, v1.PodRunning, nil, nil, nil)
			createPod(setup.ctx, t, setup.client, "app-ns", nodeName+"-app-pod", nodeName, v1.PodRunning, nil, nil, nil)

			event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
			setup.mockDB.storeEvent(nodeName, event)

			err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockDB, setup.healthEventStore, nodeName)
			require.ErrorIs(t, err, queue.ErrDrainInProgress)
			require.ErrorContains(t, err, "waiting for custom drain CR to complete",
				"the first pass creates the CR and requeues")
			requireCustomDrainCR(t, setup, nodeName)

			crName := customdrain.GenerateCRName(nodeName, nodeName+"-event")
			cr, err := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").Get(setup.ctx, crName,
				metav1.GetOptions{})
			require.NoError(t, err)
			spec, found, err := unstructured.NestedMap(cr.Object, "spec")
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, nodeName, spec["nodeName"])
			require.Equal(t, statemanager.DrainingLabelValue, nodeStateLabel(t, setup, nodeName),
				"creating the CR marks the node draining")

			err = setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockDB, setup.healthEventStore, nodeName)
			require.ErrorIs(t, err, queue.ErrDrainInProgress)
			require.ErrorContains(t, err, "waiting for retry delay", "the event waits while the CR runs")

			if tt.laterEventWaits {
				waiting := createHealthEvent(healthEventOptions{
					nodeName: nodeName, eventID: nodeName + "-waiting", nodeQuarantined: model.Quarantined,
					createdAt: time.Now().Add(time.Minute),
				})
				setup.mockDB.storeEvent(nodeName, waiting)
				err = setup.reconciler.ProcessEventGeneric(setup.ctx, waiting, setup.mockDB, setup.healthEventStore,
					nodeName)
				require.ErrorContains(t, err, "waiting for retry delay", "the later event waits on the CR of the node")
			}

			if tt.labelAtCompletion != statemanager.DrainingLabelValue {
				setNodeStateLabel(t, setup, nodeName, tt.labelAtCompletion)
			}

			if tt.transitionError {
				stateManager := setup.reconciler.Config.StateManager
				setup.reconciler.Config.StateManager = transitionErrorStateManager{StateManager: stateManager}
				t.Cleanup(func() { setup.reconciler.Config.StateManager = stateManager })
			}

			completeCustomDrainCR(t, setup, nodeName)

			require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockDB,
				setup.healthEventStore, nodeName))

			// The pass writes the label before it stores the status, and no queue worker runs here.
			if tt.wantLabel == "" {
				requireNoNodeStateLabel(t, setup, nodeName)
			} else {
				require.Equal(t, tt.wantLabel, nodeStateLabel(t, setup, nodeName))
			}
			// Creating the CR put the node in the draining state. The completed drain ends it, whether or not the
			// label moved, so the next event of the node is not held in the low lane.
			requireNextEventPriority(t, setup, nodeName, "high", "node_not_yet_draining")

			require.Eventually(t, func() bool {
				_, err := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").Get(setup.ctx, crName,
					metav1.GetOptions{})
				return errors.IsNotFound(err)
			}, 10*time.Second, 500*time.Millisecond, "CR should be deleted after drain completes")
		})
	}
}

// runningDrainTest is a custom drain whose DrainRequest was created and is not complete.
type runningDrainTest struct {
	setup       *testSetup
	customDrain config.CustomDrainConfig
	nodeName    string
	event       map[string]any
	gvr         schema.GroupVersionResource
	crName      string
}

// crExists reports whether the event's DrainRequest is still on the API server.
func (d *runningDrainTest) crExists() bool {
	_, err := d.setup.dynamicClient.Resource(d.gvr).Namespace("default").Get(d.setup.ctx, d.crName, metav1.GetOptions{})
	return err == nil
}

// newRunningDrainTest creates a node with a running pod, and makes its event create a DrainRequest.
func newRunningDrainTest(t *testing.T, nodeName string, status model.Status) *runningDrainTest {
	t.Helper()

	customDrainCfg := config.CustomDrainConfig{
		Enabled:               true,
		TemplateMountPath:     "../customdrain/testdata",
		TemplateFileName:      "drain-template.yaml",
		Namespace:             "default",
		ApiGroup:              "drain.example.com",
		Version:               "v1alpha1",
		Kind:                  "DrainRequest",
		StatusConditionType:   "Complete",
		StatusConditionStatus: "True",
	}

	setup := setupCustomDrainTest(t, customDrainCfg)
	createNode(setup.ctx, t, setup.client, nodeName)
	waitForNodeInInformer(t, setup.informersInstance, nodeName)
	createNamespace(setup.ctx, t, setup.client, "default")
	createPod(setup.ctx, t, setup.client, "default", "pod-1", nodeName, v1.PodRunning, nil, nil, nil)

	d := &runningDrainTest{
		setup:       setup,
		customDrain: customDrainCfg,
		nodeName:    nodeName,
		event:       createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: status}),
		gvr:         schema.GroupVersionResource{Group: "drain.example.com", Version: "v1alpha1", Resource: "drainrequests"},
		crName:      customdrain.GenerateCRName(nodeName, nodeName+"-event"),
	}
	setup.mockDB.storeEvent(nodeName, d.event)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, d.event, setup.mockDB, setup.healthEventStore, nodeName)
	require.ErrorContains(t, err, "waiting for custom drain CR to complete")
	require.Eventually(t, d.crExists, 10*time.Second, 500*time.Millisecond, "DrainRequest CR should be created")

	return d
}

// deleteNode deletes the node. The node is then missing from the cache, and the API server reports it deleted.
func (d *runningDrainTest) deleteNode(t *testing.T) {
	t.Helper()

	setup, nodeName := d.setup, d.nodeName

	// The API server has the node, whatever the cache shows.
	deleted, err := setup.informersInstance.NodeDeleted(setup.ctx, nodeName)
	require.NoError(t, err)
	require.False(t, deleted)

	require.NoError(t, setup.client.CoreV1().Nodes().Delete(setup.ctx, nodeName, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		_, err := setup.informersInstance.GetNode(nodeName)
		return errors.IsNotFound(err)
	}, 10*time.Second, 100*time.Millisecond, "a node missing from the cache should be a NotFound")

	deleted, err = setup.informersInstance.NodeDeleted(setup.ctx, nodeName)
	require.NoError(t, err)
	require.True(t, deleted, "the API server reports the node deleted")
}

// A node deleted while its custom drain runs cannot complete the DrainRequest: no plugin can
// drain a missing node. The event is cancelled and its DrainRequest deleted with it. A new node
// that took the name before node-drainer saw the deletion ends the event in the same way, whether
// the event started the quarantine or joined it, and a plugin does not drain the new node for it.
func TestReconciler_CustomDrainDeletedNode_CancelsEventAndDeletesItsCR(t *testing.T) {
	for _, tt := range []struct {
		name     string
		status   model.Status
		replaced bool
	}{
		{name: "deleted", status: model.Quarantined},
		{name: "replaced by a node of the same name", status: model.Quarantined, replaced: true},
		{name: "AlreadyQuarantined event, replaced by a node of the same name", status: model.AlreadyQuarantined,
			replaced: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := newRunningDrainTest(t, "custom-drain-deleted-node", tt.status)
			d.deleteNode(t)

			if tt.replaced {
				createNodeWithLabelsAndAnnotations(d.setup.ctx, t, d.setup.client, d.nodeName, nil, nil)
				waitForNodeInInformer(t, d.setup.informersInstance, d.nodeName)
			}

			err := d.setup.reconciler.ProcessEventGeneric(d.setup.ctx, d.event, d.setup.mockDB, d.setup.healthEventStore, d.nodeName)
			require.NoError(t, err, "the event of a deleted node ends instead of waiting for its CR")
			require.Eventually(t, func() bool { return !d.crExists() }, 10*time.Second, 500*time.Millisecond,
				"the DrainRequest CR of the cancelled event should be deleted")

			if tt.replaced {
				requireNoNodeStateLabel(t, d.setup, d.nodeName)
			}
		})
	}
}

// deleteFailingDynamicClient fails every Delete while fail is set, as a transient API server error
// would, and passes the rest through. It records whether the last Delete had a deadline.
type deleteFailingDynamicClient struct {
	dynamic.Interface
	fail        *atomic.Bool
	sawDeadline *atomic.Bool
}

func (c deleteFailingDynamicClient) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return deleteFailingResource{c.Interface.Resource(gvr), c}
}

type deleteFailingResource struct {
	dynamic.NamespaceableResourceInterface
	client deleteFailingDynamicClient
}

func (r deleteFailingResource) Namespace(namespace string) dynamic.ResourceInterface {
	return deleteFailingNamespacedResource{r.NamespaceableResourceInterface.Namespace(namespace), r.client}
}

type deleteFailingNamespacedResource struct {
	dynamic.ResourceInterface
	client deleteFailingDynamicClient
}

func (r deleteFailingNamespacedResource) Delete(ctx context.Context, name string, options metav1.DeleteOptions,
	subresources ...string) error {
	_, hasDeadline := ctx.Deadline()
	r.client.sawDeadline.Store(hasDeadline)

	if r.client.fail.Load() {
		return fmt.Errorf("injected DrainRequest delete failure")
	}

	return r.ResourceInterface.Delete(ctx, name, options, subresources...)
}

// newCustomDrainReconciler builds a second reconciler on the cluster of setup, with its own dynamic
// client, and returns its REST mapper too. The mapper reads discoveryClient, or the API server's
// discovery when it is nil.
func newCustomDrainReconciler(t *testing.T, setup *testSetup, customDrainConfig config.CustomDrainConfig,
	dynamicClient dynamic.Interface, discoveryClient discovery.DiscoveryInterface,
) (*reconciler.Reconciler, *restmapper.DeferredDiscoveryRESTMapper) {
	t.Helper()

	if discoveryClient == nil {
		var err error

		discoveryClient, err = discovery.NewDiscoveryClientForConfig(setup.restConfig)
		require.NoError(t, err)
	}

	restMapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(discoveryClient))
	r, err := reconciler.NewReconciler(config.ReconcilerConfig{
		TomlConfig: config.TomlConfig{
			EvictionTimeoutInSeconds:      config.Duration{Duration: 30 * time.Second},
			SystemNamespaces:              "kube-*",
			DeleteAfterTimeoutMinutes:     5,
			NotReadyTimeoutMinutes:        2,
			CustomDrain:                   customDrainConfig,
			PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
		},
		DatabaseConfig: &mockDatabaseConfig{
			connectionURI: "mongodb://localhost:27017", databaseName: "test_db", collectionName: "test_collection",
		},
		TokenConfig:  sdkclient.TokenConfig{ClientName: "test-client", TokenDatabase: "test_db", TokenCollection: "tokens"},
		StateManager: statemanager.NewStateManager(setup.client),
	}, false, setup.client, setup.informersInstance, setup.mockDB, nil, dynamicClient, restMapper)
	require.NoError(t, err)

	return r, restMapper
}

// A DrainRequest that cannot be deleted keeps a cancelled event retryable: the event is not marked
// Cancelled until its DrainRequest is gone, so the plugin does not go on with a drain that node-drainer
// ended. For a deleted node, a node of the same name that registers before the retry does not take the
// event back to a drain. A cancellation that ends late removes the state label that node-drainer left, and keeps the
// state label of the next quarantine, also when node-drainer wrote it.
func TestReconciler_CustomDrain_FailedCleanupIsRetried(t *testing.T) {
	unquarantine := func(_ *testing.T, d *runningDrainTest, r *reconciler.Reconciler) {
		r.HandleCancellation(d.setup.ctx, "", d.nodeName, model.UnQuarantined)
	}
	// release ends the quarantine as fault-quarantine does. The state label stays, as when node-drainer writes its
	// label after fault-quarantine removed it.
	release := func(t *testing.T, d *runningDrainTest, r *reconciler.Reconciler) {
		setNodeQuarantine(t, d.setup, d.nodeName, nil, nodeStateLabel(t, d.setup, d.nodeName))
		unquarantine(t, d, r)
	}
	// quarantineAgain starts the next quarantine of the node, whose annotation lists another event.
	quarantineAgain := func(label statemanager.NVSentinelStateLabelValue,
	) func(*testing.T, *runningDrainTest, *reconciler.Reconciler) {
		return func(t *testing.T, d *runningDrainTest, _ *reconciler.Reconciler) {
			next, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{
				{Id: d.nodeName + "-next-event", NodeName: d.nodeName},
			})
			require.NoError(t, err)

			setNodeQuarantine(t, d.setup, d.nodeName, map[string]string{common.QuarantineHealthEventAnnotationKey: next},
				label)
		}
	}
	deleteNode := func(t *testing.T, d *runningDrainTest, _ *reconciler.Reconciler) { d.deleteNode(t) }

	for _, tt := range []struct {
		name string
		// end cancels the event, and between runs after the first failed deletion.
		end, between func(t *testing.T, d *runningDrainTest, r *reconciler.Reconciler)
		// checkLabel is set when the node is there at the end, and wantLabel is its state label then.
		checkLabel bool
		wantLabel  statemanager.NVSentinelStateLabelValue
	}{
		{name: "the quarantine ends", end: release, checkLabel: true},
		{
			name:       "the quarantine ends, and fault-quarantine quarantines the node again",
			end:        release,
			between:    quarantineAgain(statemanager.QuarantinedLabelValue),
			checkLabel: true,
			wantLabel:  statemanager.QuarantinedLabelValue,
		},
		{
			name:       "the quarantine ends, and the next quarantine stops its drain",
			end:        release,
			between:    quarantineAgain(statemanager.DrainStoppedLabelValue),
			checkLabel: true,
			wantLabel:  statemanager.DrainStoppedLabelValue,
		},
		{name: "the node is deleted", end: deleteNode},
		{
			name: "the node is deleted, and a node of the same name registers",
			end:  deleteNode,
			between: func(t *testing.T, d *runningDrainTest, _ *reconciler.Reconciler) {
				createNodeWithLabelsAndAnnotations(d.setup.ctx, t, d.setup.client, d.nodeName, nil, nil)
				waitForNodeInInformer(t, d.setup.informersInstance, d.nodeName)
			},
		},
		{name: "the node is deleted, and the quarantine ends", end: deleteNode, between: unquarantine},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := newRunningDrainTest(t, "custom-drain-retried-node", model.Quarantined)

			var failDeletes, sawDeadline atomic.Bool

			failDeletes.Store(true)

			r, _ := newCustomDrainReconciler(t, d.setup, d.customDrain,
				deleteFailingDynamicClient{d.setup.dynamicClient, &failDeletes, &sawDeadline}, nil)
			process := func() error {
				return r.ProcessEventGeneric(d.setup.ctx, d.event, d.setup.mockDB, d.setup.healthEventStore, d.nodeName)
			}

			tt.end(t, d, r)

			statusesBefore := d.setup.mockDB.recordedEvictionStatuses()
			require.ErrorContains(t, process(), "injected DrainRequest delete failure", "a failed deletion keeps the event retryable")
			require.True(t, sawDeadline.Load(), "the cleanup has its own deadline")

			if tt.between != nil {
				tt.between(t, d, r)
			}

			require.ErrorContains(t, process(), "injected DrainRequest delete failure", "the event stays retryable")
			require.Equal(t, statusesBefore, d.setup.mockDB.recordedEvictionStatuses(),
				"no status is written while the cleanup fails")
			require.True(t, d.crExists())

			failDeletes.Store(false)
			require.NoError(t, process())

			statuses := d.setup.mockDB.recordedEvictionStatuses()
			require.NotEmpty(t, statuses)
			require.Equal(t, string(model.Cancelled), statuses[len(statuses)-1], "the retry marks the event Cancelled")
			require.Eventually(t, func() bool { return !d.crExists() }, 10*time.Second, 500*time.Millisecond,
				"the retry deletes the DrainRequest CR")

			list, err := d.setup.dynamicClient.Resource(d.gvr).Namespace("default").List(d.setup.ctx, metav1.ListOptions{})
			require.NoError(t, err)
			require.Empty(t, list.Items, "no DrainRequest of the node is left")

			if tt.checkLabel {
				require.Equal(t, tt.wantLabel, nodeStateLabel(t, d.setup, d.nodeName),
					"the late cancellation removes the label of its quarantine and keeps the label of the next one")
			}
		})
	}
}

// An event that recorded the built-in drain has no DrainRequest, as on a node that customDrain.nodeSelector does not
// select. Its cancellation ends while the API of the custom drain fails. An event with no recorded method can have a
// DrainRequest, so its cancellation waits for the deletion.
func TestReconciler_CustomDrain_BuiltInEventCancelsWithoutCustomDrainAPI(t *testing.T) {
	for _, tt := range []struct {
		name     string
		decision *protos.DrainDecision
		wantErr  string
	}{
		{name: "the built-in drain is recorded", decision: &protos.DrainDecision{Method: model.DrainMethodBuiltIn}},
		{name: "no method is recorded", wantErr: "injected DrainRequest delete failure"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const nodeName = "custom-drain-built-in-cancel-node"

			customDrainCfg := testCustomDrainConfig("scheduler=slurm")
			setup := setupCustomDrainTest(t, customDrainCfg)
			createNode(setup.ctx, t, setup.client, nodeName)
			waitForNodeInInformer(t, setup.informersInstance, nodeName)

			var failDeletes, sawDeadline atomic.Bool

			failDeletes.Store(true)

			r, _ := newCustomDrainReconciler(t, setup, customDrainCfg,
				deleteFailingDynamicClient{setup.dynamicClient, &failDeletes, &sawDeadline}, nil)

			event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
			event["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = tt.decision
			setup.mockDB.storeEvent(nodeName, event)

			r.HandleCancellation(setup.ctx, "", nodeName, model.UnQuarantined)

			err := r.ProcessEventGeneric(setup.ctx, event, setup.mockDB, setup.healthEventStore, nodeName)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Empty(t, setup.mockDB.recordedEvictionStatuses(), "the event stays retryable")

				return
			}

			require.NoError(t, err)
			require.Equal(t, []string{string(model.Cancelled)}, setup.mockDB.recordedEvictionStatuses())
		})
	}
}

// The DrainRequest of a cancelled event is deleted before the status is stored. When that write fails, the
// event stays cancelled, so the retry stores Cancelled and creates no DrainRequest.
func TestReconciler_CustomDrain_CancelledStatusWriteIsRetried(t *testing.T) {
	d := newRunningDrainTest(t, "custom-drain-write-retried-node", model.Quarantined)
	r, _ := newCustomDrainReconciler(t, d.setup, d.customDrain, d.setup.dynamicClient, nil)
	process := func(database queue.DataStore) error {
		return r.ProcessEventGeneric(d.setup.ctx, d.event, database, d.setup.healthEventStore, d.nodeName)
	}

	r.HandleCancellation(d.setup.ctx, "", d.nodeName, model.UnQuarantined)

	failingStore := &failEvictionStatusStore{recordingDataStore: &recordingDataStore{mockDataStore: d.setup.mockDB}}
	require.ErrorContains(t, process(failingStore), "injected eviction status write failure")
	require.Eventually(t, func() bool { return !d.crExists() }, 10*time.Second, 500*time.Millisecond,
		"the DrainRequest CR is deleted before the status write")

	require.NoError(t, process(d.setup.mockDB))

	statuses := d.setup.mockDB.recordedEvictionStatuses()
	require.NotEmpty(t, statuses)
	require.Equal(t, string(model.Cancelled), statuses[len(statuses)-1], "the retry marks the event Cancelled")

	list, err := d.setup.dynamicClient.Resource(d.gvr).Namespace("default").List(d.setup.ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Empty(t, list.Items, "the retry creates no DrainRequest")
}

// A DrainRequest kind the API server stopped serving, as after its CRD is removed, leaves nothing to
// delete: the event of a deleted node ends although discovery no longer finds the kind.
func TestReconciler_CustomDrainDeletedNode_KindNoLongerServed_EventEnds(t *testing.T) {
	d := newRunningDrainTest(t, "custom-drain-unserved-node", model.Quarantined)
	d.deleteNode(t)

	// Built while the kind is served, as at startup.
	r, restMapper := newCustomDrainReconciler(t, d.setup, d.customDrain, d.setup.dynamicClient, nil)

	crdGVR := schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	require.NoError(t, d.setup.dynamicClient.Resource(crdGVR).Delete(d.setup.ctx, "drainrequests.drain.example.com",
		metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		_, err := d.setup.dynamicClient.Resource(d.gvr).Namespace("default").List(d.setup.ctx, metav1.ListOptions{})
		return errors.IsNotFound(err)
	}, 30*time.Second, 500*time.Millisecond, "the API server should stop serving DrainRequest")

	// Discovery now misses the kind.
	restMapper.Reset()

	updatesBefore := d.setup.mockDB.updates.Load()

	err := r.ProcessEventGeneric(d.setup.ctx, d.event, d.setup.mockDB, d.setup.healthEventStore, d.nodeName)
	require.NoError(t, err, "no DrainRequest is left, so the event of the deleted node ends")
	require.Greater(t, d.setup.mockDB.updates.Load(), updatesBefore)

	statuses := d.setup.mockDB.recordedEvictionStatuses()
	require.Equal(t, string(model.Cancelled), statuses[len(statuses)-1], "the event is marked Cancelled")
}

// In dry run node-drainer must not hand the node to the external drain controller, so the
// DrainRequest CR is sent with DryRunAll and never persisted.
func TestReconciler_CustomDrainDryRun(t *testing.T) {
	customDrainCfg := config.CustomDrainConfig{
		Enabled:               true,
		TemplateMountPath:     "../customdrain/testdata",
		TemplateFileName:      "drain-template.yaml",
		Namespace:             "default",
		ApiGroup:              "drain.example.com",
		Version:               "v1alpha1",
		Kind:                  "DrainRequest",
		StatusConditionType:   "Complete",
		StatusConditionStatus: "True",
	}

	setup := setupCustomDrainTest(t, customDrainCfg)

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(setup.restConfig)
	require.NoError(t, err)
	restMapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(discoveryClient))

	healthEventStore := newMockHealthEventStore(nil, nil)
	dryRunReconciler, err := reconciler.NewReconciler(setup.reconciler.Config, true, setup.client,
		setup.informersInstance, setup.mockDB, healthEventStore, setup.dynamicClient, restMapper)
	require.NoError(t, err)

	nodeName := "custom-drain-dry-run-node"
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "app-ns")
	createPod(setup.ctx, t, setup.client, "app-ns", "app-pod", nodeName, v1.PodRunning, nil, nil, nil)
	waitForNodeInInformer(t, setup.informersInstance, nodeName)

	event := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.Quarantined,
	})
	setup.mockDB.storeEvent(nodeName, event)

	err = dryRunReconciler.ProcessEventGeneric(setup.ctx, event, setup.mockDB, healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for custom drain CR to complete")

	gvr := schema.GroupVersionResource{
		Group:    "drain.example.com",
		Version:  "v1alpha1",
		Resource: "drainrequests",
	}

	crs, err := setup.dynamicClient.Resource(gvr).Namespace("default").List(setup.ctx, metav1.ListOptions{})
	require.NoError(t, err)
	assert.Empty(t, crs.Items, "dry run must not create a DrainRequest CR")
}

func TestReconciler_CustomDrainMultipleEventsOnSameNode(t *testing.T) {
	customDrainCfg := config.CustomDrainConfig{
		Enabled:               true,
		TemplateMountPath:     "../customdrain/testdata",
		TemplateFileName:      "drain-template.yaml",
		Namespace:             "default",
		ApiGroup:              "drain.example.com",
		Version:               "v1alpha1",
		Kind:                  "DrainRequest",
		StatusConditionType:   "Complete",
		StatusConditionStatus: "True",
	}

	setup := setupCustomDrainTest(t, customDrainCfg)

	nodeName := "multi-event-node"

	// The quarantine annotation holds event A, as fault-quarantine stores the first event of a fault.
	quarantine, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{{Id: "event-aaa", NodeName: nodeName}})
	require.NoError(t, err)

	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{
		statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
	}, map[string]string{common.QuarantineHealthEventAnnotationKey: quarantine})
	createNamespace(setup.ctx, t, setup.client, "default")

	gvr := schema.GroupVersionResource{
		Group:    "drain.example.com",
		Version:  "v1alpha1",
		Resource: "drainrequests",
	}

	eventA := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		eventID:         "event-aaa",
		nodeQuarantined: model.Quarantined,
	})
	eventB := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		eventID:         "event-bbb",
		nodeQuarantined: model.Quarantined,
	})

	setup.mockDB.storeEvent(nodeName, eventB)

	// Process Event A — should create its own DrainRequest CR
	err = setup.reconciler.ProcessEventGeneric(setup.ctx, eventA, setup.mockDB, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for custom drain CR to complete")

	crNameA := customdrain.GenerateCRName(nodeName, "event-aaa")
	crNameB := customdrain.GenerateCRName(nodeName, "event-bbb")

	_, err = setup.dynamicClient.Resource(gvr).Namespace("default").Get(setup.ctx, crNameA, metav1.GetOptions{})
	require.NoError(t, err, "DrainRequest for Event A should exist")
	require.Equal(t, statemanager.DrainingLabelValue, nodeStateLabel(t, setup, nodeName),
		"creating the CR marks the node draining")

	// Process Event B while Event A's drain is still in progress — should wait
	err = setup.reconciler.ProcessEventGeneric(setup.ctx, eventB, setup.mockDB, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for retry delay",
		"Event B should wait because another CR is in progress for this node")

	_, err = setup.dynamicClient.Resource(gvr).Namespace("default").Get(setup.ctx, crNameB, metav1.GetOptions{})
	require.True(t, errors.IsNotFound(err), "DrainRequest for Event B should NOT exist")

	// Complete Event A's DrainRequest
	crA, err := setup.dynamicClient.Resource(gvr).Namespace("default").Get(setup.ctx, crNameA, metav1.GetOptions{})
	require.NoError(t, err)
	err = unstructured.SetNestedField(crA.Object, []any{
		map[string]any{
			"type":               "Complete",
			"status":             "True",
			"lastTransitionTime": time.Now().Format(time.RFC3339),
			"reason":             "DrainSucceeded",
			"message":            "All pods drained",
		},
	}, "status", "conditions")
	require.NoError(t, err)
	_, err = setup.dynamicClient.Resource(gvr).Namespace("default").UpdateStatus(setup.ctx, crA, metav1.UpdateOptions{})
	require.NoError(t, err)

	// Process Event B again — Event A's CR is complete, so Event B should be marked AlreadyDrained
	err = setup.reconciler.ProcessEventGeneric(setup.ctx, eventB, setup.mockDB, setup.healthEventStore, nodeName)
	require.NoError(t, err, "Event B should be marked AlreadyDrained since the node's drain CR is complete")
	require.Equal(t, statemanager.DrainSucceededLabelValue, nodeStateLabel(t, setup, nodeName),
		"the completed CR of Event A moves the label for Event B")
	requireNextEventPriority(t, setup, nodeName, "high", "node_not_yet_draining")

	_, err = setup.dynamicClient.Resource(gvr).Namespace("default").Get(setup.ctx, crNameB, metav1.GetOptions{})
	require.True(t, errors.IsNotFound(err), "DrainRequest for Event B should NOT exist")

	// Process Event A again — should detect completion and mark AlreadyDrained
	err = setup.reconciler.ProcessEventGeneric(setup.ctx, eventA, setup.mockDB, setup.healthEventStore, nodeName)
	require.NoError(t, err, "Event A should complete successfully after its CR is done")
	require.Equal(t, statemanager.DrainSucceededLabelValue, nodeStateLabel(t, setup, nodeName))

	require.Eventually(t, func() bool {
		_, err := setup.dynamicClient.Resource(gvr).Namespace("default").Get(setup.ctx, crNameA, metav1.GetOptions{})
		return errors.IsNotFound(err)
	}, 10*time.Second, 500*time.Millisecond, "Event A's CR should be cleaned up")
}

// TestReconciler_CustomDrain_CROfAnotherEvent checks which completed CRs cover an event.
// A cancelled CR that the plugin finalizer keeps does not block the next drain.
func TestReconciler_CustomDrain_CROfAnotherEvent(t *testing.T) {
	setup := setupCustomDrain(t, testCustomDrainConfig("scheduler=slurm"), nil, nil)
	createNamespace(setup.ctx, t, setup.client, "default")

	type otherCR struct {
		cancelled bool
		complete  bool
		// inQuarantine puts the event of the CR in the quarantine annotation of the node.
		inQuarantine bool
	}

	tests := []struct {
		name string
		// others are the CRs of other events of the node when the event is processed.
		others          []otherCR
		nodeQuarantined model.Status
		// repeat makes the quarantine annotation list an earlier report of the fault, not the event.
		repeat bool
		// wantErr is empty when the pass marks the event AlreadyDrained.
		wantErr   string
		wantOwnCR bool
	}{
		{
			name:            "event creates its CR beside the CR of a cancelled event",
			others:          []otherCR{{cancelled: true}},
			nodeQuarantined: model.Quarantined,
			wantErr:         "waiting for custom drain CR to complete",
			wantOwnCR:       true,
		},
		{
			name:            "later event is drained by a completed CR beside the CR of a cancelled event",
			others:          []otherCR{{cancelled: true}, {complete: true, inQuarantine: true}},
			nodeQuarantined: model.AlreadyQuarantined,
		},
		{
			name:            "completed CR of an earlier quarantine does not cover the event that starts a quarantine",
			others:          []otherCR{{complete: true}},
			nodeQuarantined: model.Quarantined,
			wantErr:         "waiting for custom drain CR to complete",
			wantOwnCR:       true,
		},
		{
			name:            "completed CR of an earlier quarantine beside the CR of a cancelled event does not cover the event",
			others:          []otherCR{{cancelled: true}, {complete: true}},
			nodeQuarantined: model.Quarantined,
			wantErr:         "waiting for custom drain CR to complete",
			wantOwnCR:       true,
		},
		{
			name:            "completed CR of an earlier quarantine does not cover a later event",
			others:          []otherCR{{complete: true}},
			nodeQuarantined: model.AlreadyQuarantined,
			wantErr:         "waiting for custom drain CR to complete",
			wantOwnCR:       true,
		},
		{
			name:            "repeat report creates its CR when no CR covers the listed report",
			nodeQuarantined: model.AlreadyQuarantined,
			repeat:          true,
			wantErr:         "waiting for custom drain CR to complete",
			wantOwnCR:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeName := testutils.GenerateTestNodeName("other-cr")
			otherEventID := func(i int) string { return fmt.Sprintf("%s-other-%d", nodeName, i) }

			event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: tt.nodeQuarantined})
			reported := event["healthevent"].(*protos.HealthEvent)
			reported.GeneratedTimestamp = timestamppb.Now()

			listed := proto.Clone(reported).(*protos.HealthEvent)
			if tt.repeat {
				listed.Id = nodeName + "-first"
				listed.GeneratedTimestamp = timestamppb.New(reported.GeneratedTimestamp.AsTime().Add(-time.Minute))
			}

			quarantine := []*protos.HealthEvent{listed}

			for i, other := range tt.others {
				if other.inQuarantine {
					quarantine = append(quarantine,
						&protos.HealthEvent{Id: otherEventID(i), NodeName: nodeName, CheckName: otherEventID(i)})
				}
			}

			raw, err := createHealthEventAnnotationsMap(quarantine)
			require.NoError(t, err)

			createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{
				"scheduler":                          "slurm",
				statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
			}, map[string]string{common.QuarantineHealthEventAnnotationKey: raw})
			waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "scheduler", "slurm")

			for i, other := range tt.others {
				eventID := otherEventID(i)
				createCustomDrainCRWithoutRecord(t, setup, createHealthEvent(healthEventOptions{
					nodeName: nodeName, eventID: eventID, nodeQuarantined: model.Quarantined,
				}))

				crName := customdrain.GenerateCRName(nodeName, eventID)
				if other.complete {
					completeCustomDrainCRNamed(t, setup, crName)
				}

				if other.cancelled {
					cancelCustomDrainCR(t, setup, crName)
				}
			}

			setup.mockDB.storeEvent(nodeName, event)

			// The datastore has no record of the other events, so only a CR can cover the event.
			err = setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockDB, &mockHealthEventStore{}, nodeName)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}

			_, err = setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").
				Get(setup.ctx, customdrain.GenerateCRName(nodeName, nodeName+"-event"), metav1.GetOptions{})
			if tt.wantOwnCR {
				require.NoError(t, err)
			} else {
				require.True(t, errors.IsNotFound(err), "the event should have no CR: %v", err)
			}
		})
	}
}

// TestReconciler_CustomDrainProducerIDFindsOwnCR covers an event whose producer set HealthEvent.Id to an id other than
// the record key, as lifecycle-manager does. node-drainer creates the custom drain CR of the event under the record
// key. The pass after that CR completes marks the event AlreadyDrained and deletes the CR, while the CR of another
// event of the node that still runs stays. A producer id that is not a valid object name does not hold the event back.
func TestReconciler_CustomDrainProducerIDFindsOwnCR(t *testing.T) {
	setup := setupCustomDrain(t, testCustomDrainConfig("scheduler=slurm"), nil, nil)
	createNamespace(setup.ctx, t, setup.client, "default")

	tests := []struct {
		name       string
		producerID string
		// otherCR creates the CR of another event of the node after the first pass and leaves it running.
		otherCR bool
	}{
		{name: "another CR of the node still runs", producerID: "producer-uuid", otherCR: true},
		{name: "producer id is not a valid object name", producerID: "team/mr-1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeName := testutils.GenerateTestNodeName("producer-id")
			createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{
				"scheduler":                          "slurm",
				statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
			}, quarantineAnnotations(t, nodeName))
			waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "scheduler", "slurm")

			// The record key stays the fixture _id, nodeName-event. Only the id that the producer set differs.
			event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
			event["healthevent"].(*protos.HealthEvent).Id = tt.producerID
			setup.mockDB.storeEvent(nodeName, event)
			store := &recordingDataStore{mockDataStore: setup.mockDB}

			err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
			require.ErrorContains(t, err, "waiting for custom drain CR to complete")
			requireCustomDrainCR(t, setup, nodeName)
			applyRecordedDrainDecision(t, event, store.updates)

			// The other CR is created after the first pass: a pass creates a CR only on a node that has none.
			otherCRName := customdrain.GenerateCRName(nodeName, nodeName+"-other")
			if tt.otherCR {
				createCustomDrainCRWithoutRecord(t, setup, createHealthEvent(healthEventOptions{
					nodeName: nodeName, eventID: nodeName + "-other", nodeQuarantined: model.Quarantined,
				}))
			}

			completeCustomDrainCR(t, setup, nodeName)
			updatesBefore := len(store.updates)

			require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore,
				nodeName), "the pass after the CR of the event completes marks the event drained")
			require.Equal(t, datastore.AlreadyDrained, latestEvictionStatus(t, store.updates[updatesBefore:]))
			assert.Equal(t, model.DrainMethodCustom, latestDrainDecision(t, store.updates)["method"])
			assert.Equal(t, 1, drainDecisionUpdateCount(store.updates), "the decision of the first pass stays")

			crs := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default")
			ownCRName := customdrain.GenerateCRName(nodeName, nodeName+"-event")
			require.Eventually(t, func() bool {
				_, getErr := crs.Get(setup.ctx, ownCRName, metav1.GetOptions{})
				return errors.IsNotFound(getErr)
			}, 10*time.Second, 200*time.Millisecond, "the completed CR of the event is deleted")

			if tt.otherCR {
				_, err = crs.Get(setup.ctx, otherCRName, metav1.GetOptions{})
				require.NoError(t, err, "the CR of the other event stays")
			} else {
				require.Equal(t, statemanager.DrainSucceededLabelValue, nodeStateLabel(t, setup, nodeName),
					"the completed CR of the event moves the label")
			}
		})
	}
}

// transitionErrorStateManager writes the conditional label through the wrapped state manager and then reports an
// unexpected transition, as a state manager that validates the transition after the write does.
type transitionErrorStateManager struct {
	statemanager.StateManager
}

func (m transitionErrorStateManager) UpdateNVSentinelStateNodeLabelIfMatch(ctx context.Context, nodeName string,
	newStateLabelValue statemanager.NVSentinelStateLabelValue,
	expectedValues ...statemanager.NVSentinelStateLabelValue) (bool, error) {
	nodeModified, err := m.StateManager.UpdateNVSentinelStateNodeLabelIfMatch(ctx, nodeName, newStateLabelValue,
		expectedValues...)
	if err == nil && nodeModified {
		err = fmt.Errorf("unexpected state transition to %s", newStateLabelValue)
	}

	return nodeModified, err
}

func TestReconciler_CustomDrainCRDNotFound(t *testing.T) {
	customDrainCfg := config.CustomDrainConfig{
		Enabled:               true,
		TemplateMountPath:     "../customdrain/testdata",
		TemplateFileName:      "drain-template.yaml",
		Namespace:             "default",
		ApiGroup:              "nonexistent.example.com",
		Version:               "v1",
		Kind:                  "FakeResource",
		StatusConditionType:   "Complete",
		StatusConditionStatus: "True",
	}

	ctx := context.Background()

	testEnv := envtest.Environment{}
	cfg, err := testEnv.Start()
	require.NoError(t, err)
	defer func() { _ = testEnv.Stop() }()

	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	dynamicClient, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
	require.NoError(t, err)

	cachedClient := memory.NewMemCacheClient(discoveryClient)
	restMapper := restmapper.NewDeferredDiscoveryRESTMapper(cachedClient)

	tomlConfig := config.TomlConfig{
		EvictionTimeoutInSeconds:      config.Duration{Duration: 30 * time.Second},
		SystemNamespaces:              "kube-*",
		DeleteAfterTimeoutMinutes:     5,
		NotReadyTimeoutMinutes:        2,
		DrainOnlyConfiguredDevicePods: false,
		CustomDrain:                   customDrainCfg,
		UserNamespaces: []config.UserNamespace{
			{Name: "*", Mode: config.ModeImmediateEvict},
		},
		PartialDrainEnabled:           true,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}

	mockDatabaseConfig := &mockDatabaseConfig{
		connectionURI:  "mongodb://localhost:27017",
		databaseName:   "test_db",
		collectionName: "test_collection",
	}

	reconcilerConfig := config.ReconcilerConfig{
		TomlConfig:     tomlConfig,
		DatabaseConfig: mockDatabaseConfig,
		TokenConfig: sdkclient.TokenConfig{
			ClientName:      "test-client",
			TokenDatabase:   "test_db",
			TokenCollection: "tokens",
		},
		StateManager: statemanager.NewStateManager(client),
	}

	informersInstance, err := informers.NewInformers(
		client,
		1*time.Minute,
		new(2),
		false,
		tomlConfig.PartialRemediationEntityTypes,
		false,
		tomlConfig.SystemNamespaces,
		informers.NodeFields(nil),
	)
	require.NoError(t, err)

	go func() { _ = informersInstance.Run(ctx) }()
	require.Eventually(t, informersInstance.HasSynced, 30*time.Second, 1*time.Second)

	mockDB := newMockDataStore()
	healthEventStore := newMockHealthEventStore(nil, nil)
	r, err := reconciler.NewReconciler(reconcilerConfig, false, client, informersInstance, mockDB,
		healthEventStore, dynamicClient, restMapper)

	// Verify that reconciler creation failed when CRD doesn't exist
	require.Error(t, err, "Reconciler initialization should fail when custom drain CRD doesn't exist")
	require.Nil(t, r, "Reconciler should be nil when initialization fails")
	assert.Contains(t, err.Error(), "failed to initialize custom drain client", "Error should indicate custom drain client initialization failure")
	assert.Contains(t, err.Error(), "failed to find rest mapping for custom drain CRD", "Error should indicate CRD validation failure")
}

func TestMetrics_PodEvictionDuration(t *testing.T) {
	setup := setupRequeueTest(t, []config.UserNamespace{
		{Name: "immediate-*", Mode: config.ModeImmediateEvict},
	})

	nodeName := "metrics-eviction-duration-node"

	nodeLabels := map[string]string{
		"test":                               "true",
		statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
	}

	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, nodeLabels, quarantineAnnotations(t, nodeName))
	createNamespace(setup.ctx, t, setup.client, "immediate-test")
	createPod(setup.ctx, t, setup.client, "immediate-test", "test-pod", nodeName, v1.PodRunning, nil, nil, nil)

	beforeEvictionDuration := getHistogramCount(t, metrics.PodEvictionDuration)

	quarantineFinishedAt := time.Now().Add(-5 * time.Second)
	event := createHealthEvent(healthEventOptions{
		nodeName:        nodeName,
		nodeQuarantined: model.Quarantined,
	})

	if status, ok := event["healtheventstatus"].(*protos.HealthEventStatus); ok {
		status.QuarantineFinishTimestamp = timestamppb.New(quarantineFinishedAt)
		event["healtheventstatus"] = status
	}

	if id, ok := event["_id"]; ok {
		setup.mockCollection.StoreDocument(fmt.Sprintf("%v", id), event)
	}
	err := setup.queueMgr.EnqueueEventGeneric(setup.ctx, nodeName, event, setup.mockCollection, setup.healthEventStore, event["_id"])
	require.NoError(t, err)

	assertPodsEvicted(t, setup.client, setup.ctx, "immediate-test")

	assertNodeLabel(t, setup.client, setup.ctx, nodeName, statemanager.DrainSucceededLabelValue)

	require.Eventually(t, func() bool {
		afterEvictionDuration := getHistogramCount(t, metrics.PodEvictionDuration)
		return afterEvictionDuration > beforeEvictionDuration
	}, 10*time.Second, 500*time.Millisecond, "PodEvictionDuration metric should be recorded")

	afterEvictionDuration := getHistogramCount(t, metrics.PodEvictionDuration)
	assert.GreaterOrEqual(t, afterEvictionDuration, beforeEvictionDuration+1,
		"PodEvictionDuration histogram should record at least one observation")
}

// TestReconciler_DrainDecision_LabelChangeKeepsMethod records Custom on the first pass,
// then removes the selector label. The next pass still uses the custom drain CR.
func TestReconciler_DrainDecision_LabelChangeKeepsMethod(t *testing.T) {
	nodeName := "label-change-node"
	setup := startScopedCustomDrain(t, nodeName)

	store := &recordingDataStore{mockDataStore: setup.mockDB}
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
	setup.mockDB.storeEvent(nodeName, event)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for custom drain CR to complete")
	requireCustomDrainCR(t, setup, nodeName)
	applyRecordedDrainDecision(t, event, store.updates)

	removeNodeLabel(t, setup, nodeName, "scheduler")

	err = setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for retry delay")
	assert.Equal(t, 1, drainDecisionUpdateCount(store.updates))

	require.Never(t, func() bool {
		pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "app-pod", metav1.GetOptions{})
		return getErr != nil || pod.DeletionTimestamp != nil
	}, 2*time.Second, 100*time.Millisecond, "a label change must not evict pods on a recorded custom drain")
}

// TestReconciler_CustomDrainCompleted_KeepsDrainingWhileBuiltInDrainRuns removes the selector label after the
// custom drain CR of the first event is created, so a later event of the quarantine drains the node with the built-in
// drain. The completed CR marks its event AlreadyDrained but keeps the draining label and queue state while the
// built-in drain runs. The next pass of the later event finds it covered by the completed drain, and that event then
// moves the label to drain-succeeded and ends the draining state.
func TestReconciler_CustomDrainCompleted_KeepsDrainingWhileBuiltInDrainRuns(t *testing.T) {
	nodeName := "mixed-drain-node"
	firstEventID := nodeName + "-event"

	setup := setupCustomDrain(t, testCustomDrainConfig("scheduler=slurm"), []config.UserNamespace{
		{Name: "*", Mode: config.ModeImmediateEvict},
	}, nil)

	// fault-quarantine lists the first event of the quarantine under its record key.
	quarantineAnnotation, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{
		{Id: firstEventID, NodeName: nodeName},
	})
	require.NoError(t, err)
	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{
		"scheduler":                          "slurm",
		statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
	}, map[string]string{common.QuarantineHealthEventAnnotationKey: quarantineAnnotation})
	createNamespace(setup.ctx, t, setup.client, "app-ns")
	createPod(setup.ctx, t, setup.client, "app-ns", "app-pod", nodeName, v1.PodRunning, nil, nil, nil)
	waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "scheduler", "slurm")
	require.Eventually(t, func() bool {
		pods, err := setup.informersInstance.FindEvictablePodsInNamespaceAndNode(setup.ctx, "app-ns", nodeName, nil)
		return err == nil && len(pods) == 1
	}, 30*time.Second, 50*time.Millisecond, "pod should be visible to the drainer")

	healthEventStore := newMockHealthEventStore(nil, nil)

	// storeFirstEvent sets the stored drain status of the first event, which the later event reads to find out
	// whether an earlier drain covers it. The stored record has no drain method, as a record written before
	// node-drainer recorded decisions. A later event of that quarantine selects its own method, so it is
	// the one way that a quarantine still mixes the custom drain and the built-in drain.
	storeFirstEvent := func(status datastore.Status) {
		healthEventStore.healthEvents = []datastore.HealthEventWithStatus{{
			CreatedAt:   time.Now().Add(-time.Minute),
			HealthEvent: &protos.HealthEvent{Id: firstEventID, NodeName: nodeName},
			HealthEventStatus: datastore.HealthEventStatus{
				NodeQuarantined:        ptr.To(datastore.Quarantined),
				UserPodsEvictionStatus: datastore.OperationStatus{Status: status},
			},
			RawEvent: datastore.Event{"_id": firstEventID},
		}}
	}
	storeFirstEvent(datastore.StatusInProgress)

	store := &recordingDataStore{mockDataStore: setup.mockDB}
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
	setup.mockDB.storeEvent(nodeName, event)

	err = setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, healthEventStore, nodeName)
	require.ErrorContains(t, err, "waiting for custom drain CR to complete")
	requireCustomDrainCR(t, setup, nodeName)
	applyRecordedDrainDecision(t, event, store.updates)

	removeNodeLabel(t, setup, nodeName, "scheduler")

	// The later event of the quarantine selects the built-in drain and evicts the pod, which stays until a kubelet
	// confirms it.
	laterID := nodeName + "-later"
	laterCreatedAt := time.Now().Add(time.Minute)
	later := createHealthEvent(healthEventOptions{
		nodeName: nodeName, eventID: laterID, nodeQuarantined: model.AlreadyQuarantined, createdAt: laterCreatedAt,
	})
	setup.mockDB.storeEvent(nodeName, later)
	// The later event is in the datastore before node-drainer reads it, so it is in its quarantine session.
	healthEventStore.sessionOnlyEvents = []datastore.HealthEventWithStatus{{
		CreatedAt:   laterCreatedAt,
		HealthEvent: &protos.HealthEvent{Id: laterID, NodeName: nodeName},
		HealthEventStatus: datastore.HealthEventStatus{
			NodeQuarantined: ptr.To(datastore.AlreadyQuarantined),
		},
		RawEvent: datastore.Event{"_id": laterID},
	}}
	require.Error(t, setup.reconciler.ProcessEventGeneric(setup.ctx, later, store, healthEventStore, nodeName))
	// The next pass reads the event with the built-in drain that this pass recorded.
	later["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = &protos.DrainDecision{
		Method: model.DrainMethodBuiltIn,
	}
	require.Eventually(t, func() bool {
		pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "app-pod", metav1.GetOptions{})
		return getErr == nil && pod.DeletionTimestamp != nil
	}, 10*time.Second, 100*time.Millisecond, "the built-in drain of the later event should evict the pod")

	completeCustomDrainCR(t, setup, nodeName)
	updatesBefore := len(store.updates)
	require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, healthEventStore, nodeName))

	require.Equal(t, statemanager.DrainingLabelValue, nodeStateLabel(t, setup, nodeName),
		"the built-in drain of the later event still runs")
	requireNextEventPriority(t, setup, nodeName, "low", "node_already_draining")

	// The next pass of the later event reads the status that the completion pass stored for the first event, and
	// finds the later event covered.
	firstStatus := latestEvictionStatus(t, store.updates[updatesBefore:])
	require.Equal(t, datastore.AlreadyDrained, firstStatus, "the completed CR marks its event AlreadyDrained")
	storeFirstEvent(firstStatus)
	require.NoError(t, setup.reconciler.ProcessEventGeneric(setup.ctx, later, store, healthEventStore, nodeName))

	require.Equal(t, statemanager.DrainSucceededLabelValue, nodeStateLabel(t, setup, nodeName),
		"the covered later event moves the label")
	requireNextEventPriority(t, setup, nodeName, "high", "node_not_yet_draining", nodeName+"-next")
}

// TestReconciler_DrainDecision_InProgressWithoutRecord evaluates a custom drain that started
// before node-drainer recorded decisions: the event is in progress with no record, and its
// custom drain CR already exists. It records the method once, follows the existing CR without a
// second one, and a later label change does not replace that record.
func TestReconciler_DrainDecision_InProgressWithoutRecord(t *testing.T) {
	nodeName := "upgrade-drain-node"
	setup := startScopedCustomDrain(t, nodeName)

	store := &recordingDataStore{mockDataStore: setup.mockDB}
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
	status := event["healtheventstatus"].(*protos.HealthEventStatus)
	require.Nil(t, status.DrainDecision)
	require.Equal(t, string(model.StatusInProgress), status.UserPodsEvictionStatus.GetStatus())
	setup.mockDB.storeEvent(nodeName, event)
	createCustomDrainCRWithoutRecord(t, setup, event)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for retry delay")

	recorded := applyRecordedDrainDecision(t, event, store.updates)
	assert.Equal(t, model.DrainMethodCustom, recorded.GetMethod())
	assert.Equal(t, model.CustomDrainNodeSelectorRuleSet, recorded.GetRuleSet())
	assert.Nil(t, recorded.GetScope(), "a drain of the full node stores no scope")

	crs, listErr := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").List(setup.ctx, metav1.ListOptions{})
	require.NoError(t, listErr)
	require.Len(t, crs.Items, 1, "the existing custom drain CR is followed, not created again")
	assert.Equal(t, customdrain.GenerateCRName(nodeName, nodeName+"-event"), crs.Items[0].GetName())

	pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "app-pod", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.Nil(t, pod.DeletionTimestamp, "a custom drain in progress must not evict pods")

	removeNodeLabel(t, setup, nodeName, "scheduler")

	err = setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for retry delay")
	assert.Equal(t, 1, drainDecisionUpdateCount(store.updates))
	assert.Equal(t, model.DrainMethodCustom, status.DrainDecision.GetMethod())
}

// TestReconciler_DrainDecision_WriteFailureDoesNotDrain stops before the custom drain CR
// when the decision cannot be stored.
func TestReconciler_DrainDecision_WriteFailureDoesNotDrain(t *testing.T) {
	cfg := testCustomDrainConfig("")
	setup := setupCustomDrainTest(t, cfg)

	nodeName := "write-failure-node"
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "app-ns")
	createPod(setup.ctx, t, setup.client, "app-ns", "app-pod", nodeName, v1.PodRunning, nil, nil, nil)

	store := &failDrainDecisionStore{mockDataStore: setup.mockDB}
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
	setup.mockDB.storeEvent(nodeName, event)

	beforeWriteErrors := getCounterVecValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordDrainDecision, nodeName)
	beforeEvaluateErrors := getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "injected drain decision write failure")
	assert.Equal(t, beforeWriteErrors+1,
		getCounterVecValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordDrainDecision, nodeName))
	assert.Equal(t, beforeEvaluateErrors,
		getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName),
		"a failed decision write is counted once, as a write error")

	crs, listErr := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").List(setup.ctx, metav1.ListOptions{})
	require.NoError(t, listErr)
	assert.Empty(t, crs.Items)

	pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "app-pod", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.Nil(t, pod.DeletionTimestamp)
}

// TestReconciler_DrainDecision_NoDocumentIDDoesNotDrain stops before the custom drain CR when
// the event has no document ID to store the decision on, and counts it as a write error.
func TestReconciler_DrainDecision_NoDocumentIDDoesNotDrain(t *testing.T) {
	cfg := testCustomDrainConfig("")
	setup := setupCustomDrainTest(t, cfg)

	nodeName := "no-document-id-node"
	createNode(setup.ctx, t, setup.client, nodeName)
	createNamespace(setup.ctx, t, setup.client, "app-ns")
	createPod(setup.ctx, t, setup.client, "app-ns", "app-pod", nodeName, v1.PodRunning, nil, nil, nil)

	store := &recordingDataStore{mockDataStore: setup.mockDB}
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
	delete(event, "_id")
	setup.mockDB.storeEvent(nodeName, event)

	beforeWriteErrors := getCounterVecValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordDrainDecision, nodeName)
	beforeEvaluateErrors := getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to extract document ID for drain decision")
	assert.Equal(t, beforeWriteErrors+1,
		getCounterVecValue(t, metrics.ProcessingErrors, metrics.ErrorTypeRecordDrainDecision, nodeName))
	assert.Equal(t, beforeEvaluateErrors,
		getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName),
		"a decision with no document ID is counted once, as a write error")
	assert.Zero(t, drainDecisionUpdateCount(store.updates))

	crs, listErr := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").List(setup.ctx, metav1.ListOptions{})
	require.NoError(t, listErr)
	assert.Empty(t, crs.Items)

	pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "app-pod", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.Nil(t, pod.DeletionTimestamp)
}

// TestReconciler_DrainDecision_LostRaceFollowsStoredDecision models two node-drainer pods
// during a rolling update. This pod picks Custom, but another pod already stored BuiltIn.
// This pod must not create the custom drain CR or overwrite the record, and its next pass
// must follow the stored BuiltIn decision.
func TestReconciler_DrainDecision_LostRaceFollowsStoredDecision(t *testing.T) {
	nodeName := "lost-race-node"
	setup := startScopedCustomDrain(t, nodeName)

	store := &decisionAlreadyRecordedStore{mockDataStore: setup.mockDB}
	event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
	setup.mockDB.storeEvent(nodeName, event)

	beforeEvaluateErrors := getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.ErrorIs(t, err, queue.ErrDrainInProgress)
	assert.Contains(t, err.Error(), "already recorded")
	assert.Equal(t, beforeEvaluateErrors,
		getCounterVecValue(t, metrics.ProcessingErrors, "evaluate_event_error", nodeName),
		"losing the decision race is a requeue, not an evaluation error")
	require.Len(t, store.decisionFilters, 1)
	guard, hasGuard := store.decisionFilters[0]["healtheventstatus.draindecision"]
	assert.True(t, hasGuard, "the decision write must match only an unset decision")
	assert.Nil(t, guard)

	crs, listErr := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").List(setup.ctx, metav1.ListOptions{})
	require.NoError(t, listErr)
	assert.Empty(t, crs.Items, "the losing writer must not create a custom drain CR")

	pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "app-pod", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.Nil(t, pod.DeletionTimestamp, "the losing writer must not evict pods")

	event["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = &protos.DrainDecision{
		Method: model.DrainMethodBuiltIn,
	}

	err = setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Len(t, store.decisionFilters, 1, "a stored decision is followed, not written again")

	require.Eventually(t, func() bool {
		pod, getErr := setup.client.CoreV1().Pods("app-ns").Get(setup.ctx, "app-pod", metav1.GetOptions{})
		return getErr != nil || pod.DeletionTimestamp != nil
	}, 10*time.Second, 100*time.Millisecond, "the stored BuiltIn decision should evict the pod")

	crs, listErr = setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").List(setup.ctx, metav1.ListOptions{})
	require.NoError(t, listErr)
	assert.Empty(t, crs.Items, "a stored BuiltIn decision must not create a custom drain CR")
}

// TestReconciler_DrainDecision_CompletedCRWithoutRecordRecordsCustom covers the custom drain CR
// of an event that completed with no record, as a drain that started before node-drainer
// recorded decisions leaves it. The pass records Custom, then marks the event drained, also for
// an event whose producer set its own id.
func TestReconciler_DrainDecision_CompletedCRWithoutRecordRecordsCustom(t *testing.T) {
	tests := []struct {
		name       string
		nodeName   string
		producerID string
	}{
		{name: "event without a producer id", nodeName: "completed-cr-node"},
		{name: "event with a producer id", nodeName: "completed-cr-producer-id-node", producerID: "producer-uuid"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeName := tt.nodeName
			setup := startScopedCustomDrain(t, nodeName)

			event := createHealthEvent(healthEventOptions{nodeName: nodeName, nodeQuarantined: model.Quarantined})
			if tt.producerID != "" {
				event["healthevent"].(*protos.HealthEvent).Id = tt.producerID
			}

			setup.mockDB.storeEvent(nodeName, event)

			err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockDB, setup.healthEventStore, nodeName)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "waiting for custom drain CR to complete")
			requireCustomDrainCR(t, setup, nodeName)
			completeCustomDrainCR(t, setup, nodeName)

			event["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = nil
			store := &recordingDataStore{mockDataStore: setup.mockDB}

			err = setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
			require.NoError(t, err)
			assert.Equal(t, 1, drainDecisionUpdateCount(store.updates))

			recorded := latestDrainDecision(t, store.updates)
			assert.Equal(t, model.DrainMethodCustom, recorded["method"])
			assert.Equal(t, model.CustomDrainNodeSelectorRuleSet, recorded["ruleset"])
			assert.NotContains(t, recorded, "scope", "a drain of the full node stores no scope")
		})
	}
}

// TestReconciler_DrainDecision_PartialDrainRecordsScope stores the entity of a partial drain as
// the scope of the decision, with the lowercase keys that the store uses.
func TestReconciler_DrainDecision_PartialDrainRecordsScope(t *testing.T) {
	nodeName := "partial-scope-node"
	setup := startScopedCustomDrain(t, nodeName)

	store := &recordingDataStore{mockDataStore: setup.mockDB}
	event := createHealthEvent(healthEventOptions{
		nodeName:          nodeName,
		nodeQuarantined:   model.Quarantined,
		recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
		entitiesImpacted:  []*protos.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-123"}},
	})
	setup.mockDB.storeEvent(nodeName, event)

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, store, setup.healthEventStore, nodeName)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "waiting for custom drain CR to complete")

	recorded := latestDrainDecision(t, store.updates)
	assert.Equal(t, model.DrainMethodCustom, recorded["method"])
	assert.Equal(t, map[string]any{"entitytype": "GPU_UUID", "entityvalue": "GPU-123"}, recorded["scope"])
}

// startScopedCustomDrain starts a reconciler whose custom drain is scoped to scheduler=slurm, with
// one matching node that runs one pod. It returns once the cache shows the label and the pod.
func startScopedCustomDrain(t *testing.T, nodeName string) *testSetup {
	t.Helper()

	setup := setupCustomDrain(t, testCustomDrainConfig("scheduler=slurm"), []config.UserNamespace{
		{Name: "*", Mode: config.ModeImmediateEvict},
	}, nil)

	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName,
		map[string]string{"scheduler": "slurm"}, quarantineAnnotations(t, nodeName))
	createNamespace(setup.ctx, t, setup.client, "app-ns")
	createPod(setup.ctx, t, setup.client, "app-ns", "app-pod", nodeName, v1.PodRunning, nil, nil, nil)
	waitForCachedNodeLabel(t, setup.informersInstance, nodeName, "scheduler", "slurm")
	require.Eventually(t, func() bool {
		pods, err := setup.informersInstance.FindEvictablePodsInNamespaceAndNode(setup.ctx, "app-ns", nodeName, nil)
		return err == nil && len(pods) == 1
	}, 30*time.Second, 50*time.Millisecond, "pod should be visible to the drainer before the label change")

	return setup
}

// testCustomDrainConfig returns custom drain settings for the test DrainRequest CRD and template.
func testCustomDrainConfig(nodeSelector string) config.CustomDrainConfig {
	return config.CustomDrainConfig{
		Enabled:               true,
		NodeSelector:          nodeSelector,
		TemplateMountPath:     "../customdrain/testdata",
		TemplateFileName:      "drain-template.yaml",
		Namespace:             "default",
		ApiGroup:              "drain.example.com",
		Version:               "v1alpha1",
		Kind:                  "DrainRequest",
		StatusConditionType:   "Complete",
		StatusConditionStatus: "True",
	}
}

// drainRequestGVR is the resource of the test DrainRequest CRD.
func drainRequestGVR() schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: "drain.example.com", Version: "v1alpha1", Resource: "drainrequests"}
}

// requireCustomDrainCR waits until the custom drain CR of the default test event exists.
func requireCustomDrainCR(t *testing.T, setup *testSetup, nodeName string) {
	t.Helper()

	crName := customdrain.GenerateCRName(nodeName, nodeName+"-event")
	require.Eventually(t, func() bool {
		_, err := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default").Get(setup.ctx, crName, metav1.GetOptions{})
		return err == nil
	}, 10*time.Second, 200*time.Millisecond, "DrainRequest CR should be created")
}

// createCustomDrainCRWithoutRecord creates the custom drain CR of the event through the custom
// drain client and stores no drain decision, as node-drainer did before it recorded decisions.
// The CR is named from the document ID of the event, as node-drainer names it.
func createCustomDrainCRWithoutRecord(t *testing.T, setup *testSetup, event map[string]any) {
	t.Helper()

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(setup.restConfig)
	require.NoError(t, err)

	restMapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(discoveryClient))
	client, err := customdrain.NewClient(testCustomDrainConfig("scheduler=slurm"), setup.dynamicClient, restMapper, false)
	require.NoError(t, err)

	documentID, err := utils.ExtractDocumentID(event)
	require.NoError(t, err)

	healthEvent := event["healthevent"].(*protos.HealthEvent)
	_, err = client.CreateDrainCR(setup.ctx, customdrain.TemplateData{HealthEvent: healthEvent, EventID: documentID})
	require.NoError(t, err)
}

// completeCustomDrainCR sets the Complete condition on that CR, as the drain plugin does.
func completeCustomDrainCR(t *testing.T, setup *testSetup, nodeName string) {
	t.Helper()

	completeCustomDrainCRNamed(t, setup, customdrain.GenerateCRName(nodeName, nodeName+"-event"))
}

// completeCustomDrainCRNamed sets the Complete condition on the CR of any event.
func completeCustomDrainCRNamed(t *testing.T, setup *testSetup, crName string) {
	t.Helper()

	resource := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default")

	cr, err := resource.Get(setup.ctx, crName, metav1.GetOptions{})
	require.NoError(t, err)
	require.NoError(t, unstructured.SetNestedField(cr.Object, []any{
		map[string]any{
			"type":               "Complete",
			"status":             "True",
			"lastTransitionTime": time.Now().Format(time.RFC3339),
			"reason":             "DrainSucceeded",
			"message":            "All pods drained",
		},
	}, "status", "conditions"))

	_, err = resource.UpdateStatus(setup.ctx, cr, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// cancelCustomDrainCR deletes the CR while a finalizer keeps it. node-drainer deletes the CR of a cancelled event, and
// the CR stays for as long as the drain plugin keeps its finalizer.
func cancelCustomDrainCR(t *testing.T, setup *testSetup, crName string) {
	t.Helper()

	resource := setup.dynamicClient.Resource(drainRequestGVR()).Namespace("default")

	cr, err := resource.Get(setup.ctx, crName, metav1.GetOptions{})
	require.NoError(t, err)
	cr.SetFinalizers([]string{"drain.example.com/plugin"})
	_, err = resource.Update(setup.ctx, cr, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, resource.Delete(setup.ctx, crName, metav1.DeleteOptions{}))
}

// removeNodeLabel deletes the label from the node and waits until the cache no longer has it.
func removeNodeLabel(t *testing.T, setup *testSetup, nodeName, key string) {
	t.Helper()

	node, err := setup.client.CoreV1().Nodes().Get(setup.ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	delete(node.Labels, key)
	_, err = setup.client.CoreV1().Nodes().Update(setup.ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
	waitForCachedNodeLabel(t, setup.informersInstance, nodeName, key, "")
}

// waitForCachedNodeLabel waits until the node cache shows the label value. An empty value means
// the label is absent.
func waitForCachedNodeLabel(t *testing.T, inf *informers.Informers, nodeName, key, value string) {
	t.Helper()

	require.Eventually(t, func() bool {
		node, err := inf.GetNode(nodeName)
		if err != nil {
			return false
		}

		return node.Labels[key] == value
	}, 30*time.Second, 50*time.Millisecond, "node %s label %s=%q should be visible in the cache", nodeName, key, value)
}

// applyRecordedDrainDecision copies the last stored decision onto the event, so the next pass
// sees the record as it would read it from the store. It returns that decision.
func applyRecordedDrainDecision(t *testing.T, event map[string]any, updates []map[string]any) *protos.DrainDecision {
	t.Helper()

	raw, err := json.Marshal(latestDrainDecision(t, updates))
	require.NoError(t, err)

	var decision protos.DrainDecision
	require.NoError(t, json.Unmarshal(raw, &decision))
	require.NotEmpty(t, decision.GetMethod())

	event["healtheventstatus"].(*protos.HealthEventStatus).DrainDecision = &decision

	return &decision
}

// latestDrainDecision returns the last decision write as the store encodes it, and checks its
// lowercase store keys.
func latestDrainDecision(t *testing.T, updates []map[string]any) map[string]any {
	t.Helper()

	decision := latestDecisionMap(t, updates)
	_, hasRuleset := decision["ruleset"]
	_, hasCamelRuleSet := decision["ruleSet"]
	assert.True(t, hasRuleset, "stored rule set key is ruleset")
	assert.False(t, hasCamelRuleSet)
	_, hasMethod := decision["method"]
	assert.True(t, hasMethod)

	return decision
}

// latestDecisionMap returns the last decision write as the store encodes it.
// A stop decision has no method, so this does not check the method key.
func latestDecisionMap(t *testing.T, updates []map[string]any) map[string]any {
	t.Helper()

	var decision map[string]any

	for _, update := range updates {
		setMap, ok := update["$set"].(map[string]any)
		if !ok {
			continue
		}

		value, ok := setMap["healtheventstatus.draindecision"]
		if !ok {
			continue
		}

		raw, err := json.Marshal(value)
		require.NoError(t, err)

		decision = nil
		require.NoError(t, json.Unmarshal(raw, &decision))
	}

	require.NotNil(t, decision, "a drain decision should be stored")

	return decision
}

// latestEvictionStatus returns the eviction status of the last update that stores one.
func latestEvictionStatus(t *testing.T, updates []map[string]any) datastore.Status {
	t.Helper()

	var status datastore.Status

	for _, update := range updates {
		setMap, ok := update["$set"].(map[string]any)
		if !ok {
			continue
		}

		if statusMap, ok := setMap["healtheventstatus.userpodsevictionstatus"].(map[string]any); ok {
			value, _ := statusMap["status"].(string)
			status = datastore.Status(value)
		}
	}

	require.NotEmpty(t, status, "an eviction status should be stored")

	return status
}

// drainDecisionUpdateCount counts the updates that write the drain decision.
func drainDecisionUpdateCount(updates []map[string]any) int {
	count := 0

	for _, update := range updates {
		setMap, ok := update["$set"].(map[string]any)
		if !ok {
			continue
		}

		if _, ok := setMap["healtheventstatus.draindecision"]; ok {
			count++
		}
	}

	return count
}

// recordingDataStore keeps every update so a test can replay the stored decision.
type recordingDataStore struct {
	*mockDataStore
	mu      sync.Mutex
	filters []map[string]any
	updates []map[string]any
}

// UpdateDocument keeps the update, then applies it to the mock store.
func (s *recordingDataStore) UpdateDocument(ctx context.Context, filter, update any) (*sdkclient.UpdateResult, error) {
	if updateMap, ok := update.(map[string]any); ok {
		s.mu.Lock()
		if filterMap, filterOK := filter.(map[string]any); filterOK {
			s.filters = append(s.filters, filterMap)
		}

		s.updates = append(s.updates, updateMap)
		s.mu.Unlock()
	}

	return s.mockDataStore.UpdateDocument(ctx, filter, update)
}

// failDrainDecisionStore rejects the decision write and leaves every other update alone.
type failDrainDecisionStore struct {
	*mockDataStore
}

// UpdateDocument fails a decision write and applies every other update.
func (s *failDrainDecisionStore) UpdateDocument(ctx context.Context, filter, update any) (*sdkclient.UpdateResult, error) {
	updateMap, ok := update.(map[string]any)
	if ok {
		if setMap, setOK := updateMap["$set"].(map[string]any); setOK {
			if _, hasDecision := setMap["healtheventstatus.draindecision"]; hasDecision {
				return nil, fmt.Errorf("injected drain decision write failure")
			}
		}
	}

	return s.mockDataStore.UpdateDocument(ctx, filter, update)
}

// decisionAlreadyRecordedStore matches no document on the decision write, as when another
// writer stored a decision first. It keeps each decision filter and leaves other updates alone.
type decisionAlreadyRecordedStore struct {
	*mockDataStore
	mu              sync.Mutex
	decisionFilters []map[string]any
}

// UpdateDocument keeps the filter of a decision write and matches no document for it.
func (s *decisionAlreadyRecordedStore) UpdateDocument(
	ctx context.Context, filter, update any,
) (*sdkclient.UpdateResult, error) {
	updateMap, ok := update.(map[string]any)
	if ok {
		if setMap, setOK := updateMap["$set"].(map[string]any); setOK {
			if _, hasDecision := setMap["healtheventstatus.draindecision"]; hasDecision {
				filterMap, _ := filter.(map[string]any)

				s.mu.Lock()
				s.decisionFilters = append(s.decisionFilters, filterMap)
				s.mu.Unlock()

				return &sdkclient.UpdateResult{}, nil
			}
		}
	}

	return s.mockDataStore.UpdateDocument(ctx, filter, update)
}

// processCoveredPartialEvent processes an AlreadyQuarantined GPU-0 event on a node whose earlier
// event completed a full drain, and returns the status updates it wrote. matched is the document
// count that the fake database reports for each update. mutate, when set, changes the event first.
func processCoveredPartialEvent(t *testing.T, nodeName string, matched int64,
	mutate func(event map[string]any)) (*statusUpdateCapture, error) {
	t.Helper()

	setup := setupDirectTest(t, []config.UserNamespace{
		{Name: "test-*", Mode: config.ModeImmediateEvict},
	}, false)

	prepareCoveredNode(t, setup, nodeName)
	updates := recordStatusUpdates(setup.mockCollection, matched)

	event := partialQuarantinedEvent(nodeName, model.AlreadyQuarantined)
	if mutate != nil {
		mutate(event)
	}

	err := setup.reconciler.ProcessEventGeneric(setup.ctx, event, setup.mockCollection,
		setup.healthEventStore, nodeName)

	return updates, err
}

type statusUpdateCapture struct {
	writes  []map[string]any
	filters []map[string]any
}

func recordStatusUpdates(collection *MockMongoCollection, matched int64) *statusUpdateCapture {
	capture := &statusUpdateCapture{}
	collection.UpdateDocumentFunc = func(_ context.Context, filter, update any) (*sdkclient.UpdateResult, error) {
		if filterMap, ok := filter.(map[string]any); ok {
			capture.filters = append(capture.filters, filterMap)
		}

		if updateMap, ok := update.(map[string]any); ok {
			if setMap, ok := updateMap["$set"].(map[string]any); ok {
				capture.writes = append(capture.writes, setMap)
			}
		}

		return &sdkclient.UpdateResult{MatchedCount: matched, ModifiedCount: matched}, nil
	}

	return capture
}

func prepareCoveredNode(t *testing.T, setup *testSetup, nodeName string) {
	t.Helper()

	annotationValue, err := createHealthEventAnnotationsMap([]*protos.HealthEvent{{Id: "previous-event"}})
	require.NoError(t, err)
	createNodeWithLabelsAndAnnotations(setup.ctx, t, setup.client, nodeName, map[string]string{"test": "true"},
		map[string]string{common.QuarantineHealthEventAnnotationKey: annotationValue})
	waitForNodeInInformer(t, setup.informersInstance, nodeName)

	setup.healthEventStore.healthEvents = []datastore.HealthEventWithStatus{{
		HealthEventStatus: datastore.HealthEventStatus{
			NodeQuarantined: ptr.To(datastore.Quarantined),
			UserPodsEvictionStatus: datastore.OperationStatus{
				Status: datastore.StatusSucceeded,
			},
			DrainDecision: &datastore.DrainDecision{Method: model.DrainMethodBuiltIn},
		},
		HealthEvent: &protos.HealthEvent{RecommendedAction: protos.RecommendedAction_RESTART_VM},
	}}
}

func partialQuarantinedEvent(nodeName string, status model.Status) map[string]any {
	return createHealthEvent(healthEventOptions{
		nodeName:          nodeName,
		nodeQuarantined:   status,
		recommendedAction: protos.RecommendedAction_COMPONENT_RESET,
		entitiesImpacted: []*protos.Entity{{
			EntityType:  "GPU_UUID",
			EntityValue: "GPU-0",
		}},
	})
}

func assertScopeOnlyDecision(t *testing.T, setMap map[string]any, entityValue string) {
	t.Helper()

	stored, ok := setMap["healtheventstatus.draindecision"].(*datastore.DrainDecision)
	require.True(t, ok)
	assert.Empty(t, stored.Method)
	require.NotNil(t, stored.Scope)
	assert.Equal(t, "GPU_UUID", stored.Scope.EntityType)
	assert.Equal(t, entityValue, stored.Scope.EntityValue)
	assertEvictionStatus(t, setMap, model.AlreadyDrained)
}

func assertEvictionStatus(t *testing.T, setMap map[string]any, status model.Status) {
	t.Helper()

	statusMap, ok := setMap["healtheventstatus.userpodsevictionstatus"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, string(status), statusMap["status"])
}
