// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/annotations"
	celenv "github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/cel"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/controller"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/policy"
)

// To run these tests, you need to install and setup envtest:
//   go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest
//   source <(setup-envtest use -p env)
//
// Then run the tests:
//   go test -v ./pkg/controller/...

func TestReconciler_NodeHealthyToUnhealthy(t *testing.T) {
	setup := setupTest(t)
	nodeName := "test-node-1"

	createNode(t, setup, nodeName, v1.ConditionTrue)

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	updateNodeStatus(t, setup, nodeName, v1.ConditionFalse)

	beforeMatches := getCounterVecValue(t, metrics.PolicyMatches, "node-not-ready", nodeName, "Node")

	result, err = setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	afterMatches := getCounterVecValue(t, metrics.PolicyMatches, "node-not-ready", nodeName, "Node")
	assert.Equal(t, beforeMatches+1, afterMatches)

	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 1 {
			return false
		}
		event := setup.publisher.publishedEvents[0]
		// Verify event properties including resourceInfo (entitiesImpacted)
		return event.nodeName == nodeName &&
			!event.isHealthy &&
			event.resourceInfo != nil &&
			event.resourceInfo.Kind == "Node" &&
			event.resourceInfo.Namespace == "" && // cluster-scoped
			event.resourceInfo.Name == nodeName
	}, time.Second, 50*time.Millisecond)
}

func TestReconciler_NodeUnhealthyToHealthy(t *testing.T) {
	setup := setupTest(t)
	nodeName := "test-node-2"

	createNode(t, setup, nodeName, v1.ConditionFalse)

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		return len(setup.publisher.publishedEvents) > 0 &&
			!setup.publisher.publishedEvents[0].isHealthy &&
			setup.publisher.publishedEvents[0].resourceInfo != nil
	}, time.Second, 50*time.Millisecond)

	// Store the unhealthy event resourceInfo for comparison
	unhealthyResourceInfo := setup.publisher.publishedEvents[0].resourceInfo

	updateNodeStatus(t, setup, nodeName, v1.ConditionTrue)
	setup.publisher.publishedEvents = []mockPublishedEvent{}

	result, err = setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 1 {
			return false
		}
		event := setup.publisher.publishedEvents[0]
		// Verify recovery event has same resourceInfo as unhealthy event
		return event.isHealthy &&
			event.resourceInfo != nil &&
			event.resourceInfo.Group == unhealthyResourceInfo.Group &&
			event.resourceInfo.Version == unhealthyResourceInfo.Version &&
			event.resourceInfo.Kind == unhealthyResourceInfo.Kind &&
			event.resourceInfo.Name == unhealthyResourceInfo.Name &&
			event.resourceInfo.Namespace == unhealthyResourceInfo.Namespace
	}, time.Second, 50*time.Millisecond)
}

func TestReconciler_NodeDeleted(t *testing.T) {
	setup := setupTest(t)
	nodeName := "test-node-3"

	node := createNode(t, setup, nodeName, v1.ConditionFalse)

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		return len(setup.publisher.publishedEvents) == 1 && !setup.publisher.publishedEvents[0].isHealthy
	}, time.Second, 50*time.Millisecond)

	setup.publisher.publishedEvents = []mockPublishedEvent{}

	require.NoError(t, setup.k8sClient.Delete(setup.ctx, node))

	result, err = setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	// When a node is deleted, we should NOT publish a healthy event.
	// The internal state is cleaned up silently because:
	// 1. The node no longer exists, so there's no point in publishing
	// 2. fault-quarantine handles node deletion separately via its node informer
	require.Never(t, func() bool {
		return len(setup.publisher.publishedEvents) > 0
	}, 500*time.Millisecond, 50*time.Millisecond)
}

func TestReconciler_MultipleNodes(t *testing.T) {
	setup := setupTest(t)
	nodeNames := []string{"node-1", "node-2", "node-3"}

	for _, nodeName := range nodeNames {
		createNode(t, setup, nodeName, v1.ConditionFalse)
	}

	for _, nodeName := range nodeNames {
		result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
			Name: nodeName,
		})
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{}, result)
	}

	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) < len(nodeNames) {
			return false
		}

		// Verify each event has unique resourceInfo (entitiesImpacted)
		seenEntities := make(map[string]bool)
		for _, event := range setup.publisher.publishedEvents {
			if event.resourceInfo == nil {
				return false
			}
			entityKey := event.resourceInfo.Kind + "/" + event.resourceInfo.Name
			if seenEntities[entityKey] {
				// Duplicate entity found - this is wrong
				return false
			}
			seenEntities[entityKey] = true
		}

		// Verify all expected nodes have events
		for _, nodeName := range nodeNames {
			entityKey := "Node/" + nodeName
			if !seenEntities[entityKey] {
				return false
			}
		}
		return true
	}, 2*time.Second, 50*time.Millisecond)
}

func TestReconciler_ResourceNotFound(t *testing.T) {
	setup := setupTest(t)
	nodeName := "non-existent-node"

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Never(t, func() bool {
		return len(setup.publisher.publishedEvents) > 0
	}, 500*time.Millisecond, 50*time.Millisecond)
}

func TestReconciler_DisabledPolicy(t *testing.T) {
	disabledPolicies := []config.Policy{
		{
			Name:    "disabled-policy",
			Enabled: false,
			Resource: config.ResourceSpec{
				Group:   "",
				Version: "v1",
				Kind:    "Node",
			},
			Predicate: config.PredicateSpec{
				Expression: `status.conditions.filter(c, c.type == "Ready" && c.status == "False").size() > 0`,
			},
			HealthEvent: config.HealthEventSpec{
				ComponentClass: "Node",
				Message:        "Disabled policy test",
			},
		},
	}

	setup := setupTestWithPolicies(t, disabledPolicies)
	nodeName := "test-node-5"

	createNode(t, setup, nodeName, v1.ConditionFalse)

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Never(t, func() bool {
		return len(setup.publisher.publishedEvents) > 0
	}, 500*time.Millisecond, 50*time.Millisecond)
}

func TestReconciler_ErrorCodePropagation(t *testing.T) {
	setup := setupTest(t)
	nodeName := "test-node-error-code"

	createNode(t, setup, nodeName, v1.ConditionFalse)

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: nodeName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 1 {
			return false
		}
		event := setup.publisher.publishedEvents[0]
		return len(event.policy.HealthEvent.ErrorCode) == 2 &&
			event.policy.HealthEvent.ErrorCode[0] == "NODE_NOT_READY" &&
			event.policy.HealthEvent.ErrorCode[1] == "CONDITION_FAILED"
	}, time.Second, 50*time.Millisecond)
}

func TestReconciler_CustomResource(t *testing.T) {
	setup := setupTestWithCRD(t, []config.Policy{defaultGPUJobFailedPolicy()}, gpuJobCRD())
	nodeName := "gpu-test-node"
	jobName := "test-gpu-job"
	namespace := "default"

	createNode(t, setup, nodeName, v1.ConditionTrue)

	gpuJob := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "batch.nvidia.com/v1alpha1",
			"kind":       "GPUJob",
			"metadata": map[string]any{
				"name":      jobName,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"nodeName": nodeName,
			},
		},
	}

	require.NoError(t, setup.k8sClient.Create(setup.ctx, gpuJob))

	require.Eventually(t, func() bool {
		err := setup.k8sClient.Get(setup.ctx, types.NamespacedName{
			Name:      jobName,
			Namespace: namespace,
		}, gpuJob)
		return err == nil
	}, time.Second, 50*time.Millisecond)

	gpuJob.Object["status"] = map[string]any{
		"state": "Failed",
	}
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, gpuJob))

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: jobName, Namespace: namespace,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 1 {
			return false
		}
		event := setup.publisher.publishedEvents[0]
		// For namespaced resources (GPUJob), resourceInfo should have:
		// - Kind: "GPUJob"
		// - Namespace: "default"
		// - Name: jobName
		return event.nodeName == nodeName &&
			!event.isHealthy &&
			event.policy.Name == "gpu-job-failed" &&
			event.resourceInfo != nil &&
			event.resourceInfo.Kind == "GPUJob" &&
			event.resourceInfo.Namespace == namespace &&
			event.resourceInfo.Name == jobName
	}, time.Second, 50*time.Millisecond)

	setup.publisher.publishedEvents = []mockPublishedEvent{}

	require.NoError(t, setup.k8sClient.Delete(setup.ctx, gpuJob))

	result, err = setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: jobName, Namespace: namespace,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 1 {
			return false
		}
		event := setup.publisher.publishedEvents[0]
		return event.nodeName == nodeName &&
			event.isHealthy &&
			event.policy.Name == "gpu-job-failed" &&
			event.resourceInfo != nil &&
			event.resourceInfo.Kind == "GPUJob" &&
			event.resourceInfo.Name == jobName
	}, time.Second, 50*time.Millisecond)
}

func TestReconciler_CustomResourceColdStart(t *testing.T) {
	crPolicy := defaultGPUJobFailedPolicy()
	setup := setupTestWithCRD(t, []config.Policy{crPolicy}, gpuJobCRD())
	nodeName := "gpu-test-node-cold"
	jobName := "test-gpu-job-cold"
	namespace := "default"

	createNode(t, setup, nodeName, v1.ConditionTrue)

	gpuJob := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "batch.nvidia.com/v1alpha1",
			"kind":       "GPUJob",
			"metadata": map[string]any{
				"name":      jobName,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"nodeName": nodeName,
			},
		},
	}

	require.NoError(t, setup.k8sClient.Create(setup.ctx, gpuJob))

	require.Eventually(t, func() bool {
		err := setup.k8sClient.Get(setup.ctx, types.NamespacedName{
			Name:      jobName,
			Namespace: namespace,
		}, gpuJob)
		return err == nil
	}, time.Second, 50*time.Millisecond)

	gpuJob.Object["status"] = map[string]any{
		"state": "Failed",
	}
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, gpuJob))

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Name: jobName, Namespace: namespace,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 1 {
			return false
		}
		event := setup.publisher.publishedEvents[0]
		return event.nodeName == nodeName &&
			!event.isHealthy &&
			event.policy.Name == "gpu-job-failed"
	}, time.Second, 50*time.Millisecond)

	coldStartSetup := restartReconcilerWithCRD(t, setup, []config.Policy{crPolicy}, gpuJobCRD())

	require.NoError(t, coldStartSetup.k8sClient.Delete(coldStartSetup.ctx, gpuJob))

	result, err = coldStartSetup.reconciler.Reconcile(coldStartSetup.ctx, ctrl.Request{
		Name: jobName, Namespace: namespace,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		if len(coldStartSetup.publisher.publishedEvents) != 1 {
			return false
		}
		event := coldStartSetup.publisher.publishedEvents[0]
		return event.nodeName == nodeName &&
			event.isHealthy &&
			event.policy.Name == "gpu-job-failed"
	}, time.Second, 50*time.Millisecond)
}

func TestReconciler_ColdStart(t *testing.T) {
	tests := []struct {
		name              string
		postRestartAction func(*testing.T, *testSetup, string, *v1.Node)
		expectEvent       bool
		expectHealthy     bool
	}{
		{
			name: "unhealthy resource",
			postRestartAction: func(t *testing.T, s *testSetup, nodeName string, _ *v1.Node) {
				updateNodeStatus(t, s, nodeName, v1.ConditionFalse)
			},
			expectEvent: false,
		},
		{
			name: "healthy resource",
			postRestartAction: func(t *testing.T, s *testSetup, nodeName string, _ *v1.Node) {
				updateNodeStatus(t, s, nodeName, v1.ConditionTrue)
			},
			expectEvent:   true,
			expectHealthy: true,
		},
		{
			name: "deleted resource",
			postRestartAction: func(t *testing.T, s *testSetup, _ string, node *v1.Node) {
				require.NoError(t, s.k8sClient.Delete(s.ctx, node))
			},
			// When a node is deleted, we silently clean up internal state without publishing
			// a healthy event. fault-quarantine handles node deletion separately.
			expectEvent: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setup := setupTest(t)
			nodeName := "cold-start-" + strings.ReplaceAll(tt.name, " ", "-")

			node := createNode(t, setup, nodeName, v1.ConditionFalse)

			result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
				Name: nodeName,
			})
			assert.NoError(t, err)
			assert.Equal(t, ctrl.Result{}, result)

			require.Eventually(t, func() bool {
				return len(setup.publisher.publishedEvents) == 1
			}, time.Second, 50*time.Millisecond)

			coldStartSetup := restartReconciler(t, setup)

			tt.postRestartAction(t, coldStartSetup, nodeName, node)

			result, err = coldStartSetup.reconciler.Reconcile(coldStartSetup.ctx, ctrl.Request{
				Name: nodeName,
			})
			assert.NoError(t, err)
			assert.Equal(t, ctrl.Result{}, result)

			if tt.expectEvent {
				require.Eventually(t, func() bool {
					if len(coldStartSetup.publisher.publishedEvents) != 1 {
						return false
					}
					return coldStartSetup.publisher.publishedEvents[0].isHealthy == tt.expectHealthy
				}, time.Second, 50*time.Millisecond)
			} else {
				require.Never(t, func() bool {
					return len(coldStartSetup.publisher.publishedEvents) > 0
				}, 500*time.Millisecond, 50*time.Millisecond)
			}
		})
	}
}

// =============================================================================
// Pod-based policy tests
// =============================================================================

// TestReconciler_PodUnhealthyOnNode tests that an unhealthy pod triggers a health event
func TestReconciler_PodUnhealthyOnNode(t *testing.T) {
	setup := setupPodTest(t)
	nodeName := "test-node-pod-1"
	namespace := "gpu-operator"
	podName := "test-pod-1"

	// Create the node first
	createNode(t, setup, nodeName, v1.ConditionTrue)

	// Create namespace
	createNamespace(t, setup, namespace)

	// Create a pod in Pending phase (unhealthy)
	createPod(t, setup, namespace, podName, nodeName, v1.PodPending)

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Namespace: namespace, Name: podName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	// Verify health event was published
	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 1 {
			return false
		}
		event := setup.publisher.publishedEvents[0]
		return event.nodeName == nodeName &&
			!event.isHealthy &&
			event.resourceInfo != nil &&
			event.resourceInfo.Kind == "Pod" &&
			event.resourceInfo.Namespace == namespace &&
			event.resourceInfo.Name == podName
	}, time.Second, 50*time.Millisecond)
}

// TestReconciler_PodHealthyOnNode tests that a pod becoming healthy triggers a healthy event
func TestReconciler_PodHealthyOnNode(t *testing.T) {
	setup := setupPodTest(t)
	nodeName := "test-node-pod-2"
	namespace := "gpu-operator"
	podName := "test-pod-2"

	// Create the node first
	createNode(t, setup, nodeName, v1.ConditionTrue)

	// Create namespace
	createNamespace(t, setup, namespace)

	// Create a pod in Pending phase (unhealthy)
	createPod(t, setup, namespace, podName, nodeName, v1.PodPending)

	// First reconcile - should publish unhealthy event
	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Namespace: namespace, Name: podName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Eventually(t, func() bool {
		return len(setup.publisher.publishedEvents) == 1
	}, time.Second, 50*time.Millisecond)

	// Update pod to Running phase (healthy)
	updatePodPhase(t, setup, namespace, podName, v1.PodRunning)

	// Second reconcile - should publish healthy event
	result, err = setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Namespace: namespace, Name: podName,
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	// Verify healthy event was published
	require.Eventually(t, func() bool {
		if len(setup.publisher.publishedEvents) != 2 {
			return false
		}
		event := setup.publisher.publishedEvents[1]
		return event.nodeName == nodeName &&
			event.isHealthy &&
			event.resourceInfo != nil &&
			event.resourceInfo.Kind == "Pod" &&
			event.resourceInfo.Name == podName
	}, time.Second, 50*time.Millisecond)
}

func TestReconciler_PodPolicyNamespaceSkipsOtherNamespaces(t *testing.T) {
	policy := defaultPodHealthPolicy()
	policy.Resource.Namespace = "gpu-operator"
	policy.Predicate.Expression = `has(resource.spec.nodeName) && resource.spec.nodeName != "" &&
		resource.status.phase != 'Running' &&
		resource.status.phase != 'Succeeded'`

	setup := setupPodTestWithPolicies(t, []config.Policy{policy})
	nodeName := "test-node-pod-namespace"

	createNode(t, setup, nodeName, v1.ConditionTrue)
	createNamespace(t, setup, "gpu-operator")
	createNamespace(t, setup, "default")

	createPod(t, setup, "default", "default-pod", nodeName, v1.PodPending)
	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Namespace: "default", Name: "default-pod",
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)
	require.Empty(t, setup.publisher.publishedEvents)

	createPod(t, setup, "gpu-operator", "gpu-operator-pod", nodeName, v1.PodPending)
	result, err = setup.reconciler.Reconcile(setup.ctx, ctrl.Request{
		Namespace: "gpu-operator", Name: "gpu-operator-pod",
	})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)

	require.Len(t, setup.publisher.publishedEvents, 1)
	require.Equal(t, "gpu-operator", setup.publisher.publishedEvents[0].resourceInfo.Namespace)
}

type testSetup struct {
	ctx        context.Context
	k8sClient  client.Client
	reconciler *controller.ResourceReconciler
	publisher  *mockPublisher
	evaluator  *policy.Evaluator
	testEnv    *envtest.Environment
}

func defaultNodeNotReadyPolicy() config.Policy {
	return config.Policy{
		Name:    "node-not-ready",
		Enabled: true,
		Resource: config.ResourceSpec{
			Group:   "",
			Version: "v1",
			Kind:    "Node",
		},
		Predicate: config.PredicateSpec{
			Expression: `resource.status.conditions.filter(c, c.type == "Ready" && c.status == "False").size() > 0`,
		},
		HealthEvent: config.HealthEventSpec{
			ComponentClass:    "Node",
			IsFatal:           true,
			Message:           "Node is not ready",
			RecommendedAction: "CONTACT_SUPPORT",
			ErrorCode:         []string{"NODE_NOT_READY", "CONDITION_FAILED"},
		},
	}
}

func defaultGPUJobFailedPolicy() config.Policy {
	return config.Policy{
		Name:    "gpu-job-failed",
		Enabled: true,
		Resource: config.ResourceSpec{
			Group:   "batch.nvidia.com",
			Version: "v1alpha1",
			Kind:    "GPUJob",
		},
		Predicate: config.PredicateSpec{
			Expression: `has(resource.status.state) && resource.status.state == "Failed"`,
		},
		NodeAssociation: &config.AssociationSpec{
			Expression: `resource.spec.nodeName`,
		},
		HealthEvent: config.HealthEventSpec{
			ComponentClass:    "GPU",
			IsFatal:           false,
			Message:           "GPU job failed",
			RecommendedAction: "CONTACT_SUPPORT",
			ErrorCode:         []string{"GPU_JOB_FAILED"},
		},
	}
}

func setupTest(t *testing.T) *testSetup {
	t.Helper()
	return setupTestWithPolicies(t, []config.Policy{defaultNodeNotReadyPolicy()})
}

func setupTestWithPolicies(t *testing.T, policies []config.Policy) *testSetup {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	testEnv := &envtest.Environment{}
	cfg, err := testEnv.Start()
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, testEnv.Stop())
	})

	k8sClient, err := client.New(cfg, client.Options{})
	require.NoError(t, err)

	mockPub := &mockPublisher{
		publishedEvents: []mockPublishedEvent{},
	}

	celEnvironment, err := celenv.NewEnvironment(k8sClient)
	require.NoError(t, err)

	evaluator, err := policy.NewEvaluator(celEnvironment, policies)
	require.NoError(t, err)

	gvk := schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Node",
	}

	annotationMgr := annotations.NewManager(k8sClient)

	reconciler := controller.NewResourceReconciler(
		k8sClient,
		evaluator,
		mockPub,
		annotationMgr,
		policies,
		gvk,
	)

	return &testSetup{
		ctx:        ctx,
		k8sClient:  k8sClient,
		reconciler: reconciler,
		publisher:  mockPub,
		evaluator:  evaluator,
		testEnv:    testEnv,
	}
}

func setupTestWithCRD(t *testing.T, policies []config.Policy, crd *apiextensionsv1.CustomResourceDefinition) *testSetup {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	testEnv := &envtest.Environment{
		CRDs: []*apiextensionsv1.CustomResourceDefinition{crd},
	}
	cfg, err := testEnv.Start()
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, testEnv.Stop())
	})

	k8sClient, err := client.New(cfg, client.Options{})
	require.NoError(t, err)

	mockPub := &mockPublisher{
		publishedEvents: []mockPublishedEvent{},
	}

	celEnvironment, err := celenv.NewEnvironment(k8sClient)
	require.NoError(t, err)

	evaluator, err := policy.NewEvaluator(celEnvironment, policies)
	require.NoError(t, err)

	gvk := schema.GroupVersionKind{
		Group:   crd.Spec.Group,
		Version: crd.Spec.Versions[0].Name,
		Kind:    crd.Spec.Names.Kind,
	}

	annotationMgr := annotations.NewManager(k8sClient)

	reconciler := controller.NewResourceReconciler(
		k8sClient,
		evaluator,
		mockPub,
		annotationMgr,
		policies,
		gvk,
	)

	return &testSetup{
		ctx:        ctx,
		k8sClient:  k8sClient,
		reconciler: reconciler,
		publisher:  mockPub,
		evaluator:  evaluator,
		testEnv:    testEnv,
	}
}

type mockPublishedEvent struct {
	ctx          context.Context
	policy       *config.Policy
	nodeName     string
	isHealthy    bool
	resourceInfo *config.ResourceInfo
}

type mockPublisher struct {
	onPublish       func(string)
	failNode        string
	failure         error
	publishedEvents []mockPublishedEvent
}

func (m *mockPublisher) PublishHealthEvent(
	ctx context.Context,
	policy *config.Policy,
	nodeName string,
	isHealthy bool,
	resourceInfo *config.ResourceInfo,
) error {
	if m.failure != nil && m.failNode == nodeName {
		return m.failure
	}

	if m.onPublish != nil {
		m.onPublish(nodeName)
	}

	m.publishedEvents = append(m.publishedEvents, mockPublishedEvent{
		ctx:          ctx,
		policy:       policy,
		nodeName:     nodeName,
		isHealthy:    isHealthy,
		resourceInfo: resourceInfo,
	})
	return nil
}

func createNode(t *testing.T, setup *testSetup, name string, readyStatus v1.ConditionStatus) *v1.Node {
	t.Helper()

	node := &v1.Node{
		Name: name,
		Status: v1.NodeStatus{
			Conditions: []v1.NodeCondition{
				{Type: v1.NodeReady, Status: readyStatus},
			},
		},
	}
	require.NoError(t, setup.k8sClient.Create(setup.ctx, node))

	require.Eventually(t, func() bool {
		err := setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: name}, node)
		return err == nil
	}, time.Second, 50*time.Millisecond)

	return node
}

func updateNodeStatus(t *testing.T, setup *testSetup, name string, readyStatus v1.ConditionStatus) {
	t.Helper()

	node := &v1.Node{}
	require.NoError(t, setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: name}, node))

	node.Status.Conditions = []v1.NodeCondition{
		{Type: v1.NodeReady, Status: readyStatus},
	}
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, node))

	require.Eventually(t, func() bool {
		updatedNode := &v1.Node{}
		if err := setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: name}, updatedNode); err != nil {
			return false
		}
		for _, cond := range updatedNode.Status.Conditions {
			if cond.Type == v1.NodeReady && cond.Status == readyStatus {
				return true
			}
		}
		return false
	}, time.Second, 50*time.Millisecond)
}

func restartReconciler(t *testing.T, setup *testSetup) *testSetup {
	t.Helper()

	return restartReconcilerWithPolicies(t, setup, []config.Policy{defaultNodeNotReadyPolicy()})
}

func restartReconcilerWithPolicies(t *testing.T, setup *testSetup, policies []config.Policy) *testSetup {
	t.Helper()

	gvk := schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Node",
	}

	mockPub := &mockPublisher{
		publishedEvents: []mockPublishedEvent{},
	}

	annotationMgr := annotations.NewManager(setup.k8sClient)

	reconciler := controller.NewResourceReconciler(
		setup.k8sClient,
		setup.evaluator,
		mockPub,
		annotationMgr,
		policies,
		gvk,
	)

	allMatches, err := annotationMgr.LoadAllMatches(setup.ctx, setup.k8sClient)
	if err != nil {
		t.Fatalf("Failed to load state after restart: %v", err)
	}

	reconciler.RestoreState(allMatches)

	return &testSetup{
		ctx:        setup.ctx,
		k8sClient:  setup.k8sClient,
		reconciler: reconciler,
		publisher:  mockPub,
		evaluator:  setup.evaluator,
		testEnv:    setup.testEnv,
	}
}

func restartReconcilerWithCRD(t *testing.T, setup *testSetup, policies []config.Policy, crd *apiextensionsv1.CustomResourceDefinition) *testSetup {
	t.Helper()

	gvk := schema.GroupVersionKind{
		Group:   crd.Spec.Group,
		Version: crd.Spec.Versions[0].Name,
		Kind:    crd.Spec.Names.Kind,
	}

	mockPub := &mockPublisher{
		publishedEvents: []mockPublishedEvent{},
	}

	annotationMgr := annotations.NewManager(setup.k8sClient)

	reconciler := controller.NewResourceReconciler(
		setup.k8sClient,
		setup.evaluator,
		mockPub,
		annotationMgr,
		policies,
		gvk,
	)

	allMatches, err := annotationMgr.LoadMatchesByResource(setup.ctx, setup.k8sClient)
	if err != nil {
		t.Fatalf("Failed to load state after restart: %v", err)
	}

	reconciler.RestoreMatches(allMatches)

	return &testSetup{
		ctx:        setup.ctx,
		k8sClient:  setup.k8sClient,
		reconciler: reconciler,
		publisher:  mockPub,
		evaluator:  setup.evaluator,
		testEnv:    setup.testEnv,
	}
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

func gpuJobCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		Name: "gpujobs.batch.nvidia.com",
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "batch.nvidia.com",
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   "gpujobs",
				Singular: "gpujob",
				Kind:     "GPUJob",
				ListKind: "GPUJobList",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    "v1alpha1",
					Served:  true,
					Storage: true,
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type: "object",
							Properties: map[string]apiextensionsv1.JSONSchemaProps{
								"spec": {
									Type: "object",
									Properties: map[string]apiextensionsv1.JSONSchemaProps{
										"nodeName": {Type: "string"},
									},
								},
								"status": {
									Type: "object",
									Properties: map[string]apiextensionsv1.JSONSchemaProps{
										"state": {Type: "string"},
									},
								},
							},
						},
					},
					Subresources: &apiextensionsv1.CustomResourceSubresources{
						Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
					},
				},
			},
		},
	}
}

// =============================================================================
// Pod-based policy helper functions
// =============================================================================

func defaultPodHealthPolicy() config.Policy {
	return config.Policy{
		Name:    "gpu-operator-pod-health",
		Enabled: true,
		Resource: config.ResourceSpec{
			Group:   "",
			Version: "v1",
			Kind:    "Pod",
		},
		Predicate: config.PredicateSpec{
			// Pod is unhealthy if not Running or Succeeded
			Expression: `resource.metadata.namespace == 'gpu-operator' && 
				has(resource.spec.nodeName) && resource.spec.nodeName != "" &&
				resource.status.phase != 'Running' && 
				resource.status.phase != 'Succeeded'`,
		},
		NodeAssociation: &config.AssociationSpec{
			Expression: `resource.spec.nodeName`,
		},
		HealthEvent: config.HealthEventSpec{
			ComponentClass:    "Software",
			IsFatal:           true,
			Message:           "GPU Operator pod is not healthy",
			RecommendedAction: "CONTACT_SUPPORT",
			ErrorCode:         []string{"GPU_OPERATOR_POD_UNHEALTHY"},
		},
	}
}

func setupPodTest(t *testing.T) *testSetup {
	t.Helper()

	return setupPodTestWithPolicies(t, []config.Policy{defaultPodHealthPolicy()})
}

func setupPodTestWithPolicies(t *testing.T, policies []config.Policy) *testSetup {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	testEnv := &envtest.Environment{}
	cfg, err := testEnv.Start()
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, testEnv.Stop())
	})

	k8sClient, err := client.New(cfg, client.Options{})
	require.NoError(t, err)

	mockPub := &mockPublisher{
		publishedEvents: []mockPublishedEvent{},
	}

	celEnvironment, err := celenv.NewEnvironment(k8sClient)
	require.NoError(t, err)

	evaluator, err := policy.NewEvaluator(celEnvironment, policies)
	require.NoError(t, err)

	gvk := schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Pod",
	}

	annotationMgr := annotations.NewManager(k8sClient)

	reconciler := controller.NewResourceReconciler(
		k8sClient,
		evaluator,
		mockPub,
		annotationMgr,
		policies,
		gvk,
	)

	return &testSetup{
		ctx:        ctx,
		k8sClient:  k8sClient,
		reconciler: reconciler,
		publisher:  mockPub,
		evaluator:  evaluator,
		testEnv:    testEnv,
	}
}

func createNamespace(t *testing.T, setup *testSetup, name string) {
	t.Helper()

	ns := &v1.Namespace{
		Name: name,
	}
	err := setup.k8sClient.Create(setup.ctx, ns)
	if err != nil && !apierrors.IsAlreadyExists(err) {
		require.NoError(t, err)
	}
}

func createPod(t *testing.T, setup *testSetup, namespace, name, nodeName string, phase v1.PodPhase) *v1.Pod {
	t.Helper()

	pod := &v1.Pod{
		Name:      name,
		Namespace: namespace,
		Spec: v1.PodSpec{
			NodeName: nodeName,
			Containers: []v1.Container{
				{
					Name:  "test-container",
					Image: "busybox",
				},
			},
		},
	}

	require.NoError(t, setup.k8sClient.Create(setup.ctx, pod))

	// Update the pod status to set the phase
	pod.Status.Phase = phase
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, pod))

	require.Eventually(t, func() bool {
		updatedPod := &v1.Pod{}
		if err := setup.k8sClient.Get(setup.ctx, types.NamespacedName{Namespace: namespace, Name: name}, updatedPod); err != nil {
			return false
		}
		return updatedPod.Status.Phase == phase
	}, time.Second, 50*time.Millisecond)

	return pod
}

func updatePodPhase(t *testing.T, setup *testSetup, namespace, name string, phase v1.PodPhase) {
	t.Helper()

	pod := &v1.Pod{}
	require.NoError(t, setup.k8sClient.Get(setup.ctx, types.NamespacedName{Namespace: namespace, Name: name}, pod))

	pod.Status.Phase = phase
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, pod))

	require.Eventually(t, func() bool {
		updatedPod := &v1.Pod{}
		if err := setup.k8sClient.Get(setup.ctx, types.NamespacedName{Namespace: namespace, Name: name}, updatedPod); err != nil {
			return false
		}
		return updatedPod.Status.Phase == phase
	}, time.Second, 50*time.Millisecond)
}

func TestRestoreState_SavedMatches_QueuesOnlyMatchesOfEnabledPolicies(t *testing.T) {
	podGVK := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
	policies := []config.Policy{
		{Name: "pod-health", Enabled: true},
		{Name: "pod-disabled", Enabled: false},
	}

	tests := []struct {
		name      string
		matches   map[string]string
		wantQueue []types.NamespacedName
	}{
		{
			name:      "namespaced object",
			matches:   map[string]string{"pod-health/gpu-operator/operator-0": "node-a"},
			wantQueue: []types.NamespacedName{{Namespace: "gpu-operator", Name: "operator-0"}},
		},
		{
			name:      "cluster-scoped object",
			matches:   map[string]string{"pod-health/node-a": "node-a"},
			wantQueue: []types.NamespacedName{{Name: "node-a"}},
		},
		{
			name:    "disabled policy",
			matches: map[string]string{"pod-disabled/gpu-operator/operator-0": "node-a"},
		},
		{
			name:    "policy of another reconciler",
			matches: map[string]string{"node-not-ready/node-a": "node-a"},
		},
		{
			name:    "policy name is only a prefix of the key's policy",
			matches: map[string]string{"pod-health-extra/gpu-operator/operator-0": "node-a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reconciler := controller.NewResourceReconciler(nil, nil, nil, nil, policies, podGVK)

			events := reconciler.RestoreState(tt.matches)

			queued := make([]types.NamespacedName, 0, len(events))

			for _, e := range events {
				require.Equal(t, podGVK, e.Object.GetObjectKind().GroupVersionKind())
				queued = append(queued, types.NamespacedName{Namespace: e.Object.GetNamespace(), Name: e.Object.GetName()})
			}

			assert.ElementsMatch(t, tt.wantQueue, queued)
		})
	}
}

const npdRecoveryAnnotation = "recovery.nvsentinel.nvidia.com/npd-xfs-shutdown"

// npdXfsShutdownPolicy mirrors the NPDXfsShutdown policy in
// values-npd-remediation.yaml.
func npdXfsShutdownPolicy() config.Policy {
	return config.Policy{
		Name:    "NPDXfsShutdown",
		Enabled: true,
		Resource: config.ResourceSpec{
			Group:   "",
			Version: "v1",
			Kind:    "Node",
		},
		Predicate: config.PredicateSpec{
			Expression: `resource.status.conditions.exists(c, c.type == "XfsShutdown" && c.status != "False")`,
		},
		RecoveryPredicate: &config.PredicateSpec{
			Expression: `"` + npdRecoveryAnnotation + `" in resource.metadata.annotations &&
				resource.status.conditions.exists(c,
					c.type == "XfsShutdown" &&
					c.status == "False" &&
					timestamp(string(resource.metadata.annotations["` + npdRecoveryAnnotation + `"])) ==
						timestamp(c.lastTransitionTime))`,
		},
		HealthEvent: config.HealthEventSpec{
			ComponentClass:    "Node",
			IsFatal:           true,
			Message:           "NPD reported an XFS filesystem shutdown",
			RecommendedAction: "REPLACE_VM",
			ErrorCode:         []string{"NPD_XFS_SHUTDOWN"},
		},
	}
}

func setNodeCondition(
	t *testing.T,
	setup *testSetup,
	name string,
	condType v1.NodeConditionType,
	status v1.ConditionStatus,
	transitioned time.Time,
) {
	t.Helper()

	node := &v1.Node{}
	require.NoError(t, setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: name}, node))

	node.Status.Conditions = []v1.NodeCondition{
		{Type: v1.NodeReady, Status: v1.ConditionTrue},
		{Type: condType, Status: status, LastTransitionTime: metav1.NewTime(transitioned)},
	}
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, node))
}

func setNodeAnnotation(t *testing.T, setup *testSetup, name, key, value string) {
	t.Helper()

	node := &v1.Node{}
	require.NoError(t, setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: name}, node))

	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}

	node.Annotations[key] = value
	require.NoError(t, setup.k8sClient.Update(setup.ctx, node))
}

func reconcileNode(t *testing.T, setup *testSetup, name string) {
	t.Helper()

	result, err := setup.reconciler.Reconcile(setup.ctx, ctrl.Request{Name: name})
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{}, result)
}

func TestReconciler_RecoveryPredicate_HoldsMatchUntilRecoveryRequested(t *testing.T) {
	policies := []config.Policy{npdXfsShutdownPolicy()}
	setup := setupTestWithPolicies(t, policies)
	nodeName := "npd-node"
	stateKey := "NPDXfsShutdown/" + nodeName
	annotationMgr := annotations.NewManager(setup.k8sClient)
	faultAt := time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC)
	resetAt := faultAt.Add(time.Hour)

	createNode(t, setup, nodeName, v1.ConditionTrue)

	setNodeCondition(t, setup, nodeName, "XfsShutdown", v1.ConditionTrue, faultAt)
	reconcileNode(t, setup, nodeName)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.False(t, setup.publisher.publishedEvents[0].isHealthy)

	// An NPD restart resets the condition to False. The predicate stops
	// matching, but the recovery predicate does not, so the match is kept.
	setNodeCondition(t, setup, nodeName, "XfsShutdown", v1.ConditionFalse, resetAt)
	reconcileNode(t, setup, nodeName)
	require.Len(t, setup.publisher.publishedEvents, 1, "a reset condition must not publish a healthy event")

	matches, err := annotationMgr.GetMatches(setup.ctx, nodeName)
	require.NoError(t, err)
	require.Contains(t, matches, stateKey)

	// The kept match survives a monitor restart.
	setup = restartReconcilerWithPolicies(t, setup, policies)
	reconcileNode(t, setup, nodeName)
	require.Empty(t, setup.publisher.publishedEvents, "a restarted monitor must keep the match")

	// A recovery timestamp from before the reset (for example, recorded before
	// NPD transitioned the condition to False) does not recover the node.
	setNodeAnnotation(t, setup, nodeName, npdRecoveryAnnotation, faultAt.Format(time.RFC3339))
	reconcileNode(t, setup, nodeName)
	require.Empty(t, setup.publisher.publishedEvents, "a pre-reset recovery request must not publish a healthy event")

	// A skewed timestamp after the reset does not match lastTransitionTime either,
	// so workstation clock skew cannot match or pre-clear a future fault.
	setNodeAnnotation(t, setup, nodeName, npdRecoveryAnnotation, resetAt.Add(time.Minute).Format(time.RFC3339))
	reconcileNode(t, setup, nodeName)
	require.Empty(t, setup.publisher.publishedEvents, "a non-matching future timestamp must not publish a healthy event")

	// A malformed request fails the recovery predicate and keeps the match.
	errorsBefore := getCounterVecValue(t, metrics.PolicyEvaluationErrors, "NPDXfsShutdown", "recovery_predicate_error")
	setNodeAnnotation(t, setup, nodeName, npdRecoveryAnnotation, "not-a-timestamp")
	reconcileNode(t, setup, nodeName)
	require.Empty(t, setup.publisher.publishedEvents, "a malformed recovery request must not publish a healthy event")
	require.Equal(t, errorsBefore+1,
		getCounterVecValue(t, metrics.PolicyEvaluationErrors, "NPDXfsShutdown", "recovery_predicate_error"))

	// Recording the condition's exact lastTransitionTime recovers the node.
	setNodeAnnotation(t, setup, nodeName, npdRecoveryAnnotation, resetAt.Format(time.RFC3339))
	reconcileNode(t, setup, nodeName)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.True(t, setup.publisher.publishedEvents[0].isHealthy)
	require.Equal(t, nodeName, setup.publisher.publishedEvents[0].nodeName)

	matches, err = annotationMgr.GetMatches(setup.ctx, nodeName)
	require.NoError(t, err)
	require.NotContains(t, matches, stateKey)

	// A retained request does not recover a later fault after the next reset.
	setup.publisher.publishedEvents = nil
	setNodeCondition(t, setup, nodeName, "XfsShutdown", v1.ConditionTrue, resetAt.Add(2*time.Hour))
	reconcileNode(t, setup, nodeName)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.False(t, setup.publisher.publishedEvents[0].isHealthy)

	setNodeCondition(t, setup, nodeName, "XfsShutdown", v1.ConditionFalse, resetAt.Add(3*time.Hour))
	reconcileNode(t, setup, nodeName)
	require.Len(t, setup.publisher.publishedEvents, 1, "a retained recovery request must not clear a later fault")
}
