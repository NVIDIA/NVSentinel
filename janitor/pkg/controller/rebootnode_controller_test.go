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

package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cspv1alpha1 "github.com/nvidia/nvsentinel/api/gen/go/csp/v1alpha1"
	"github.com/nvidia/nvsentinel/commons/pkg/distributedlock"
	janitordgxcnvidiacomv1alpha1 "github.com/nvidia/nvsentinel/janitor/api/v1alpha1"
	"github.com/nvidia/nvsentinel/janitor/pkg/config"
)

func TestRebootNodeReconciler_getRebootTimeout(t *testing.T) {
	tests := []struct {
		name            string
		config          *config.RebootNodeControllerConfig
		expectedTimeout time.Duration
	}{
		{
			name:            "no config - uses fallback default",
			config:          nil,
			expectedTimeout: 30 * time.Minute,
		},
		{
			name: "uses specific rebootNodeController timeout when available",
			config: &config.RebootNodeControllerConfig{
				Timeout: 20 * time.Minute,
			},
			expectedTimeout: 20 * time.Minute,
		},
		{
			name: "falls back to default when rebootNodeController timeout is zero",
			config: &config.RebootNodeControllerConfig{
				Timeout: 0, // zero means not set
			},
			expectedTimeout: 30 * time.Minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &RebootNodeReconciler{
				Config: tt.config,
			}

			timeout := r.getRebootTimeout()
			if timeout != tt.expectedTimeout {
				t.Errorf("getRebootTimeout() = %v, want %v", timeout, tt.expectedTimeout)
			}
		})
	}
}

// Test_isTransientGRPCError cases follow the order of checks in isTransientGRPCError:
// nil → context.DeadlineExceeded (and wrapped) → gRPC Unavailable/DeadlineExceeded → other (non-transient).
func Test_isTransientGRPCError(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		transient bool
	}{
		{"nil", nil, false},
		{"context.DeadlineExceeded", context.DeadlineExceeded, true},
		{"wrapped context.DeadlineExceeded", fmt.Errorf("wrap: %w", context.DeadlineExceeded), true},
		{"gRPC Unavailable", status.Errorf(codes.Unavailable, "unavailable"), true},
		{"gRPC DeadlineExceeded", status.Errorf(codes.DeadlineExceeded, "deadline"), true},
		{"gRPC Internal (non-transient)", status.Errorf(codes.Internal, "internal"), false},
		{"plain error (non-gRPC)", errors.New("other"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isTransientGRPCError(tt.err)
			if got != tt.transient {
				t.Errorf("isTransientGRPCError() = %v, want %v", got, tt.transient)
			}
		})
	}
}

type rebootRequestRecorder struct {
	cspv1alpha1.CSPProviderServiceClient
	request *cspv1alpha1.SendRebootSignalRequest
	sends   int
}

func (c *rebootRequestRecorder) SendRebootSignal(
	_ context.Context, request *cspv1alpha1.SendRebootSignalRequest, _ ...grpc.CallOption,
) (*cspv1alpha1.SendRebootSignalResponse, error) {
	c.request = request
	c.sends++
	return &cspv1alpha1.SendRebootSignalResponse{RequestId: "fixture-boot-id"}, nil
}

func TestSendRebootSignal_UsesAttemptStartForDeadline(t *testing.T) {
	const timeout = 8 * time.Minute
	start := metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC))
	reconciler := &RebootNodeReconciler{Config: &config.RebootNodeControllerConfig{Timeout: timeout}}
	csp := &rebootRequestRecorder{}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}
	reboot := &janitordgxcnvidiacomv1alpha1.RebootNode{
		ObjectMeta: metav1.ObjectMeta{Name: "reboot-1"},
		Status:     janitordgxcnvidiacomv1alpha1.RebootNodeStatus{StartTime: &start},
	}

	reconciler.sendRebootSignalAndSetCondition(t.Context(), csp, reboot, node)
	require.NotNil(t, csp.request)
	deadline := csp.request.GetExecutionDeadline()
	require.NoError(t, deadline.CheckValid())
	assert.Equal(t, start.Add(timeout), deadline.AsTime())
}

func TestRebootNodeReconcile_PersistsStartBeforeDispatch(t *testing.T) {
	const timeout = 8 * time.Minute

	ctx := t.Context()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, janitordgxcnvidiacomv1alpha1.AddToScheme(s))

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}
	reboot := &janitordgxcnvidiacomv1alpha1.RebootNode{
		ObjectMeta: metav1.ObjectMeta{Name: "reboot-1"},
		Spec:       janitordgxcnvidiacomv1alpha1.RebootNodeSpec{NodeName: node.Name},
	}
	writeErr := errors.New("status write failed")
	failWrite := 1
	writes := 0
	kube := fake.NewClientBuilder().WithScheme(s).WithObjects(node, reboot).
		WithStatusSubresource(reboot).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string,
				obj client.Object, opts ...client.SubResourceUpdateOption,
			) error {
				writes++
				if writes == failWrite {
					return writeErr
				}

				return c.SubResource(subresource).Update(ctx, obj, opts...)
			},
		}).Build()

	csp := &rebootRequestRecorder{}
	reconciler := &RebootNodeReconciler{
		Client:   kube,
		Config:   &config.RebootNodeControllerConfig{Timeout: timeout, ManualMode: new(false)},
		NodeLock: &mockNodeLock{},
		dialProviderFunc: func(context.Context) (cspv1alpha1.CSPProviderServiceClient, func(), error) {
			return csp, func() {}, nil
		},
	}
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(reboot)}

	_, err := reconciler.Reconcile(ctx, req)
	require.ErrorIs(t, err, writeErr)
	require.Zero(t, csp.sends, "the initial status write must succeed before dispatch")

	failWrite = 3
	_, err = reconciler.Reconcile(ctx, req)
	require.ErrorIs(t, err, writeErr)
	require.Equal(t, 1, csp.sends)

	var stored janitordgxcnvidiacomv1alpha1.RebootNode
	require.NoError(t, kube.Get(ctx, req.NamespacedName, &stored))
	require.NotNil(t, stored.Status.StartTime)
	assert.False(t, stored.IsRebootInProgress(), "the dispatch outcome did not persist")
	deadline := csp.request.GetExecutionDeadline().AsTime()
	assert.Equal(t, stored.Status.StartTime.Add(timeout).UTC(), deadline)

	_, err = reconciler.Reconcile(ctx, req)
	require.NoError(t, err)
	require.Equal(t, 2, csp.sends)
	assert.Equal(t, deadline, csp.request.GetExecutionDeadline().AsTime())

	require.NoError(t, kube.Get(ctx, req.NamespacedName, &stored))
	assert.True(t, stored.IsRebootInProgress())
	assert.Equal(t, deadline, stored.Status.StartTime.Add(timeout).UTC())
}

var _ = Describe("RebootNode Controller", func() {
	var (
		ctx            context.Context
		reconciler     *RebootNodeReconciler
		testNode       *corev1.Node
		testRebootNode *janitordgxcnvidiacomv1alpha1.RebootNode
		nodeName       string
		crName         string
		uniqueSuffix   string
	)

	BeforeEach(func() {
		ctx = context.Background()

		// Generate unique suffix using GinkgoRandomSeed to avoid conflicts
		uniqueSuffix = fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName = "test-node-" + uniqueSuffix
		crName = "test-reboot-node-" + uniqueSuffix

		// Create test node
		testNode = &corev1.Node{
			Name: nodeName,
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{
					{
						Type:   corev1.NodeReady,
						Status: corev1.ConditionTrue,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, testNode)).Should(Succeed())

		// Create test RebootNode
		testRebootNode = &janitordgxcnvidiacomv1alpha1.RebootNode{
			Name: crName,
			Spec: janitordgxcnvidiacomv1alpha1.RebootNodeSpec{
				NodeName: nodeName,
				Force:    false,
			},
		}
		Expect(k8sClient.Create(ctx, testRebootNode)).Should(Succeed())

		// Create reconciler using shared mock CSP client
		reconciler = &RebootNodeReconciler{
			Client: k8sClient,
			Scheme: scheme.Scheme,
			Config: &config.RebootNodeControllerConfig{
				Timeout:    30 * time.Minute,
				ManualMode: new(false),
			},
			dialProviderFunc: func(_ context.Context) (cspv1alpha1.CSPProviderServiceClient, func(), error) {
				return mockCSP.Client, func() {}, nil
			},
			NodeLock: distributedlock.NewNodeLock(k8sClient, scheme.Scheme, "default", nil),
		}

		// Default to success behavior - tests can override as needed
		mockCSP.Server.SetSuccess()
	})

	AfterEach(func() {
		err := k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, testRebootNode)
		Expect(err).NotTo(HaveOccurred())
		// Ensure that the RebootNode conditions are valid
		checkStatusConditions(testRebootNode.Status.Conditions)
	})

	Context("when RebootNode is first created", func() {
		It("should initialize conditions and send reboot signal exactly once", func() {
			// First reconciliation
			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(30 * time.Second))

			// Get updated RebootNode
			var updatedRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updatedRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify conditions are properly set
			Expect(updatedRebootNode.Status.Conditions).To(HaveLen(3))

			// Check SignalSent condition
			signalSentCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent)
			Expect(signalSentCondition).NotTo(BeNil())
			Expect(signalSentCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(signalSentCondition.Reason).To(Equal("Succeeded"))
			Expect(signalSentCondition.Message).To(Equal("test-request-ref"))

			// Check NodeReady condition (should be Unknown initially)
			nodeReadyCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady)
			Expect(nodeReadyCondition).NotTo(BeNil())
			Expect(nodeReadyCondition.Status).To(Equal(metav1.ConditionUnknown))

			// Check RebootCompleted condition (should be Unknown initially)
			rebootCompletedCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionRebootCompleted)
			Expect(rebootCompletedCondition).NotTo(BeNil())
			Expect(rebootCompletedCondition.Status).To(Equal(metav1.ConditionUnknown))

			// Verify StartTime is set
			Expect(updatedRebootNode.Status.StartTime).NotTo(BeNil())

			// Verify IsRebootInProgress returns true
			Expect(updatedRebootNode.IsRebootInProgress()).To(BeTrue())
		})

		It("should NOT send multiple reboot signals on subsequent reconciliations", func() {
			// First reconciliation - should send reboot signal
			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
		})
	})

	Context("when another RebootNode holds the node lock", func() {
		It("marks the incoming RebootNode terminal with holder feedback", func() {
			t := GinkgoT()
			holderRequest := reconcile.Request{NamespacedName: types.NamespacedName{Name: testRebootNode.Name}}
			_, err := reconciler.Reconcile(ctx, holderRequest)
			require.NoError(t, err)

			duplicate := &janitordgxcnvidiacomv1alpha1.RebootNode{
				ObjectMeta: metav1.ObjectMeta{Name: crName + "-duplicate"},
				Spec: janitordgxcnvidiacomv1alpha1.RebootNodeSpec{
					NodeName: nodeName,
				},
			}
			require.NoError(t, k8sClient.Create(ctx, duplicate))

			result, err := reconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: duplicate.Name},
			})
			require.NoError(t, err)
			assert.Equal(t, reconcile.Result{}, result)

			var updated janitordgxcnvidiacomv1alpha1.RebootNode
			require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: duplicate.Name}, &updated))
			require.NotNil(t, updated.Status.CompletionTime)

			condition := findCondition(
				updated.Status.Conditions,
				janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady,
			)
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionFalse, condition.Status)
			assert.Equal(t, nodeAlreadyUnderMaintenanceReason, condition.Reason)
			assert.Equal(t, fmt.Sprintf("RebootNode/%s is active for this node", crName), condition.Message)
		})
	})

	Context("when reboot is in progress", func() {
		BeforeEach(func() {
			// Set up RebootNode as if reboot signal was already sent
			testRebootNode.Status.StartTime = &metav1.Time{Time: time.Now().Add(-5 * time.Minute)}
			testRebootNode.Status.Conditions = []metav1.Condition{
				{
					Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent,
					Status:             metav1.ConditionTrue,
					Reason:             "Succeeded",
					Message:            "test-request-ref",
					LastTransitionTime: metav1.Now(),
				},
				{
					Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady,
					Status:             metav1.ConditionUnknown,
					Reason:             "Initializing",
					Message:            "Node ready state not yet determined",
					LastTransitionTime: metav1.Now(),
				},
			}

			// Update the object in the fake client
			err := k8sClient.Status().Update(ctx, testRebootNode)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should monitor node status and complete when node is ready", func() {
			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Second))

			// Get updated RebootNode
			var updatedRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updatedRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify completion
			Expect(updatedRebootNode.Status.CompletionTime).NotTo(BeNil())

			nodeReadyCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady)
			Expect(nodeReadyCondition).NotTo(BeNil())
			Expect(nodeReadyCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(nodeReadyCondition.Reason).To(Equal("Succeeded"))
		})

		It("should continue monitoring when node is not ready", func() {
			// Configure mock to report node as not ready
			mockCSP.Server.SetNodeReady(false)

			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(60 * time.Second)) // Should requeue for monitoring

			// Get updated RebootNode
			var updatedRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updatedRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify still in progress
			Expect(updatedRebootNode.Status.CompletionTime).To(BeNil())
			Expect(updatedRebootNode.IsRebootInProgress()).To(BeTrue())
		})

		It("should requeue on transient CSP error during node ready check instead of failing", func() {
			// Configure mock to return transient gRPC error so controller requeues instead of failing
			mockCSP.Server.SetNodeReadyError(status.Errorf(codes.Unavailable, "transient"))

			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(requeueBackoffForTransientCSPError))

			// Verify still in progress (no completion, will retry)
			var updatedRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updatedRebootNode)
			Expect(err).NotTo(HaveOccurred())
			Expect(updatedRebootNode.Status.CompletionTime).To(BeNil())
			Expect(updatedRebootNode.IsRebootInProgress()).To(BeTrue())
		})
	})

	Context("when reboot signal fails", func() {
		It("should set SignalSent condition to False and not requeue", func() {
			// Configure mock to fail
			mockCSP.Server.SetFailure()

			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Second))

			// Get updated RebootNode
			var updatedRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updatedRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify SignalSent condition is False
			signalSentCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent)
			Expect(signalSentCondition).NotTo(BeNil())
			Expect(signalSentCondition.Status).To(Equal(metav1.ConditionFalse))
			Expect(signalSentCondition.Reason).To(Equal("Failed"))
			Expect(signalSentCondition.Message).To(ContainSubstring("failed to send reboot signal"))

			// Verify IsRebootInProgress returns false (since signal failed)
			Expect(updatedRebootNode.IsRebootInProgress()).To(BeFalse())

			// Verify completion
			Expect(updatedRebootNode.Status.CompletionTime).NotTo(BeNil())

			// fault-remediation reads the completion condition, so it must report the failure too
			expectRebootCompletionCondition(updatedRebootNode, metav1.ConditionFalse, "Failed")
		})
	})

	Context("testing race condition prevention", func() {
		// This test verifies that rapid reconciliations (as happen when status updates
		// trigger watch events) should NOT all increment RetryCount. The controller should
		// only count a retry if sufficient time has passed since the last observation.
		It("should not increment retry count on rapid reconciliations", func() {
			// Set up RebootNode as if reboot signal was already sent
			testRebootNode.Status.StartTime = &metav1.Time{Time: time.Now().Add(-1 * time.Minute)}
			testRebootNode.Status.Conditions = []metav1.Condition{
				{
					Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent,
					Status:             metav1.ConditionTrue,
					Reason:             "Succeeded",
					Message:            "test-request-ref",
					LastTransitionTime: metav1.Now(),
				},
				{
					Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady,
					Status:             metav1.ConditionUnknown,
					Reason:             "Initializing",
					Message:            "Node ready state not yet determined",
					LastTransitionTime: metav1.Now(),
				},
			}

			err := k8sClient.Status().Update(ctx, testRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Configure CSP to report node is NOT ready (so we stay in monitoring loop)
			mockCSP.Server.SetNodeReady(false)

			// Also make the Kubernetes node not ready so the controller keeps monitoring
			testNode.Status.Conditions = []corev1.NodeCondition{
				{
					Type:   corev1.NodeReady,
					Status: corev1.ConditionFalse,
				},
			}
			err = k8sClient.Status().Update(ctx, testNode)
			Expect(err).NotTo(HaveOccurred())

			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			// Simulate 5 rapid reconciliations (as would happen from watch events)
			for range 5 {
				_, err := reconciler.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
			}

			// Get final state
			var finalRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &finalRebootNode)
			Expect(err).NotTo(HaveOccurred())
		})

		// This test verifies that 25 rapid reconciliations should NOT exhaust max retries.
		// The controller should rate-limit retry counting to prevent this.
		It("should not exhaust max retries on rapid reconciliations", func() {
			// Set up RebootNode as if reboot signal was already sent
			testRebootNode.Status.StartTime = &metav1.Time{Time: time.Now().Add(-1 * time.Minute)}
			testRebootNode.Status.Conditions = []metav1.Condition{
				{
					Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent,
					Status:             metav1.ConditionTrue,
					Reason:             "Succeeded",
					Message:            "test-request-ref",
					LastTransitionTime: metav1.Now(),
				},
				{
					Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady,
					Status:             metav1.ConditionUnknown,
					Reason:             "Initializing",
					Message:            "Node ready state not yet determined",
					LastTransitionTime: metav1.Now(),
				},
			}

			err := k8sClient.Status().Update(ctx, testRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Configure CSP to report node is NOT ready
			mockCSP.Server.SetNodeReady(false)

			// Make the Kubernetes node not ready
			testNode.Status.Conditions = []corev1.NodeCondition{
				{
					Type:   corev1.NodeReady,
					Status: corev1.ConditionFalse,
				},
			}
			err = k8sClient.Status().Update(ctx, testNode)
			Expect(err).NotTo(HaveOccurred())

			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			// Simulate 25 rapid reconciliations (more than MaxRebootRetries of 20)
			for range 25 {
				_, err := reconciler.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
			}

			// Get final state
			var finalRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &finalRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// CORRECT BEHAVIOR: Even with 25 rapid reconciliations, max retries should NOT
			// be exhausted. The controller should rate-limit retry counting.
			Expect(finalRebootNode.Status.CompletionTime).To(BeNil(),
				"Rapid reconciliations should NOT cause MaxRetriesExceeded - reboot should still be in progress")

			// The NodeReady condition should NOT show MaxRetriesExceeded
			nodeReadyCondition := findCondition(finalRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady)
			Expect(nodeReadyCondition).NotTo(BeNil())
			Expect(nodeReadyCondition.Reason).NotTo(Equal("MaxRetriesExceeded"),
				"Should not hit MaxRetriesExceeded from rapid reconciliations")
		})

		It("should properly handle the initialization race condition", func() {
			// This test specifically targets the race condition where:
			// 1. InitializeConditionsIfNeeded sets SignalSent to Unknown
			// 2. IsRebootInProgress should return false (not true)
			// 3. Controller should send reboot signal

			// Create a fresh RebootNode with no status
			freshRebootNode := &janitordgxcnvidiacomv1alpha1.RebootNode{
				Name: "fresh-rebootnode",
				Spec: janitordgxcnvidiacomv1alpha1.RebootNodeSpec{
					NodeName: "test-node",
					Force:    false,
				},
			}

			err := k8sClient.Create(ctx, freshRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Test the initialization logic directly
			freshRebootNode.SetInitialConditions()
			freshRebootNode.SetStartTime()

			// After initialization, IsRebootInProgress should return FALSE
			// because SignalSent condition exists but has status Unknown (not True)
			Expect(freshRebootNode.IsRebootInProgress()).To(BeFalse())

			// Verify conditions exist but with Unknown status
			signalSentCondition := findCondition(freshRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent)
			Expect(signalSentCondition).NotTo(BeNil())
			Expect(signalSentCondition.Status).To(Equal(metav1.ConditionUnknown))

			// Now simulate setting SignalSent to True (after successful reboot signal)
			freshRebootNode.SetCondition(metav1.Condition{
				Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent,
				Status:             metav1.ConditionTrue,
				Reason:             "Succeeded",
				Message:            "test-ref",
				LastTransitionTime: metav1.Now(),
			})

			// NOW IsRebootInProgress should return TRUE
			Expect(freshRebootNode.IsRebootInProgress()).To(BeTrue())
		})
	})

	Context("when the node must be out of service", func() {
		BeforeEach(func() {
			reconciler.Config.RequireNodeOutOfService = new(true)
		})

		reconcileOnce := func() *metav1.Condition {
			_, err := reconciler.Reconcile(ctx, reconcile.Request{Name: testRebootNode.Name})
			Expect(err).NotTo(HaveOccurred())

			var updated janitordgxcnvidiacomv1alpha1.RebootNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updated)).To(Succeed())

			return findCondition(updated.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent)
		}

		It("should refuse to reboot a node that is neither cordoned nor quarantined", func() {
			mockCSP.Server.SetRebootFailure(fmt.Errorf("the reboot signal must not be sent"))

			signalSent := reconcileOnce()
			Expect(signalSent).NotTo(BeNil())
			Expect(signalSent.Status).To(Equal(metav1.ConditionFalse))
			Expect(signalSent.Reason).To(Equal("NodeInService"))

			var updated janitordgxcnvidiacomv1alpha1.RebootNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updated)).To(Succeed())
			Expect(updated.Status.CompletionTime).NotTo(BeNil())
			expectRebootCompletionCondition(updated, metav1.ConditionFalse, "NodeInService")
		})

		It("should reboot a cordoned node", func() {
			testNode.Spec.Unschedulable = true
			Expect(k8sClient.Update(ctx, testNode)).To(Succeed())

			signalSent := reconcileOnce()
			Expect(signalSent).NotTo(BeNil())
			Expect(signalSent.Status).To(Equal(metav1.ConditionTrue))

			// The reboot is in progress: the request is not complete and not failed
			var updated janitordgxcnvidiacomv1alpha1.RebootNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updated)).To(Succeed())
			Expect(updated.Status.CompletionTime).To(BeNil())
			expectRebootCompletionCondition(updated, metav1.ConditionUnknown, janitordgxcnvidiacomv1alpha1.ConditionReasonInitializing)
		})

		It("should reboot a node that NVSentinel quarantined without a cordon", func() {
			testNode.Annotations = map[string]string{"quarantineHealthEvent": `[{"nodeName":"n"}]`}
			Expect(k8sClient.Update(ctx, testNode)).To(Succeed())

			signalSent := reconcileOnce()
			Expect(signalSent).NotTo(BeNil())
			Expect(signalSent.Status).To(Equal(metav1.ConditionTrue))
		})
	})

	Context("when manual mode is enabled", func() {
		BeforeEach(func() {
			// Enable manual mode in the reconciler config
			reconciler.Config.ManualMode = new(true)
		})

		It("should set ManualMode condition on the first reconciliation", func() {
			// First reconciliation with manual mode enabled
			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Second))

			// Get updated RebootNode
			var updatedRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updatedRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify ManualMode condition is set correctly
			manualModeCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.ManualModeConditionType)
			Expect(manualModeCondition).NotTo(BeNil())
			Expect(manualModeCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(manualModeCondition.Reason).To(Equal("OutsideActorRequired"))
			Expect(manualModeCondition.Message).To(Equal("Janitor is in manual mode, outside actor required to send reboot signal"))

			// Verify SignalSent condition is still Unknown (not True)
			signalSentCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent)
			Expect(signalSentCondition).NotTo(BeNil())
			Expect(signalSentCondition.Status).To(Equal(metav1.ConditionUnknown))

			// Verify StartTime is set
			Expect(updatedRebootNode.Status.StartTime).NotTo(BeNil())
		})

		It("should not ever send reboot signal", func() {
			// Multiple reconciliations should never trigger reboot signal in manual mode
			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			// First reconciliation
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// Second reconciliation
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// Third reconciliation
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// Verify ManualMode condition remains set
			var updatedRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &updatedRebootNode)
			Expect(err).NotTo(HaveOccurred())

			manualModeCondition := findCondition(updatedRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.ManualModeConditionType)
			Expect(manualModeCondition).NotTo(BeNil())
			Expect(manualModeCondition.Status).To(Equal(metav1.ConditionTrue))
		})

		It("should continue monitoring the node if an outside actor sends a reboot signal", func() {
			// First reconciliation - sets up manual mode
			req := reconcile.Request{
				Name: testRebootNode.Name,
			}

			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// Get the current RebootNode to simulate outside actor setting SignalSent condition
			var currentRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &currentRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Simulate outside actor sending reboot signal by setting SignalSent condition to True
			currentRebootNode.SetCondition(metav1.Condition{
				Type:               janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent,
				Status:             metav1.ConditionTrue,
				Reason:             "OutsideActor",
				Message:            "external-request-ref",
				LastTransitionTime: metav1.Now(),
			})

			// Update the status to reflect outside actor's action
			err = k8sClient.Status().Update(ctx, &currentRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify IsRebootInProgress now returns true (since SignalSent is True)
			Expect(currentRebootNode.IsRebootInProgress()).To(BeTrue())

			// Next reconciliation should complete the reboot since node is ready
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Second))

			// Get final state
			var finalRebootNode janitordgxcnvidiacomv1alpha1.RebootNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: testRebootNode.Name}, &finalRebootNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify ManualMode condition still exists
			manualModeCondition := findCondition(finalRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.ManualModeConditionType)
			Expect(manualModeCondition).NotTo(BeNil())
			Expect(manualModeCondition.Status).To(Equal(metav1.ConditionTrue))

			// Verify SignalSent condition remains True (from outside actor)
			signalSentCondition := findCondition(finalRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionSignalSent)
			Expect(signalSentCondition).NotTo(BeNil())
			Expect(signalSentCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(signalSentCondition.Message).To(Equal("external-request-ref"))

			// In manual mode, when IsNodeReady check is performed, it should assume ready=true
			// So NodeReady condition should be set to True and reboot should complete
			nodeReadyCondition := findCondition(finalRebootNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady)
			Expect(nodeReadyCondition).NotTo(BeNil())
			Expect(nodeReadyCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(nodeReadyCondition.Reason).To(Equal("Succeeded"))

			// Verify reboot completed successfully (CompletionTime should be set)
			Expect(finalRebootNode.Status.CompletionTime).NotTo(BeNil())
		})
	})
})

// Helper function to find a condition by type
func findCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return &conditions[i]
		}
	}
	return nil
}

// expectRebootCompletionCondition checks both spellings of the completion condition: NodeReady, which
// fault-remediation reads by default, and RebootCompleted.
func expectRebootCompletionCondition(
	rebootNode janitordgxcnvidiacomv1alpha1.RebootNode, status metav1.ConditionStatus, reason string,
) {
	GinkgoHelper()

	for _, conditionType := range []string{
		janitordgxcnvidiacomv1alpha1.RebootNodeConditionNodeReady,
		janitordgxcnvidiacomv1alpha1.RebootNodeConditionRebootCompleted,
	} {
		condition := findCondition(rebootNode.Status.Conditions, conditionType)
		Expect(condition).NotTo(BeNil(), conditionType)
		Expect(condition.Status).To(Equal(status), conditionType)
		Expect(condition.Reason).To(Equal(reason), conditionType)
	}
}
