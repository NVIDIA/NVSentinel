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
	"fmt"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cspv1alpha1 "github.com/nvidia/nvsentinel/api/gen/go/csp/v1alpha1"
	janitordgxcnvidiacomv1alpha1 "github.com/nvidia/nvsentinel/janitor/api/v1alpha1"
	"github.com/nvidia/nvsentinel/janitor/pkg/config"
	"github.com/nvidia/nvsentinel/commons/pkg/distributedlock"
)

// terminateNodeListCounter counts the TerminateNode lists that go through it.
type terminateNodeListCounter struct {
	client.Client
	lists *atomic.Int32
}

func (c terminateNodeListCounter) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*janitordgxcnvidiacomv1alpha1.TerminateNodeList); ok {
		c.lists.Add(1)
	}

	return c.Client.List(ctx, list, opts...)
}

var _ = Describe("TerminateNodeReconciler", func() {
	const (
		timeout  = time.Second * 30
		interval = time.Second * 1
	)

	var (
		ctx           context.Context
		terminateNode *janitordgxcnvidiacomv1alpha1.TerminateNode
		node          *corev1.Node
		reconciler    *TerminateNodeReconciler
		nodeName      string
		crName        string
		uniqueSuffix  string
	)

	BeforeEach(func() {
		ctx = context.Background()

		// Generate unique suffix using GinkgoRandomSeed to avoid conflicts
		uniqueSuffix = fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName = "test-node-" + uniqueSuffix
		crName = "test-terminate-node-" + uniqueSuffix

		// Create a test node
		node = &corev1.Node{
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
		Expect(k8sClient.Create(ctx, node)).Should(Succeed())

		// Create a test TerminateNode resource
		terminateNode = &janitordgxcnvidiacomv1alpha1.TerminateNode{
			Name: crName,
			Spec: janitordgxcnvidiacomv1alpha1.TerminateNodeSpec{
				NodeName: nodeName,
				Force:    false,
			},
		}
		Expect(k8sClient.Create(ctx, terminateNode)).Should(Succeed())

		// Create the reconciler with the shared mock CSP client
		reconciler = &TerminateNodeReconciler{
			Client: k8sClient,
			Scheme: scheme.Scheme,
			Config: &config.TerminateNodeControllerConfig{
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
		err := k8sClient.Get(ctx, types.NamespacedName{Name: crName}, terminateNode)
		Expect(err).NotTo(HaveOccurred())
		// Ensure that the TerminateNode conditions are valid
		checkStatusConditions(terminateNode.Status.Conditions)
	})

	Context("When creating a new TerminateNode resource", func() {
		It("Should set the start time", func() {
			// Trigger initial reconciliation to set start time
			_, err := reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				return updatedTerminateNode.Status.StartTime != nil
			}, timeout, interval).Should(BeTrue())
		})
	})

	Context("When the node must be out of service", func() {
		BeforeEach(func() {
			reconciler.Config.RequireNodeOutOfService = new(true)
		})

		reconcileOnce := func() (*metav1.Condition, *metav1.Time) {
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: crName}})
			Expect(err).NotTo(HaveOccurred())

			var updated janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &updated)).To(Succeed())

			return meta.FindStatusCondition(updated.Status.Conditions,
				janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent), updated.Status.CompletionTime
		}

		It("Should refuse to terminate a node that is neither cordoned nor quarantined", func() {
			mockCSP.Server.SetTerminateFailure(fmt.Errorf("the terminate signal must not be sent"))

			signalSent, completionTime := reconcileOnce()
			Expect(signalSent).NotTo(BeNil())
			Expect(signalSent.Status).To(Equal(metav1.ConditionFalse))
			Expect(signalSent.Reason).To(Equal("NodeInService"))
			Expect(completionTime).NotTo(BeNil())

			// fault-remediation reads NodeTerminated, so it must report the refusal too
			nodeTerminated := fetchNodeTerminatedCondition(crName)
			Expect(nodeTerminated.Status).To(Equal(metav1.ConditionFalse))
			Expect(nodeTerminated.Reason).To(Equal("NodeInService"))
		})

		It("Should terminate a cordoned node", func() {
			node.Spec.Unschedulable = true
			Expect(k8sClient.Update(ctx, node)).To(Succeed())

			signalSent, completionTime := reconcileOnce()
			Expect(signalSent).NotTo(BeNil())
			Expect(signalSent.Status).To(Equal(metav1.ConditionTrue))

			// The termination is in progress: the request is not complete and not failed
			Expect(completionTime).To(BeNil())
			Expect(fetchNodeTerminatedCondition(crName).Status).To(Equal(metav1.ConditionUnknown))
		})

		It("Should terminate a node that NVSentinel quarantined without a cordon", func() {
			node.Annotations = map[string]string{"quarantineHealthEvent": `[{"nodeName":"n"}]`}
			Expect(k8sClient.Update(ctx, node)).To(Succeed())

			signalSent, _ := reconcileOnce()
			Expect(signalSent).NotTo(BeNil())
			Expect(signalSent.Status).To(Equal(metav1.ConditionTrue))
		})
	})

	Context("When another TerminateNode holds the node lock", func() {
		It("Should mark the incoming TerminateNode terminal with holder feedback", func() {
			_, err := reconciler.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: crName},
			})
			Expect(err).NotTo(HaveOccurred())

			duplicate := &janitordgxcnvidiacomv1alpha1.TerminateNode{
				ObjectMeta: metav1.ObjectMeta{Name: crName + "-duplicate"},
				Spec: janitordgxcnvidiacomv1alpha1.TerminateNodeSpec{
					NodeName: nodeName,
				},
			}
			Expect(k8sClient.Create(ctx, duplicate)).To(Succeed())

			result, err := reconciler.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: duplicate.Name},
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(ctrl.Result{}))

			var updated janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: duplicate.Name}, &updated)).To(Succeed())
			Expect(updated.Status.CompletionTime).NotTo(BeNil())

			condition := findTerminateCondition(
				updated.Status.Conditions,
				janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated,
			)
			Expect(condition).NotTo(BeNil())
			Expect(condition.Status).To(Equal(metav1.ConditionFalse))
			Expect(condition.Reason).To(Equal(nodeAlreadyUnderMaintenanceReason))
			Expect(condition.Message).To(Equal(fmt.Sprintf("TerminateNode/%s is active for this node", crName)))
		})
	})

	Context("When sending terminate signal", func() {
		It("Should successfully send terminate signal and update condition", func() {
			// Trigger initial reconciliation to set start time
			_, err := reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				return updatedTerminateNode.Status.StartTime != nil
			}, timeout, interval).Should(BeTrue())

			// Trigger reconciliation again to send terminate signal
			_, err = reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			// Verify condition was updated
			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				for _, condition := range updatedTerminateNode.Status.Conditions {
					if condition.Type == "SignalSent" && condition.Status == metav1.ConditionTrue {
						return true
					}
				}
				return false
			}, timeout, interval).Should(BeTrue())
		})

		It("Should fail to send terminate signal and update condition", func() {
			// Configure mock to fail
			mockCSP.Server.SetFailure()

			_, err := reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			// Verify condition was updated
			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				if updatedTerminateNode.Status.CompletionTime == nil {
					return false
				}
				for _, condition := range updatedTerminateNode.Status.Conditions {
					if condition.Type == "SignalSent" && condition.Status == metav1.ConditionFalse {
						return true
					}
				}
				return false
			}, timeout, interval).Should(BeTrue())

			// fault-remediation reads NodeTerminated, so it must report the failure too
			nodeTerminated := fetchNodeTerminatedCondition(crName)
			Expect(nodeTerminated.Status).To(Equal(metav1.ConditionFalse))
			Expect(nodeTerminated.Reason).To(Equal("Failed"))
		})
	})

	Context("When the terminate rate limit is reached", func() {
		var secondCRName string

		signalSent := func(name string) *metav1.Condition {
			var tn janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name}, &tn)).To(Succeed())

			return meta.FindStatusCondition(tn.Status.Conditions, janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent)
		}

		reconcileToSignal := func(name string) {
			Eventually(func() metav1.ConditionStatus {
				_, err := reconciler.Reconcile(ctx, ctrl.Request{Name: name})
				Expect(err).NotTo(HaveOccurred())

				if condition := signalSent(name); condition != nil {
					return condition.Status
				}

				return metav1.ConditionUnknown
			}, timeout, interval).Should(Equal(metav1.ConditionTrue))
		}

		BeforeEach(func() {
			secondNodeName := nodeName + "-second"
			secondCRName = crName + "-second"
			Expect(k8sClient.Create(ctx, &corev1.Node{
				Name:   secondNodeName,
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
			})).To(Succeed())
			Expect(k8sClient.Create(ctx, &janitordgxcnvidiacomv1alpha1.TerminateNode{
				Name: secondCRName,
				Spec: janitordgxcnvidiacomv1alpha1.TerminateNodeSpec{NodeName: secondNodeName},
			})).To(Succeed())
		})

		It("Should send the first terminate signal and hold the next one without failing it", func() {
			// Other specs leave sent TerminateNodes behind: allow exactly one more signal.
			recorded, err := reconciler.recentTerminateSignals(ctx, time.Now().Add(-time.Hour))
			Expect(err).NotTo(HaveOccurred())
			reconciler.Config.RateLimit = config.TerminateRateLimitConfig{MaxTerminations: len(recorded) + 1, Window: time.Hour}

			reconcileToSignal(crName)

			result, err := reconciler.Reconcile(ctx, ctrl.Request{Name: secondCRName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeNumerically(">", 50*time.Minute))

			var held janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: secondCRName}, &held)).To(Succeed())
			condition := meta.FindStatusCondition(held.Status.Conditions, janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent)
			Expect(condition).NotTo(BeNil())
			Expect(condition.Status).To(Equal(metav1.ConditionUnknown))
			Expect(condition.Reason).To(Equal(conditionReasonRateLimited))
			Expect(held.Status.CompletionTime).To(BeNil(), "a held request has not failed")
			checkStatusConditions(held.Status.Conditions)
		})

		It("Should list the TerminateNodes once, from the API server, when the limit is first used", func() {
			recorded, err := reconciler.recentTerminateSignals(ctx, time.Now().Add(-time.Hour))
			Expect(err).NotTo(HaveOccurred())
			reconciler.Config.RateLimit = config.TerminateRateLimitConfig{MaxTerminations: len(recorded) + 1, Window: time.Hour}

			var apiReaderLists, cachedLists atomic.Int32

			reconciler.APIReader = terminateNodeListCounter{Client: k8sClient, lists: &apiReaderLists}
			reconciler.Client = terminateNodeListCounter{Client: k8sClient, lists: &cachedLists}

			reconcileToSignal(crName)

			for range 3 {
				_, err := reconciler.Reconcile(ctx, ctrl.Request{Name: secondCRName})
				Expect(err).NotTo(HaveOccurred())
			}

			Expect(signalSent(secondCRName).Reason).To(Equal(conditionReasonRateLimited))
			Expect(apiReaderLists.Load()).To(Equal(int32(1)), "the limit is seeded once, then counts in memory")
			Expect(cachedLists.Load()).To(BeZero(), "the seed reads the API server, not the cache")
		})

		It("Should count a TerminateNode recreated under the same name as a new request", func() {
			recorded, err := reconciler.recentTerminateSignals(ctx, time.Now().Add(-time.Hour))
			Expect(err).NotTo(HaveOccurred())
			reconciler.Config.RateLimit = config.TerminateRateLimitConfig{MaxTerminations: len(recorded) + 1, Window: time.Hour}

			reconcileToSignal(crName)

			// The request is deleted, and a new one under the same name asks to terminate another node.
			var first janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &first)).To(Succeed())
			Expect(k8sClient.Delete(ctx, &first)).To(Succeed())
			Eventually(func() bool {
				err := k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &janitordgxcnvidiacomv1alpha1.TerminateNode{})
				return apierrors.IsNotFound(err)
			}, timeout, interval).Should(BeTrue())
			Expect(k8sClient.Create(ctx, &janitordgxcnvidiacomv1alpha1.TerminateNode{
				Name: crName,
				Spec: janitordgxcnvidiacomv1alpha1.TerminateNodeSpec{NodeName: nodeName + "-second"},
			})).To(Succeed())

			result, err := reconciler.Reconcile(ctx, ctrl.Request{Name: crName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeNumerically(">", 50*time.Minute))
			Expect(signalSent(crName).Reason).To(Equal(conditionReasonRateLimited),
				"the deleted request's signal still counts, and the new object takes its own slot")
		})

		It("Should send the held terminate signal once the first one leaves the window", func() {
			const window = 3 * time.Second

			// Start from a quiet window, so that only this spec's signals count.
			Eventually(func() int {
				recorded, err := reconciler.recentTerminateSignals(ctx, time.Now().Add(-window))
				Expect(err).NotTo(HaveOccurred())

				return len(recorded)
			}, timeout, interval).Should(BeZero())
			reconciler.Config.RateLimit = config.TerminateRateLimitConfig{MaxTerminations: 1, Window: window}

			reconcileToSignal(crName)

			result, err := reconciler.Reconcile(ctx, ctrl.Request{Name: secondCRName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeNumerically(">", 0))
			Expect(signalSent(secondCRName).Reason).To(Equal(conditionReasonRateLimited))

			time.Sleep(result.RequeueAfter)
			reconcileToSignal(secondCRName)
		})
	})

	Context("When a terminate signal was sent after the request waited", func() {
		backdate := func(startedAgo, sentAgo time.Duration) {
			var tn janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &tn)).To(Succeed())

			tn.Status.StartTime = &metav1.Time{Time: time.Now().Add(-startedAgo)}
			for i := range tn.Status.Conditions {
				if tn.Status.Conditions[i].Type == janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent {
					tn.Status.Conditions[i].LastTransitionTime = metav1.Time{Time: time.Now().Add(-sentAgo)}
				}
			}

			Expect(k8sClient.Status().Update(ctx, &tn)).To(Succeed())
		}

		sendSignal := func() {
			Eventually(func() bool {
				_, err := reconciler.Reconcile(ctx, ctrl.Request{Name: crName})
				Expect(err).NotTo(HaveOccurred())

				var tn janitordgxcnvidiacomv1alpha1.TerminateNode
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &tn)).To(Succeed())

				return tn.IsTerminateInProgress()
			}, timeout, interval).Should(BeTrue())
		}

		It("Should time the terminate from the signal, not from the start of the request", func() {
			reconciler.Config.Timeout = 30 * time.Minute
			sendSignal()
			backdate(2*time.Hour, time.Minute)

			result, err := reconciler.Reconcile(ctx, ctrl.Request{Name: crName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(30 * time.Second))

			var tn janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &tn)).To(Succeed())
			Expect(tn.Status.CompletionTime).To(BeNil(), "the signal is a minute old, within the timeout")
		})

		It("Should time out a terminate whose signal is older than the timeout", func() {
			reconciler.Config.Timeout = 30 * time.Minute
			sendSignal()
			backdate(2*time.Hour, time.Hour)

			_, err := reconciler.Reconcile(ctx, ctrl.Request{Name: crName})
			Expect(err).NotTo(HaveOccurred())

			var tn janitordgxcnvidiacomv1alpha1.TerminateNode
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &tn)).To(Succeed())
			Expect(tn.Status.CompletionTime).NotTo(BeNil())
			terminated := meta.FindStatusCondition(tn.Status.Conditions, janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated)
			Expect(terminated).NotTo(BeNil())
			Expect(terminated.Reason).To(Equal("Timeout"))
		})
	})

	Context("When node is not ready", func() {
		It("Should delete the node", func() {
			// Trigger initial reconciliation to set start time
			_, err := reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				return updatedTerminateNode.Status.StartTime != nil
			}, timeout, interval).Should(BeTrue())

			// Trigger reconciliation to send terminate signal
			_, err = reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				for _, condition := range updatedTerminateNode.Status.Conditions {
					if condition.Type == "SignalSent" && condition.Status == metav1.ConditionTrue {
						return true
					}
				}
				return false
			}, timeout, interval).Should(BeTrue())

			// Update node to not ready using Status() subresource
			node.Status.Conditions[0].Status = corev1.ConditionFalse
			Expect(k8sClient.Status().Update(ctx, node)).Should(Succeed())

			// Trigger reconciliation to delete node
			_, err = reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			// Verify node was deleted
			Eventually(func() bool {
				err := k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, node)
				return apierrors.IsNotFound(err)
			}, timeout, interval).Should(BeTrue())

			// Trigger reconciliation again to mark as complete
			_, err = reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			// Verify completion time is set and condition is updated
			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				if updatedTerminateNode.Status.CompletionTime == nil {
					return false
				}
				for _, condition := range updatedTerminateNode.Status.Conditions {
					if condition.Type == janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated && condition.Status == metav1.ConditionTrue {
						return true
					}
				}
				return false
			}, timeout, interval).Should(BeTrue())
		})
	})

	Context("When node is already deleted", func() {
		It("Should mark termination as complete", func() {
			// Trigger initial reconciliation to set start time
			_, err := reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			// Wait for start time to be set
			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				return updatedTerminateNode.Status.StartTime != nil
			}, timeout, interval).Should(BeTrue())

			// Trigger reconciliation to send terminate signal
			_, err = reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			// Wait for SignalSent condition
			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				for _, condition := range updatedTerminateNode.Status.Conditions {
					if condition.Type == "SignalSent" && condition.Status == metav1.ConditionTrue {
						return true
					}
				}
				return false
			}, timeout, interval).Should(BeTrue())

			// Delete the node
			Expect(k8sClient.Delete(ctx, node)).Should(Succeed())

			// Trigger reconciliation to mark as complete
			_, err = reconciler.Reconcile(ctx, ctrl.Request{
				Name: crName,
			})
			Expect(err).NotTo(HaveOccurred())

			// Verify completion time is set and condition is updated
			Eventually(func() bool {
				var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
				err := k8sClient.Get(ctx, types.NamespacedName{
					Name: crName,
				}, &updatedTerminateNode)
				if err != nil {
					return false
				}
				if updatedTerminateNode.Status.CompletionTime == nil {
					return false
				}
				for _, condition := range updatedTerminateNode.Status.Conditions {
					if condition.Type == janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated && condition.Status == metav1.ConditionTrue {
						return true
					}
				}
				return false
			}, timeout, interval).Should(BeTrue())
		})
	})

	Context("when manual mode is enabled", func() {
		BeforeEach(func() {
			// Enable manual mode in the reconciler config
			reconciler.Config.ManualMode = new(true)
		})

		It("should set ManualMode condition on the first reconciliation", func() {
			// First reconciliation with manual mode enabled
			req := ctrl.Request{
				Name: crName,
			}

			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Second))

			// Get updated TerminateNode
			var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &updatedTerminateNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify ManualMode condition is set correctly
			manualModeCondition := findTerminateCondition(updatedTerminateNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.ManualModeConditionType)
			Expect(manualModeCondition).NotTo(BeNil())
			Expect(manualModeCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(manualModeCondition.Reason).To(Equal("OutsideActorRequired"))
			Expect(manualModeCondition.Message).To(Equal("Janitor is in manual mode, outside actor required to send terminate signal"))

			// Verify SignalSent condition is still Unknown (not True)
			signalSentCondition := findTerminateCondition(updatedTerminateNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent)
			Expect(signalSentCondition).NotTo(BeNil())
			Expect(signalSentCondition.Status).To(Equal(metav1.ConditionUnknown))

			// Verify StartTime is set
			Expect(updatedTerminateNode.Status.StartTime).NotTo(BeNil())
		})

		It("should not ever send terminate signal", func() {
			// Multiple reconciliations should never trigger terminate signal in manual mode
			req := ctrl.Request{
				Name: crName,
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
			var updatedTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &updatedTerminateNode)
			Expect(err).NotTo(HaveOccurred())

			manualModeCondition := findTerminateCondition(updatedTerminateNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.ManualModeConditionType)
			Expect(manualModeCondition).NotTo(BeNil())
			Expect(manualModeCondition.Status).To(Equal(metav1.ConditionTrue))
		})

		It("should continue monitoring the node if an outside actor sends a terminate signal", func() {
			// First reconciliation - sets up manual mode
			req := ctrl.Request{
				Name: crName,
			}

			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// Get the current TerminateNode to simulate outside actor setting SignalSent condition
			var currentTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &currentTerminateNode)
			Expect(err).NotTo(HaveOccurred())

			// Simulate outside actor sending terminate signal by setting SignalSent condition to True
			currentTerminateNode.SetCondition(metav1.Condition{
				Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent,
				Status:             metav1.ConditionTrue,
				Reason:             "OutsideActor",
				Message:            "Terminate signal sent to CSP",
				LastTransitionTime: metav1.Now(),
			})

			// Update the status to reflect outside actor's action
			err = k8sClient.Status().Update(ctx, &currentTerminateNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify IsTerminateInProgress now returns true (since SignalSent is True)
			Expect(currentTerminateNode.IsTerminateInProgress()).To(BeTrue())

			// Simulate node becoming not ready (which typically happens during termination)
			// Update the node to NotReady status
			node.Status.Conditions = []corev1.NodeCondition{
				{
					Type:   corev1.NodeReady,
					Status: corev1.ConditionFalse,
				},
			}
			err = k8sClient.Status().Update(ctx, node)
			Expect(err).NotTo(HaveOccurred())

			// Next reconciliation should detect not ready node and delete it, completing termination immediately
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Second))

			// Get final state
			var finalTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
			err = k8sClient.Get(ctx, types.NamespacedName{Name: crName}, &finalTerminateNode)
			Expect(err).NotTo(HaveOccurred())

			// Verify ManualMode condition still exists
			manualModeCondition := findTerminateCondition(finalTerminateNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.ManualModeConditionType)
			Expect(manualModeCondition).NotTo(BeNil())
			Expect(manualModeCondition.Status).To(Equal(metav1.ConditionTrue))

			// Verify SignalSent condition remains True (from outside actor)
			signalSentCondition := findTerminateCondition(finalTerminateNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent)
			Expect(signalSentCondition).NotTo(BeNil())
			Expect(signalSentCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(signalSentCondition.Message).To(Equal("Terminate signal sent to CSP"))

			// Verify NodeTerminated condition is set to True and termination completed
			nodeTerminatedCondition := findTerminateCondition(finalTerminateNode.Status.Conditions, janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated)
			Expect(nodeTerminatedCondition).NotTo(BeNil())
			Expect(nodeTerminatedCondition.Status).To(Equal(metav1.ConditionTrue))
			Expect(nodeTerminatedCondition.Reason).To(Equal("Succeeded"))

			// Verify termination completed successfully (CompletionTime should be set)
			Expect(finalTerminateNode.Status.CompletionTime).NotTo(BeNil())
		})
	})

})

// Helper function to find a condition by type for TerminateNode
func findTerminateCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return &conditions[i]
		}
	}
	return nil
}

// fetchNodeTerminatedCondition reads the TerminateNode from the API server and returns its NodeTerminated condition,
// which fault-remediation reads to tell whether the request finished.
func fetchNodeTerminatedCondition(name string) *metav1.Condition {
	GinkgoHelper()

	var terminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name}, &terminateNode)).To(Succeed())

	condition := findTerminateCondition(terminateNode.Status.Conditions,
		janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated)
	Expect(condition).NotTo(BeNil())

	return condition
}
