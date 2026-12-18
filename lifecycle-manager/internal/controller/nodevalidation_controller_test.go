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

package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
	"github.com/nvidia/nvsentinel/lifecycle-manager/pkg/config"
	"github.com/nvidia/nvsentinel/lifecycle-manager/pkg/metrics"
)

const nodeValidationBatchWait = 1200 * time.Millisecond

var nodeValidationCriteria = []v1alpha1.CriteriaSpec{
	{Name: "recently-joined", Expression: `has(node.metadata.creationTimestamp) && now() - timestamp(node.metadata.creationTimestamp) < duration("15m")`},
	{Name: "gpu-present", Expression: `has(node.metadata.labels) && "nvidia.com/gpu.present" in node.metadata.labels`},
}

func defaultNodeValidationConfig() *config.Config {
	return &config.Config{
		Validation: &v1alpha1.ValidationConfiguration{
			Spec: v1alpha1.ValidationConfigurationSpec{
				NewNodeValidation: &v1alpha1.NewNodeValidationConfig{
					Condition:          "NewNodeValidationRequested",
					Criteria:           nodeValidationCriteria,
					NewNodeTests:       []string{"nccl-all-reduce"},
					BatchPeriodSeconds: 1,
				},
			},
		},
	}
}

type nodeValidationTestCase struct {
	// Provide a custom ValidationConfiguration for the given test. If not provided, the test will use the
	// defaultNodeValidationConfig
	config *config.Config
	// The nodes to create prior to running the given test case.
	nodes []*corev1.Node
}

func newNodeValidationTestSetup(ctx context.Context, testCase nodeValidationTestCase) *NodeValidationReconciler {
	cfg := testCase.config
	if cfg == nil {
		cfg = defaultNodeValidationConfig()
	}

	reconciler, err := NewNodeValidationReconciler(k8sClient, k8sClient, k8sClient.Scheme(), cfg)
	Expect(err).NotTo(HaveOccurred())

	names := make([]string, 0, len(testCase.nodes))
	for _, n := range testCase.nodes {
		Expect(k8sClient.Create(ctx, n)).To(Succeed())
		names = append(names, n.Name)
	}

	DeferCleanup(func() {
		cleanupNodeValidationTest(ctx, names)
	})

	return reconciler
}

func cleanupNodeValidationTest(ctx context.Context, nodeNames []string) {
	var list v1alpha1.ValidationRequestList
	Expect(k8sClient.List(ctx, &list)).To(Succeed())

	for _, vr := range list.Items {
		for _, n := range vr.Spec.Nodes {
			if slices.Contains(nodeNames, n.Name) {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &vr))).To(Succeed())
				break
			}
		}
	}

	for _, name := range nodeNames {
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(Succeed())
	}
}

func reconcileNode(ctx context.Context, r *NodeValidationReconciler, name string) reconcile.Result {
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	Expect(err).NotTo(HaveOccurred())

	return res
}

func reconcileNodeExpectError(ctx context.Context, r *NodeValidationReconciler, name string) {
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	Expect(err).To(HaveOccurred())
}

var _ = Describe("NodeValidationReconciler", func() {
	var (
		ctx    context.Context
		suffix string
	)

	BeforeEach(func() {
		ctx = context.Background()
		suffix = fmt.Sprintf("%d", time.Now().UnixNano())
	})

	Context("batching new nodes", func() {
		It("batches one node into a ValidationRequest", func() {
			nodeName := "node-" + suffix
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				nodes: []*corev1.Node{newEligibleNode(nodeName)},
			})

			reconcileNode(ctx, reconciler, nodeName)
			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vr := findValidationRequestForNodes(ctx, nodeName)
			Expect(vr).NotTo(BeNil())
			Expect(vr.Spec.Tests).To(Equal([]string{"nccl-all-reduce"}))

			cond := nodeCondition(ctx, nodeName)
			Expect(cond).NotTo(BeNil())
			Expect(*cond).To(Equal(corev1.NodeCondition{
				Type:               "NewNodeValidationRequested",
				Status:             corev1.ConditionTrue,
				Reason:             newNodeValidationReason,
				Message:            fmt.Sprintf("New node validation requested via ValidationRequest %q", vr.Name),
				LastHeartbeatTime:  cond.LastHeartbeatTime,
				LastTransitionTime: cond.LastTransitionTime,
			}))
		})

		It("batches multiple nodes into a ValidationRequest", func() {
			node1, node2 := "node1-"+suffix, "node2-"+suffix
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				nodes: []*corev1.Node{newEligibleNode(node1), newEligibleNode(node2)},
			})

			firstRes := reconcileNode(ctx, reconciler, node1)
			Expect(firstRes.RequeueAfter).To(BeNumerically(">", 0),
				"first node into a batch should get a non-zero RequeueAfter")

			secondRes := reconcileNode(ctx, reconciler, node2)
			Expect(secondRes.RequeueAfter).To(BeZero(),
				"a node joining an already existing batch should get a zero RequeueAfter")

			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vr := findValidationRequestForNodes(ctx, node1, node2)
			Expect(vr).NotTo(BeNil())
			Expect(nodeCondition(ctx, node1).Status).To(Equal(corev1.ConditionTrue))
			Expect(nodeCondition(ctx, node2).Status).To(Equal(corev1.ConditionTrue))
		})

		It("creates two ValidationRequests for two batches", func() {
			node1 := newEligibleNode("node1-" + suffix)
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{nodes: []*corev1.Node{node1}})

			reconcileNode(ctx, reconciler, node1.Name)
			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")
			firstVR := findValidationRequestForNodes(ctx, node1.Name)
			Expect(firstVR).NotTo(BeNil())

			node2 := newEligibleNode("node2-" + suffix)
			Expect(k8sClient.Create(ctx, node2)).To(Succeed())

			DeferCleanup(func() {
				cleanupNodeValidationTest(ctx, []string{node2.Name})
			})

			reconcileNode(ctx, reconciler, node2.Name)
			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			secondVR := findValidationRequestForNodes(ctx, node2.Name)
			Expect(secondVR).NotTo(BeNil())
			Expect(secondVR.Name).NotTo(Equal(firstVR.Name))
		})

		It("creates no ValidationRequest when batch becomes empty", func() {
			node1 := newEligibleNode("node1-" + suffix)
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{nodes: []*corev1.Node{node1}})

			reconcileNode(ctx, reconciler, node1.Name)
			Expect(pendingNodes(reconciler)).To(HaveKey(node1.Name))
			removeGPULabel(ctx, node1)

			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, node1.Name)).To(BeNil())
			Expect(nodeCondition(ctx, node1.Name)).To(BeNil())
		})

		It("does not add ineligible nodes to a pending batch", func() {
			persist := newEligibleNode("persist-" + suffix)
			labelFail := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "label-fail-" + suffix}}
			conditionFail := newEligibleNode("condition-fail-" + suffix)

			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				nodes: []*corev1.Node{persist, labelFail, conditionFail},
			})
			markAlreadyValidated(ctx, conditionFail)

			reconcileNode(ctx, reconciler, persist.Name)
			reconcileNode(ctx, reconciler, labelFail.Name)
			reconcileNode(ctx, reconciler, conditionFail.Name)

			Expect(pendingNodes(reconciler)).NotTo(HaveKey(labelFail.Name))
			Expect(pendingNodes(reconciler)).NotTo(HaveKey(conditionFail.Name))
			Expect(pendingNodes(reconciler)).To(HaveKey(persist.Name))

			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vr := findValidationRequestForNodes(ctx, persist.Name)
			Expect(vr).NotTo(BeNil())
			Expect(nodeCondition(ctx, persist.Name).Status).To(Equal(corev1.ConditionTrue))
			Expect(nodeCondition(ctx, labelFail.Name)).To(BeNil())
			Expect(nodeCondition(ctx, conditionFail.Name).Reason).To(Equal("PreExisting"),
				"the controller should never re-touch a node whose condition is already True")
		})

		It("removes ineligible nodes from a pending batch before it is flushed", func() {
			persist := newEligibleNode("persist-" + suffix)
			labelFail := newEligibleNode("label-fail-" + suffix)
			conditionFail := newEligibleNode("condition-fail-" + suffix)

			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				nodes: []*corev1.Node{persist, labelFail, conditionFail},
			})

			reconcileNode(ctx, reconciler, persist.Name)
			reconcileNode(ctx, reconciler, labelFail.Name)
			reconcileNode(ctx, reconciler, conditionFail.Name)

			Expect(pendingNodes(reconciler)).To(HaveKey(persist.Name))
			Expect(pendingNodes(reconciler)).To(HaveKey(labelFail.Name))
			Expect(pendingNodes(reconciler)).To(HaveKey(conditionFail.Name))

			removeGPULabel(ctx, labelFail)
			reconcileNode(ctx, reconciler, labelFail.Name)
			markAlreadyValidated(ctx, conditionFail)
			reconcileNode(ctx, reconciler, conditionFail.Name)

			Expect(pendingNodes(reconciler)).NotTo(HaveKey(labelFail.Name))
			Expect(pendingNodes(reconciler)).NotTo(HaveKey(conditionFail.Name))
			Expect(pendingNodes(reconciler)).To(HaveKey(persist.Name))

			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vr := findValidationRequestForNodes(ctx, persist.Name)
			Expect(vr).NotTo(BeNil())
			Expect(nodeCondition(ctx, persist.Name).Status).To(Equal(corev1.ConditionTrue))
			Expect(nodeCondition(ctx, labelFail.Name)).To(BeNil())
			Expect(nodeCondition(ctx, conditionFail.Name).Reason).To(Equal("PreExisting"))
		})

		It("removes ineligible nodes from the batch at flush time", func() {
			persist := newEligibleNode("persist-" + suffix)
			labelFail := newEligibleNode("label-fail-" + suffix)
			conditionFail := newEligibleNode("condition-fail-" + suffix)

			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				nodes: []*corev1.Node{persist, labelFail, conditionFail},
			})

			reconcileNode(ctx, reconciler, persist.Name)
			reconcileNode(ctx, reconciler, labelFail.Name)
			reconcileNode(ctx, reconciler, conditionFail.Name)

			Expect(pendingNodes(reconciler)).To(HaveKey(persist.Name))
			Expect(pendingNodes(reconciler)).To(HaveKey(labelFail.Name))
			Expect(pendingNodes(reconciler)).To(HaveKey(conditionFail.Name))

			removeGPULabel(ctx, labelFail)
			markAlreadyValidated(ctx, conditionFail)

			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vr := findValidationRequestForNodes(ctx, persist.Name)
			Expect(vr).NotTo(BeNil())
			Expect(nodeCondition(ctx, persist.Name).Status).To(Equal(corev1.ConditionTrue))
			Expect(nodeCondition(ctx, labelFail.Name)).To(BeNil())
			Expect(nodeCondition(ctx, conditionFail.Name).Reason).To(Equal("PreExisting"))
		})

		It("adds eligible node when criteria is empty", func() {
			cfg := defaultNodeValidationConfig()
			cfg.Validation.Spec.NewNodeValidation.Criteria = nil

			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-" + suffix}}
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{config: cfg, nodes: []*corev1.Node{node}})

			reconcileNode(ctx, reconciler, node.Name)
			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, node.Name)).NotTo(BeNil())
		})

		It("records a successful batch in metrics", func() {
			nodeName := "node-" + suffix
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				nodes: []*corev1.Node{newEligibleNode(nodeName)},
			})

			successBefore := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusSuccess))
			failureBefore := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusFailure))
			sizeCountBefore := histogramSampleCount(metrics.NewNodeValidationBatchSize)

			reconcileNode(ctx, reconciler, nodeName)
			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, nodeName)).NotTo(BeNil())

			successDelta := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusSuccess)) - successBefore
			failureDelta := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusFailure)) - failureBefore
			sizeCountDelta := histogramSampleCount(metrics.NewNodeValidationBatchSize) - sizeCountBefore
			Expect(successDelta).To(Equal(float64(1)))
			Expect(failureDelta).To(Equal(float64(0)))
			Expect(sizeCountDelta).To(Equal(uint64(1)))
		})
	})

	Context("node deletion with a pending batch", func() {
		It("removes a deleted node from a pending batch before it is flushed", func() {
			node := newEligibleNode("node-" + suffix)
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{nodes: []*corev1.Node{node}})

			reconcileNode(ctx, reconciler, node.Name)
			Expect(pendingNodes(reconciler)).To(HaveKey(node.Name))

			Expect(k8sClient.Delete(ctx, node)).To(Succeed())
			reconcileNode(ctx, reconciler, node.Name)
			Expect(pendingNodes(reconciler)).NotTo(HaveKey(node.Name))

			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, node.Name)).To(BeNil())
		})

		It("removes a deleted node from the batch at flush time", func() {
			node1, node2 := newEligibleNode("node1-"+suffix), newEligibleNode("node2-"+suffix)
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{nodes: []*corev1.Node{node1, node2}})

			reconcileNode(ctx, reconciler, node1.Name)
			reconcileNode(ctx, reconciler, node2.Name)

			Expect(pendingNodes(reconciler)).To(HaveKey(node1.Name))
			Expect(pendingNodes(reconciler)).To(HaveKey(node2.Name))

			Expect(k8sClient.Delete(ctx, node2)).To(Succeed())
			time.Sleep(nodeValidationBatchWait)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vr := findValidationRequestForNodes(ctx, node1.Name)
			Expect(vr).NotTo(BeNil())
			Expect(nodeCondition(ctx, node1.Name).Status).To(Equal(corev1.ConditionTrue))
		})
	})

	Context("retrying on failures", func() {
		It("recovers after encountering an AlreadyExists error on ValidationRequest creation", func() {
			node := newEligibleNode("node-" + suffix)

			createFailuresRemaining := 2
			watchClient, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
			Expect(err).NotTo(HaveOccurred())
			interceptedClient := interceptor.NewClient(watchClient, interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*v1alpha1.ValidationRequest); ok && createFailuresRemaining > 0 {
						createFailuresRemaining--
						_ = c.Create(ctx, obj, opts...)

						return apierrors.NewInternalError(fmt.Errorf("injected create failure"))
					}

					return c.Create(ctx, obj, opts...)
				},
			})

			reconciler, err := NewNodeValidationReconciler(interceptedClient, interceptedClient, scheme.Scheme, defaultNodeValidationConfig())
			Expect(err).NotTo(HaveOccurred())

			Expect(interceptedClient.Create(ctx, node)).To(Succeed())
			DeferCleanup(func() { cleanupNodeValidationTest(ctx, []string{node.Name}) })

			reconcileNode(ctx, reconciler, node.Name)
			time.Sleep(nodeValidationBatchWait)

			successBefore := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusSuccess))
			failureBefore := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusFailure))

			reconcileNodeExpectError(ctx, reconciler, "flush-trigger")
			Expect(pendingNodes(reconciler)).To(HaveKey(node.Name))

			reconcileNodeExpectError(ctx, reconciler, "flush-trigger")
			Expect(pendingNodes(reconciler)).To(HaveKey(node.Name))

			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(pendingNodes(reconciler)).To(BeNil())

			var list v1alpha1.ValidationRequestList
			Expect(k8sClient.List(ctx, &list)).To(Succeed())

			matching := 0

			for _, vr := range list.Items {
				if len(vr.Spec.Nodes) == 1 && vr.Spec.Nodes[0].Name == node.Name {
					matching++
				}
			}

			Expect(matching).To(Equal(1), "exactly one ValidationRequest should exist")
			Expect(nodeCondition(ctx, node.Name).Status).To(Equal(corev1.ConditionTrue))

			successDelta := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusSuccess)) - successBefore
			failureDelta := counterValue(metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusFailure)) - failureBefore
			Expect(successDelta).To(Equal(float64(1)))
			Expect(failureDelta).To(Equal(float64(2)))
		})

		It("retries updating the newNodeValidation.condition for all nodes in the batch after a failure", func() {
			node := newEligibleNode("node-" + suffix)

			var failPatchesPermanently bool

			watchClient, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
			Expect(err).NotTo(HaveOccurred())

			interceptedClient := interceptor.NewClient(watchClient, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object,
					patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if subResourceName == "status" && failPatchesPermanently {
						if _, ok := obj.(*corev1.Node); ok {
							return apierrors.NewConflict(corev1.Resource("nodes"), node.Name, fmt.Errorf("injected conflict"))
						}
					}

					return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
				},
			})

			reconciler, err := NewNodeValidationReconciler(interceptedClient, interceptedClient, scheme.Scheme, defaultNodeValidationConfig())
			Expect(err).NotTo(HaveOccurred())

			Expect(interceptedClient.Create(ctx, node)).To(Succeed())
			DeferCleanup(func() { cleanupNodeValidationTest(ctx, []string{node.Name}) })

			reconcileNode(ctx, reconciler, node.Name)
			time.Sleep(nodeValidationBatchWait)

			failPatchesPermanently = true
			reconcileNodeExpectError(ctx, reconciler, "flush-trigger")
			Expect(findValidationRequestForNodes(ctx, node.Name)).NotTo(BeNil())
			Expect(nodeCondition(ctx, node.Name)).To(BeNil())
			Expect(pendingNodes(reconciler)).To(HaveKey(node.Name))

			failPatchesPermanently = false
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(nodeCondition(ctx, node.Name).Status).To(Equal(corev1.ConditionTrue))
			Expect(pendingNodes(reconciler)).To(BeNil())
		})

		It("uses the node batch defined in the ValidationRequest after encountering an AlreadyExists error", func() {
			node1, node2 := newEligibleNode("node1-"+suffix), newEligibleNode("node2-"+suffix)

			var createFailuresRemaining int

			watchClient, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
			Expect(err).NotTo(HaveOccurred())
			interceptedClient := interceptor.NewClient(watchClient, interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*v1alpha1.ValidationRequest); ok && createFailuresRemaining > 0 {
						createFailuresRemaining--
						_ = c.Create(ctx, obj, opts...)

						return apierrors.NewInternalError(fmt.Errorf("injected create failure"))
					}

					return c.Create(ctx, obj, opts...)
				},
			})

			reconciler, err := NewNodeValidationReconciler(interceptedClient, interceptedClient, scheme.Scheme, defaultNodeValidationConfig())
			Expect(err).NotTo(HaveOccurred())

			Expect(interceptedClient.Create(ctx, node1)).To(Succeed())
			Expect(interceptedClient.Create(ctx, node2)).To(Succeed())
			DeferCleanup(func() { cleanupNodeValidationTest(ctx, []string{node1.Name, node2.Name}) })

			reconcileNode(ctx, reconciler, node1.Name)
			reconcileNode(ctx, reconciler, node2.Name)
			time.Sleep(nodeValidationBatchWait)

			createFailuresRemaining = 1
			reconcileNodeExpectError(ctx, reconciler, "flush-trigger")
			Expect(nodeCondition(ctx, node1.Name)).To(BeNil())
			Expect(nodeCondition(ctx, node2.Name)).To(BeNil())

			removeGPULabel(ctx, node2)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vr := findValidationRequestForNodes(ctx, node1.Name, node2.Name)
			Expect(vr).NotTo(BeNil())
			Expect(nodeCondition(ctx, node1.Name).Status).To(Equal(corev1.ConditionTrue))
			Expect(nodeCondition(ctx, node2.Name).Status).To(Equal(corev1.ConditionTrue))
		})
	})

	Context("grouping by label", func() {
		rackA := batchKey{labeled: true, value: "rack-a"}
		rackB := batchKey{labeled: true, value: "rack-b"}

		It("creates one ValidationRequest per label value", func() {
			a1, b1, a2 := newRackNode("a1-"+suffix, "rack-a"), newRackNode("b1-"+suffix, "rack-b"),
				newRackNode("a2-"+suffix, "rack-a")
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				config: groupedNodeValidationConfig(),
				nodes:  []*corev1.Node{a1, b1, a2},
			})

			reconcileNode(ctx, reconciler, a1.Name)
			reconcileNode(ctx, reconciler, b1.Name)
			reconcileNode(ctx, reconciler, a2.Name)

			Expect(reconciler.batches).To(HaveLen(2))
			Expect(batchMembers(reconciler, rackA)).To(ConsistOf(a1.Name, a2.Name))
			Expect(batchMembers(reconciler, rackB)).To(ConsistOf(b1.Name))

			expireBatches(reconciler)
			reconcileNode(ctx, reconciler, "flush-trigger")

			vrA := findValidationRequestForNodes(ctx, a1.Name, a2.Name)
			Expect(vrA).NotTo(BeNil())
			vrB := findValidationRequestForNodes(ctx, b1.Name)
			Expect(vrB).NotTo(BeNil())
			Expect(vrB.Name).NotTo(Equal(vrA.Name))
			Expect(pendingNodes(reconciler)).To(BeNil())

			for _, name := range []string{a1.Name, a2.Name, b1.Name} {
				Expect(nodeCondition(ctx, name).Status).To(Equal(corev1.ConditionTrue))
			}
		})

		It("never batches a node without the label with a labeled node", func() {
			a1 := newRackNode("a1-"+suffix, "rack-a")
			empty := newRackNode("empty-"+suffix, "")
			missing1, missing2 := newEligibleNode("missing1-"+suffix), newEligibleNode("missing2-"+suffix)
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				config: groupedNodeValidationConfig(),
				nodes:  []*corev1.Node{a1, empty, missing1, missing2},
			})

			for _, name := range []string{a1.Name, missing1.Name, empty.Name, missing2.Name} {
				reconcileNode(ctx, reconciler, name)
			}

			Expect(reconciler.batches).To(HaveLen(3))
			Expect(batchMembers(reconciler, batchKey{})).To(ConsistOf(missing1.Name, missing2.Name))

			expireBatches(reconciler)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, a1.Name)).NotTo(BeNil())
			Expect(findValidationRequestForNodes(ctx, empty.Name)).NotTo(BeNil(),
				"an empty label value is a value, not a missing label")
			Expect(findValidationRequestForNodes(ctx, missing1.Name, missing2.Name)).NotTo(BeNil())
		})

		It("batches all label values together when groupByLabel is unset", func() {
			a1, b1, missing := newRackNode("a1-"+suffix, "rack-a"), newRackNode("b1-"+suffix, "rack-b"),
				newEligibleNode("missing-"+suffix)
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				config: manualFlushNodeValidationConfig(),
				nodes:  []*corev1.Node{a1, b1, missing},
			})

			Expect(reconcileNode(ctx, reconciler, a1.Name).RequeueAfter).To(BeNumerically(">", 0))
			Expect(reconcileNode(ctx, reconciler, b1.Name).RequeueAfter).To(BeZero())
			Expect(reconcileNode(ctx, reconciler, missing.Name).RequeueAfter).To(BeZero())
			Expect(reconciler.batches).To(HaveLen(1))

			expireBatches(reconciler)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, a1.Name, b1.Name, missing.Name)).NotTo(BeNil())
		})

		It("flushes each group at the end of its own batch period", func() {
			a1, b1 := newRackNode("a1-"+suffix, "rack-a"), newRackNode("b1-"+suffix, "rack-b")
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				config: groupedNodeValidationConfig(),
				nodes:  []*corev1.Node{a1, b1},
			})

			reconcileNode(ctx, reconciler, a1.Name)
			reconcileNode(ctx, reconciler, b1.Name)
			bEndTime := reconciler.batches[rackB].endTime

			expireBatch(reconciler, rackA)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, a1.Name)).NotTo(BeNil())
			Expect(nodeCondition(ctx, a1.Name).Status).To(Equal(corev1.ConditionTrue))
			Expect(findValidationRequestForNodes(ctx, b1.Name)).To(BeNil())
			Expect(nodeCondition(ctx, b1.Name)).To(BeNil())
			Expect(pendingNodes(reconciler)).To(Equal(map[string]bool{b1.Name: true}))
			Expect(reconciler.batches[rackB].endTime).To(Equal(bEndTime),
				"flushing another group must not change the batch period of this group")

			expireBatch(reconciler, rackB)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, b1.Name)).NotTo(BeNil())
			Expect(pendingNodes(reconciler)).To(BeNil())
		})

		It("keeps a node in the group it had when it became eligible", func() {
			a1, a2 := newRackNode("a1-"+suffix, "rack-a"), newRackNode("a2-"+suffix, "rack-a")
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				config: groupedNodeValidationConfig(),
				nodes:  []*corev1.Node{a1, a2},
			})

			reconcileNode(ctx, reconciler, a1.Name)
			reconcileNode(ctx, reconciler, a2.Name)

			setNodeLabel(ctx, a2.Name, rackLabel, "rack-b")
			reconcileNode(ctx, reconciler, a2.Name)
			Expect(reconciler.batches).To(HaveLen(1))
			Expect(batchMembers(reconciler, rackA)).To(ConsistOf(a1.Name, a2.Name))

			expireBatches(reconciler)
			reconcileNode(ctx, reconciler, "flush-trigger")

			Expect(findValidationRequestForNodes(ctx, a1.Name, a2.Name)).NotTo(BeNil())
		})

		It("requeues every member of a pending batch for the deadline of its own batch", func() {
			a1, a2, b1 := newRackNode("a1-"+suffix, "rack-a"), newRackNode("a2-"+suffix, "rack-a"),
				newRackNode("b1-"+suffix, "rack-b")
			other := newEligibleNode("other-" + suffix)
			delete(other.Labels, "nvidia.com/gpu.present")
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				config: groupedNodeValidationConfig(),
				nodes:  []*corev1.Node{a1, a2, b1, other},
			})

			reconcileNode(ctx, reconciler, a1.Name)
			reconcileNode(ctx, reconciler, b1.Name)
			reconciler.batches[rackB].endTime = reconciler.batches[rackB].endTime.Add(time.Minute)
			untilA := time.Until(reconciler.batches[rackA].endTime)

			// A watch event can replace the delayed requeue of the first node, so a later member and a repeated
			// reconcile of the first node must each carry the wakeup for their own batch.
			for _, name := range []string{a2.Name, a1.Name} {
				requeue := reconcileNode(ctx, reconciler, name).RequeueAfter
				Expect(requeue).To(BeNumerically(">", 0), name)
				Expect(requeue).To(BeNumerically("<=", untilA), name)
			}

			Expect(reconcileNode(ctx, reconciler, b1.Name).RequeueAfter).To(
				BeNumerically("~", time.Until(reconciler.batches[rackB].endTime), time.Second),
				"a node should not wake for the deadline of another group")

			Expect(reconcileNode(ctx, reconciler, other.Name).RequeueAfter).To(BeZero(),
				"a node that is not in a pending batch does not need a wakeup")
		})

		It("flushes the other groups when the flush of one group fails", func() {
			a1, b1 := newRackNode("a1-"+suffix, "rack-a"), newRackNode("b1-"+suffix, "rack-b")
			c1 := newRackNode("c1-"+suffix, "rack-c")

			failRackB := true

			var failedAt time.Time

			reconciler := newCreateFailingReconciler(ctx, func(vr *v1alpha1.ValidationRequest) bool {
				if !failRackB || !slices.ContainsFunc(vr.Spec.Nodes,
					func(n v1alpha1.NodeSpec) bool { return n.Name == b1.Name }) {
					return false
				}

				failedAt = time.Now()

				return true
			}, a1, b1, c1)

			// Rack B starts first, so its failed flush runs before the flush of rack A.
			reconcileNode(ctx, reconciler, b1.Name)
			reconcileNode(ctx, reconciler, a1.Name)
			expireBatches(reconciler)

			// The failed flush of rack B must not block the enrollment of the node that is reconciled.
			requeue := reconcileNode(ctx, reconciler, c1.Name).RequeueAfter
			Expect(findValidationRequestForNodes(ctx, a1.Name)).NotTo(BeNil())
			Expect(nodeCondition(ctx, a1.Name).Status).To(Equal(corev1.ConditionTrue))
			Expect(pendingNodes(reconciler)).To(Equal(map[string]bool{b1.Name: true, c1.Name: true}))
			Expect(requeue).To(BeNumerically(">", 0))

			Expect(reconciler.batches[rackB].retryAt).To(
				BeTemporally(">=", failedAt.Add(newNodeBatchRetryDelay)),
				"the retry delay should start when the failed flush returns, not before the flush")
			Expect(reconciler.batches[rackB].retryAt).To(
				BeTemporally("<=", time.Now().Add(newNodeBatchRetryDelay)))

			failRackB = false
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(findValidationRequestForNodes(ctx, b1.Name)).To(BeNil(),
				"the failed batch should not be retried before its retry delay")

			expireBatch(reconciler, rackB)
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(findValidationRequestForNodes(ctx, b1.Name)).NotTo(BeNil())
			Expect(pendingNodes(reconciler)).To(Equal(map[string]bool{c1.Name: true}))
		})

		It("keeps the members of a failed batch until it flushes", func() {
			b1, b2, b3 := newRackNode("b1-"+suffix, "rack-b"), newRackNode("b2-"+suffix, "rack-b"),
				newRackNode("b3-"+suffix, "rack-b")
			fail := true
			reconciler := newCreateFailingReconciler(ctx, func(*v1alpha1.ValidationRequest) bool { return fail },
				b1, b2, b3)

			reconcileNode(ctx, reconciler, b1.Name)
			reconcileNode(ctx, reconciler, b2.Name)
			expireBatches(reconciler)
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(reconciler.batches[rackB].frozen()).To(BeTrue())

			requeue := reconcileNode(ctx, reconciler, b3.Name).RequeueAfter
			Expect(requeue).To(BeNumerically(">", 0), "a late joiner should wake when the failed batch can flush")
			Expect(requeue).To(BeNumerically("<=", newNodeBatchRetryDelay))

			removeGPULabel(ctx, b2)
			reconcileNode(ctx, reconciler, b2.Name)
			Expect(batchMembers(reconciler, rackB)).To(ConsistOf(b1.Name, b2.Name))

			fail = false
			expireBatch(reconciler, rackB)
			reconcileNode(ctx, reconciler, b3.Name)
			Expect(findValidationRequestForNodes(ctx, b1.Name)).NotTo(BeNil(),
				"the flush should drop the member that became ineligible")
			Expect(batchMembers(reconciler, rackB)).To(ConsistOf(b3.Name),
				"the late joiner should join the next batch")
			Expect(reconciler.batches[rackB].frozen()).To(BeFalse())
		})

		It("drops a member whose Node was recreated under the same name", func() {
			a1, a2 := newRackNode("a1-"+suffix, "rack-a"), newRackNode("a2-"+suffix, "rack-a")
			reconciler := newNodeValidationTestSetup(ctx, nodeValidationTestCase{
				config: groupedNodeValidationConfig(),
				nodes:  []*corev1.Node{a1, a2},
			})

			reconcileNode(ctx, reconciler, a1.Name)
			reconcileNode(ctx, reconciler, a2.Name)

			recreateNode(ctx, newRackNode(a1.Name, "rack-b"))
			reconcileNode(ctx, reconciler, a1.Name)
			Expect(batchMembers(reconciler, rackA)).To(ConsistOf(a2.Name))
			Expect(batchMembers(reconciler, rackB)).To(ConsistOf(a1.Name),
				"the new Node should join the batch of its own group")

			// The flush also drops a recreated member that was not reconciled before the batch ended.
			recreateNode(ctx, newRackNode(a2.Name, "rack-a"))
			expireBatch(reconciler, rackA)
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(findValidationRequestForNodes(ctx, a2.Name)).To(BeNil())
			Expect(reconciler.batches).NotTo(HaveKey(rackA))
		})

		It("finishes a committed request when its retry has no eligible node", func() {
			b1 := newRackNode("b1-"+suffix, "rack-b")
			failPatch := true
			reconciler := newStatusPatchFailingReconciler(ctx, &failPatch, b1)

			reconcileNode(ctx, reconciler, b1.Name)
			expireBatches(reconciler)
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(findValidationRequestForNodes(ctx, b1.Name)).NotTo(BeNil())
			Expect(nodeCondition(ctx, b1.Name)).To(BeNil())

			removeGPULabel(ctx, b1)
			failPatch = false
			expireBatch(reconciler, rackB)
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(nodeCondition(ctx, b1.Name)).To(HaveField("Status", corev1.ConditionTrue))
			Expect(reconciler.batches).To(BeEmpty())

			setNodeLabel(ctx, b1.Name, "nvidia.com/gpu.present", "true")
			reconcileNode(ctx, reconciler, b1.Name)
			Expect(reconciler.batches).To(BeEmpty(), "a node of a committed request must not join another batch")
			Expect(validationRequestsForNode(ctx, b1.Name)).To(Equal(1))
		})

		It("does not mark a Node recreated after its request was committed", func() {
			b1 := newRackNode("b1-"+suffix, "rack-b")
			failPatch := true
			reconciler := newStatusPatchFailingReconciler(ctx, &failPatch, b1)

			reconcileNode(ctx, reconciler, b1.Name)
			expireBatches(reconciler)
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(findValidationRequestForNodes(ctx, b1.Name)).NotTo(BeNil())

			recreateNode(ctx, newRackNode(b1.Name, "rack-b"))
			failPatch = false
			expireBatch(reconciler, rackB)
			reconcileNode(ctx, reconciler, "flush-trigger")
			Expect(nodeCondition(ctx, b1.Name)).To(BeNil(), "the new Node was not validated by the old request")
			Expect(reconciler.batches).To(BeEmpty())
		})
	})
})

const rackLabel = "cloud.google.com/gce-topology-subblock"

// manualFlushNodeValidationConfig uses a long batch period for specs that expire batches by hand, so that a slow run
// does not expire a batch early.
func manualFlushNodeValidationConfig() *config.Config {
	cfg := defaultNodeValidationConfig()
	cfg.Validation.Spec.NewNodeValidation.BatchPeriodSeconds = 600

	return cfg
}

func groupedNodeValidationConfig() *config.Config {
	cfg := manualFlushNodeValidationConfig()
	cfg.Validation.Spec.NewNodeValidation.GroupByLabel = rackLabel

	return cfg
}

// newCreateFailingReconciler creates the nodes and returns a grouped reconciler whose ValidationRequest creates fail
// while shouldFail returns true.
func newCreateFailingReconciler(ctx context.Context, shouldFail func(*v1alpha1.ValidationRequest) bool,
	nodes ...*corev1.Node) *NodeValidationReconciler {
	return newInterceptedReconciler(ctx, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if vr, ok := obj.(*v1alpha1.ValidationRequest); ok && shouldFail(vr) {
				return apierrors.NewInternalError(fmt.Errorf("injected create failure"))
			}

			return c.Create(ctx, obj, opts...)
		},
	}, nodes...)
}

// newStatusPatchFailingReconciler creates the nodes and returns a grouped reconciler whose node status patches fail
// while *fail is true.
func newStatusPatchFailingReconciler(ctx context.Context, fail *bool, nodes ...*corev1.Node) *NodeValidationReconciler {
	return newInterceptedReconciler(ctx, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*corev1.Node); ok && *fail {
				return apierrors.NewInternalError(fmt.Errorf("injected status patch failure"))
			}

			return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
		},
	}, nodes...)
}

// newInterceptedReconciler creates the nodes and returns a grouped reconciler whose client calls go through funcs.
func newInterceptedReconciler(ctx context.Context, funcs interceptor.Funcs,
	nodes ...*corev1.Node) *NodeValidationReconciler {
	watchClient, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
	Expect(err).NotTo(HaveOccurred())
	interceptedClient := interceptor.NewClient(watchClient, funcs)

	reconciler, err := NewNodeValidationReconciler(interceptedClient, interceptedClient, scheme.Scheme,
		groupedNodeValidationConfig())
	Expect(err).NotTo(HaveOccurred())

	names := make([]string, 0, len(nodes))
	for _, n := range nodes {
		Expect(interceptedClient.Create(ctx, n)).To(Succeed())
		names = append(names, n.Name)
	}

	DeferCleanup(func() { cleanupNodeValidationTest(ctx, names) })

	return reconciler
}

// recreateNode deletes the Node with the name of the given node and creates the given node, which gets a new UID.
func recreateNode(ctx context.Context, node *corev1.Node) {
	var old corev1.Node
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: node.Name}, &old)).To(Succeed())
	Expect(k8sClient.Delete(ctx, &old)).To(Succeed())
	Expect(k8sClient.Create(ctx, node)).To(Succeed())
	Expect(node.UID).NotTo(Equal(old.UID))
}

// validationRequestsForNode returns the number of ValidationRequests that target the node.
func validationRequestsForNode(ctx context.Context, name string) int {
	var list v1alpha1.ValidationRequestList
	Expect(k8sClient.List(ctx, &list)).To(Succeed())

	count := 0

	for _, vr := range list.Items {
		if slices.ContainsFunc(vr.Spec.Nodes, func(n v1alpha1.NodeSpec) bool { return n.Name == name }) {
			count++
		}
	}

	return count
}

func batchMembers(r *NodeValidationReconciler, key batchKey) []string {
	Expect(r.batches).To(HaveKey(key))

	return slices.Collect(maps.Keys(r.batches[key].nodes))
}

func newRackNode(name, rack string) *corev1.Node {
	node := newEligibleNode(name)
	node.Labels[rackLabel] = rack

	return node
}

func setNodeLabel(ctx context.Context, name, key, value string) {
	var current corev1.Node
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name}, &current)).To(Succeed())
	current.Labels[key] = value
	Expect(k8sClient.Update(ctx, &current)).To(Succeed())
}

// pendingNodes returns the nodes of every pending batch, or nil if no batch is pending.
func pendingNodes(r *NodeValidationReconciler) map[string]bool {
	var nodes map[string]bool

	for _, batch := range r.batches {
		for name := range batch.nodes {
			if nodes == nil {
				nodes = make(map[string]bool)
			}

			nodes[name] = true
		}
	}

	return nodes
}

// expireBatch moves the end of the batch period and any retry delay into the past, so that the next reconcile flushes
// the batch. It keeps the end times of different batches distinct, and it moves an end time only once, so that a
// retry uses the ValidationRequest name of the failed flush.
func expireBatch(r *NodeValidationReconciler, key batchKey) {
	Expect(r.batches).To(HaveKey(key))

	if r.batches[key].endTime.After(time.Now()) {
		r.batches[key].endTime = r.batches[key].endTime.Add(-time.Hour)
	}

	r.batches[key].retryAt = time.Time{}
}

func expireBatches(r *NodeValidationReconciler) {
	for key := range r.batches {
		expireBatch(r, key)
	}
}

func newEligibleNode(name string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.Now(),
			Labels:            map[string]string{"nvidia.com/gpu.present": "true"},
		},
	}
}

func markAlreadyValidated(ctx context.Context, node *corev1.Node) {
	node.Status.Conditions = []corev1.NodeCondition{
		{
			Type: "NewNodeValidationRequested", Status: corev1.ConditionTrue, Reason: "PreExisting",
			LastHeartbeatTime: metav1.Now(), LastTransitionTime: metav1.Now(),
		},
	}
	Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
}

func removeGPULabel(ctx context.Context, node *corev1.Node) {
	var current corev1.Node
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: node.Name}, &current)).To(Succeed())
	delete(current.Labels, "nvidia.com/gpu.present")
	Expect(k8sClient.Update(ctx, &current)).To(Succeed())
}

func findValidationRequestForNodes(ctx context.Context, nodeNames ...string) *v1alpha1.ValidationRequest {
	var list v1alpha1.ValidationRequestList
	Expect(k8sClient.List(ctx, &list)).To(Succeed())

	for i := range list.Items {
		vr := &list.Items[i]

		got := make([]string, len(vr.Spec.Nodes))
		for j, n := range vr.Spec.Nodes {
			got[j] = n.Name
		}

		if ok, _ := ConsistOf(nodeNames).Match(got); ok {
			return vr
		}
	}

	return nil
}

func nodeCondition(ctx context.Context, name string) *corev1.NodeCondition {
	var node corev1.Node
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name}, &node)).To(Succeed())

	return findNodeCondition(&node, "NewNodeValidationRequested")
}

func findNodeCondition(node *corev1.Node, conditionType string) *corev1.NodeCondition {
	for i := range node.Status.Conditions {
		if string(node.Status.Conditions[i].Type) == conditionType {
			return &node.Status.Conditions[i]
		}
	}

	return nil
}

func counterValue(c prometheus.Counter) float64 {
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		return 0
	}

	return m.GetCounter().GetValue()
}

func histogramSampleCount(h prometheus.Histogram) uint64 {
	var m dto.Metric
	if err := h.Write(&m); err != nil {
		return 0
	}

	return m.GetHistogram().GetSampleCount()
}
