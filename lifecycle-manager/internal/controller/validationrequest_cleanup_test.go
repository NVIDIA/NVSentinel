// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

var _ = Describe("ValidationRequest provider cleanup", func() {
	DescribeTable("persists completed attempts before cleanup and retries cleanup failures",
		func(terminalRequest, statusConflict bool) {
			suffix := fmt.Sprintf("%d", time.Now().UnixNano())
			vrName, nodeName := "vr-cleanup-"+suffix, "node-cleanup-"+suffix
			testConfig := defaultTestConfig()
			if !terminalRequest {
				testConfig = twoTestConfig(false, false)
			}

			injectFailure := false
			intercepted := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string,
					obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if _, ok := obj.(*v1alpha1.ValidationRequest); ok && injectFailure && statusConflict {
						injectFailure = false
						return apierrors.NewConflict(schema.GroupResource{
							Group: v1alpha1.GroupVersion.Group, Resource: "validationrequests",
						}, obj.GetName(), fmt.Errorf("injected status conflict"))
					}

					return c.SubResource(subresource).Update(ctx, obj, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if injectFailure && !statusConflict {
						injectFailure = false
						return fmt.Errorf("injected provider deletion failure")
					}

					return c.Delete(ctx, obj, opts...)
				},
			})
			r, req := newValidationRequestTestSetup(ctx, vrName, validationRequestTestCase{
				config: testConfig, client: intercepted, nodeNames: []string{nodeName},
				spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
			})
			vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
			objectName := vr.Status.TestGroups[0].Attempts[0].ObjectName
			Expect(updateObjectStatus(ctx, objectName, testSuccessCondType)).To(Succeed())

			injectFailure = true
			_, err := r.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			Expect(injectFailure).To(BeFalse())

			provider := &unstructured.Unstructured{}
			provider.SetGroupVersionKind(testJobGVK)
			key := types.NamespacedName{Name: objectName, Namespace: testNamespace}
			Expect(k8sClient.Get(ctx, key, provider)).To(Succeed(), "retain the result until status is durable")
			Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
			if statusConflict {
				Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.PhaseRunning))
			} else {
				Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.PhaseSucceeded))
			}

			_, err = r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
			Expect(vr.Status.TestGroups[0].Attempts).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.PhaseSucceeded))
			Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(BeEmpty())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, provider))).To(BeTrue())
		},
		Entry("running request with status conflict", false, true),
		Entry("terminal request with status conflict", true, true),
		Entry("running request with deletion failure", false, false),
		Entry("terminal request with deletion failure", true, false),
	)

	DescribeTable("cancellation waits for foreground cleanup before releasing the node", func(queued, remap bool) {
		// Unlike the suite client, this client leaves the foreground finalizer for the test to release.
		direct, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())

		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-cancel-" + suffix
		spec := v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}}
		config := defaultTestConfig()
		config.Validation.Spec.SchedulingGate = &v1alpha1.SchedulingGateConfig{
			Cordon: v1alpha1.CordonConfig{Remove: true},
		}
		r, req := newValidationRequestTestSetup(ctx, "vr-cancel-"+suffix, validationRequestTestCase{
			client: direct, config: config, nodeNames: []string{nodeName}, spec: spec,
		})
		Expect(cordonNode(ctx, nodeName)).To(Succeed())
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)

		next := req
		if queued {
			_, next = newValidationRequestTestSetup(ctx, "vr-next-"+suffix, validationRequestTestCase{spec: spec})
			Expect(reconcileForIterations(ctx, r, next, 2).Status.Phase).To(Equal(v1alpha1.PhasePending))
		}

		if remap {
			config.Validation.Spec.Providers["original"] = config.Validation.Spec.Providers["test-provider"]
			remapProvider(config.Validation, "test-provider")
		}
		Expect(direct.Delete(ctx, &vr)).To(Succeed())
		result, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		key := client.ObjectKey{Namespace: testNamespace, Name: vr.Status.TestGroups[0].Attempts[0].ObjectName}
		provider := &unstructured.Unstructured{}
		provider.SetGroupVersionKind(testJobGVK)
		Expect(direct.Get(ctx, key, provider)).To(Succeed())
		Expect(provider.GetDeletionTimestamp()).NotTo(BeNil())
		Expect(provider.GetFinalizers()).To(ConsistOf("foregroundDeletion"))
		Expect(direct.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Finalizers).To(ContainElement(finalizerName))
		Expect(result.RequeueAfter).To(BeNumerically(">", 0))

		reconcileForIterations(ctx, r, req, 2)
		checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseRunning)
		Expect(getNode(ctx, nodeName).Spec.Unschedulable).To(BeTrue())
		if queued {
			waiting := reconcileForIterations(ctx, r, next, 2)
			Expect(waiting.Status.Phase).To(Equal(v1alpha1.PhasePending))
			Expect(waiting.Status.TestGroups).To(BeEmpty())
		}

		provider.SetFinalizers(nil)
		Expect(direct.Update(ctx, provider)).To(Succeed())
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(direct.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
		Expect(getNode(ctx, nodeName).Spec.Unschedulable).To(Equal(queued))

		if queued {
			reconcileUntilPhase(ctx, r, next, v1alpha1.PhaseRunning, maxReconcileIterations)
			checkNodeValidationState(ctx, next.Name, []string{nodeName}, v1alpha1.PhaseRunning)
		} else {
			checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseSucceeded)
		}
	},
		Entry("last request", false, false),
		Entry("another request pending", true, false),
		Entry("provider remapped while running", false, true),
	)

	It("leaves a same-name foreign provider object untouched during finished attempt cleanup", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-foreign-" + suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-foreign-"+suffix, validationRequestTestCase{
			nodeNames: []string{nodeName},
			spec:      v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		name := vr.Status.TestGroups[0].Attempts[0].ObjectName
		Expect(updateObjectStatus(ctx, name, testSuccessCondType)).To(Succeed())
		reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseSucceeded, maxReconcileIterations)

		replacement := &unstructured.Unstructured{}
		replacement.SetGroupVersionKind(testJobGVK)
		replacement.SetNamespace(testNamespace)
		replacement.SetName(name)
		other := metav1.NewControllerRef(&vr, v1alpha1.GroupVersion.WithKind("ValidationRequest"))
		other.UID = "other-request"
		replacement.SetOwnerReferences([]metav1.OwnerReference{*other})
		Expect(k8sClient.Create(ctx, replacement)).To(Succeed())
		uid := replacement.GetUID()

		_, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(replacement), replacement)).To(Succeed())
		Expect(replacement.GetUID()).To(Equal(uid))
		Expect(replacement.GetDeletionTimestamp()).To(BeNil())
	})

	DescribeTable("holds the active claim until the interrupted Job disappears", func(reason v1alpha1.FailureReason) {
		direct, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		config := loadChartConfig()
		config.Validation.Spec.ReadinessCriteria = defaultTestConfig().Validation.Spec.ReadinessCriteria
		const providerKey = "k8s-job-provider"
		providers := config.Validation.Spec.Providers
		provider := providers[providerKey]
		provider.Retries = 0
		providers[providerKey] = provider
		test := config.Validation.Spec.Tests["dcgm-diag-test"]
		test.SupportsBatchingNodes = true
		config.Validation.Spec.Tests["dcgm-diag-test"] = test

		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		node, other := "node-held-a-"+suffix, "node-held-b-"+suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-held-"+suffix, validationRequestTestCase{
			client: direct, config: config, nodeNames: []string{node, other},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: node}, {Name: other}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		Expect(vr.Status.TestGroups[0].Nodes).To(ConsistOf(node, other))
		attempt := &vr.Status.TestGroups[0].Attempts[0]
		key := client.ObjectKey{Namespace: testNamespace, Name: attempt.ObjectName}
		switch reason {
		case v1alpha1.FailureReasonTestTimeout:
			start := metav1.NewTime(time.Now().Add(-time.Duration(provider.TimeoutSeconds+1) * time.Second))
			attempt.StartTime = &start
			Expect(direct.Status().Update(ctx, &vr)).To(Succeed())
		case v1alpha1.FailureReasonNodeReadinessViolation:
			Expect(removeNodeLabel(ctx, other, "ready")).To(Succeed())
		case v1alpha1.FailureReasonNodeDeleted:
			deleted := getNode(ctx, other)
			Expect(direct.Delete(ctx, &deleted)).To(Succeed())
		}

		_, next := newValidationRequestTestSetup(ctx, "vr-wait-"+suffix, validationRequestTestCase{
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: node}}},
		})
		Expect(reconcileForIterations(ctx, r, next, 2).Status.Phase).To(Equal(v1alpha1.PhasePending))
		result, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		var job batchv1.Job
		Expect(direct.Get(ctx, key, &job)).To(Succeed())
		Expect(job.DeletionTimestamp).NotTo(BeNil())
		Expect(job.Finalizers).To(ContainElement(metav1.FinalizerDeleteDependents))
		waiting := reconcileForIterations(ctx, r, next, 1)
		Expect(waiting.Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(waiting.Status.TestGroups).To(BeEmpty())
		Expect(result.RequeueAfter).To(BeNumerically(">", 0))
		vr = reconcileForIterations(ctx, r, req, 1)
		Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(reason))
		checkNodeValidationState(ctx, req.Name, []string{node}, v1alpha1.PhaseRunning)

		// A missing or remapped provider must not turn the terminating Job into a lookup miss.
		delete(providers, providerKey)
		_, err = r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring(providerKey)))
		providers[providerKey] = defaultTestConfig().Validation.Spec.Providers["test-provider"]
		_, err = r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring(providerKey)))
		checkNodeValidationState(ctx, req.Name, []string{node}, v1alpha1.PhaseRunning)
		providers[providerKey] = provider

		job.Finalizers = nil
		Expect(direct.Update(ctx, &job)).To(Succeed())
		Expect(apierrors.IsNotFound(direct.Get(ctx, key, &job))).To(BeTrue())
		Expect(reconcileForIterations(ctx, r, req, 1).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		checkNodeValidationState(ctx, req.Name, []string{node}, v1alpha1.PhaseFailed)
		nextVR := reconcileForIterations(ctx, r, next, 1)
		Expect(nextVR.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		checkNodeValidationState(ctx, next.Name, []string{node}, v1alpha1.PhaseRunning)
		job = batchv1.Job{}
		key.Name = nextVR.Status.TestGroups[0].Attempts[0].ObjectName
		Expect(direct.Get(ctx, key, &job)).To(Succeed())
		Expect(direct.Delete(ctx, &job)).To(Succeed())
	},
		Entry("after a timeout", v1alpha1.FailureReasonTestTimeout),
		Entry("after a readiness violation", v1alpha1.FailureReasonNodeReadinessViolation),
		Entry("after deleting the other node", v1alpha1.FailureReasonNodeDeleted),
	)

	It("blocks an earlier group that overlaps a later retry awaiting deletion", func() {
		config := twoTestConfig(false, false)
		spec := &config.Validation.Spec
		provider := spec.Providers["test-provider"]
		provider.Retries = 1
		spec.Providers["test-provider"] = provider
		pair := spec.Tests["test-a"]
		pair.SupportsBatchingNodes = true
		spec.Tests["pair"] = pair
		spec.DefaultTests = []string{"test-a", "pair", "test-b"}
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodes := []string{"node-overlap-a-" + suffix, "node-overlap-b-" + suffix}
		r, req := newValidationRequestTestSetup(ctx, "vr-overlap-"+suffix, validationRequestTestCase{
			config: config, nodeNames: nodes, spec: v1alpha1.ValidationRequestSpec{
				Nodes: []v1alpha1.NodeSpec{{Name: nodes[0]}, {Name: nodes[1]}},
			},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		// The pair waits on the first node while the second node runs test-b.
		Expect(updateObjectStatus(ctx, vr.Status.TestGroups[1].Attempts[0].ObjectName, testSuccessCondType)).To(Succeed())
		vr = reconcileForIterations(ctx, r, req, 1)
		Expect(vr.Status.TestGroups[2].Tests).To(Equal([]string{"pair"}))
		Expect(vr.Status.TestGroups[2].Attempts).To(BeEmpty())
		Expect(vr.Status.TestGroups[4].Nodes).To(Equal([]string{nodes[1]}))
		attempt := &vr.Status.TestGroups[4].Attempts[0]
		key := client.ObjectKey{Namespace: testNamespace, Name: attempt.ObjectName}
		start := metav1.NewTime(time.Now().Add(-time.Duration(provider.TimeoutSeconds+1) * time.Second))
		attempt.StartTime = &start
		Expect(k8sClient.Status().Update(ctx, &vr)).To(Succeed())
		Expect(updateObjectStatus(ctx, vr.Status.TestGroups[0].Attempts[0].ObjectName, testSuccessCondType)).To(Succeed())

		direct, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		r.Client, r.APIReader = direct, direct
		// With one available slot the independent test on the first node can still run.
		spec.MaxConcurrentGroups = 1
		vr = reconcileForIterations(ctx, r, req, 2)
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(testJobGVK)
		Expect(direct.Get(ctx, key, obj)).To(Succeed())
		Expect(obj.GetDeletionTimestamp()).NotTo(BeNil())
		Expect(vr.Status.TestGroups[4].Attempts).To(HaveLen(1))
		Expect(vr.Status.TestGroups[4].Attempts[0].FailureReason).To(Equal(v1alpha1.FailureReasonTestTimeout))
		Expect(vr.Status.TestGroups[2].Attempts).To(BeEmpty())

		Expect(vr.Status.TestGroups[3].Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(updateObjectStatus(ctx, vr.Status.TestGroups[3].Attempts[0].ObjectName, testSuccessCondType)).To(Succeed())
		for _, index := range []int{0, 4} {
			key.Name = vr.Status.TestGroups[index].Attempts[0].ObjectName
			Expect(direct.Get(ctx, key, obj)).To(Succeed())
			obj.SetFinalizers(nil)
			Expect(direct.Update(ctx, obj)).To(Succeed())
		}
		r.Client, r.APIReader = k8sClient, k8sClient
		vr = reconcileForIterations(ctx, r, req, 1)
		Expect(vr.Status.TestGroups[2].Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(vr.Status.TestGroups[4].Attempts).To(HaveLen(1))
	})

	It("reserves a surviving node when deletion skips the first group", func() {
		config := twoTestConfig(true, false)
		test := config.Validation.Spec.Tests["test-a"]
		test.MinimumNodesPerBatch = 2
		test.BatchFailurePolicy = v1alpha1.BatchFailurePolicyIgnore
		config.Validation.Spec.Tests["test-a"] = test
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodes := []string{"node-skip-a-" + suffix, "node-skip-b-" + suffix}
		direct, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		r, req := newValidationRequestTestSetup(ctx, "vr-skip-"+suffix, validationRequestTestCase{
			client: direct, config: config, nodeNames: nodes, spec: v1alpha1.ValidationRequestSpec{
				Nodes: []v1alpha1.NodeSpec{{Name: nodes[0]}, {Name: nodes[1]}},
			},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		key := client.ObjectKey{Namespace: testNamespace, Name: vr.Status.TestGroups[0].Attempts[0].ObjectName}
		deleted := getNode(ctx, nodes[1])
		Expect(direct.Delete(ctx, &deleted)).To(Succeed())
		vr = reconcileForIterations(ctx, r, req, 2)
		Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.PhaseSucceeded))
		Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.FailureReasonNodeDeleted))
		Expect(vr.Status.TestGroups[1].Attempts).To(BeEmpty())

		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(testJobGVK)
		Expect(direct.Get(ctx, key, obj)).To(Succeed())
		Expect(obj.GetDeletionTimestamp()).NotTo(BeNil())
		obj.SetFinalizers(nil)
		Expect(direct.Update(ctx, obj)).To(Succeed())
		vr = reconcileForIterations(ctx, r, req, 1)
		Expect(vr.Status.TestGroups[1].Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(vr.Status.TestGroups[1].Nodes).To(Equal(nodes[:1]))
	})

	It("cleans up an unrecorded first attempt before skipping the last deleted node", func() {
		direct, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		var key client.ObjectKey
		intercepted := interceptor.NewClient(direct, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string,
				obj client.Object, opts ...client.SubResourceUpdateOption) error {
				vr, ok := obj.(*v1alpha1.ValidationRequest)
				if ok && vr.Status.Phase == v1alpha1.PhaseRunning {
					key = client.ObjectKey{Namespace: testNamespace, Name: vr.Status.TestGroups[0].Attempts[0].ObjectName}
					return apierrors.NewConflict(schema.GroupResource{Resource: "validationrequests"},
						vr.Name, fmt.Errorf("injected status conflict"))
				}

				return c.SubResource(subresource).Update(ctx, obj, opts...)
			},
		})
		config := loadChartConfig()
		config.Validation.Spec.ReadinessCriteria = defaultTestConfig().Validation.Spec.ReadinessCriteria
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-gone-" + suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-gone-"+suffix, validationRequestTestCase{
			client: intercepted, config: config, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		reconcileUntilPhase(ctx, r, req, v1alpha1.PhasePending, maxReconcileIterations)
		_, err = r.Reconcile(ctx, req)
		Expect(apierrors.IsConflict(err)).To(BeTrue())
		var vr v1alpha1.ValidationRequest
		Expect(direct.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Status.TestGroups).To(BeEmpty())
		Expect(vr.Annotations).To(HaveKey(v1alpha1.ValidationProvidersAnnotation))
		var job batchv1.Job
		Expect(direct.Get(ctx, key, &job)).To(Succeed())
		Expect(metav1.IsControlledBy(&job, &vr)).To(BeTrue())

		node := getNode(ctx, nodeName)
		Expect(direct.Delete(ctx, &node)).To(Succeed())
		result, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(direct.Get(ctx, key, &job)).To(Succeed())
		Expect(job.DeletionTimestamp).NotTo(BeNil())
		Expect(result.RequeueAfter).To(BeNumerically(">", 0))
		vr = reconcileForIterations(ctx, r, req, 1)
		Expect(vr.Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(vr.Finalizers).To(ContainElement(finalizerName))

		job.Finalizers = nil
		Expect(direct.Update(ctx, &job)).To(Succeed())
		Expect(apierrors.IsNotFound(direct.Get(ctx, key, &job))).To(BeTrue())
		vr = reconcileForIterations(ctx, r, req, 1)
		Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		Expect(vr.Status.Skipped.Nodes).To(ConsistOf(nodeName))
		Expect(direct.Delete(ctx, &vr)).To(Succeed())
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(direct.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
	})

	DescribeTable("retains the failed session while a timed-out Job is terminating", func(change string) {
		// Use the API directly so the suite's simulated garbage collector leaves the Job terminating.
		direct, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		config := loadChartConfig()
		spec := &config.Validation.Spec
		fixture := defaultTestConfig().Validation.Spec
		spec.ReadinessCriteria = fixture.ReadinessCriteria
		const key = "k8s-job-provider"
		provider := spec.Providers[key]
		provider.Retries = 0
		spec.Providers[key] = provider

		// This second group cannot start on the same node before the Job fails.
		spec.Tests["basic"] = fixture.Tests["basic"]
		spec.Providers["test-provider"] = fixture.Providers["test-provider"]
		spec.DefaultTests = append(spec.DefaultTests, "basic")

		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-timeout-" + suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-timeout-"+suffix, validationRequestTestCase{
			client: direct, config: config, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		Expect(cordonNode(ctx, nodeName)).To(Succeed())
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		start := metav1.NewTime(time.Now().Add(-time.Duration(provider.TimeoutSeconds+1) * time.Second))
		vr.Status.TestGroups[0].Attempts[0].StartTime = &start
		Expect(direct.Status().Update(ctx, &vr)).To(Succeed())
		// Older controllers completed the failed request as soon as the DELETE was accepted.
		vr = reconcileForIterations(ctx, r, req, 1)
		Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		_, err = r.completeValidationRequest(ctx, &vr, v1alpha1.PhaseFailed, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		vr = reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseFailed, maxReconcileIterations)
		Expect(vr.Status.TestGroups[1].Attempts).To(BeEmpty())
		delete(spec.Providers, "test-provider")
		attempt := vr.Status.TestGroups[0].Attempts[0]
		Expect(attempt.FailureReason).To(Equal(v1alpha1.FailureReasonTestTimeout))

		var job batchv1.Job
		jobKey := client.ObjectKey{Namespace: testNamespace, Name: attempt.ObjectName}
		Expect(direct.Get(ctx, jobKey, &job)).To(Succeed())
		Expect(job.DeletionTimestamp).NotTo(BeNil())
		Expect(job.Finalizers).To(ContainElement(metav1.FinalizerDeleteDependents))
		if change == "legacy" {
			delete(vr.Annotations, v1alpha1.ValidationProvidersAnnotation)
			Expect(direct.Update(ctx, &vr)).To(Succeed())
		}

		switch change {
		case "removed", "legacy":
			delete(spec.Providers, key)
		case "remapped":
			spec.Providers["original"] = provider
			spec.Providers[key] = fixture.Providers["test-provider"]
		}
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred(), "a terminal request can tolerate a provider configuration change")
		Expect(direct.Delete(ctx, &vr)).To(Succeed())

		if change == "removed" || change == "legacy" {
			_, err = r.Reconcile(ctx, req)
			Expect(err).To(MatchError(ContainSubstring(key)))
			Expect(getNode(ctx, nodeName).Spec.Unschedulable).To(BeTrue())
			Expect(direct.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
			Expect(vr.Finalizers).To(ContainElement(finalizerName))
			spec.Providers[key] = provider
		}

		result, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(getNode(ctx, nodeName).Spec.Unschedulable).To(BeTrue())
		Expect(result.RequeueAfter).To(BeNumerically(">", 0))
		vr = reconcileForIterations(ctx, r, req, 2)
		Expect(vr.Finalizers).To(ContainElement(finalizerName))
		checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseFailed)

		job.Finalizers = nil
		Expect(direct.Update(ctx, &job)).To(Succeed())
		Expect(apierrors.IsNotFound(direct.Get(ctx, jobKey, &job))).To(BeTrue())
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(direct.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
		Expect(getNode(ctx, nodeName).Spec.Unschedulable).To(BeFalse())
		checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseSucceeded)
	},
		Entry("with unchanged Job configuration", "unchanged"),
		Entry("with its Job type now under a different provider key", "remapped"),
		Entry("until its Job provider is restored", "removed"),
		Entry("until its Job provider is restored on a legacy request", "legacy"),
	)

	It("cancellation preserves a same-name replacement owned by another request UID", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-replaced-" + suffix
		// Replace the object after the controller reads it but before its DELETE reaches the API server.
		var replacement *unstructured.Unstructured

		intercepted := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if replacement == nil {
					previous := &unstructured.Unstructured{}
					previous.SetGroupVersionKind(testJobGVK)
					Expect(c.Get(ctx, client.ObjectKeyFromObject(obj), previous)).To(Succeed())
					Expect(c.Delete(ctx, previous)).To(Succeed())

					owners := previous.GetOwnerReferences()
					owners[0].UID = "other-request"
					replacement = &unstructured.Unstructured{}
					replacement.SetGroupVersionKind(testJobGVK)
					replacement.SetName(previous.GetName())
					replacement.SetNamespace(previous.GetNamespace())
					replacement.SetOwnerReferences(owners)
					Expect(c.Create(ctx, replacement)).To(Succeed())
					DeferCleanup(func() {
						Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, replacement))).To(Succeed())
					})
				}

				return c.Delete(ctx, obj, opts...)
			},
		})
		r, req := newValidationRequestTestSetup(ctx, "vr-replaced-"+suffix, validationRequestTestCase{
			client: intercepted, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := r.Reconcile(ctx, req)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "the precondition must reject a different provider UID")
		checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseRunning)

		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(replacement), replacement)).To(Succeed())
		Expect(replacement.GetDeletionTimestamp()).To(BeNil())
	})

	It("refuses to create a provider that the configured GVK cannot find", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-kind-" + suffix
		config := defaultTestConfig()
		remapProvider(config.Validation, "test-provider")
		r, req := newValidationRequestTestSetup(ctx, "vr-kind-"+suffix, validationRequestTestCase{
			config: config, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		reconcileUntilPhase(ctx, r, req, v1alpha1.PhasePending, maxReconcileIterations)
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("rendered")))

		job := &unstructured.Unstructured{}
		job.SetGroupVersionKind(testJobGVK)
		key := client.ObjectKey{Namespace: testNamespace, Name: attemptObjectName(req.Name, "basic-group-1", 1)}
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, job))).To(BeTrue())
	})

	It("keeps a corrupt binding closed and supports requests created before provider bindings", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-binding-" + suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-binding-"+suffix, validationRequestTestCase{
			nodeNames: []string{nodeName},
			spec:      v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		// Simulate damaged persisted metadata without admission, then an older object with no binding.
		key := v1alpha1.ValidationProvidersAnnotation
		Expect(vr.Annotations[key]).To(ContainSubstring(testProviderKind))
		Expect(vr.Annotations[key]).NotTo(ContainSubstring("test-image"))
		vr.Annotations[key] = "{"
		Expect(k8sClient.Update(ctx, &vr)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("read providers")))
		checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseRunning)
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Finalizers).To(ContainElement(finalizerName))

		delete(vr.Annotations, key)
		Expect(k8sClient.Update(ctx, &vr)).To(Succeed())
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
	})

	It("holds the node when the original provider type is no longer configured", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-remap-" + suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-remap-"+suffix, validationRequestTestCase{
			nodeNames: []string{nodeName},
			spec:      v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		original := r.Config.Validation.Spec.Providers["test-provider"]
		remapProvider(r.Config.Validation, "test-provider")
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("test-provider")))

		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err = r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("restore")))
		checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseRunning)
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Finalizers).To(ContainElement(finalizerName))

		r.Config.Validation.Spec.Providers["test-provider"] = original
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
	})

	It("cancellation retains the claim when a running provider is missing from the configuration", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-unconfigured-" + suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-unconfigured-"+suffix, validationRequestTestCase{
			nodeNames: []string{nodeName},
			spec:      v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		providers := r.Config.Validation.Spec.Providers
		name := vr.Status.TestGroups[0].Provider
		saved := providers[name]
		delete(providers, name)
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring(name)))
		checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseRunning)
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Finalizers).To(ContainElement(finalizerName))

		providers[name] = saved
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
	})

	DescribeTable("cancellation before recording an owned provider", func(attempt int, remap, deleteNode bool) {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		nodeName := "node-conflict-" + suffix
		config := defaultTestConfig()
		config.Validation.Spec.SchedulingGate = &v1alpha1.SchedulingGateConfig{Cordon: v1alpha1.CordonConfig{Remove: true}}
		provider := config.Validation.Spec.Providers["test-provider"]
		provider.Retries = 1
		config.Validation.Spec.Providers["test-provider"] = provider

		// Delete the request between the provider CREATE and the status write. The API server rejects
		// the stale write, so cancellation has to find the object without its attempt record.
		var key client.ObjectKey

		intercepted := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string,
				obj client.Object, opts ...client.SubResourceUpdateOption) error {
				vr, ok := obj.(*v1alpha1.ValidationRequest)
				if ok && len(vr.Status.TestGroups) == 1 && len(vr.Status.TestGroups[0].Attempts) == attempt {
					key = client.ObjectKey{Namespace: testNamespace, Name: vr.Status.TestGroups[0].Attempts[attempt-1].ObjectName}
					Expect(c.Delete(ctx, vr)).To(Succeed())
				}

				return c.SubResource(subresource).Update(ctx, obj, opts...)
			},
		})
		r, req := newValidationRequestTestSetup(ctx, "vr-conflict-"+suffix, validationRequestTestCase{
			client: intercepted, config: config, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		Expect(cordonNode(ctx, nodeName)).To(Succeed())
		reconcileUntilPhase(ctx, r, req, v1alpha1.PhasePending, maxReconcileIterations)
		if attempt == 2 {
			vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
			Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testFailedCondType)).To(Succeed())
			reconcileForIterations(ctx, r, req, 1)
		}

		_, err := r.Reconcile(ctx, req)
		Expect(apierrors.IsConflict(err)).To(BeTrue())
		var vr v1alpha1.ValidationRequest

		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		if attempt == 1 {
			Expect(vr.Status.Phase).To(Equal(v1alpha1.PhasePending))
			Expect(vr.Status.TestGroups).To(BeEmpty())
		} else {
			Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
			Expect(vr.Status.TestGroups[0].Attempts).To(HaveLen(1))
		}

		job := &unstructured.Unstructured{}
		job.SetGroupVersionKind(testJobGVK)
		Expect(k8sClient.Get(ctx, key, job)).To(Succeed())
		Expect(metav1.IsControlledBy(job, &vr)).To(BeTrue())
		controls := createCancellationControls(ctx, job)

		// A restart can load new defaults. Only the original session's provider owns this test.
		config.Validation.Spec.DefaultTests = []string{"unrelated"}
		config.Validation.Spec.Tests["unrelated"] = v1alpha1.TestConfig{Provider: "unrelated"}
		config.Validation.Spec.Providers["unrelated"] = v1alpha1.ProviderConfig{Version: "v1", Kind: "Pod"}

		if remap {
			if attempt == 1 {
				remapProvider(config.Validation, "new-provider")
			} else {
				config.Validation.Spec.Providers["original"] = config.Validation.Spec.Providers["test-provider"]
				remapProvider(config.Validation, "test-provider")
			}
		}

		// Use the API directly so the suite's simulated garbage collector does not finish deletion.
		direct, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		r.Client, r.APIReader = direct, direct
		if deleteNode {
			node := getNode(ctx, nodeName)
			Expect(node.Annotations[annotationActiveValidationRequest]).To(Equal(vr.Name))
			Expect(vr.Annotations).To(HaveKey(v1alpha1.ValidationProvidersAnnotation))
			Expect(direct.Delete(ctx, &node)).To(Succeed())
			Expect(apierrors.IsNotFound(direct.Get(ctx, client.ObjectKey{Name: nodeName}, &node))).To(BeTrue())
		}

		reconcileForIterations(ctx, r, req, 2)
		Expect(direct.Get(ctx, key, job)).To(Succeed())
		Expect(job.GetDeletionTimestamp()).NotTo(BeNil())
		Expect(job.GetFinalizers()).To(ConsistOf("foregroundDeletion"))
		Expect(direct.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Finalizers).To(ContainElement(finalizerName))
		if !deleteNode {
			checkNodeValidationState(ctx, req.Name, []string{nodeName}, v1alpha1.PhaseRunning)
			Expect(getNode(ctx, nodeName).Spec.Unschedulable).To(BeTrue())
		}

		job.SetFinalizers(nil)
		Expect(direct.Update(ctx, job)).To(Succeed())
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(direct.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
		Expect(apierrors.IsNotFound(direct.Get(ctx, key, job))).To(BeTrue())
		if !deleteNode {
			Expect(getNode(ctx, nodeName).Spec.Unschedulable).To(BeFalse())
		}
		for _, obj := range controls {
			Expect(direct.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			Expect(obj.GetDeletionTimestamp()).To(BeNil())
		}
	},
		Entry("first attempt", 1, false, false),
		Entry("all target nodes deleted after first create", 1, false, true),
		Entry("retry", 2, false, false),
		Entry("test remapped after first create", 1, true, false),
		Entry("provider remapped after retry", 2, true, false),
	)

	It("does not scan providers when cancelling a request pending without a claim", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		node := "node-unclaimed-" + suffix
		r, req := newValidationRequestTestSetup(ctx, "vr-unclaimed-"+suffix, validationRequestTestCase{
			nodeNames: []string{node},
			spec:      v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: node}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhasePending, maxReconcileIterations)
		Expect(vr.Annotations).NotTo(HaveKey(v1alpha1.ValidationProvidersAnnotation))
		r.APIReader = interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return fmt.Errorf("unexpected list without a claim")
			},
		})
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
	})

	It("does not retry a passed attempt when reconciling a stale ValidationRequest", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		vrName, nodeName := "vr-cleanup-stale-"+suffix, "node-cleanup-stale-"+suffix
		testConfig := defaultTestConfig()
		for name, provider := range testConfig.Validation.Spec.Providers {
			provider.Retries = 1
			testConfig.Validation.Spec.Providers[name] = provider
		}

		var stale *v1alpha1.ValidationRequest

		// Model an informer cache that has not yet seen the latest status write.
		cached := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
				opts ...client.GetOption) error {
				if vr, ok := obj.(*v1alpha1.ValidationRequest); ok && stale != nil {
					stale.DeepCopyInto(vr)
					return nil
				}

				return c.Get(ctx, key, obj, opts...)
			},
		})
		r, req := newValidationRequestTestSetup(ctx, vrName, validationRequestTestCase{
			config: testConfig, client: cached, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		r.APIReader = k8sClient
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		snapshot := vr.DeepCopy()
		objectName := vr.Status.TestGroups[0].Attempts[0].ObjectName
		Expect(updateObjectStatus(ctx, objectName, testSuccessCondType)).To(Succeed())
		reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseSucceeded, maxReconcileIterations)

		stale = snapshot
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("is stale")))

		retry := &unstructured.Unstructured{}
		retry.SetGroupVersionKind(testJobGVK)
		key := types.NamespacedName{
			Name:      attemptObjectName(vrName, snapshot.Status.TestGroups[0].Name, 2),
			Namespace: testNamespace,
		}
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, retry))).To(BeTrue())
	})

	It("does not fail a terminal request whose provider is no longer configured", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		vrName, nodeName := "vr-cleanup-removed-"+suffix, "node-cleanup-removed-"+suffix
		r, req := newValidationRequestTestSetup(ctx, vrName, validationRequestTestCase{
			config: defaultTestConfig(), nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		vr = reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseSucceeded, maxReconcileIterations)

		delete(r.Config.Validation.Spec.Providers, vr.Status.TestGroups[0].Provider)

		_, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
	})

	It("cleans up a finished attempt when the next TestGroup cannot be created", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		vrName, nodeName := "vr-cleanup-quota-"+suffix, "node-cleanup-quota-"+suffix

		var firstObject types.NamespacedName

		// Model an object count quota of one: a create is rejected while the first provider object still exists.
		intercepted := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if u, ok := obj.(*unstructured.Unstructured); ok && firstObject.Name != "" {
					existing := &unstructured.Unstructured{}
					existing.SetGroupVersionKind(u.GroupVersionKind())

					if err := c.Get(ctx, firstObject, existing); err == nil {
						return fmt.Errorf("injected quota exceeded")
					}
				}

				return c.Create(ctx, obj, opts...)
			},
		})
		r, req := newValidationRequestTestSetup(ctx, vrName, validationRequestTestCase{
			config: twoTestConfig(false, false), client: intercepted, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		objectName := vr.Status.TestGroups[0].Attempts[0].ObjectName
		firstObject = types.NamespacedName{Name: objectName, Namespace: testNamespace}
		Expect(updateObjectStatus(ctx, objectName, testSuccessCondType)).To(Succeed())

		_, err := r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("injected quota exceeded")))

		provider := &unstructured.Unstructured{}
		provider.SetGroupVersionKind(testJobGVK)
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, firstObject, provider))).To(BeTrue())
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.PhaseSucceeded))

		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Status.TestGroups[1].Phase).To(Equal(v1alpha1.PhaseRunning))
	})

	It("deletes a finished attempt's provider object before releasing a deleted request", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		vrName, nodeName := "vr-cleanup-deleted-"+suffix, "node-cleanup-deleted-"+suffix
		testConfig := defaultTestConfig()
		providerConfig := testConfig.Validation.Spec.Providers["test-provider"]
		providerConfig.TimeoutSeconds = 0
		testConfig.Validation.Spec.Providers["test-provider"] = providerConfig

		failDelete := false
		intercepted := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*unstructured.Unstructured); ok && failDelete {
					return fmt.Errorf("injected provider deletion failure")
				}

				return c.Delete(ctx, obj, opts...)
			},
		})
		r, req := newValidationRequestTestSetup(ctx, vrName, validationRequestTestCase{
			config: testConfig, client: intercepted, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		objectName := vr.Status.TestGroups[0].Attempts[0].ObjectName

		failDelete = true
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())

		_, err = r.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred(), "the request must not be released while the delete fails")
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())

		node := &corev1.Node{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, node)).To(Succeed())
		Expect(node.Annotations).To(HaveKeyWithValue(annotationActiveValidationRequest, vrName))

		// The timeout is durable but the provider is still working. A config change cannot release this request.
		Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.FailureReasonTestTimeout))
		delete(testConfig.Validation.Spec.Providers, "test-provider")
		_, err = r.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("test-provider")))
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Finalizers).To(ContainElement(finalizerName))
		checkNodeValidationState(ctx, vrName, []string{nodeName}, v1alpha1.PhaseRunning)
		testConfig.Validation.Spec.Providers["test-provider"] = providerConfig

		failDelete = false
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		provider := &unstructured.Unstructured{}
		provider.SetGroupVersionKind(testJobGVK)
		key := types.NamespacedName{Name: objectName, Namespace: testNamespace}
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, provider))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &vr))).To(BeTrue())
	})

	It("keeps the node claim until the provider delete of a timed-out attempt is accepted", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		vrName, nodeName := "vr-cleanup-claim-"+suffix, "node-cleanup-claim-"+suffix
		testConfig := defaultTestConfig()
		provider := testConfig.Validation.Spec.Providers["test-provider"]
		provider.TimeoutSeconds = 0
		testConfig.Validation.Spec.Providers["test-provider"] = provider

		failDelete := false
		intercepted := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if failDelete {
					return fmt.Errorf("injected provider deletion failure")
				}

				return c.Delete(ctx, obj, opts...)
			},
		})
		r, req := newValidationRequestTestSetup(ctx, vrName, validationRequestTestCase{
			config: testConfig, client: intercepted, nodeNames: []string{nodeName},
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		objectName := vr.Status.TestGroups[0].Attempts[0].ObjectName

		failDelete = true
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.FailureReasonTestTimeout))
		Expect(getNode(ctx, nodeName).Annotations[annotationActiveValidationRequest]).To(Equal(vrName),
			"the node stays claimed while the provider object still exists")

		failDelete = false
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(getNode(ctx, nodeName).Annotations[annotationActiveValidationRequest]).To(BeEmpty())

		stale := &unstructured.Unstructured{}
		stale.SetGroupVersionKind(testJobGVK)
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
			Name: objectName, Namespace: testNamespace}, stale))).To(BeTrue())
	})

	It("retries cleanup of persisted attempts when another group fails to reconcile", func() {
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		vrName := "vr-cleanup-indep-" + suffix
		nodeNames := []string{"node-cleanup-indep-a-" + suffix, "node-cleanup-indep-b-" + suffix}

		failDelete, failReadOf := false, ""
		intercepted := interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if failDelete {
					return fmt.Errorf("injected provider deletion failure")
				}

				return c.Delete(ctx, obj, opts...)
			},
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
				opts ...client.GetOption) error {
				if _, ok := obj.(*unstructured.Unstructured); ok && failReadOf != "" && key.Name == failReadOf {
					return fmt.Errorf("injected provider read failure")
				}

				return c.Get(ctx, key, obj, opts...)
			},
		})
		r, req := newValidationRequestTestSetup(ctx, vrName, validationRequestTestCase{
			config: twoTestConfig(false, false), client: intercepted, nodeNames: nodeNames,
			spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{
				{Name: nodeNames[0]}, {Name: nodeNames[1]}}},
		})
		vr := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)

		var running []*v1alpha1.TestGroupStatus

		for i := range vr.Status.TestGroups {
			if vr.Status.TestGroups[i].Phase == v1alpha1.PhaseRunning {
				running = append(running, &vr.Status.TestGroups[i])
			}
		}

		Expect(running).To(HaveLen(2))

		objectA := running[0].Attempts[0].ObjectName
		objectB := running[1].Attempts[0].ObjectName
		Expect(updateObjectStatus(ctx, objectA, testSuccessCondType)).To(Succeed())

		failDelete = true
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, &vr)).To(Succeed())
		Expect(attemptPhaseOf(&vr, objectA)).To(Equal(v1alpha1.PhaseSucceeded))

		failDelete, failReadOf = false, objectB
		_, err = r.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred())

		providerA := &unstructured.Unstructured{}
		providerA.SetGroupVersionKind(testJobGVK)
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
			Name: objectA, Namespace: testNamespace}, providerA))).To(BeTrue(),
			"the persisted attempt is cleaned up even though the other group could not be read")
	})
})

// A restart can remap a test or its provider key to a different served resource.
func remapProvider(cfg *v1alpha1.ValidationConfiguration, key string) {
	provider := cfg.Spec.Providers["test-provider"]
	provider.APIGroup, provider.Version, provider.Kind, provider.Resource = "batch", "v1", "Job", "jobs"
	cfg.Spec.Providers[key] = provider
	test := cfg.Spec.Tests["basic"]
	test.Provider = key
	cfg.Spec.Tests["basic"] = test
}

// Scope guards for a different request, a different namespace, and a non-provider resource.
func createCancellationControls(ctx context.Context, job *unstructured.Unstructured) []client.Object {
	other := &unstructured.Unstructured{}
	other.SetGroupVersionKind(testJobGVK)
	other.SetNamespace(job.GetNamespace())
	other.SetName("other-" + job.GetName())
	owners := job.GetOwnerReferences()
	owners[0].UID = "different-request"
	other.SetOwnerReferences(owners)

	outside := &unstructured.Unstructured{}
	outside.SetGroupVersionKind(testJobGVK)
	outside.SetName(job.GetName())
	outside.SetNamespace("kube-system")
	outside.SetOwnerReferences(job.GetOwnerReferences())

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job.GetName(), Namespace: testNamespace, OwnerReferences: job.GetOwnerReferences()},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "hold", Image: "example.invalid/unused"}}},
	}

	controls := []client.Object{other, outside, pod}
	for _, obj := range controls {
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, obj))).To(Succeed())
		})
	}

	return controls
}

func attemptPhaseOf(vr *v1alpha1.ValidationRequest, objectName string) v1alpha1.Phase {
	for _, g := range vr.Status.TestGroups {
		for _, a := range g.Attempts {
			if a.ObjectName == objectName {
				return a.Phase
			}
		}
	}

	return ""
}
