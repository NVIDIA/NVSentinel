// Copyright (c) 2025, NVIDIA CORPORATION. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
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
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	prmproto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nvidia/nvsentinel/janitor/api/v1alpha1"
	"github.com/nvidia/nvsentinel/janitor/pkg/config"
	"github.com/nvidia/nvsentinel/janitor/pkg/gpuservices"
	"github.com/nvidia/nvsentinel/janitor/pkg/metrics"
)

// TODO: we cannot use a real instance of NodeLock in these tests because of the existing locking functionality in the
// isReady method of this controller which prevents concurrent GPUResets on the same node. The locking functionality in
// NodeLock will take precedence over the existing logic in this controller. As a result, we should remove the locking
// functionality in isReady and remove the corresponding tests.
type mockNodeLock struct {
	contended bool
	holder    *metav1.OwnerReference
	holderErr error
	// retryUnlock is the result of CheckUnlock, and unlockChecks counts its calls.
	retryUnlock  bool
	unlockChecks int
}

func (m *mockNodeLock) LockNode(ctx context.Context, maintenanceObject client.Object, nodeName string) bool {
	return !m.contended
}

func (m *mockNodeLock) GetHolder(ctx context.Context, nodeName string) (*metav1.OwnerReference, error) {
	return m.holder, m.holderErr
}

func (m *mockNodeLock) CheckUnlock(ctx context.Context, maintenanceObject client.Object, nodeName string) (retryUnlock bool) {
	m.unlockChecks++

	return m.retryUnlock
}

// staleGetClient returns a fixed copy of a GPUReset for every Get, as a cache that has not received the last write
// does. envtest cannot produce this cache lag deterministically. All other calls go to the wrapped client, so the
// writes still go to the API server.
type staleGetClient struct {
	client.Client
	stale *v1alpha1.GPUReset
}

func (c *staleGetClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object,
	opts ...client.GetOption) error {
	if gr, ok := obj.(*v1alpha1.GPUReset); ok {
		c.stale.DeepCopyInto(gr)
		return nil
	}

	return c.Client.Get(ctx, key, obj, opts...)
}

// delayedJobClient holds a create request until the test simulates its late arrival.
type delayedJobClient struct {
	client.Client
	pending *batchv1.Job
}

func (c *delayedJobClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if job, ok := obj.(*batchv1.Job); ok {
		c.pending = job.DeepCopy()
		return context.DeadlineExceeded
	}

	return c.Client.Create(ctx, obj, opts...)
}

// missingJobCache simulates a Job informer that has not observed the Job yet.
type missingJobCache struct {
	client.Client
}

func (c *missingJobCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object,
	opts ...client.GetOption) error {
	if _, ok := obj.(*batchv1.Job); ok {
		return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
	}

	return c.Client.Get(ctx, key, obj, opts...)
}

// failOutcomeClient fails the status patch of a GPUReset that has the Succeeded condition with err, as an API server
// that refuses the outcome write does. When onFail is set, it runs each time a patch is failed, before the error is
// returned, so that a test can observe the state at the moment of the outcome write. All other calls go to the
// wrapped client, so the writes that it does not fail still go to the API server.
type failOutcomeClient struct {
	client.Client
	err    error
	onFail func()
}

func (c *failOutcomeClient) Status() client.SubResourceWriter {
	return &failOutcomeStatusWriter{SubResourceWriter: c.Client.Status(), err: c.err, onFail: c.onFail}
}

type failOutcomeStatusWriter struct {
	client.SubResourceWriter
	err    error
	onFail func()
}

func (w *failOutcomeStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch,
	opts ...client.SubResourcePatchOption) error {
	if gr, ok := obj.(*v1alpha1.GPUReset); ok &&
		meta.FindStatusCondition(gr.Status.Conditions, string(v1alpha1.Succeeded)) != nil {
		if w.onFail != nil {
			w.onFail()
		}

		return w.err
	}

	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// devicePluginDeployLabels returns the deploy labels that GPU Operator sets on a GPU node in device plugin mode for
// the operands that the gpu-operator service manager tears down.
func devicePluginDeployLabels() map[string]string {
	return map[string]string{
		"nvidia.com/gpu.deploy.device-plugin":         "true",
		"nvidia.com/gpu.deploy.dcgm":                  "true",
		"nvidia.com/gpu.deploy.dcgm-exporter":         "true",
		"nvidia.com/gpu.deploy.gpu-feature-discovery": "true",
	}
}

// draDeployLabels returns the deploy labels that GPU Operator sets on a GPU node in DRA mode.
func draDeployLabels() map[string]string {
	return map[string]string{
		"nvidia.com/gpu.deploy.driver":            "true",
		"nvidia.com/gpu.deploy.dra-driver":        "true",
		"nvidia.com/gpu.deploy.dra-validator":     "true",
		"nvidia.com/gpu.deploy.dcgm-dra":          "true",
		"nvidia.com/gpu.deploy.dcgm-exporter-dra": "true",
	}
}

// devicePluginOperandPodLabels returns the pod labels of the GPU Operator operands that the gpu-operator service
// manager tears down in device plugin mode.
func devicePluginOperandPodLabels() []map[string]string {
	return []map[string]string{
		{"app": "nvidia-device-plugin-daemonset", "app.kubernetes.io/managed-by": "gpu-operator"},
		{"app": "nvidia-dcgm", "app.kubernetes.io/managed-by": "gpu-operator"},
		{"app": "nvidia-dcgm-exporter", "app.kubernetes.io/managed-by": "gpu-operator"},
		{"app": "gpu-feature-discovery", "app.kubernetes.io/managed-by": "gpu-operator"},
	}
}

// draOperandPodLabels returns the pod labels of the GPU Operator operands that the gpu-operator service manager tears
// down in DRA mode. GPU Operator does not set the managed-by label on them.
func draOperandPodLabels() []map[string]string {
	return []map[string]string{
		{"app": "nvidia-dcgm-dra"},
		{"app": "nvidia-dcgm-exporter-dra"},
	}
}

// markJobFailed sets the terminal Failed condition the way the Job controller does: the API server requires a
// startTime and a FailureTarget condition before it accepts Failed=True.
func markJobFailed(job *batchv1.Job) {
	now := metav1.Now()
	job.Status.StartTime = &now
	job.Status.Failed = 1
	for _, condType := range []batchv1.JobConditionType{batchv1.JobFailureTarget, batchv1.JobFailed} {
		job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{
			Type: condType, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded", LastTransitionTime: now,
		})
	}
}

// expectOutcome checks the Succeeded condition of a completed GPUReset: its status, and the reason, message and
// transition time it shares with the Complete condition.
func expectOutcome(reset *v1alpha1.GPUReset, status metav1.ConditionStatus, reason v1alpha1.GPUResetReason) {
	GinkgoHelper()

	succeeded := meta.FindStatusCondition(reset.Status.Conditions, string(v1alpha1.Succeeded))
	Expect(succeeded).NotTo(BeNil(), "the Succeeded condition is missing")
	Expect(succeeded.Status).To(Equal(status))
	Expect(succeeded.Reason).To(Equal(string(reason)))

	complete := meta.FindStatusCondition(reset.Status.Conditions, string(v1alpha1.Complete))
	Expect(complete).NotTo(BeNil(), "the Complete condition is missing")
	Expect(complete.Status).To(Equal(metav1.ConditionTrue))
	Expect(succeeded.Message).To(Equal(complete.Message))
	Expect(succeeded.LastTransitionTime.Equal(&complete.LastTransitionTime)).To(BeTrue(),
		"the Succeeded condition has the transition time of the Complete condition")
}

// expectNoOutcomeInProgress is for use inside an Eventually. It stops the Eventually at once, and fails it, when a
// GPUReset without a completion time has the Succeeded condition. A retried assertion is not sufficient: an outcome
// that is present for one reconcile before the completion would be retried, and the Eventually would then pass.
func expectNoOutcomeInProgress(reset *v1alpha1.GPUReset) {
	if reset.Status.CompletionTime == nil &&
		meta.FindStatusCondition(reset.Status.Conditions, string(v1alpha1.Succeeded)) != nil {
		StopTrying("a GPUReset in progress has the Succeeded condition").Now()
	}
}

var _ = Describe("GPUReset Controller", func() {
	var reconciler *GPUResetReconciler
	var mgrClient client.Client
	ctx := context.Background()
	var cancel context.CancelFunc

	defaultBackOffLimit := int32(2)
	defaultActiveDeadlineSeconds := int64(180)
	defaultTTLSecondsAfterFinished := int32(86400)
	gpuOperatorServiceManager, err := gpuservices.NewManager("gpu-operator", gpuservices.ManagerSpec{})
	Expect(err).NotTo(HaveOccurred())
	privileged := true
	defaultSecurityContext := corev1.SecurityContext{Privileged: &privileged}
	defaultResources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("128Mi"),
		},
	}

	BeforeEach(func() {
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  k8sClient.Scheme(),
			Metrics: server.Options{BindAddress: "0"},
		})
		Expect(err).NotTo(HaveOccurred())

		mgrClient = mgr.GetClient()

		Expect(mgr.GetFieldIndexer().IndexField(ctx, &v1alpha1.GPUReset{}, "spec.nodeName", func(obj client.Object) []string {
			gr := obj.(*v1alpha1.GPUReset)
			if gr.Spec.NodeName == "" {
				return nil
			}
			return []string{gr.Spec.NodeName}
		})).To(Succeed())
		Expect(mgr.GetFieldIndexer().IndexField(ctx, &corev1.Pod{}, "spec.nodeName", podNodeNameIndexer)).To(Succeed())

		janitorNamespace := &corev1.Namespace{
			Name: "dgxc-janitor-system",
		}
		err = mgrClient.Create(ctx, janitorNamespace)
		Expect(client.IgnoreAlreadyExists(err)).NotTo(HaveOccurred())

		testServiceManager := gpuOperatorServiceManager

		customTemplate := &batchv1.JobTemplateSpec{
			Namespace: "default",
			Labels: map[string]string{
				"test.label": "true",
			},
			Annotations: map[string]string{
				"test.annotation": "true",
			},
			Spec: batchv1.JobSpec{
				BackoffLimit:            &defaultBackOffLimit,
				ActiveDeadlineSeconds:   &defaultActiveDeadlineSeconds,
				TTLSecondsAfterFinished: &defaultTTLSecondsAfterFinished,
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyOnFailure,
						Containers: []corev1.Container{
							{
								Name:            "gpu-reset",
								Image:           "nvcr.io/nv-ngc-devops/gpu-reset:latest",
								SecurityContext: &defaultSecurityContext,
								Resources:       defaultResources,
							},
						},
					},
				},
			},
		}

		reconciler = &GPUResetReconciler{
			Client:       mgrClient,
			APIReader:    k8sClient,
			Scheme:       k8sClient.Scheme(),
			FieldIndexer: mgr.GetFieldIndexer(),
			Config: &config.GPUResetControllerConfig{
				ServiceManager:      testServiceManager,
				ResolvedJobTemplate: customTemplate,
				Timeout:             30 * time.Minute,
			},
			NodeLock:       &mockNodeLock{},
			serviceManager: testServiceManager,
		}

		// Default simulated pod status check helpers
		reconciler.checkPodsTerminatedFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
			return true, nil
		}
		reconciler.checkPodsReadyFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
			return true, nil
		}
		// Default simulated detection: the device plugin mode operands run on the node.
		reconciler.runningAppsFn = func(_ context.Context, _ string, apps []gpuservices.AppSpec) ([]gpuservices.AppSpec, error) {
			running := make([]gpuservices.AppSpec, 0, len(apps))
			for _, app := range apps {
				if _, ok := devicePluginDeployLabels()[app.NodeLabel]; ok {
					running = append(running, app)
				}
			}
			return running, nil
		}

		var testCtx context.Context
		testCtx, cancel = context.WithCancel(ctx)
		go func() {
			defer GinkgoRecover()
			Expect(mgr.Start(testCtx)).To(Succeed())
		}()
	})

	AfterEach(func() {
		// reset metrics
		metrics.GPUResetRequestsTotal.Reset()
		metrics.GPUResetRequestsCompletedTotal.Reset()
		metrics.GPUResetDurationSeconds.Reset()
		metrics.GPUResetActiveRequests.Reset()
		metrics.GPUResetFailureReasonsTotal.Reset()

		cancel()
	})

	Context("Node lock contention", func() {
		DescribeTable("evaluates selector overlap",
			func(incomingSelector, holderSelector *v1alpha1.GPUSelector, expectTerminal bool) {
				t := GinkgoT()
				suffix := fmt.Sprintf("%d", time.Now().UnixNano())
				nodeName := "contention-node-" + suffix
				holder := &v1alpha1.GPUReset{
					ObjectMeta: metav1.ObjectMeta{Name: "holder-" + suffix},
					Spec: v1alpha1.GPUResetSpec{
						NodeName: nodeName,
						Selector: holderSelector,
					},
				}
				incoming := &v1alpha1.GPUReset{
					ObjectMeta: metav1.ObjectMeta{Name: "incoming-" + suffix},
					Spec: v1alpha1.GPUResetSpec{
						NodeName: nodeName,
						Selector: incomingSelector,
					},
				}

				require.NoError(t, k8sClient.Create(ctx, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: nodeName},
				}))
				require.NoError(t, k8sClient.Create(ctx, holder))
				require.NoError(t, k8sClient.Create(ctx, incoming))
				DeferCleanup(func() {
					require.NoError(t, client.IgnoreNotFound(k8sClient.Delete(ctx, incoming)))
					require.NoError(t, client.IgnoreNotFound(k8sClient.Delete(ctx, holder)))
					require.NoError(t, client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Node{
						ObjectMeta: metav1.ObjectMeta{Name: nodeName},
					})))
				})

				Eventually(func(g Gomega) {
					var cachedHolder v1alpha1.GPUReset
					g.Expect(mgrClient.Get(ctx, types.NamespacedName{Name: holder.Name}, &cachedHolder)).To(Succeed())
					var cachedIncoming v1alpha1.GPUReset
					g.Expect(mgrClient.Get(ctx, types.NamespacedName{Name: incoming.Name}, &cachedIncoming)).To(Succeed())
				}, "10s", "100ms").Should(Succeed())

				reconciler.NodeLock = &mockNodeLock{
					contended: true,
					holder: &metav1.OwnerReference{
						Kind: "GPUReset",
						Name: holder.Name,
						UID:  holder.UID,
					},
				}

				result, err := reconciler.Reconcile(ctx, ctrl.Request{
					NamespacedName: types.NamespacedName{Name: incoming.Name},
				})
				require.NoError(t, err)

				var updated v1alpha1.GPUReset
				require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: incoming.Name}, &updated))

				if !expectTerminal {
					assert.Equal(t, 2*time.Second, result.RequeueAfter)
					assert.Nil(t, updated.Status.CompletionTime)

					return
				}

				assert.Equal(t, ctrl.Result{}, result)
				require.NotNil(t, updated.Status.CompletionTime)
				assert.Equal(t, v1alpha1.ResetFailed, updated.Status.Phase)

				condition := meta.FindStatusCondition(updated.Status.Conditions, string(v1alpha1.Complete))
				require.NotNil(t, condition)
				assert.Equal(t, string(v1alpha1.ReasonGPUAlreadyUnderMaintenance), condition.Reason)
				assert.Equal(t, fmt.Sprintf("GPUReset/%s is active for this node", holder.Name), condition.Message)

				outcome := meta.FindStatusCondition(updated.Status.Conditions, string(v1alpha1.Succeeded))
				require.NotNil(t, outcome)
				assert.Equal(t, metav1.ConditionFalse, outcome.Status)
				assert.Equal(t, string(v1alpha1.ReasonGPUAlreadyUnderMaintenance), outcome.Reason)
			},
			Entry(
				"matching UUIDs set terminal status",
				&v1alpha1.GPUSelector{UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"}},
				&v1alpha1.GPUSelector{UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"}},
				true,
			),
			Entry(
				"a nil selector overlaps a specific GPU",
				nil,
				&v1alpha1.GPUSelector{UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"}},
				true,
			),
			Entry(
				"an empty selector overlaps a specific GPU",
				&v1alpha1.GPUSelector{},
				&v1alpha1.GPUSelector{UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"}},
				true,
			),
			Entry(
				"matching PCI bus IDs set terminal status",
				&v1alpha1.GPUSelector{PCIBusIDs: []string{"0000:01:00.0"}},
				&v1alpha1.GPUSelector{PCIBusIDs: []string{"0000:01:00.0"}},
				true,
			),
			Entry(
				"known distinct GPU UUIDs remain queued",
				&v1alpha1.GPUSelector{UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"}},
				&v1alpha1.GPUSelector{UUIDs: []string{"GPU-b2c3d4e5-f6a7-b8c9-d0e1-f2a3b4c5d6e7"}},
				false,
			),
		)
	})

	Context("Successful Workflow with GPU Service Manager", func() {
		var nodeName = "success-test-node"
		var resetName = "success-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node

		BeforeEach(func() {
			By("Creating a test node")
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
		})

		AfterEach(func() {
			By("Cleaning up resources")
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList)).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should reconcile a GPUReset through all states successfully", func() {
			By("Creating a new GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the status to be initialized")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Ready))).NotTo(BeNil())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetPending))
			}, "10s", "250ms").Should(Succeed())
			Expect(controllerutil.ContainsFinalizer(&updatedReset, gpuResetFinalizer)).To(BeTrue())

			By("Waiting for the reset to be scheduled")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Ready))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetPending))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Ready)).Reason).To(Equal(string(v1alpha1.ReasonReadyForReset)))

			By("Waiting for services to be torn down")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())

			By("Waiting for the reset job to be created")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetInProgress))

				// wait for the job to exist
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				var createdJob batchv1.Job
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())

				cond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCreated))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonResetJobCreationSucceeded)))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCreated)).Reason).To(Equal(string(v1alpha1.ReasonResetJobCreationSucceeded)))

			By("Simulating the job succeeding")
			var createdJob batchv1.Job
			jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
			Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			createdJob.Status.Succeeded = 1
			Expect(k8sClient.Status().Update(ctx, &createdJob)).To(Succeed())

			By("Verifying the Job's Pod template has configured labels")
			Expect(createdJob.ObjectMeta.Labels).To(HaveKeyWithValue("test.label", "true"))

			By("Verifying the Job's Pod template has configured annotations")
			Expect(createdJob.ObjectMeta.Annotations).To(HaveKeyWithValue("test.annotation", "true"))

			By("Verifying the Job's Pod template container has the correct env var")
			var targetContainer corev1.Container
			containerFound := false
			for _, c := range createdJob.Spec.Template.Spec.Containers {
				if c.Name == "gpu-reset" {
					targetContainer = c
					containerFound = true
					break
				}
			}
			Expect(containerFound).To(BeTrue(), "Expected to find container in job template")

			expectedEnvVar := corev1.EnvVar{
				Name:  "NVIDIA_GPU_RESETS",
				Value: "GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6",
			}
			Expect(targetContainer.Env).To(ContainElement(expectedEnvVar))

			By("Waiting for the job to be marked as completed")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted)).Reason).To(Equal(string(v1alpha1.ReasonResetJobSucceeded)))

			By("Simulating pods becoming ready for service restoration")
			reconciler.checkPodsReadyFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}

			By("Waiting for services to be restored")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesRestored))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesRestored)).Reason).To(Equal(string(v1alpha1.ReasonServiceRestoreSucceeded)))

			By("Waiting for the reset to be marked as complete")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetSucceeded))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete)).Reason).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
			expectOutcome(&updatedReset, metav1.ConditionTrue, v1alpha1.ReasonGPUResetSucceeded)
		})
	})

	Context("Successful workflow with GPU Service Manager when node is deleted", func() {
		var nodeName = "success-test-node-deleted"
		var resetName = "success-test-reset-node-deleted"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node

		BeforeEach(func() {
			By("Creating a test node")
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
		})

		AfterEach(func() {
			By("Cleaning up resources")
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList)).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should reconcile a GPUReset through all states successfully when node is deleted", func() {
			By("Creating a new GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the status to be initialized")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Ready))).NotTo(BeNil())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetPending))
			}, "10s", "250ms").Should(Succeed())
			Expect(controllerutil.ContainsFinalizer(&updatedReset, gpuResetFinalizer)).To(BeTrue())

			By("Waiting for the reset to be scheduled")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Ready))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetPending))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Ready)).Reason).To(Equal(string(v1alpha1.ReasonReadyForReset)))

			By("Waiting for services to be torn down")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())

			By("Waiting for the reset job to be created")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetInProgress))

				// wait for the job to exist
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				var createdJob batchv1.Job
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())

				cond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCreated))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonResetJobCreationSucceeded)))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCreated)).Reason).To(Equal(string(v1alpha1.ReasonResetJobCreationSucceeded)))

			By("Simulating the job succeeding")
			var createdJob batchv1.Job
			jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
			Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			createdJob.Status.Succeeded = 1
			Expect(k8sClient.Status().Update(ctx, &createdJob)).To(Succeed())

			By("Waiting for the job to be marked as completed")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted)).Reason).To(Equal(string(v1alpha1.ReasonResetJobSucceeded)))

			By("Deleting the node resource mid-workflow")
			Expect(k8sClient.Delete(ctx, node)).To(Succeed())

			By("Waiting for services to be restored")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesRestored))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesRestored)).Reason).To(Equal(string(v1alpha1.ReasonSkipped)))

			By("Waiting for the reset to be marked as complete")
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetSucceeded))
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete)).Reason).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
			expectOutcome(&updatedReset, metav1.ConditionTrue, v1alpha1.ReasonGPUResetSucceeded)
		})
	})

	Context("Successful Workflow without GPU Service Manager (no-op service teardown/restoration)", func() {
		var nodeName = "noop-test-node"
		var resetName = "noop-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node
		var originalManager gpuservices.Manager

		BeforeEach(func() {
			By("Creating a test node")
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())

			originalManager = reconciler.Config.ServiceManager

			noopManager, err := gpuservices.NewManager("", gpuservices.ManagerSpec{})
			Expect(err).NotTo(HaveOccurred())

			reconciler.Config.ServiceManager = noopManager
			reconciler.serviceManager = noopManager
		})

		AfterEach(func() {
			reconciler.Config.ServiceManager = originalManager
			reconciler.serviceManager = originalManager

			By("Cleaning up resources")
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList)).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should refuse the reset on a node that is neither cordoned nor quarantined", func() {
			reconciler.Config.RequireNodeOutOfService = new(true)
			Expect(k8sClient.Create(ctx, &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{NodeName: nodeName},
			})).To(Succeed())
			// The refused GPUReset keeps its finalizer. Remove it so that the next spec can reuse the name.
			DeferCleanup(func() {
				Eventually(func(g Gomega) {
					var reset v1alpha1.GPUReset
					err := k8sClient.Get(ctx, typeNamespacedName, &reset)
					if apierrors.IsNotFound(err) {
						return
					}
					g.Expect(err).NotTo(HaveOccurred())

					if controllerutil.ContainsFinalizer(&reset, gpuResetFinalizer) {
						controllerutil.RemoveFinalizer(&reset, gpuResetFinalizer)
						g.Expect(k8sClient.Update(ctx, &reset)).To(Succeed())
					}
					g.Expect(k8sClient.Delete(ctx, &reset)).To(Or(Succeed(), MatchError(ContainSubstring("not found"))))
				}, "10s", "100ms").Should(Succeed())
			})

			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.ReasonNodeInService)
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())
			Expect(updatedReset.Status.JobRef).To(BeNil())
		})

		It("should skip service handling and complete when no manager is specified", func() {
			By("Creating a new GPUReset without a services manager")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					// GPUServicesManagerName intentionally omitted
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the reset to complete")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())

				if updatedReset.Status.JobRef != nil && !meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted)) {
					var createdJob batchv1.Job
					jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
					if err := k8sClient.Get(ctx, jobKey, &createdJob); err == nil {
						By("Verifying the Job's Pod template has configured labels")
						g.Expect(createdJob.ObjectMeta.Labels).To(HaveKeyWithValue("test.label", "true"))
						By("Verifying the Job's Pod template has configured annotations")
						g.Expect(createdJob.ObjectMeta.Annotations).To(HaveKeyWithValue("test.annotation", "true"))

						By("Verifying the no-op Job's Pod template container has an empty env var")
						var targetContainer corev1.Container
						containerFound := false
						for _, c := range createdJob.Spec.Template.Spec.Containers {
							if c.Name == "gpu-reset" {
								targetContainer = c
								containerFound = true
								break
							}
						}
						g.Expect(containerFound).To(BeTrue(), "Expected to find container in job template")

						// Value is empty because no selector was provided for this test
						expectedEnvVar := corev1.EnvVar{Name: "NVIDIA_GPU_RESETS", Value: ""}
						g.Expect(targetContainer.Env).To(ContainElement(expectedEnvVar))
						createdJob.Status.Succeeded = 1
						g.Expect(k8sClient.Status().Update(ctx, &createdJob)).To(Succeed())
					}
				}

				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "15s", "250ms").Should(Succeed())

			By("Verifying the final state and skipped conditions")
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())

			// Check that teardown was skipped
			condTeardown := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))
			Expect(condTeardown).NotTo(BeNil())
			Expect(condTeardown.Status).To(Equal(metav1.ConditionTrue))
			Expect(condTeardown.Reason).To(Equal(string(v1alpha1.ReasonSkipped)))

			// Check that restore was skipped
			condRestore := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesRestored))
			Expect(condRestore).NotTo(BeNil())
			Expect(condRestore.Status).To(Equal(metav1.ConditionTrue))
			Expect(condRestore.Reason).To(Equal(string(v1alpha1.ReasonSkipped)))

			// Check that the overall reset succeeded
			Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete)).Reason).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetSucceeded))
			expectOutcome(&updatedReset, metav1.ConditionTrue, v1alpha1.ReasonGPUResetSucceeded)

			// Check that the node labels were NOT modified
			var finalNode corev1.Node
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(node), &finalNode)).To(Succeed())
			Expect(finalNode.Labels).To(BeEmpty())
		})
	})

	Context("RestartPolicy Enforcement", func() {
		var nodeName = "tmpl-enf-test-node"
		var resetName = "tmpl-enf-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node

		BeforeEach(func() {
			By("Creating a test node")
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
		})

		AfterEach(func() {
			By("Cleaning up resources")
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList)).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should set a RestartPolicy for the template if absent", func() {
			customTemplate := reconciler.Config.ResolvedJobTemplate.DeepCopy()

			By("Not setting the Job's Pod template RestartPolicy")
			customTemplate.Spec.Template.Spec.RestartPolicy = ""
			reconciler.Config.ResolvedJobTemplate = customTemplate

			By("Creating a new GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the reset job to be created")
			var createdJob batchv1.Job
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())

				// Use the JobRef to poll for the Job itself
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			}, "10s", "250ms").Should(Succeed())

			By("Verifying the Job's Pod template RestartPolicy is set")
			Expect(createdJob.Spec.Template.Spec.RestartPolicy).To(Equal(corev1.RestartPolicyOnFailure))
		})
	})

	Context("Job Creation", func() {
		var nodeName = "job-create-test-node"
		var resetName = "job-create-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node

		BeforeEach(func() {
			By("Creating a test node")
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
		})

		AfterEach(func() {
			By("Cleaning up resources")
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}
			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			// The next spec creates a reset with the same name, so wait until this one is gone.
			Eventually(func(g Gomega) {
				err := k8sClient.Get(ctx, typeNamespacedName, reset)
				if apierrors.IsNotFound(err) {
					return
				}
				g.Expect(err).NotTo(HaveOccurred())

				if controllerutil.ContainsFinalizer(reset, gpuResetFinalizer) {
					controllerutil.RemoveFinalizer(reset, gpuResetFinalizer)
					g.Expect(k8sClient.Update(ctx, reset)).To(Succeed())
				}
			}, "20s", "250ms").Should(Succeed())
			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList)).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should NOT remove pre-existing env vars when adding GPU ID env var", func() {
			By("Configuring container with env var")
			customTemplate := reconciler.Config.ResolvedJobTemplate.DeepCopy()
			customTemplate.Spec.Template.Spec.Containers = []corev1.Container{
				{
					Name:            "gpu-reset",
					Image:           "nvcr.io/nv-ngc-devops/gpu-reset:latest",
					SecurityContext: &defaultSecurityContext,
					Resources:       defaultResources,
					Env:             []corev1.EnvVar{{Name: "PRE_EXISTING_ENV", Value: "foo"}},
				},
			}
			reconciler.Config.ResolvedJobTemplate = customTemplate

			By("Creating a new GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the reset job to be created")
			var updatedReset v1alpha1.GPUReset
			var createdJob batchv1.Job
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())

				// wait for the job to exist
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			}, "10s", "250ms").Should(Succeed())

			Expect(createdJob.Spec.Template.Spec.Containers).To(HaveLen(1))
			targetContainer := createdJob.Spec.Template.Spec.Containers[0]

			By("Verifying the Job's Pod template container has NVIDIA_GPU_RESETS env var with GPU ID")
			expectedEnvVar := corev1.EnvVar{
				Name:  "NVIDIA_GPU_RESETS",
				Value: "GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6",
			}
			Expect(targetContainer.Env).To(ContainElement(expectedEnvVar))

			By("Verifying the Job's Pod template container still has pre-existing env vars")
			Expect(targetContainer.Env).To(ContainElement(corev1.EnvVar{Name: "PRE_EXISTING_ENV", Value: "foo"}))
		})

		It("should set NVIDIA_GPU_RESETS in init containers and use the node of the reset", func() {
			By("Configuring a template with an init container and a different nodeName, as a jobTemplatePatch could")
			customTemplate := reconciler.Config.ResolvedJobTemplate.DeepCopy()
			customTemplate.Spec.Template.Spec.NodeName = "another-node"
			customTemplate.Spec.Template.Spec.InitContainers = []corev1.Container{
				{
					Name:  "stop-provider-daemonsets",
					Image: "provider/reset-hooks:1.0",
					Env:   []corev1.EnvVar{{Name: "NVIDIA_GPU_RESETS", Value: "stale"}},
				},
			}
			reconciler.Config.ResolvedJobTemplate = customTemplate

			By("Creating a new GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the reset job to be created")
			var createdJob batchv1.Job
			Eventually(func(g Gomega) {
				_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())

				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			}, "10s", "250ms").Should(Succeed())

			expectedEnvVar := corev1.EnvVar{
				Name:  "NVIDIA_GPU_RESETS",
				Value: "GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6",
			}

			By("Verifying the init container and the container have NVIDIA_GPU_RESETS with the GPU ID")
			podSpec := createdJob.Spec.Template.Spec
			Expect(podSpec.InitContainers).To(HaveLen(1))
			Expect(podSpec.InitContainers[0].Env).To(Equal([]corev1.EnvVar{expectedEnvVar}))
			Expect(podSpec.Containers).To(HaveLen(1))
			Expect(podSpec.Containers[0].Env).To(ContainElement(expectedEnvVar))

			By("Verifying the Job runs on the node of the reset")
			Expect(podSpec.NodeName).To(Equal(nodeName))
		})
	})

	Context("Failure Scenarios", func() {
		var nodeName = "fail-test-node"
		var resetName = "fail-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node

		BeforeEach(func() {
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
		})

		AfterEach(func() {
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			Eventually(func(g Gomega) {
				err := k8sClient.Get(ctx, typeNamespacedName, reset)
				if apierrors.IsNotFound(err) {
					return
				}
				g.Expect(err).NotTo(HaveOccurred())

				if controllerutil.ContainsFinalizer(reset, gpuResetFinalizer) {
					controllerutil.RemoveFinalizer(reset, gpuResetFinalizer)
					g.Expect(k8sClient.Update(ctx, reset)).To(Succeed())
				}
			}, "20s", "250ms").Should(Succeed())

			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList, client.InNamespace("default"))).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should move to a Failed state if node is not found", func() {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: "non-existent-node",
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			var updatedReset v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
			Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete)).Reason).To(Equal(string(v1alpha1.NodeNotFound)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.NodeNotFound)
		})

		It("should move to Failed state if service teardown times out", func() {
			// Override the default timeout for this specific test
			reconciler.Config.ServiceManager.Spec.TeardownTimeout = 100 * time.Millisecond
			reconciler.serviceManager = reconciler.Config.ServiceManager

			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			// Ensure pods are "never" terminated
			reconciler.checkPodsTerminatedFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return false, nil
			}

			By("Waiting for workflow to enter terminal failure state due to teardown timeout")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var finalReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &finalReset)).To(Succeed())
				g.Expect(finalReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "200ms").Should(Succeed())

			By("Verifying final state")
			var updatedReset v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
			Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
			failedCond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete))
			Expect(failedCond.Reason).To(Equal(string(v1alpha1.ReasonServiceTeardownTimeoutExceeded)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.ReasonServiceTeardownTimeoutExceeded)
		})

		It("should move to Failed state if service restoration times out", func() {
			// Override the default timeout for this specific test
			reconciler.Config.ServiceManager.Spec.RestoreTimeout = 100 * time.Millisecond
			reconciler.serviceManager = reconciler.Config.ServiceManager

			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the job to be finished successfully")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())

				if updatedReset.Status.JobRef != nil && !meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted)) {
					var createdJob batchv1.Job
					jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
					g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
					createdJob.Status.Succeeded = 1
					g.Expect(k8sClient.Status().Update(ctx, &createdJob)).To(Succeed())
				}

				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted))).To(BeTrue())
			}, "10s", "100ms").Should(Succeed())

			// Ensure pods are "never" ready
			reconciler.checkPodsReadyFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return false, nil
			}

			By("Waiting for service restoration to begin")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				cond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesRestored))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonRestoringServices)))
			}, "10s", "100ms").Should(Succeed())

			By("Simulating timeout by updating the LastTransitionTime")
			// Override timeout from the reconciler's config
			overriddenTimeout := reconciler.Config.ServiceManager.Spec.RestoreTimeout
			transitionTime := metav1.NewTime(time.Now().Add(-(overriddenTimeout + 50*time.Millisecond)))
			meta.SetStatusCondition(&updatedReset.Status.Conditions, metav1.Condition{
				Type:               string(v1alpha1.ServicesRestored),
				Status:             metav1.ConditionFalse,
				Reason:             string(v1alpha1.ReasonRestoringServices),
				Message:            "Waiting for services to be restored.",
				LastTransitionTime: transitionTime,
			})
			Expect(k8sClient.Status().Update(ctx, &updatedReset)).To(Succeed())

			By("Waiting for workflow to enter terminal failure state")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var finalReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &finalReset)).To(Succeed())
				g.Expect(finalReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			By("Verifying final state")
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
			Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
			failedCond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete))
			Expect(failedCond.Reason).To(Equal(string(v1alpha1.ReasonRestoreTimeoutExceeded)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.ReasonRestoreTimeoutExceeded)
		})

		It("should keep monitoring an uncached reset Job until it is deleted", func() {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the job to be created")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())

				// wait for job to exist
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				var createdJob batchv1.Job
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			}, "10s", "100ms").Should(Succeed())

			By("Keeping the reset in progress when only the cache misses the Job")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCompleted))).
					NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			originalClient := reconciler.Client
			reconciler.Client = &missingJobCache{Client: originalClient}
			DeferCleanup(func() { reconciler.Client = originalClient })

			_, err := reconciler.checkJobStatus(ctx, &updatedReset)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
			Expect(updatedReset.Status.CompletionTime).To(BeNil())

			By("Manually deleting the job")
			jobToDelete := &batchv1.Job{
				Name:      updatedReset.Status.JobRef.Name,
				Namespace: updatedReset.Status.JobRef.Namespace,
			}
			Expect(k8sClient.Delete(ctx, jobToDelete, client.PropagationPolicy(metav1.DeletePropagationBackground))).To(Succeed())

			By("Waiting for workflow to enter terminal failure state")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var finalReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &finalReset)).To(Succeed())
				g.Expect(finalReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			By("Verifying final state")
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
			Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
			failedCond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete))
			Expect(failedCond.Reason).To(Equal(string(v1alpha1.ReasonResetJobNotFound)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.ReasonResetJobNotFound)
		})

		It("should restore services and move to a Failed state if job fails", func() {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for the job to be created")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				expectNoOutcomeInProgress(&updatedReset)
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())

				// wait for job to exist
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				var createdJob batchv1.Job
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			}, "10s", "100ms").Should(Succeed())

			By("Simulating job failure")
			var createdJob batchv1.Job
			jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
			Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			markJobFailed(&createdJob)
			Expect(k8sClient.Status().Update(ctx, &createdJob)).To(Succeed())

			reconciler.checkPodsReadyFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}

			By("Waiting for workflow to complete")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var finalReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &finalReset)).To(Succeed())
				expectNoOutcomeInProgress(&finalReset)
				g.Expect(finalReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			By("Verifying final state")
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
			Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesRestored))).To(BeTrue())
			Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Complete))).To(BeTrue())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Complete)).Reason).To(Equal(string(v1alpha1.ReasonResetJobFailed)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.ReasonResetJobFailed)
		})
	})

	Context("Outcome of a GPUReset completed without the Succeeded condition", func() {
		const resetName = "completed-without-outcome"
		const nodeName = "completed-node"
		typeNamespacedName := types.NamespacedName{Name: resetName}

		AfterEach(func() {
			reset := &v1alpha1.GPUReset{Name: resetName}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, reset))).To(Succeed())
			Eventually(func(g Gomega) {
				err := k8sClient.Get(ctx, typeNamespacedName, reset)
				if apierrors.IsNotFound(err) {
					return
				}
				g.Expect(err).NotTo(HaveOccurred())

				if controllerutil.ContainsFinalizer(reset, gpuResetFinalizer) {
					controllerutil.RemoveFinalizer(reset, gpuResetFinalizer)
					g.Expect(k8sClient.Update(ctx, reset)).To(Succeed())
				}
				g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, reset))).To(BeTrue())
			}, "10s", "100ms").Should(Succeed())
		})

		// createWithStatus creates a GPUReset with the given status, and waits until the reconciler's cache has it, so
		// that the reconcile reads that status. It returns the GPUReset as the API server stored it.
		createWithStatus := func(status v1alpha1.GPUResetStatus) v1alpha1.GPUReset {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{NodeName: nodeName},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			reset.Status = status
			Expect(k8sClient.Status().Update(ctx, reset)).To(Succeed())

			Eventually(func(g Gomega) {
				var cached v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
				g.Expect(cached.ResourceVersion).To(Equal(reset.ResourceVersion))
			}, "10s", "100ms").Should(Succeed())

			return *reset
		}

		// createCompleted creates a GPUReset with the status of one that completed with the given phase and
		// conditions.
		createCompleted := func(phase v1alpha1.GPUResetPhase, conditions ...metav1.Condition) v1alpha1.GPUReset {
			now := metav1.Now()

			return createWithStatus(v1alpha1.GPUResetStatus{
				Phase:          phase,
				StartTime:      &now,
				CompletionTime: &now,
				Conditions:     conditions,
			})
		}

		condition := func(condType v1alpha1.GPUResetConditionType, status metav1.ConditionStatus,
			reason v1alpha1.GPUResetReason, message string) metav1.Condition {
			return metav1.Condition{
				Type:               string(condType),
				Status:             status,
				Reason:             string(reason),
				Message:            message,
				LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second)),
			}
		}

		DescribeTable("records the outcome from the Complete condition",
			func(phase v1alpha1.GPUResetPhase, reason v1alpha1.GPUResetReason, want metav1.ConditionStatus) {
				createCompleted(phase, condition(v1alpha1.Complete, metav1.ConditionTrue, reason, "finished earlier"))

				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				Expect(err).NotTo(HaveOccurred())

				var updated v1alpha1.GPUReset
				Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
				expectOutcome(&updated, want, reason)
				Expect(updated.Status.Phase).To(Equal(phase))
			},
			Entry("a reset that worked", v1alpha1.ResetSucceeded, v1alpha1.ReasonGPUResetSucceeded, metav1.ConditionTrue),
			Entry("a reset that failed", v1alpha1.ResetFailed, v1alpha1.ReasonResetJobFailed, metav1.ConditionFalse),
			// The restoration after a failed reset sets the phase to InProgress. The phase stays InProgress when the
			// node is deleted before the labels are restored.
			Entry("a failed reset whose restoration changed the phase to InProgress",
				v1alpha1.ResetInProgress, v1alpha1.ReasonResetJobCreationFailed, metav1.ConditionFalse),
		)

		It("should leave an outcome that is already recorded", func() {
			// The recorded outcome differs from the one the Complete condition gives, so a write of the derived
			// outcome changes the GPUReset.
			recorded := condition(v1alpha1.Succeeded, metav1.ConditionFalse, v1alpha1.ReasonInternalError, "set earlier")
			created := createCompleted(v1alpha1.ResetFailed,
				condition(v1alpha1.Complete, metav1.ConditionTrue, v1alpha1.ReasonResetJobFailed, "finished earlier"),
				recorded,
			)

			for range 3 {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				Expect(err).NotTo(HaveOccurred())
			}

			var updated v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			Expect(updated.ResourceVersion).To(Equal(created.ResourceVersion), "the GPUReset was written")
			succeeded := meta.FindStatusCondition(updated.Status.Conditions, string(v1alpha1.Succeeded))
			Expect(succeeded).NotTo(BeNil())
			Expect(succeeded.Status).To(Equal(recorded.Status))
			Expect(succeeded.Reason).To(Equal(recorded.Reason))
			Expect(succeeded.Message).To(Equal(recorded.Message))
			Expect(succeeded.LastTransitionTime.Equal(&recorded.LastTransitionTime)).To(BeTrue())
		})

		It("should not record an outcome without a Complete condition", func() {
			created := createCompleted(v1alpha1.ResetFailed)

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			var updated v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			Expect(updated.ResourceVersion).To(Equal(created.ResourceVersion), "the GPUReset was written")
			Expect(meta.FindStatusCondition(updated.Status.Conditions, string(v1alpha1.Succeeded))).To(BeNil())
		})

		It("should write the same outcome again from a stale read without changing the GPUReset", func() {
			stale := createCompleted(v1alpha1.ResetFailed,
				condition(v1alpha1.Complete, metav1.ConditionTrue, v1alpha1.ReasonResetJobFailed, "finished earlier"))
			reconciler.Client = &staleGetClient{Client: mgrClient, stale: &stale}

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			var first v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &first)).To(Succeed())
			Expect(first.ResourceVersion).NotTo(Equal(stale.ResourceVersion))
			expectOutcome(&first, metav1.ConditionFalse, v1alpha1.ReasonResetJobFailed)

			By("Reconciling again from the read that does not have the outcome")
			for range 3 {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				Expect(err).NotTo(HaveOccurred())
			}

			var updated v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			Expect(updated.ResourceVersion).To(Equal(first.ResourceVersion), "the GPUReset was written again")
			Expect(updated.Status).To(Equal(first.Status))
		})

		It("should release the node lock of a settled GPUReset, and then return a failed outcome write", func() {
			createCompleted(v1alpha1.ResetFailed,
				condition(v1alpha1.Complete, metav1.ConditionTrue, v1alpha1.ReasonResetJobFailed, "finished earlier"))
			injected := apierrors.NewInternalError(errors.New("the outcome write is refused"))
			lock := &mockNodeLock{}
			reconciler.NodeLock = lock
			// unlockChecksAtWrite records how often the node lock was released when the outcome write was tried.
			unlockChecksAtWrite := -1
			reconciler.Client = &failOutcomeClient{Client: mgrClient, err: injected, onFail: func() {
				unlockChecksAtWrite = lock.unlockChecks
			}}

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(unlockChecksAtWrite).NotTo(Equal(-1), "the reconcile did not try the outcome write")
			Expect(unlockChecksAtWrite).To(Equal(1), "the reconcile tried the outcome write before it released the node lock")
			Expect(lock.unlockChecks).To(Equal(1), "the reconcile did not release the node lock")
			Expect(err).To(MatchError(injected))
		})

		It("should requeue a settled GPUReset without recording the outcome when the release of the node lock asks for a requeue", func() {
			created := createCompleted(v1alpha1.ResetFailed,
				condition(v1alpha1.Complete, metav1.ConditionTrue, v1alpha1.ReasonResetJobFailed, "finished earlier"))
			lock := &mockNodeLock{retryUnlock: true}
			reconciler.NodeLock = lock

			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeNumerically(">", 0))
			Expect(lock.unlockChecks).To(Equal(1))

			var updated v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			Expect(updated.ResourceVersion).To(Equal(created.ResourceVersion), "the GPUReset was written")
			Expect(meta.FindStatusCondition(updated.Status.Conditions, string(v1alpha1.Succeeded))).To(BeNil())
		})

		It("should record the outcome of a failed GPUReset when its pending restoration has ended", func() {
			By("Creating the node with the labels of the stopped services")
			tornDownLabels := devicePluginDeployLabels()
			for label := range tornDownLabels {
				tornDownLabels[label] = "false"
			}
			node := &corev1.Node{Name: nodeName, Labels: tornDownLabels}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, node))).To(Succeed())
			})
			Eventually(func(g Gomega) {
				g.Expect(mgrClient.Get(ctx, types.NamespacedName{Name: nodeName}, &corev1.Node{})).To(Succeed())
			}, "10s", "100ms").Should(Succeed())

			By("Creating a GPUReset that an older janitor failed before the restoration started")
			now := metav1.Now()
			createWithStatus(v1alpha1.GPUResetStatus{
				Phase:          v1alpha1.ResetFailed,
				StartTime:      &now,
				CompletionTime: &now,
				ManagedServices: &v1alpha1.ManagedServicesStatus{
					NodeLabels: slices.Sorted(maps.Keys(tornDownLabels)),
				},
				Conditions: []metav1.Condition{
					condition(v1alpha1.ServicesTornDown, metav1.ConditionTrue, v1alpha1.ReasonServiceTeardownSucceeded,
						"torn down"),
					condition(v1alpha1.Complete, metav1.ConditionTrue, v1alpha1.ReasonResetJobCreationFailed, "held"),
				},
			})

			By("Reconciling until the restoration has ended: the GPUReset has no outcome while the restoration runs")
			var restored v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &restored)).To(Succeed())
				if meta.FindStatusCondition(restored.Status.Conditions, string(v1alpha1.Succeeded)) != nil {
					StopTrying("the GPUReset has the Succeeded condition while its restoration runs").Now()
				}

				cond := meta.FindStatusCondition(restored.Status.Conditions, string(v1alpha1.ServicesRestored))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonResetJobCreationFailed)))
			}, "10s", "100ms").Should(Succeed())

			var restoredNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &restoredNode)).To(Succeed())
			Expect(restoredNode.Labels).To(Equal(devicePluginDeployLabels()))

			By("Reconciling once more, after the cache has the end of the restoration: the outcome is recorded")
			Eventually(func(g Gomega) {
				var cached v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
				g.Expect(cached.ResourceVersion).To(Equal(restored.ResourceVersion))
			}, "10s", "100ms").Should(Succeed())

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			var updated v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			expectOutcome(&updated, metav1.ConditionFalse, v1alpha1.ReasonResetJobCreationFailed)
		})

		It("should remove the finalizer of a deleted GPUReset without recording its outcome", func() {
			reset := createCompleted(v1alpha1.ResetFailed,
				condition(v1alpha1.Complete, metav1.ConditionTrue, v1alpha1.ReasonResetJobFailed, "finished earlier"))
			controllerutil.AddFinalizer(&reset, gpuResetFinalizer)
			Expect(k8sClient.Update(ctx, &reset)).To(Succeed())
			Expect(k8sClient.Delete(ctx, &reset)).To(Succeed())

			Eventually(func(g Gomega) {
				var cached v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
				g.Expect(cached.DeletionTimestamp).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			By("Reconciling once: the finalizer removal is an Update with optimistic concurrency, so a status write " +
				"before it would make it conflict")
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &v1alpha1.GPUReset{}))).To(BeTrue())
		})
	})

	Context("Idempotency and Resilience", func() {
		var nodeName = "resilience-test-node"
		var resetName = "resilience-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node

		BeforeEach(func() {
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())

			reconciler.checkPodsTerminatedFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}
		})

		AfterEach(func() {
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			Eventually(func(g Gomega) {
				err := k8sClient.Get(ctx, typeNamespacedName, reset)
				if apierrors.IsNotFound(err) {
					return
				}
				g.Expect(err).NotTo(HaveOccurred())

				if controllerutil.ContainsFinalizer(reset, gpuResetFinalizer) {
					controllerutil.RemoveFinalizer(reset, gpuResetFinalizer)
					g.Expect(k8sClient.Update(ctx, reset)).To(Succeed())
				}
			}, "20s", "250ms").Should(Succeed())

			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList, client.InNamespace("default"))).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should detect pod state drift and re-initiate teardown", func() {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Reconciling until services teardown has succeeded")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
			}, "10s", "100ms").Should(Succeed())

			By("Verifying node labels are set to disabled")
			var updatedNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &updatedNode)).To(Succeed())
			Expect(updatedNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("false"))

			By("Simulating an external change by reverting a node label")
			patch := client.MergeFrom(updatedNode.DeepCopy())
			if updatedNode.Labels == nil {
				updatedNode.Labels = make(map[string]string)
			}
			updatedNode.Labels["nvidia.com/gpu.deploy.device-plugin"] = "true"
			Expect(k8sClient.Patch(ctx, &updatedNode, patch)).To(Succeed())

			By("Simulating pod drift (e.g., pods restarted due to node label being reverted)")
			reconciler.checkPodsTerminatedFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return false, nil
			}

			By("Running reconciliation, expecting it to detect pod drift and reset the condition")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				cond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonTearingDownServices)))
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			}, "10s", "100ms").Should(Succeed())

			By("Waiting for the reconciler's cache to observe the reset teardown condition and the reverted node label")
			// The reconciler reads through the manager cache, which can lag the writes seen above via k8sClient. A
			// stale GPUReset makes the next reconcile detect drift again instead of re-applying the node labels, and a
			// stale node either hides the reverted label or fails the optimistic-lock patch.
			Eventually(func(g Gomega) {
				var cachedReset v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cachedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionFalse(cachedReset.Status.Conditions,
					string(v1alpha1.ServicesTornDown))).To(BeTrue())

				var apiNode, cachedNode corev1.Node
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &apiNode)).To(Succeed())
				g.Expect(mgrClient.Get(ctx, types.NamespacedName{Name: nodeName}, &cachedNode)).To(Succeed())
				g.Expect(cachedNode.ResourceVersion).To(Equal(apiNode.ResourceVersion))
			}, "10s", "100ms").Should(Succeed())

			By("Running reconciliation again to enforce the correct state")
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			By("Verifying the node label has been reverted to back false")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &updatedNode)).To(Succeed())
			Expect(updatedNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("false"))
		})

		It("should not write the status of a GPUReset that waits on its reset job", func() {
			Expect(k8sClient.Create(ctx, &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			})).To(Succeed())

			By("Reconciling until the GPUReset waits on the running reset job")
			var waiting v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &waiting)).To(Succeed())
				cond := meta.FindStatusCondition(waiting.Status.Conditions, string(v1alpha1.ResetJobCompleted))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonResetJobRunning)))
			}, "10s", "250ms").Should(Succeed())
			Expect(waiting.Status.CompletionTime).To(BeNil())

			By("Waiting for the reconciler's cache to have the last status write and the reset job")
			jobKey := types.NamespacedName{Name: waiting.Status.JobRef.Name, Namespace: waiting.Status.JobRef.Namespace}
			Eventually(func(g Gomega) {
				var cached v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
				g.Expect(cached.ResourceVersion).To(Equal(waiting.ResourceVersion))
				g.Expect(mgrClient.Get(ctx, jobKey, &batchv1.Job{})).To(Succeed())
			}, "10s", "100ms").Should(Succeed())

			By("Reconciling while the job runs: the GPUReset does not change")
			for range 5 {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				Expect(err).NotTo(HaveOccurred())
			}

			var updatedReset v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
			Expect(updatedReset.ResourceVersion).To(Equal(waiting.ResourceVersion))
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Succeeded))).To(BeNil())
		})
	})

	Context("Finalizer", func() {
		var nodeName = "finalizer-test-node"
		var resetName = "finalizer-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var node *corev1.Node
		var originalManager gpuservices.Manager

		BeforeEach(func() {
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())

			originalManager = reconciler.Config.ServiceManager
		})

		AfterEach(func() {
			reconciler.Config.ServiceManager = originalManager
			reconciler.serviceManager = originalManager

			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			// envtest has no garbage collector: a reset job created by a test outlives its GPUReset.
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Name:      reconciler.expectedJobName(&v1alpha1.GPUReset{Name: resetName}),
				Namespace: reconciler.Config.ResolvedJobTemplate.Namespace,
			}}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, job,
				client.PropagationPolicy(metav1.DeletePropagationBackground)))).To(Succeed())
		})

		It("should short-circuit and remove finalizer immediately if no services are configured", func() {
			By("Configuring the reconciler for a no-op services manager")
			noopManager, err := gpuservices.NewManager("", gpuservices.ManagerSpec{})
			Expect(err).NotTo(HaveOccurred())
			reconciler.Config.ServiceManager = noopManager
			reconciler.serviceManager = noopManager

			By("Pre-labeling node to simulate services being active")
			nodeKey := client.ObjectKeyFromObject(node)
			var prelabeledNode corev1.Node
			Expect(k8sClient.Get(ctx, nodeKey, &prelabeledNode)).To(Succeed())
			if prelabeledNode.Labels == nil {
				prelabeledNode.Labels = make(map[string]string)
			}
			patch := client.MergeFrom(prelabeledNode.DeepCopy())
			prelabeledNode.Labels["nvidia.com/gpu.deploy.device-plugin"] = "true"
			Expect(k8sClient.Patch(ctx, &prelabeledNode, patch)).To(Succeed())

			By("Creating the GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(controllerutil.ContainsFinalizer(&updatedReset, gpuResetFinalizer)).To(BeTrue())
			}, "5s", "100ms").Should(Succeed())

			By("Deleting the GPUReset resource")
			Expect(k8sClient.Delete(ctx, reset)).To(Succeed())

			By("Waiting for the resource to be immediately deleted (finalizer short-circuited)")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var deletedReset v1alpha1.GPUReset
				err = k8sClient.Get(ctx, typeNamespacedName, &deletedReset)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}, "5s", "100ms").Should(Succeed())

			By("Verifying the node label was NEVER touched")
			var finalNode corev1.Node
			Expect(k8sClient.Get(ctx, nodeKey, &finalNode)).To(Succeed())
			Expect(finalNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("true"))
		})

		It("should restore managed services when deleted mid-workflow", func() {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Reconciling until services are torn down")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())

			By("Verifying services are disabled")
			var updatedNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &updatedNode)).To(Succeed())
			Expect(updatedNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("false"))

			By("Deleting the GPUReset resource mid-workflow")
			Expect(k8sClient.Delete(ctx, reset)).To(Succeed())

			By("Waiting for the Terminating condition to be set")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.DeletionTimestamp).NotTo(BeNil())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Terminating))).To(BeTrue())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetTerminating))
			}, "10s", "250ms").Should(Succeed())

			By("Simulating service restoration success")
			reconciler.checkPodsReadyFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}

			By("Reconciling until the resource is fully deleted")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var deletedReset v1alpha1.GPUReset
				err = k8sClient.Get(ctx, typeNamespacedName, &deletedReset)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())

			By("Verifying the services are re-enabled")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &updatedNode)).To(Succeed())
			Expect(updatedNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("true"))
		})

		It("should wait for a running reset job before restoring services on deletion", func() {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Reconciling until the reset job exists")
			var updatedReset v1alpha1.GPUReset
			var jobKey types.NamespacedName
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ResetJobCreated))).To(BeTrue())

				jobKey = types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				g.Expect(reconciler.Get(ctx, jobKey, &batchv1.Job{})).To(Succeed())
			}, "10s", "250ms").Should(Succeed())

			By("Deleting the GPUReset while the job is still running")
			Expect(k8sClient.Delete(ctx, reset)).To(Succeed())
			reconciler.checkPodsReadyFn = func(context.Context, string, []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}

			By("Verifying the finalizer holds and the services stay disabled")
			Consistently(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(controllerutil.ContainsFinalizer(&updatedReset, gpuResetFinalizer)).To(BeTrue())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Terminating))).To(BeFalse())

				var currentNode corev1.Node
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &currentNode)).To(Succeed())
				g.Expect(currentNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("false"))
			}, "2s", "250ms").Should(Succeed())

			By("Failing one pod: the job retries, so the finalizer must keep waiting")
			var job batchv1.Job
			Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
			job.Status.Failed = 1
			Expect(k8sClient.Status().Update(ctx, &job)).To(Succeed())
			Consistently(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(controllerutil.ContainsFinalizer(&updatedReset, gpuResetFinalizer)).To(BeTrue())
			}, "1s", "250ms").Should(Succeed())

			By("Finishing the reset job")
			Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
			job.Status.Succeeded = 1
			Expect(k8sClient.Status().Update(ctx, &job)).To(Succeed())

			By("Reconciling until the resource is deleted and the services are re-enabled")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &updatedReset))).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())

			var updatedNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &updatedNode)).To(Succeed())
			Expect(updatedNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("true"))
		})

		It("should request a requeue from restoreServices while restoration is only starting", func() {
			// The deletion finalizer treats a restoreServices result without RequeueAfter as "restoration
			// complete" and removes itself. The pass that merely initialises the ServicesRestored condition
			// must therefore ask for a requeue, or the finalizer could be removed before any label is restored.
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Reconciling until services are torn down")
			var tornDown v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &tornDown)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(tornDown.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())
			Expect(meta.FindStatusCondition(tornDown.Status.Conditions, string(v1alpha1.ServicesRestored))).To(BeNil())

			By("Calling restoreServices for the first time")
			res, err := reconciler.restoreServices(ctx, &tornDown)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0),
				"the condition-initialising pass must not look like a completed restoration")

			var started v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &started)).To(Succeed())
			Expect(meta.IsStatusConditionFalse(started.Status.Conditions, string(v1alpha1.ServicesRestored))).To(BeTrue())

			By("Cleaning up")
			Expect(k8sClient.Delete(ctx, reset)).To(Succeed())
			reconciler.checkPodsReadyFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var deleted v1alpha1.GPUReset
				g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &deleted))).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())
		})

		It("should allow GPUReset deletion if node is deleted", func() {
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
				},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Reconciling until services are torn down")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())

			By("Verifying services are disabled")
			var updatedNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &updatedNode)).To(Succeed())
			Expect(updatedNode.Labels["nvidia.com/gpu.deploy.device-plugin"]).To(Equal("false"))

			By("Deleting node mid-workflow")
			Expect(k8sClient.Delete(ctx, node)).To(Succeed())

			By("Deleting the GPUReset resource mid-workflow")
			Expect(k8sClient.Delete(ctx, reset)).To(Succeed())

			By("Reconciling until the resource is fully deleted")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var deletedReset v1alpha1.GPUReset
				err = k8sClient.Get(ctx, typeNamespacedName, &deletedReset)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}, "10s", "250ms").Should(Succeed())
		})

	})

	Context("GPU Operator mode detection", func() {
		var nodeName = "mode-detection-test-node"
		var resetName = "mode-detection-test-reset"
		var typeNamespacedName = types.NamespacedName{Name: resetName}
		var operandPods []*corev1.Pod

		BeforeEach(func() {
			operandPods = nil

			// Detect the operands from real pods on the node.
			reconciler.runningAppsFn = reconciler.runningApps

			namespace := &corev1.Namespace{Name: gpuOperatorServiceManager.Spec.Namespace}
			Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, namespace))).To(Succeed())
		})

		AfterEach(func() {
			for _, pod := range operandPods {
				if err := k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil && !apierrors.IsNotFound(err) {
					Expect(err).NotTo(HaveOccurred())
				}
			}

			if err := k8sClient.Delete(ctx, &corev1.Node{Name: nodeName}); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			Eventually(func(g Gomega) {
				err := k8sClient.Get(ctx, typeNamespacedName, reset)
				if apierrors.IsNotFound(err) {
					return
				}
				g.Expect(err).NotTo(HaveOccurred())

				if controllerutil.ContainsFinalizer(reset, gpuResetFinalizer) {
					controllerutil.RemoveFinalizer(reset, gpuResetFinalizer)
					g.Expect(k8sClient.Update(ctx, reset)).To(Succeed())
				}
			}, "20s", "250ms").Should(Succeed())

			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList, client.InNamespace("default"))).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		// createNodeWithOperandPods creates the node and one pod on it for each label set. It waits until the
		// reconciler cache holds the pods, so that the detection reads them.
		createNodeWithOperandPods := func(nodeLabels map[string]string, podLabels []map[string]string) {
			Expect(k8sClient.Create(ctx, &corev1.Node{Name: nodeName, Labels: maps.Clone(nodeLabels)})).To(Succeed())

			for i, labels := range podLabels {
				pod := &corev1.Pod{
					Name:      fmt.Sprintf("%s-operand-%d", nodeName, i),
					Namespace: gpuOperatorServiceManager.Spec.Namespace,
					Labels:    labels,
					Spec: corev1.PodSpec{
						NodeName:   nodeName,
						Containers: []corev1.Container{{Name: "operand", Image: "operand:test"}},
					},
				}
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				operandPods = append(operandPods, pod)
			}

			Eventually(func(g Gomega) {
				var pods corev1.PodList
				g.Expect(mgrClient.List(ctx, &pods, client.MatchingFields{"spec.nodeName": nodeName})).To(Succeed())
				g.Expect(pods.Items).To(HaveLen(len(podLabels)))
			}, "10s", "100ms").Should(Succeed())
		}

		createReset := func() {
			Expect(k8sClient.Create(ctx, &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{
					NodeName: nodeName,
					Selector: &v1alpha1.GPUSelector{
						UUIDs: []string{"GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"},
					},
				},
			})).To(Succeed())
		}

		getReset := func() v1alpha1.GPUReset {
			var updatedReset v1alpha1.GPUReset
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())

			return updatedReset
		}

		// reconcileUntil reconciles the GPUReset until the condition is true, and marks the reset job as succeeded
		// when it exists. It returns the node labels read after each reconcile.
		reconcileUntil := func(conditionType v1alpha1.GPUResetConditionType) []map[string]string {
			var observed []map[string]string

			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var currentNode corev1.Node
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &currentNode)).To(Succeed())
				observed = append(observed, currentNode.Labels)

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())

				if updatedReset.Status.JobRef != nil {
					var job batchv1.Job
					jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
					if err := k8sClient.Get(ctx, jobKey, &job); err == nil && job.Status.Succeeded == 0 &&
						(job.Spec.Suspend == nil || !*job.Spec.Suspend) {
						job.Status.Succeeded = 1
						g.Expect(k8sClient.Status().Update(ctx, &job)).To(Succeed())
					}
				}

				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(conditionType))).To(BeTrue())
			}, "20s", "100ms").Should(Succeed())

			return observed
		}

		getNodeLabels := func() map[string]string {
			var currentNode corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &currentNode)).To(Succeed())

			return currentNode.Labels
		}

		getConditionReason := func(conditionType v1alpha1.GPUResetConditionType) string {
			updatedReset := getReset()
			cond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(conditionType))
			Expect(cond).NotTo(BeNil())

			return cond.Reason
		}

		// expectUnchanged checks that the node labels of the services that the reset does not manage kept their
		// original value in every observation.
		expectUnchanged := func(observed []map[string]string, nodeLabels map[string]string, managedLabels []string) {
			for _, app := range gpuOperatorServiceManager.Spec.Apps {
				if slices.Contains(managedLabels, app.NodeLabel) {
					continue
				}

				if value, exists := nodeLabels[app.NodeLabel]; exists {
					Expect(observed).To(HaveEach(HaveKeyWithValue(app.NodeLabel, value)))
				} else {
					Expect(observed).To(HaveEach(Not(HaveKey(app.NodeLabel))))
				}
			}
		}

		DescribeTable("should stop and restore only the services that run on the node",
			func(nodeLabels map[string]string, podLabels []map[string]string, managedLabels []string) {
				createNodeWithOperandPods(nodeLabels, podLabels)
				createReset()

				By("Reconciling until services are torn down")
				observed := reconcileUntil(v1alpha1.ServicesTornDown)
				Expect(getConditionReason(v1alpha1.ServicesTornDown)).To(Equal(string(v1alpha1.ReasonServiceTeardownSucceeded)))

				updatedReset := getReset()
				Expect(updatedReset.Status.ManagedServices).NotTo(BeNil())
				Expect(updatedReset.Status.ManagedServices.NodeLabels).To(ConsistOf(managedLabels))

				tornDownLabels := maps.Clone(nodeLabels)
				for _, label := range managedLabels {
					tornDownLabels[label] = "false"
				}
				Expect(getNodeLabels()).To(Equal(tornDownLabels))

				By("Reconciling until the reset is complete")
				observed = append(observed, reconcileUntil(v1alpha1.Complete)...)
				Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonServiceRestoreSucceeded)))
				Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
				Expect(getNodeLabels()).To(Equal(nodeLabels))

				By("Verifying the node labels of services that do not run on the node were never changed")
				expectUnchanged(observed, nodeLabels, managedLabels)
			},
			Entry("in DRA mode",
				draDeployLabels(), draOperandPodLabels(),
				[]string{"nvidia.com/gpu.deploy.dcgm-dra", "nvidia.com/gpu.deploy.dcgm-exporter-dra"}),
			Entry("in DRA mode with device plugin mode deploy labels left by an older janitor",
				func() map[string]string {
					nodeLabels := draDeployLabels()
					for label := range devicePluginDeployLabels() {
						nodeLabels[label] = "false"
					}

					return nodeLabels
				}(),
				draOperandPodLabels(),
				[]string{"nvidia.com/gpu.deploy.dcgm-dra", "nvidia.com/gpu.deploy.dcgm-exporter-dra"}),
			Entry("in device plugin mode",
				devicePluginDeployLabels(), devicePluginOperandPodLabels(),
				[]string{
					"nvidia.com/gpu.deploy.device-plugin",
					"nvidia.com/gpu.deploy.dcgm",
					"nvidia.com/gpu.deploy.dcgm-exporter",
					"nvidia.com/gpu.deploy.gpu-feature-discovery",
				}),
			Entry("in device plugin mode, ignoring operand pods without the GPU Operator managed-by label",
				devicePluginDeployLabels(),
				[]map[string]string{
					devicePluginOperandPodLabels()[0],
					{"app": "nvidia-dcgm"},
				},
				[]string{"nvidia.com/gpu.deploy.device-plugin"}),
		)

		// A GPUReset torn down by a janitor version without status.managedServices must get its record once,
		// from the node, and then be handled exactly like a GPUReset started by this version.
		DescribeTable("should record the managed services of a GPUReset that an older janitor tore down",
			func(nodeLabels map[string]string, podLabels []map[string]string, tornDown metav1.ConditionStatus,
				reason v1alpha1.GPUResetReason, expectedRecord []string) {
				createNodeWithOperandPods(nodeLabels, podLabels)
				createReset()

				By("Reconciling until the node is ready for reset")
				reconcileUntil(v1alpha1.Ready)

				By("Rewriting the status the way the older janitor left it: teardown condition set, no record")
				// Status().Update replaces the whole status, so a record a previous reconcile may already have
				// written is removed; a merge patch would leave a nil field untouched.
				Eventually(func(g Gomega) {
					updatedReset := getReset()
					meta.SetStatusCondition(&updatedReset.Status.Conditions, NewCondition(v1alpha1.ServicesTornDown, tornDown, reason, ""))
					updatedReset.Status.ManagedServices = nil
					g.Expect(k8sClient.Status().Update(ctx, &updatedReset)).To(Succeed())
				}, "5s", "100ms").Should(Succeed())
				Expect(getReset().Status.ManagedServices).To(BeNil())

				By("Reconciling until the record is written")
				Eventually(func(g Gomega) {
					_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getReset().Status.ManagedServices).NotTo(BeNil())
				}, "10s", "250ms").Should(Succeed())

				Expect(getReset().Status.ManagedServices.NodeLabels).To(ConsistOf(expectedRecord))

				By("Deleting the GPUReset: the finalizer must restore the recorded services from the record")
				Expect(k8sClient.Delete(ctx, &v1alpha1.GPUReset{Name: resetName})).To(Succeed())
				reconciler.checkPodsReadyFn = func(context.Context, string, []gpuservices.AppSpec) (bool, error) { return true, nil }
				Eventually(func(g Gomega) {
					_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					g.Expect(err).NotTo(HaveOccurred())
					var deleted v1alpha1.GPUReset
					g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &deleted))).To(BeTrue())
				}, "10s", "250ms").Should(Succeed())

				for _, label := range expectedRecord {
					Expect(getNodeLabels()).To(HaveKeyWithValue(label, "true"))
				}
			},
			Entry("teardown still in progress: detect from the operand pods still on the node",
				devicePluginDeployLabels(), devicePluginOperandPodLabels(),
				metav1.ConditionFalse, v1alpha1.ReasonTearingDownServices,
				[]string{
					"nvidia.com/gpu.deploy.device-plugin",
					"nvidia.com/gpu.deploy.dcgm",
					"nvidia.com/gpu.deploy.dcgm-exporter",
					"nvidia.com/gpu.deploy.gpu-feature-discovery",
				}),
			Entry("teardown finished: take the labels holding the disabled value",
				func() map[string]string {
					labels := devicePluginDeployLabels()
					for k := range labels {
						labels[k] = "false"
					}
					labels["nvidia.com/gpu.deploy.dcgm-dra"] = "true" // other mode, enabled: not stopped by anyone
					return labels
				}(), nil,
				metav1.ConditionTrue, v1alpha1.ReasonServiceTeardownSucceeded,
				[]string{
					"nvidia.com/gpu.deploy.device-plugin",
					"nvidia.com/gpu.deploy.dcgm",
					"nvidia.com/gpu.deploy.dcgm-exporter",
					"nvidia.com/gpu.deploy.gpu-feature-discovery",
				}),
		)

		// createOperandPodOnOtherNode creates a managed service pod on another node and waits until the reconciler
		// cache holds it, so that the service manager is found in its namespace.
		createOperandPodOnOtherNode := func() {
			pod := &corev1.Pod{
				Name:      nodeName + "-other-node-operand",
				Namespace: gpuOperatorServiceManager.Spec.Namespace,
				Labels:    map[string]string{"app": "nvidia-dcgm", "app.kubernetes.io/managed-by": "gpu-operator"},
				Spec: corev1.PodSpec{
					NodeName:   nodeName + "-other",
					Containers: []corev1.Container{{Name: "operand", Image: "operand:test"}},
				},
			}
			Expect(k8sClient.Create(ctx, pod)).To(Succeed())
			operandPods = append(operandPods, pod)

			Eventually(func(g Gomega) {
				g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})).To(Succeed())
			}, "10s", "100ms").Should(Succeed())
		}

		It("should skip the service teardown and restoration when no managed service pods run on the node", func() {
			nodeLabels := draDeployLabels()
			maps.Copy(nodeLabels, devicePluginDeployLabels())
			createNodeWithOperandPods(nodeLabels, []map[string]string{{"app": "nvidia-operator-validator"}})
			createOperandPodOnOtherNode()
			createReset()

			By("Reconciling until the reset is complete")
			observed := reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.ServicesTornDown)).To(Equal(string(v1alpha1.ReasonSkipped)))
			Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonSkipped)))
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))

			By("Verifying the API server keeps the empty record")
			updatedReset := getReset()
			Expect(updatedReset.Status.ManagedServices).NotTo(BeNil())
			Expect(updatedReset.Status.ManagedServices.NodeLabels).To(BeEmpty())

			By("Verifying no node label was ever changed")
			expectUnchanged(observed, nodeLabels, nil)
		})

		It("should refuse the reset without changing a node label when the node is neither cordoned nor quarantined", func() {
			reconciler.Config.RequireNodeOutOfService = new(true)
			nodeLabels := devicePluginDeployLabels()
			createNodeWithOperandPods(nodeLabels, devicePluginOperandPodLabels())
			createReset()

			var observed []map[string]string
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var currentNode corev1.Node
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &currentNode)).To(Succeed())
				observed = append(observed, currentNode.Labels)

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "20s", "100ms").Should(Succeed())

			updatedReset := getReset()
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonNodeInService)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.ReasonNodeInService)
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())
			Expect(updatedReset.Status.ManagedServices).To(BeNil())
			Expect(updatedReset.Status.JobRef).To(BeNil())

			By("Verifying no node label was ever changed")
			expectUnchanged(observed, nodeLabels, nil)
		})

		createCordonedReset := func() {
			GinkgoHelper()
			reconciler.Config.RequireNodeOutOfService = new(true)
			createNodeWithOperandPods(devicePluginDeployLabels(), devicePluginOperandPodLabels())

			var node corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &node)).To(Succeed())
			node.Spec.Unschedulable = true
			Expect(k8sClient.Update(ctx, &node)).To(Succeed())
			Eventually(func(g Gomega) {
				var cached corev1.Node
				g.Expect(mgrClient.Get(ctx, types.NamespacedName{Name: nodeName}, &cached)).To(Succeed())
				g.Expect(cached.Spec.Unschedulable).To(BeTrue())
			}, "10s", "100ms").Should(Succeed())

			createReset()
		}

		uncordon := func(ctx context.Context) error {
			var node corev1.Node
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
				return err
			}

			node.Spec.Unschedulable = false

			return k8sClient.Update(ctx, &node)
		}

		It("should keep a late reset Job suspended after the node returns to service", func() {
			createCordonedReset()
			reconcileUntil(v1alpha1.ServicesTornDown)
			delayed := &delayedJobClient{Client: reconciler.Client}
			reconciler.Client = delayed
			defer func() { reconciler.Client = delayed.Client }()

			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).To(MatchError(ContainSubstring(context.DeadlineExceeded.Error())))
				g.Expect(delayed.pending).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			Expect(uncordon(ctx)).To(Succeed())
			reconcileUntil(v1alpha1.Complete)
			updated := getReset()
			expectOutcome(&updated, metav1.ConditionFalse, v1alpha1.ReasonNodeInService)

			Expect(k8sClient.Create(ctx, delayed.pending)).To(Succeed())
			Expect(delayed.pending.Spec.Suspend).To(HaveValue(BeTrue()))
		})

		It("should discard a suspended reset Job during finalization without waiting for timeout", func() {
			createCordonedReset()
			reconcileUntil(v1alpha1.ResetJobCreated)
			updated := getReset()
			running, err := reconciler.prepareJobForDeletion(ctx, &updated)
			Expect(err).NotTo(HaveOccurred())
			Expect(running).To(BeFalse())
			key := client.ObjectKey{Namespace: updated.Status.JobRef.Namespace, Name: updated.Status.JobRef.Name}
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, &batchv1.Job{}))).To(BeTrue())
		})

		It("should never discard a resumed Job based on a stale suspended reset Job", func() {
			createCordonedReset()
			reconcileUntil(v1alpha1.ResetJobCreated)
			updated := getReset()
			key := client.ObjectKey{Namespace: updated.Status.JobRef.Namespace, Name: updated.Status.JobRef.Name}
			var pending batchv1.Job
			Expect(k8sClient.Get(ctx, key, &pending)).To(Succeed())
			Expect(pending.Spec.Suspend).To(HaveValue(BeTrue()))

			_, err := reconciler.activateResetJob(ctx, &updated, pending.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(uncordon(ctx)).To(Succeed())
			_, err = reconciler.activateResetJob(ctx, &updated, &pending)
			Expect(apierrors.IsConflict(err)).To(BeTrue())

			var live batchv1.Job
			Expect(k8sClient.Get(ctx, key, &live)).To(Succeed())
			Expect(live.Spec.Suspend).To(HaveValue(BeFalse()))
			Expect(live.DeletionTimestamp).To(BeNil())
			reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
		})

		It("should discard a suspended reset Job if the node recovers before activation", func() {
			createCordonedReset()
			reconcileUntil(v1alpha1.ResetJobCreated)
			Expect(uncordon(ctx)).To(Succeed())
			reconcileUntil(v1alpha1.Complete)
			updated := getReset()
			expectOutcome(&updated, metav1.ConditionFalse, v1alpha1.ReasonNodeInService)
			key := client.ObjectKey{Namespace: updated.Status.JobRef.Namespace, Name: updated.Status.JobRef.Name}
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, &batchv1.Job{}))).To(BeTrue())
		})

		DescribeTable("should restore services without creating a reset Job when the node returns to service after teardown",
			func(duringPodCheck bool) {
				createCordonedReset()
				reconcileUntil(v1alpha1.ServicesTornDown)
				Expect(getNodeLabels()).To(HaveKeyWithValue("nvidia.com/gpu.deploy.dcgm", "false"))

				if duringPodCheck {
					By("Waiting for the reconciler cache to observe teardown before injecting recovery")
					Eventually(func(g Gomega) {
						var cached v1alpha1.GPUReset
						g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
						g.Expect(meta.IsStatusConditionTrue(cached.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeTrue())
					}, "10s", "100ms").Should(Succeed())

					By("Uncordoning the node during the managed pod check")
					reconciler.checkPodsTerminatedFn = func(ctx context.Context, _ string, _ []gpuservices.AppSpec) (bool, error) {
						err := uncordon(ctx)

						return err == nil, err
					}
				} else {
					By("Uncordoning the node before Janitor starts creating the reset Job")
					Expect(uncordon(ctx)).To(Succeed())
				}

				reconcileUntil(v1alpha1.Complete)
				updated := getReset()
				key := client.ObjectKey{
					Namespace: reconciler.Config.ResolvedJobTemplate.Namespace,
					Name:      reconciler.expectedJobName(&updated),
				}
				Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, &batchv1.Job{}))).To(BeTrue())
				expectOutcome(&updated, metav1.ConditionFalse, v1alpha1.ReasonNodeInService)

				// A refused reset restores the labels without waiting for the pods to become Ready.
				Eventually(func(g Gomega) {
					_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getNodeLabels()).To(Equal(devicePluginDeployLabels()))
					current := getReset()
					g.Expect(restorationPending(&current)).To(BeFalse())
				}, "10s", "100ms").Should(Succeed())
			},
			Entry("before the initial node check", false),
			Entry("during the managed pod check", true),
		)

		It("should reset the GPUs of a cordoned node when the node must be out of service", func() {
			createCordonedReset()
			reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.ServicesTornDown)).To(Equal(string(v1alpha1.ReasonServiceTeardownSucceeded)))
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
		})

		// setNodeLabel sets a deploy label on the node and waits until the reconciler cache holds the value.
		setNodeLabel := func(label, value string) {
			var node corev1.Node
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &node)).To(Succeed())
			node.Labels[label] = value
			Expect(k8sClient.Update(ctx, &node)).To(Succeed())

			Eventually(func(g Gomega) {
				var cached corev1.Node
				g.Expect(reconciler.Get(ctx, types.NamespacedName{Name: nodeName}, &cached)).To(Succeed())
				g.Expect(cached.Labels).To(HaveKeyWithValue(label, value))
			}, "10s", "50ms").Should(Succeed())
		}
		setLabel := func(value string) { setNodeLabel("nvidia.com/gpu.deploy.dcgm", value) }

		// reconcileTimes reconciles the GPUReset n times and returns the node labels read after each reconcile.
		reconcileTimes := func(n int) []map[string]string {
			var observed []map[string]string

			for range n {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				Expect(err).NotTo(HaveOccurred())
				observed = append(observed, getNodeLabels())
			}

			return observed
		}

		// expectWaitingForServiceManager checks that the GPUReset waits for a managed service pod in the namespace:
		// no teardown, no record, no Job and no completion.
		expectWaitingForServiceManager := func() {
			updatedReset := getReset()
			Expect(updatedReset.Status.CompletionTime).To(BeNil())
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())
			Expect(updatedReset.Status.ManagedServices).To(BeNil())
			Expect(updatedReset.Status.JobRef).To(BeNil())
		}

		// reconcileUntilWaitingForServiceManager reconciles until the GPUReset is Ready and the reconcile requeues for
		// the service manager wait. It returns the node labels read after each reconcile.
		reconcileUntilWaitingForServiceManager := func() []map[string]string {
			var observed []map[string]string

			Eventually(func(g Gomega) {
				result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				observed = append(observed, getNodeLabels())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(updatedReset.Status.Conditions, string(v1alpha1.Ready))).To(BeTrue())
				g.Expect(result.RequeueAfter).To(Equal(10 * time.Second))
			}, "20s", "100ms").Should(Succeed())

			return append(observed, reconcileTimes(3)...)
		}

		// ageStartTime moves the StartTime of the GPUReset back past the timeout and waits for the cache.
		ageStartTime := func() {
			waiting := getReset()
			Expect(waiting.Status.StartTime).NotTo(BeNil())
			oldStart := metav1.NewTime(time.Now().Add(-2 * reconciler.Config.Timeout))
			waiting.Status.StartTime = &oldStart
			Expect(k8sClient.Status().Update(ctx, &waiting)).To(Succeed())
			Eventually(func(g Gomega) {
				var cached v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
				g.Expect(cached.Status.StartTime).NotTo(BeNil())
				g.Expect(cached.Status.StartTime.Time).To(BeTemporally("~", oldStart.Time, time.Second))
			}, "10s", "100ms").Should(Succeed())
		}

		It("should wait and then fail without changing a node label when no managed service pod is in the namespace", func() {
			nodeLabels := draDeployLabels()
			maps.Copy(nodeLabels, devicePluginDeployLabels())
			createNodeWithOperandPods(nodeLabels, []map[string]string{{"app": "nvidia-operator-validator"}})
			createReset()

			By("Waiting while no managed service pod is in the namespace")
			observed := reconcileUntilWaitingForServiceManager()
			expectWaitingForServiceManager()

			By("Moving the start time back past the timeout")
			ageStartTime()

			By("Failing with ServiceManagerNotFound")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				observed = append(observed, getNodeLabels())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "20s", "100ms").Should(Succeed())

			updatedReset := getReset()
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonServiceManagerNotFound)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.ReasonServiceManagerNotFound)
			Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())
			Expect(updatedReset.Status.ManagedServices).To(BeNil())
			Expect(updatedReset.Status.JobRef).To(BeNil())

			By("Verifying no node label was ever changed")
			expectUnchanged(observed, nodeLabels, nil)
		})

		It("should wait for held node labels before it looks for the service manager", func() {
			heldLabels := devicePluginDeployLabels()
			heldLabels["nvidia.com/gpu.deploy.dcgm"] = "paused-for-driver-upgrade"
			createNodeWithOperandPods(heldLabels, []map[string]string{{"app": "nvidia-operator-validator"}})
			createReset()

			By("Waiting for the held label, not for the service manager")
			Eventually(func(g Gomega) {
				result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(3 * time.Second))
			}, "20s", "100ms").Should(Succeed())
			expectWaitingForServiceManager()

			By("Failing on the held label after the timeout")
			ageStartTime()
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "20s", "100ms").Should(Succeed())
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonServiceTeardownTimeoutExceeded)))
			Expect(getNodeLabels()).To(Equal(heldLabels))
		})

		It("should continue when a managed service pod appears in the namespace during the wait", func() {
			nodeLabels := draDeployLabels()
			maps.Copy(nodeLabels, devicePluginDeployLabels())
			createNodeWithOperandPods(nodeLabels, []map[string]string{{"app": "nvidia-operator-validator"}})
			createReset()

			By("Waiting while no managed service pod is in the namespace")
			reconcileUntilWaitingForServiceManager()
			expectWaitingForServiceManager()

			By("Starting a managed service pod on another node and reconciling until the reset is complete")
			createOperandPodOnOtherNode()
			reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.ServicesTornDown)).To(Equal(string(v1alpha1.ReasonSkipped)))
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
		})

		It("should not change node labels held by another controller and wait for their release", func() {
			heldLabels := devicePluginDeployLabels()
			heldLabels["nvidia.com/gpu.deploy.dcgm"] = "paused-for-driver-upgrade"
			createNodeWithOperandPods(heldLabels, devicePluginOperandPodLabels())
			createReset()

			By("Reconciling while the label is held before the teardown starts")
			Expect(reconcileTimes(5)).To(HaveEach(Equal(heldLabels)))
			Expect(meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())

			By("Releasing the label so that the teardown starts, then holding it again before the labels change")
			setLabel("true")
			Eventually(func(g Gomega) {
				reconcileTimes(1)
				cond := meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.ServicesTornDown))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonTearingDownServices)))
			}, "10s", "100ms").Should(Succeed())
			Expect(getReset().Status.ManagedServices.NodeLabels).To(ContainElement("nvidia.com/gpu.deploy.dcgm"))

			setLabel("paused-for-driver-upgrade")
			Expect(reconcileTimes(5)).To(HaveEach(Equal(heldLabels)))

			By("Releasing the label and reconciling until the restore starts, then holding it again before the labels change")
			setLabel("true")
			reconcileUntil(v1alpha1.ResetJobCompleted)
			Eventually(func(g Gomega) {
				reconcileTimes(1)
				cond := meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.ServicesRestored))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(string(v1alpha1.ReasonRestoringServices)))
			}, "10s", "100ms").Should(Succeed())

			tornDownLabels := maps.Clone(devicePluginDeployLabels())
			for label := range tornDownLabels {
				tornDownLabels[label] = "false"
			}
			tornDownLabels["nvidia.com/gpu.deploy.dcgm"] = "paused-for-driver-upgrade"
			setLabel("paused-for-driver-upgrade")
			Expect(reconcileTimes(5)).To(HaveEach(Equal(tornDownLabels)))

			By("Releasing the label and completing the reset")
			setLabel("false")
			reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
			Expect(getNodeLabels()).To(Equal(devicePluginDeployLabels()))
		})

		It("should wait on a held node label even when its operand pod is already gone, and fail on the GPUReset timeout", func() {
			// A driver upgrade holds the labels of all operands and removes their pods. The reset must still wait.
			heldLabels := devicePluginDeployLabels()
			heldLabels["nvidia.com/gpu.deploy.dcgm"] = "paused-for-driver-upgrade"
			podsWithoutDCGM := slices.DeleteFunc(devicePluginOperandPodLabels(), func(labels map[string]string) bool {
				return labels["app"] == "nvidia-dcgm"
			})
			createNodeWithOperandPods(heldLabels, podsWithoutDCGM)
			createReset()

			Expect(reconcileTimes(5)).To(HaveEach(Equal(heldLabels)))
			Expect(meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())
			Expect(getReset().Status.ManagedServices).To(BeNil())

			By("Letting the GPUReset timeout expire while the label stays held")
			reconciler.Config.Timeout = time.Millisecond
			Eventually(func(g Gomega) {
				reconcileTimes(1)
				g.Expect(getReset().Status.Phase).To(Equal(v1alpha1.ResetFailed))
			}, "10s", "100ms").Should(Succeed())
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonServiceTeardownTimeoutExceeded)))
			reset := getReset()
			expectOutcome(&reset, metav1.ConditionFalse, v1alpha1.ReasonServiceTeardownTimeoutExceeded)
			Expect(getReset().Status.ManagedServices).To(BeNil())
			Expect(getNodeLabels()).To(Equal(heldLabels))
		})

		It("should keep restoring the labels after the restore timeout and wait on a held label, also on deletion", func() {
			reconciler.serviceManager.Spec.RestoreTimeout = 100 * time.Millisecond

			createNodeWithOperandPods(devicePluginDeployLabels(), devicePluginOperandPodLabels())
			createReset()

			By("Reconciling until the reset job completes, then holding the dcgm label before the restore starts")
			reconcileUntil(v1alpha1.ResetJobCompleted)
			setLabel("paused-for-driver-upgrade")

			By("Reconciling until the reset fails on the restore timeout")
			Eventually(func(g Gomega) {
				reconcileTimes(1)
				g.Expect(getReset().Status.Phase).To(Equal(v1alpha1.ResetFailed))
			}, "10s", "100ms").Should(Succeed())
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonRestoreTimeoutExceeded)))
			reset := getReset()
			expectOutcome(&reset, metav1.ConditionFalse, v1alpha1.ReasonRestoreTimeoutExceeded)

			heldLabels := devicePluginDeployLabels()
			for label := range heldLabels {
				heldLabels[label] = "false"
			}
			heldLabels["nvidia.com/gpu.deploy.dcgm"] = "paused-for-driver-upgrade"
			Expect(reconcileTimes(5)).To(HaveEach(Equal(heldLabels)))
			Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonRestoringServices)))

			By("Deleting the failed GPUReset: the finalizer must keep waiting on the held label")
			Expect(k8sClient.Delete(ctx, &v1alpha1.GPUReset{Name: resetName})).To(Succeed())
			Expect(reconcileTimes(5)).To(HaveEach(Equal(heldLabels)))
			Expect(getReset().DeletionTimestamp).NotTo(BeNil())

			By("Releasing the label: the labels are restored and the GPUReset is removed")
			setLabel("true")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var deleted v1alpha1.GPUReset
				g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &deleted))).To(BeTrue())
			}, "10s", "100ms").Should(Succeed())
			Expect(getNodeLabels()).To(Equal(devicePluginDeployLabels()))
		})

		It("should give up on a label that stays held for a GPUReset timeout after the restore timeout", func() {
			reconciler.serviceManager.Spec.RestoreTimeout = 100 * time.Millisecond

			createNodeWithOperandPods(devicePluginDeployLabels(), devicePluginOperandPodLabels())
			createReset()
			reconcileUntil(v1alpha1.ResetJobCompleted)
			setLabel("paused-for-driver-upgrade")

			Eventually(func(g Gomega) {
				reconcileTimes(1)
				g.Expect(getReset().Status.Phase).To(Equal(v1alpha1.ResetFailed))
			}, "10s", "100ms").Should(Succeed())

			By("Letting the second bound expire while the label stays held")
			reconciler.Config.Timeout = time.Millisecond
			Eventually(func(g Gomega) {
				reconcileTimes(1)
				g.Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonRestoreTimeoutExceeded)))
			}, "10s", "100ms").Should(Succeed())

			cond := meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.ServicesRestored))
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Message).To(ContainSubstring("nvidia.com/gpu.deploy.dcgm"))
			Expect(cond.Message).To(ContainSubstring("not restored"))

			// The labels the janitor owns are restored; only the held one is left as it is.
			expected := devicePluginDeployLabels()
			expected["nvidia.com/gpu.deploy.dcgm"] = "paused-for-driver-upgrade"
			Expect(reconcileTimes(3)).To(HaveEach(Equal(expected)))

			By("Deleting the GPUReset: the finalizer no longer waits")
			Expect(k8sClient.Delete(ctx, &v1alpha1.GPUReset{Name: resetName})).To(Succeed())
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var deleted v1alpha1.GPUReset
				g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &deleted))).To(BeTrue())
			}, "10s", "100ms").Should(Succeed())
			Expect(getNodeLabels()).To(Equal(expected))
		})

		It("should remove the finalizer of a completed GPUReset without restoring or waiting for pods again", func() {
			createNodeWithOperandPods(devicePluginDeployLabels(), devicePluginOperandPodLabels())
			createReset()
			reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))

			By("Deleting it while the operand pods are not Ready: the finished restoration is not re-run")
			reconciler.checkPodsReadyFn = func(context.Context, string, []gpuservices.AppSpec) (bool, error) { return false, nil }
			Expect(k8sClient.Delete(ctx, &v1alpha1.GPUReset{Name: resetName})).To(Succeed())
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var deleted v1alpha1.GPUReset
				g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &deleted))).To(BeTrue())
			}, "10s", "100ms").Should(Succeed())
			Expect(getNodeLabels()).To(Equal(devicePluginDeployLabels()))
		})

		It("should not create the reset job while a configured operand label is held after the teardown, and restore the stopped services if that hold times out", func() {
			createNodeWithOperandPods(devicePluginDeployLabels(), devicePluginOperandPodLabels())
			createReset()

			By("Reconciling until the teardown is done, then holding a label the reset did not stop")
			reconcileUntil(v1alpha1.ServicesTornDown)
			setNodeLabel("nvidia.com/gpu.deploy.dcgm-dra", "paused-for-driver-upgrade")

			reconcileTimes(5)
			Expect(meta.IsStatusConditionTrue(getReset().Status.Conditions, string(v1alpha1.ResetJobCreated))).To(BeFalse())
			var jobs batchv1.JobList
			Expect(k8sClient.List(ctx, &jobs, client.InNamespace("default"))).To(Succeed())
			Expect(jobs.Items).To(BeEmpty())

			By("Letting the GPUReset timeout expire: the reset fails, the stopped services are restored, the held label is left alone")
			reconciler.Config.Timeout = time.Millisecond
			Eventually(func(g Gomega) {
				reconcileTimes(1)
				g.Expect(getReset().Status.Phase).To(Equal(v1alpha1.ResetFailed))
			}, "10s", "100ms").Should(Succeed())
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonResetJobCreationFailed)))
			reset := getReset()
			expectOutcome(&reset, metav1.ConditionFalse, v1alpha1.ReasonResetJobCreationFailed)

			Eventually(func(g Gomega) {
				reconcileTimes(1)
				g.Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonResetJobCreationFailed)))
			}, "10s", "100ms").Should(Succeed())

			expected := devicePluginDeployLabels()
			expected["nvidia.com/gpu.deploy.dcgm-dra"] = "paused-for-driver-upgrade"
			Expect(getNodeLabels()).To(Equal(expected))
			Expect(getReset().Status.Phase).To(Equal(v1alpha1.ResetFailed))
		})

		It("should record the outcome of a failed GPUReset from the Complete condition after the restoration changed its phase", func() {
			createNodeWithOperandPods(devicePluginDeployLabels(), devicePluginOperandPodLabels())
			createReset()

			By("Failing the reset on a label held after the teardown")
			reconcileUntil(v1alpha1.ServicesTornDown)
			setNodeLabel("nvidia.com/gpu.deploy.dcgm-dra", "paused-for-driver-upgrade")
			reconciler.Config.Timeout = time.Millisecond
			Eventually(func(g Gomega) {
				reconcileTimes(1)
				g.Expect(getReset().Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())
			reconciler.Config.Timeout = 30 * time.Minute

			failed := getReset()
			Expect(failed.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&failed, metav1.ConditionFalse, v1alpha1.ReasonResetJobCreationFailed)
			outcome := *meta.FindStatusCondition(failed.Status.Conditions, string(v1alpha1.Succeeded))

			// expectSameOutcome checks that the Succeeded condition did not change after the failure.
			expectSameOutcome := func(reset v1alpha1.GPUReset) {
				GinkgoHelper()

				expectOutcome(&reset, outcome.Status, v1alpha1.GPUResetReason(outcome.Reason))
				succeeded := meta.FindStatusCondition(reset.Status.Conditions, string(v1alpha1.Succeeded))
				Expect(succeeded.Message).To(Equal(outcome.Message))
				Expect(succeeded.LastTransitionTime.Equal(&outcome.LastTransitionTime)).To(BeTrue())
			}

			// waitForCache waits until the reconciler's cache has the GPUReset as the API server stores it.
			waitForCache := func() {
				stored := getReset()
				Eventually(func(g Gomega) {
					var cached v1alpha1.GPUReset
					g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
					g.Expect(cached.ResourceVersion).To(Equal(stored.ResourceVersion))
				}, "10s", "50ms").Should(Succeed())
			}

			By("Starting the restoration: the phase changes to InProgress, the outcome stays")
			waitForCache()
			reconcileTimes(1)
			restoring := getReset()
			Expect(restoring.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonRestoringServices)))
			expectSameOutcome(restoring)

			By("Deleting the node before the labels are restored: the phase stays InProgress")
			Expect(k8sClient.Delete(ctx, &corev1.Node{Name: nodeName})).To(Succeed())
			Eventually(func(g Gomega) {
				err := reconciler.Get(ctx, types.NamespacedName{Name: nodeName}, &corev1.Node{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}, "10s", "50ms").Should(Succeed())
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonSkipped)))
			}, "10s", "100ms").Should(Succeed())
			settled := getReset()
			Expect(settled.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			Expect(meta.IsStatusConditionTrue(settled.Status.Conditions, string(v1alpha1.ServicesRestored))).To(BeTrue())
			expectSameOutcome(settled)

			By("Removing the outcome, as an older janitor stored the GPUReset without one")
			Eventually(func(g Gomega) {
				stored := getReset()
				meta.RemoveStatusCondition(&stored.Status.Conditions, string(v1alpha1.Succeeded))
				g.Expect(k8sClient.Status().Update(ctx, &stored)).To(Succeed())
			}, "5s", "100ms").Should(Succeed())
			Expect(meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.Succeeded))).To(BeNil())
			waitForCache()

			By("Reconciling: the outcome comes from the Complete condition, not from the phase")
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			recorded := getReset()
			Expect(recorded.Status.Phase).To(Equal(v1alpha1.ResetInProgress))
			expectSameOutcome(recorded)
		})

		It("should move to a Failed state without detection if the node is not found", func() {
			createReset()

			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			updatedReset := getReset()
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.NodeNotFound)))
			Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&updatedReset, metav1.ConditionFalse, v1alpha1.NodeNotFound)
			Expect(updatedReset.Status.ManagedServices).To(BeNil())
			Expect(updatedReset.Status.JobRef).To(BeNil())
		})

		It("should wait in manual mode without stopping services or creating the reset job, and continue when manual mode is off", func() {
			manualMode := true
			reconciler.Config.ManualMode = &manualMode
			nodeLabels := devicePluginDeployLabels()
			createNodeWithOperandPods(nodeLabels, devicePluginOperandPodLabels())
			createReset()

			By("Reconciling until the reset waits in manual mode")
			observed := reconcileUntil(v1alpha1.ManualMode)
			observed = append(observed, reconcileTimes(3)...)
			Expect(getConditionReason(v1alpha1.ManualMode)).To(Equal(string(v1alpha1.ReasonOutsideActorRequired)))

			waiting := getReset()
			Expect(waiting.Status.Phase).To(Equal(v1alpha1.ResetPending))
			Expect(meta.FindStatusCondition(waiting.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())
			Expect(waiting.Status.JobRef).To(BeNil())
			Expect(waiting.Status.CompletionTime).To(BeNil())

			By("Verifying no node label was changed and no reset job exists")
			expectUnchanged(observed, nodeLabels, nil)
			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList, client.InNamespace("default"))).To(Succeed())
			for _, job := range jobList.Items {
				Expect(job.Name).NotTo(HavePrefix(resetName))
			}

			By("Moving the start time back past the timeout while the reset waits")
			oldStart := metav1.NewTime(time.Now().Add(-2 * reconciler.Config.Timeout))
			waiting.Status.StartTime = &oldStart
			Expect(k8sClient.Status().Update(ctx, &waiting)).To(Succeed())
			Eventually(func(g Gomega) {
				var cached v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
				g.Expect(cached.Status.StartTime).NotTo(BeNil())
				g.Expect(cached.Status.StartTime.Time).To(BeTemporally("~", oldStart.Time, time.Second))
			}, "10s", "100ms").Should(Succeed())

			By("Turning manual mode off and reconciling until the reset is complete")
			manualMode = false
			reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))

			done := getReset()
			manualModeCond := meta.FindStatusCondition(done.Status.Conditions, string(v1alpha1.ManualMode))
			Expect(manualModeCond).NotTo(BeNil())
			Expect(manualModeCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(manualModeCond.Reason).To(Equal(string(v1alpha1.ReasonManualModeDisabled)))
			Expect(time.Since(done.Status.StartTime.Time)).To(BeNumerically("<", time.Minute))
			for label := range devicePluginDeployLabels() {
				Expect(getNodeLabels()).To(HaveKeyWithValue(label, "true"))
			}
		})

		It("should refuse a GPUReset that waited in manual mode when the node is in service after manual mode is off", func() {
			reconciler.Config.RequireNodeOutOfService = new(true)
			manualMode := true
			reconciler.Config.ManualMode = &manualMode
			nodeLabels := devicePluginDeployLabels()
			createNodeWithOperandPods(nodeLabels, devicePluginOperandPodLabels())
			createReset()

			By("Reconciling until the reset waits in manual mode")
			observed := reconcileUntil(v1alpha1.ManualMode)
			Expect(getReset().Status.Phase).To(Equal(v1alpha1.ResetPending))

			By("Turning manual mode off and reconciling until the reset is complete")
			manualMode = false
			observed = append(observed, reconcileUntil(v1alpha1.Complete)...)

			done := getReset()
			Expect(getConditionReason(v1alpha1.ManualMode)).To(Equal(string(v1alpha1.ReasonManualModeDisabled)))
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonNodeInService)))
			Expect(done.Status.Phase).To(Equal(v1alpha1.ResetFailed))
			expectOutcome(&done, metav1.ConditionFalse, v1alpha1.ReasonNodeInService)
			Expect(meta.FindStatusCondition(done.Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())
			Expect(done.Status.JobRef).To(BeNil())

			By("Verifying no node label was ever changed")
			expectUnchanged(observed, nodeLabels, nil)
		})

		It("should not hold a GPUReset whose teardown started before manual mode was turned on", func() {
			manualMode := false
			reconciler.Config.ManualMode = &manualMode
			createNodeWithOperandPods(devicePluginDeployLabels(), devicePluginOperandPodLabels())
			createReset()

			By("Reconciling until the teardown starts")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.ServicesTornDown))).NotTo(BeNil())
			}, "20s", "100ms").Should(Succeed())
			Expect(getConditionReason(v1alpha1.ServicesTornDown)).To(Equal(string(v1alpha1.ReasonTearingDownServices)))

			By("Waiting for the reconciler cache to see the teardown")
			Eventually(func(g Gomega) {
				var cached v1alpha1.GPUReset
				g.Expect(mgrClient.Get(ctx, typeNamespacedName, &cached)).To(Succeed())
				g.Expect(meta.FindStatusCondition(cached.Status.Conditions, string(v1alpha1.ServicesTornDown))).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			By("Turning manual mode on and reconciling until the reset is complete")
			manualMode = true
			reconcileUntil(v1alpha1.Complete)
			Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
			Expect(meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.ManualMode))).To(BeNil())
			for label := range devicePluginDeployLabels() {
				Expect(getNodeLabels()).To(HaveKeyWithValue(label, "true"))
			}
		})

		Context("with the GPU clients", func() {
			const clientsNamespace = "gpu-clients"

			BeforeEach(func() {
				reconciler.serviceManager = gpuservices.WithGPUClients(reconciler.serviceManager)
				// Check the real pods: the teardown waits for the client pods, and the restore does not.
				reconciler.checkPodsTerminatedFn = reconciler.checkPodsTerminated
				reconciler.checkPodsReadyFn = reconciler.checkPodsReady

				namespace := &corev1.Namespace{Name: clientsNamespace}
				Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, namespace))).To(Succeed())

				// The GPU Operator runs on another node, so the service manager is found.
				createOperandPodOnOtherNode()
			})

			// createClientPod creates a pod in a namespace other than the service manager namespace. The cleanup of
			// the outer context deletes it.
			createClientPod := func(name, node string, mutate func(*corev1.Pod)) *corev1.Pod {
				pod := &corev1.Pod{
					Name:      name,
					Namespace: clientsNamespace,
					Spec: corev1.PodSpec{
						NodeName:   node,
						Containers: []corev1.Container{{Name: "client", Image: "client:test"}},
					},
				}
				if mutate != nil {
					mutate(pod)
				}

				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				operandPods = append(operandPods, pod)

				return pod
			}

			bySelector := func(pod *corev1.Pod) {
				pod.Spec.NodeSelector = map[string]string{gpuservices.GPUClientsNodeLabel: "true"}
			}

			// byAffinity selects the label the way the NVSentinel metadata collector does.
			byAffinity := func(pod *corev1.Pod) {
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key: gpuservices.GPUClientsNodeLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"true"},
							}}},
							{MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key: gpuservices.GPUClientsNodeLabel, Operator: corev1.NodeSelectorOpDoesNotExist,
							}}},
						},
					},
				}}
			}

			// createDaemonSetPod creates a DaemonSet with the pod template that mutate gives, and a pod that the
			// DaemonSet controls. As the DaemonSet controller does, the pod keeps the nodeSelector of the template,
			// but its required node affinity has only a term on the node name.
			createDaemonSetPod := func(name string, mutate func(*corev1.Pod)) *corev1.Pod {
				template := &corev1.Pod{Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "client", Image: "client:test"}},
				}}
				if mutate != nil {
					mutate(template)
				}

				labels := map[string]string{"app": name}
				daemonSet := &appsv1.DaemonSet{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: clientsNamespace},
					Spec: appsv1.DaemonSetSpec{
						Selector: &metav1.LabelSelector{MatchLabels: labels},
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{Labels: labels},
							Spec:       template.Spec,
						},
					},
				}
				Expect(k8sClient.Create(ctx, daemonSet)).To(Succeed())
				DeferCleanup(func() {
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, daemonSet))).To(Succeed())
				})

				return createClientPod(name+"-pod", nodeName, func(pod *corev1.Pod) {
					pod.Labels = labels
					pod.OwnerReferences = []metav1.OwnerReference{
						*metav1.NewControllerRef(daemonSet, appsv1.SchemeGroupVersion.WithKind("DaemonSet")),
					}
					pod.Spec.NodeSelector = template.Spec.NodeSelector
					pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{{
								Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{nodeName},
							}}}},
						},
					}}
				})
			}

			withClientsLabel := func(value string) map[string]string {
				nodeLabels := devicePluginDeployLabels()
				nodeLabels[gpuservices.GPUClientsNodeLabel] = value

				return nodeLabels
			}

			reconcileUntilClientsLabel := func(value string) {
				Eventually(func(g Gomega) {
					_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(getNodeLabels()).To(HaveKeyWithValue(gpuservices.GPUClientsNodeLabel, value))
				}, "10s", "100ms").Should(Succeed())
			}

			It("should stop the GPU client pods in any namespace before the reset and restore the label after it", func() {
				nodeLabels := withClientsLabel("true")
				createNodeWithOperandPods(nodeLabels, nil)
				selectorPod := createClientPod("client-selector", nodeName, bySelector)
				affinityPod := createClientPod("client-affinity", nodeName, byAffinity)
				createClientPod("not-a-client", nodeName, nil)
				createClientPod("client-on-other-node", "other-node", bySelector)
				finishedPod := createClientPod("client-finished", nodeName, bySelector)
				finishedPod.Status.Phase = corev1.PodSucceeded
				Expect(k8sClient.Status().Update(ctx, finishedPod)).To(Succeed())
				createReset()

				By("Reconciling until the GPU clients label holds the disabled value")
				reconcileUntilClientsLabel("false")
				Expect(getReset().Status.ManagedServices.NodeLabels).To(ConsistOf(gpuservices.GPUClientsNodeLabel))

				By("Verifying that the teardown waits while the client pods run")
				reconcileTimes(3)
				Expect(getConditionReason(v1alpha1.ServicesTornDown)).To(Equal(string(v1alpha1.ReasonTearingDownServices)))
				Expect(getReset().Status.JobRef).To(BeNil())

				By("Removing the client pods, as the DaemonSet controller does")
				Expect(k8sClient.Delete(ctx, selectorPod, client.GracePeriodSeconds(0))).To(Succeed())
				Expect(k8sClient.Delete(ctx, affinityPod, client.GracePeriodSeconds(0))).To(Succeed())

				By("Reconciling until the reset is complete, without waiting for client pods to come back")
				reconcileUntil(v1alpha1.Complete)
				Expect(getConditionReason(v1alpha1.ServicesRestored)).To(Equal(string(v1alpha1.ReasonServiceRestoreSucceeded)))
				Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
				Expect(getNodeLabels()).To(Equal(nodeLabels))
			})

			It("should stop a DaemonSet client that selects the label only in the node affinity of its pod template", func() {
				nodeLabels := withClientsLabel("true")
				createNodeWithOperandPods(nodeLabels, nil)
				clientPod := createDaemonSetPod("affinity-client", byAffinity)
				createDaemonSetPod("not-a-client", nil)
				createReset()

				By("Reconciling until the GPU clients label holds the disabled value")
				reconcileUntilClientsLabel("false")
				Expect(getReset().Status.ManagedServices.NodeLabels).To(ConsistOf(gpuservices.GPUClientsNodeLabel))

				By("Verifying that the teardown waits while the DaemonSet client pod runs")
				reconcileTimes(3)
				Expect(getConditionReason(v1alpha1.ServicesTornDown)).To(Equal(string(v1alpha1.ReasonTearingDownServices)))
				Expect(getReset().Status.JobRef).To(BeNil())

				By("Removing the DaemonSet client pod, as the DaemonSet controller does")
				Expect(k8sClient.Delete(ctx, clientPod, client.GracePeriodSeconds(0))).To(Succeed())

				By("Reconciling until the reset is complete, without waiting for the other DaemonSet pod")
				reconcileUntil(v1alpha1.Complete)
				Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
				Expect(getNodeLabels()).To(Equal(nodeLabels))
			})

			DescribeTable("should not change the GPU clients label or wait for the client pods",
				func(nodeLabels map[string]string) {
					createNodeWithOperandPods(nodeLabels, nil)
					createClientPod("client-selector", nodeName, bySelector)
					createReset()

					observed := reconcileUntil(v1alpha1.Complete)
					Expect(getConditionReason(v1alpha1.Complete)).To(Equal(string(v1alpha1.ReasonGPUResetSucceeded)))
					Expect(getReset().Status.ManagedServices.NodeLabels).To(BeEmpty())

					if value, exists := nodeLabels[gpuservices.GPUClientsNodeLabel]; exists {
						Expect(observed).To(HaveEach(HaveKeyWithValue(gpuservices.GPUClientsNodeLabel, value)))
					} else {
						Expect(observed).To(HaveEach(Not(HaveKey(gpuservices.GPUClientsNodeLabel))))
					}
				},
				Entry("when the node has no GPU clients label, as before GPU Operator 26.7", devicePluginDeployLabels()),
				Entry("when the GPU clients label holds the disabled value", withClientsLabel("false")),
			)

			It("should wait while another controller holds the GPU clients label, without changing it", func() {
				nodeLabels := withClientsLabel("paused-for-driver-upgrade")
				createNodeWithOperandPods(nodeLabels, nil)
				createClientPod("client-selector", nodeName, bySelector)
				createReset()

				By("Reconciling while the label is held")
				reconcileUntil(v1alpha1.Ready)
				observed := reconcileTimes(5)
				Expect(observed).To(HaveEach(Equal(nodeLabels)))
				Expect(meta.FindStatusCondition(getReset().Status.Conditions, string(v1alpha1.ServicesTornDown))).To(BeNil())

				By("Releasing the label: the teardown stops the GPU clients")
				Eventually(func(g Gomega) {
					var currentNode corev1.Node
					g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &currentNode)).To(Succeed())
					currentNode.Labels[gpuservices.GPUClientsNodeLabel] = "true"
					g.Expect(k8sClient.Update(ctx, &currentNode)).To(Succeed())
				}, "5s", "100ms").Should(Succeed())
				reconcileUntilClientsLabel("false")
			})

			It("should restore the GPU clients label when the GPUReset is deleted during the teardown", func() {
				nodeLabels := withClientsLabel("true")
				createNodeWithOperandPods(nodeLabels, nil)
				createClientPod("client-selector", nodeName, bySelector)
				createReset()
				reconcileUntilClientsLabel("false")

				Expect(k8sClient.Delete(ctx, &v1alpha1.GPUReset{Name: resetName})).To(Succeed())
				Eventually(func(g Gomega) {
					_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					g.Expect(err).NotTo(HaveOccurred())
					var deleted v1alpha1.GPUReset
					g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &deleted))).To(BeTrue())
				}, "10s", "250ms").Should(Succeed())

				Expect(getNodeLabels()).To(Equal(nodeLabels))
			})
		})
	})

	Context("Metrics", func() {
		var nodeName string
		var resetName string
		var typeNamespacedName types.NamespacedName
		var node *corev1.Node

		BeforeEach(func() {
			nodeName = "metrics-test-node"
			resetName = "metrics-test-reset"
			typeNamespacedName = types.NamespacedName{Name: resetName}

			By("Creating a test node for metrics")
			node = &corev1.Node{Name: nodeName, Labels: make(map[string]string)}
			Expect(k8sClient.Create(ctx, node)).To(Succeed())

			// Mock pod checks
			reconciler.checkPodsTerminatedFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}
			reconciler.checkPodsReadyFn = func(ctx context.Context, nodeName string, _ []gpuservices.AppSpec) (bool, error) {
				return true, nil
			}
		})

		AfterEach(func() {
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			reset := &v1alpha1.GPUReset{Name: resetName}
			if err := k8sClient.Delete(ctx, reset); err != nil && !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
			}

			Eventually(func(g Gomega) {
				err := k8sClient.Get(ctx, typeNamespacedName, reset)
				if apierrors.IsNotFound(err) {
					return
				}
				g.Expect(err).NotTo(HaveOccurred())

				if controllerutil.ContainsFinalizer(reset, gpuResetFinalizer) {
					controllerutil.RemoveFinalizer(reset, gpuResetFinalizer)
					g.Expect(k8sClient.Update(ctx, reset)).To(Succeed())
				}
			}, "20s", "250ms").Should(Succeed())

			var jobList batchv1.JobList
			Expect(k8sClient.List(ctx, &jobList, client.InNamespace("default"))).To(Succeed())
			for _, job := range jobList.Items {
				if strings.HasPrefix(job.Name, resetName) {
					if err := k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
						Expect(err).NotTo(HaveOccurred())
					}
				}
			}
		})

		It("should correctly increment lifecycle metrics for a successful reset", func() {
			By("Creating a new GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{NodeName: nodeName},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for initialization (Pending)")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.StartTime).NotTo(BeNil())
			}, "10s", "250ms").Should(Succeed())

			Expect(testutil.ToFloat64(metrics.GPUResetRequestsTotal.WithLabelValues(nodeName))).To(Equal(1.0))
			Expect(testutil.ToFloat64(metrics.GPUResetActiveRequests.WithLabelValues(nodeName))).To(Equal(0.0))

			By("Waiting for promotion to Active")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				cond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Ready))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			}, "10s", "250ms").Should(Succeed())

			Expect(testutil.ToFloat64(metrics.GPUResetActiveRequests.WithLabelValues(nodeName))).To(Equal(1.0))

			By("Waiting for the job to be created")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())

				// wait for job to exist
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				var createdJob batchv1.Job
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			}, "10s", "100ms").Should(Succeed())

			By("Simulating the job succeeding")
			var createdJob batchv1.Job
			jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
			Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			createdJob.Status.Succeeded = 1
			Expect(k8sClient.Status().Update(ctx, &createdJob)).To(Succeed())

			By("Waiting for final completion (Success)")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())

				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())

				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
				g.Expect(updatedReset.Status.Phase).To(Equal(v1alpha1.ResetSucceeded))
			}, "10s", "250ms").Should(Succeed())
			By("Waiting for final completion (Success)")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "250ms").Should(Succeed())

			Expect(testutil.ToFloat64(metrics.GPUResetActiveRequests.WithLabelValues(nodeName))).To(Equal(0.0))
			Expect(testutil.ToFloat64(metrics.GPUResetRequestsCompletedTotal.WithLabelValues(nodeName, "success"))).To(Equal(1.0))
			Expect(testutil.ToFloat64(metrics.GPUResetRequestsCompletedTotal.WithLabelValues(nodeName, "failure"))).To(Equal(0.0))

			By("Checking the duration histogram for success")
			metricObsr, err := metrics.GPUResetDurationSeconds.GetMetricWithLabelValues(nodeName, "success")
			Expect(err).NotTo(HaveOccurred())

			metric := metricObsr.(prometheus.Metric)
			var dto prmproto.Metric
			Expect(metric.Write(&dto)).To(Succeed())

			histogram := dto.GetHistogram()
			Expect(histogram).NotTo(BeNil())
			Expect(histogram.GetSampleCount()).To(Equal(uint64(1)))
			Expect(histogram.GetSampleSum()).To(BeNumerically(">", 0))
		})

		It("should correctly increment failure metrics for a failed reset", func() {
			By("Creating a new GPUReset resource")
			reset := &v1alpha1.GPUReset{
				Name: resetName,
				Spec: v1alpha1.GPUResetSpec{NodeName: nodeName},
			}
			Expect(k8sClient.Create(ctx, reset)).To(Succeed())

			By("Waiting for initialization (Pending)")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.StartTime).NotTo(BeNil())
			}, "10s", "250ms").Should(Succeed())

			Expect(testutil.ToFloat64(metrics.GPUResetRequestsTotal.WithLabelValues(nodeName))).To(Equal(1.0))
			Expect(testutil.ToFloat64(metrics.GPUResetActiveRequests.WithLabelValues(nodeName))).To(Equal(0.0))

			By("Waiting for promotion to Active")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var updatedReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				cond := meta.FindStatusCondition(updatedReset.Status.Conditions, string(v1alpha1.Ready))
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			}, "10s", "250ms").Should(Succeed())

			Expect(testutil.ToFloat64(metrics.GPUResetActiveRequests.WithLabelValues(nodeName))).To(Equal(1.0))

			By("Waiting for the job to be created")
			var updatedReset v1alpha1.GPUReset
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &updatedReset)).To(Succeed())
				g.Expect(updatedReset.Status.JobRef).NotTo(BeNil())

				// wait for job to exist
				jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
				var createdJob batchv1.Job
				g.Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			}, "10s", "100ms").Should(Succeed())

			By("Simulating the job failing")
			var createdJob batchv1.Job
			jobKey := types.NamespacedName{Name: updatedReset.Status.JobRef.Name, Namespace: updatedReset.Status.JobRef.Namespace}
			Expect(k8sClient.Get(ctx, jobKey, &createdJob)).To(Succeed())
			markJobFailed(&createdJob)
			Expect(k8sClient.Status().Update(ctx, &createdJob)).To(Succeed())

			By("Waiting for workflow to complete")
			Eventually(func(g Gomega) {
				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				g.Expect(err).NotTo(HaveOccurred())
				var finalReset v1alpha1.GPUReset
				g.Expect(k8sClient.Get(ctx, typeNamespacedName, &finalReset)).To(Succeed())
				g.Expect(finalReset.Status.CompletionTime).NotTo(BeNil())
			}, "10s", "100ms").Should(Succeed())

			Expect(testutil.ToFloat64(metrics.GPUResetActiveRequests.WithLabelValues(nodeName))).To(Equal(0.0))
			Expect(testutil.ToFloat64(metrics.GPUResetRequestsCompletedTotal.WithLabelValues(nodeName, "failure"))).To(Equal(1.0))
			Expect(testutil.ToFloat64(metrics.GPUResetRequestsCompletedTotal.WithLabelValues(nodeName, "success"))).To(Equal(0.0))
			Expect(testutil.ToFloat64(metrics.GPUResetFailureReasonsTotal.WithLabelValues(nodeName, string(v1alpha1.ReasonResetJobFailed)))).To(Equal(1.0))

			By("Checking the duration histogram for failure")
			metricObsr, err := metrics.GPUResetDurationSeconds.GetMetricWithLabelValues(nodeName, "failure")
			Expect(err).NotTo(HaveOccurred())

			metric := metricObsr.(prometheus.Metric)
			var dto prmproto.Metric
			Expect(metric.Write(&dto)).To(Succeed())

			histogram := dto.GetHistogram()
			Expect(histogram).NotTo(BeNil())
			Expect(histogram.GetSampleCount()).To(Equal(uint64(1)))
			Expect(histogram.GetSampleSum()).To(BeNumerically(">", 0))
		})
	})
})

func TestExpectedJobName(t *testing.T) {
	r := &GPUResetReconciler{}

	cases := []struct {
		name   string
		crName string
	}{
		{
			name:   "no truncation",
			crName: "maintenance-ip-10-1-1-1.us-east-2.compute.internal-abc12345",
		},
		{
			name:   "truncation lands on dot character",
			crName: "maintenance-ip-10-1-115-210.us-east-2.compute.internal-6fca3f52-abcd1234",
		},
		{
			name:   "truncation lands on alphanumeric character",
			crName: "maintenance-ip-10-1-115-21.us-east-2.compute.internal-6fca3f52-abcd1234",
		},
		{
			name:   "truncation lands on dash character",
			crName: "maintenance-abcd-cloud-az61-gpu-worke-abcdef01-6fca3f52-abcd1234",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gr := &v1alpha1.GPUReset{
				Name: tc.crName,
			}
			jobName := r.expectedJobName(gr)

			if errs := validation.IsDNS1123Subdomain(jobName); len(errs) != 0 {
				t.Errorf("job name %q (from CR %q) is not a valid DNS subdomain: %v", jobName, tc.crName, errs)
			}
			if len(jobName) > validation.DNS1123LabelMaxLength {
				t.Errorf("job name %q exceeds max length %d", jobName, validation.DNS1123LabelMaxLength)
			}
		})
	}
}

func TestManagedApps_ReturnsTheRecordedServices(t *testing.T) {
	manager, err := gpuservices.NewManager("gpu-operator", gpuservices.ManagerSpec{})
	require.NoError(t, err)

	r := &GPUResetReconciler{serviceManager: manager}

	tearingDown := []metav1.Condition{
		NewCondition(v1alpha1.ServicesTornDown, metav1.ConditionFalse, v1alpha1.ReasonTearingDownServices, ""),
	}

	cases := []struct {
		name       string
		conditions []metav1.Condition
		services   *v1alpha1.ManagedServicesStatus
		want       []string
	}{
		{
			name: "teardown not started",
			want: nil,
		},
		{
			// ensureManagedServicesRecord fills the record in before any caller of managedApps runs.
			name:       "torn down without a record",
			conditions: tearingDown,
			want:       nil,
		},
		{
			name:       "DRA mode services recorded",
			conditions: tearingDown,
			services: &v1alpha1.ManagedServicesStatus{
				NodeLabels: []string{"nvidia.com/gpu.deploy.dcgm-dra", "nvidia.com/gpu.deploy.dcgm-exporter-dra"},
			},
			want: []string{"nvidia.com/gpu.deploy.dcgm-dra", "nvidia.com/gpu.deploy.dcgm-exporter-dra"},
		},
		{
			name:       "no services recorded",
			conditions: tearingDown,
			services:   &v1alpha1.ManagedServicesStatus{},
			want:       nil,
		},
		{
			name:       "recorded service no longer configured",
			conditions: tearingDown,
			services: &v1alpha1.ManagedServicesStatus{
				NodeLabels: []string{"nvidia.com/gpu.deploy.dcgm-dra", "nvidia.com/gpu.deploy.removed"},
			},
			want: []string{"nvidia.com/gpu.deploy.dcgm-dra"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gr := &v1alpha1.GPUReset{
				Name: "managed-apps",
				Status: v1alpha1.GPUResetStatus{
					Conditions:      tc.conditions,
					ManagedServices: tc.services,
				},
			}

			var got []string
			for _, app := range r.managedApps(context.Background(), gr) {
				got = append(got, app.NodeLabel)
			}

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestSelectsNodeLabel(t *testing.T) {
	label := gpuservices.GPUClientsNodeLabel

	affinity := func(keys ...string) *corev1.Affinity {
		terms := make([]corev1.NodeSelectorTerm, 0, len(keys))
		for _, key := range keys {
			terms = append(terms, corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key: key, Operator: corev1.NodeSelectorOpExists,
			}}})
		}

		return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
		}}
	}

	cases := []struct {
		name string
		spec corev1.PodSpec
		want bool
	}{
		{name: "no selector and no affinity", want: false},
		{name: "nodeSelector", spec: corev1.PodSpec{NodeSelector: map[string]string{label: "true"}}, want: true},
		{name: "nodeSelector on another label", spec: corev1.PodSpec{NodeSelector: map[string]string{"other": "true"}}},
		{name: "required node affinity", spec: corev1.PodSpec{Affinity: affinity("other", label)}, want: true},
		{name: "required node affinity on another label", spec: corev1.PodSpec{Affinity: affinity("other")}},
		{
			name: "preferred node affinity only",
			spec: corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
					Weight: 1,
					Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key: label, Operator: corev1.NodeSelectorOpExists,
					}}},
				}},
			}}},
		},
		{name: "pod affinity only", spec: corev1.PodSpec{Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{}}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, selectsNodeLabel(&tc.spec, label))
		})
	}
}

func TestTeardownCandidates_GPUClientsOnlyWhenLabelEnabled(t *testing.T) {
	manager, err := gpuservices.NewManager("gpu-operator", gpuservices.ManagerSpec{})
	require.NoError(t, err)

	apps := gpuservices.WithGPUClients(manager).Spec.Apps

	cases := []struct {
		name        string
		nodeLabels  map[string]string
		wantClients bool
	}{
		{name: "label absent", nodeLabels: map[string]string{}},
		{name: "label enabled", nodeLabels: map[string]string{gpuservices.GPUClientsNodeLabel: "true"}, wantClients: true},
		{name: "label disabled", nodeLabels: map[string]string{gpuservices.GPUClientsNodeLabel: "false"}},
		{name: "label held", nodeLabels: map[string]string{gpuservices.GPUClientsNodeLabel: "paused-for-driver-upgrade"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := teardownCandidates(apps, tc.nodeLabels)

			// The operands are always candidates; the GPU Operator operand detection decides about them.
			assert.Equal(t, manager.Spec.Apps, withoutGPUClients(got))
			assert.Equal(t, tc.wantClients, slices.ContainsFunc(got, func(app gpuservices.AppSpec) bool {
				return app.IsGPUClients()
			}))
		})
	}
}

// TestSetContainersEnvVar_SetsTheValueInEveryContainer checks that each container gets the value, that every existing
// entry with that name is overwritten, and that a new entry goes first, so a later $(NVIDIA_GPU_RESETS) reference
// works.
func TestSetContainersEnvVar_SetsTheValueInEveryContainer(t *testing.T) {
	envVar := corev1.EnvVar{Name: gpuResetsEnvVar, Value: "GPU-a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6"}
	other := corev1.EnvVar{Name: "OTHER", Value: "kept"}
	stale := corev1.EnvVar{Name: gpuResetsEnvVar, Value: "stale"}

	tests := []struct {
		name string
		env  []corev1.EnvVar
		want []corev1.EnvVar
	}{
		{name: "no entry", env: []corev1.EnvVar{other}, want: []corev1.EnvVar{envVar, other}},
		{name: "one entry", env: []corev1.EnvVar{stale, other}, want: []corev1.EnvVar{envVar, other}},
		{name: "duplicate entries", env: []corev1.EnvVar{stale, other, stale}, want: []corev1.EnvVar{envVar, other, envVar}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			containers := []corev1.Container{
				{Name: "first", Env: slices.Clone(tt.env)},
				{Name: "second", Env: slices.Clone(tt.env)},
			}

			setContainersEnvVar(context.Background(), containers, envVar, "job", "namespace")

			for _, container := range containers {
				assert.Equal(t, tt.want, container.Env, "container %s", container.Name)
			}
		})
	}
}
